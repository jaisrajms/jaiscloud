package aws

import (
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"jaiscloud/internal/adapter"
	awsservices "jaiscloud/internal/aws/adapter/services"
	"jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/auth"
	"jaiscloud/internal/aws/identity"
	"jaiscloud/internal/model"
)

// AWSAdapter routes incoming HTTP requests to the appropriate service codec.
// Implements adapter.CloudAdapter.
type AWSAdapter struct {
	codecs      map[string]adapter.Codec // keyed by service name, e.g. "sqs"
	verifier    *auth.Verifier           // nil while signature validation is disabled
	enforcement *iamEnforcementState     // nil while IAM policy enforcement is disabled
}

func NewAdapter(codecs map[string]adapter.Codec) *AWSAdapter {
	return &AWSAdapter{codecs: codecs}
}

// SetSignatureValidator enables opt-in AWS SigV4 authentication. A nil
// verifier leaves request servicing byte-for-byte unchanged.
func (a *AWSAdapter) SetSignatureValidator(v *auth.Verifier) {
	a.verifier = v
}

// Cloud implements adapter.CloudAdapter.
func (a *AWSAdapter) Cloud() model.Cloud { return model.CloudAWS }

// CodecFor returns the codec for the given service name.
func (a *AWSAdapter) CodecFor(service string) (adapter.Codec, error) {
	c, ok := a.codecs[service]
	if !ok {
		return nil, model.NewProviderError("UnknownService",
			fmt.Sprintf("no codec for service %q", service), 400)
	}
	return c, nil
}

// ServiceToProvider implements adapter.CloudAdapter.
// Looks up the provider registry prefix for an AWS wire service name.
// Driven by awsServices in services.go — no hardcoded cases here.
func (a *AWSAdapter) ServiceToProvider(service string) string {
	if prefix, ok := serviceProviderMap[service]; ok {
		return prefix
	}
	return service
}

// DetectAndDecode implements adapter.CloudAdapter.
// Identifies the service, selects the codec, and decodes the request.
func (a *AWSAdapter) DetectAndDecode(r *http.Request, body []byte) (*model.NormalizedRequest, adapter.Codec, error) {
	service, source := DetectService(r, body)
	if service == "" && a.authPipelineEnabled() && isS3BrowserPostRequest(r) {
		service = "s3"
		source = SourceS3Post
	}
	if service == "" && a.authPipelineEnabled() && isAnonymousS3Request(r) {
		service = "s3"
		source = SourceS3Anonymous
	}
	if service == "" {
		slog.Error("aws: service detection failed",
			"method", r.Method,
			"path", r.URL.Path,
			"x_amz_target", r.Header.Get("X-Amz-Target"),
			"sigv4_service", sigv4Service(r.Header.Get("Authorization")),
			"auth_prefix", authPrefix(r.Header.Get("Authorization")),
			"content_type", r.Header.Get("Content-Type"),
		)
		return nil, nil, model.NewProviderError("UnknownService", "cannot detect target AWS service", 400)
	}
	slog.Debug("aws: service detected", "service", service, "source", source) // success path — debug only

	codec, err := a.CodecFor(service)
	if err != nil {
		slog.Error("aws: no codec for service", "service", service, "err", err)
		return nil, nil, err
	}
	if a.authPipelineEnabled() && service == "s3" && isS3BrowserPostRequest(r) {
		*r = *awsservices.WithS3PostObjectRequest(r)
	}
	if a.verifier != nil {
		if service == "s3" && s3ChunkedUpload("s3", r) {
			if body != nil {
				decoded, cred, aerr := a.verifyS3BufferedChunked(r, body)
				if aerr != nil {
					pe := authErrorToProviderError(aerr, service, r)
					logAuthFailureWithBody(r, service, body, aerr, pe)
					return nil, wrapAuthErrorCodec(codec, r, body, service), pe
				}
				if cred != nil {
					*r = *r.WithContext(auth.ContextWithCredential(r.Context(), cred))
				}
				body = decoded
				*r = *awsservices.WithDecodedS3BodyRequest(r)
			}
		} else {
			opts := auth.VerifyOptions{ExpectedService: service, Body: body}
			if service == "s3" && body == nil && r.Method == http.MethodPut && r.Header.Get("X-Amz-Copy-Source") == "" {
				// The gateway left this streaming PUT body unread. Verify the
				// signature from the signed declared payload hash when present; an
				// ordinary non-chunked upload without one cannot be authenticated
				// without consuming the stream, so fail closed.
				declared := strings.TrimSpace(r.Header.Get("X-Amz-Content-Sha256"))
				if declared != "" {
					opts.BodyHash = declared
				} else if r.ContentLength != 0 && !isSigV4PresignRequest(r) {
					aerr := &auth.Error{
						Kind:    auth.KindIncomplete,
						Message: "Streaming S3 upload requires a signed X-Amz-Content-Sha256 payload hash.",
						Reason:  "missing_declared_payload_hash",
					}
					pe := authErrorToProviderError(aerr, service, r)
					logAuthFailureWithBody(r, service, body, aerr, pe)
					return nil, wrapAuthErrorCodec(codec, r, body, service), pe
				}
			}
			cred, aerr := a.verifier.VerifyRequest(r.Context(), r, opts)
			if aerr != nil {
				pe := authErrorToProviderError(aerr, service, r)
				logAuthFailureWithBody(r, service, body, aerr, pe)
				return nil, wrapAuthErrorCodec(codec, r, body, service), pe
			}
			if cred != nil {
				*r = *r.WithContext(auth.ContextWithCredential(r.Context(), cred))
				slog.Debug("aws: request authenticated",
					"service", service,
					"principal_kind", string(cred.Kind),
					"account", cred.AccountID,
				)
			}
		}
	}
	if a.verifier == nil && a.enforcement != nil {
		if pe := a.preDecodeEnforcementAuth(r, service, body); pe != nil {
			return nil, wrapAuthErrorCodec(codec, r, body, service), pe
		}
	}
	nr, err := codec.Decode(r, body)
	if err != nil {
		slog.Error("aws: decode failed", "service", service, "err", err,
			"method", r.Method, "path", r.URL.Path)
		return nil, codec, err
	}
	return nr, codec, nil
}

// EnrichRequest implements adapter.CloudAdapter.
// Extracts account ID, region, and access key from SigV4/SigV2 credentials.
func (a *AWSAdapter) EnrichRequest(r *http.Request, defaultRegion, defaultAccountID string) (region, accountID, accessKey string) {
	ident := identity.FromRequest(r)
	accountID = ident.AccountID
	region = ident.ResolveRegion(defaultRegion)
	accessKey = ident.AccessKey
	// With signature validation or IAM enforcement enabled a request that
	// resolved an IAM access key or STS session routes to that credential's
	// account. This only applies to SigV4 requests; unsigned/legacy routing
	// keeps its exact pre-authentication behavior.
	if a.authPipelineEnabled() {
		if cred, ok := auth.CredentialFromContext(r.Context()); ok {
			if cred.AccountID != "" {
				accountID = cred.AccountID
			}
		} else if resolver := a.authResolver(); resolver != nil && accessKey != "" && isSigV4Request(r) {
			token := r.Header.Get("X-Amz-Security-Token")
			if token == "" {
				token = r.URL.Query().Get("X-Amz-Security-Token")
			}
			if cred, aerr := resolver.Resolve(r.Context(), accessKey, token); aerr == nil && cred.AccountID != "" {
				accountID = cred.AccountID
			}
		}
	}
	return
}

// isAnonymousS3Request recognizes an unsigned S3-compatible request once an
// auth pipeline is enabled. Default-off behavior keeps the legacy UnknownService
// response for arbitrary unsigned paths; with authentication/enforcement
// enabled, unsigned bucket/key requests must reach the S3 codec so they can be
// evaluated as the anonymous principal against bucket policies and ACLs.
func isAnonymousS3Request(r *http.Request) bool {
	if r == nil || r.URL == nil {
		return false
	}
	if r.Header.Get("Authorization") != "" || r.Header.Get("X-Amz-Target") != "" {
		return false
	}
	q := r.URL.Query()
	if q.Get("X-Amz-Credential") != "" || q.Get("AWSAccessKeyId") != "" || q.Get("Action") != "" {
		return false
	}
	if strings.HasPrefix(r.URL.Path, "/_jaiscloud") || strings.Trim(r.URL.Path, "/") == "listRegions" {
		return false
	}
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodPut, http.MethodDelete:
		return true
	default:
		return false
	}
}

func isSigV4Request(r *http.Request) bool {
	authHeader := strings.ToUpper(strings.TrimSpace(r.Header.Get("Authorization")))
	if strings.HasPrefix(authHeader, auth.AlgorithmSigV4) || strings.HasPrefix(authHeader, auth.AlgorithmSigV4a) {
		return true
	}
	q := r.URL.Query()
	return q.Get("X-Amz-Credential") != "" || q.Get("X-Amz-Signature") != ""
}

// AuthorizeRequest implements gateway.RequestAuthorizer. With signature
// validation enabled it completes the S3 authentication checks that need the
// decoded action or a streaming body (presigned POST, aws-chunked uploads, and
// payload-integrity wrapping for deferred streaming PUTs). With IAM enforcement
// enabled it resolves the credential if needed and evaluates the request's IAM
// policies. With both features disabled it is a no-op, preserving default wire
// behavior.
func (a *AWSAdapter) AuthorizeRequest(r *http.Request, body []byte, nr *model.NormalizedRequest) *model.ProviderError {
	if a.verifier != nil {
		if pe := a.authorizeS3Request(r, body, nr); pe != nil {
			return pe
		}
	}
	if a.enforcement != nil {
		return a.authorizeIAMRequest(r, body, nr)
	}
	return nil
}

func (a *AWSAdapter) authPipelineEnabled() bool {
	return a != nil && (a.verifier != nil || a.enforcement != nil)
}

// DecorateAuthorizationError implements gateway.RequestAuthorizer. It adjusts
// protocol-specific error metadata (for example X-Amzn-Errortype for REST-JSON
// denials) and otherwise passes the codec-encoded response through unchanged.
func (a *AWSAdapter) DecorateAuthorizationError(nr *model.NormalizedRequest, perr *model.ProviderError, status int, headers http.Header, body []byte) (int, http.Header, []byte) {
	return decorateAuthorizationError(nr, perr, status, headers, body)
}

// ResourceIDFor implements adapter.CloudAdapter.
// Returns an AWS ARN formatter for the given region and account.
func (a *AWSAdapter) ResourceIDFor(region, accountID string) func(resourceType, name string) string {
	return arn.ResourceID(region, accountID)
}

// authPrefix returns only the first 40 chars of the Authorization header for
// safe logging — enough to identify the scheme without leaking credentials.
func authPrefix(auth string) string {
	if len(auth) > 40 {
		return auth[:40] + "..."
	}
	return auth
}

// sigv4Service extract service name from a sigV4 authorization header.
// returns "" if the header is not in the expected format.
// Format: AWS4-HMAC-SHA256 Credential=<key>/<date>/<region>/<service>/aws4_request, SignedHeaders=..., Signature=...
func sigv4Service(auth string) string {
	// SigV4 Authorization header format is:
	// "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/service/aws4_request, SignedHeaders=host;range;x-amz-date, Signature=..."
	// We want to extract the "service" segment from the Credential scope.
	const prefix = "Credential="
	idx := strings.Index(auth, prefix)
	if idx < 0 {
		return ""
	}
	cred := auth[idx+len(prefix):]
	if end := strings.Index(cred, ","); end >= 0 {
		cred = cred[:end]
	}
	// cred = <access_key>/<date>/<region>/<service>/aws4_request
	parts := strings.Split(cred, "/")
	if len(parts) >= 4 {
		return parts[3]
	}
	return ""
}
