package aws

import (
	"context"
	"log/slog"
	"net/http"
	"strings"

	"jaiscloud/internal/aws/auth"
	"jaiscloud/internal/aws/authz"
	"jaiscloud/internal/gateway/middleware"
	"jaiscloud/internal/model"
	"jaiscloud/internal/reqctx"
)

type iamEnforcementState struct {
	resolver *auth.Resolver
	filter   *authz.Filter
}

// SetIAMEnforcement enables IAM policy enforcement in the request authorizer.
// resolver authenticates/resolves the request credential and filter evaluates
// policies. Passing a nil filter disables enforcement.
func (a *AWSAdapter) SetIAMEnforcement(resolver *auth.Resolver, filter *authz.Filter) {
	if filter == nil {
		a.enforcement = nil
		return
	}
	a.enforcement = &iamEnforcementState{
		resolver: resolver,
		filter:   filter,
	}
}

// IAMEnforcementEnabled reports whether policy enforcement is wired.
func (a *AWSAdapter) IAMEnforcementEnabled() bool {
	return a != nil && a.enforcement != nil && a.enforcement.filter != nil
}

func (a *AWSAdapter) authResolver() *auth.Resolver {
	if a == nil {
		return nil
	}
	if a.verifier != nil && a.verifier.Resolver != nil {
		return a.verifier.Resolver
	}
	if a.enforcement != nil {
		return a.enforcement.resolver
	}
	return nil
}

// preDecodeEnforcementAuth resolves the presented credential before the codec
// decodes the request when signature validation is off. Signed requests with
// unknown/inactive/expired credentials fail before decode errors; signature
// secrets are not verified here (that is the validate-signatures flag).
func (a *AWSAdapter) preDecodeEnforcementAuth(r *http.Request, service string, body []byte) *model.ProviderError {
	if a == nil || a.enforcement == nil || a.verifier != nil || a.enforcement.resolver == nil {
		return nil
	}
	if _, ok := auth.CredentialFromContext(r.Context()); ok {
		return nil
	}
	accessKey, token, present, aerr := auth.ExtractRequestCredential(r)
	if aerr != nil {
		pe := authErrorToProviderError(aerr, service, r)
		logAuthFailureWithBody(r, service, body, aerr, pe)
		return pe
	}
	if !present {
		return nil
	}
	cred, rerr := a.enforcement.resolver.Resolve(r.Context(), accessKey, token)
	if rerr != nil {
		pe := authErrorToProviderError(rerr, service, r)
		logAuthFailureWithBody(r, service, body, rerr, pe)
		return pe
	}
	*r = *r.WithContext(auth.ContextWithCredential(r.Context(), &cred))
	slog.Debug("aws: request credential resolved for IAM enforcement",
		"service", service,
		"principal_kind", string(cred.Kind),
		"account", cred.AccountID,
	)
	return nil
}

func (a *AWSAdapter) authorizeIAMRequest(r *http.Request, body []byte, nr *model.NormalizedRequest) *model.ProviderError {
	if a == nil || a.enforcement == nil || a.enforcement.filter == nil || r == nil || nr == nil {
		return nil
	}
	if nr.Origin != "" && nr.Origin != model.OriginWire {
		// Internal and UI dispatches do not arrive as signed client traffic.
		// Service-to-service authorization is handled by the service-call
		// authorizer rather than this wire filter.
		return nil
	}
	filter := a.enforcement.filter

	cred, ok := auth.CredentialFromContext(r.Context())
	if !ok {
		var accessKey, token string
		var present bool
		var aerr *auth.Error
		if nr.Service == "s3" && nr.Action == "PostObject" {
			// A multipart browser POST normally carries its credential in form
			// fields, but an Authorization header or presigned query takes
			// precedence when present.
			accessKey, token, present, aerr = auth.ExtractRequestCredential(r)
			if aerr == nil && !present {
				fields, _ := nr.Params["_s3_post_fields"].(map[string]string)
				accessKey, token, present, aerr = auth.ExtractS3PostCredential(fields)
			}
		} else {
			accessKey, token, present, aerr = auth.ExtractRequestCredential(r)
		}
		if aerr != nil {
			pe := authErrorToProviderError(aerr, nr.Service, r)
			logAuthFailureWithAction(r, nr.Service, nr.Action, aerr, pe)
			return pe
		}
		if present {
			if a.enforcement.resolver == nil {
				aerr = &auth.Error{
					Kind:        auth.KindInvalidAccessKey,
					Message:     "The security token included in the request is invalid.",
					Reason:      "no_resolver",
					AccessKeyID: accessKey,
				}
				pe := authErrorToProviderError(aerr, nr.Service, r)
				logAuthFailureWithAction(r, nr.Service, nr.Action, aerr, pe)
				return pe
			}
			resolved, rerr := a.enforcement.resolver.Resolve(r.Context(), accessKey, token)
			if rerr != nil {
				pe := authErrorToProviderError(rerr, nr.Service, r)
				logAuthFailureWithAction(r, nr.Service, nr.Action, rerr, pe)
				return pe
			}
			cred = &resolved
			*r = *r.WithContext(auth.ContextWithCredential(r.Context(), cred))
		}
	}
	anonymousS3 := false
	if cred == nil {
		if nr.Service != "s3" {
			return a.handleMissingEnforcementCredential(r, nr)
		}
		// Unsigned S3 requests are evaluated as an anonymous principal against
		// bucket policies, ACLs and public access settings.
		anonymousS3 = true
	} else {
		if cred.AccountID != "" {
			nr.AccountID = cred.AccountID
			if nr.Region != "" && a != nil {
				nr.ResourceID = a.ResourceIDFor(nr.Region, cred.AccountID)
			}
		}
		if cred.AccessKeyID != "" {
			nr.AccessKey = cred.AccessKeyID
		}
		if cred.UserName != "" {
			nr.SetMeta("caller_user_name", cred.UserName)
			nr.SetMeta("caller_kind", string(cred.Kind))
		}
	}

	req := authz.RequestFromNormalized(nr, body)
	if req.Region == "" {
		req.Region = nr.Region
	}
	if req.AccountID == "" {
		req.AccountID = nr.AccountID
	}
	principal := authz.Principal{Kind: authz.PrincipalAnonymous}
	if !anonymousS3 {
		principal = auth.PrincipalFromCredential(cred)
	}
	if partition := arnPartition(principal.ARN); partition != "" {
		nr.SetMeta("aws_partition", partition)
		req.Partition = partition
	}
	nr.SetMeta("aws_iam_enforcement", "true")
	requestID := reqctx.GetRequestID(r.Context())
	filterInput := authz.FilterInput{
		Request:   req,
		Principal: principal,
		RequestID: requestID,
	}
	result := filter.Authorize(r.Context(), filterInput)
	if result.ForwardedError != nil {
		return model.NewProviderError(result.ForwardedError.Code, result.ForwardedError.Message, result.ForwardedError.Status)
	}
	if result.Allowed {
		if nr.Service == "s3" {
			a.applyS3ReturnedOnlyHeaders(r, nr, filter, filterInput, result)
		}
		// Mark the request only when the KMS key policy was actually evaluated
		// by the filter so the provider does not duplicate the legacy
		// root-caller key-policy check.
		if result.KMSKeyPolicyEvaluated {
			nr.SetMeta("iam_enforcement_authorized", "true")
		}
		if result.Bypass == "root" {
			nr.SetMeta("iam_root_bypass", "true")
		}
		// Attach the returnedOnlyIf field authorizer to the raw request
		// context; request Params is serialized by several providers.
		fa := authz.NewFieldAuthorizer(filter, filterInput)
		ctx := authz.ContextWithFieldAuthorizer(r.Context(), fa)
		*r = *r.WithContext(ctx)
		if nr.Raw == nil || nr.Raw == r {
			nr.Raw = r
		} else {
			*nr.Raw = *nr.Raw.WithContext(ctx)
		}
		if result.SoftDenied && len(result.Denials) > 0 {
			denial := result.Denials[0]
			middleware.RecordAuthDenial("aws", nr.Service, authDenialActionLabel(nr, result, denial),
				denial.EvalDecision, "authz", true)
		}
		nr.AuthorizeResource = func(ctx context.Context, action, resource string) (bool, string) {
			return filter.AuthorizeActionResource(ctx, req, principal, action, resource, requestID)
		}
		nr.AuthorizeKMS = func(ctx context.Context, call model.KMSCall) error {
			pe := filter.AuthorizeInternalKMS(ctx, filterInput, authz.InternalKMSCall{
				Service:           call.Service,
				Action:            call.Action,
				KeyRef:            call.KeyID,
				AccountID:         call.AccountID,
				Region:            call.Region,
				EncryptionContext: call.EncryptionContext,
			})
			if pe == nil {
				return nil
			}
			return pe
		}
		return nil
	}
	var denial authz.Denial
	if len(result.Denials) > 0 {
		denial = result.Denials[0]
	} else {
		denial = authz.Denial{
			Action:       result.Resolution.Operation,
			Resource:     "*",
			EvalDecision: "implicitDeny",
			PolicyType:   "identity-based policy",
			Reason:       "because no identity-based policy allows the " + result.Resolution.Operation + " action",
			Message:      "User: " + principal.ARN + " is not authorized to perform: " + result.Resolution.Operation + " on resource: *",
		}
	}
	middleware.RecordAuthDenial("aws", nr.Service, authDenialActionLabel(nr, result, denial),
		denial.EvalDecision, "authz", false)
	return accessDeniedProviderError(nr.Service, r, denial)
}

func (a *AWSAdapter) handleMissingEnforcementCredential(r *http.Request, nr *model.NormalizedRequest) *model.ProviderError {
	if a.enforcement != nil && a.enforcement.filter != nil && a.enforcement.filter.Resolver != nil {
		req := authz.RequestFromNormalized(nr, nil)
		res := a.enforcement.filter.Resolver.ResolveContext(r.Context(), req)
		if res.NoAuth {
			return nil
		}
	}
	pe := missingAuthenticationProviderError(nr.Service, r)
	aerr := &auth.Error{
		Kind:    auth.KindIncomplete,
		Message: pe.Message,
		Reason:  "missing_authentication_token",
	}
	logAuthFailureWithAction(r, nr.Service, nr.Action, aerr, pe)
	return pe
}

// applyS3ReturnedOnlyHeaders computes the optional S3 object-lock response
// header permissions for GetObject/HeadObject. The provider stores the lock
// metadata on the response; the codec emits those headers only when the caller
// is allowed s3:GetObjectRetention / s3:GetObjectLegalHold.
func (a *AWSAdapter) applyS3ReturnedOnlyHeaders(r *http.Request, nr *model.NormalizedRequest, filter *authz.Filter, input authz.FilterInput, result authz.FilterResult) {
	if nr == nil || filter == nil || (nr.Action != "GetObject" && nr.Action != "HeadObject") {
		return
	}
	resource := ""
	for _, pair := range result.Resolution.Actions {
		if pair.Resource != "" && pair.Resource != "*" {
			resource = pair.Resource
			break
		}
	}
	if resource == "" && nr.Params != nil {
		bucket, _ := nr.Params["_bucket"].(string)
		key, _ := nr.Params["_key"].(string)
		if bucket != "" && key != "" {
			resource = "arn:aws:s3:::" + bucket + "/" + key
		}
	}
	if resource == "" {
		return
	}
	if nr.Params == nil {
		nr.Params = map[string]any{}
	}
	if filter.CheckAction(r.Context(), input, "s3:GetObjectRetention", resource) {
		nr.Params["_authz_return_object_lock_retention"] = true
	} else {
		delete(nr.Params, "_authz_return_object_lock_retention")
	}
	if filter.CheckAction(r.Context(), input, "s3:GetObjectLegalHold", resource) {
		nr.Params["_authz_return_object_lock_legal_hold"] = true
	} else {
		delete(nr.Params, "_authz_return_object_lock_legal_hold")
	}
}

type denialProtocol uint8

const (
	denyAWSJSON denialProtocol = iota
	denyRESTJSON
	denyQueryXML
	denyRESTXML
	denySNS
	denyEC2
	denyS3
)

func denialProtocolFor(service string, r *http.Request) denialProtocol {
	switch service {
	case "ec2":
		return denyEC2
	case "s3":
		return denyS3
	case "sns":
		return denySNS
	case "iam", "sts", "rds", "elasticache", "elasticloadbalancing", "cloudformation", "email", "redshift":
		return denyQueryXML
	case "route53", "cloudfront":
		return denyRESTXML
	case "monitoring":
		if isCBORRequest(r) {
			return denyAWSJSON
		}
		return denyQueryXML
	case "sqs":
		if strings.HasPrefix(r.Header.Get("X-Amz-Target"), "AmazonSQS.") {
			return denyAWSJSON
		}
		return denyQueryXML
	}
	if isRESTJSONService(service) {
		return denyRESTJSON
	}
	return denyAWSJSON
}

func accessDeniedProviderError(service string, r *http.Request, denial authz.Denial) *model.ProviderError {
	proto := denialProtocolFor(service, r)
	message := denial.Message
	var pe *model.ProviderError
	switch proto {
	case denyEC2:
		pe = model.NewProviderError("UnauthorizedOperation",
			"You are not authorized to perform this operation. "+message, http.StatusForbidden)
	case denyS3:
		pe = model.NewProviderError("AccessDenied", message, http.StatusForbidden)
		if path := s3ResourcePath(denial.Resource); path != "" {
			pe.Data = map[string]any{"Resource": path}
		}
	case denySNS:
		pe = model.NewProviderError("AuthorizationError", message, http.StatusForbidden)
	case denyQueryXML, denyRESTXML:
		pe = model.NewProviderError("AccessDenied", message, http.StatusForbidden)
	case denyRESTJSON:
		pe = model.NewProviderError("AccessDeniedException", message, http.StatusForbidden)
	default:
		pe = model.NewProviderError("AccessDeniedException", message, http.StatusBadRequest)
	}
	return pe
}

func missingAuthenticationProviderError(service string, r *http.Request) *model.ProviderError {
	const msg = "The request must contain a valid AWS access key ID or X.509 certificate."
	switch denialProtocolFor(service, r) {
	case denyAWSJSON, denyRESTJSON:
		return model.NewProviderError("MissingAuthenticationTokenException", msg, http.StatusForbidden)
	default:
		return model.NewProviderError("MissingAuthenticationToken", msg, http.StatusForbidden)
	}
}

func s3ResourcePath(resource string) string {
	if resource == "" || resource == "*" {
		return ""
	}
	const prefix = ":s3:::"
	if idx := strings.Index(resource, prefix); idx >= 0 {
		tail := resource[idx+len(prefix):]
		if tail == "" || tail == "*" {
			return ""
		}
		return "/" + tail
	}
	return ""
}

func decorateAuthorizationError(nr *model.NormalizedRequest, perr *model.ProviderError, status int, headers http.Header, body []byte) (int, http.Header, []byte) {
	if perr == nil || nr == nil || !isRESTJSONService(nr.Service) {
		return status, headers, body
	}
	if headers == nil {
		headers = http.Header{}
	}
	if headers.Get("X-Amzn-Errortype") == "" {
		headers.Set("X-Amzn-Errortype", perr.Code)
	}
	return status, headers, body
}

func authDenialActionLabel(nr *model.NormalizedRequest, result authz.FilterResult, denial authz.Denial) string {
	if result.Resolution.Operation != "" {
		return result.Resolution.Operation
	}
	if nr != nil && nr.Action != "" {
		return nr.Action
	}
	if denial.Action != "" {
		return denial.Action
	}
	return "unknown"
}

func arnPartition(arn string) string {
	parts := strings.SplitN(strings.TrimSpace(arn), ":", 6)
	if len(parts) == 6 && parts[0] == "arn" && parts[1] != "" {
		return parts[1]
	}
	return ""
}
