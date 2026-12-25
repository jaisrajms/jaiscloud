package aws

import (
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"unicode/utf8"

	"jaiscloud/internal/adapter"
	"jaiscloud/internal/aws/auth"
	"jaiscloud/internal/gateway/middleware"
	"jaiscloud/internal/model"
)

type wireProtocol uint8

const (
	protoJSON wireProtocol = iota
	protoQuery
	protoEC2
	protoRESTXML
	protoS3
)

func protocolFor(service string, r *http.Request) wireProtocol {
	switch service {
	case "ec2":
		return protoEC2
	case "s3":
		return protoS3
	case "iam", "sts", "sns", "rds", "elasticache", "elasticloadbalancing", "cloudformation", "email", "redshift":
		return protoQuery
	case "monitoring":
		if isCBORRequest(r) {
			return protoJSON
		}
		return protoQuery
	case "route53", "cloudfront":
		return protoRESTXML
	case "sqs":
		if strings.HasPrefix(r.Header.Get("X-Amz-Target"), "AmazonSQS.") {
			return protoJSON
		}
		return protoQuery
	default:
		return protoJSON
	}
}

func isCBORRequest(r *http.Request) bool {
	if r.Header.Get("smithy-protocol") == "rpc-v2-cbor" {
		return true
	}
	return strings.HasPrefix(strings.ToLower(r.Header.Get("Content-Type")), "application/cbor")
}

func signatureMismatchError(message string, proto wireProtocol) *model.ProviderError {
	if proto == protoJSON {
		return model.NewProviderError("InvalidSignatureException", message, http.StatusForbidden)
	}
	return model.NewProviderError("SignatureDoesNotMatch", message, http.StatusForbidden)
}

func authErrorToProviderError(aerr *auth.Error, service string, r *http.Request) *model.ProviderError {
	proto := protocolFor(service, r)
	message := aerr.Message
	if message == "" {
		message = "The request signature does not conform to AWS standards."
	}
	switch aerr.Kind {
	case auth.KindIncomplete, auth.KindUnsupportedAlgorithm:
		if proto == protoJSON {
			return model.NewProviderError("IncompleteSignatureException", message, http.StatusBadRequest)
		}
		return model.NewProviderError("IncompleteSignature", message, http.StatusBadRequest)

	case auth.KindInvalidAccessKey, auth.KindInvalidToken:
		switch proto {
		case protoEC2:
			return model.NewProviderError("AuthFailure",
				"AWS was not able to validate the provided access credentials", http.StatusUnauthorized)
		case protoS3:
			if aerr.Kind == auth.KindInvalidToken {
				return model.NewProviderError("InvalidToken",
					"The provided token is malformed or otherwise invalid.", http.StatusBadRequest)
			}
			return model.NewProviderError("InvalidAccessKeyId",
				"The AWS Access Key Id you provided does not exist in our records.", http.StatusForbidden)
		case protoJSON:
			return model.NewProviderError("UnrecognizedClientException",
				"The security token included in the request is invalid.", http.StatusForbidden)
		default:
			return model.NewProviderError("InvalidClientTokenId",
				"The security token included in the request is invalid.", http.StatusForbidden)
		}

	case auth.KindExpiredCredential:
		switch proto {
		case protoEC2:
			return model.NewProviderError("RequestExpired",
				"The security token included in the request has expired.", http.StatusBadRequest)
		case protoS3:
			return model.NewProviderError("ExpiredToken",
				"The provided token has expired.", http.StatusBadRequest)
		default:
			return model.NewProviderError("ExpiredTokenException",
				"The security token included in the request has expired.", http.StatusForbidden)
		}

	case auth.KindExpiredSignature, auth.KindNotYetValid:
		switch proto {
		case protoEC2:
			return model.NewProviderError("RequestExpired", message, http.StatusBadRequest)
		case protoS3:
			if aerr.Kind == auth.KindExpiredSignature && aerr.Reason == "presigned_expired" {
				return model.NewProviderError("AccessDenied", "Request has expired.", http.StatusForbidden)
			}
			return model.NewProviderError("RequestTimeTooSkewed",
				"The difference between the request time and the server's time is too large.", http.StatusForbidden)
		}
		return signatureMismatchError(message, proto)

	case auth.KindScopeMismatch, auth.KindSignatureMismatch:
		if proto == protoEC2 {
			return model.NewProviderError("SignatureDoesNotMatch", message, http.StatusForbidden)
		}
		return signatureMismatchError(message, proto)

	case auth.KindPayloadMismatch:
		if proto == protoS3 {
			return model.NewProviderError("XAmzContentSHA256Mismatch",
				"The provided 'x-amz-content-sha256' header does not match what was computed.", http.StatusBadRequest)
		}
		return signatureMismatchError(message, proto)

	case auth.KindChecksumMismatch:
		if proto == protoS3 {
			return model.NewProviderError("BadDigest", message, http.StatusBadRequest)
		}
		return signatureMismatchError(message, proto)

	case auth.KindIncompleteBody:
		if proto == protoS3 {
			return model.NewProviderError("IncompleteBody", message, http.StatusBadRequest)
		}
		return model.NewProviderError("IncompleteSignature", message, http.StatusBadRequest)

	case auth.KindAccessDenied:
		return model.NewProviderError("AccessDenied", message, http.StatusForbidden)

	case auth.KindEntityTooSmall:
		if proto == protoS3 {
			return model.NewProviderError("EntityTooSmall", message, http.StatusBadRequest)
		}
		return model.NewProviderError("InvalidParameterValue", message, http.StatusBadRequest)

	case auth.KindEntityTooLarge:
		if proto == protoS3 {
			return model.NewProviderError("EntityTooLarge", message, http.StatusBadRequest)
		}
		return model.NewProviderError("InvalidParameterValue", message, http.StatusBadRequest)

	default:
		if proto == protoEC2 {
			return model.NewProviderError("SignatureDoesNotMatch", message, http.StatusForbidden)
		}
		return signatureMismatchError(message, proto)
	}
}

// authErrorCodec lets the gateway's decode-error path encode a pre-decode
// authentication failure with the service's own codec and the decoded protocol
// metadata (for example SQS JSON vs Query, or CloudWatch CBOR).
type authErrorCodec struct {
	adapter.Codec
	nr *model.NormalizedRequest
}

func (c *authErrorCodec) EncodeError(_ *model.NormalizedRequest, perr *model.ProviderError) (int, http.Header, []byte) {
	status, headers, body := c.Codec.EncodeError(c.nr, perr)
	if headers == nil {
		headers = http.Header{}
	}
	// REST-JSON SDKs also read the error type from this header.
	if c.nr != nil && isRESTJSONService(c.nr.Service) && headers.Get("X-Amzn-Errortype") == "" {
		headers.Set("X-Amzn-Errortype", perr.Code)
	}
	return status, headers, body
}

func isRESTJSONService(service string) bool {
	switch service {
	case "lambda", "eks", "emr-containers", "apigateway", "backup", "resource-groups", "lakeformation", "execute-api", "account", "guardduty":
		return true
	}
	return false
}

func wrapAuthErrorCodec(codec adapter.Codec, r *http.Request, body []byte, service string) adapter.Codec {
	nr := errorNormalizedRequest(codec, r, body, service)
	return &authErrorCodec{Codec: codec, nr: nr}
}

func errorNormalizedRequest(codec adapter.Codec, r *http.Request, body []byte, service string) *model.NormalizedRequest {
	if nr, err := codec.Decode(r, body); err == nil && nr != nil {
		if nr.Service == "" {
			nr.Service = service
		}
		if nr.Raw == nil {
			nr.Raw = r
		}
		return nr
	}
	nr := &model.NormalizedRequest{
		Service: service,
		Action:  inferredAction(r, body),
		Params:  map[string]any{},
		Raw:     r,
	}
	switch service {
	case "sqs":
		if strings.HasPrefix(r.Header.Get("X-Amz-Target"), "AmazonSQS.") {
			nr.SetMeta("sqs_protocol", "json")
		} else {
			nr.SetMeta("sqs_protocol", "query")
		}
	case "monitoring":
		if isCBORRequest(r) {
			nr.SetMeta("protocol", "cbor")
		}
	}
	return nr
}

func inferredAction(r *http.Request, body []byte) string {
	if target := r.Header.Get("X-Amz-Target"); target != "" {
		if idx := strings.LastIndexByte(target, '.'); idx >= 0 && idx+1 < len(target) {
			return target[idx+1:]
		}
	}
	if action := r.URL.Query().Get("Action"); action != "" {
		return action
	}
	if len(body) > 0 {
		if form, err := url.ParseQuery(string(body)); err == nil {
			if action := form.Get("Action"); action != "" {
				return action
			}
		}
	}
	if strings.HasPrefix(r.URL.Path, "/service/") {
		if idx := strings.Index(r.URL.Path, "/operation/"); idx >= 0 {
			return strings.TrimPrefix(r.URL.Path[idx+len("/operation/"):], "/")
		}
	}
	return "Unknown"
}

// logAuthFailure records a structured authentication failure without logging
// request credentials, tokens, signatures, or the presigned query string.
func logAuthFailure(r *http.Request, service string, aerr *auth.Error, pe *model.ProviderError) {
	logAuthFailureWithAction(r, service, "", aerr, pe)
}

func logAuthFailureWithBody(r *http.Request, service string, body []byte, aerr *auth.Error, pe *model.ProviderError) {
	action := "unknown"
	if r != nil {
		if inferred := inferredAction(r, body); inferred != "" && inferred != "Unknown" {
			action = inferred
		}
	}
	logAuthFailureWithAction(r, service, action, aerr, pe)
}

func logAuthFailureWithAction(r *http.Request, service, action string, aerr *auth.Error, pe *model.ProviderError) {
	reason, accessKey := "", ""
	if aerr != nil {
		reason = sanitizeLogValue(aerr.Reason)
		accessKey = sanitizeLogValue(aerr.AccessKeyID)
	}
	code, status := "", 0
	if pe != nil {
		code, status = pe.Code, pe.HTTPStatus
	}
	metricReason := reason
	if metricReason == "" {
		metricReason = code
	}
	if metricReason == "" {
		metricReason = "auth_failure"
	}
	if action == "" || action == "Unknown" {
		action = "unknown"
		if r != nil {
			if inferred := inferredAction(r, nil); inferred != "" && inferred != "Unknown" {
				action = inferred
			}
		}
	}
	middleware.RecordAuthDenial("aws", service, action, metricReason, "authn", false)
	method, path := "", ""
	if r != nil {
		method = r.Method
		if r.URL != nil {
			path = sanitizeLogValue(r.URL.Path)
		}
	}
	slog.Warn("aws: request authentication failed",
		"service", service,
		"action", action,
		"reason", reason,
		"access_key", accessKey,
		"code", code,
		"status", status,
		"method", method,
		"path", path,
	)
}

func sanitizeLogValue(value string) string {
	var b strings.Builder
	for _, r := range value {
		if r < 0x20 || r == 0x7f {
			continue
		}
		if b.Len()+utf8.RuneLen(r) > 128 {
			break
		}
		b.WriteRune(r)
	}
	return b.String()
}

// s3ChunkedUpload reports whether a request is an S3 aws-chunked/STREAMING-*
// chunk-signature upload whose chunk verification belongs to the dedicated S3
// signature verifier. Ordinary (non-chunked) streaming PUTs are verified here
// from their signed declared payload hash without reading r.Body.
func s3ChunkedUpload(service string, r *http.Request) bool {
	if service != "s3" {
		return false
	}
	if r.Method != http.MethodPut && r.Method != http.MethodPost {
		return false
	}
	if strings.Contains(strings.ToLower(r.Header.Get("Content-Encoding")), "aws-chunked") {
		return true
	}
	if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(r.Header.Get("X-Amz-Content-Sha256"))), "STREAMING-") {
		return true
	}
	return r.Header.Get("X-Amz-Decoded-Content-Length") != ""
}
