package auth

import (
	"net/http"
	"strconv"
	"strings"
	"time"
)

// ExtractRequestCredential extracts the presented access key id and session
// token from a request without verifying the signature. Enforcement needs the
// credential identity even when signature validation is disabled; signature
// validation itself uses Verifier.VerifyRequest.
//
// present reports whether the request carries credential material (including
// malformed credential headers). A non-nil Error is a structured auth failure
// for a present but unreadable credential.
func ExtractRequestCredential(r *http.Request) (accessKeyID, sessionToken string, present bool, aerr *Error) {
	if r == nil {
		return "", "", false, nil
	}
	rawQuery := ""
	if r.URL != nil {
		rawQuery = r.URL.RawQuery
	}
	authHeader, headerPresent := requestAuthorizationHeader(r)
	rawPresign := hasPresignMarker(rawQuery)
	if headerPresent {
		auth := strings.TrimSpace(authHeader)
		if auth == "" {
			return "", "", true, incompleteError("empty_authorization", "Authorization header cannot be empty.")
		}
		upper := strings.ToUpper(auth)
		if strings.HasPrefix(upper, AlgorithmSigV4a) {
			return "", "", true, &Error{
				Kind:    KindUnsupportedAlgorithm,
				Message: messageUnsupportedAlgorithm,
				Reason:  "unsupported_sigv4a",
			}
		}
		if strings.HasPrefix(upper, AlgorithmSigV4) {
			if rawPresign {
				return "", "", true, incompleteError("mixed_authorization",
					"Request uses both an Authorization header and presigned query parameters.")
			}
			if _, ok := parseRawQuery(rawQuery); !ok {
				return "", "", true, incompleteError("malformed_query_string", messageIncompleteSignature)
			}
			scope, token, aerr := extractSigV4HeaderCredential(r, auth)
			if aerr != nil {
				return "", "", true, aerr
			}
			return scope.AccessKeyID, token, true, nil
		}
		if rawPresign {
			return "", "", true, incompleteError("mixed_authorization",
				"Request uses both an Authorization header and presigned query parameters.")
		}
		// Legacy SigV2 Authorization: AWS <access-key>:<signature>.
		if strings.HasPrefix(auth, "AWS ") {
			rest := strings.TrimPrefix(auth, "AWS ")
			if i := strings.IndexByte(rest, ':'); i > 0 && i < len(rest)-1 {
				return rest[:i], strings.TrimSpace(r.Header.Get("X-Amz-Security-Token")), true, nil
			}
		}
		return "", "", true, incompleteError("unreadable_authorization", messageIncompleteSignature)
	}

	if !rawPresign {
		return "", "", false, nil
	}
	params, ok := parseRawQuery(rawQuery)
	if !ok {
		return "", "", true, incompleteError("malformed_presign_query", messageIncompleteSignature)
	}
	algorithm, _ := firstQueryParam(params, "X-Amz-Algorithm")
	if strings.EqualFold(algorithm, AlgorithmSigV4a) {
		return "", "", true, &Error{
			Kind:    KindUnsupportedAlgorithm,
			Message: messageUnsupportedAlgorithm,
			Reason:  "unsupported_sigv4a",
		}
	}
	if algorithm != AlgorithmSigV4 {
		return "", "", true, incompleteError("invalid_presign_algorithm", messageInvalidPresignAlg)
	}
	credential, _ := firstQueryParam(params, "X-Amz-Credential")
	signedHeaders, _ := firstQueryParam(params, "X-Amz-SignedHeaders")
	signature, _ := firstQueryParam(params, "X-Amz-Signature")
	if strings.TrimSpace(credential) == "" || strings.TrimSpace(signedHeaders) == "" || strings.TrimSpace(signature) == "" {
		return "", "", true, incompleteError("missing_presign_parameter", messageMissingAuthParts)
	}
	dateValue, ok := firstQueryParam(params, "X-Amz-Date")
	if !ok || strings.TrimSpace(dateValue) == "" {
		return "", "", true, incompleteError("missing_presign_date", messageMissingDateHeader)
	}
	if _, err := time.Parse(amzDateLayout, strings.TrimSpace(dateValue)); err != nil {
		return "", "", true, incompleteError("invalid_presign_date", messageMissingDateHeader)
	}
	expiresValue, ok := firstQueryParam(params, "X-Amz-Expires")
	if !ok {
		return "", "", true, incompleteError("missing_presign_expires", messageInvalidPresignExpiry)
	}
	expires, err := strconv.ParseInt(strings.TrimSpace(expiresValue), 10, 64)
	if err != nil || expires < 1 || expires > maxPresignExpires {
		return "", "", true, incompleteError("invalid_presign_expires", messageInvalidPresignExpiry)
	}
	scope, ok := ParseCredentialScope(strings.TrimSpace(credential))
	if !ok || scope.AccessKeyID == "" {
		return "", "", true, incompleteError("invalid_credential_scope", messageMissingAuthParts)
	}
	// The session token may be carried in the query string or header for a
	// presigned request; the header takes precedence when present (matching the
	// signature verifier's parsing).
	token := strings.TrimSpace(r.Header.Get("X-Amz-Security-Token"))
	if token == "" {
		if q, ok := firstQueryParam(params, "X-Amz-Security-Token"); ok {
			token = q
		}
	}
	return scope.AccessKeyID, token, true, nil
}

func extractSigV4HeaderCredential(r *http.Request, auth string) (CredentialScope, string, *Error) {
	rest := strings.TrimSpace(auth[len(AlgorithmSigV4):])
	values := map[string]string{}
	for _, part := range strings.Split(rest, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		eq := strings.IndexByte(part, '=')
		if eq <= 0 {
			return CredentialScope{}, "", incompleteError("malformed_authorization", messageMissingAuthParts)
		}
		name := strings.TrimSpace(part[:eq])
		val := strings.TrimSpace(part[eq+1:])
		if name == "" {
			return CredentialScope{}, "", incompleteError("malformed_authorization", messageMissingAuthParts)
		}
		if _, dup := values[name]; dup {
			return CredentialScope{}, "", incompleteError("duplicate_authorization_parameter", messageMissingAuthParts)
		}
		values[name] = val
	}
	credential := values["Credential"]
	signedHeaders := values["SignedHeaders"]
	signature := values["Signature"]
	if credential == "" || signedHeaders == "" || signature == "" {
		return CredentialScope{}, "", incompleteError("missing_authorization_parameter", messageMissingAuthParts)
	}
	scope, ok := ParseCredentialScope(credential)
	if !ok || scope.AccessKeyID == "" {
		return CredentialScope{}, "", incompleteError("invalid_credential_scope", messageMissingAuthParts)
	}
	return scope, strings.TrimSpace(r.Header.Get("X-Amz-Security-Token")), nil
}

func requestAuthorizationHeader(r *http.Request) (string, bool) {
	if r == nil {
		return "", false
	}
	for key, values := range r.Header {
		if !strings.EqualFold(key, "Authorization") {
			continue
		}
		if len(values) == 0 {
			return "", true
		}
		return values[0], true
	}
	return "", false
}

// ExtractS3PostCredential extracts the credential from decoded S3 browser POST
// form fields (used by enforcement when signature validation is disabled).
// Forms carrying signing/policy fields must be a complete SigV4 POST carrying a
// credential and algorithm; incomplete or unsupported (SigV2/SigV4a) forms are
// refused rather than treated as anonymous.
func ExtractS3PostCredential(fields map[string]string) (accessKeyID, sessionToken string, present bool, aerr *Error) {
	if len(fields) == 0 {
		return "", "", false, nil
	}
	lower := lowerCaseFields(fields)
	if !hasPostAuthFields(lower) {
		return "", "", false, nil
	}
	algorithm := strings.TrimSpace(lower["x-amz-algorithm"])
	if strings.EqualFold(algorithm, AlgorithmSigV4a) {
		return "", "", true, &Error{
			Kind:    KindUnsupportedAlgorithm,
			Message: messageUnsupportedAlgorithm,
			Reason:  "unsupported_sigv4a",
		}
	}
	if unsupportedPostAuthPresent(lower) {
		return "", "", true, incompleteError("presigned_post_unsupported_auth", messageIncompleteSignature)
	}
	policy := strings.TrimSpace(lower["policy"])
	credential := strings.TrimSpace(lower["x-amz-credential"])
	signature := strings.TrimSpace(lower["x-amz-signature"])
	amzDate := strings.TrimSpace(lower["x-amz-date"])
	if policy == "" || credential == "" || signature == "" || algorithm == "" || amzDate == "" {
		return "", "", true, incompleteError("presigned_post_missing_fields", messageIncompleteSignature)
	}
	if algorithm != AlgorithmSigV4 {
		return "", "", true, incompleteError("presigned_post_unsupported_algorithm", messageIncompleteSignature)
	}
	scope, ok := ParseCredentialScope(credential)
	if !ok || scope.AccessKeyID == "" || scope.Service != "s3" {
		return "", "", true, incompleteError("presigned_post_invalid_credential_scope", messageMissingAuthParts)
	}
	if _, err := time.Parse(amzDateLayout, amzDate); err != nil || len(amzDate) < 8 || amzDate[:8] != scope.Date {
		return "", "", true, incompleteError("presigned_post_date_mismatch", messageMissingDateHeader)
	}
	return scope.AccessKeyID, lower["x-amz-security-token"], true, nil
}
