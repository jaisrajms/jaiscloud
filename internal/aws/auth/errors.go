package auth

import "fmt"

// ErrorKind classifies an authentication failure so the adapter can map it to
// the error vocabulary of the protocol the request used.
type ErrorKind uint8

const (
	// KindIncomplete is a malformed or incomplete SigV4 request (missing
	// Authorization parts, signed host, or presign parameters).
	KindIncomplete ErrorKind = iota + 1
	// KindUnsupportedAlgorithm is an explicitly unsupported signing algorithm.
	KindUnsupportedAlgorithm
	// KindInvalidAccessKey is an unknown or inactive credential.
	KindInvalidAccessKey
	// KindInvalidToken is a credential presented with a missing, wrong, or
	// unexpected session token.
	KindInvalidToken
	// KindExpiredCredential is a matching STS session credential past its
	// expiration.
	KindExpiredCredential
	// KindSignatureMismatch is a signature that does not verify.
	KindSignatureMismatch
	// KindExpiredSignature is a header signature or presigned URL past its
	// validity window.
	KindExpiredSignature
	// KindNotYetValid is a signature whose signing time is too far in the
	// future.
	KindNotYetValid
	// KindScopeMismatch is a credential-scope date, region, or service that
	// does not match the request.
	KindScopeMismatch
	// KindPayloadMismatch is an S3 payload whose bytes do not match the
	// signed x-amz-content-sha256 digest.
	KindPayloadMismatch
	// KindChecksumMismatch is a streaming upload whose trailing checksum does
	// not match the decoded payload.
	KindChecksumMismatch
	// KindIncompleteBody is a truncated or malformed aws-chunked body.
	KindIncompleteBody
	// KindAccessDenied is an authentication-stage denial with a specific
	// client-facing message (for example a presigned POST policy failure).
	KindAccessDenied
	// KindEntityTooSmall and KindEntityTooLarge are presigned POST
	// content-length-range policy failures.
	KindEntityTooSmall
	KindEntityTooLarge
)

// Error is a structured authentication failure. Message is client-facing AWS
// wording; Reason is a structured label for server logs and never contains a
// secret or session token.
type Error struct {
	Kind        ErrorKind
	Message     string
	Reason      string
	AccessKeyID string
}

func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("aws auth: %s: %s", e.Reason, e.Message)
}

const (
	messageInvalidSecurityToken       = "The security token included in the request is invalid."
	messageExpiredToken               = "The security token included in the request has expired."
	messageSignatureMismatch          = "The request signature we calculated does not match the signature you provided. Check your AWS Secret Access Key and signing method. Consult the service documentation for details."
	messageIncompleteSignature        = "The request signature does not conform to AWS standards."
	messageMissingAuthParts           = "Authorization header requires 'Credential' (in the form <access key>/<date>/<region>/<service>/aws4_request), 'SignedHeaders' and 'Signature' parameters."
	messageMissingSigV4aAuthParts     = "Authorization header requires 'Credential' (in the form <access key>/<date>/<service>/aws4_request), 'SignedHeaders' and 'Signature' parameters."
	messageMissingHostHeader          = "'Host' or ':authority' must be a 'SignedHeader' in the AWS Authorization."
	messageMissingDateHeader          = "Authorization header requires existence of either a 'X-Amz-Date' or a 'Date' header."
	messageUnsupportedAlgorithm       = "The authorization mechanism you have provided is not supported."
	messageInvalidPresignExpiry       = "Presigned request requires X-Amz-Expires between 1 and 604800."
	messageInvalidPresignAlg          = "Presigned request requires X-Amz-Algorithm=AWS4-HMAC-SHA256 or AWS4-ECDSA-P256-SHA256."
	messageMissingRegionSet           = "SigV4a requests require an X-Amz-Region-Set header or query parameter."
	messageInvalidRegionSet           = "X-Amz-Region-Set must be a comma-separated list of AWS regions or wildcard patterns."
	messageUnsupportedSigV4aStreaming = "AWS SigV4a aws-chunked streaming uploads are not supported."
	messageInvalidPayloadHash         = "x-amz-content-sha256 must be a SHA-256 hex digest or a valid AWS payload marker."
	messagePayloadMismatch            = "The provided 'x-amz-content-sha256' header does not match what was computed."
	messageAccessDenied               = "Access Denied"
	messageIncompleteBody             = "You did not provide the number of bytes specified by the Content-Length HTTP header."
)

func invalidAccessKeyError(accessKeyID, reason string) *Error {
	return &Error{
		Kind:        KindInvalidAccessKey,
		Message:     messageInvalidSecurityToken,
		Reason:      reason,
		AccessKeyID: accessKeyID,
	}
}

func invalidTokenError(accessKeyID, reason string) *Error {
	return &Error{
		Kind:        KindInvalidToken,
		Message:     messageInvalidSecurityToken,
		Reason:      reason,
		AccessKeyID: accessKeyID,
	}
}

func expiredCredentialError(accessKeyID string) *Error {
	return &Error{
		Kind:        KindExpiredCredential,
		Message:     messageExpiredToken,
		Reason:      "expired_session",
		AccessKeyID: accessKeyID,
	}
}

func accessDeniedError(message, reason string) *Error {
	if message == "" {
		message = messageAccessDenied
	}
	return &Error{Kind: KindAccessDenied, Message: message, Reason: reason}
}
