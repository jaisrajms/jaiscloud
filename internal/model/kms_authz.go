package model

import (
	"context"
	"strings"
)

// KMSCall describes a KMS operation an AWS service performs internally on
// behalf of the request caller (for example SSM decrypting a SecureString
// parameter or Secrets Manager encrypting/decrypting a secret value).
type KMSCall struct {
	// Service is the calling AWS service ("ssm" or "secretsmanager").
	Service string
	// Action is the KMS IAM action (for example "kms:Decrypt").
	Action string
	// KeyID is the key ID, ARN or alias used for the KMS operation.
	KeyID string
	// Region and AccountID scope key resolution and the caller account.
	Region    string
	AccountID string
	// EncryptionContext is the service encryption context passed to KMS.
	EncryptionContext map[string]string
}

// KMSAuthorizer evaluates one internal KMS call for the authenticated request
// principal. It returns nil when the call is allowed, or an error (typically a
// *ProviderError with a KMS or service error code) when it is refused.
type KMSAuthorizer func(ctx context.Context, call KMSCall) error

type kmsAuthorizerContextKey struct{}

// ContextWithKMSAuthorizer attaches an internal KMS authorizer to ctx for
// nested provider calls (for example the SSM /aws/reference/secretsmanager/
// bridge invoking Secrets Manager decryption).
func ContextWithKMSAuthorizer(ctx context.Context, authorizer KMSAuthorizer) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if authorizer == nil {
		return ctx
	}
	return context.WithValue(ctx, kmsAuthorizerContextKey{}, authorizer)
}

// KMSAuthorizerFromContext returns the KMS authorizer attached to ctx, if any.
func KMSAuthorizerFromContext(ctx context.Context) KMSAuthorizer {
	if ctx == nil {
		return nil
	}
	authorizer, _ := ctx.Value(kmsAuthorizerContextKey{}).(KMSAuthorizer)
	return authorizer
}

// AuthorizeKMSCall evaluates an internal KMS call using the request-scoped
// authorizer on nr (when present) or the one attached to ctx. When no
// authorizer is configured (IAM enforcement disabled) or the call has no KMS
// key reference, the call is allowed unchanged.
func AuthorizeKMSCall(ctx context.Context, nr *NormalizedRequest, call KMSCall) error {
	authorizer := KMSAuthorizerFromContext(ctx)
	if nr != nil && nr.AuthorizeKMS != nil {
		authorizer = nr.AuthorizeKMS
	}
	if authorizer == nil {
		return nil
	}
	call.Action = strings.TrimSpace(call.Action)
	call.KeyID = strings.TrimSpace(call.KeyID)
	if call.Action == "" || call.KeyID == "" {
		return nil
	}
	if nr != nil {
		if call.AccountID == "" {
			call.AccountID = nr.AccountID
		}
		if call.Region == "" {
			call.Region = nr.Region
		}
		if call.Service == "" {
			call.Service = nr.Service
		}
	}
	return authorizer(ctx, call)
}
