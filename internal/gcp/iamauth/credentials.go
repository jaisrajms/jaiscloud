package iamauth

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"

	gcauth "jaiscloud/internal/gcp/auth"
	"jaiscloud/internal/gcp/identity"
	"jaiscloud/internal/gcp/serviceaccount"
	"jaiscloud/internal/model"
)

// UnauthenticatedError is the canonical 401 gRPC/REST authentication failure.
func UnauthenticatedError(message string) *model.ProviderError {
	if message == "" {
		message = "Request had invalid authentication credentials."
	}
	return model.NewProviderError("Unauthenticated", message, 401).WithStatus("UNAUTHENTICATED")
}

// PermissionDeniedError is the canonical 403 GCP IAM denial. Adapters may wrap
// it with a more specific message.
func PermissionDeniedError(permission, resource string) *model.ProviderError {
	if resource == "" {
		resource = "*"
	}
	return model.NewProviderError("PermissionDenied",
		"Permission '"+permission+"' denied on resource '"+resource+"' (or it may not exist).",
		403).WithStatus("PERMISSION_DENIED")
}

// PrincipalFromVerified converts a validated token into the policy principal.
func PrincipalFromVerified(cred *gcauth.VerifiedCredential, source string) Principal {
	if cred == nil {
		return AnonymousPrincipal()
	}
	email := cred.Email
	if email == "" {
		email = cred.Subject
	}
	kind := PrincipalUser
	if strings.HasSuffix(email, ".gserviceaccount.com") || serviceaccount.ProjectFromEmail(email) != "" {
		kind = PrincipalServiceAccount
	}
	return Principal{
		Kind:           kind,
		Email:          email,
		Project:        cred.ProjectID,
		Authenticated:  true,
		Validated:      true,
		AccessBoundary: cred.AccessBoundary,
		TokenSource:    source,
	}
}

// ResolveRESTCredential resolves the REST request principal. When validation is
// enabled an invalid presented credential returns an UNAUTHENTICATED error;
// absence resolves to the anonymous principal. When validation is off the
// claims are decoded without verification (AWS-equivalent enforcement-only
// behavior), and no token resolves to anonymous.
func ResolveRESTCredential(ctx context.Context, r *http.Request, verifier *gcauth.Verifier, validate bool) (Principal, *Credential, *model.ProviderError) {
	var token string
	if r != nil {
		token = identity.BearerToken(r.Header.Get("Authorization"))
	}
	if token == "" {
		return AnonymousPrincipal(), nil, nil
	}
	if validate {
		if verifier == nil {
			return AnonymousPrincipal(), nil, UnauthenticatedError("credential validation is not configured")
		}
		cred, err := verifier.VerifyAccessToken(ctx, token)
		if err != nil {
			return AnonymousPrincipal(), nil, UnauthenticatedError(err.Error())
		}
		p := PrincipalFromVerified(cred, "rest")
		return p, &Credential{Token: token, Validated: true, Principal: p}, nil
	}
	p := decodeUnverifiedPrincipal(token, "rest")
	return p, &Credential{Token: token, Validated: false, Principal: p}, nil
}

// ResolveGRPCCredential resolves the gRPC principal from authorization metadata.
func ResolveGRPCCredential(ctx context.Context, token string, verifier *gcauth.Verifier, validate bool) (Principal, *Credential, *model.ProviderError) {
	if token == "" {
		return AnonymousPrincipal(), nil, nil
	}
	if validate {
		if verifier == nil {
			return AnonymousPrincipal(), nil, UnauthenticatedError("credential validation is not configured")
		}
		cred, err := verifier.VerifyAccessToken(ctx, token)
		if err != nil {
			return AnonymousPrincipal(), nil, UnauthenticatedError(err.Error())
		}
		p := PrincipalFromVerified(cred, "grpc")
		return p, &Credential{Token: token, Validated: true, Principal: p}, nil
	}
	p := decodeUnverifiedPrincipal(token, "grpc")
	return p, &Credential{Token: token, Validated: false, Principal: p}, nil
}

type unverifiedClaims struct {
	Email          string           `json:"email"`
	Subject        string           `json:"sub"`
	ProjectID      string           `json:"project_id"`
	AccessBoundary []map[string]any `json:"access_boundary"`
}

func decodeUnverifiedPrincipal(token, source string) Principal {
	parts := strings.Split(token, ".")
	if len(parts) < 2 {
		return AnonymousPrincipal()
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		// Retry with padding for tokens emitted by other emulator helpers.
		raw, err = base64.URLEncoding.DecodeString(parts[1])
		if err != nil {
			return AnonymousPrincipal()
		}
	}
	var c unverifiedClaims
	if json.Unmarshal(raw, &c) != nil {
		return AnonymousPrincipal()
	}
	email := c.Email
	if email == "" {
		email = c.Subject
	}
	if email == "" {
		return AnonymousPrincipal()
	}
	kind := PrincipalUser
	if strings.HasSuffix(email, ".gserviceaccount.com") || serviceaccount.ProjectFromEmail(email) != "" {
		kind = PrincipalServiceAccount
	}
	return Principal{
		Kind:           kind,
		Email:          email,
		Project:        c.ProjectID,
		Authenticated:  true,
		Validated:      false,
		AccessBoundary: c.AccessBoundary,
		TokenSource:    source,
	}
}
