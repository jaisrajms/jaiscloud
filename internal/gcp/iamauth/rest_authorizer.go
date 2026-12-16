package iamauth

import (
	"context"
	"net/http"

	gcauth "jaiscloud/internal/gcp/auth"
	"jaiscloud/internal/gcp/identity"
	"jaiscloud/internal/model"
)

// RESTOptions configures the REST request authorizer.
type RESTOptions struct {
	Service               *AuthorizationService
	Registry              *Registry
	Verifier              *gcauth.Verifier
	Mode                  Mode
	Env                   *AdapterEnv
	DefaultProject        string
	DefaultServiceAccount string
}

// RESTServerAuthorizer implements the gateway RequestAuthorizer seam for the
// GCP HTTP transport. It is installed only when validation or enforcement is
// enabled and is a no-op if its Mode is inactive.
type RESTServerAuthorizer struct {
	service               *AuthorizationService
	registry              *Registry
	verifier              *gcauth.Verifier
	mode                  Mode
	env                   *AdapterEnv
	noAuth                *NoAuthRegistry
	defaultProject        string
	defaultServiceAccount string
}

// NewRESTServerAuthorizer builds the REST authorizer.
func NewRESTServerAuthorizer(opts RESTOptions) *RESTServerAuthorizer {
	a := &RESTServerAuthorizer{
		service:               opts.Service,
		registry:              opts.Registry,
		verifier:              opts.Verifier,
		mode:                  opts.Mode,
		env:                   opts.Env,
		defaultProject:        opts.DefaultProject,
		defaultServiceAccount: opts.DefaultServiceAccount,
	}
	if opts.Registry != nil {
		a.noAuth = opts.Registry.NoAuth()
	}
	if a.noAuth == nil {
		a.noAuth = NewNoAuthRegistry()
	}
	if a.env == nil {
		a.env = &AdapterEnv{}
	}
	return a
}

// AuthorizeRequest implements gateway.RequestAuthorizer.
func (a *RESTServerAuthorizer) AuthorizeRequest(r *http.Request, body []byte, nr *model.NormalizedRequest) *model.ProviderError {
	if a == nil || !a.mode.Active() || r == nil || nr == nil {
		return nil
	}
	if nr.Origin != "" && nr.Origin != model.OriginWire {
		// Internal and UI dispatches are not wire credentials; internal
		// service-principal authorization is evaluated separately.
		return nil
	}
	if a.noAuth != nil && a.noAuth.Match(r.Method, r.URL.Path) {
		return nil
	}
	if nr.Raw == nil {
		nr.Raw = r
	}
	service := nr.Service
	action := nr.Action
	principal, cred, pe := ResolveRESTCredential(r.Context(), r, a.verifier, a.mode.ValidateCredentials)
	if pe != nil {
		if a.service != nil {
			return a.service.LogAuthenticationFailure(r.Context(), service, action, "rest", "invalidCredentials", pe.Message)
		}
		return pe
	}
	ac := &AuthContext{Principal: principal, Credential: cred, Enforcement: a.mode.Enforcement}
	SetAuthContextOnNormalized(nr, ac)
	// Also attach to the live request context for providers/hooks that derive
	// it from nr.Raw.
	*r = *r.WithContext(WithAuthContext(r.Context(), ac))
	if !a.mode.Enforcement {
		return nil
	}
	if a.service == nil {
		return PermissionDeniedError("", "*")
	}
	resolution, err := a.resolve(r.Context(), nr)
	if err != nil {
		res := a.service.FailClosed(r.Context(), principal, service, action, "rest", err.Error())
		ac.PolicyDenied = true
		SetAuthContextOnNormalized(nr, ac)
		return res.Error
	}
	result := a.service.Authorize(r.Context(), principal, resolution, "rest")
	if result.SoftDenied {
		ac.PolicyDenied = true
		SetAuthContextOnNormalized(nr, ac)
		return nil
	}
	if !result.Allowed {
		ac.PolicyDenied = true
		SetAuthContextOnNormalized(nr, ac)
		if result.Error != nil {
			return result.Error
		}
		return PermissionDeniedError("", "*")
	}
	return nil
}

func (a *RESTServerAuthorizer) resolve(ctx context.Context, nr *model.NormalizedRequest) (Resolution, error) {
	if a.registry == nil {
		return Resolution{Operation: Operation{Service: nr.Service, Action: nr.Action}, Unmapped: true}, nil
	}
	adapter, ok := a.registry.Adapter(nr.Service)
	if !ok {
		return Resolution{Operation: Operation{Service: nr.Service, Action: nr.Action}, Unmapped: true}, nil
	}
	resolver, ok := adapter.(RESTResolver)
	if !ok {
		return Resolution{Operation: Operation{Service: nr.Service, Action: nr.Action}, Unmapped: true}, nil
	}
	return resolver.ResolveREST(ctx, a.env, nr)
}

// DecorateAuthorizationError preserves the codec-encoded GCP error envelope.
// Any 401/403 provider error already carries the canonical status string.
func (a *RESTServerAuthorizer) DecorateAuthorizationError(nr *model.NormalizedRequest, perr *model.ProviderError, status int, headers http.Header, body []byte) (int, http.Header, []byte) {
	return status, headers, body
}

var _ = identity.BearerToken
