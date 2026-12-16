package iamauth

import (
	"context"
	"strings"

	gcauth "jaiscloud/internal/gcp/auth"
	"jaiscloud/internal/gcp/identity"
	"jaiscloud/internal/model"

	"google.golang.org/grpc/metadata"
)

// GRPCAuthorizer is the gRPC counterpart of RESTServerAuthorizer: it resolves
// the principal from authorization metadata and authorizes mapped RPCs through
// the central AuthorizationService.
type GRPCAuthorizer struct {
	Service  *AuthorizationService
	Registry *Registry
	Verifier *gcauth.Verifier
	Mode     Mode
	Env      *AdapterEnv
}

// NewGRPCAuthorizer constructs the gRPC authorizer.
func NewGRPCAuthorizer(service *AuthorizationService, registry *Registry, verifier *gcauth.Verifier, mode Mode, env *AdapterEnv) *GRPCAuthorizer {
	return &GRPCAuthorizer{Service: service, Registry: registry, Verifier: verifier, Mode: mode, Env: env}
}

// IsGRPCNoAuthMethod reports explicitly exempt gRPC infrastructure methods
// (health, reflection, and the shared longrunning Operations admin surface).
func IsGRPCNoAuthMethod(fullMethod string) bool {
	switch {
	case strings.HasPrefix(fullMethod, "/grpc.health.v1.Health/"):
		return true
	case strings.HasPrefix(fullMethod, "/grpc.reflection.v1alpha.ServerReflection/"):
		return true
	case strings.HasPrefix(fullMethod, "/grpc.reflection.v1.ServerReflection/"):
		return true
	case strings.HasPrefix(fullMethod, "/google.longrunning.Operations/"):
		return true
	}
	return false
}

// BearerTokenFromIncoming returns the bearer token in incoming gRPC metadata.
func BearerTokenFromIncoming(ctx context.Context) string {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ""
	}
	for _, v := range md.Get("authorization") {
		if tok := identity.BearerToken(v); tok != "" {
			return tok
		}
	}
	return ""
}

// AuthorizeUnary authenticates and authorizes one unary or streaming RPC
// request message. It returns the augmented context, the resolved operation
// (for response-level permission filtering), and a provider error on denial.
func (a *GRPCAuthorizer) AuthorizeUnary(ctx context.Context, fullMethod string, req any) (context.Context, Resolution, *model.ProviderError) {
	if a == nil || !a.Mode.Active() {
		return ctx, Resolution{}, nil
	}
	if IsGRPCNoAuthMethod(fullMethod) {
		return ctx, Resolution{Operation: Operation{ID: fullMethod, Action: fullMethod, NoAuth: true}}, nil
	}
	token := BearerTokenFromIncoming(ctx)
	principal, cred, pe := ResolveGRPCCredential(ctx, token, a.Verifier, a.Mode.ValidateCredentials)
	if pe != nil {
		if a.Service != nil {
			pe = a.Service.LogAuthenticationFailure(ctx, grpcServiceOf(fullMethod), fullMethodAction(fullMethod), "grpc", "invalidCredentials", pe.Message)
		}
		return ctx, Resolution{}, pe
	}
	ac := &AuthContext{Principal: principal, Credential: cred, Enforcement: a.Mode.Enforcement}
	ctx = WithAuthContext(ctx, ac)
	if !a.Mode.Enforcement {
		return ctx, Resolution{}, nil
	}
	if a.Service == nil {
		return ctx, Resolution{}, PermissionDeniedError("", "*")
	}
	var (
		resolution Resolution
		err        error
	)
	if strings.HasPrefix(fullMethod, "/google.iam.v1.IAMPolicy/") {
		resolution, err = a.resolveIAMPolicy(ctx, fullMethod, iamPolicyResourceFromRequest(req))
	} else if a.Registry != nil {
		resolution, err = a.Registry.ResolveGRPC(ctx, a.Env, fullMethod, req)
	} else {
		resolution = Resolution{Operation: Operation{ID: fullMethod, Action: fullMethod}, Unmapped: true}
	}
	if err != nil {
		res := a.Service.FailClosed(ctx, principal, grpcServiceOf(fullMethod), fullMethodAction(fullMethod), "grpc", err.Error())
		return ctx, resolution, res.Error
	}
	result := a.Service.Authorize(ctx, principal, resolution, "grpc")
	if result.SoftDenied {
		ac.PolicyDenied = true
		return ctx, resolution, nil
	}
	if !result.Allowed {
		ac.PolicyDenied = true
		if result.Error != nil {
			return ctx, resolution, result.Error
		}
		return ctx, resolution, PermissionDeniedError("", "*")
	}
	return ctx, resolution, nil
}

func grpcServiceOf(fullMethod string) string {
	if len(fullMethod) > 1 {
		rest := strings.TrimPrefix(fullMethod, "/")
		if i := strings.IndexByte(rest, '/'); i > 0 {
			return rest[:i]
		}
	}
	return ""
}

func fullMethodAction(fullMethod string) string {
	if i := strings.LastIndexByte(fullMethod, '/'); i >= 0 {
		return fullMethod[i+1:]
	}
	return fullMethod
}

func iamPolicyResourceFromRequest(req any) string {
	if req == nil {
		return ""
	}
	type resourceGetter interface {
		GetResource() string
	}
	if g, ok := req.(resourceGetter); ok {
		return g.GetResource()
	}
	return ""
}

// FilterPermissionsForResolution filters requested permissions for a
// testIamPermissions resolution using the target resource carried in the
// resolution's first check.
func (a *GRPCAuthorizer) FilterPermissionsForResolution(ctx context.Context, principal Principal, resolution Resolution, permissions []string) []string {
	if a == nil || a.Service == nil {
		return nil
	}
	var resource Resource
	if len(resolution.Checks) > 0 {
		resource = resolution.Checks[0].Resource
	}
	if resource.Service == "" {
		resource.Service = resolution.Operation.Service
	}
	return a.Service.TestIamPermissions(ctx, principal, resolution.Operation.Service, resolution.Operation.Action, resource, permissions)
}
