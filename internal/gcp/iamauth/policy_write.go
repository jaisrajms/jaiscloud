package iamauth

import (
	"context"

	"jaiscloud/internal/gcp/policy"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

// ValidatePolicyWrite validates a policy write body (when write validation is
// enabled) and, when enforcement is active and the request carries an
// authenticated principal, rejects self-escalation grants that would give the
// caller permissions they do not already hold on the target resource.
func ValidatePolicyWrite(ctx context.Context, resources store.ResourceStore, nr *model.NormalizedRequest, resource Resource, body map[string]any) error {
	if !policy.WriteValidationEnabled() {
		return nil
	}
	if err := policy.ValidatePolicyBody(body); err != nil {
		return err
	}
	ac := AuthContextFromNormalized(nr)
	if ac == nil || ac.Principal.Kind == PrincipalAnonymous || !ac.Enforcement {
		return nil
	}
	// Only enforced callers can escalate; when enforcement is not active there
	// is no evaluator/authority to compare against.
	doc, err := policy.ParseBody(body)
	if err != nil {
		return err
	}
	evaluator := NewEvaluator(resources)
	for _, b := range doc.Bindings {
		escalating := false
		for _, member := range b.Members {
			if MatchMember(ac.Principal, member) || IsPublicMemberForEscalation(member) {
				escalating = true
				break
			}
		}
		if !escalating {
			continue
		}
		for _, permission := range evaluator.Catalog.PermissionsForRole(b.Role) {
			allowed, err := evaluator.PolicyAllows(ctx, ac.Principal, permission, resource)
			if err != nil || !allowed {
				return model.NewProviderError("PermissionDenied",
					"Permission denied: the caller cannot grant role '"+b.Role+"' on resource '"+resource.Name+"'",
					403).WithStatus("PERMISSION_DENIED")
			}
		}
	}
	return nil
}

// IsPublicMemberForEscalation reports whether a member grants to all callers.
func IsPublicMemberForEscalation(member string) bool {
	return member == "allUsers" || member == "allAuthenticatedUsers"
}

// ValidatePolicyWriteContext is the context-principal variant used by gRPC
// handlers (which receive the auth context on ctx rather than on a
// NormalizedRequest).
func ValidatePolicyWriteContext(ctx context.Context, resources store.ResourceStore, resource Resource, body map[string]any) error {
	if !policy.WriteValidationEnabled() {
		return nil
	}
	if err := policy.ValidatePolicyBody(body); err != nil {
		return err
	}
	ac, ok := AuthContextFrom(ctx)
	if !ok || ac == nil || ac.Principal.Kind == PrincipalAnonymous || !ac.Enforcement {
		return nil
	}
	doc, err := policy.ParseBody(body)
	if err != nil {
		return err
	}
	evaluator := NewEvaluator(resources)
	for _, b := range doc.Bindings {
		escalating := false
		for _, member := range b.Members {
			if MatchMember(ac.Principal, member) || IsPublicMemberForEscalation(member) {
				escalating = true
				break
			}
		}
		if !escalating {
			continue
		}
		for _, permission := range evaluator.Catalog.PermissionsForRole(b.Role) {
			allowed, err := evaluator.PolicyAllows(ctx, ac.Principal, permission, resource)
			if err != nil || !allowed {
				return model.NewProviderError("PermissionDenied",
					"Permission denied: the caller cannot grant role '"+b.Role+"' on resource '"+resource.Name+"'",
					403).WithStatus("PERMISSION_DENIED")
			}
		}
	}
	return nil
}

// FilterTestPermissionsNormalized filters testIamPermissions results for REST
// handlers when enforcement is active. With flags off (or enforcement off) it
// returns the input unchanged, preserving the default echo.
func FilterTestPermissionsNormalized(ctx context.Context, resources store.ResourceStore, nr *model.NormalizedRequest, service, action string, resource Resource, permissions []string) []string {
	ac := AuthContextFromNormalized(nr)
	if ac == nil || !ac.Enforcement {
		return permissions
	}
	return NewEvaluator(resources).FilterPermissions(ctx, ac.Principal, resource, permissions)
}

// AuthContextForRequest returns the auth context attached to either the
// normalized REST request or the incoming context (gRPC).
func AuthContextForRequest(ctx context.Context, nr *model.NormalizedRequest) *AuthContext {
	if nr != nil {
		if ac := AuthContextFromNormalized(nr); ac != nil {
			return ac
		}
	}
	if ctx != nil {
		if ac, ok := AuthContextFrom(ctx); ok {
			return ac
		}
	}
	return nil
}

// FilterTestPermissionsFor filters testIamPermissions for REST or gRPC
// handlers, selecting the auth context from either carrier. With enforcement
// off the input echoes unchanged.
func FilterTestPermissionsFor(ctx context.Context, resources store.ResourceStore, nr *model.NormalizedRequest, resource Resource, permissions []string) []string {
	ac := AuthContextForRequest(ctx, nr)
	if ac == nil || !ac.Enforcement {
		return permissions
	}
	return NewEvaluator(resources).FilterPermissions(ctx, ac.Principal, resource, permissions)
}
