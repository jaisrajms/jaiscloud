package authz

import (
	"context"
	"sync"

	"jaiscloud/internal/aws/authz/policy"
)

// ResourcePolicyProviderFunc adapts a function to policy.ResourcePolicyProvider.
type ResourcePolicyProviderFunc func(ctx context.Context, req policy.Request) ([]policy.Policy, error)

// PoliciesFor implements policy.ResourcePolicyProvider.
func (f ResourcePolicyProviderFunc) PoliciesFor(ctx context.Context, req policy.Request) ([]policy.Policy, error) {
	if f == nil {
		return nil, nil
	}
	return f(ctx, req)
}

// ResourcePolicyRegistry fans resource-based policy lookups out to every
// registered service provider. A provider returns only policies that apply to
// the request resource/action; providers are independent so one service's
// provider never needs to know about another.
type ResourcePolicyRegistry struct {
	mu        sync.RWMutex
	providers []policy.ResourcePolicyProvider
}

// NewResourcePolicyRegistry constructs an empty registry.
func NewResourcePolicyRegistry(providers ...policy.ResourcePolicyProvider) *ResourcePolicyRegistry {
	r := &ResourcePolicyRegistry{}
	for _, p := range providers {
		r.Register(p)
	}
	return r
}

// Register adds a provider. Nil providers are ignored.
func (r *ResourcePolicyRegistry) Register(p policy.ResourcePolicyProvider) {
	if r == nil || p == nil {
		return
	}
	r.mu.Lock()
	r.providers = append(r.providers, p)
	r.mu.Unlock()
}

// PoliciesFor collects resource-based policies from all registered providers.
// Errors from any provider fail closed.
func (r *ResourcePolicyRegistry) PoliciesFor(ctx context.Context, req policy.Request) ([]policy.Policy, error) {
	if r == nil {
		return nil, nil
	}
	r.mu.RLock()
	providers := append([]policy.ResourcePolicyProvider(nil), r.providers...)
	r.mu.RUnlock()
	var out []policy.Policy
	for _, p := range providers {
		policies, err := p.PoliciesFor(ctx, req)
		if err != nil {
			return nil, err
		}
		out = append(out, policies...)
	}
	return out, nil
}

// ResourceOwnerAccount implements policy.ResourceOwnerProvider by asking each
// registered provider that supports resource-owner lookup. The first non-empty
// owner wins and errors fail closed.
func (r *ResourcePolicyRegistry) ResourceOwnerAccount(ctx context.Context, resource string) (string, error) {
	if r == nil {
		return "", nil
	}
	r.mu.RLock()
	providers := append([]policy.ResourcePolicyProvider(nil), r.providers...)
	r.mu.RUnlock()
	for _, p := range providers {
		if ownerProvider, ok := p.(policy.ResourceOwnerProvider); ok {
			owner, err := ownerProvider.ResourceOwnerAccount(ctx, resource)
			if err != nil {
				return "", err
			}
			if owner != "" {
				return owner, nil
			}
		}
	}
	return "", nil
}

// TagsFor implements ResourceTagProvider by collecting resource tags from any
// registered providers that support tag lookup (for example the data-service
// ResourcePolicyProviders composite).
func (r *ResourcePolicyRegistry) TagsFor(ctx context.Context, action, resource string) (map[string]string, error) {
	if r == nil {
		return nil, nil
	}
	r.mu.RLock()
	providers := append([]policy.ResourcePolicyProvider(nil), r.providers...)
	r.mu.RUnlock()
	out := map[string]string{}
	for _, p := range providers {
		tp, ok := p.(ResourceTagProvider)
		if !ok {
			continue
		}
		tags, err := tp.TagsFor(ctx, action, resource)
		if err != nil {
			return nil, err
		}
		for k, v := range tags {
			out[k] = v
		}
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

// RequiresResourcePolicyAllow reports whether any registered provider requires
// a matching resource-policy allow for the request.
func (r *ResourcePolicyRegistry) RequiresResourcePolicyAllow(ctx context.Context, req policy.Request) bool {
	if r == nil {
		return false
	}
	r.mu.RLock()
	providers := append([]policy.ResourcePolicyProvider(nil), r.providers...)
	r.mu.RUnlock()
	for _, p := range providers {
		if reqp, ok := p.(interface {
			RequiresResourcePolicyAllow(context.Context, policy.Request) bool
		}); ok && reqp.RequiresResourcePolicyAllow(ctx, req) {
			return true
		}
	}
	return false
}

// FieldAuthorizer answers additional single-action authorization questions for
// a request already authorized by the enforcement filter (response-field gates
// such as Lambda's returnedOnlyIf Tags).
type FieldAuthorizer interface {
	AllowsField(ctx context.Context, action, resource string) bool
}

type fieldAuthorizerFunc func(ctx context.Context, action, resource string) bool

func (f fieldAuthorizerFunc) AllowsField(ctx context.Context, action, resource string) bool {
	if f == nil {
		return false
	}
	return f(ctx, action, resource)
}

// NewFieldAuthorizer builds a FieldAuthorizer bound to filter, input and the
// service/resource resolution of one authorized request.
func NewFieldAuthorizer(filter *Filter, input FilterInput) FieldAuthorizer {
	if filter == nil {
		return nil
	}
	return fieldAuthorizerFunc(func(ctx context.Context, action, resource string) bool {
		return filter.AllowsAction(ctx, input, action, resource)
	})
}

type fieldAuthorizerContextKey struct{}

// ContextWithFieldAuthorizer stores a FieldAuthorizer on a request context.
// Providers that need returnedOnlyIf field gating read it from the raw
// request context, never from serialized request parameters.
func ContextWithFieldAuthorizer(ctx context.Context, authorizer FieldAuthorizer) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if authorizer == nil {
		return ctx
	}
	return context.WithValue(ctx, fieldAuthorizerContextKey{}, authorizer)
}

// FieldAuthorizerFromContext returns the FieldAuthorizer attached to ctx, if any.
func FieldAuthorizerFromContext(ctx context.Context) FieldAuthorizer {
	if ctx == nil {
		return nil
	}
	fa, _ := ctx.Value(fieldAuthorizerContextKey{}).(FieldAuthorizer)
	return fa
}
