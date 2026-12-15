package authz

import (
	"context"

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
