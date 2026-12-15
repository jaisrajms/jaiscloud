package authz

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"

	"jaiscloud/internal/aws/authz/policy"
	"jaiscloud/internal/model"
)

// ResourcePolicyLookup returns the stored resource-based policy document for a
// resource ARN. An empty document (with nil error) means no policy is attached.
// Service providers implement this method over their own stores.
type ResourcePolicyLookup interface {
	ResourcePolicyDocument(ctx context.Context, resourceARN string) (string, error)
}

// ResourceTagLookup returns the tags attached to a resource ARN for
// aws:ResourceTag/* condition keys. A missing resource returns an empty map.
type ResourceTagLookup interface {
	ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error)
}

// ResourceTagProvider is the optional companion interface a resource-policy
// provider may implement so the filter can populate aws:ResourceTag keys per
// evaluated resource.
type ResourceTagProvider interface {
	TagsFor(ctx context.Context, action, resource string) (map[string]string, error)
}

// ResourcePolicyProviders dispatches resource-policy and resource-tag lookups
// to per-service providers registered by IAM namespace. Each service provider
// owns its own storage schema; this composite only adapts the stored document
// into the policy evaluator.
type ResourcePolicyProviders struct {
	mu     sync.RWMutex
	policy map[string]ResourcePolicyLookup
	tags   map[string]ResourceTagLookup
}

// NewResourcePolicyProviders constructs an empty composite provider.
func NewResourcePolicyProviders() *ResourcePolicyProviders {
	return &ResourcePolicyProviders{
		policy: map[string]ResourcePolicyLookup{},
		tags:   map[string]ResourceTagLookup{},
	}
}

// Register wires a provider for an IAM namespace (for example "sqs" or
// "secretsmanager"). The lookup may implement ResourcePolicyLookup,
// ResourceTagLookup or both; nil lookups are ignored.
func (p *ResourcePolicyProviders) Register(namespace string, lookup any) {
	if p == nil || lookup == nil {
		return
	}
	namespace = strings.ToLower(strings.TrimSpace(namespace))
	if namespace == "" {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if pl, ok := lookup.(ResourcePolicyLookup); ok {
		p.policy[namespace] = pl
	}
	if tl, ok := lookup.(ResourceTagLookup); ok {
		p.tags[namespace] = tl
	}
}

func actionNamespace(action string) string {
	if i := strings.IndexByte(action, ':'); i > 0 {
		return strings.ToLower(action[:i])
	}
	return ""
}

func resourceService(resource string) string {
	if !strings.HasPrefix(resource, "arn:") {
		return ""
	}
	parts := strings.SplitN(resource, ":", 6)
	if len(parts) != 6 {
		return ""
	}
	return strings.ToLower(parts[2])
}

func (p *ResourcePolicyProviders) lookupFor(action, resource string) (ResourcePolicyLookup, ResourceTagLookup) {
	if p == nil {
		return nil, nil
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	ns := actionNamespace(action)
	pl := p.policy[ns]
	tl := p.tags[ns]
	if pl == nil || tl == nil {
		if svc := resourceService(resource); svc != "" {
			if pl == nil {
				pl = p.policy[svc]
			}
			if tl == nil {
				tl = p.tags[svc]
			}
		}
	}
	return pl, tl
}

// PoliciesFor implements policy.ResourcePolicyProvider.
func (p *ResourcePolicyProviders) PoliciesFor(ctx context.Context, req policy.Request) ([]policy.Policy, error) {
	if p == nil || req.Resource == "" || req.Resource == "*" {
		return nil, nil
	}
	lookup, _ := p.lookupFor(req.Action, req.Resource)
	if lookup == nil {
		return nil, nil
	}
	raw, err := lookup.ResourcePolicyDocument(ctx, req.Resource)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	identity := policy.PolicyIdentity{
		Kind: policy.PolicyKindResource,
		ARN:  req.Resource,
		Name: "resource policy",
	}
	parsed, err := policy.ParsePolicy(raw, identity)
	if err != nil {
		return nil, fmt.Errorf("resource policy for %s: %w", req.Resource, err)
	}
	return []policy.Policy{parsed}, nil
}

// TagsFor implements ResourceTagProvider. Lookup failures degrade to no tags so
// positive aws:ResourceTag conditions fail closed.
func (p *ResourcePolicyProviders) TagsFor(ctx context.Context, action, resource string) (map[string]string, error) {
	if p == nil || resource == "" || resource == "*" {
		return nil, nil
	}
	_, lookup := p.lookupFor(action, resource)
	if lookup == nil {
		return nil, nil
	}
	return lookup.ResourceTagsForARN(ctx, resource)
}

// ServiceCallAuthorizer evaluates in-process service-to-service calls (for
// example SNS delivering to SQS or S3 fan-out to SNS) through the same IAM
// policy filter used for client requests, with a service principal and
// aws:SourceArn/aws:SourceAccount condition context.
type ServiceCallAuthorizer struct {
	Filter *Filter
}

// NewServiceCallAuthorizer constructs a service-call authorizer over filter.
func NewServiceCallAuthorizer(filter *Filter) *ServiceCallAuthorizer {
	return &ServiceCallAuthorizer{Filter: filter}
}

// AuthorizeServiceCall authorizes one internal call. It returns nil when the
// filter is not configured (enforcement disabled) or the call is allowed. A
// hard denial is returned as an AccessDeniedException ProviderError.
func (a *ServiceCallAuthorizer) AuthorizeServiceCall(
	ctx context.Context,
	service, action string,
	params map[string]any,
	accountID, region, sourceArn, sourceAccount, servicePrincipal, requestID string,
) error {
	if a == nil || a.Filter == nil {
		return nil
	}
	if strings.TrimSpace(servicePrincipal) == "" {
		return nil
	}
	req := Request{
		Service:          service,
		Action:           action,
		Params:           params,
		AccountID:        accountID,
		Region:           region,
		SourceArn:        sourceArn,
		SourceAccount:    sourceAccount,
		ServicePrincipal: servicePrincipal,
		ViaAWSService:    true,
	}
	principal := Principal{
		Kind:    PrincipalService,
		Service: servicePrincipal,
		ARN:     servicePrincipal,
	}
	res := a.Filter.Authorize(ctx, FilterInput{
		Request:   req,
		Principal: principal,
		RequestID: requestID,
	})
	if res.Allowed {
		return nil
	}
	denial := Denial{
		Action:       action,
		Resource:     "*",
		EvalDecision: "implicitDeny",
		PolicyType:   "resource-based policy",
		Reason:       "because no resource-based policy allows the service principal",
	}
	if len(res.Denials) > 0 {
		denial = res.Denials[0]
	}
	return model.NewProviderError("AccessDeniedException", denial.Message, http.StatusForbidden)
}
