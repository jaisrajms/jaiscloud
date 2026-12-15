package authz

import (
	"context"
	"fmt"
	"net/http"
	"reflect"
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

// ResourceTagRequestProvider optionally supplies split primary/object/bucket
// tags for an action/resource with the full request (for example S3 versioned
// object tags and bucket tags).
type ResourceTagRequestProvider interface {
	TagsForRequest(ctx context.Context, action, resource string, req Request) (tags, objectTags, bucketTags map[string]string, handled bool, err error)
}

// RequiresResourcePolicyAllowProvider reports whether a resource type always
// requires a matching resource-policy allow (KMS keys do, for example).
type RequiresResourcePolicyAllowProvider interface {
	RequiresResourcePolicyAllow(ctx context.Context, req policy.Request) bool
}

type resourcePolicyEntry struct {
	namespace string // empty means applicable to every service
	// crossService marks a generic tag lookup registered via RegisterTagLookup
	// (for example the Resource Groups Tagging store). Cross-service tags have
	// lower precedence than service-provider tags on key conflicts.
	crossService bool
	policy       policy.ResourcePolicyProvider
	doc          ResourcePolicyLookup
	tagLookup    ResourceTagLookup
	tags         ResourceTagProvider
	owner        policy.ResourceOwnerProvider
	requires     RequiresResourcePolicyAllowProvider
}

// resourcePolicyCore is the single, transport-neutral registry implementation
// shared by ResourcePolicyRegistry and ResourcePolicyProviders.
type resourcePolicyCore struct {
	mu      sync.RWMutex
	entries []resourcePolicyEntry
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

func normalizeNamespace(namespace string) string {
	namespace = strings.ToLower(strings.TrimSpace(namespace))
	switch namespace {
	case "eventbridge":
		return "events"
	case "cloudwatchlogs":
		return "logs"
	case "es":
		return "es"
	}
	return namespace
}

func (c *resourcePolicyCore) registerNamespace(namespace string, lookup any) {
	if c == nil || lookup == nil {
		return
	}
	namespace = normalizeNamespace(namespace)
	if namespace == "" {
		return
	}
	entry := resourcePolicyEntry{namespace: namespace}
	matched := false
	if p, ok := lookup.(policy.ResourcePolicyProvider); ok {
		entry.policy = p
		matched = true
	}
	if d, ok := lookup.(ResourcePolicyLookup); ok && entry.policy == nil {
		entry.doc = d
		matched = true
	}
	if tl, ok := lookup.(ResourceTagLookup); ok {
		entry.tagLookup = tl
		matched = true
	}
	if tp, ok := lookup.(ResourceTagProvider); ok && entry.tagLookup == nil {
		entry.tags = tp
		matched = true
	}
	if o, ok := lookup.(policy.ResourceOwnerProvider); ok {
		entry.owner = o
		matched = true
	}
	if r, ok := lookup.(RequiresResourcePolicyAllowProvider); ok {
		entry.requires = r
		matched = true
	}
	if !matched {
		return
	}
	c.appendEntry(entry)
}

func sameProviderInstance(a, b any) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	va, vb := reflect.ValueOf(a), reflect.ValueOf(b)
	if va.Type() != vb.Type() {
		return false
	}
	if !va.Type().Comparable() {
		return false
	}
	return va.Interface() == vb.Interface()
}

func sameResourcePolicyEntry(a, b resourcePolicyEntry) bool {
	if a.namespace != b.namespace || a.crossService != b.crossService {
		return false
	}
	return sameProviderInstance(a.policy, b.policy) &&
		sameProviderInstance(a.doc, b.doc) &&
		sameProviderInstance(a.tagLookup, b.tagLookup) &&
		sameProviderInstance(a.tags, b.tags) &&
		sameProviderInstance(a.owner, b.owner) &&
		sameProviderInstance(a.requires, b.requires)
}

func (c *resourcePolicyCore) appendEntry(entry resourcePolicyEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, existing := range c.entries {
		if sameResourcePolicyEntry(existing, entry) {
			return
		}
	}
	c.entries = append(c.entries, entry)
}

func (c *resourcePolicyCore) registerProvider(namespace string, p policy.ResourcePolicyProvider) {
	if c == nil || p == nil {
		return
	}
	namespace = normalizeNamespace(namespace)
	entry := resourcePolicyEntry{namespace: namespace, policy: p}
	if tp, ok := p.(ResourceTagProvider); ok {
		entry.tags = tp
	}
	if tl, ok := p.(ResourceTagLookup); ok && entry.tags == nil {
		entry.tagLookup = tl
	}
	if o, ok := p.(policy.ResourceOwnerProvider); ok {
		entry.owner = o
	}
	if r, ok := p.(RequiresResourcePolicyAllowProvider); ok {
		entry.requires = r
	}
	c.appendEntry(entry)
}

func (c *resourcePolicyCore) snapshot() []resourcePolicyEntry {
	if c == nil {
		return nil
	}
	c.mu.RLock()
	entries := append([]resourcePolicyEntry(nil), c.entries...)
	c.mu.RUnlock()
	return entries
}

func (c *resourcePolicyCore) policiesFor(ctx context.Context, req policy.Request) ([]policy.Policy, error) {
	if c == nil || req.Resource == "" || req.Resource == "*" {
		return nil, nil
	}
	ns := actionNamespace(req.Action)
	resSvc := resourceService(req.Resource)
	var out []policy.Policy
	for _, entry := range c.snapshot() {
		if entry.namespace != "" && entry.namespace != ns && entry.namespace != resSvc {
			continue
		}
		if entry.policy != nil {
			policies, err := entry.policy.PoliciesFor(ctx, req)
			if err != nil {
				return nil, err
			}
			out = append(out, policies...)
			continue
		}
		if entry.doc == nil {
			continue
		}
		raw, err := entry.doc.ResourcePolicyDocument(ctx, req.Resource)
		if err != nil {
			return nil, err
		}
		if strings.TrimSpace(raw) == "" {
			continue
		}
		identity := policy.PolicyIdentity{
			Kind:      policy.PolicyKindResource,
			ARN:       req.Resource,
			Name:      "resource policy",
			AccountID: arnResourceAccount(req.Resource),
		}
		parsed, err := policy.ParsePolicy(raw, identity)
		if err != nil {
			return nil, fmt.Errorf("resource policy for %s: %w", req.Resource, err)
		}
		out = append(out, parsed)
	}
	return out, nil
}

func arnResourceAccount(resource string) string {
	if !strings.HasPrefix(resource, "arn:") {
		return ""
	}
	parts := strings.SplitN(resource, ":", 6)
	if len(parts) != 6 {
		return ""
	}
	account := parts[4]
	if account == "" || account == "aws" || strings.Contains(account, "*") {
		return ""
	}
	return account
}

func (c *resourcePolicyCore) resourceOwnerAccount(ctx context.Context, resource string) (string, error) {
	resSvc := resourceService(resource)
	for _, entry := range c.snapshot() {
		if entry.owner == nil {
			continue
		}
		if entry.namespace != "" && entry.namespace != resSvc {
			continue
		}
		owner, err := entry.owner.ResourceOwnerAccount(ctx, resource)
		if err != nil {
			return "", err
		}
		if owner != "" {
			return owner, nil
		}
	}
	return arnResourceAccount(resource), nil
}

func (c *resourcePolicyCore) tagsFor(ctx context.Context, action, resource string) (map[string]string, error) {
	if c == nil || resource == "" || resource == "*" {
		return nil, nil
	}
	ns := actionNamespace(action)
	resSvc := resourceService(resource)
	// Generic (cross-service, e.g. Resource Groups Tagging) tags are collected
	// separately and overlaid by namespace-specific provider tags so a stale
	// generic tag never shadows the service's current tag state.
	generic := map[string]string{}
	specific := map[string]string{}
	for _, entry := range c.snapshot() {
		if entry.namespace != "" && entry.namespace != ns && entry.namespace != resSvc {
			continue
		}
		var tags map[string]string
		var err error
		if entry.tags != nil {
			tags, err = entry.tags.TagsFor(ctx, action, resource)
		} else if entry.tagLookup != nil {
			tags, err = entry.tagLookup.ResourceTagsForARN(ctx, resource)
		}
		if err != nil {
			return nil, err
		}
		target := specific
		if entry.crossService {
			target = generic
		}
		for k, v := range tags {
			target[k] = v
		}
	}
	out := map[string]string{}
	for k, v := range generic {
		out[k] = v
	}
	for k, v := range specific {
		out[k] = v
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

func (c *resourcePolicyCore) requiresResourcePolicyAllow(ctx context.Context, req policy.Request) bool {
	ns := actionNamespace(req.Action)
	resSvc := resourceService(req.Resource)
	for _, entry := range c.snapshot() {
		if entry.namespace != "" && entry.namespace != ns && entry.namespace != resSvc {
			continue
		}
		if entry.requires != nil && entry.requires.RequiresResourcePolicyAllow(ctx, req) {
			return true
		}
	}
	return false
}

func (c *resourcePolicyCore) tagsForRequest(ctx context.Context, action, resource string, req Request) (tags, objectTags, bucketTags map[string]string, handled bool, err error) {
	if c == nil || resource == "" || resource == "*" {
		return nil, nil, nil, false, nil
	}
	ns := actionNamespace(action)
	resSvc := resourceService(resource)
	mergeInto := func(dst map[string]string, src map[string]string) map[string]string {
		for k, v := range src {
			if dst == nil {
				dst = map[string]string{}
			}
			dst[k] = v
		}
		return dst
	}
	// Collect generic (cross-service) tags separately from namespace-specific
	// tags and split object/bucket maps. Service-specific tags always win over
	// generic tags on key conflicts; generic tags only fill gaps.
	var genericTags, specificTags map[string]string
	var genericObj, specificObj map[string]string
	var genericBucket, specificBucket map[string]string
	splitHandled := false
	resolved := false
	sawObject := false
	sawBucket := false
	for _, entry := range c.snapshot() {
		if entry.namespace != "" && entry.namespace != ns && entry.namespace != resSvc {
			continue
		}
		isGeneric := entry.crossService
		var splitter ResourceTagRequestProvider
		if entry.tagLookup != nil {
			splitter, _ = entry.tagLookup.(ResourceTagRequestProvider)
		}
		if splitter == nil && entry.tags != nil {
			splitter, _ = entry.tags.(ResourceTagRequestProvider)
		}
		if splitter != nil && !isGeneric {
			t, o, b, ok, e := splitter.TagsForRequest(ctx, action, resource, req)
			if e != nil {
				return nil, nil, nil, false, e
			}
			if !ok {
				continue
			}
			splitHandled = true
			resolved = true
			if o != nil {
				sawObject = true
				specificObj = mergeInto(specificObj, o)
			}
			if b != nil {
				sawBucket = true
				specificBucket = mergeInto(specificBucket, b)
			}
			specificTags = mergeInto(specificTags, t)
			continue
		}
		var entryTags map[string]string
		if splitter != nil {
			// A generic provider may implement the request-aware interface too.
			t, o, b, ok, e := splitter.TagsForRequest(ctx, action, resource, req)
			if e != nil {
				return nil, nil, nil, false, e
			}
			if ok {
				resolved = true
				entryTags = t
				if o != nil {
					sawObject = true
					genericObj = mergeInto(genericObj, o)
				}
				if b != nil {
					sawBucket = true
					genericBucket = mergeInto(genericBucket, b)
				}
			}
		}
		if entryTags == nil {
			if entry.tags != nil {
				t, e := entry.tags.TagsFor(ctx, action, resource)
				if e != nil {
					return nil, nil, nil, false, e
				}
				entryTags = t
				resolved = true
			} else if entry.tagLookup != nil {
				t, e := entry.tagLookup.ResourceTagsForARN(ctx, resource)
				if e != nil {
					return nil, nil, nil, false, e
				}
				entryTags = t
				resolved = true
			} else {
				continue
			}
		}
		if isGeneric {
			genericTags = mergeInto(genericTags, entryTags)
		} else {
			specificTags = mergeInto(specificTags, entryTags)
		}
	}
	if !splitHandled && !resolved {
		return nil, nil, nil, false, nil
	}
	tags = map[string]string{}
	for k, v := range genericTags {
		tags[k] = v
	}
	for k, v := range specificTags {
		tags[k] = v
	}
	objectTags = map[string]string{}
	if sawObject {
		for k, v := range genericTags {
			objectTags[k] = v
		}
		for k, v := range genericObj {
			objectTags[k] = v
		}
		for k, v := range specificObj {
			objectTags[k] = v
		}
	}
	bucketTags = map[string]string{}
	if sawBucket {
		if !sawObject {
			for k, v := range genericTags {
				bucketTags[k] = v
			}
		}
		for k, v := range genericBucket {
			bucketTags[k] = v
		}
		for k, v := range specificBucket {
			bucketTags[k] = v
		}
	}
	return tags, objectTags, bucketTags, true, nil
}

func (c *resourcePolicyCore) hasResourcePolicy(namespace string) bool {
	namespace = normalizeNamespace(namespace)
	if namespace == "" {
		return false
	}
	for _, entry := range c.snapshot() {
		if entry.namespace == "" || entry.namespace == namespace {
			if entry.policy != nil || entry.doc != nil {
				return true
			}
		}
	}
	return false
}

// ResourcePolicyRegistry is the single shared registry for resource-based
// policy providers, resource owner lookups, resource tags and
// required-resource-allow providers. Providers are snapshotted atomically per
// lookup and read their stores on every call, so policy updates and deletions
// take effect immediately. Provider lookup errors fail closed.
type ResourcePolicyRegistry struct {
	core resourcePolicyCore
}

// NewResourcePolicyRegistry constructs a registry over optional generic
// resource-policy providers. Namespaced providers can be added with
// RegisterNamespace; generic providers are consulted for every resource.
func NewResourcePolicyRegistry(providers ...policy.ResourcePolicyProvider) *ResourcePolicyRegistry {
	r := &ResourcePolicyRegistry{}
	for _, p := range providers {
		r.Register(p)
	}
	return r
}

// Register adds a generic policy provider not bound to a namespace.
func (r *ResourcePolicyRegistry) Register(p policy.ResourcePolicyProvider) {
	if r == nil {
		return
	}
	r.core.registerProvider("", p)
}

// RegisterNamespace wires a provider for an IAM namespace (for example "sqs"
// or "secretsmanager"). The provider may implement any combination of
// policy.ResourcePolicyProvider, ResourcePolicyLookup, ResourceTagLookup,
// ResourceTagProvider, policy.ResourceOwnerProvider and
// RequiresResourcePolicyAllowProvider. Nil providers are ignored.
func (r *ResourcePolicyRegistry) RegisterNamespace(namespace string, lookup any) {
	if r == nil {
		return
	}
	r.core.registerNamespace(namespace, lookup)
}

// RegisterTagLookup wires a generic (cross-service) resource-tag lookup, such
// as the Resource Groups Tagging API store, that is consulted for every
// resource ARN in addition to any namespace-scoped tag provider. Only the tag
// interfaces are considered; nil or non-tag providers are ignored.
func (r *ResourcePolicyRegistry) RegisterTagLookup(lookup any) {
	if r == nil || lookup == nil {
		return
	}
	entry := resourcePolicyEntry{crossService: true}
	matched := false
	if tl, ok := lookup.(ResourceTagLookup); ok {
		entry.tagLookup = tl
		matched = true
	}
	if tp, ok := lookup.(ResourceTagProvider); ok && entry.tagLookup == nil {
		entry.tags = tp
		matched = true
	}
	if !matched {
		return
	}
	r.core.appendEntry(entry)
}

// PoliciesFor implements policy.ResourcePolicyProvider.
func (r *ResourcePolicyRegistry) PoliciesFor(ctx context.Context, req policy.Request) ([]policy.Policy, error) {
	if r == nil {
		return nil, nil
	}
	return r.core.policiesFor(ctx, req)
}

// ResourceOwnerAccount implements policy.ResourceOwnerProvider.
func (r *ResourcePolicyRegistry) ResourceOwnerAccount(ctx context.Context, resource string) (string, error) {
	if r == nil {
		return "", nil
	}
	return r.core.resourceOwnerAccount(ctx, resource)
}

// TagsFor implements ResourceTagProvider.
func (r *ResourcePolicyRegistry) TagsFor(ctx context.Context, action, resource string) (map[string]string, error) {
	if r == nil {
		return nil, nil
	}
	return r.core.tagsFor(ctx, action, resource)
}

// TagsForRequest asks registered split-tag providers (S3) for primary, object
// and bucket tag maps.
func (r *ResourcePolicyRegistry) TagsForRequest(ctx context.Context, action, resource string, req Request) (tags, objectTags, bucketTags map[string]string, handled bool, err error) {
	if r == nil {
		return nil, nil, nil, false, nil
	}
	return r.core.tagsForRequest(ctx, action, resource, req)
}

// RequiresResourcePolicyAllow reports whether any registered provider requires
// a matching resource-policy allow for the request.
func (r *ResourcePolicyRegistry) RequiresResourcePolicyAllow(ctx context.Context, req policy.Request) bool {
	if r == nil {
		return false
	}
	return r.core.requiresResourcePolicyAllow(ctx, req)
}

// HasResourcePolicy reports whether a provider is registered for namespace.
func (r *ResourcePolicyRegistry) HasResourcePolicy(namespace string) bool {
	if r == nil {
		return false
	}
	return r.core.hasResourcePolicy(namespace)
}

// ResourcePolicyProviders is the namespaced-registration view of the shared
// resource-policy registry. It is kept for callers that register providers by
// IAM namespace and shares the same implementation as ResourcePolicyRegistry.
type ResourcePolicyProviders struct {
	ResourcePolicyRegistry
}

// NewResourcePolicyProviders constructs an empty composite provider.
func NewResourcePolicyProviders() *ResourcePolicyProviders {
	return &ResourcePolicyProviders{}
}

// Register wires a provider for an IAM namespace. See
// ResourcePolicyRegistry.RegisterNamespace.
func (p *ResourcePolicyProviders) Register(namespace string, lookup any) {
	if p == nil {
		return
	}
	p.ResourcePolicyRegistry.RegisterNamespace(namespace, lookup)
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

type servicePolicySupporter interface {
	HasResourcePolicy(namespace string) bool
}

// AuthorizeServiceCall authorizes one internal call. It returns nil when the
// filter is not configured (enforcement disabled), when the target service has
// no modelled resource policy (service calls to it do not use resource-policy
// authorization), or when the call is allowed. A hard denial is returned as an
// AccessDeniedException ProviderError.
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
	// Services without a resource-based policy model (for example CloudWatch
	// metrics) decide internal service calls through their own semantics; only
	// resource-policy-bearing targets fail closed here.
	if supporter, ok := a.Filter.ResourcePolicies.(servicePolicySupporter); ok {
		namespace := service
		if namespace == "" {
			namespace = actionNamespace(action)
		}
		if !supporter.HasResourcePolicy(namespace) && !supporter.HasResourcePolicy(actionNamespace(action)) {
			if a.Filter.logger() != nil {
				a.Filter.logger().Debug("aws: service call target has no modelled resource policy; allowing",
					"service", sanitizeLogValue(service),
					"action", sanitizeLogValue(action),
					"principal", sanitizeLogValue(servicePrincipal),
					"request_id", sanitizeLogValue(requestID),
				)
			}
			return nil
		}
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
	if !denial.Explicit {
		denial.PolicyType = "resource-based policy"
		denial.Reason = implicitDenyPhrase(action, "resource-based policy")
		denial.Message = notAuthorizedMessage(principal, denial)
	}
	return model.NewProviderError("AccessDeniedException", denial.Message, http.StatusForbidden)
}
