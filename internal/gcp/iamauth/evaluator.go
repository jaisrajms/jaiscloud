package iamauth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/iamcondition"
	"jaiscloud/internal/gcp/policy"
	"jaiscloud/internal/store"
)

// ProjectPolicyType is the shared ResourceStore type of a project's IAM policy,
// written by Resource Manager and inherited by child resources.
const ProjectPolicyType = "gcp_resourcemanager_project_iam"

// EvalError is a fail-closed evaluation error (missing metadata, malformed
// stored policy, or an unknown resource scope). Callers deny the operation when
// it is non-nil.
type EvalError struct {
	Reason string
	Cause  error
}

func (e *EvalError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("%s: %v", e.Reason, e.Cause)
	}
	return e.Reason
}

func (e *EvalError) Unwrap() error { return e.Cause }

func evalErr(reason string, cause error) error {
	return &EvalError{Reason: reason, Cause: cause}
}

// Evaluator evaluates IAM allow policies against a principal and a set of
// permission checks.
type Evaluator struct {
	Resources store.ResourceStore
	Catalog   *RoleCatalog
	// Now returns the evaluation time for request.time conditions; nil uses
	// clock.Now (the emulator clock).
	Now func() time.Time
}

// NewEvaluator returns an evaluator over the shared resource store and the
// default role catalog. It is a pure decision core; installing it only happens
// when IAM enforcement is enabled.
func NewEvaluator(resources store.ResourceStore) *Evaluator {
	return &Evaluator{Resources: resources, Catalog: DefaultRoleCatalog()}
}

func (e *Evaluator) now() time.Time {
	if e != nil && e.Now != nil {
		return e.Now().UTC()
	}
	return clock.Now().UTC()
}

// Decision is the outcome of evaluating all checks of an operation.
type Decision struct {
	Allowed bool
	// FailedCheck is the first denied check.
	FailedCheck *Check
	// Reason is "allowed", "policyDenied", or "failClosed".
	Reason string
	// Detail carries a human-readable explanation for logs.
	Detail string
}

// MatchMember reports whether a policy member matches the principal. Only
// allUsers, allAuthenticatedUsers and serviceAccount:<email> resolve; every
// other member type is non-matching and fails closed (grants nothing).
func MatchMember(principal Principal, member string) bool {
	switch member {
	case "allUsers":
		return true
	case "allAuthenticatedUsers":
		return principal.Authenticated
	}
	if strings.HasPrefix(member, "serviceAccount:") {
		email := strings.TrimPrefix(member, "serviceAccount:")
		if email == "" {
			return false
		}
		if principal.Kind != PrincipalServiceAccount && principal.Kind != PrincipalServiceAgent {
			return false
		}
		return principal.Email != "" && strings.EqualFold(principal.Email, email)
	}
	// user:, group:, domain:, principal://, principalSet://, deleted:, and any
	// unknown member form are intentionally unsupported and never match.
	return false
}

// loadPolicy reads and validates one stored policy. A missing policy returns
// (empty, false, nil). A corrupt record or store error fails closed.
func (e *Evaluator) loadPolicy(ctx context.Context, account, resourceType, id string) (policy.Document, bool, error) {
	if e == nil || e.Resources == nil {
		return policy.Document{}, false, evalErr("policy store not configured", nil)
	}
	if account == "" || resourceType == "" || id == "" {
		return policy.Document{}, false, evalErr("policy reference is incomplete", nil)
	}
	eRow, err := e.Resources.Get(ctx, account, store.GlobalRegion, resourceType, id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return policy.Document{}, false, nil
		}
		return policy.Document{}, false, evalErr("policy store lookup failed", err)
	}
	var raw policy.Policy
	if err := json.Unmarshal(eRow.Data, &raw); err != nil {
		return policy.Document{}, true, evalErr("stored policy is malformed", err)
	}
	doc, err := policy.ParsePolicy(raw)
	if err != nil {
		return policy.Document{}, true, evalErr("stored policy is malformed", err)
	}
	if err := policy.ValidateDocument(doc, policy.ValidationOptions{}); err != nil {
		return policy.Document{}, true, evalErr("stored policy is invalid", err)
	}
	return doc, true, nil
}

// LoadPolicies loads the resource policy, inherited parent policies (for
// example object -> bucket), and the project policy for a target resource. It
// returns policies in lookup order (own, parents, project) and fails closed on
// malformed data or incomplete scope.
func (e *Evaluator) LoadPolicies(ctx context.Context, resource Resource) ([]policy.Document, error) {
	type policyRef struct{ account, typ, id string }
	var refs []policyRef
	seenRef := map[policyRef]bool{}
	addRef := func(r Resource) error {
		if r.PolicyType == "" && r.PolicyID == "" {
			return nil
		}
		if r.PolicyType == "" || r.PolicyID == "" {
			return evalErr("resource policy reference is incomplete", nil)
		}
		account := r.Account
		if account == "" {
			account = r.Project
		}
		if account == "" {
			return evalErr("resource policy account is unknown", nil)
		}
		ref := policyRef{account: account, typ: r.PolicyType, id: r.PolicyID}
		if !seenRef[ref] {
			seenRef[ref] = true
			refs = append(refs, ref)
		}
		return nil
	}
	isProjectPolicy := resource.PolicyType == ProjectPolicyType || resource.Type == "project"
	if err := addRef(resource); err != nil {
		return nil, err
	}
	// Parent policies are matched against the target scope: a parent resource
	// from another project or service is never inherited.
	for _, parent := range resource.Parents {
		if parent.PolicyType == ProjectPolicyType {
			isProjectPolicy = false
		}
		pcopy := parent
		if pcopy.Service == "" {
			pcopy.Service = resource.Service
		}
		if pcopy.Project == "" {
			pcopy.Project = resource.Project
		}
		if resource.Project != "" && parent.Project != "" && parent.Project != resource.Project {
			return nil, evalErr("parent resource project does not match resource project", nil)
		}
		if err := addRef(pcopy); err != nil {
			return nil, err
		}
		for _, gp := range parent.Parents {
			gcopy := gp
			if gcopy.Project == "" {
				gcopy.Project = resource.Project
			}
			if resource.Project != "" && gp.Project != "" && gp.Project != resource.Project {
				return nil, evalErr("parent resource project does not match resource project", nil)
			}
			if err := addRef(gcopy); err != nil {
				return nil, err
			}
		}
	}
	if !isProjectPolicy {
		if resource.Project == "" {
			return nil, evalErr("resource owning project is unknown", nil)
		}
		projRef := policyRef{account: resource.Project, typ: ProjectPolicyType, id: resource.Project}
		if !seenRef[projRef] {
			seenRef[projRef] = true
			refs = append(refs, projRef)
		}
	}
	if len(refs) == 0 {
		return nil, evalErr("resource has no policy or project scope", nil)
	}
	var out []policy.Document
	for _, ref := range refs {
		doc, found, err := e.loadPolicy(ctx, ref.account, ref.typ, ref.id)
		if err != nil {
			return nil, err
		}
		if found {
			out = append(out, doc)
		}
	}
	return out, nil
}

// PolicyAllows evaluates one permission on one resource against the resource
// and inherited project policies. Allow policies are additive: either policy
// can grant. Any load/validation error fails closed.
func (e *Evaluator) PolicyAllows(ctx context.Context, principal Principal, permission string, resource Resource) (bool, error) {
	if e == nil || e.Catalog == nil {
		return false, evalErr("role catalog not configured", nil)
	}
	if strings.Contains(permission, "*") {
		return false, evalErr("wildcard permissions are not evaluated", nil)
	}
	docs, err := e.LoadPolicies(ctx, resource)
	if err != nil {
		return false, err
	}
	for _, doc := range docs {
		allowed, err := e.documentAllows(ctx, doc, principal, permission, resource)
		if err != nil {
			return false, err
		}
		if allowed {
			return true, nil
		}
	}
	return false, nil
}

func (e *Evaluator) documentAllows(_ context.Context, doc policy.Document, principal Principal, permission string, resource Resource) (bool, error) {
	service := firstNonEmpty(resource.Service, resource.Attributes["service"])
	resourceType := firstNonEmpty(resource.Type, resource.Attributes["type"])
	env := iamcondition.Env{
		Now: e.now(),
		Resource: iamcondition.Resource{
			Service:    conditionResourceService(service),
			Type:       conditionResourceType(service, resourceType),
			Name:       firstNonEmpty(resource.Name, resource.Attributes["name"]),
			Attributes: resource.Attributes,
		},
	}
	for _, binding := range doc.Bindings {
		if !e.Catalog.Grants(binding.Role, permission) {
			continue
		}
		matched := false
		for _, member := range binding.Members {
			if MatchMember(principal, member) {
				matched = true
				break
			}
		}
		if !matched {
			continue
		}
		if binding.Condition != nil {
			ok, err := iamcondition.Evaluate(binding.Condition.Expression, env)
			if err != nil || !ok {
				// Malformed/unsupported condition fails closed (does not grant).
				continue
			}
		}
		return true, nil
	}
	return false, nil
}

// conditionResourceService maps a short adapter service name (for example
// "storage") to the IAM Conditions resource.service value
// ("storage.googleapis.com").
func conditionResourceService(service string) string {
	if service == "" || strings.Contains(service, ".googleapis.com") {
		return service
	}
	if strings.Contains(service, ".") {
		return service
	}
	return service + ".googleapis.com"
}

// conditionResourceType maps a short adapter resource type (for example
// "bucket" for "storage") to the IAM Conditions resource.type value
// ("storage.googleapis.com/Bucket").
func conditionResourceType(service, typ string) string {
	if typ == "" || strings.Contains(typ, "/") {
		return typ
	}
	canonical := strings.ToUpper(typ[:1]) + typ[1:]
	return conditionResourceService(service) + "/" + canonical
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// Allowed reports whether principal is allowed permission on resource.
func (e *Evaluator) Allowed(ctx context.Context, principal Principal, permission string, resource Resource) (bool, error) {
	return e.PolicyAllows(ctx, principal, permission, resource)
}

// Authorize evaluates all checks conjunctively. Multi-resource operations pass
// one check per required (permission, resource) pair; every check must pass.
// Any fail-closed error produces a non-allowed decision with Reason
// "failClosed".
func (e *Evaluator) Authorize(ctx context.Context, principal Principal, checks []Check) Decision {
	if len(checks) == 0 {
		return Decision{Allowed: false, Reason: "failClosed", Detail: "operation declared no permission checks"}
	}
	for i := range checks {
		check := checks[i]
		allowed, err := e.PolicyAllows(ctx, principal, check.Permission, check.Resource)
		if err != nil {
			c := check
			return Decision{Allowed: false, FailedCheck: &c, Reason: "failClosed", Detail: err.Error()}
		}
		if !allowed {
			c := check
			return Decision{Allowed: false, FailedCheck: &c, Reason: "policyDenied", Detail: fmt.Sprintf("permission %q denied on resource %q", check.Permission, check.Resource.Name)}
		}
	}
	return Decision{Allowed: true, Reason: "allowed"}
}

// FilterPermissions evaluates each requested permission on the same resource
// and returns the subset the principal is allowed, preserving input order and
// duplicates' first occurrence. Evaluation errors simply omit the permission
// (fail closed), matching testIamPermissions semantics.
func (e *Evaluator) FilterPermissions(ctx context.Context, principal Principal, resource Resource, permissions []string) []string {
	out := make([]string, 0, len(permissions))
	seen := map[string]bool{}
	for _, perm := range permissions {
		if seen[perm] {
			continue
		}
		allowed, err := e.PolicyAllows(ctx, principal, perm, resource)
		if err != nil || !allowed {
			continue
		}
		seen[perm] = true
		out = append(out, perm)
	}
	return out
}
