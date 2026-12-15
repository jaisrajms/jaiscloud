package authz

import (
	"context"
	"fmt"
	"strings"
	"time"

	"jaiscloud/internal/aws/authz/policy"
)

// PolicySource collects identity-based policies for a principal. The IAM
// provider satisfies this interface with CollectIdentityPoliciesWithOptions.
type PolicySource interface {
	CollectIdentityPoliciesWithOptions(ctx context.Context, account, principal string, opts policy.CollectionOptions) (policy.IdentityPolicies, error)
}

// ManagedPolicyDocumentResolver resolves a managed policy ARN to its active
// document. The IAM provider satisfies this interface.
type ManagedPolicyDocumentResolver interface {
	ResolvePolicyDocument(ctx context.Context, account, policyARN string) (string, bool, error)
}

// RoleLookup resolves indirect passed-role references (instance profiles and
// ECS task definitions) to role ARNs. Providers that own those resources may
// implement it; the IAM provider implements RolesForInstanceProfile and the
// ECS provider implements RolesForTaskDefinition.
type RoleLookup interface {
	RolesForInstanceProfile(ctx context.Context, account, identifier string) ([]string, bool, error)
	RolesForTaskDefinition(ctx context.Context, account, region, identifier string) ([]string, bool, error)
}

// InstanceProfileRoleLookup resolves an instance profile to role ARNs.
type InstanceProfileRoleLookup interface {
	RolesForInstanceProfile(ctx context.Context, account, identifier string) ([]string, bool, error)
}

// TaskDefinitionRoleLookup resolves an ECS task definition to role ARNs.
type TaskDefinitionRoleLookup interface {
	RolesForTaskDefinition(ctx context.Context, account, region, identifier string) ([]string, bool, error)
}

// FunctionRoleLookup returns a Lambda function's current execution role so
// UpdateFunctionConfiguration only checks iam:PassRole when Role changes.
type FunctionRoleLookup interface {
	FunctionRole(ctx context.Context, account, region, identifier string) (string, bool, error)
}

// PassRoleAuthorizer evaluates iam:PassRole checks for operations that pass a
// role to an AWS service.
type PassRoleAuthorizer struct {
	Resolver              *Resolver
	Evaluator             *policy.Evaluator
	Policies              PolicySource
	RoleLookup            RoleLookup
	InstanceProfileLookup InstanceProfileRoleLookup
	TaskDefinitionLookup  TaskDefinitionRoleLookup
	FunctionRoleLookup    FunctionRoleLookup
}

// NewPassRoleAuthorizer constructs a PassRole authorizer.
func NewPassRoleAuthorizer(resolver *Resolver) *PassRoleAuthorizer {
	return &PassRoleAuthorizer{Resolver: resolver, Evaluator: &policy.Evaluator{}}
}

// PassRoleInput is one PassRole evaluation request.
type PassRoleInput struct {
	Request    Request
	Principal  Principal
	Action     string
	Resolution *Resolution

	// IdentityPolicies may be pre-collected by the caller (including session
	// and permissions-boundary policies). When nil, Policies is consulted and
	// session policy data on Principal is appended to CollectionOptions.
	IdentityPolicies  *policy.IdentityPolicies
	CollectionOptions policy.CollectionOptions
	Context           policy.ConditionContext
	ResourceTags      map[string]string
	Now               time.Time
}

// PassRoleCheck is one evaluated iam:PassRole resource check.
type PassRoleCheck struct {
	Action          string
	Resource        string
	PassedToService string
	Member          string
	Allowed         bool
	Decision        policy.Decision
}

// PassRoleUnresolved records a passed-role reference that could not be mapped
// to a role ARN (missing instance-profile/task-definition lookup or invalid
// identifier).
type PassRoleUnresolved struct {
	Member          string
	Value           string
	PassedToService string
	Reason          string
}

// PassRoleDecision is the structured outcome of PassRole evaluation.
type PassRoleDecision struct {
	Applicable   bool
	Allowed      bool
	Checks       []PassRoleCheck
	Denied       []PassRoleCheck
	Unresolved   []PassRoleUnresolved
	UnreadReason string
	Reason       string
}

// Check evaluates iam:PassRole for the operation and request.
func (a *PassRoleAuthorizer) Check(ctx context.Context, input PassRoleInput) PassRoleDecision {
	resolver := a.Resolver
	if resolver == nil || resolver.Data == nil {
		r, err := NewResolver(nil)
		if err != nil {
			return PassRoleDecision{Allowed: false, Reason: "authorization data tables unavailable: " + err.Error()}
		}
		resolver = r
	}
	tables := resolver.Data
	service := input.Request.Service
	operation := strings.TrimSpace(input.Action)
	var res *Resolution
	if input.Resolution != nil {
		cp := *input.Resolution
		res = &cp
	} else {
		rr := resolver.Resolve(input.Request)
		res = &rr
	}
	if operation == "" {
		operation = res.Operation
	}
	if operation == "" {
		operation = input.Request.Action
	}
	if service == "" {
		service = res.Service
	}
	if operation == "" || service == "" {
		return PassRoleDecision{Applicable: false, Allowed: true, Reason: "operation could not be resolved"}
	}

	def, ok := tables.PassedRolesForOperation(service, operation)
	if !ok {
		if reason, readable := tables.PassedRolesNotRead(service, operation); readable {
			// The table documents that this operation authorizes iam:PassRole
			// but has no readable role member (or no PassedToService context).
			// There is no role resource to check; expose the gap rather than
			// denying an operation that does not carry a role.
			return PassRoleDecision{
				Applicable:   false,
				Allowed:      true,
				UnreadReason: reason,
				Reason:       "operation authorizes iam:PassRole but role member is not readable: " + reason,
			}
		}
		return PassRoleDecision{Applicable: false, Allowed: true, Reason: "operation does not authorize iam:PassRole"}
	}

	decision := PassRoleDecision{Applicable: true, Allowed: true}
	if input.Principal.PrincipalType() == PrincipalRoot {
		decision.Allowed = true
		decision.Reason = "root principal is allowed iam:PassRole"
		return decision
	}

	account := input.Principal.Account()
	if account == "" {
		account = input.Request.AccountID
	}
	partition := input.Request.partition()
	if partition == "" {
		partition = "aws"
	}
	members := res.Members
	if members == nil {
		members = newMembers(input.Request)
	}

	// Resolve identity policies once unless the caller supplied them.
	var identities policy.IdentityPolicies
	var identityErr error
	if input.IdentityPolicies != nil {
		identities = *input.IdentityPolicies
	} else {
		identities, identityErr = a.resolveIdentityPolicies(ctx, account, input)
		if identityErr != nil {
			return PassRoleDecision{
				Applicable: true,
				Allowed:    false,
				Reason:     "failed to collect identity policies: " + identityErr.Error(),
			}
		}
	}

	evaluator := a.Evaluator
	if evaluator == nil {
		evaluator = &policy.Evaluator{}
	}
	baseContext := input.Context
	if baseContext == nil {
		built, err := BuildConditionContext(input.Request, ConditionOptions{
			Action:       "iam:PassRole",
			Principal:    input.Principal,
			ResourceTags: input.ResourceTags,
			Now:          input.Now,
			Data:         tables,
		})
		if err != nil {
			return PassRoleDecision{Applicable: true, Allowed: false, Reason: "failed to build condition context: " + err.Error()}
		}
		baseContext = built
	}

	addCheck := func(member, value, roleARN, passedTo string) {
		roleARN = normalizeRoleARN(roleARN, account, partition)
		if roleARN == "" {
			decision.Unresolved = append(decision.Unresolved, PassRoleUnresolved{
				Member:          member,
				Value:           value,
				PassedToService: passedTo,
				Reason:          "role identifier is not a role ARN or role name",
			})
			return
		}
		passedToVals := []string(nil)
		if passedTo != "" {
			passedToVals = []string{passedTo}
		}
		checkCtx := baseContext
		if len(passedToVals) > 0 {
			checkCtx = NewOverlayContext(baseContext, map[string][]string{"iam:PassedToService": passedToVals})
		}
		result := evaluator.Evaluate(policy.EvaluationInput{
			Request: policy.Request{
				Action:               "iam:PassRole",
				Resource:             roleARN,
				Principal:            input.Principal.ToPolicyContext(),
				Context:              checkCtx,
				ResourceOwnerAccount: account,
			},
			Identity: identities,
		})
		check := PassRoleCheck{
			Action:          "iam:PassRole",
			Resource:        roleARN,
			PassedToService: passedTo,
			Member:          member,
			Allowed:         result.Allowed,
			Decision:        result,
		}
		decision.Checks = append(decision.Checks, check)
		if !result.Allowed {
			decision.Denied = append(decision.Denied, check)
			decision.Allowed = false
		}
	}

	var currentFunctionRole string
	hasFunctionRole := false
	if a.FunctionRoleLookup != nil && service == "lambda" && strings.EqualFold(operation, "UpdateFunctionConfiguration") {
		ident := members.ValuesAny("FunctionName")
		if len(ident) == 0 {
			if params := members.RawParams(); params != nil {
				for _, k := range []string{"_function_name", "FunctionName"} {
					if v, ok := params[k].(string); ok && v != "" {
						ident = []string{v}
						break
					}
				}
			}
		}
		if len(ident) == 0 {
			for k, v := range members.PathParams() {
				if strings.EqualFold(k, "FunctionName") {
					ident = []string{v}
					break
				}
			}
		}
		if len(ident) > 0 {
			if role, found, err := a.FunctionRoleLookup.FunctionRole(ctx, account, input.Request.Region, ident[0]); err == nil && found {
				currentFunctionRole = role
				hasFunctionRole = true
			}
		}
	}
	for _, spec := range def.Roles {
		member := spec.Member
		values := members.ValuesAny(member)
		if len(values) == 0 && res.Mapping != nil {
			values = members.Values(member, locationFor(*res.Mapping, member))
		}
		values = dedupeStrings(values)
		if len(values) == 0 {
			continue
		}
		passedTo := spec.PassedTo
		if passedTo == "" && len(def.PassedTo) > 0 {
			passedTo = def.PassedTo[0]
		}
		for _, value := range values {
			value = strings.TrimSpace(value)
			if value == "" {
				continue
			}
			if hasFunctionRole &&
				normalizeRoleARN(currentFunctionRole, account, partition) == normalizeRoleARN(value, account, partition) {
				// Role is unchanged by this update; AWS only checks PassRole
				// when the update supplies a new execution role.
				continue
			}
			switch {
			case spec.InstanceProfile:
				lookup := a.InstanceProfileLookup
				if lookup == nil && a.RoleLookup != nil {
					lookup = a.RoleLookup
				}
				if lookup == nil {
					decision.Unresolved = append(decision.Unresolved, PassRoleUnresolved{
						Member: member, Value: value, PassedToService: passedTo,
						Reason: "instance profile role lookup is not configured",
					})
					continue
				}
				roles, found, err := lookup.RolesForInstanceProfile(ctx, account, value)
				if err != nil {
					decision.Unresolved = append(decision.Unresolved, PassRoleUnresolved{
						Member: member, Value: value, PassedToService: passedTo,
						Reason: "instance profile lookup failed: " + err.Error(),
					})
					continue
				}
				if !found {
					decision.Unresolved = append(decision.Unresolved, PassRoleUnresolved{
						Member: member, Value: value, PassedToService: passedTo,
						Reason: "instance profile not found",
					})
					continue
				}
				if len(roles) == 0 {
					// A profile with no attached role passes no role.
					continue
				}
				for _, role := range roles {
					addCheck(member, value, role, passedTo)
				}
			case spec.TaskDefinition:
				lookup := a.TaskDefinitionLookup
				if lookup == nil && a.RoleLookup != nil {
					lookup = a.RoleLookup
				}
				if lookup == nil {
					decision.Unresolved = append(decision.Unresolved, PassRoleUnresolved{
						Member: member, Value: value, PassedToService: passedTo,
						Reason: "task definition role lookup is not configured",
					})
					continue
				}
				roles, found, err := lookup.RolesForTaskDefinition(ctx, account, input.Request.Region, value)
				if err != nil {
					decision.Unresolved = append(decision.Unresolved, PassRoleUnresolved{
						Member: member, Value: value, PassedToService: passedTo,
						Reason: "task definition lookup failed: " + err.Error(),
					})
					continue
				}
				if !found {
					decision.Unresolved = append(decision.Unresolved, PassRoleUnresolved{
						Member: member, Value: value, PassedToService: passedTo,
						Reason: "task definition not found",
					})
					continue
				}
				if len(roles) == 0 {
					continue
				}
				for _, role := range roles {
					addCheck(member, value, role, passedTo)
				}
			default:
				addCheck(member, value, value, passedTo)
			}
		}
	}
	if len(decision.Unresolved) > 0 {
		decision.Allowed = false
	}
	switch {
	case decision.Allowed:
		if len(decision.Checks) == 0 {
			decision.Reason = "no iam:PassRole role referenced by the request"
		} else {
			decision.Reason = "iam:PassRole allowed"
		}
	case len(decision.Denied) > 0:
		decision.Reason = fmt.Sprintf("iam:PassRole denied for %d role check(s): %s", len(decision.Denied), decision.Denied[0].Decision.Explain())
	case len(decision.Unresolved) > 0:
		decision.Reason = fmt.Sprintf("iam:PassRole unresolved for %d role reference(s): %s", len(decision.Unresolved), decision.Unresolved[0].Reason)
	}
	return decision
}

func (a *PassRoleAuthorizer) resolveIdentityPolicies(ctx context.Context, account string, input PassRoleInput) (policy.IdentityPolicies, error) {
	if a.Policies == nil {
		return policy.IdentityPolicies{}, nil
	}
	return CollectPrincipalPolicies(ctx, a.Policies, account, input.Principal, input.CollectionOptions)
}

// CollectPrincipalPolicies resolves a principal's identity policies and merges
// session policy data persisted on the credential (session Policy, PolicyArns)
// and its permissions boundary. It is shared by PassRole evaluation and the
// enforcement filter (W2.3).
func CollectPrincipalPolicies(ctx context.Context, source PolicySource, account string, principal Principal, opts policy.CollectionOptions) (policy.IdentityPolicies, error) {
	var sessionDocs []policy.PolicyDocumentInput
	if strings.TrimSpace(principal.Policy) != "" {
		identity := policy.PolicyIdentity{Kind: policy.PolicyKindSession, Name: "SessionPolicy", OwnerName: principal.ARN}
		if _, err := policy.ParsePolicy(principal.Policy, identity); err != nil {
			return policy.IdentityPolicies{}, fmt.Errorf("session policy: %w", err)
		}
		sessionDocs = append(sessionDocs, policy.PolicyDocumentInput{Identity: identity, Document: principal.Policy})
	}
	if len(principal.PolicyArns) > 0 {
		resolver, ok := source.(ManagedPolicyDocumentResolver)
		if !ok || source == nil {
			return policy.IdentityPolicies{}, fmt.Errorf("session policy ARNs present but policy source cannot resolve managed policies")
		}
		for _, arn := range principal.PolicyArns {
			doc, found, err := resolver.ResolvePolicyDocument(ctx, account, arn)
			if err != nil {
				return policy.IdentityPolicies{}, err
			}
			if !found {
				return policy.IdentityPolicies{}, fmt.Errorf("session policy ARN not found: %s", arn)
			}
			identity := policy.PolicyIdentity{Kind: policy.PolicyKindManaged, ARN: arn, Name: policy.PolicyNameFromARN(arn)}
			if _, err := policy.ParsePolicy(doc, identity); err != nil {
				return policy.IdentityPolicies{}, fmt.Errorf("session policy %s: %w", arn, err)
			}
			sessionDocs = append(sessionDocs, policy.PolicyDocumentInput{Identity: identity, Document: doc})
		}
	}
	if len(sessionDocs) > 0 {
		opts.Session = append(opts.Session, sessionDocs...)
	}
	var sessionBoundary *policy.Policy
	if principal.PermissionsBoundary != "" {
		resolver, ok := source.(ManagedPolicyDocumentResolver)
		if !ok || source == nil {
			return policy.IdentityPolicies{}, fmt.Errorf("permissions boundary present but policy source cannot resolve managed policies")
		}
		doc, found, err := resolver.ResolvePolicyDocument(ctx, account, principal.PermissionsBoundary)
		if err != nil {
			return policy.IdentityPolicies{}, err
		}
		if !found {
			return policy.IdentityPolicies{}, fmt.Errorf("permissions boundary not found: %s", principal.PermissionsBoundary)
		}
		identity := policy.PolicyIdentity{
			Kind: policy.PolicyKindPermissionsBoundary,
			ARN:  principal.PermissionsBoundary,
			Name: policy.PolicyNameFromARN(principal.PermissionsBoundary),
		}
		parsed, err := policy.ParsePolicy(doc, identity)
		if err != nil {
			return policy.IdentityPolicies{}, fmt.Errorf("permissions boundary %s: %w", principal.PermissionsBoundary, err)
		}
		sessionBoundary = &parsed
	}

	principalID := collectiblePrincipalID(principal)
	if principalID == "" {
		// Federated users, service principals and other STS session identities
		// have no IAM entity policies; their effective permissions come from
		// the session/additional policy documents. For a federated user the
		// federation session policy is the base grant.
		out := localIdentityPolicies(opts, principal.PrincipalType() == PrincipalFederatedUser)
		if sessionBoundary != nil {
			out.PermissionsBoundary = append(out.PermissionsBoundary, *sessionBoundary)
		}
		return out, nil
	}
	if source == nil {
		return policy.IdentityPolicies{}, fmt.Errorf("policy source is nil")
	}
	out, err := source.CollectIdentityPoliciesWithOptions(ctx, account, principalID, opts)
	if err != nil {
		return policy.IdentityPolicies{}, err
	}
	if sessionBoundary != nil {
		// The session boundary is an additional ceiling; the role/user's
		// stored boundary collected above remains in effect too.
		out.PermissionsBoundary = append(out.PermissionsBoundary, *sessionBoundary)
	}
	return out, nil
}

func collectiblePrincipalID(principal Principal) string {
	kind := principal.PrincipalType()
	switch kind {
	case PrincipalAssumedRole:
		if principal.RoleARN != "" {
			return principal.RoleARN
		}
		if derived := roleARNFromAssumedRoleARN(principal.ARN); derived != "" {
			return derived
		}
		return ""
	case PrincipalFederatedUser, PrincipalService, PrincipalAnonymous:
		return ""
	case PrincipalRoot:
		if strings.HasPrefix(principal.ARN, "arn:") && strings.Contains(principal.ARN, ":iam::") {
			return principal.ARN
		}
		return ""
	}
	if strings.HasPrefix(principal.ARN, "arn:") {
		if i := strings.Index(principal.ARN, ":iam::"); i > 0 {
			return principal.ARN
		}
		return ""
	}
	if principal.UserName != "" {
		return principal.UserName
	}
	return principal.ARN
}

func localIdentityPolicies(opts policy.CollectionOptions, sessionAsIdentity bool) policy.IdentityPolicies {
	var out policy.IdentityPolicies
	parseInto := func(inputs []policy.PolicyDocumentInput, class policy.PolicyClass) {
		for _, in := range inputs {
			identity := in.Identity
			if identity.Kind == "" {
				if class == policy.ClassSession {
					identity.Kind = policy.PolicyKindSession
				} else if class == policy.ClassPermissionsBoundary {
					identity.Kind = policy.PolicyKindPermissionsBoundary
				} else {
					identity.Kind = policy.PolicyKindInline
				}
			}
			parsed, err := policy.ParsePolicy(in.Document, identity)
			if err != nil {
				out.ParseErrors = append(out.ParseErrors, fmt.Sprintf("%s: %v", identity.ID(), err))
				continue
			}
			switch class {
			case policy.ClassSession:
				if sessionAsIdentity {
					out.Identity = append(out.Identity, parsed)
				} else {
					out.Session = append(out.Session, parsed)
				}
			case policy.ClassPermissionsBoundary:
				out.PermissionsBoundary = append(out.PermissionsBoundary, parsed)
			default:
				out.Identity = append(out.Identity, parsed)
			}
		}
	}
	parseInto(opts.Additional, policy.ClassIdentity)
	parseInto(opts.Session, policy.ClassSession)
	parseInto(opts.PermissionsBoundaryOverride, policy.ClassPermissionsBoundary)
	return out
}

func normalizeRoleARN(value, account, partition string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return ""
	}
	if strings.HasPrefix(value, "arn:") {
		if strings.Contains(value, ":role/") {
			return value
		}
		return ""
	}
	return fmt.Sprintf("arn:%s:iam::%s:role/%s", partition, account, strings.TrimPrefix(value, "/"))
}
