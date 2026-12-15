package authz

import (
	"context"
	"log/slog"
	"strings"
	"time"
	"unicode/utf8"

	"jaiscloud/internal/aws/authz/data"
	"jaiscloud/internal/aws/authz/policy"
	"jaiscloud/internal/clock"
)

// PolicyDecision records one evaluated action/resource pair.
type PolicyDecision struct {
	Action   string
	Resource string
	Decision policy.Decision
	Allowed  bool
}

// Denial describes one authorization refusal for the request logs and the
// client-facing AccessDenied message. It deliberately carries no credential
// material.
type Denial struct {
	Action         string
	Resource       string
	EvalDecision   string
	Explicit       bool
	PolicyType     string
	PolicyARN      string
	PolicyName     string
	PolicyID       string
	Reason         string
	DecisionReason string
	Message        string
}

// FilterInput is the authorization context for one request. The caller
// resolves and verifies the credential first and supplies the resulting
// principal; the filter resolves the operation/resources, builds condition
// context and evaluates policies.
type FilterInput struct {
	Request   Request
	Principal Principal
	RequestID string
	// ResourceTags optionally overlays tags for aws:ResourceTag/* conditions.
	// The AWS adapter does not look up service resource tags yet (W3/W4
	// per-service resourcers); callers/providers that have tags may supply them.
	ResourceTags map[string]string
}

// FilterResult is the outcome of policy enforcement for one request.
type FilterResult struct {
	Resolution    Resolution
	Allowed       bool
	SoftDenied    bool
	Bypass        string
	Unmapped      bool
	Denials       []Denial
	Decisions     []PolicyDecision
	Reason        string
	UnmappedKnown bool
	UnmappedWhy   string
	// PassRoleUnreadReason is set when an operation authorizes iam:PassRole
	// but its role member is not readable in the generated table. The request
	// remains permitted by design while the gap is surfaced in logs.
	PassRoleUnreadReason string
	// ForwardedError is a non-authorization error from a forwarded service
	// call (for example a missing or disabled SSE-KMS key).
	ForwardedError *ForwardedError
	// KMSKeyPolicyEvaluated is true when a KMS key ARN pair was evaluated
	// through the resource-policy provider (the key exists and its key policy
	// requirements were applied). Providers use this to avoid a duplicate
	// legacy root-caller key-policy check.
	KMSKeyPolicyEvaluated bool
}

// Filter evaluates AWS IAM policies for incoming requests. It is transport
// neutral: the adapter authenticates the request, maps transport details to
// FilterInput, and encodes returned denials through the service codec.
type Filter struct {
	Resolver  *Resolver
	Evaluator *policy.Evaluator
	// Policies collects identity, group, session and permissions-boundary
	// policies for the principal. The IAM provider implements it.
	Policies PolicySource
	// ResourcePolicies and SCP are optional evaluation hooks. Organizations is
	// not modelled, so a nil SCP hook is a no-op (not an implicit allow).
	ResourcePolicies policy.ResourcePolicyProvider
	SCP              policy.SCPProvider
	// PassRole evaluates iam:PassRole for operations that pass a role to a
	// service. When nil, a default authorizer is built from Resolver/Policies.
	PassRole *PassRoleAuthorizer
	// S3KMS and KMSKeys implement forwarded KMS authorization for S3 SSE-KMS
	// operations (kms:GenerateDataKey/kms:Decrypt evaluated with key policies
	// and S3 service condition keys).
	S3KMS   S3KMSResolver
	KMSKeys KMSKeyInfoProvider
	// SoftMode logs policy denials but allows the request. Configure it before
	// serving requests; it is immutable while the filter handles traffic.
	SoftMode bool
	// Now defaults to the emulator clock.
	Now func() time.Time
	// Logger defaults to slog.Default().
	Logger *slog.Logger
}

// NewFilter constructs a Filter over a request resolver.
func NewFilter(resolver *Resolver) *Filter {
	return &Filter{
		Resolver:  resolver,
		Evaluator: &policy.Evaluator{},
	}
}

func (f *Filter) now() time.Time {
	if f != nil && f.Now != nil {
		return f.Now()
	}
	return clock.Now()
}

func (f *Filter) logger() *slog.Logger {
	if f != nil && f.Logger != nil {
		return f.Logger
	}
	return slog.Default()
}

// Authorize resolves the request's IAM actions/resources and evaluates the
// principal's policies, session policy, boundary, hooks and PassRole checks.
// Soft mode reports SoftDenied but leaves Allowed true.
func (f *Filter) Authorize(ctx context.Context, input FilterInput) FilterResult {
	if ctx == nil {
		ctx = context.Background()
	}
	if f == nil {
		return FilterResult{Allowed: true, Reason: "enforcement filter is not configured"}
	}
	result := FilterResult{Allowed: true}
	if f.Resolver == nil {
		result.Unmapped = true
		result.UnmappedWhy = "authorization resolver is not configured"
		result.Reason = "unmapped operation allowed"
		f.logUnmapped(input, result)
		return result
	}

	resolveReq := input.Request
	if resolveReq.CallerUserName == "" && resolveReq.CallerARN == "" &&
		input.Principal.PrincipalType() == PrincipalUser {
		resolveReq.CallerUserName = input.Principal.UserName
		resolveReq.CallerARN = input.Principal.ARN
	}
	res := f.Resolver.ResolveContext(ctx, resolveReq)
	result.Resolution = res

	if res.NoAuth {
		result.Reason = "operation does not require authentication"
		return result
	}
	if res.Permissionless {
		result.Reason = "operation does not require an IAM permission"
		return result
	}
	if input.Principal.PrincipalType() == PrincipalRoot {
		result.Bypass = "root"
		result.Reason = "root principal bypasses policy evaluation"
		if kres := f.authorizeS3KMS(ctx, input, res, policy.IdentityPolicies{}, f.now()); kres.ForwardedError != nil {
			result.ForwardedError = kres.ForwardedError
		}
		return result
	}
	if res.Unmapped {
		result.Unmapped = true
		result.UnmappedKnown = res.KnownUnmapped
		result.UnmappedWhy = res.UnmappedReason
		result.Reason = "unmapped operation allowed"
		f.logUnmapped(input, result)
		return result
	}
	if len(res.Actions) == 0 {
		result.Reason = "operation resolved no IAM action checks"
		return result
	}

	identities, identityErr := f.collectIdentities(ctx, input.Principal)
	if identityErr != nil {
		action := res.Actions[0].Action
		resource := res.Actions[0].Resource
		denial := Denial{
			Action:         action,
			Resource:       resource,
			EvalDecision:   "implicitDeny",
			PolicyType:     "identity-based policy",
			Reason:         implicitDenyPhrase(action, "identity-based policy"),
			DecisionReason: identityErr.Error(),
		}
		denial.Message = notAuthorizedMessage(input.Principal, denial)
		result.Denials = append(result.Denials, denial)
		return f.finishDenial(input, result)
	}

	evaluator := f.Evaluator
	if evaluator == nil {
		evaluator = &policy.Evaluator{}
	}
	now := f.now()
	principalCtx := input.Principal.ToPolicyContext()
	for _, pair := range res.Actions {
		ctxBuilderReq := input.Request
		if ctxBuilderReq.Action == "" {
			ctxBuilderReq.Action = res.Operation
		}
		ownerAccount := resourceOwnerAccount(pair.Resource)
		if ctxBuilderReq.ResourceAccount == "" && f.ResourcePolicies != nil {
			if ownerProvider, ok := f.ResourcePolicies.(policy.ResourceOwnerProvider); ok {
				owner, oerr := ownerProvider.ResourceOwnerAccount(ctx, pair.Resource)
				if oerr != nil {
					denial := Denial{
						Action:         pair.Action,
						Resource:       pair.Resource,
						EvalDecision:   "implicitDeny",
						PolicyType:     "resource-based policy",
						Reason:         implicitDenyPhrase(pair.Action, "resource-based policy"),
						DecisionReason: "resource owner lookup failed: " + oerr.Error(),
					}
					denial.Message = notAuthorizedMessage(input.Principal, denial)
					result.Denials = append(result.Denials, denial)
					return f.finishDenial(input, result)
				}
				if owner != "" {
					ctxBuilderReq.ResourceAccount = owner
					ownerAccount = owner
				}
			}
		}
		if ctxBuilderReq.ResourceAccount == "" {
			ctxBuilderReq.ResourceAccount = ownerAccount
		}
		resourceTags, s3ObjectTags, s3BucketTags, s3Split, terr := f.resolveResourceTags(ctx, pair.Action, pair.Resource, ctxBuilderReq, input.ResourceTags)
		if terr != nil {
			denial := Denial{
				Action:         pair.Action,
				Resource:       pair.Resource,
				EvalDecision:   "implicitDeny",
				PolicyType:     "resource-based policy",
				Reason:         implicitDenyPhrase(pair.Action, "resource-based policy"),
				DecisionReason: "resource tag lookup failed: " + terr.Error(),
			}
			denial.Message = notAuthorizedMessage(input.Principal, denial)
			result.Denials = append(result.Denials, denial)
			return f.finishDenial(input, result)
		}
		if pair.SkipObjectTags && len(s3ObjectTags) > 0 {
			for k, v := range s3ObjectTags {
				if base, ok := input.ResourceTags[k]; ok {
					resourceTags[k] = base
					continue
				}
				if bv, ok := s3BucketTags[k]; ok {
					resourceTags[k] = bv
					continue
				}
				if resourceTags[k] == v {
					delete(resourceTags, k)
				}
			}
			s3ObjectTags = nil
		}
		condOpts := ConditionOptions{
			Action:                           pair.Action,
			Principal:                        input.Principal,
			Resource:                         pair.Resource,
			ResourceType:                     pair.ResourceType,
			ResourceTags:                     resourceTags,
			ResourceAccount:                  ctxBuilderReq.ResourceAccount,
			Now:                              now,
			Data:                             f.Resolver.Data,
			KMSKeyResolver:                   f.Resolver.KMSKeyResolver,
			CiphertextKeyResolver:            f.Resolver.CiphertextKeyResolver,
			ServiceResourceConditionResolver: f.Resolver.ServiceResourceConditionResolver,
			ExecuteAPIDomainResolver:         f.Resolver.ExecuteAPIDomainResolver,
			Context:                          ctx,
		}
		if s3Split {
			condOpts.S3ObjectTags = s3ObjectTags
			condOpts.S3BucketTags = s3BucketTags
		}
		condCtx, err := BuildConditionContext(ctxBuilderReq, condOpts)
		if err != nil {
			denial := Denial{
				Action:         pair.Action,
				Resource:       pair.Resource,
				EvalDecision:   "implicitDeny",
				PolicyType:     "identity-based policy",
				Reason:         implicitDenyPhrase(pair.Action, "identity-based policy"),
				DecisionReason: "condition context: " + err.Error(),
			}
			denial.Message = notAuthorizedMessage(input.Principal, denial)
			result.Denials = append(result.Denials, denial)
			return f.finishDenial(input, result)
		}
		if res.Namespace == "iam" && f.Resolver != nil && f.Resolver.Data != nil {
			if _, present := condCtx.Get("iam:PermissionsBoundary"); !present &&
				actionHasConditionKey(f.Resolver.Data, pair.Action, "iam:PermissionsBoundary") {
				if resolver, ok := f.Policies.(PermissionsBoundaryResolver); ok {
					if boundary, berr := resolver.PermissionsBoundaryForARN(ctx, pair.Resource); berr == nil && boundary != "" {
						condCtx.SetString("iam:PermissionsBoundary", boundary)
					}
				}
			}
		}
		evalReq := policy.Request{
			Action:               pair.Action,
			Resource:             pair.Resource,
			Principal:            principalCtx,
			Context:              condCtx,
			ResourceOwnerAccount: ownerAccount,
			Service:              res.Namespace,
			Params:               input.Request.Params,
			Body:                 input.Request.Body,
		}
		if reqProvider, ok := f.ResourcePolicies.(RequiresResourcePolicyAllowProvider); ok {
			evalReq.RequireResourceAllow = reqProvider.RequiresResourcePolicyAllow(ctx, evalReq)
			if evalReq.RequireResourceAllow && res.Namespace == "kms" && strings.Contains(pair.Resource, ":kms:") && strings.Contains(pair.Resource, ":key/") {
				result.KMSKeyPolicyEvaluated = true
			}
		}
		dec := evaluator.Evaluate(policy.EvaluationInput{
			Request:                evalReq,
			Identity:               identities,
			ResourcePolicyProvider: f.ResourcePolicies,
			SCP:                    f.SCP,
			GoContext:              ctx,
		})
		result.Decisions = append(result.Decisions, PolicyDecision{
			Action:   pair.Action,
			Resource: pair.Resource,
			Decision: dec,
			Allowed:  dec.Allowed,
		})
		if dec.Allowed {
			continue
		}
		result.Denials = append(result.Denials, buildDenial(input.Principal, pair, dec))
		return f.finishDenial(input, result)
	}

	kres := f.authorizeS3KMS(ctx, input, res, identities, now)
	result.Denials = append(result.Denials, kres.Denials...)
	result.Decisions = append(result.Decisions, kres.Decisions...)
	if kres.ForwardedError != nil {
		result.ForwardedError = kres.ForwardedError
		result.Allowed = false
		return result
	}
	if len(kres.Denials) > 0 {
		if kres.SoftDenied {
			result.SoftDenied = true
		} else if !kres.Allowed {
			result.Allowed = false
			result.Reason = kres.Reason
		}
		return result
	}
	if pass := f.passRoleAuthorizer(); pass != nil {
		decision := pass.Check(ctx, PassRoleInput{
			Request:          input.Request,
			Principal:        input.Principal,
			Action:           res.Operation,
			Resolution:       &res,
			IdentityPolicies: &identities,
			Now:              now,
		})
		if decision.UnreadReason != "" {
			result.PassRoleUnreadReason = decision.UnreadReason
			f.logger().Warn("aws: IAM PassRole role member is not readable; allowing permissively",
				"principal", sanitizeLogValue(input.Principal.ARN),
				"service", sanitizeLogValue(res.Service),
				"operation", sanitizeLogValue(res.Operation),
				"unread_reason", sanitizeLogValue(decision.UnreadReason),
				"request_id", sanitizeLogValue(input.RequestID),
			)
		}
		if !decision.Allowed {
			denial := passRoleDenial(input.Principal, decision, res)
			result.Denials = append(result.Denials, denial)
			return f.finishDenial(input, result)
		}
	}
	result.Reason = "allowed"
	return result
}

// AllowsAction evaluates one additional action/resource pair for the same
// caller without re-resolving the original request. It is used for
// response-field gates (returnedOnlyIf) and service-level companion checks.
// In soft mode a denial is logged like other soft-mode denials and reported as
// allowed, matching the filter's soft-mode semantics. Anonymous principals are
// evaluated through resource-policy evaluation (for example public S3 bucket
// policies granting a companion action), not automatically denied.
func (f *Filter) AllowsAction(ctx context.Context, input FilterInput, action, resource string) bool {
	if f == nil {
		return true
	}
	if ctx == nil {
		ctx = context.Background()
	}
	action = strings.TrimSpace(action)
	resource = strings.TrimSpace(resource)
	if action == "" || resource == "" {
		return false
	}
	if input.Principal.PrincipalType() == PrincipalRoot {
		return true
	}
	allowed, denial := f.evaluateAllowsAction(ctx, input, action, resource)
	if allowed {
		return true
	}
	if f.SoftMode {
		f.logActionDenial(input, action, denial, true)
		return true
	}
	return false
}

func (f *Filter) evaluateAllowsAction(ctx context.Context, input FilterInput, action, resource string) (bool, Denial) {
	denied := func(policyType, reason, decisionReason string) (bool, Denial) {
		denial := Denial{
			Action:         action,
			Resource:       resource,
			EvalDecision:   "implicitDeny",
			PolicyType:     policyType,
			Reason:         reason,
			DecisionReason: decisionReason,
		}
		denial.Message = notAuthorizedMessage(input.Principal, denial)
		return false, denial
	}
	identities, err := f.collectIdentities(ctx, input.Principal)
	if err != nil {
		return denied("identity-based policy", implicitDenyPhrase(action, "identity-based policy"), "identity policies: "+err.Error())
	}
	evaluator := f.Evaluator
	if evaluator == nil {
		evaluator = &policy.Evaluator{}
	}
	var condData *data.Data
	if f.Resolver != nil {
		condData = f.Resolver.Data
	}
	ownerAccount := resourceOwnerAccount(resource)
	if f.ResourcePolicies != nil {
		if ownerProvider, ok := f.ResourcePolicies.(policy.ResourceOwnerProvider); ok {
			if owner, oerr := ownerProvider.ResourceOwnerAccount(ctx, resource); oerr != nil {
				return denied("resource-based policy", implicitDenyPhrase(action, "resource-based policy"), "resource owner lookup failed: "+oerr.Error())
			} else if owner != "" {
				ownerAccount = owner
			}
		}
	}
	resourceTags, s3ObjectTags, s3BucketTags, s3Split, terr := f.resolveResourceTags(ctx, action, resource, input.Request, input.ResourceTags)
	if terr != nil {
		return denied("resource-based policy", implicitDenyPhrase(action, "resource-based policy"), "resource tag lookup failed: "+terr.Error())
	}
	condOpts := ConditionOptions{
		Action:          action,
		Principal:       input.Principal,
		Resource:        resource,
		ResourceType:    f.actionResourceType(ctx, input.Request, action, resource),
		ResourceTags:    resourceTags,
		ResourceAccount: ownerAccount,
		Now:             f.now(),
		Data:            condData,
		Context:         ctx,
	}
	if s3Split {
		condOpts.S3ObjectTags = s3ObjectTags
		condOpts.S3BucketTags = s3BucketTags
	}
	if f.Resolver != nil {
		condOpts.KMSKeyResolver = f.Resolver.KMSKeyResolver
		condOpts.CiphertextKeyResolver = f.Resolver.CiphertextKeyResolver
		condOpts.ServiceResourceConditionResolver = f.Resolver.ServiceResourceConditionResolver
		condOpts.ExecuteAPIDomainResolver = f.Resolver.ExecuteAPIDomainResolver
	}
	condCtx, err := BuildConditionContext(input.Request, condOpts)
	if err != nil {
		return denied("identity-based policy", implicitDenyPhrase(action, "identity-based policy"), "condition context: "+err.Error())
	}
	service := ""
	if f.Resolver != nil && f.Resolver.Data != nil && input.Request.Service != "" {
		if ns, ok := f.Resolver.Data.NamespaceForService(input.Request.Service); ok {
			service = ns
		}
	}
	if service == "" {
		if i := strings.IndexByte(action, ':'); i > 0 {
			service = action[:i]
		}
	}
	evalReq := policy.Request{
		Action:               action,
		Resource:             resource,
		Principal:            input.Principal.ToPolicyContext(),
		Context:              condCtx,
		ResourceOwnerAccount: ownerAccount,
		Service:              service,
		Params:               input.Request.Params,
		Body:                 input.Request.Body,
	}
	if reqProvider, ok := f.ResourcePolicies.(RequiresResourcePolicyAllowProvider); ok {
		evalReq.RequireResourceAllow = reqProvider.RequiresResourcePolicyAllow(ctx, evalReq)
	}
	dec := evaluator.Evaluate(policy.EvaluationInput{
		Request:                evalReq,
		Identity:               identities,
		ResourcePolicyProvider: f.ResourcePolicies,
		SCP:                    f.SCP,
		GoContext:              ctx,
	})
	if dec.Allowed {
		return true, Denial{}
	}
	pair := ActionResource{Action: action, Resource: resource}
	return false, buildDenial(input.Principal, pair, dec)
}

func (f *Filter) logActionDenial(input FilterInput, action string, denial Denial, soft bool) {
	result := FilterResult{
		Allowed:    false,
		Denials:    []Denial{denial},
		Reason:     denial.Message,
		Resolution: Resolution{Service: input.Request.Service, Operation: action},
	}
	f.logDenial(input, result, denial, soft)
}

// actionResourceType infers the ResourceType of a single action/resource pair
// from the original request resolution when available. It lets per-action and
// field-authorizer paths populate stored resource condition keys consistently.
func (f *Filter) actionResourceType(ctx context.Context, request Request, action, resource string) string {
	if f == nil || f.Resolver == nil || f.Resolver.Data == nil || request.Service == "" {
		return ""
	}
	res := f.Resolver.ResolveContext(ctx, request)
	for _, pair := range res.Actions {
		if strings.EqualFold(pair.Action, action) && pair.Resource == resource {
			return pair.ResourceType
		}
	}
	return ""
}

func (f *Filter) collectIdentities(ctx context.Context, principal Principal) (policy.IdentityPolicies, error) {
	if f.Policies == nil {
		return collectWithoutSource(principal)
	}
	account := principal.Account()
	if account == "" {
		account = resourceOwnerAccount(principal.ARN)
	}
	return CollectPrincipalPolicies(ctx, f.Policies, account, principal, policy.CollectionOptions{})
}

func collectWithoutSource(principal Principal) (policy.IdentityPolicies, error) {
	var opts policy.CollectionOptions
	if strings.TrimSpace(principal.Policy) != "" {
		identity := policy.PolicyIdentity{Kind: policy.PolicyKindSession, Name: "SessionPolicy", OwnerName: principal.ARN}
		if _, err := policy.ParsePolicy(principal.Policy, identity); err != nil {
			return policy.IdentityPolicies{}, err
		}
		opts.Session = append(opts.Session, policy.PolicyDocumentInput{Identity: identity, Document: principal.Policy})
	}
	if len(principal.PolicyArns) > 0 {
		return policy.IdentityPolicies{}, &missingPolicySourceError{"session policy ARNs require a policy source"}
	}
	if principal.PermissionsBoundary != "" {
		return policy.IdentityPolicies{}, &missingPolicySourceError{"permissions boundary requires a policy source"}
	}
	return localIdentityPolicies(opts, principal.PrincipalType() == PrincipalFederatedUser), nil
}

type missingPolicySourceError struct{ msg string }

func (e *missingPolicySourceError) Error() string { return e.msg }

func (f *Filter) passRoleAuthorizer() *PassRoleAuthorizer {
	if f == nil {
		return nil
	}
	if f.PassRole != nil {
		p := *f.PassRole
		if p.Resolver == nil {
			p.Resolver = f.Resolver
		}
		if p.Evaluator == nil {
			p.Evaluator = &policy.Evaluator{}
		}
		if p.Policies == nil {
			p.Policies = f.Policies
		}
		return &p
	}
	if f.Resolver == nil || f.Policies == nil {
		return nil
	}
	p := NewPassRoleAuthorizer(f.Resolver)
	p.Policies = f.Policies
	return p
}

func (f *Filter) finishDenial(input FilterInput, result FilterResult) FilterResult {
	if len(result.Denials) == 0 {
		result.Allowed = false
		result.Reason = "denied"
		return result
	}
	first := result.Denials[0]
	result.Reason = first.Message
	if f.SoftMode {
		result.Allowed = true
		result.SoftDenied = true
		f.logDenial(input, result, first, true)
		return result
	}
	result.Allowed = false
	f.logDenial(input, result, first, false)
	return result
}

func (f *Filter) logDenial(input FilterInput, result FilterResult, denial Denial, soft bool) {
	log := f.logger()
	msg := "aws: IAM authorization denied"
	if soft {
		msg = "aws: IAM authorization denied in soft mode; allowing request"
	}
	attrs := []any{
		"principal", sanitizeLogValue(input.Principal.ARN),
		"principal_type", string(input.Principal.PrincipalType()),
		"action", sanitizeLogValue(denial.Action),
		"resource", sanitizeLogValue(denial.Resource),
		"policy_type", sanitizeLogValue(denial.PolicyType),
		"explicit", denial.Explicit,
		"decision", sanitizeLogValue(denial.EvalDecision),
		"reason", sanitizeLogValue(denial.Reason),
		"request_id", sanitizeLogValue(input.RequestID),
		"service", sanitizeLogValue(result.Resolution.Service),
		"operation", sanitizeLogValue(result.Resolution.Operation),
		"soft_mode", soft,
	}
	if denial.PolicyARN != "" {
		attrs = append(attrs, "policy_arn", sanitizeLogValue(denial.PolicyARN))
	}
	if denial.PolicyName != "" {
		attrs = append(attrs, "policy_name", sanitizeLogValue(denial.PolicyName))
	}
	if denial.PolicyID != "" {
		attrs = append(attrs, "policy_id", sanitizeLogValue(denial.PolicyID))
	}
	if denial.DecisionReason != "" && denial.DecisionReason != denial.Reason {
		attrs = append(attrs, "decision_reason", sanitizeLogValue(denial.DecisionReason))
	}
	log.Warn(msg, attrs...)
}

func (f *Filter) logUnmapped(input FilterInput, result FilterResult) {
	f.logger().Warn("aws: IAM authorization allowed unmapped operation",
		"principal", sanitizeLogValue(input.Principal.ARN),
		"service", sanitizeLogValue(result.Resolution.Service),
		"operation", sanitizeLogValue(result.Resolution.Operation),
		"known_unmapped", result.UnmappedKnown,
		"reason", sanitizeLogValue(result.UnmappedWhy),
		"request_id", sanitizeLogValue(input.RequestID),
	)
}

func buildDenial(principal Principal, pair ActionResource, dec policy.Decision) Denial {
	denial := Denial{
		Action:         pair.Action,
		Resource:       pair.Resource,
		EvalDecision:   dec.EvalDecision,
		Explicit:       dec.EvalDecision == "explicitDeny",
		DecisionReason: dec.Reason,
	}
	var kind policy.PolicyKind
	if dec.DecidingPolicy != nil {
		kind = dec.DecidingPolicy.Kind
		denial.PolicyARN = dec.DecidingPolicy.ARN
		denial.PolicyName = dec.DecidingPolicy.Name
		denial.PolicyID = dec.DecidingPolicy.ID()
	}
	denial.PolicyType = policyTypeForDenial(kind, dec, denial.Explicit)
	if denial.PolicyType == "" {
		denial.PolicyType = "identity-based policy"
	}
	denial.Reason = denialPhrase(denial, pair.Action)
	denial.Message = notAuthorizedMessage(principal, denial)
	return denial
}

func passRoleDenial(principal Principal, decision PassRoleDecision, res Resolution) Denial {
	action := "iam:PassRole"
	resource := "*"
	denial := Denial{
		Action:         action,
		Resource:       resource,
		EvalDecision:   "implicitDeny",
		PolicyType:     "identity-based policy",
		DecisionReason: decision.Reason,
	}
	if len(decision.Denied) > 0 {
		check := decision.Denied[0]
		resource = check.Resource
		denial.Resource = resource
		denial.EvalDecision = check.Decision.EvalDecision
		denial.Explicit = check.Decision.EvalDecision == "explicitDeny"
		denial.DecisionReason = check.Decision.Reason
		if check.Decision.DecidingPolicy != nil {
			denial.PolicyARN = check.Decision.DecidingPolicy.ARN
			denial.PolicyName = check.Decision.DecidingPolicy.Name
			denial.PolicyID = check.Decision.DecidingPolicy.ID()
		}
		denial.PolicyType = policyTypeForDenial(policyKindOf(check.Decision.DecidingPolicy), check.Decision, denial.Explicit)
	} else if len(decision.Unresolved) > 0 {
		unresolved := decision.Unresolved[0]
		if unresolved.Value != "" {
			resource = unresolved.Value
		}
		denial.Resource = resource
		denial.DecisionReason = unresolved.Reason
		denial.PolicyType = "identity-based policy"
	}
	if denial.PolicyType == "" {
		denial.PolicyType = "identity-based policy"
	}
	denial.Reason = denialPhrase(denial, action)
	denial.Message = notAuthorizedMessage(principal, denial)
	return denial
}

func policyKindOf(id *policy.PolicyIdentity) policy.PolicyKind {
	if id == nil {
		return ""
	}
	return id.Kind
}

func policyTypeForDenial(kind policy.PolicyKind, dec policy.Decision, explicit bool) string {
	if !explicit {
		// An implicit refusal is described by the layer whose allow is missing;
		// the policy that was evaluated may be from a different layer (for
		// example an identity allow when a cross-account resource policy is
		// absent).
		reason := strings.ToLower(dec.Reason)
		switch {
		case strings.Contains(reason, "permissions boundary"):
			return "permissions boundary"
		case strings.Contains(reason, "session policy"):
			return "session policy"
		case strings.Contains(reason, "delegates to the account"):
			return "identity-based policy"
		case strings.Contains(reason, "cross-account request requires a resource-based policy") ||
			(strings.Contains(reason, "no resource-based policy") && !strings.Contains(reason, "identity-based or resource-based")):
			return "resource-based policy"
		case strings.Contains(reason, "service control"):
			return "service control policy"
		case strings.Contains(reason, "role trust policy"):
			return "role trust policy"
		}
	}
	switch kind {
	case policy.PolicyKindManaged, policy.PolicyKindInline:
		return "identity-based policy"
	case policy.PolicyKindPermissionsBoundary:
		return "permissions boundary"
	case policy.PolicyKindSession:
		return "session policy"
	case policy.PolicyKindResource:
		return "resource-based policy"
	case policy.PolicyKindTrust:
		return "role trust policy"
	case policy.PolicyKindSCP:
		return "service control policy"
	}
	return "identity-based policy"
}

func denialPhrase(d Denial, action string) string {
	article := "a"
	if d.PolicyType == "identity-based policy" {
		article = "an"
	}
	if d.Explicit {
		phrase := "with an explicit deny in " + article + " " + d.PolicyType
		if d.PolicyARN != "" {
			phrase += ": " + d.PolicyARN
		} else if d.PolicyName != "" {
			phrase += ": " + d.PolicyName
		}
		return phrase
	}
	return implicitDenyPhrase(action, d.PolicyType)
}

func implicitDenyPhrase(action, policyType string) string {
	return "because no " + policyType + " allows the " + action + " action"
}

func notAuthorizedMessage(principal Principal, d Denial) string {
	caller := principal.ARN
	if caller == "" {
		caller = "anonymous"
	}
	resource := d.Resource
	if resource == "" {
		resource = "*"
	}
	msg := "User: " + caller + " is not authorized to perform: " + d.Action + " on resource: " + resource
	if d.Reason != "" {
		msg += " " + d.Reason
	}
	return msg
}

func actionHasConditionKey(tables *data.Data, action, key string) bool {
	if tables == nil || action == "" || key == "" {
		return false
	}
	for _, candidate := range tables.ActionConditionKeys(action) {
		if strings.EqualFold(candidate, key) {
			return true
		}
	}
	return false
}

func resourceOwnerAccount(resource string) string {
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

func sanitizeLogValue(value string) string {
	var b strings.Builder
	for _, r := range value {
		if r < 0x20 || r == 0x7f {
			continue
		}
		if b.Len()+utf8.RuneLen(r) > 256 {
			break
		}
		b.WriteRune(r)
	}
	return b.String()
}

// AuthorizeActionResource evaluates one additional action/resource pair for an
// already-authenticated request. Providers use it for per-entry batch
// authorization where AWS returns per-entry errors instead of denying the
// whole request (for example Secrets Manager BatchGetSecretValue or the SSM
// Secrets Manager reference bridge). Soft mode allows and logs the denial.
func (f *Filter) AuthorizeActionResource(ctx context.Context, request Request, principal Principal, action, resource, requestID string) (bool, string) {
	if f == nil {
		return true, ""
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if principal.PrincipalType() == PrincipalRoot {
		return true, ""
	}
	if strings.TrimSpace(action) == "" || strings.TrimSpace(resource) == "" {
		return true, ""
	}
	identities, err := f.collectIdentities(ctx, principal)
	if err != nil {
		denial := Denial{
			Action:         action,
			Resource:       resource,
			EvalDecision:   "implicitDeny",
			PolicyType:     "identity-based policy",
			Reason:         implicitDenyPhrase(action, "identity-based policy"),
			DecisionReason: "identity policies: " + err.Error(),
		}
		denial.Message = notAuthorizedMessage(principal, denial)
		return f.finishPerActionDenial(request, principal, denial, requestID)
	}
	evaluator := f.Evaluator
	if evaluator == nil {
		evaluator = &policy.Evaluator{}
	}
	now := f.now()
	ownerAccount := resourceOwnerAccount(resource)
	if f.ResourcePolicies != nil {
		if ownerProvider, ok := f.ResourcePolicies.(policy.ResourceOwnerProvider); ok {
			if owner, oerr := ownerProvider.ResourceOwnerAccount(ctx, resource); oerr != nil {
				denial := Denial{
					Action:         action,
					Resource:       resource,
					EvalDecision:   "implicitDeny",
					PolicyType:     "resource-based policy",
					Reason:         implicitDenyPhrase(action, "resource-based policy"),
					DecisionReason: "resource owner lookup failed: " + oerr.Error(),
				}
				denial.Message = notAuthorizedMessage(principal, denial)
				return f.finishPerActionDenial(request, principal, denial, requestID)
			} else if owner != "" {
				ownerAccount = owner
			}
		}
	}
	resourceTags, s3ObjectTags, s3BucketTags, s3Split, terr := f.resolveResourceTags(ctx, action, resource, request, nil)
	if terr != nil {
		denial := Denial{
			Action:         action,
			Resource:       resource,
			EvalDecision:   "implicitDeny",
			PolicyType:     "resource-based policy",
			Reason:         implicitDenyPhrase(action, "resource-based policy"),
			DecisionReason: "resource tag lookup failed: " + terr.Error(),
		}
		denial.Message = notAuthorizedMessage(principal, denial)
		return f.finishPerActionDenial(request, principal, denial, requestID)
	}
	var data *data.Data
	if f.Resolver != nil {
		data = f.Resolver.Data
	}
	condOpts := ConditionOptions{
		Action:          action,
		Principal:       principal,
		Resource:        resource,
		ResourceType:    f.actionResourceType(ctx, request, action, resource),
		ResourceAccount: ownerAccount,
		ResourceTags:    resourceTags,
		Now:             now,
		Data:            data,
		Context:         ctx,
	}
	if f.Resolver != nil {
		condOpts.ServiceResourceConditionResolver = f.Resolver.ServiceResourceConditionResolver
		condOpts.ExecuteAPIDomainResolver = f.Resolver.ExecuteAPIDomainResolver
	}
	if s3Split {
		condOpts.S3ObjectTags = s3ObjectTags
		condOpts.S3BucketTags = s3BucketTags
	}
	condCtx, err := BuildConditionContext(request, condOpts)
	if err != nil {
		denial := Denial{
			Action:         action,
			Resource:       resource,
			EvalDecision:   "implicitDeny",
			PolicyType:     "identity-based policy",
			Reason:         implicitDenyPhrase(action, "identity-based policy"),
			DecisionReason: "condition context: " + err.Error(),
		}
		denial.Message = notAuthorizedMessage(principal, denial)
		return f.finishPerActionDenial(request, principal, denial, requestID)
	}
	evalReq := policy.Request{
		Action:               action,
		Resource:             resource,
		Principal:            principal.ToPolicyContext(),
		Context:              condCtx,
		ResourceOwnerAccount: ownerAccount,
	}
	if reqProvider, ok := f.ResourcePolicies.(RequiresResourcePolicyAllowProvider); ok {
		evalReq.RequireResourceAllow = reqProvider.RequiresResourcePolicyAllow(ctx, evalReq)
	}
	dec := evaluator.Evaluate(policy.EvaluationInput{
		Request:                evalReq,
		Identity:               identities,
		ResourcePolicyProvider: f.ResourcePolicies,
		SCP:                    f.SCP,
		GoContext:              ctx,
	})
	if dec.Allowed {
		return true, ""
	}
	pair := ActionResource{Action: action, Resource: resource}
	denial := buildDenial(principal, pair, dec)
	return f.finishPerActionDenial(request, principal, denial, requestID)
}

// resolveResourceTags collects aws:ResourceTag/* tags and, when the provider
// supports it, split S3 object/bucket tag maps for S3 condition keys.
func (f *Filter) resolveResourceTags(ctx context.Context, action, resource string, req Request, base map[string]string) (resourceTags, s3ObjectTags, s3BucketTags map[string]string, s3Split bool, err error) {
	resourceTags = map[string]string{}
	for k, v := range base {
		resourceTags[k] = v
	}
	if f.ResourcePolicies == nil {
		return resourceTags, nil, nil, false, nil
	}
	type tagRequestProvider interface {
		TagsForRequest(ctx context.Context, action, resource string, req Request) (tags, objectTags, bucketTags map[string]string, handled bool, err error)
	}
	if splitter, ok := f.ResourcePolicies.(tagRequestProvider); ok {
		tags, obj, bucket, handled, serr := splitter.TagsForRequest(ctx, action, resource, req)
		if serr != nil {
			return nil, nil, nil, false, serr
		}
		if handled {
			for k, v := range tags {
				resourceTags[k] = v
			}
			if obj == nil {
				obj = map[string]string{}
			}
			if bucket == nil {
				bucket = map[string]string{}
			}
			return resourceTags, obj, bucket, true, nil
		}
	}
	if tp, ok := f.ResourcePolicies.(ResourceTagProvider); ok {
		extra, terr := tp.TagsFor(ctx, action, resource)
		if terr != nil {
			return nil, nil, nil, false, terr
		}
		for k, v := range extra {
			resourceTags[k] = v
		}
	}
	return resourceTags, nil, nil, false, nil
}

// finishPerActionDenial applies the filter's hard/soft denial policy to one
// per-entry action/resource check. Soft mode logs the denial and reports allow.
func (f *Filter) finishPerActionDenial(request Request, principal Principal, denial Denial, requestID string) (bool, string) {
	input := FilterInput{Request: request, Principal: principal, RequestID: requestID}
	result := FilterResult{Allowed: false, Denials: []Denial{denial}, Reason: denial.Message,
		Resolution: Resolution{Service: request.Service, Operation: request.Action}}
	if f.SoftMode {
		f.logDenial(input, result, denial, true)
		return true, ""
	}
	f.logDenial(input, result, denial, false)
	return false, denial.Message
}
