package policy

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
)

// StatementMatch records a policy statement that matched a request.
type StatementMatch struct {
	PolicyIdentity PolicyIdentity `json:"policyIdentity"`
	PolicyClass    PolicyClass    `json:"policyClass,omitempty"`
	StatementIndex int            `json:"statementIndex"`
	Sid            string         `json:"sid,omitempty"`
	Effect         Effect         `json:"effect"`
}

// Decision is the explainable result of evaluating one action/resource request.
type Decision struct {
	Allowed            bool
	EvalDecision       string // "allowed" | "explicitDeny" | "implicitDeny"
	Reason             string
	DecidingPolicy     *PolicyIdentity
	DecidingStatement  *StatementMatch
	MatchedStatements  []StatementMatch
	MissingContextKeys []string
	EvaluationError    string
}

// Explain returns a single-line explanation of the decision suitable for
// denial messages and structured logs.
func (d Decision) Explain() string {
	if d.Reason != "" {
		return d.Reason
	}
	if d.Allowed {
		return "allowed"
	}
	return d.EvalDecision
}

// Request is one authorization check.
type Request struct {
	Action               string
	Resource             string
	Principal            PrincipalContext
	Context              ConditionContext
	ResourceOwnerAccount string
	CrossAccount         bool
	// Service is the IAM namespace of the request (for example "kms").
	Service string
	// Params carries the decoded request parameters for service-specific
	// resource-policy providers (for example KMS grant constraints).
	Params map[string]any
	// Body is the raw request body when available, used as a fallback for
	// service-specific policy providers.
	Body []byte
	// RequireResourceAllow requires a matching resource-based policy allow in
	// addition to the normal evaluation, for services such as KMS whose key
	// policy must permit the caller.
	RequireResourceAllow bool
}

// IdentityPolicies holds the policies collected for an IAM principal. Group
// policies are folded into Identity with their original group identity.
type IdentityPolicies struct {
	Identity            []Policy
	PermissionsBoundary []Policy
	Session             []Policy
	// ParseErrors records malformed policy documents found while collecting
	// the principal's policies. The evaluator fails closed when non-empty.
	ParseErrors []string
}

// SCPDecision is the result of an optional SCP evaluation hook. It is only
// meaningful when Evaluated is true; Organizations is not modelled today and
// the default hook is a no-op.
type SCPDecision struct {
	Evaluated    bool
	Allowed      *bool
	ExplicitDeny *StatementMatch
	Reason       string
}

// SCPProvider is the service control policy hook. Implementations that do not
// model Organizations should return Evaluated=false.
type SCPProvider interface {
	EvaluateSCP(ctx context.Context, req Request) (SCPDecision, error)
}

// ResourcePolicyProvider resolves resource-based policies for a request. It is
// the extension point for per-service resource policies and cross-account
// evaluation.
type ResourcePolicyProvider interface {
	PoliciesFor(ctx context.Context, req Request) ([]Policy, error)
}

// ResourceOwnerProvider optionally resolves the owning account of a resource
// whose ARN does not encode an account (for example an S3 bucket ARN).
// Providers that also implement this interface let cross-account evaluation
// recognize foreign S3 resources.
type ResourceOwnerProvider interface {
	ResourceOwnerAccount(ctx context.Context, resource string) (string, error)
}

// NoOpSCP is an SCP provider that performs no evaluation. Use it (or leave the
// hook nil) while Organizations is out of scope. When a Logger is supplied (or
// when NewNoOpSCP is used) the skipped SCP evaluation is logged once so the
// out-of-scope behavior is explicit rather than silent.
type NoOpSCP struct {
	Logger *slog.Logger
	logged *sync.Once
}

// NewNoOpSCP returns an explicit-logging no-op SCP hook.
func NewNoOpSCP(logger *slog.Logger) *NoOpSCP {
	if logger == nil {
		logger = slog.Default()
	}
	return &NoOpSCP{Logger: logger, logged: &sync.Once{}}
}

// EvaluateSCP implements SCPProvider.
func (s NoOpSCP) EvaluateSCP(context.Context, Request) (SCPDecision, error) {
	log := func() {
		logger := s.Logger
		if logger == nil {
			logger = slog.Default()
		}
		logger.Info("aws: IAM service control policy (SCP) hook is a no-op; AWS Organizations is not modelled, SCP evaluation skipped")
	}
	if s.logged != nil {
		s.logged.Do(log)
	} else {
		log()
	}
	return SCPDecision{Evaluated: false}, nil
}

// EvaluationInput supplies all policies and hooks for one evaluation.
type EvaluationInput struct {
	Request                Request
	Identity               IdentityPolicies
	ResourcePolicies       []Policy
	ResourcePolicyProvider ResourcePolicyProvider
	SCP                    SCPProvider
	GoContext              context.Context
}

// Evaluator evaluates IAM requests. Hooks are optional; zero value hooks mean
// no SCP evaluation and no externally-provided resource policies.
type Evaluator struct {
	SCP                    SCPProvider
	ResourcePolicyProvider ResourcePolicyProvider
}

// Evaluate evaluates one action/resource request with AWS precedence:
// explicit deny in any applicable policy wins; an identity allow (optionally
// via a same-account resource policy) grants access; session policies and
// permissions boundaries must allow when present; cross-account grants
// require both identity and resource policy allows; otherwise implicit deny.
func (e *Evaluator) Evaluate(input EvaluationInput) Decision {
	req := input.Request
	if strings.TrimSpace(req.Action) == "" {
		return implicitDeny("request has no action", nil, nil, nil, nil)
	}
	if strings.TrimSpace(req.Resource) == "" {
		return implicitDeny("request has no resource", nil, nil, nil, nil)
	}
	goCtx := input.GoContext
	if goCtx == nil {
		goCtx = context.Background()
	}
	if len(input.Identity.ParseErrors) > 0 {
		return implicitDeny("malformed policy document: "+strings.Join(input.Identity.ParseErrors, "; "), nil, nil, nil, nil)
	}

	var matched []StatementMatch
	missing := map[string]string{}
	addMatches := func(m []StatementMatch) {
		matched = append(matched, m...)
	}

	// Service control policies (deferred no-op hook when Organizations is not
	// modelled).
	scpHook := input.SCP
	if scpHook == nil {
		scpHook = e.SCP
	}
	if scpHook != nil {
		scpDecision, err := scpHook.EvaluateSCP(goCtx, req)
		if err != nil {
			msg := fmt.Sprintf("SCP evaluation failed: %v", err)
			return implicitDeny(msg, nil, nil, nil, missingKeys(missing))
		}
		if scpDecision.Evaluated {
			if scpDecision.ExplicitDeny != nil {
				d := explicitDenyDecision(scpDecision.ExplicitDeny, matched, missingKeys(missing))
				return d
			}
			if scpDecision.Allowed != nil && !*scpDecision.Allowed {
				reason := scpDecision.Reason
				if reason == "" {
					reason = "service control policy does not allow the request"
				}
				return implicitDeny(reason, nil, nil, nil, missingKeys(missing))
			}
		}
	}

	// Resource-based policies from direct input and the optional provider hook.
	resourcePolicies := append([]Policy(nil), input.ResourcePolicies...)
	provider := input.ResourcePolicyProvider
	if provider == nil {
		provider = e.ResourcePolicyProvider
	}
	if provider != nil {
		fromProvider, err := provider.PoliciesFor(goCtx, req)
		if err != nil {
			return implicitDeny(fmt.Sprintf("resource policy lookup failed: %v", err), nil, nil, nil, missingKeys(missing))
		}
		resourcePolicies = append(resourcePolicies, fromProvider...)
	}
	if req.ResourceOwnerAccount == "" && provider != nil {
		if ownerProvider, ok := provider.(ResourceOwnerProvider); ok {
			owner, err := ownerProvider.ResourceOwnerAccount(goCtx, req.Resource)
			if err != nil {
				return implicitDeny(fmt.Sprintf("resource owner lookup failed: %v", err), nil, nil, nil, missingKeys(missing))
			}
			if owner != "" {
				req.ResourceOwnerAccount = owner
			}
		}
	}

	type groupResult struct {
		allow           *StatementMatch
		deny            *StatementMatch
		err             *statementError
		match           []StatementMatch
		allowDirect     bool
		allowDelegated  bool
		hasNonDelegated bool
	}
	scan := func(policies []Policy, class PolicyClass, requirePrincipal bool) groupResult {
		var result groupResult
		for _, pol := range policies {
			identity := pol.Identity
			if identity.Kind == "" {
				switch class {
				case ClassResource:
					identity.Kind = PolicyKindResource
				case ClassSession:
					identity.Kind = PolicyKindSession
				case ClassPermissionsBoundary:
					identity.Kind = PolicyKindPermissionsBoundary
				case ClassSCP:
					identity.Kind = PolicyKindSCP
				}
			}
			for idx, stmt := range pol.Document.Statement {
				ok, err := statementMatches(stmt, pol.Document, req, requirePrincipal, missing)
				if err != nil {
					return groupResult{err: &statementError{
						err:            err,
						policyIdentity: identity,
						policyClass:    class,
						statementIndex: idx,
						statement:      stmt,
					}, match: result.match}
				}
				if !ok {
					continue
				}
				m := StatementMatch{
					PolicyIdentity: identity,
					PolicyClass:    class,
					StatementIndex: idx,
					Sid:            stmt.Sid,
					Effect:         stmt.Effect,
				}
				result.match = append(result.match, m)
				if stmt.Effect == EffectDeny {
					mCopy := m
					result.deny = &mCopy
					return result
				}
				directGrant, accountDelegated := false, false
				if class == ClassResource {
					directGrant, accountDelegated = classifyResourceAllow(stmt, req.Principal)
					// KMS key policies with a wildcard principal delegate to account
					// identity policies; a specific caller/principal grant is direct.
					if strings.EqualFold(req.Service, "kms") && kmsWildcardPrincipal(stmt) {
						directGrant = false
						accountDelegated = true
					}
					if directGrant || isDirectResourceGrant(stmt, req.Principal) {
						result.allowDirect = true
					}
					if !accountDelegated {
						result.hasNonDelegated = true
					}
				}
				if result.allow == nil || (result.allowDelegated && !accountDelegated) {
					mCopy := m
					result.allow = &mCopy
					result.allowDelegated = accountDelegated
				}
			}
		}
		return result
	}

	handleError := func(res groupResult) (Decision, bool) {
		if res.err == nil {
			return Decision{}, false
		}
		addMatches(res.match)
		reason := fmt.Sprintf("condition evaluation failed: %v", res.err.err)
		if res.err.statement.Effect == EffectDeny {
			match := StatementMatch{
				PolicyIdentity: res.err.policyIdentity,
				PolicyClass:    res.err.policyClass,
				StatementIndex: res.err.statementIndex,
				Sid:            res.err.statement.Sid,
				Effect:         EffectDeny,
			}
			d := Decision{
				Allowed:            false,
				EvalDecision:       "explicitDeny",
				Reason:             reason,
				DecidingPolicy:     copyIdentity(res.err.policyIdentity),
				DecidingStatement:  &match,
				MatchedStatements:  matched,
				EvaluationError:    res.err.err.Error(),
				MissingContextKeys: missingKeys(missing),
			}
			return d, true
		}
		d := implicitDeny(reason, copyIdentity(res.err.policyIdentity), &StatementMatch{
			PolicyIdentity: res.err.policyIdentity,
			PolicyClass:    res.err.policyClass,
			StatementIndex: res.err.statementIndex,
			Sid:            res.err.statement.Sid,
			Effect:         res.err.statement.Effect,
		}, matched, missingKeys(missing))
		d.EvaluationError = res.err.err.Error()
		return d, true
	}

	resourceRes := scan(resourcePolicies, ClassResource, true)
	if d, failed := handleError(resourceRes); failed {
		return d
	}
	addMatches(resourceRes.match)
	if resourceRes.deny != nil {
		return explicitDenyDecision(resourceRes.deny, matched, missingKeys(missing))
	}

	identityRes := scan(input.Identity.Identity, ClassIdentity, false)
	if d, failed := handleError(identityRes); failed {
		return d
	}
	addMatches(identityRes.match)
	if identityRes.deny != nil {
		return explicitDenyDecision(identityRes.deny, matched, missingKeys(missing))
	}

	// Each distinct permissions-boundary policy is an independent ceiling:
	// a role boundary and a session boundary must both allow the action.
	boundaryAllowedAll := true
	for i := range input.Identity.PermissionsBoundary {
		boundaryRes := scan(input.Identity.PermissionsBoundary[i:i+1], ClassPermissionsBoundary, false)
		if d, failed := handleError(boundaryRes); failed {
			return d
		}
		addMatches(boundaryRes.match)
		if boundaryRes.deny != nil {
			return explicitDenyDecision(boundaryRes.deny, matched, missingKeys(missing))
		}
		if boundaryRes.allow == nil {
			boundaryAllowedAll = false
		}
	}

	sessionRes := scan(input.Identity.Session, ClassSession, false)
	if d, failed := handleError(sessionRes); failed {
		return d
	}
	addMatches(sessionRes.match)
	if sessionRes.deny != nil {
		return explicitDenyDecision(sessionRes.deny, matched, missingKeys(missing))
	}

	boundaryPresent := len(input.Identity.PermissionsBoundary) > 0
	sessionPresent := len(input.Identity.Session) > 0
	crossAccount := req.CrossAccount
	requesterAccount := req.Principal.Account()
	if !crossAccount && requesterAccount != "" && req.ResourceOwnerAccount != "" &&
		requesterAccount != req.ResourceOwnerAccount {
		crossAccount = true
	}
	identityAllowed := identityRes.allow != nil
	resourceAllowed := resourceRes.allow != nil
	if req.RequireResourceAllow && !resourceAllowed {
		return implicitDeny(fmt.Sprintf("no resource-based policy allows the %s action", req.Action), nil, nil, matched, missingKeys(missing))
	}
	// KMS grants are represented as resource policies whose identity name is
	// prefixed "Grant:"; they grant like a direct principal grant.
	grantAllow := resourceAllowed && resourceRes.allow != nil &&
		strings.HasPrefix(resourceRes.allow.PolicyIdentity.Name, "Grant:")
	// Same-account resource-policy grants made directly to an IAM user ARN,
	// role/federated session ARN, wildcard, or service/federated/canonical
	// principal are not limited by boundary/session implicit denies. Explicit
	// denies were already applied above. Grants to a role ARN remain limited.
	directResourceGrant := (!crossAccount && resourceAllowed && resourceRes.allowDirect) || grantAllow
	if !directResourceGrant {
		if boundaryPresent && !boundaryAllowedAll {
			return implicitDeny("permissions boundary does not allow the request", nil, nil, matched, missingKeys(missing))
		}
		if sessionPresent && sessionRes.allow == nil {
			return implicitDeny("session policy does not allow the request", nil, nil, matched, missingKeys(missing))
		}
	}

	if crossAccount {
		if !identityAllowed && !resourceAllowed {
			return implicitDeny("cross-account request has no identity or resource-based policy allow", nil, nil, matched, missingKeys(missing))
		}
		if !identityAllowed && !grantAllow {
			return implicitDeny("cross-account request requires an identity-based policy allow", resourceRes.allow.PolicyIdentityPtr(), resourceRes.allow, matched, missingKeys(missing))
		}
		if !resourceAllowed {
			return implicitDeny("cross-account request requires a resource-based policy allow", identityRes.allow.PolicyIdentityPtr(), identityRes.allow, matched, missingKeys(missing))
		}
		deciding := resourceRes.allow
		reason := fmt.Sprintf("allowed by %s for cross-account request", resourceRes.allow.PolicyIdentity.Describe())
		if identityAllowed {
			deciding = identityRes.allow
			reason = fmt.Sprintf("allowed by %s and %s for cross-account request", identityRes.allow.PolicyIdentity.Describe(), resourceRes.allow.PolicyIdentity.Describe())
		}
		return Decision{
			Allowed:            true,
			EvalDecision:       "allowed",
			Reason:             reason,
			DecidingPolicy:     deciding.PolicyIdentityPtr(),
			DecidingStatement:  deciding,
			MatchedStatements:  matched,
			MissingContextKeys: missingKeys(missing),
		}
	}

	if identityAllowed {
		return Decision{
			Allowed:            true,
			EvalDecision:       "allowed",
			Reason:             fmt.Sprintf("allowed by %s", identityRes.allow.PolicyIdentity.Describe()),
			DecidingPolicy:     identityRes.allow.PolicyIdentityPtr(),
			DecidingStatement:  identityRes.allow,
			MatchedStatements:  matched,
			MissingContextKeys: missingKeys(missing),
		}
	}
	accountDelegation := resourceAllowed && resourceRes.allowDelegated && !resourceRes.hasNonDelegated
	if resourceAllowed && !accountDelegation {
		return Decision{
			Allowed:            true,
			EvalDecision:       "allowed",
			Reason:             fmt.Sprintf("allowed by %s", resourceRes.allow.PolicyIdentity.Describe()),
			DecidingPolicy:     resourceRes.allow.PolicyIdentityPtr(),
			DecidingStatement:  resourceRes.allow,
			MatchedStatements:  matched,
			MissingContextKeys: missingKeys(missing),
		}
	}
	if accountDelegation {
		return implicitDeny(fmt.Sprintf("no identity-based or resource-based policy allows the %s action: resource-based policy delegates to the account and requires an identity-based policy allow", req.Action), resourceRes.allow.PolicyIdentityPtr(), resourceRes.allow, matched, missingKeys(missing))
	}
	return implicitDeny("no identity-based or resource-based policy allows the request", nil, nil, matched, missingKeys(missing))
}

type statementError struct {
	err            error
	policyIdentity PolicyIdentity
	policyClass    PolicyClass
	statementIndex int
	statement      Statement
}

func (m *StatementMatch) PolicyIdentityPtr() *PolicyIdentity {
	if m == nil {
		return nil
	}
	id := m.PolicyIdentity
	return &id
}

func copyIdentity(id PolicyIdentity) *PolicyIdentity {
	copy := id
	return &copy
}

func explicitDenyDecision(match *StatementMatch, matched []StatementMatch, missing []string) Decision {
	if match == nil {
		return implicitDeny("explicit deny", nil, nil, matched, missing)
	}
	if !containsMatch(matched, *match) {
		matched = append(matched, *match)
	}
	if match.Sid != "" {
		return Decision{
			Allowed:            false,
			EvalDecision:       "explicitDeny",
			Reason:             fmt.Sprintf("explicit deny in %s (statement %q)", match.PolicyIdentity.Describe(), match.Sid),
			DecidingPolicy:     match.PolicyIdentityPtr(),
			DecidingStatement:  match,
			MatchedStatements:  matched,
			MissingContextKeys: missing,
		}
	}
	return Decision{
		Allowed:            false,
		EvalDecision:       "explicitDeny",
		Reason:             fmt.Sprintf("explicit deny in %s (statement #%d)", match.PolicyIdentity.Describe(), match.StatementIndex),
		DecidingPolicy:     match.PolicyIdentityPtr(),
		DecidingStatement:  match,
		MatchedStatements:  matched,
		MissingContextKeys: missing,
	}
}

func containsMatch(matches []StatementMatch, target StatementMatch) bool {
	for _, m := range matches {
		if m.PolicyIdentity.ID() == target.PolicyIdentity.ID() &&
			m.PolicyClass == target.PolicyClass &&
			m.StatementIndex == target.StatementIndex {
			return true
		}
	}
	return false
}

func implicitDeny(reason string, policy *PolicyIdentity, statement *StatementMatch, matched []StatementMatch, missing []string) Decision {
	return Decision{
		Allowed:            false,
		EvalDecision:       "implicitDeny",
		Reason:             reason,
		DecidingPolicy:     policy,
		DecidingStatement:  statement,
		MatchedStatements:  matched,
		MissingContextKeys: missing,
	}
}

func missingKeys(set map[string]string) []string {
	if len(set) == 0 {
		return nil
	}
	out := make([]string, 0, len(set))
	for _, key := range set {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

func statementMatches(stmt Statement, doc Document, req Request, requirePrincipal bool, missing map[string]string) (bool, error) {
	if !statementActionMatches(stmt, req.Action) {
		return false, nil
	}
	if !statementResourceMatches(stmt, req.Resource, req.Context, doc.SupportsVariables()) {
		return false, nil
	}
	if !stmt.PrincipalMatches(req.Principal, requirePrincipal) {
		return false, nil
	}
	expander := func(value string) string {
		return expandPolicyVariables(value, req.Context, doc.SupportsVariables())
	}
	for _, cond := range stmt.Conditions {
		ok, err := evalConditionEntry(cond, req.Context, expander, missing)
		if err != nil {
			return false, err
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}

func statementActionMatches(stmt Statement, action string) bool {
	if len(stmt.Action) > 0 {
		return actionMatches(stmt.Action, action)
	}
	if len(stmt.NotAction) > 0 {
		return !actionMatches(stmt.NotAction, action)
	}
	return false
}

func statementResourceMatches(stmt Statement, resource string, ctx ConditionContext, variables bool) bool {
	expand := func(pattern string) string {
		return expandPolicyVariables(pattern, ctx, variables)
	}
	if len(stmt.Resource) > 0 {
		for _, pattern := range stmt.Resource {
			if resourcePatternMatches(expand(pattern), resource) {
				return true
			}
		}
		return false
	}
	if len(stmt.NotResource) > 0 {
		for _, pattern := range stmt.NotResource {
			if resourcePatternMatches(expand(pattern), resource) {
				return false
			}
		}
		return true
	}
	return true
}

// resourcePatternMatches applies AWS resource pattern matching with the one
// documented CloudWatch Logs ARN equivalence: a log group ARN with or without
// the trailing ":*" suffix names the same log group.
func resourcePatternMatches(pattern, resource string) bool {
	if globMatch(pattern, resource) {
		return true
	}
	if logsGroupEquivalent(pattern, resource) {
		return true
	}
	return false
}

func logsGroupEquivalent(a, b string) bool {
	na, okA := normalizeLogsGroupARN(a)
	nb, okB := normalizeLogsGroupARN(b)
	return okA && okB && na == nb
}

func normalizeLogsGroupARN(value string) (string, bool) {
	const marker = ":logs:"
	if !strings.Contains(value, marker) || !strings.Contains(value, ":log-group:") {
		return "", false
	}
	if strings.Contains(value, ":log-stream:") {
		return "", false
	}
	value = strings.TrimSuffix(value, ":*")
	return value, true
}

func kmsWildcardPrincipal(stmt Statement) bool {
	if stmt.Principal == nil {
		return false
	}
	if stmt.Principal.Any {
		return true
	}
	for _, entry := range stmt.Principal.AWS {
		if entry == "*" {
			return true
		}
	}
	return false
}
