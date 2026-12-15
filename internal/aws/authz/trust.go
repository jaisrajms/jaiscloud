package authz

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"jaiscloud/internal/aws/authz/policy"
)

// TrustInput describes one role-assumption trust evaluation.
type TrustInput struct {
	PolicyDocument string
	RoleARN        string
	Action         string // sts:AssumeRole, sts:AssumeRoleWithWebIdentity, sts:AssumeRoleWithSAML

	// Principal is the caller (user/role/assumed-role/root/service/anonymous).
	Principal policy.PrincipalContext
	// FederatedPrincipals supplies alternative federated principal values
	// (issuer URL, normalized issuer host, provider ARN, SAML provider ARN)
	// matched against Principal.Federated entries.
	FederatedPrincipals []string

	// PrincipalRoleARN optionally supplies the underlying IAM role ARN for an
	// assumed-role caller (used for aws:PrincipalArn).
	PrincipalRoleARN string

	// BaseContext supplies the request condition context. Trust-specific
	// values below are layered on top.
	BaseContext policy.ConditionContext

	ExternalID        string
	RoleSessionName   string
	SourceIdentity    string
	TransitiveTagKeys []string
	SessionTags       map[string]string

	Issuer     string
	OIDCClaims map[string]any
	SAMLAttrs  map[string]string
}

// TrustDecision is the structured result of trust-policy evaluation.
type TrustDecision struct {
	Allowed        bool
	Decision       policy.Decision
	Reason         string
	PrincipalTried []policy.PrincipalContext
}

// EvaluateTrustPolicy parses and evaluates a role trust policy document.
// Unsupported conditions fail closed through the policy evaluator; a trust
// statement without a Principal/NotPrincipal never matches.
func EvaluateTrustPolicy(input TrustInput) TrustDecision {
	doc := strings.TrimSpace(input.PolicyDocument)
	if doc == "" {
		return TrustDecision{Allowed: false, Reason: "role has no trust policy document"}
	}
	pol, err := policy.ParsePolicy(doc, policy.PolicyIdentity{
		Kind: policy.PolicyKindTrust,
		ARN:  input.RoleARN,
		Name: "AssumeRolePolicyDocument",
	})
	if err != nil {
		return TrustDecision{Allowed: false, Reason: fmt.Sprintf("malformed trust policy: %v", err)}
	}
	action := strings.TrimSpace(input.Action)
	if action == "" {
		action = "sts:AssumeRole"
	}
	ctx := trustConditionContext(input)
	candidates := trustPrincipalCandidates(input)
	if len(candidates) == 0 {
		return TrustDecision{Allowed: false, Reason: "no principal to evaluate against trust policy"}
	}
	// Evaluate every principal representation. An explicit Deny on any
	// candidate representation must override an Allow from another candidate.
	var allowDecision *policy.Decision
	var denyDecision *policy.Decision
	var firstImplicit policy.Decision
	for _, principal := range candidates {
		decision := policy.EvaluatePolicyDocument(pol, policy.Request{
			Action:    action,
			Resource:  input.RoleARN,
			Principal: principal,
			Context:   ctx,
		})
		if decision.EvalDecision == "explicitDeny" {
			d := decision
			denyDecision = &d
			continue
		}
		if decision.Allowed {
			if allowDecision == nil {
				d := decision
				allowDecision = &d
			}
			continue
		}
		if firstImplicit.EvalDecision == "" {
			firstImplicit = decision
		}
	}
	if denyDecision != nil {
		return TrustDecision{
			Allowed:        false,
			Decision:       *denyDecision,
			Reason:         denyDecision.Explain(),
			PrincipalTried: candidates,
		}
	}
	if allowDecision != nil {
		return TrustDecision{
			Allowed:        true,
			Decision:       *allowDecision,
			Reason:         allowDecision.Explain(),
			PrincipalTried: candidates,
		}
	}
	chosen := firstImplicit
	reason := chosen.Explain()
	if reason == "" {
		reason = "trust policy does not allow the principal to assume the role"
	}
	return TrustDecision{
		Allowed:        false,
		Decision:       chosen,
		Reason:         reason,
		PrincipalTried: candidates,
	}
}

func trustPrincipalCandidates(input TrustInput) []policy.PrincipalContext {
	base := input.Principal
	if base.Type == "" && base.ARN != "" {
		base = policy.PrincipalFromARN(base.ARN)
	}
	var out []policy.PrincipalContext
	seen := map[string]bool{}
	add := func(pc policy.PrincipalContext) {
		key := string(pc.Type) + "|" + pc.ARN + "|" + pc.Service + "|" + pc.Federated + "|" + pc.AccountID
		if !seen[key] {
			seen[key] = true
			out = append(out, pc)
		}
	}
	if base.Type == policy.PrincipalTypeService || base.Service != "" {
		add(base)
	} else if base.Type == policy.PrincipalTypeFederated || base.Federated != "" || len(input.FederatedPrincipals) > 0 {
		// Federated candidates represent the same request; try the primary
		// context and each issuer/provider representation. Federated callers
		// do not match AWS account/ARN principals; they match Federated
		// entries (or an explicit wildcard).
		baseFederated := base
		baseFederated.AccountID = ""
		if baseFederated.Federated == "" && baseFederated.ARN != "" {
			baseFederated.Federated = baseFederated.ARN
		}
		baseFederated.ARN = ""
		if baseFederated.Type != "" || baseFederated.Federated != "" {
			add(baseFederated)
		}
		for _, fp := range input.FederatedPrincipals {
			fp = strings.TrimSpace(fp)
			if fp == "" {
				continue
			}
			pc := baseFederated
			pc.Type = policy.PrincipalTypeFederated
			pc.Federated = fp
			add(pc)
		}
	} else {
		add(base)
	}
	if len(out) == 0 {
		// Empty base means anonymous; it is still a candidate so wildcard
		// trust policies can be evaluated explicitly.
		add(base)
	}
	return out
}

func trustConditionContext(input TrustInput) policy.ConditionContext {
	extra := map[string][]string{}
	set := func(key string, values ...string) {
		var filtered []string
		for _, v := range values {
			if v != "" {
				filtered = append(filtered, v)
			}
		}
		if len(filtered) > 0 {
			extra[key] = filtered
		}
	}
	baseHas := func(key string) bool {
		if input.BaseContext == nil {
			return false
		}
		_, ok := input.BaseContext.Get(key)
		return ok
	}
	principalARN := input.PrincipalRoleARN
	if principalARN == "" && input.Principal.Type == policy.PrincipalTypeAssumedRole {
		principalARN = roleARNFromAssumedRoleARN(input.Principal.ARN)
	}
	if principalARN == "" {
		principalARN = input.Principal.ARN
	}
	if principalARN != "" && !baseHas("aws:PrincipalArn") {
		set("aws:PrincipalArn", principalARN)
	}
	if input.Principal.AccountID != "" && !baseHas("aws:PrincipalAccount") {
		set("aws:PrincipalAccount", input.Principal.AccountID)
	}
	if input.ExternalID != "" {
		set("sts:ExternalId", input.ExternalID)
	}
	if input.RoleSessionName != "" {
		set("sts:RoleSessionName", input.RoleSessionName)
	}
	if input.SourceIdentity != "" {
		set("sts:SourceIdentity", input.SourceIdentity)
	}
	if len(input.TransitiveTagKeys) > 0 {
		set("sts:TransitiveTagKeys", input.TransitiveTagKeys...)
	}
	var tagKeys []string
	for k, v := range input.SessionTags {
		if k != "" {
			set("aws:RequestTag/"+k, v)
			tagKeys = append(tagKeys, k)
		}
	}
	if len(tagKeys) > 0 {
		sort.Strings(tagKeys)
		set("aws:TagKeys", tagKeys...)
	}
	if input.Issuer != "" {
		issuerHost := strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(input.Issuer), "https://"), "http://")
		issuerHost = strings.TrimRight(issuerHost, "/")
		for key, val := range input.OIDCClaims {
			values := claimValues(val)
			if len(values) == 0 {
				continue
			}
			set(issuerHost+":"+key, values...)
		}
	}
	for key, val := range input.SAMLAttrs {
		if key != "" {
			set("saml:"+key, val)
		}
	}
	return NewOverlayContext(input.BaseContext, extra)
}

func claimValues(v any) []string {
	switch x := v.(type) {
	case nil:
		return nil
	case string:
		if x == "" {
			return nil
		}
		return []string{x}
	case bool:
		return []string{strconv.FormatBool(x)}
	case json.Number:
		return []string{x.String()}
	case float64:
		return []string{strconv.FormatFloat(x, 'f', -1, 64)}
	case []any:
		var out []string
		for _, item := range x {
			out = append(out, claimValues(item)...)
		}
		return out
	case []string:
		return append([]string(nil), x...)
	default:
		return []string{fmt.Sprint(x)}
	}
}
