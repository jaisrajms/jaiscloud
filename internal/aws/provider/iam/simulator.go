package iam

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	authzpolicy "jaiscloud/internal/aws/authz/policy"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

// EvalResult holds the outcome of a single (action, resource) evaluation.
type EvalResult struct {
	EvalActionName   string
	EvalResourceName string
	EvalDecision     string // "allowed" | "explicitDeny" | "implicitDeny"
}

// SimulatePolicies evaluates each (action, resource) pair against the provided
// policy document strings using the IAM policy evaluator. Decision: explicit
// Deny wins; otherwise Allow wins; default implicitDeny.
func SimulatePolicies(policyDocs []string, actions []string, resources []string) []EvalResult {
	policies := make([]authzpolicy.Policy, 0, len(policyDocs))
	for i, doc := range policyDocs {
		identity := authzpolicy.PolicyIdentity{
			Kind: authzpolicy.PolicyKindInline,
			Name: fmt.Sprintf("policy-%d", i),
		}
		parsed, err := authzpolicy.ParsePolicy(doc, identity)
		if err != nil {
			continue
		}
		policies = append(policies, parsed)
	}
	evaluator := &authzpolicy.Evaluator{}
	var results []EvalResult
	for _, action := range actions {
		for _, resource := range resources {
			decision := evaluator.Evaluate(authzpolicy.EvaluationInput{
				Request: authzpolicy.Request{Action: action, Resource: resource},
				Identity: authzpolicy.IdentityPolicies{
					Identity: policies,
				},
			})
			results = append(results, EvalResult{
				EvalActionName:   action,
				EvalResourceName: resource,
				EvalDecision:     decision.EvalDecision,
			})
		}
	}
	return results
}

func (p *IAMProvider) SimulatePrincipalPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	principalSource := strParam(nr.Params, "PolicySourceArn")
	ref, err := p.resolvePrincipalRef(ctx, nr.AccountID, principalSource)
	if err != nil {
		return nil, err
	}
	opts, err := simulationCollectionOptions(nr.Params)
	if err != nil {
		return nil, err
	}
	source := &iamCollectionSource{provider: p, account: nr.AccountID}
	identity, err := authzpolicy.CollectIdentityPolicies(ctx, source, ref, opts)
	if err != nil {
		return nil, err
	}
	if len(identity.ParseErrors) > 0 {
		return nil, model.NewProviderError("MalformedPolicyDocument", strings.Join(identity.ParseErrors, "; "), http.StatusBadRequest)
	}
	resourcePolicies, err := parseSimulationResourcePolicy(nr.Params)
	if err != nil {
		return nil, err
	}
	callerARN := strParam(nr.Params, "CallerArn")
	if callerARN == "" {
		callerARN = ref.ARN
	}
	return evaluateSimulation(nr.Params, identity, authzpolicy.PrincipalFromARN(callerARN), resourcePolicies)
}

func (p *IAMProvider) SimulateCustomPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	docs := simulationStringList(nr.Params, "PolicyInputList")
	identity := authzpolicy.IdentityPolicies{}
	for i, doc := range docs {
		identityDoc := authzpolicy.PolicyIdentity{
			Kind: authzpolicy.PolicyKindInline,
			Name: fmt.Sprintf("PolicyInputList[%d]", i),
		}
		parsed, err := authzpolicy.ParsePolicy(doc, identityDoc)
		if err != nil {
			return nil, model.NewProviderError("MalformedPolicyDocument", fmt.Sprintf("PolicyInputList[%d]: %v", i, err), http.StatusBadRequest)
		}
		identity.Identity = append(identity.Identity, parsed)
	}
	boundaryDocs := simulationStringList(nr.Params, "PermissionsBoundaryPolicyInputList")
	for i, doc := range boundaryDocs {
		boundaryDoc := authzpolicy.PolicyIdentity{
			Kind: authzpolicy.PolicyKindPermissionsBoundary,
			Name: fmt.Sprintf("PermissionsBoundaryPolicyInputList[%d]", i),
		}
		parsed, err := authzpolicy.ParsePolicy(doc, boundaryDoc)
		if err != nil {
			return nil, model.NewProviderError("MalformedPolicyDocument", fmt.Sprintf("PermissionsBoundaryPolicyInputList[%d]: %v", i, err), http.StatusBadRequest)
		}
		identity.PermissionsBoundary = append(identity.PermissionsBoundary, parsed)
	}
	resourcePolicies, err := parseSimulationResourcePolicy(nr.Params)
	if err != nil {
		return nil, err
	}
	principal := authzpolicy.PrincipalContext{}
	if callerARN := strParam(nr.Params, "CallerArn"); callerARN != "" {
		principal = authzpolicy.PrincipalFromARN(callerARN)
	}
	return evaluateSimulation(nr.Params, identity, principal, resourcePolicies)
}

func simulationCollectionOptions(params map[string]any) (authzpolicy.CollectionOptions, error) {
	var opts authzpolicy.CollectionOptions
	for i, doc := range simulationStringList(params, "PolicyInputList") {
		opts.Additional = append(opts.Additional, authzpolicy.PolicyDocumentInput{
			Identity: authzpolicy.PolicyIdentity{
				Kind: authzpolicy.PolicyKindInline,
				Name: fmt.Sprintf("PolicyInputList[%d]", i),
			},
			Document: doc,
		})
	}
	for i, doc := range simulationStringList(params, "PermissionsBoundaryPolicyInputList") {
		opts.PermissionsBoundaryOverride = append(opts.PermissionsBoundaryOverride, authzpolicy.PolicyDocumentInput{
			Identity: authzpolicy.PolicyIdentity{
				Kind: authzpolicy.PolicyKindPermissionsBoundary,
				Name: fmt.Sprintf("PermissionsBoundaryPolicyInputList[%d]", i),
			},
			Document: doc,
		})
	}
	return opts, nil
}

func parseSimulationResourcePolicy(params map[string]any) ([]authzpolicy.Policy, error) {
	raw := strParam(params, "ResourcePolicy")
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	parsed, err := authzpolicy.ParsePolicy(raw, authzpolicy.PolicyIdentity{
		Kind: authzpolicy.PolicyKindResource,
		Name: "ResourcePolicy",
	})
	if err != nil {
		return nil, model.NewProviderError("MalformedPolicyDocument", "ResourcePolicy: "+err.Error(), http.StatusBadRequest)
	}
	return []authzpolicy.Policy{parsed}, nil
}

func evaluateSimulation(params map[string]any, identity authzpolicy.IdentityPolicies, principal authzpolicy.PrincipalContext, resourcePolicies []authzpolicy.Policy) (*model.ProviderResponse, error) {
	actions := simulationStringList(params, "ActionNames")
	resources := simulationStringList(params, "ResourceArns")
	if len(resources) == 0 {
		resources = []string{"*"}
	}
	condCtx, err := simulationConditionContext(params)
	if err != nil {
		return nil, err
	}
	evaluator := &authzpolicy.Evaluator{}
	results := make([]map[string]any, 0, len(actions)*len(resources))
	for _, action := range actions {
		for _, resource := range resources {
			decision := evaluator.Evaluate(authzpolicy.EvaluationInput{
				Request: authzpolicy.Request{
					Action:               action,
					Resource:             resource,
					Principal:            principal,
					Context:              condCtx,
					ResourceOwnerAccount: strParam(params, "ResourceOwner"),
				},
				Identity:         identity,
				ResourcePolicies: resourcePolicies,
			})
			results = append(results, simulationResultMap(decision, action, resource))
		}
	}
	return provider.OK(map[string]any{
		"EvaluationResults": results,
		"IsTruncated":       false,
	}), nil
}

func simulationResultMap(decision authzpolicy.Decision, action, resource string) map[string]any {
	matched := make([]any, 0, len(decision.MatchedStatements))
	for _, m := range decision.MatchedStatements {
		matched = append(matched, map[string]any{
			"SourcePolicyId":   m.PolicyIdentity.ID(),
			"SourcePolicyType": simulationPolicyType(m.PolicyIdentity),
			"StartLine":        0,
			"EndLine":          0,
		})
	}
	missing := make([]any, 0, len(decision.MissingContextKeys))
	for _, key := range decision.MissingContextKeys {
		missing = append(missing, key)
	}
	return map[string]any{
		"EvalActionName":       action,
		"EvalResourceName":     resource,
		"EvalDecision":         decision.EvalDecision,
		"MatchedStatements":    matched,
		"MissingContextValues": missing,
	}
}

func simulationPolicyType(identity authzpolicy.PolicyIdentity) string {
	switch identity.Kind {
	case authzpolicy.PolicyKindManaged:
		if isAWSManagedPolicyARN(identity.ARN) {
			return "aws-managed"
		}
		return "user-managed"
	case authzpolicy.PolicyKindInline:
		switch identity.OwnerType {
		case string(authzpolicy.PrincipalRefUser):
			return "user"
		case string(authzpolicy.PrincipalRefRole):
			return "role"
		case string(authzpolicy.PrincipalRefGroup):
			return "group"
		}
		return "user"
	case authzpolicy.PolicyKindResource, authzpolicy.PolicyKindTrust:
		return "resource"
	default:
		return "user-managed"
	}
}

func simulationStringList(params map[string]any, key string) []string {
	raw, ok := params[key]
	if !ok || raw == nil {
		return nil
	}
	switch v := raw.(type) {
	case []string:
		return append([]string(nil), v...)
	case string:
		if v == "" {
			return nil
		}
		return []string{v}
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		return out
	}
	return nil
}

func simulationConditionContext(params map[string]any) (*authzpolicy.MapContext, error) {
	ctx := &authzpolicy.MapContext{}
	raw, ok := params["ContextEntries"]
	if !ok || raw == nil {
		return ctx, nil
	}
	entries, ok := raw.([]any)
	if !ok {
		if typed, ok := raw.([]map[string]any); ok {
			entries = make([]any, len(typed))
			for i, item := range typed {
				entries[i] = item
			}
		} else {
			return nil, model.NewProviderError("ValidationError", "ContextEntries must be a list", http.StatusBadRequest)
		}
	}
	for _, rawEntry := range entries {
		entry, ok := rawEntry.(map[string]any)
		if !ok {
			continue
		}
		key, _ := entry["ContextKeyName"].(string)
		if strings.TrimSpace(key) == "" {
			continue
		}
		values := simulationStringList(entry, "ContextKeyValues")
		if len(values) == 0 {
			if s, ok := entry["ContextKeyValues"].(string); ok && s != "" {
				values = []string{s}
			}
		}
		if len(values) == 0 {
			if value, exists := entry["ContextKeyValue"]; exists {
				cv, err := authzpolicy.NewContextValue(value)
				if err != nil {
					return nil, model.NewProviderError("ValidationError", err.Error(), http.StatusBadRequest)
				}
				if err := ctx.Set(key, cv); err != nil {
					return nil, model.NewProviderError("ValidationError", err.Error(), http.StatusBadRequest)
				}
				continue
			}
		}
		if err := ctx.Set(key, values); err != nil {
			return nil, model.NewProviderError("ValidationError", err.Error(), http.StatusBadRequest)
		}
	}
	return ctx, nil
}
