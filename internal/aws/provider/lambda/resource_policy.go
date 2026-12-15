package lambda

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"jaiscloud/internal/aws/authz/policy"
	"jaiscloud/internal/store"
)

// PoliciesFor supplies a Lambda function's resource policy (statements added
// by AddPermission) as a resource-based policy for the shared evaluator.
// Qualified aliases/versions load both the function's base policy and the
// qualified policy; each statement's Resource field scopes it.
func (p *FunctionProvider) PoliciesFor(ctx context.Context, req policy.Request) ([]policy.Policy, error) {
	if p == nil || p.resources == nil {
		return nil, nil
	}
	parts := strings.SplitN(req.Resource, ":", 6)
	if len(parts) != 6 || parts[2] != "lambda" || !strings.HasPrefix(parts[5], "function:") {
		return nil, nil
	}
	account, region := parts[4], parts[3]
	rest := strings.TrimPrefix(parts[5], "function:")
	segs := strings.Split(rest, ":")
	if len(segs) == 0 || segs[0] == "" {
		return nil, nil
	}
	name := segs[0]
	qualifier := ""
	if len(segs) > 1 {
		qualifier = segs[1]
	}
	var statements []policyStatement
	keys := []string{permissionPolicyKey(name, "")}
	if qualifier != "" && qualifier != "$LATEST" {
		keys = append([]string{permissionPolicyKey(name, qualifier)}, keys...)
	}
	for _, key := range keys {
		entry, gerr := p.resources.Get(ctx, account, region, resTypePolicies, key)
		if gerr != nil {
			if errors.Is(gerr, store.ErrNotFound) {
				continue
			}
			return nil, gerr
		}
		var doc policyDocument
		if len(entry.Data) > 0 {
			if jerr := json.Unmarshal(entry.Data, &doc); jerr != nil {
				return nil, jerr
			}
		}
		statements = append(statements, doc.Statement...)
	}
	if len(statements) == 0 {
		return nil, nil
	}
	doc := policyDocument{Version: "2012-10-17", Id: name, Statement: statements}
	raw, err := json.Marshal(doc)
	if err != nil {
		return nil, err
	}
	parsed, err := policy.ParsePolicy(string(raw), policy.PolicyIdentity{
		Kind: policy.PolicyKindResource,
		ARN:  req.Resource,
		Name: "FunctionPolicy:" + name,
	})
	if err != nil {
		return nil, err
	}
	return []policy.Policy{parsed}, nil
}

// FunctionRole returns a function's current execution role for PassRole change
// detection. It implements authz.FunctionRoleLookup.
func (p *FunctionProvider) FunctionRole(ctx context.Context, account, region, identifier string) (string, bool, error) {
	if p == nil || p.resources == nil {
		return "", false, nil
	}
	name := identifier
	if idx := strings.Index(name, ":function:"); idx >= 0 {
		rest := name[idx+len(":function:"):]
		name = strings.SplitN(rest, ":", 2)[0]
	} else {
		name = extractFunctionName(name)
	}
	cfg, err := p.loadConfig(ctx, account, region, name)
	if err != nil {
		return "", false, nil
	}
	return cfg.Role, true, nil
}

// ResourceTagsForARN implements authz.ResourceTagLookup for Lambda functions,
// layers and event source mappings.
func (p *FunctionProvider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	if p == nil || p.resources == nil || !strings.HasPrefix(resourceARN, "arn:") {
		return nil, nil
	}
	parts := strings.SplitN(resourceARN, ":", 6)
	if len(parts) != 6 || !strings.EqualFold(parts[2], "lambda") {
		return nil, nil
	}
	account, region := parts[4], parts[3]
	target, err := parseLambdaTagTarget(resourceARN)
	if err != nil {
		return nil, nil
	}
	if target.kind == lambdaTagFunction {
		cfg, lerr := p.loadConfig(ctx, account, region, target.name)
		if lerr != nil {
			if errors.Is(lerr, store.ErrNotFound) {
				return nil, nil
			}
			return nil, lerr
		}
		if len(cfg.Tags) == 0 {
			return nil, nil
		}
		out := make(map[string]string, len(cfg.Tags))
		for k, v := range cfg.Tags {
			out[k] = v
		}
		return out, nil
	}
	tags, lerr := p.loadResourceTags(ctx, account, region, target.arn)
	if lerr != nil {
		return nil, lerr
	}
	if len(tags) == 0 {
		return nil, nil
	}
	return tags, nil
}
