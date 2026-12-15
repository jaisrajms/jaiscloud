package parameter

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

func parameterNameFromResourceRef(ref string) string {
	ref = strings.TrimSpace(ref)
	if strings.HasPrefix(ref, "arn:") {
		if parsed, err := awsarn.Parse(ref); err == nil && strings.EqualFold(parsed.Service, "ssm") {
			if strings.HasPrefix(parsed.Resource, "parameter/") {
				return Normalize(strings.TrimPrefix(parsed.Resource, "parameter/"))
			}
			return ""
		}
		return ""
	}
	if ref == "" {
		return ""
	}
	return Normalize(ref)
}

func policyReferenceFromParams(params map[string]any) string {
	for _, key := range []string{"ResourceArn", "ResourceARN", "ResourceId", "Name"} {
		if v, ok := params[key].(string); ok && v != "" {
			return v
		}
	}
	return ""
}

// PutResourcePolicy stores a resource-based policy document on a parameter.
func (p *ParameterProvider) PutResourcePolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := parameterNameFromResourceRef(policyReferenceFromParams(nr.Params))
	if name == "" {
		return nil, model.NewProviderError("InvalidParameter", "ResourceArn must reference an SSM parameter", 400)
	}
	policy, _ := nr.Params["Policy"].(string)
	if policy == "" {
		policy, _ = nr.Params["ResourcePolicy"].(string)
	}
	if policy == "" {
		return nil, model.NewProviderError("ValidationException", "Policy is required", 400)
	}
	policyID, _ := nr.Params["PolicyId"].(string)
	if policyID == "" {
		policyID = "policy-" + shortPolicyHash(policy)
	}
	if _, err := p.store.SetParameterResourcePolicy(ctx, nr.AccountID, name, policy, policyID); err != nil {
		if errors.Is(err, ErrParameterNotFound) {
			return nil, model.NewProviderError("ParameterNotFound", "parameter not found: "+name, 400)
		}
		return nil, fmt.Errorf("ssm: save resource policy: %w", err)
	}
	return provider.OK(map[string]any{
		"PolicyId":   policyID,
		"PolicyHash": shortPolicyHash(policy),
	}), nil
}

// GetResourcePolicies returns the resource policy attached to a parameter.
func (p *ParameterProvider) GetResourcePolicies(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := parameterNameFromResourceRef(policyReferenceFromParams(nr.Params))
	if name == "" {
		return nil, model.NewProviderError("InvalidParameter", "ResourceArn must reference an SSM parameter", 400)
	}
	e, err := p.store.GetParameter(ctx, nr.AccountID, name)
	if errors.Is(err, ErrParameterNotFound) {
		return nil, model.NewProviderError("ParameterNotFound", "parameter not found: "+name, 400)
	}
	if err != nil {
		return nil, fmt.Errorf("ssm: get resource policy: %w", err)
	}
	policies := []map[string]any{}
	if strings.TrimSpace(e.ResourcePolicy) != "" {
		policyID := e.ResourcePolicyID
		if policyID == "" {
			policyID = "policy-" + shortPolicyHash(e.ResourcePolicy)
		}
		policies = append(policies, map[string]any{
			"PolicyId":   policyID,
			"PolicyHash": shortPolicyHash(e.ResourcePolicy),
			"Policy":     e.ResourcePolicy,
		})
	}
	return provider.OK(map[string]any{"Policies": policies}), nil
}

// DeleteResourcePolicy removes the resource policy attached to a parameter.
func (p *ParameterProvider) DeleteResourcePolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := parameterNameFromResourceRef(policyReferenceFromParams(nr.Params))
	if name == "" {
		return nil, model.NewProviderError("InvalidParameter", "ResourceArn must reference an SSM parameter", 400)
	}
	if _, err := p.store.SetParameterResourcePolicy(ctx, nr.AccountID, name, "", ""); err != nil {
		if errors.Is(err, ErrParameterNotFound) {
			return nil, model.NewProviderError("ParameterNotFound", "parameter not found: "+name, 400)
		}
		return nil, fmt.Errorf("ssm: save resource policy: %w", err)
	}
	return provider.OK(map[string]any{}), nil
}

func shortPolicyHash(policy string) string {
	sum := sha256.Sum256([]byte(policy))
	return hex.EncodeToString(sum[:8])
}

// ResourcePolicyDocument implements authz.ResourcePolicyLookup for parameters.
func (p *ParameterProvider) ResourcePolicyDocument(ctx context.Context, resourceARN string) (string, error) {
	if p == nil || p.store == nil {
		return "", nil
	}
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || !strings.EqualFold(parsed.Service, "ssm") || !strings.HasPrefix(parsed.Resource, "parameter/") {
		return "", nil
	}
	name := Normalize(strings.TrimPrefix(parsed.Resource, "parameter/"))
	e, err := p.store.GetParameter(ctx, parsed.AccountID, name)
	if errors.Is(err, ErrParameterNotFound) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return e.ResourcePolicy, nil
}

// ResourceTagsForARN implements authz.ResourceTagLookup for parameters.
func (p *ParameterProvider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	if p == nil || p.store == nil {
		return nil, nil
	}
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || !strings.EqualFold(parsed.Service, "ssm") || !strings.HasPrefix(parsed.Resource, "parameter/") {
		return nil, nil
	}
	name := Normalize(strings.TrimPrefix(parsed.Resource, "parameter/"))
	e, err := p.store.GetParameter(ctx, parsed.AccountID, name)
	if errors.Is(err, ErrParameterNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(e.Tags))
	for k, v := range e.Tags {
		out[k] = v
	}
	return out, nil
}
