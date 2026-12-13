package logs

import (
	"context"
	"encoding/json"
	"sort"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

// resolveKMSKey canonicalises a key ID, ARN, or alias through the wired KMS
// resolver. A missing key is a ResourceNotFoundException, matching the Logs
// API's response for an unusable KMS key.
func (p *Provider) resolveKMSKey(ctx context.Context, nr *model.NormalizedRequest, keyID string) (string, error) {
	if keyID == "" {
		return "", logsErr("InvalidParameterException", "kmsKeyId is required", 400)
	}
	if p.kms == nil {
		return keyID, nil
	}
	arn, err := p.kms.ResolveKeyARN(ctx, nr.AccountID, nr.Region, keyID)
	if err != nil {
		return "", notFound(ResourceKMSKey, "The specified KMS key does not exist: "+keyID)
	}
	return arn, nil
}

// AssociateKmsKey attaches a KMS key to an existing log group.
func (p *Provider) AssociateKmsKey(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := paramStr(nr.Params, "logGroupName")
	key, err := p.resolveKMSKey(ctx, nr, paramStr(nr.Params, "kmsKeyId"))
	if err != nil {
		return nil, err
	}

	p.store.mu.Lock()
	defer p.store.mu.Unlock()
	g, err := p.verifyGroupExists(name)
	if err != nil {
		return nil, err
	}
	g.KmsKeyID = key
	return provider.OK(map[string]any{}), nil
}

// DisassociateKmsKey clears the group's KMS key (log data becomes unencrypted).
func (p *Provider) DisassociateKmsKey(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := paramStr(nr.Params, "logGroupName")

	p.store.mu.Lock()
	defer p.store.mu.Unlock()
	g, err := p.verifyGroupExists(name)
	if err != nil {
		return nil, err
	}
	g.KmsKeyID = ""
	return provider.OK(map[string]any{}), nil
}

// ─── Resource policies ───────────────────────────────────────────────────────

// PutResourcePolicy creates or replaces an account-level resource policy.
func (p *Provider) PutResourcePolicy(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := paramStr(nr.Params, "policyName")
	if name == "" {
		return nil, logsErr("InvalidParameterException", "policyName is required", 400)
	}
	doc := paramStr(nr.Params, "policyDocument")
	if doc == "" {
		return nil, logsErr("InvalidParameterException", "policyDocument is required", 400)
	}
	if !json.Valid([]byte(doc)) {
		return nil, logsErr("InvalidParameterException", "policyDocument must be valid JSON", 400)
	}
	scope := paramStr(nr.Params, "policyScope")
	if scope != "" && scope != "ACCOUNT" && scope != "RESOURCE" {
		return nil, logsErr("InvalidParameterException", "policyScope must be ACCOUNT or RESOURCE", 400)
	}

	p.store.mu.Lock()
	defer p.store.mu.Unlock()
	p.store.resourcePolicies[name] = &ResourcePolicy{
		PolicyName:      name,
		PolicyDocument:  doc,
		LastUpdatedTime: clock.Now().UnixMilli(),
		PolicyScope:     scope,
	}
	return provider.OK(map[string]any{}), nil
}

// DescribeResourcePolicies lists resource policies, optionally narrowed to one
// policy name.
func (p *Provider) DescribeResourcePolicies(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := paramStr(nr.Params, "policyName")
	limit := paramInt(nr.Params, "limit", 50)
	if limit <= 0 || limit > 50 {
		limit = 50
	}
	nextToken := paramStr(nr.Params, "nextToken")

	p.store.mu.RLock()
	defer p.store.mu.RUnlock()

	names := make([]string, 0, len(p.store.resourcePolicies))
	for policyName := range p.store.resourcePolicies {
		if name != "" && policyName != name {
			continue
		}
		names = append(names, policyName)
	}
	sort.Strings(names)
	if nextToken != "" {
		start := 0
		for start < len(names) && names[start] <= nextToken {
			start++
		}
		names = names[start:]
	}
	next := ""
	if len(names) > limit {
		next = names[limit-1]
		names = names[:limit]
	}

	out := make([]any, 0, len(names))
	for _, policyName := range names {
		policy := p.store.resourcePolicies[policyName]
		item := map[string]any{
			"policyName":      policy.PolicyName,
			"policyDocument":  policy.PolicyDocument,
			"lastUpdatedTime": policy.LastUpdatedTime,
		}
		if policy.PolicyScope != "" {
			item["policyScope"] = policy.PolicyScope
		}
		out = append(out, item)
	}
	result := map[string]any{"resourcePolicies": out}
	if next != "" {
		result["nextToken"] = next
	}
	return provider.OK(result), nil
}

// DeleteResourcePolicy removes a resource policy by name.
func (p *Provider) DeleteResourcePolicy(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := paramStr(nr.Params, "policyName")
	if name == "" {
		return nil, logsErr("InvalidParameterException", "policyName is required", 400)
	}

	p.store.mu.Lock()
	defer p.store.mu.Unlock()
	if _, ok := p.store.resourcePolicies[name]; !ok {
		return nil, notFound("resource-policy", "The specified resource policy does not exist: "+name)
	}
	delete(p.store.resourcePolicies, name)
	return provider.OK(map[string]any{}), nil
}
