package logs

import (
	"context"
	"encoding/json"
	"sort"
	"strconv"
	"strings"

	"jaiscloud/internal/aws/authz/policy"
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

func logsPolicyMapKey(account, region, name string) string {
	return account + "\x00" + region + "\x00" + name
}

func normalizeLogsPolicyResourceARN(arn string) string {
	return strings.TrimSuffix(strings.TrimSpace(arn), ":*")
}

func logsPolicyResourceMatches(policyARN, resourceARN string) bool {
	policyARN = normalizeLogsPolicyResourceARN(policyARN)
	resourceARN = normalizeLogsPolicyResourceARN(resourceARN)
	if policyARN == "" || resourceARN == "" {
		return false
	}
	if policyARN == resourceARN {
		return true
	}
	// A resource policy scoped to a log group applies to that group's streams.
	if strings.HasPrefix(resourceARN, policyARN+":log-stream:") {
		return true
	}
	return false
}

func validateLogsResourcePolicy(doc string) error {
	parsed, err := policy.ParsePolicy(doc, policy.PolicyIdentity{
		Kind: policy.PolicyKindResource,
		Name: "logs-resource-policy",
	})
	if err != nil {
		return err
	}
	for i, stmt := range parsed.Document.Statement {
		if stmt.Principal == nil && stmt.NotPrincipal == nil {
			return logsErr("InvalidParameterException", "Statement["+strconv.Itoa(i)+"]: resource policy statements require Principal or NotPrincipal", 400)
		}
		if len(stmt.Resource) == 0 && len(stmt.NotResource) == 0 {
			return logsErr("InvalidParameterException", "Statement["+strconv.Itoa(i)+"]: resource policy statements require Resource or NotResource", 400)
		}
	}
	return nil
}

// PutResourcePolicy creates or replaces an account/region-scoped resource policy.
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
	if err := validateLogsResourcePolicy(doc); err != nil {
		return nil, err
	}
	scope := paramStr(nr.Params, "policyScope")
	if scope != "" && scope != "ACCOUNT" && scope != "RESOURCE" {
		return nil, logsErr("InvalidParameterException", "policyScope must be ACCOUNT or RESOURCE", 400)
	}
	resourceARN := strings.TrimSpace(paramStr(nr.Params, "resourceArn"))
	if resourceARN == "" {
		resourceARN = strings.TrimSpace(paramStr(nr.Params, "resourceARN"))
	}
	if scope == "RESOURCE" && resourceARN == "" {
		return nil, logsErr("InvalidParameterException", "resourceArn is required when policyScope is RESOURCE", 400)
	}
	if resourceARN != "" {
		parts := strings.SplitN(resourceARN, ":", 6)
		if len(parts) != 6 || !strings.EqualFold(parts[2], "logs") {
			return nil, logsErr("InvalidParameterException", "resourceArn must be a CloudWatch Logs ARN", 400)
		}
	}
	account, region := nr.AccountID, nr.Region
	if account == "" {
		account = "000000000000"
	}
	if region == "" {
		region = "us-east-1"
	}

	p.store.mu.Lock()
	defer p.store.mu.Unlock()
	key := logsPolicyMapKey(account, region, name)
	stored := &ResourcePolicy{
		PolicyName:      name,
		PolicyDocument:  doc,
		LastUpdatedTime: clock.Now().UnixMilli(),
		PolicyScope:     scope,
		AccountID:       account,
		Region:          region,
		ResourceArn:     resourceARN,
	}
	p.store.resourcePolicies[key] = stored
	return provider.OK(map[string]any{"resourcePolicy": resourcePolicyData(stored)}), nil
}

func resourcePolicyData(policy *ResourcePolicy) map[string]any {
	item := map[string]any{
		"policyName":      policy.PolicyName,
		"policyDocument":  policy.PolicyDocument,
		"lastUpdatedTime": policy.LastUpdatedTime,
	}
	if policy.PolicyScope != "" {
		item["policyScope"] = policy.PolicyScope
	}
	if policy.ResourceArn != "" {
		item["resourceArn"] = policy.ResourceArn
	}
	return item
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
	policyByKey := map[string]*ResourcePolicy{}
	for _, policy := range p.store.resourcePolicies {
		if policy == nil {
			continue
		}
		if policy.AccountID != "" && nr.AccountID != "" && policy.AccountID != nr.AccountID {
			continue
		}
		if policy.Region != "" && nr.Region != "" && policy.Region != nr.Region {
			continue
		}
		if name != "" && policy.PolicyName != name {
			continue
		}
		names = append(names, policy.PolicyName)
		policyByKey[policy.PolicyName] = policy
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
		out = append(out, resourcePolicyData(policyByKey[policyName]))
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
	account, region := nr.AccountID, nr.Region
	if account == "" {
		account = "000000000000"
	}
	if region == "" {
		region = "us-east-1"
	}
	key := logsPolicyMapKey(account, region, name)
	policy, ok := p.store.resourcePolicies[key]
	if !ok || policy == nil {
		return nil, notFound("resource-policy", "The specified resource policy does not exist: "+name)
	}
	delete(p.store.resourcePolicies, key)
	return provider.OK(map[string]any{}), nil
}
