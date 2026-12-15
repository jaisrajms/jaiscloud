package logs

import (
	"context"
	"strings"

	"jaiscloud/internal/aws/authz/policy"
	"jaiscloud/internal/model"
)

// PoliciesFor supplies CloudWatch Logs account-level resource policies for
// AWS service-principal calls. AWS applies PutResourcePolicy documents to
// service principals; IAM user, role and cross-account requests are not
// authorized by these account policies. Stored policies are read on every
// lookup so updates and deletes take effect immediately.
func (p *Provider) PoliciesFor(ctx context.Context, req policy.Request) ([]policy.Policy, error) {
	if p == nil || p.store == nil || req.Resource == "" || req.Resource == "*" {
		return nil, nil
	}
	if req.Principal.Type != policy.PrincipalTypeService && req.Principal.Service == "" {
		return nil, nil
	}
	parts := strings.SplitN(req.Resource, ":", 6)
	if len(parts) != 6 || !strings.EqualFold(parts[2], "logs") {
		return nil, nil
	}
	if p.resources != nil {
		p.ensureLoaded(ctx, &model.NormalizedRequest{AccountID: parts[4], Region: parts[3]})
	}
	reqAccount, reqRegion := parts[4], parts[3]
	p.store.mu.RLock()
	type storedPolicy struct {
		name        string
		doc         string
		resourceArn string
	}
	stored := make([]storedPolicy, 0, len(p.store.resourcePolicies))
	for _, rp := range p.store.resourcePolicies {
		if rp == nil {
			continue
		}
		if rp.AccountID != "" && reqAccount != "" && rp.AccountID != reqAccount {
			continue
		}
		if rp.Region != "" && reqRegion != "" && rp.Region != reqRegion {
			continue
		}
		if rp.PolicyScope == "RESOURCE" && rp.ResourceArn != "" && !logsPolicyResourceMatches(rp.ResourceArn, req.Resource) {
			continue
		}
		if rp.ResourceArn != "" && !logsPolicyResourceMatches(rp.ResourceArn, req.Resource) {
			continue
		}
		stored = append(stored, storedPolicy{name: rp.PolicyName, doc: rp.PolicyDocument, resourceArn: rp.ResourceArn})
	}
	p.store.mu.RUnlock()
	var out []policy.Policy
	for _, item := range stored {
		if strings.TrimSpace(item.doc) == "" {
			continue
		}
		identityARN := req.Resource
		if item.resourceArn != "" {
			identityARN = item.resourceArn
		}
		parsed, err := policy.ParsePolicy(item.doc, policy.PolicyIdentity{
			Kind:      policy.PolicyKindResource,
			ARN:       identityARN,
			Name:      "LogsResourcePolicy:" + item.name,
			AccountID: reqAccount,
		})
		if err != nil {
			return nil, err
		}
		if !logsPolicyDocumentApplies(parsed, req.Resource) {
			continue
		}
		out = append(out, parsed)
	}
	return out, nil
}

// ResourceTagsForARN implements authz.ResourceTagLookup for log groups.
func (p *Provider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	if p == nil || p.store == nil || resourceARN == "" {
		return nil, nil
	}
	parts := strings.SplitN(resourceARN, ":", 6)
	if len(parts) != 6 || !strings.EqualFold(parts[2], "logs") {
		return nil, nil
	}
	if p.resources != nil {
		p.ensureLoaded(ctx, &model.NormalizedRequest{AccountID: parts[4], Region: parts[3]})
	}
	key := normalizeLogGroupARN(resourceARN)
	p.store.mu.RLock()
	defer p.store.mu.RUnlock()
	tags := p.store.tags[key]
	if len(tags) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(tags))
	for k, v := range tags {
		out[k] = v
	}
	return out, nil
}

func logsPolicyDocumentApplies(pol policy.Policy, resourceARN string) bool {
	for _, stmt := range pol.Document.Statement {
		if len(stmt.Resource) == 0 && len(stmt.NotResource) == 0 {
			return true
		}
		if len(stmt.NotResource) > 0 {
			return true
		}
		for _, pattern := range stmt.Resource {
			pattern = normalizeLogsPolicyResourceARN(pattern)
			resource := normalizeLogsPolicyResourceARN(resourceARN)
			if logsWildcardMatch(pattern, resource) || strings.HasPrefix(resource, pattern+":log-stream:") {
				return true
			}
			if strings.HasPrefix(resource, pattern) && (strings.HasSuffix(pattern, "*")) {
				return true
			}
		}
	}
	return false
}

func logsWildcardMatch(pattern, value string) bool {
	if pattern == "*" {
		return true
	}
	// Simple glob matching with '*' and '?'.
	pi, vi := 0, 0
	star, match := -1, 0
	for vi < len(value) {
		switch {
		case pi < len(pattern) && (pattern[pi] == '?' || pattern[pi] == value[vi]):
			pi++
			vi++
		case pi < len(pattern) && pattern[pi] == '*':
			star = pi
			match = vi
			pi++
		case star != -1:
			pi = star + 1
			match++
			vi = match
		default:
			return false
		}
	}
	for pi < len(pattern) && pattern[pi] == '*' {
		pi++
	}
	return pi == len(pattern)
}
