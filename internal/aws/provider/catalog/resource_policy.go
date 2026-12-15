package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/authz/policy"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

const resourcePolicyScopedPrefix = "resource:"

// isDataCatalogResource reports whether a Glue ARN names a resource governed
// by the account's Data Catalog resource policy (the catalog itself, or a
// catalog/database/table/user-defined-function/connection below it). Jobs,
// crawlers, triggers, workflows and other Glue resources are not governed by
// the catalog policy.
func isDataCatalogResource(resource string) bool {
	if resource == "catalog" {
		return true
	}
	for _, prefix := range []string{"catalog/", "database/", "table/", "userDefinedFunction/", "connection/"} {
		if strings.HasPrefix(resource, prefix) && len(resource) > len(prefix) {
			return true
		}
	}
	return false
}

type gluePolicyTarget struct {
	account string
	region  string
	id      string
}

// parseGluePolicyResourceARN resolves a ResourceArn member of GetResourcePolicy
// or DeleteResourcePolicy to the account/region that owns the policy and its
// store key. The root Data Catalog ARN addresses the account-wide catalog
// policy; any other Data Catalog resource addresses a per-resource policy.
func parseGluePolicyResourceARN(raw string) (gluePolicyTarget, error) {
	raw = strings.TrimSpace(raw)
	parsed, err := awsarn.Parse(raw)
	if err != nil || !strings.EqualFold(parsed.Service, "glue") ||
		parsed.AccountID == "" || parsed.Region == "" || !isDataCatalogResource(parsed.Resource) {
		return gluePolicyTarget{}, model.NewProviderError("InvalidInput", "ResourceArn must reference a Glue Data Catalog resource", 400)
	}
	id := resourcePolicyScopedPrefix + raw
	if parsed.Resource == "catalog" {
		id = resourcePolicyID
	}
	return gluePolicyTarget{account: parsed.AccountID, region: parsed.Region, id: id}, nil
}

func (p *GlueProvider) readResourcePolicy(ctx context.Context, account, region, id string) (string, bool, error) {
	entry, err := p.resources.Get(ctx, account, region, rtResourcePolicy, id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return "", false, nil
		}
		return "", false, err
	}
	var stored struct {
		PolicyInJson string `json:"PolicyInJson"`
	}
	if err := json.Unmarshal(entry.Data, &stored); err != nil {
		return "", false, err
	}
	return stored.PolicyInJson, true, nil
}

// ResourcePolicyDocument implements authz.ResourcePolicyLookup for the Glue
// Data Catalog resource policy. A matching per-resource policy takes
// precedence for its exact resource ARN; otherwise the account-wide Data
// Catalog policy applies to Data Catalog resources only. Jobs and crawlers get
// no policy. Missing policies return empty, while store and parse errors fail
// closed.
func (p *GlueProvider) ResourcePolicyDocument(ctx context.Context, resourceARN string) (string, error) {
	if p == nil || p.resources == nil || resourceARN == "" {
		return "", nil
	}
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || !strings.EqualFold(parsed.Service, "glue") || parsed.AccountID == "" || parsed.Region == "" {
		return "", nil
	}
	if !isDataCatalogResource(parsed.Resource) {
		return "", nil
	}
	if parsed.Resource != "catalog" {
		raw, found, err := p.readResourcePolicy(ctx, parsed.AccountID, parsed.Region, resourcePolicyScopedPrefix+resourceARN)
		if err != nil {
			return "", err
		}
		if found && strings.TrimSpace(raw) != "" {
			return raw, nil
		}
	}
	raw, found, err := p.readResourcePolicy(ctx, parsed.AccountID, parsed.Region, resourcePolicyID)
	if err != nil {
		return "", err
	}
	if !found {
		return "", nil
	}
	return raw, nil
}

// PoliciesFor implements policy.ResourcePolicyProvider for Glue Data Catalog
// resources. For a specific Data Catalog resource it returns both the
// account-wide catalog policy (when present) and that resource's own policy
// (when present), so a per-resource policy never applies to other resources.
func (p *GlueProvider) PoliciesFor(ctx context.Context, req policy.Request) ([]policy.Policy, error) {
	if p == nil || p.resources == nil || req.Resource == "" || req.Resource == "*" {
		return nil, nil
	}
	parsed, err := awsarn.Parse(req.Resource)
	if err != nil || !strings.EqualFold(parsed.Service, "glue") || parsed.AccountID == "" || parsed.Region == "" {
		return nil, nil
	}
	if !isDataCatalogResource(parsed.Resource) {
		return nil, nil
	}
	type rawPolicy struct {
		name string
		raw  string
	}
	var raws []rawPolicy
	add := func(id, name string) error {
		raw, found, err := p.readResourcePolicy(ctx, parsed.AccountID, parsed.Region, id)
		if err != nil {
			return err
		}
		if found && strings.TrimSpace(raw) != "" {
			raws = append(raws, rawPolicy{name: name, raw: raw})
		}
		return nil
	}
	if err := add(resourcePolicyID, "CatalogResourcePolicy"); err != nil {
		return nil, err
	}
	if parsed.Resource != "catalog" {
		if err := add(resourcePolicyScopedPrefix+req.Resource, "ResourcePolicy:"+parsed.Resource); err != nil {
			return nil, err
		}
	}
	if len(raws) == 0 {
		return nil, nil
	}
	out := make([]policy.Policy, 0, len(raws))
	for _, item := range raws {
		pol, err := policy.ParsePolicy(item.raw, policy.PolicyIdentity{
			Kind:      policy.PolicyKindResource,
			ARN:       req.Resource,
			Name:      item.name,
			AccountID: parsed.AccountID,
		})
		if err != nil {
			return nil, err
		}
		out = append(out, pol)
	}
	return out, nil
}
