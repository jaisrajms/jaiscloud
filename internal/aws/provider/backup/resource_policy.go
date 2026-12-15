package backup

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/store"
)

// ResourcePolicyDocument implements authz.ResourcePolicyLookup for AWS Backup
// vault access policies. The lookup is scoped to the account, region and vault
// name in the ARN, so another account's or vault's policy is never applied.
// Missing policies return empty; malformed stored entries and store errors
// propagate so authorization fails closed.
func (p *Provider) ResourcePolicyDocument(ctx context.Context, resourceARN string) (string, error) {
	if p == nil || p.resources == nil || resourceARN == "" {
		return "", nil
	}
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || !strings.EqualFold(parsed.Service, "backup") {
		return "", nil
	}
	if !strings.HasPrefix(parsed.Resource, "backup-vault:") {
		return "", nil
	}
	name := strings.TrimPrefix(parsed.Resource, "backup-vault:")
	if name == "" || strings.Contains(name, ":") || strings.Contains(name, "*") {
		return "", nil
	}
	entry, err := p.resources.Get(ctx, parsed.AccountID, parsed.Region, rtVaultPolicy, name)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return "", nil
		}
		return "", err
	}
	var stored struct {
		Policy string `json:"Policy"`
	}
	if err := json.Unmarshal(entry.Data, &stored); err != nil {
		return "", err
	}
	return stored.Policy, nil
}
