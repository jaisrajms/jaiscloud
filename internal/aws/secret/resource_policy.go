package secret

import (
	"context"
	"strings"

	awsarn "jaiscloud/internal/aws/arn"
)

// ResourcePolicyDocument implements authz.ResourcePolicyLookup for secrets.
func (p *SecretProvider) ResourcePolicyDocument(ctx context.Context, resourceARN string) (string, error) {
	e, ok, err := p.findSecretByARN(ctx, resourceARN)
	if err != nil || !ok {
		return "", err
	}
	return e.ResourcePolicy, nil
}

// ResourceTagsForARN implements authz.ResourceTagLookup for secrets.
func (p *SecretProvider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	e, ok, err := p.findSecretByARN(ctx, resourceARN)
	if err != nil || !ok {
		return nil, err
	}
	out := make(map[string]string, len(e.Tags))
	for k, v := range e.Tags {
		out[k] = v
	}
	return out, nil
}

func (p *SecretProvider) findSecretByARN(ctx context.Context, resourceARN string) (SecretEntry, bool, error) {
	if p == nil || p.store == nil {
		return SecretEntry{}, false, nil
	}
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || !strings.EqualFold(parsed.Service, "secretsmanager") {
		return SecretEntry{}, false, nil
	}
	name := strings.TrimPrefix(parsed.Resource, "secret:")
	entries, err := p.store.ListSecrets(ctx, parsed.AccountID)
	if err != nil {
		return SecretEntry{}, false, err
	}
	for _, e := range entries {
		if parsed.Region != "" && e.Region != "" && e.Region != parsed.Region {
			continue
		}
		if e.arnName() == name || e.Name == name {
			return e, true, nil
		}
	}
	return SecretEntry{}, false, nil
}
