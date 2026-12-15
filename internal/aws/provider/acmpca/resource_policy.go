package acmpca

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/store"
)

// ResourcePolicyDocument implements authz.ResourcePolicyLookup for ACM Private
// CA certificate authority policies. It reads the CA named by the ARN in the
// ARN's account and region; missing CAs or policies return empty, while store
// and stored-entry parse errors fail closed.
func (p *Provider) ResourcePolicyDocument(ctx context.Context, resourceARN string) (string, error) {
	if p == nil || p.resources == nil || resourceARN == "" {
		return "", nil
	}
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || !strings.EqualFold(parsed.Service, "acm-pca") || parsed.AccountID == "" || parsed.Region == "" {
		return "", nil
	}
	if !strings.HasPrefix(parsed.Resource, "certificate-authority/") {
		return "", nil
	}
	id := strings.TrimPrefix(parsed.Resource, "certificate-authority/")
	if i := strings.IndexByte(id, '/'); i >= 0 {
		id = id[:i]
	}
	if id == "" || strings.Contains(id, "*") {
		return "", nil
	}
	entry, err := p.resources.Get(ctx, parsed.AccountID, parsed.Region, rtCA, id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return "", nil
		}
		return "", err
	}
	var ca caData
	if err := json.Unmarshal(entry.Data, &ca); err != nil {
		return "", err
	}
	return ca.Policy, nil
}
