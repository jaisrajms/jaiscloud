package acm

import (
	"context"
	"encoding/json"
	"errors"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/store"
)

// ResourceTagsForARN implements authz.ResourceTagLookup for ACM certificates.
func (p *Provider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	if p == nil || p.resources == nil {
		return nil, nil
	}
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || parsed.Service != "acm" {
		return nil, nil
	}
	e, gerr := p.resources.Get(ctx, parsed.AccountID, parsed.Region, rtCert, resourceARN)
	if errors.Is(gerr, store.ErrNotFound) {
		return nil, nil
	}
	if gerr != nil {
		return nil, gerr
	}
	var cert certificate
	if err := json.Unmarshal(e.Data, &cert); err != nil {
		return nil, err
	}
	if len(cert.Tags) == 0 {
		return nil, nil
	}
	return cert.Tags, nil
}
