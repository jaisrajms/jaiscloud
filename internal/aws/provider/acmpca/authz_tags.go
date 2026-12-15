package acmpca

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/store"
)

// ResourceTagsForARN implements authz.ResourceTagLookup for ACM Private CA CAs.
func (p *Provider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	if p == nil || p.resources == nil {
		return nil, nil
	}
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || parsed.Service != "acm-pca" || !strings.HasPrefix(parsed.Resource, "certificate-authority/") {
		return nil, nil
	}
	id := strings.TrimPrefix(parsed.Resource, "certificate-authority/")
	if i := strings.IndexByte(id, '/'); i >= 0 {
		id = id[:i]
	}
	e, gerr := p.resources.Get(ctx, parsed.AccountID, parsed.Region, rtCA, id)
	if errors.Is(gerr, store.ErrNotFound) {
		return nil, nil
	}
	if gerr != nil {
		return nil, gerr
	}
	var ca caData
	if err := json.Unmarshal(e.Data, &ca); err != nil {
		return nil, err
	}
	if len(ca.Tags) == 0 {
		return nil, nil
	}
	return ca.Tags, nil
}
