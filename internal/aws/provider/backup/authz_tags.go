package backup

import (
	"context"
	"encoding/json"
	"errors"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/store"
)

// ResourceTagsForARN implements authz.ResourceTagLookup for AWS Backup resources.
func (p *Provider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	if p == nil || p.resources == nil {
		return nil, nil
	}
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || parsed.Service != "backup" {
		return nil, nil
	}
	e, gerr := p.resources.Get(ctx, parsed.AccountID, parsed.Region, rtTags, resourceARN)
	if errors.Is(gerr, store.ErrNotFound) {
		return nil, nil
	}
	if gerr != nil {
		return nil, gerr
	}
	tags := map[string]string{}
	if err := json.Unmarshal(e.Data, &tags); err != nil {
		return nil, err
	}
	if len(tags) == 0 {
		return nil, nil
	}
	return tags, nil
}
