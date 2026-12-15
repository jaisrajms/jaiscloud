package tagging

import (
	"context"
	"encoding/json"
	"errors"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/store"
)

// ResourceTagsForARN implements authz.ResourceTagLookup for the Resource
// Groups Tagging API store. When registered as a generic tag lookup it makes
// tags written by TagResources visible to aws:ResourceTag/* conditions for
// service requests too; the lookup uses the ARN's own account/region scope.
func (p *Provider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	if p == nil || p.resources == nil || resourceARN == "" {
		return nil, nil
	}
	if _, err := awsarn.Parse(resourceARN); err != nil {
		return nil, nil
	}
	account, region := taggingStorageScope(resourceARN, "", "")
	e, gerr := p.resources.Get(ctx, account, region, rtTaggingResource, resourceARN)
	if errors.Is(gerr, store.ErrNotFound) {
		return nil, nil
	}
	if gerr != nil {
		return nil, gerr
	}
	var res taggedResource
	if err := json.Unmarshal(e.Data, &res); err != nil {
		return nil, err
	}
	if len(res.Tags) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(res.Tags))
	for k, v := range res.Tags {
		out[k] = v
	}
	return out, nil
}
