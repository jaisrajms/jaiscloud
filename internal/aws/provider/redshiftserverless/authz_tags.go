package redshiftserverless

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/store"
)

// ResourceTagsForARN implements authz.ResourceTagLookup for Redshift Serverless resources.
func (p *Provider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	if p == nil || p.resources == nil {
		return nil, nil
	}
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || parsed.Service != "redshift-serverless" {
		return nil, nil
	}
	e, gerr := p.resources.Get(ctx, parsed.AccountID, parsed.Region, rtTags, resourceARN)
	if errors.Is(gerr, store.ErrNotFound) {
		return nil, nil
	}
	if gerr != nil {
		return nil, gerr
	}
	raw := map[string]any{}
	if err := json.Unmarshal(e.Data, &raw); err != nil {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, nil
	}
	tags := make(map[string]string, len(raw))
	for k, v := range raw {
		tags[k] = fmt.Sprint(v)
	}
	return tags, nil
}
