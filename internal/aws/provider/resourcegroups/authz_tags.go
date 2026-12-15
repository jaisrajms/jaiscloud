package resourcegroups

import (
	"context"
	"encoding/json"
	"errors"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/store"
)

// ResourceTagsForARN implements authz.ResourceTagLookup for Resource Groups.
func (p *Provider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	if p == nil || p.resources == nil {
		return nil, nil
	}
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || parsed.Service != "resource-groups" {
		return nil, nil
	}
	tags := map[string]string{}
	e, gerr := p.resources.Get(ctx, parsed.AccountID, parsed.Region, rtGroupTag, resourceARN)
	if gerr == nil {
		if err := json.Unmarshal(e.Data, &tags); err != nil {
			return nil, err
		}
	} else if !errors.Is(gerr, store.ErrNotFound) {
		return nil, gerr
	}
	if len(tags) == 0 && len(parsed.Resource) > len("group/") && parsed.Resource[:len("group/")] == "group/" {
		name := parsed.Resource[len("group/"):]
		ge, groupErr := p.resources.Get(ctx, parsed.AccountID, parsed.Region, rtGroup, name)
		if groupErr == nil {
			var g resourceGroup
			if err := json.Unmarshal(ge.Data, &g); err != nil {
				return nil, err
			}
			for k, v := range g.Tags {
				tags[k] = v
			}
		} else if !errors.Is(groupErr, store.ErrNotFound) {
			return nil, groupErr
		}
	}
	if len(tags) == 0 {
		return nil, nil
	}
	return tags, nil
}
