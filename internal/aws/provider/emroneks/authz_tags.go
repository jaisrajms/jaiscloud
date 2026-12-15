package emroneks

import (
	"context"
	"encoding/json"
	"errors"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/store"
)

// ResourceTagsForARN implements authz.ResourceTagLookup for EMR on EKS
// virtual clusters, job runs, job templates, managed endpoints and security
// configurations. The ARN path selects the stored resource and the ARN's
// account/region scope the lookup; unknown paths/resources carry no tags.
func (p *EMRContainersProvider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	if p == nil || p.resources == nil {
		return nil, nil
	}
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || parsed.Service != "emr-containers" || parsed.AccountID == "" || parsed.Region == "" {
		return nil, nil
	}
	rt, id, _, rerr := resolveTaggedResource(resourceARN)
	if rerr != nil {
		return nil, nil
	}
	e, gerr := p.resources.Get(ctx, parsed.AccountID, parsed.Region, rt, id)
	if errors.Is(gerr, store.ErrNotFound) {
		return nil, nil
	}
	if gerr != nil {
		return nil, gerr
	}
	var obj map[string]any
	if err := json.Unmarshal(e.Data, &obj); err != nil {
		return nil, err
	}
	tags := tagsFromObj(obj)
	if len(tags) == 0 {
		return nil, nil
	}
	return tags, nil
}
