package emr

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/store"
)

// ResourceTagsForARN implements authz.ResourceTagLookup for EMR clusters.
func (p *EMRProvider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	if p == nil || p.resources == nil {
		return nil, nil
	}
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || parsed.Service != "elasticmapreduce" || !strings.HasPrefix(parsed.Resource, "cluster/") {
		return nil, nil
	}
	id := strings.TrimPrefix(parsed.Resource, "cluster/")
	e, gerr := p.resources.Get(ctx, parsed.AccountID, parsed.Region, rtCluster, id)
	if errors.Is(gerr, store.ErrNotFound) {
		return nil, nil
	}
	if gerr != nil {
		return nil, gerr
	}
	var c emrCluster
	if err := json.Unmarshal(e.Data, &c); err != nil {
		return nil, err
	}
	tags := map[string]string{}
	for _, t := range c.Tags {
		k, _ := t["Key"].(string)
		v, valueOK := t["Value"].(string)
		if k != "" {
			tags[k] = v
		}
		_ = valueOK
	}
	if len(tags) == 0 {
		return nil, nil
	}
	return tags, nil
}
