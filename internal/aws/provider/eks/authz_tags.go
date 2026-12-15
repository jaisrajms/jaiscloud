package eks

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/store"
)

// ResourceTagsForARN implements authz.ResourceTagLookup for EKS clusters,
// nodegroups and addons that were created with tags. Nodegroup/addon ARNs
// carry a provider-generated trailing segment (wildcarded by request
// authorization), so the lookup matches the cluster/name prefix within the
// ARN's account/region. Unknown resource ARNs carry no tags and fail closed
// for positive tag conditions.
func (p *EKSProvider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	if p == nil || p.resources == nil {
		return nil, nil
	}
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || parsed.Service != "eks" || parsed.AccountID == "" || parsed.Region == "" {
		return nil, nil
	}
	parts := strings.Split(strings.Trim(parsed.Resource, "/"), "/")
	if len(parts) < 2 {
		return nil, nil
	}
	switch parts[0] {
	case "cluster":
		name := parts[1]
		if name == "" || name == "*" {
			return nil, nil
		}
		e, gerr := p.resources.Get(ctx, parsed.AccountID, parsed.Region, rtCluster, name)
		if errors.Is(gerr, store.ErrNotFound) {
			return nil, nil
		}
		if gerr != nil {
			return nil, gerr
		}
		var c eksCluster
		if err := json.Unmarshal(e.Data, &c); err != nil {
			return nil, err
		}
		if c.Name != name || (c.Arn != "" && c.Arn != resourceARN) {
			return nil, nil
		}
		return copyTags(c.Tags), nil
	case "nodegroup", "addon":
		if len(parts) < 3 {
			return nil, nil
		}
		clusterName, name := parts[1], parts[2]
		if clusterName == "" || name == "" || clusterName == "*" || name == "*" {
			return nil, nil
		}
		key := clusterName + "/" + name
		if parts[0] == "nodegroup" {
			e, gerr := p.resources.Get(ctx, parsed.AccountID, parsed.Region, rtNodegroup, key)
			if errors.Is(gerr, store.ErrNotFound) {
				return nil, nil
			}
			if gerr != nil {
				return nil, gerr
			}
			var ng eksNodegroup
			if err := json.Unmarshal(e.Data, &ng); err != nil {
				return nil, err
			}
			if ng.ClusterName != clusterName || ng.NodegroupName != name {
				return nil, nil
			}
			return copyTags(ng.Tags), nil
		}
		e, gerr := p.resources.Get(ctx, parsed.AccountID, parsed.Region, rtAddon, key)
		if errors.Is(gerr, store.ErrNotFound) {
			return nil, nil
		}
		if gerr != nil {
			return nil, gerr
		}
		var a eksAddon
		if err := json.Unmarshal(e.Data, &a); err != nil {
			return nil, err
		}
		if a.ClusterName != clusterName || a.AddonName != name {
			return nil, nil
		}
		return copyTags(a.Tags), nil
	}
	return nil, nil
}

func copyTags(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
