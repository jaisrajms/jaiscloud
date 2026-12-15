package ecr

import "context"

// ResourceTagsForARN implements authz.ResourceTagLookup for ECR repositories.
func (p *Provider) ResourceTagsForARN(_ context.Context, resourceARN string) (map[string]string, error) {
	if p == nil || p.store == nil {
		return nil, nil
	}
	tags := p.store.GetTags(resourceARN)
	if len(tags) == 0 {
		return nil, nil
	}
	return tags, nil
}
