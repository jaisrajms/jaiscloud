package cloudfront

import (
	"context"
	"encoding/json"

	awsarn "jaiscloud/internal/aws/arn"
)

// ResourceTagsForARN implements authz.ResourceTagLookup for CloudFront
// distributions (the only CloudFront resource whose tags are stored).
func (p *Provider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	if p == nil || p.resources == nil {
		return nil, nil
	}
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || parsed.Service != "cloudfront" {
		return nil, nil
	}
	entries, lerr := p.resources.List(ctx, parsed.AccountID, "", rtDistribution, "")
	if lerr != nil {
		return nil, lerr
	}
	for _, e := range entries {
		var d distribution
		if err := json.Unmarshal(e.Data, &d); err != nil {
			return nil, err
		}
		if d.ARN == resourceARN {
			if len(d.Tags) == 0 {
				return nil, nil
			}
			return d.Tags, nil
		}
	}
	return nil, nil
}
