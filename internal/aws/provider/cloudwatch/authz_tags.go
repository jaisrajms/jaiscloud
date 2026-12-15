package cloudwatch

import (
	"context"
	"encoding/json"
	"errors"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/authz"
	"jaiscloud/internal/store"
)

const rtCloudWatchTags = "cloudwatch_tags"

// cloudWatchTagScope resolves the storage account/region for a CloudWatch
// resource ARN so tag writes, lookups and cleanup agree. Alarm and metric
// stream ARNs carry account/region; dashboard ARNs omit the region, so the
// request region is used as the fallback there.
func cloudWatchTagScope(resourceARN, fallbackAccount, fallbackRegion string) (account, region string) {
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil {
		return fallbackAccount, fallbackRegion
	}
	account = parsed.AccountID
	if account == "" {
		account = fallbackAccount
	}
	region = parsed.Region
	if region == "" {
		region = fallbackRegion
	}
	return account, region
}

func (p *Provider) tagsForARN(ctx context.Context, account, region, resourceARN string) (map[string]string, error) {
	if p == nil || p.resources == nil || account == "" || region == "" || resourceARN == "" {
		return nil, nil
	}
	e, err := p.resources.Get(ctx, account, region, rtCloudWatchTags, resourceARN)
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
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

// ResourceTagsForARN implements authz.ResourceTagLookup for CloudWatch alarms,
// dashboards and metric streams. CloudWatch dashboard ARNs omit the region, so
// the account/region-scoped dashboard lookup is completed by TagsForRequest.
func (p *Provider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || parsed.Service != "cloudwatch" || parsed.AccountID == "" {
		return nil, nil
	}
	if parsed.Region == "" {
		return nil, nil
	}
	return p.tagsForARN(ctx, parsed.AccountID, parsed.Region, resourceARN)
}

// TagsForRequest implements authz.ResourceTagRequestProvider so dashboard ARNs
// (which carry no region) and request-scoped ARNs resolve the owning account
// and region without synthesizing a default account.
func (p *Provider) TagsForRequest(ctx context.Context, _ string, resourceARN string, req authz.Request) (tags, objectTags, bucketTags map[string]string, handled bool, err error) {
	parsed, perr := awsarn.Parse(resourceARN)
	if perr != nil || parsed.Service != "cloudwatch" {
		return nil, nil, nil, false, nil
	}
	account, region := cloudWatchTagScope(resourceARN, req.AccountID, req.Region)
	t, terr := p.tagsForARN(ctx, account, region, resourceARN)
	if terr != nil {
		return nil, nil, nil, false, terr
	}
	return t, nil, nil, true, nil
}
