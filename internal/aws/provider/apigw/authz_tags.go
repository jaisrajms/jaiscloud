package apigw

import (
	"context"
	"encoding/json"
	"errors"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/authz"
	"jaiscloud/internal/store"
)

func (p *GatewayProvider) tagsForARN(ctx context.Context, account, region, resourceARN string) (map[string]string, error) {
	if p == nil || p.resources == nil {
		return nil, nil
	}
	e, gerr := p.resources.Get(ctx, account, region, rtTag, resourceARN)
	if errors.Is(gerr, store.ErrNotFound) {
		return nil, nil
	}
	if gerr != nil {
		return nil, gerr
	}
	var ts tagSet
	if err := json.Unmarshal(e.Data, &ts); err != nil {
		return nil, err
	}
	if len(ts.Tags) == 0 {
		return nil, nil
	}
	return ts.Tags, nil
}

// ResourceTagsForARN implements authz.ResourceTagLookup. API Gateway ARNs
// omit the account, so the account-scoped lookup uses TagsForRequest.
func (p *GatewayProvider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || parsed.Service != "apigateway" {
		return nil, nil
	}
	// If an ARN carries an account (some newer resource types), use it;
	// otherwise the request-scoped lookup supplies the owning account.
	if parsed.AccountID == "" {
		return nil, nil
	}
	return p.tagsForARN(ctx, parsed.AccountID, parsed.Region, resourceARN)
}

// TagsForRequest implements authz.ResourceTagRequestProvider using the
// request's account for accountless API Gateway ARNs.
func (p *GatewayProvider) TagsForRequest(ctx context.Context, _ string, resourceARN string, req authz.Request) (tags, objectTags, bucketTags map[string]string, handled bool, err error) {
	parsed, perr := awsarn.Parse(resourceARN)
	if perr != nil || parsed.Service != "apigateway" {
		return nil, nil, nil, false, nil
	}
	account := parsed.AccountID
	if account == "" {
		account = req.AccountID
	}
	region := parsed.Region
	if region == "" {
		region = req.Region
	}
	t, terr := p.tagsForARN(ctx, account, region, resourceARN)
	if terr != nil {
		return nil, nil, nil, false, terr
	}
	return t, nil, nil, true, nil
}
