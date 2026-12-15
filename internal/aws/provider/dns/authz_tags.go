package dns

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/authz"
	"jaiscloud/internal/store"
)

// ResourceTagsForARN implements authz.ResourceTagLookup for Route53 resources.
// Route53 ARNs omit the account, so the account-scoped lookup is completed by
// TagsForRequest (which has the request account).
func (p *DNSProvider) ResourceTagsForARN(_ context.Context, _ string) (map[string]string, error) {
	return nil, nil
}

// TagsForRequest implements authz.ResourceTagRequestProvider using the
// request's account to read Route53's account-scoped tag store.
func (p *DNSProvider) TagsForRequest(ctx context.Context, _ string, resource string, req authz.Request) (tags, objectTags, bucketTags map[string]string, handled bool, err error) {
	if p == nil || p.resources == nil {
		return nil, nil, nil, false, nil
	}
	parsed, perr := awsarn.Parse(resource)
	if perr != nil || parsed.Service != "route53" {
		return nil, nil, nil, false, nil
	}
	resourceType, resourceID := "", parsed.Resource
	if i := strings.IndexByte(resourceID, '/'); i >= 0 {
		resourceType, resourceID = resourceID[:i], resourceID[i+1:]
	}
	resourceID = strings.Trim(resourceID, "/")
	if resourceType == "" || resourceID == "" {
		return nil, nil, nil, false, nil
	}
	account := req.AccountID
	if account == "" {
		// Never default to a synthetic account: Route53 tags are stored
		// per request account.
		return nil, nil, nil, true, nil
	}
	e, gerr := p.resources.Get(ctx, account, store.GlobalRegion, rtR53Tags, r53TagKey(resourceType, resourceID))
	if errors.Is(gerr, store.ErrNotFound) {
		return nil, nil, nil, true, nil
	}
	if gerr != nil {
		return nil, nil, nil, false, gerr
	}
	out := map[string]string{}
	if err := json.Unmarshal(e.Data, &out); err != nil {
		return nil, nil, nil, false, err
	}
	if len(out) == 0 {
		return nil, nil, nil, true, nil
	}
	return out, nil, nil, true, nil
}
