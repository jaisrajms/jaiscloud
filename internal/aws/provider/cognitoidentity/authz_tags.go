package cognitoidentity

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/store"
)

// ResourceTagsForARN implements authz.ResourceTagLookup for Cognito identity pools.
func (p *Provider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	if p == nil || p.resources == nil {
		return nil, nil
	}
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || parsed.Service != "cognito-identity" || !strings.HasPrefix(parsed.Resource, "identitypool/") {
		return nil, nil
	}
	poolID := strings.TrimPrefix(parsed.Resource, "identitypool/")
	e, gerr := p.resources.Get(ctx, parsed.AccountID, parsed.Region, rtIdentityPool, poolID)
	if errors.Is(gerr, store.ErrNotFound) {
		return nil, nil
	}
	if gerr != nil {
		return nil, gerr
	}
	var pool identityPool
	if err := json.Unmarshal(e.Data, &pool); err != nil {
		return nil, err
	}
	if len(pool.Tags) == 0 {
		return nil, nil
	}
	return pool.Tags, nil
}
