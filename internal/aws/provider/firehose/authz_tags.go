package firehose

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/store"
)

// ResourceTagsForARN implements authz.ResourceTagLookup for Firehose delivery streams.
func (p *Provider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	if p == nil || p.resources == nil {
		return nil, nil
	}
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || parsed.Service != "firehose" || !strings.HasPrefix(parsed.Resource, "deliverystream/") {
		return nil, nil
	}
	name := strings.TrimPrefix(parsed.Resource, "deliverystream/")
	e, gerr := p.resources.Get(ctx, parsed.AccountID, parsed.Region, rtDeliveryStream, name)
	if errors.Is(gerr, store.ErrNotFound) {
		return nil, nil
	}
	if gerr != nil {
		return nil, gerr
	}
	var stream deliveryStream
	if err := json.Unmarshal(e.Data, &stream); err != nil {
		return nil, err
	}
	if len(stream.Tags) == 0 {
		return nil, nil
	}
	return stream.Tags, nil
}
