package notification

import (
	"context"
	"strings"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/store"
)

// ResourcePolicyDocument implements authz.ResourcePolicyLookup for SNS topics.
func (p *SNSProvider) ResourcePolicyDocument(ctx context.Context, resourceARN string) (string, error) {
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || !strings.EqualFold(parsed.Service, "sns") || parsed.Resource == "" {
		return "", nil
	}
	var td topicData
	if err := loadEntry(ctx, p.resources, parsed.AccountID, parsed.Region, "sns_topics", resourceARN, &td); err != nil {
		if err == store.ErrNotFound {
			return "", nil
		}
		return "", err
	}
	normalizeTopic(&td, resourceARN, parsed.AccountID)
	if pol := td.Attributes["Policy"]; strings.TrimSpace(pol) != "" {
		return pol, nil
	}
	return "", nil
}

// ResourceTagsForARN implements authz.ResourceTagLookup for SNS topics.
func (p *SNSProvider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || !strings.EqualFold(parsed.Service, "sns") || parsed.Resource == "" {
		return nil, nil
	}
	var td topicData
	if err := loadEntry(ctx, p.resources, parsed.AccountID, parsed.Region, "sns_topics", resourceARN, &td); err != nil {
		if err == store.ErrNotFound {
			return nil, nil
		}
		return nil, err
	}
	out := make(map[string]string, len(td.Tags))
	for k, v := range td.Tags {
		out[k] = v
	}
	return out, nil
}
