package events

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"jaiscloud/internal/aws/authz/policy"
	"jaiscloud/internal/store"
)

// PoliciesFor supplies an EventBridge event bus policy for the shared
// evaluator. It implements policy.ResourcePolicyProvider.
func (p *EventBridgeProvider) PoliciesFor(ctx context.Context, req policy.Request) ([]policy.Policy, error) {
	if p == nil || p.resources == nil {
		return nil, nil
	}
	parts := strings.SplitN(req.Resource, ":", 6)
	if len(parts) != 6 || parts[2] != "events" || !strings.HasPrefix(parts[5], "event-bus/") {
		return nil, nil
	}
	region, account := parts[3], parts[4]
	busName := strings.TrimPrefix(parts[5], "event-bus/")
	if busName == "" || strings.Contains(busName, "*") || strings.Contains(busName, "/") {
		return nil, nil
	}
	entry, err := p.resources.Get(ctx, account, region, rtBusPolicy, busName)
	if err != nil {
		if !errors.Is(err, store.ErrNotFound) {
			return nil, err
		}
		if busName == "default" {
			// AWS's default event bus admits events from AWS services acting
			// for the owning account without a stored bus policy. Explicitly
			// stored policies still replace this default.
			return defaultBusPolicy(req.Resource, account)
		}
		return nil, nil
	}
	if len(entry.Data) == 0 {
		if busName == "default" {
			return defaultBusPolicy(req.Resource, account)
		}
		return nil, nil
	}
	parsed, perr := policy.ParsePolicy(string(entry.Data), policy.PolicyIdentity{
		Kind: policy.PolicyKindResource,
		ARN:  req.Resource,
		Name: "EventBusPolicy:" + busName,
	})
	if perr != nil {
		return nil, perr
	}
	return []policy.Policy{parsed}, nil
}

// ResourceTagsForARN implements authz.ResourceTagLookup for EventBridge buses,
// rules and archives.
func (p *EventBridgeProvider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	if p == nil || p.resources == nil || !strings.HasPrefix(resourceARN, "arn:") {
		return nil, nil
	}
	parts := strings.SplitN(resourceARN, ":", 6)
	if len(parts) != 6 || !strings.EqualFold(parts[2], "events") {
		return nil, nil
	}
	account, region := parts[4], parts[3]
	entry, err := p.resources.Get(ctx, account, region, resTypeEBTags, resourceARN)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	if len(entry.Data) == 0 {
		return nil, nil
	}
	tags := map[string]string{}
	if err := json.Unmarshal(entry.Data, &tags); err != nil {
		return nil, err
	}
	if len(tags) == 0 {
		return nil, nil
	}
	return tags, nil
}

func defaultBusPolicy(busARN, account string) ([]policy.Policy, error) {
	if account == "" {
		parts := strings.SplitN(busARN, ":", 6)
		if len(parts) == 6 {
			account = parts[4]
		}
	}
	doc := map[string]any{
		"Version": "2012-10-17",
		"Statement": []any{map[string]any{
			"Effect":    "Allow",
			"Principal": "*",
			"Action":    "events:PutEvents",
			"Resource":  busARN,
			"Condition": map[string]any{
				"StringEquals": map[string]any{
					"aws:SourceAccount": account,
					"aws:ViaAWSService": "true",
				},
			},
		}},
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return nil, err
	}
	parsed, err := policy.ParsePolicy(string(raw), policy.PolicyIdentity{
		Kind: policy.PolicyKindResource,
		ARN:  busARN,
		Name: "EventBusDefaultPolicy",
	})
	if err != nil {
		return nil, err
	}
	return []policy.Policy{parsed}, nil
}
