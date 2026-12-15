package events

import (
	"context"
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
		if errors.Is(err, store.ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	if len(entry.Data) == 0 {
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
