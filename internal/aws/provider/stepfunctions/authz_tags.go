package stepfunctions

import (
	"context"
	"strings"

	awsarn "jaiscloud/internal/aws/arn"
)

// ResourceTagsForARN implements authz.ResourceTagLookup for Step Functions
// state machines and activities. Tags are keyed by the full resource ARN in
// the (account-shared) Step Functions store; state machine version and alias
// ARNs inherit the base state machine tags. Executions and unknown resources
// have no tags and fail closed for positive tag conditions.
func (p *Provider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	if p == nil || p.store == nil {
		return nil, nil
	}
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || parsed.Service != "states" || parsed.AccountID == "" || parsed.Region == "" {
		return nil, nil
	}
	arn := normalizeStateMachineTagARN(resourceARN, parsed.Resource)
	if err := p.ensureLoadedForAccount(ctx, parsed.AccountID); err != nil {
		return nil, err
	}
	tags := p.store.ListTags(arn)
	if len(tags) == 0 {
		return nil, nil
	}
	return tags, nil
}

func normalizeStateMachineTagARN(fullARN, resource string) string {
	if !strings.HasPrefix(resource, "stateMachine:") {
		return fullARN
	}
	rest := strings.TrimPrefix(resource, "stateMachine:")
	if i := strings.IndexByte(rest, ':'); i > 0 {
		rest = rest[:i]
	}
	if rest == "" {
		return fullARN
	}
	parts := strings.SplitN(fullARN, ":", 6)
	if len(parts) != 6 {
		return fullARN
	}
	parts[5] = "stateMachine:" + rest
	return strings.Join(parts, ":")
}
