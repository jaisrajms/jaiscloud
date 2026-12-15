package stack

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/store"
)

// ResourceTagsForARN implements authz.ResourceTagLookup for CloudFormation
// stacks. The stack name is taken from the ARN path (stack/<name>[/<id>]);
// a full stack ARN with an id segment only matches the stack whose StackId
// carries that segment. Missing stacks or other CloudFormation resource types
// carry no tags and fail closed for positive tag conditions.
func (p *StackProvider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	if p == nil || p.resources == nil {
		return nil, nil
	}
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || parsed.Service != "cloudformation" || parsed.AccountID == "" || parsed.Region == "" {
		return nil, nil
	}
	if !strings.HasPrefix(parsed.Resource, "stack/") {
		return nil, nil
	}
	segments := strings.Split(strings.TrimPrefix(parsed.Resource, "stack/"), "/")
	if len(segments) == 0 {
		return nil, nil
	}
	name := segments[0]
	if name == "" || name == "*" {
		return nil, nil
	}
	e, gerr := p.resources.Get(ctx, parsed.AccountID, parsed.Region, rtStack, name)
	if errors.Is(gerr, store.ErrNotFound) {
		return nil, nil
	}
	if gerr != nil {
		return nil, gerr
	}
	var s cfStack
	if err := json.Unmarshal(e.Data, &s); err != nil {
		return nil, err
	}
	if s.StackName != "" && s.StackName != name {
		return nil, nil
	}
	if len(segments) >= 2 && segments[1] != "" && segments[1] != "*" {
		if !strings.HasSuffix(s.StackId, "/"+segments[1]) {
			return nil, nil
		}
	}
	if len(s.Tags) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(s.Tags))
	for k, v := range s.Tags {
		out[k] = v
	}
	return out, nil
}
