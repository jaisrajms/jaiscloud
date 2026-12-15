package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/store"
)

func (p *QueueProvider) findQueueEntryByARN(ctx context.Context, resourceARN string) (store.ResourceEntry, error) {
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || !strings.EqualFold(parsed.Service, "sqs") || parsed.Resource == "" {
		return store.ResourceEntry{}, fmt.Errorf("invalid SQS queue ARN")
	}
	name := parsed.Resource
	if i := strings.LastIndexByte(name, '/'); i >= 0 {
		name = name[i+1:]
	}
	account, region := parsed.AccountID, parsed.Region
	entries, err := p.resources.List(ctx, account, region, "sqs_queues", "")
	if err != nil {
		return store.ResourceEntry{}, err
	}
	for _, entry := range entries {
		if account != "" && entry.Account != "" && entry.Account != account {
			continue
		}
		if region != "" && entry.Region != "" && entry.Region != region {
			continue
		}
		if queueNameFromID(entry.ID) == name {
			return entry, nil
		}
	}
	// Fall back to a cross-scope lookup when the ARN omitted scope fields.
	if account == "" || region == "" {
		all, lerr := p.resources.List(ctx, "", "", "sqs_queues", "")
		if lerr != nil {
			return store.ResourceEntry{}, lerr
		}
		for _, entry := range all {
			if queueNameFromID(entry.ID) == name {
				if account != "" && entry.Account != account {
					continue
				}
				if region != "" && entry.Region != region {
					continue
				}
				return entry, nil
			}
		}
	}
	return store.ResourceEntry{}, store.ErrNotFound
}

// ResourcePolicyDocument implements authz.ResourcePolicyLookup.
func (p *QueueProvider) ResourcePolicyDocument(ctx context.Context, resourceARN string) (string, error) {
	entry, err := p.findQueueEntryByARN(ctx, resourceARN)
	if errors.Is(err, store.ErrNotFound) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	var state map[string]any
	if err := json.Unmarshal(entry.Data, &state); err != nil {
		return "", err
	}
	attrs := attrsFromState(state)
	if pol := attrs["Policy"]; pol != "" {
		return pol, nil
	}
	if pol, ok := state["Policy"].(string); ok {
		return pol, nil
	}
	return "", nil
}

// ResourceTagsForARN implements authz.ResourceTagLookup.
func (p *QueueProvider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	entry, err := p.findQueueEntryByARN(ctx, resourceARN)
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var state map[string]any
	if err := json.Unmarshal(entry.Data, &state); err != nil {
		return nil, err
	}
	tags := tagsFromState(state)
	out := make(map[string]string, len(tags))
	for k, v := range tags {
		out[k] = v
	}
	return out, nil
}

// RedriveSourceQueueARNs returns the queue ARNs whose RedrivePolicy targets
// dlqARN. It implements authz.QueueResolver.
func (p *QueueProvider) RedriveSourceQueueARNs(ctx context.Context, dlqARN string) ([]string, error) {
	if p == nil || dlqARN == "" {
		return nil, nil
	}
	entries, err := p.resources.List(ctx, "", "", "sqs_queues", "")
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	var out []string
	for _, entry := range entries {
		var state map[string]any
		if json.Unmarshal(entry.Data, &state) != nil {
			continue
		}
		rp := attrsFromState(state)["RedrivePolicy"]
		if rp == "" {
			rp, _ = state["RedrivePolicy"].(string)
		}
		if rp == "" {
			continue
		}
		var policy struct {
			DeadLetterTargetArn string `json:"deadLetterTargetArn"`
		}
		if json.Unmarshal([]byte(rp), &policy) != nil || policy.DeadLetterTargetArn != dlqARN {
			continue
		}
		arn, _ := state["QueueArn"].(string)
		if arn == "" && entry.Account != "" && entry.Region != "" {
			arn = fmt.Sprintf("arn:aws:sqs:%s:%s:%s", entry.Region, entry.Account, queueNameFromID(entry.ID))
		}
		if arn != "" && !seen[arn] {
			seen[arn] = true
			out = append(out, arn)
		}
	}
	return out, nil
}
