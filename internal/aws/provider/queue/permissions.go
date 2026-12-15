package queue

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

func (p *QueueProvider) AddPermission(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	queueURL, _ := stringParam(nr.Params, "QueueUrl")
	entry, err := p.resolveQueue(ctx, nr, queueURL)
	if err != nil {
		return nil, &model.ProviderError{Code: "NonExistentQueue", Message: "Queue does not exist", HTTPStatus: http.StatusBadRequest}
	}
	var state map[string]any
	if err := json.Unmarshal(entry.Data, &state); err != nil {
		return nil, err
	}
	label, _ := stringParam(nr.Params, "Label")

	attrs := attrsFromState(state)
	if attrs == nil {
		attrs = map[string]string{}
	}
	var doc map[string]any
	if pol := attrs["Policy"]; pol != "" {
		json.Unmarshal([]byte(pol), &doc)
	}
	if doc == nil {
		doc = map[string]any{"Version": "2012-10-17", "Statement": []any{}}
	}
	stmts, _ := doc["Statement"].([]any)
	filtered := stmts[:0]
	for _, s := range stmts {
		if sm, ok := s.(map[string]any); ok && sm["Sid"] == label {
			continue
		}
		filtered = append(filtered, s)
	}
	actions := extractMemberList(nr.Params, "ActionName")
	for i, action := range actions {
		if action == "*" || action == "sqs:*" {
			continue
		}
		if !strings.Contains(action, ":") {
			actions[i] = "sqs:" + action
		}
	}
	accounts := extractMemberList(nr.Params, "AWSAccountId")
	stmts = append(filtered, map[string]any{
		"Sid":       label,
		"Effect":    "Allow",
		"Action":    actions,
		"Principal": map[string]any{"AWS": accounts},
		"Resource":  state["QueueArn"],
	})
	doc["Statement"] = stmts
	raw, _ := json.Marshal(doc)
	attrs["Policy"] = string(raw)
	state["Attributes"] = attrs

	saveErr := p.saveQueueState(ctx, entry.Account, entry.Region, entry.ID, state)
	return provider.OK(map[string]any{}), saveErr
}

func (p *QueueProvider) RemovePermission(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	queueURL, _ := stringParam(nr.Params, "QueueUrl")
	entry, err := p.resolveQueue(ctx, nr, queueURL)
	if err != nil {
		return nil, &model.ProviderError{Code: "NonExistentQueue", Message: "Queue does not exist", HTTPStatus: http.StatusBadRequest}
	}
	var state map[string]any
	if err := json.Unmarshal(entry.Data, &state); err != nil {
		return nil, err
	}
	label, _ := stringParam(nr.Params, "Label")

	attrs := attrsFromState(state)
	if attrs != nil {
		var doc map[string]any
		if pol := attrs["Policy"]; pol != "" {
			json.Unmarshal([]byte(pol), &doc)
		}
		if doc != nil {
			stmts, _ := doc["Statement"].([]any)
			filtered := stmts[:0]
			for _, s := range stmts {
				if sm, ok := s.(map[string]any); ok && sm["Sid"] == label {
					continue
				}
				filtered = append(filtered, s)
			}
			doc["Statement"] = filtered
			raw, _ := json.Marshal(doc)
			attrs["Policy"] = string(raw)
			state["Attributes"] = attrs
		}
	}
	return provider.OK(map[string]any{}), p.saveQueueState(ctx, entry.Account, entry.Region, entry.ID, state)
}

// saveQueueState persists queue state back to the store.
func (p *QueueProvider) saveQueueState(ctx context.Context, account, region, queueURL string, state map[string]any) error {
	data, _ := json.Marshal(state)
	return p.resources.Update(ctx, account, region, store.ResourceEntry{Type: "sqs_queues", ID: queueURL, Data: data})
}

// extractMemberList reads a []any or string param as a []string.
func extractMemberList(params map[string]any, key string) []string {
	v, ok := params[key]
	if !ok {
		return []string{}
	}
	switch val := v.(type) {
	case []any:
		out := make([]string, 0, len(val))
		for _, item := range val {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		return out
	case []string:
		return val
	case string:
		if val != "" {
			return []string{val}
		}
	}
	return []string{}
}
