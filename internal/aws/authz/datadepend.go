package authz

import (
	"fmt"
	"strings"
)

// dataServiceDependentPairs adds service-specific companion actions that the
// generated companion table cannot express (multi-resource batch APIs, SQS
// message-move tasks, and Secrets Manager create-time permissions).
func dataServiceDependentPairs(ctx ResourceContext, resolved []ResolvedResource) []ActionResource {
	switch ctx.Namespace {
	case "sqs":
		return sqsDependentPairs(ctx, resolved)
	case "secretsmanager":
		return secretsManagerDependentPairs(ctx, resolved)
	default:
		if pairs := sweepDependentPairs(ctx, resolved); len(pairs) > 0 {
			return pairs
		}
		return nil
	}
}

func firstResolvedResource(resolved []ResolvedResource) ResolvedResource {
	if len(resolved) > 0 {
		return resolved[0]
	}
	return ResolvedResource{ARN: "*", Type: "*"}
}

func sqsDependentPairs(ctx ResourceContext, resolved []ResolvedResource) []ActionResource {
	primary := ctx.Mapping.Action
	if primary == "" {
		return nil
	}
	switch ctx.Operation {
	case "StartMessageMoveTask", "CancelMessageMoveTask", "ListMessageMoveTasks":
	default:
		return nil
	}
	source := firstResolvedResource(resolved)
	sourceARN := source.ARN
	if sourceARN == "" {
		sourceARN = "*"
	}
	destinationARN := ""
	if ctx.Operation == "StartMessageMoveTask" {
		if vals := memberValues(ctx, "DestinationArn", "DestinationQueueArn"); len(vals) > 0 {
			if dests := sqsResources(ctx, vals); len(dests) > 0 {
				destinationARN = dests[0].ARN
			}
		}
	}
	typ := source.Type
	if typ == "" {
		typ = "queue"
	}
	var out []ActionResource
	switch ctx.Operation {
	case "StartMessageMoveTask":
		for _, action := range []string{"sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes"} {
			out = append(out, ActionResource{Action: action, Resource: sourceARN, ResourceType: typ})
		}
		if destinationARN != "" {
			out = append(out, ActionResource{Action: "sqs:SendMessage", Resource: destinationARN, ResourceType: "queue"})
		} else {
			sendTargets := []string{sourceARN}
			if ctx.QueueResolver != nil {
				if sources, err := ctx.QueueResolver.RedriveSourceQueueARNs(ctx.Context, sourceARN); err == nil && len(sources) > 0 {
					sendTargets = sources
				}
			}
			for _, target := range sendTargets {
				out = append(out, ActionResource{Action: "sqs:SendMessage", Resource: target, ResourceType: "queue"})
			}
		}
	case "ListMessageMoveTasks":
		out = append(out, ActionResource{Action: "sqs:GetQueueAttributes", Resource: sourceARN, ResourceType: typ})
	default:
		for _, action := range ctx.Mapping.Actions {
			if action == "" || strings.EqualFold(action, primary) {
				continue
			}
			out = append(out, ActionResource{Action: action, Resource: sourceARN, ResourceType: typ})
		}
	}
	return out
}

func secretsManagerDependentPairs(ctx ResourceContext, resolved []ResolvedResource) []ActionResource {
	primary := ctx.Mapping.Action
	var out []ActionResource
	switch ctx.Operation {
	case "CreateSecret":
		created := firstResolvedResource(resolved)
		if rawParamString(ctx.Members, "ResourcePolicy") != "" {
			out = append(out, ActionResource{Action: "secretsmanager:PutResourcePolicy", Resource: created.ARN, ResourceType: created.Type})
		}
		if len(memberValues(ctx, "AddReplicaRegions", "AddReplicaRegions[].Region")) > 0 {
			out = append(out, ActionResource{Action: "secretsmanager:ReplicateSecretToRegions", Resource: created.ARN, ResourceType: created.Type})
		}
		if requestHasTags(ctx) {
			out = append(out, ActionResource{Action: "secretsmanager:TagResource", Resource: created.ARN, ResourceType: created.Type})
		}
	case "BatchGetSecretValue":
		if len(memberValues(ctx, "Filters", "Filters[]")) > 0 {
			out = append(out, ActionResource{Action: "secretsmanager:ListSecrets", Resource: "*", ResourceType: "*"})
		}
	case "ValidateResourcePolicy":
		_ = primary
	}
	return out
}

func dataServiceActionResources(ctx ResourceContext) ([]ActionResource, bool) {
	if ctx.Namespace != "dynamodb" {
		return nil, false
	}
	switch ctx.Operation {
	case "TransactWriteItems", "TransactGetItems":
	default:
		return nil, false
	}
	if ctx.Members == nil {
		return nil, false
	}
	params := ctx.Members.RawParams()
	if params == nil {
		return nil, false
	}
	rawItems, ok := rawParamAnyCase(params, "TransactItems")
	if !ok {
		return nil, false
	}
	items := asAnySlice(rawItems)
	if len(items) == 0 {
		return nil, false
	}
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	var out []ActionResource
	addItem := func(action, table string) {
		table = strings.TrimSpace(table)
		if table == "" || action == "" {
			return
		}
		arn := table
		if !strings.HasPrefix(table, "arn:") {
			arn = fmt.Sprintf("arn:%s:dynamodb:%s:%s:table/%s", part, region, account, table)
		}
		out = append(out, ActionResource{Action: action, Resource: arn, ResourceType: "table"})
	}
	for _, rawItem := range items {
		item, ok := rawItem.(map[string]any)
		if !ok {
			continue
		}
		if ctx.Operation == "TransactGetItems" {
			if get := nestedMap(item, "Get"); get != nil {
				if table, _ := get["TableName"].(string); table != "" {
					addItem("dynamodb:GetItem", table)
				}
			}
			continue
		}
		for _, spec := range []struct {
			key    string
			action string
		}{
			{"Put", "dynamodb:PutItem"},
			{"Update", "dynamodb:UpdateItem"},
			{"Delete", "dynamodb:DeleteItem"},
			{"ConditionCheck", "dynamodb:ConditionCheckItem"},
		} {
			op := nestedMap(item, spec.key)
			if op == nil {
				continue
			}
			table, _ := op["TableName"].(string)
			addItem(spec.action, table)
		}
	}
	if len(out) == 0 {
		return nil, false
	}
	return out, true
}

func rawParamAnyCase(params map[string]any, key string) (any, bool) {
	if v, ok := params[key]; ok {
		return v, true
	}
	for k, v := range params {
		if strings.EqualFold(k, key) {
			return v, true
		}
	}
	return nil, false
}

func nestedMap(m map[string]any, key string) map[string]any {
	for k, v := range m {
		if strings.EqualFold(k, key) {
			if mm, ok := v.(map[string]any); ok {
				return mm
			}
		}
	}
	return nil
}

func asAnySlice(v any) []any {
	switch x := v.(type) {
	case []any:
		return x
	case []map[string]any:
		out := make([]any, len(x))
		for i := range x {
			out[i] = x[i]
		}
		return out
	default:
		return nil
	}
}
