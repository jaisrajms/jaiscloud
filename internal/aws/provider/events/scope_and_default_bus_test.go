package events

import (
	"context"
	"encoding/json"
	"testing"

	"jaiscloud/internal/aws/authz"
	"jaiscloud/internal/aws/provider/events/targets"
	"jaiscloud/internal/aws/servicecall"
	ev "jaiscloud/internal/events"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func TestInternalPutEventsUsesContextScopeNotEntryFields(t *testing.T) {
	rs := store.NewMemoryResourceStore()
	p := New(rs, nil, ev.NewEventBus())
	capture := &captureQueueSend{}
	p.SetTargetDispatcher(targets.New(capture, nil, nil, nil, nil))
	ctx := context.Background()

	makeNR := func(account, region, kind, name string) *model.NormalizedRequest {
		return &model.NormalizedRequest{
			Service: "events", AccountID: account, Region: region, Cloud: model.CloudAWS,
			Params: map[string]any{
				"Name":         name,
				"EventPattern": `{"source":["app.orders"]}`,
				"Targets": []any{map[string]any{
					"Id": "t1", "Arn": "arn:aws:sqs:" + region + ":" + account + ":q",
				}},
			},
			ResourceID: func(kind, name string) string {
				return "arn:aws:events:" + region + ":" + account + ":" + kind + "/" + name
			},
		}
	}
	putRuleAndTarget := func(account, region, name string) {
		nr := makeNR(account, region, "rule", name)
		if _, err := p.PutRule(ctx, nr); err != nil {
			t.Fatalf("PutRule %s/%s: %v", account, region, err)
		}
		_, err := p.PutTargets(ctx, &model.NormalizedRequest{
			Service: "events", AccountID: account, Region: region,
			Params: map[string]any{
				"Rule": name,
				"Targets": []any{map[string]any{
					"Id": "t1", "Arn": "arn:aws:sqs:" + region + ":" + account + ":q",
				}},
			},
			ResourceID: func(kind, name string) string {
				return "arn:aws:events:" + region + ":" + account + ":" + kind + "/" + name
			},
		})
		if err != nil {
			t.Fatalf("PutTargets %s/%s: %v", account, region, err)
		}
	}
	putRuleAndTarget("111111111111", "us-east-1", "rule-a")
	putRuleAndTarget("222222222222", "eu-west-1", "rule-b")

	srcCtx := servicecall.WithSourceScope(ctx,
		"arn:aws:ssm:us-east-1:111111111111:parameter/p", "111111111111", "us-east-1", "ssm.amazonaws.com")
	spoofed := []map[string]any{{
		"Source": "app.orders", "DetailType": "Order", "Detail": `{"x":1}`,
		"Account": "222222222222", "Region": "eu-west-1",
	}}
	if err := p.InternalPutEvents(srcCtx, spoofed); err != nil {
		t.Fatal(err)
	}
	srcs := capture.contexts()
	if len(srcs) != 1 {
		t.Fatalf("delivered to %d rules, want 1 (only account/region from context): %+v", len(srcs), srcs)
	}
	if srcs[0].SourceAccount != "111111111111" {
		t.Fatalf("delivered source account = %+v", srcs[0])
	}
	// A context in another region must not match the us-east-1 rule.
	otherRegion := servicecall.WithSourceScope(ctx,
		"arn:aws:ssm:us-west-2:111111111111:parameter/p", "111111111111", "us-west-2", "ssm.amazonaws.com")
	if err := p.InternalPutEvents(otherRegion, spoofed); err != nil {
		t.Fatal(err)
	}
	if got := len(capture.contexts()); got != 1 {
		t.Fatalf("cross-region scope matched rules: deliveries=%d", got)
	}
}

func TestEventBridgeDefaultBusServicePutEventsPolicy(t *testing.T) {
	ctx := context.Background()
	rs := store.NewMemoryResourceStore()
	p := New(rs, nil, ev.NewEventBus())
	resolver, err := authz.NewResolver(nil)
	if err != nil {
		t.Fatal(err)
	}
	filter := authz.NewFilter(resolver)
	reg := authz.NewResourcePolicyRegistry()
	reg.RegisterNamespace("events", p)
	filter.ResourcePolicies = reg
	auth := authz.NewServiceCallAuthorizer(filter)
	paramARN := "arn:aws:ssm:us-east-1:111111111111:parameter/ev/p"
	params := map[string]any{"Entries": []any{map[string]any{"Source": "aws.ssm", "EventBusName": "default"}}}

	if err := auth.AuthorizeServiceCall(ctx, "events", "PutEvents", params,
		"111111111111", "us-east-1", paramARN, "111111111111", "ssm.amazonaws.com", ""); err != nil {
		t.Fatalf("same-account service call to default bus denied without stored policy: %v", err)
	}
	if err := auth.AuthorizeServiceCall(ctx, "events", "PutEvents", params,
		"111111111111", "us-east-1", paramARN, "222222222222", "ssm.amazonaws.com", ""); err == nil {
		t.Fatal("cross-account SourceAccount service call to default bus was allowed")
	}
	customParams := map[string]any{"Entries": []any{map[string]any{"Source": "aws.ssm", "EventBusName": "custom"}}}
	if err := auth.AuthorizeServiceCall(ctx, "events", "PutEvents", customParams,
		"111111111111", "us-east-1", paramARN, "111111111111", "ssm.amazonaws.com", ""); err == nil {
		t.Fatal("custom bus without stored policy was allowed")
	}
	// Explicitly stored default-bus deny replaces the default policy.
	raw, _ := json.Marshal(map[string]any{"Version": "2012-10-17", "Statement": []any{map[string]any{
		"Effect": "Deny", "Principal": "*", "Action": "events:PutEvents",
		"Resource": "arn:aws:events:us-east-1:111111111111:event-bus/default",
	}}})
	if err := rs.Upsert(ctx, "111111111111", "us-east-1", store.ResourceEntry{Type: rtBusPolicy, ID: "default", Data: raw}); err != nil {
		t.Fatal(err)
	}
	if err := auth.AuthorizeServiceCall(ctx, "events", "PutEvents", params,
		"111111111111", "us-east-1", paramARN, "111111111111", "ssm.amazonaws.com", ""); err == nil {
		t.Fatal("explicit stored default bus deny was allowed")
	}
}
