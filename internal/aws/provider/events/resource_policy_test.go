package events

import (
	"context"
	"errors"
	"testing"

	"jaiscloud/internal/aws/authz/policy"
	ev "jaiscloud/internal/events"
	"jaiscloud/internal/store"
)

func TestEventBridgeResourcePolicyCrossAccountAndStoreError(t *testing.T) {
	ctx := context.Background()
	p := New(store.NewMemoryResourceStore(), nil, ev.NewEventBus())
	if _, err := p.PutPermission(ctx, ebRequest(map[string]any{
		"EventBusName": "custom", "StatementId": "allow-bob", "Principal": "111111111111", "Action": "events:PutEvents",
	})); err != nil {
		t.Fatal(err)
	}
	busARN := "arn:aws:events:us-east-1:000000000000:event-bus/custom"
	pols, err := p.PoliciesFor(ctx, policy.Request{Action: "events:PutEvents", Resource: busARN})
	if err != nil {
		t.Fatal(err)
	}
	if len(pols) != 1 {
		t.Fatalf("policies = %+v", pols)
	}
	identityDoc, err := policy.ParsePolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"events:PutEvents","Resource":"*"}]}`,
		policy.PolicyIdentity{Kind: policy.PolicyKindInline, Name: "allow"})
	if err != nil {
		t.Fatal(err)
	}
	req := policy.Request{
		Action: "events:PutEvents", Resource: busARN,
		Principal: policy.PrincipalContext{
			Type: policy.PrincipalTypeUser, AccountID: "111111111111",
			ARN: "arn:aws:iam::111111111111:user/bob",
		},
		ResourceOwnerAccount: "000000000000",
	}
	if dec := (&policy.Evaluator{}).Evaluate(policy.EvaluationInput{Request: req, ResourcePolicies: pols}); dec.Allowed {
		t.Fatalf("cross-account PutEvents without identity allow should deny: %+v", dec)
	}
	if dec := (&policy.Evaluator{}).Evaluate(policy.EvaluationInput{
		Request: req, Identity: policy.IdentityPolicies{Identity: []policy.Policy{identityDoc}}, ResourcePolicies: pols,
	}); !dec.Allowed {
		t.Fatalf("cross-account PutEvents with both allows denied: %+v", dec)
	}

	// Default bus policy resolves under the default bus ARN.
	if _, err := p.PutPermission(ctx, ebRequest(map[string]any{
		"StatementId": "default-allow", "Principal": "*", "Action": "events:PutEvents",
	})); err != nil {
		t.Fatal(err)
	}
	defaultARN := "arn:aws:events:us-east-1:000000000000:event-bus/default"
	if defaultPols, err := p.PoliciesFor(ctx, policy.Request{Action: "events:PutEvents", Resource: defaultARN}); err != nil || len(defaultPols) != 1 {
		t.Fatalf("default bus policies = %v, %v", defaultPols, err)
	}

	failing := New(failingEventsStore{ResourceStore: store.NewMemoryResourceStore(), getErr: errors.New("event store boom")}, nil, ev.NewEventBus())
	if _, err := failing.PoliciesFor(ctx, policy.Request{Action: "events:PutEvents", Resource: busARN}); err == nil {
		t.Fatal("expected store error from PoliciesFor")
	}
	if got, err := New(store.NewMemoryResourceStore(), nil, ev.NewEventBus()).PoliciesFor(ctx, policy.Request{Action: "events:PutEvents", Resource: busARN}); err != nil || len(got) != 0 {
		t.Fatalf("missing bus policy = %v, %v", got, err)
	}
}

type failingEventsStore struct {
	store.ResourceStore
	getErr error
}

func (s failingEventsStore) Get(ctx context.Context, account, region, typ, id string) (store.ResourceEntry, error) {
	if s.getErr != nil {
		return store.ResourceEntry{}, s.getErr
	}
	return s.ResourceStore.Get(ctx, account, region, typ, id)
}
