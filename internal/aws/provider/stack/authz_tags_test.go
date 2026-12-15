package stack

import (
	"context"
	"errors"
	"testing"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

type stackTagErrorStore struct {
	store.ResourceStore
	err error
}

func (s stackTagErrorStore) Get(context.Context, string, string, string, string) (store.ResourceEntry, error) {
	return store.ResourceEntry{}, s.err
}

const stackTagTestTemplate = `{"Resources":{"Wait":{"Type":"AWS::CloudFormation::WaitConditionHandle","Properties":{}}}}`

func stackTestNR(action string, params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:    "cloudformation",
		Action:     action,
		AccountID:  "123456789012",
		Region:     "us-east-1",
		Params:     params,
		ResourceID: awsarn.ResourceID("us-east-1", "123456789012"),
	}
}

func TestCloudFormationStackTagsLookupAndLifecycle(t *testing.T) {
	ctx := context.Background()
	res := store.NewMemoryResourceStore()
	p := New(res)
	routes := p.Routes()

	created, err := routes["CloudFormation.CreateStack"](ctx, stackTestNR("CreateStack", map[string]any{
		"StackName":           "tagged-stack",
		"TemplateBody":        stackTagTestTemplate,
		"Tags.member.1.Key":   "env",
		"Tags.member.1.Value": "prod",
	}))
	if err != nil {
		t.Fatal(err)
	}
	stackID := created.Data["StackId"].(string)
	tags, err := p.ResourceTagsForARN(ctx, stackID)
	if err != nil || tags["env"] != "prod" {
		t.Fatalf("stack tags = %v err=%v", tags, err)
	}
	// The authorization hook resolves name-based stack requests with a wildcard id.
	if tags, err := p.ResourceTagsForARN(ctx, "arn:aws:cloudformation:us-east-1:123456789012:stack/tagged-stack/*"); err != nil || tags["env"] != "prod" {
		t.Fatalf("wildcard stack tags = %v err=%v", tags, err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, "arn:aws:cloudformation:us-east-1:123456789012:stack/tagged-stack/wrongid"); err != nil || len(tags) != 0 {
		t.Fatalf("wrong stack id tags = %v err=%v", tags, err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, "arn:aws:cloudformation:us-east-1:999999999999:stack/tagged-stack/*"); err != nil || len(tags) != 0 {
		t.Fatalf("other account tags = %v err=%v", tags, err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, "arn:aws:cloudformation:us-east-1:123456789012:changeSet/tagged-stack/1"); err != nil || len(tags) != 0 {
		t.Fatalf("unsupported resource tags = %v err=%v", tags, err)
	}

	if _, err := routes["CloudFormation.UpdateStack"](ctx, stackTestNR("UpdateStack", map[string]any{
		"StackName":           "tagged-stack",
		"TemplateBody":        stackTagTestTemplate,
		"Tags.member.1.Key":   "team",
		"Tags.member.1.Value": "platform",
	})); err != nil {
		t.Fatal(err)
	}
	tags, err = p.ResourceTagsForARN(ctx, stackID)
	if err != nil || tags["team"] != "platform" || tags["env"] != "" {
		t.Fatalf("updated stack tags = %v err=%v", tags, err)
	}

	if _, err := routes["CloudFormation.DeleteStack"](ctx, stackTestNR("DeleteStack", map[string]any{"StackName": "tagged-stack"})); err != nil {
		t.Fatal(err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, stackID); err != nil || len(tags) != 0 {
		t.Fatalf("deleted stack tags = %v err=%v", tags, err)
	}

	failing := New(stackTagErrorStore{ResourceStore: store.NewMemoryResourceStore(), err: errors.New("store down")})
	if _, err := failing.ResourceTagsForARN(ctx, stackID); err == nil {
		t.Fatal("expected store error to propagate")
	}
	badARN := "arn:aws:cloudformation:us-east-1:123456789012:stack/badstack/*"
	if err := res.Create(ctx, "123456789012", "us-east-1", store.ResourceEntry{
		Type: rtStack, ID: "badstack", Data: []byte("not-json"),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.ResourceTagsForARN(ctx, badARN); err == nil {
		t.Fatal("expected JSON error to propagate")
	}
}
