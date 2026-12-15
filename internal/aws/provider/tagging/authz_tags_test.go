package tagging

import (
	"context"
	"errors"
	"testing"

	"jaiscloud/internal/aws/authz"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

type taggingTagErrorStore struct {
	store.ResourceStore
	err error
}

func (s taggingTagErrorStore) Get(context.Context, string, string, string, string) (store.ResourceEntry, error) {
	return store.ResourceEntry{}, s.err
}

func TestTaggingResourceTagsLookupAndLifecycle(t *testing.T) {
	ctx := context.Background()
	res := store.NewMemoryResourceStore()
	p := New(res)
	routes := p.Routes()
	arn := "arn:aws:cloudwatch:us-east-1:123456789012:alarm:high-cpu"
	nr := func(action string, params map[string]any) *model.NormalizedRequest {
		return &model.NormalizedRequest{
			Service:   "tagging",
			Action:    action,
			AccountID: "123456789012",
			Region:    "us-east-1",
			Params:    params,
		}
	}

	if _, err := routes["Tagging.TagResources"](ctx, nr("TagResources", map[string]any{
		"ResourceARNList": []any{arn},
		"Tags":            map[string]any{"env": "prod"},
	})); err != nil {
		t.Fatal(err)
	}
	tags, err := p.ResourceTagsForARN(ctx, arn)
	if err != nil || tags["env"] != "prod" {
		t.Fatalf("tagging tags = %v err=%v", tags, err)
	}
	// Resource-tag condition lookups through the shared registry see the
	// Resource Groups Tagging store as a generic cross-service provider.
	reg := authz.NewResourcePolicyRegistry()
	reg.RegisterTagLookup(p)
	if tags, err := reg.TagsFor(ctx, "cloudwatch:DescribeAlarms", arn); err != nil || tags["env"] != "prod" {
		t.Fatalf("generic registry tags = %v err=%v", tags, err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, "arn:aws:cloudwatch:us-east-1:999999999999:alarm:high-cpu"); err != nil || len(tags) != 0 {
		t.Fatalf("other account tags = %v err=%v", tags, err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, "not-an-arn"); err != nil || len(tags) != 0 {
		t.Fatalf("invalid arn tags = %v err=%v", tags, err)
	}

	if _, err := routes["Tagging.UntagResources"](ctx, nr("UntagResources", map[string]any{
		"ResourceARNList": []any{arn},
		"TagKeys":         []any{"env"},
	})); err != nil {
		t.Fatal(err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, arn); err != nil || len(tags) != 0 {
		t.Fatalf("untagged tags = %v err=%v", tags, err)
	}

	// Accountless/global ARNs (IAM/CloudFront omit region; S3/Route53 omit both)
	// are stored in their normalized ARN scope so ARN-only lookups resolve them.
	globalARNs := []string{
		"arn:aws:iam::123456789012:role/tagged",
		"arn:aws:cloudfront::123456789012:distribution/E123",
		"arn:aws:s3:::tagged-bucket",
		"arn:aws:route53:::hostedzone/Z123",
	}
	if _, err := routes["Tagging.TagResources"](ctx, nr("TagResources", map[string]any{
		"ResourceARNList": globalARNs,
		"Tags":            map[string]any{"scope": "global"},
	})); err != nil {
		t.Fatal(err)
	}
	for _, globalARN := range globalARNs {
		tags, err := p.ResourceTagsForARN(ctx, globalARN)
		if err != nil || tags["scope"] != "global" {
			t.Fatalf("global tags for %s = %v err=%v", globalARN, tags, err)
		}
	}
	if tags, err := p.ResourceTagsForARN(ctx, "arn:aws:iam::999999999999:role/tagged"); err != nil || len(tags) != 0 {
		t.Fatalf("other account global lookup = %v err=%v", tags, err)
	}
	// List APIs include normalized global/accountless scopes.
	listed, err := routes["Tagging.GetResources"](ctx, nr("GetResources", map[string]any{}))
	if err != nil {
		t.Fatal(err)
	}
	mappings, _ := listed.Data["ResourceTagMappingList"].([]any)
	if len(mappings) < len(globalARNs) {
		t.Fatalf("GetResources mappings = %v", mappings)
	}
	if _, err := routes["Tagging.UntagResources"](ctx, nr("UntagResources", map[string]any{
		"ResourceARNList": []any{globalARNs[2]},
		"TagKeys":         []any{"scope"},
	})); err != nil {
		t.Fatal(err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, globalARNs[2]); err != nil || len(tags) != 0 {
		t.Fatalf("untagged global tags = %v err=%v", tags, err)
	}

	failing := New(taggingTagErrorStore{ResourceStore: store.NewMemoryResourceStore(), err: errors.New("store down")})
	if _, err := failing.ResourceTagsForARN(ctx, arn); err == nil {
		t.Fatal("expected store error to propagate")
	}
	badARN := "arn:aws:cloudwatch:us-east-1:123456789012:alarm:bad"
	if err := res.Create(ctx, "123456789012", "us-east-1", store.ResourceEntry{
		Type: rtTaggingResource, ID: badARN, Data: []byte("not-json"),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.ResourceTagsForARN(ctx, badARN); err == nil {
		t.Fatal("expected JSON error to propagate")
	}
}
