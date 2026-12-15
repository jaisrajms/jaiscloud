package compute

import (
	"context"
	"errors"
	"testing"

	"jaiscloud/internal/aws/authz"
	"jaiscloud/internal/store"
)

type tagErrorStore struct {
	store.ResourceStore
	err error
}

func (s tagErrorStore) Get(context.Context, string, string, string, string) (store.ResourceEntry, error) {
	return store.ResourceEntry{}, s.err
}

func (s tagErrorStore) List(context.Context, string, string, string, string) ([]store.ResourceEntry, error) {
	return nil, s.err
}

func TestComputeResourceTagsForARN(t *testing.T) {
	const region = "us-east-1"
	res := store.NewMemoryResourceStore()
	ctx := context.Background()
	if err := res.Create(ctx, "222222222222", region, store.ResourceEntry{
		Type: rtEC2Tags, ID: "snap-1", Data: []byte(`{"env":"prod"}`),
	}); err != nil {
		t.Fatal(err)
	}
	p := &ComputeProvider{resources: res, accountID: "111111111111", region: region}

	// Accountless snapshot ARNs use the request account in TagsForRequest.
	tags, _, _, handled, err := p.TagsForRequest(ctx, "ec2:CreateTags", "arn:aws:ec2:us-east-1::snapshot/snap-1", authz.Request{AccountID: "222222222222"})
	if err != nil || !handled || tags["env"] != "prod" {
		t.Fatalf("TagsForRequest snapshot = %v handled=%v err=%v", tags, handled, err)
	}
	tags, _, _, handled, err = p.TagsForRequest(ctx, "ec2:CreateTags", "arn:aws:ec2:us-east-1::snapshot/snap-1", authz.Request{AccountID: "111111111111"})
	if err != nil || !handled || len(tags) != 0 {
		t.Fatalf("TagsForRequest other account = %v handled=%v err=%v", tags, handled, err)
	}

	// Accountless ARN fallback for ResourceTagsForARN uses the provider's
	// owning account (not a hardcoded default account).
	if err := res.Create(ctx, "111111111111", region, store.ResourceEntry{
		Type: rtEC2Tags, ID: "ami-1", Data: []byte(`{"owner":"111"}`),
	}); err != nil {
		t.Fatal(err)
	}
	tags, err = p.ResourceTagsForARN(ctx, "arn:aws:ec2:us-east-1::image/ami-1")
	if err != nil || tags["owner"] != "111" {
		t.Fatalf("ResourceTagsForARN image = %v err=%v", tags, err)
	}

	// Store errors propagate (fail closed).
	failing := &ComputeProvider{resources: tagErrorStore{err: errors.New("store down")}, accountID: "111111111111", region: region}
	if _, err := failing.ResourceTagsForARN(ctx, "arn:aws:ec2:us-east-1:111111111111:instance/i-1"); err == nil {
		t.Fatal("expected store error to propagate")
	}
	if err := res.Create(ctx, "111111111111", region, store.ResourceEntry{
		Type: rtEC2Tags, ID: "i-bad", Data: []byte(`not-json`),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.ResourceTagsForARN(ctx, "arn:aws:ec2:us-east-1:111111111111:instance/i-bad"); err == nil {
		t.Fatal("expected JSON error to propagate")
	}
}
