package rds

import (
	"context"
	"errors"
	"testing"

	"jaiscloud/internal/store"
)

type tagErrorStore struct {
	store.ResourceStore
	err error
}

func (s tagErrorStore) Get(context.Context, string, string, string, string) (store.ResourceEntry, error) {
	return store.ResourceEntry{}, s.err
}

func TestRDSResourceTagsForARN(t *testing.T) {
	const (
		account = "123456789012"
		region  = "us-east-1"
	)
	arn := "arn:aws:rds:us-east-1:123456789012:db:db1"
	res := store.NewMemoryResourceStore()
	ctx := context.Background()
	if err := res.Create(ctx, account, region, store.ResourceEntry{
		Type: rtRDSTags, ID: arn, Data: []byte(`{"env":"prod"}`),
	}); err != nil {
		t.Fatal(err)
	}
	p := New(res)
	tags, err := p.ResourceTagsForARN(ctx, arn)
	if err != nil || tags["env"] != "prod" {
		t.Fatalf("ResourceTagsForARN = %v err=%v", tags, err)
	}
	// Missing resource is empty, not an error.
	if tags, err := p.ResourceTagsForARN(ctx, "arn:aws:rds:us-east-1:123456789012:db:missing"); err != nil || len(tags) != 0 {
		t.Fatalf("missing = %v err=%v", tags, err)
	}
	// Non-not-found store errors propagate.
	failing := New(tagErrorStore{err: errors.New("store down")})
	if _, err := failing.ResourceTagsForARN(ctx, arn); err == nil {
		t.Fatal("expected store error to propagate")
	}
	if err := res.Create(ctx, account, region, store.ResourceEntry{
		Type: rtRDSTags, ID: "arn:aws:rds:us-east-1:123456789012:db:bad", Data: []byte(`not-json`),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.ResourceTagsForARN(ctx, "arn:aws:rds:us-east-1:123456789012:db:bad"); err == nil {
		t.Fatal("expected JSON error to propagate")
	}
}
