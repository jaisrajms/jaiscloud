package catalog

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

func TestGlueResourceTagsForARN(t *testing.T) {
	const (
		account = "123456789012"
		region  = "us-east-1"
	)
	arn := "arn:aws:glue:us-east-1:123456789012:table/db/t"
	res := store.NewMemoryResourceStore()
	ctx := context.Background()
	if err := res.Create(ctx, account, region, store.ResourceEntry{
		Type: rtGlueTags, ID: arn, Data: []byte(`{"env":"prod"}`),
	}); err != nil {
		t.Fatal(err)
	}
	p := New(res)
	tags, err := p.ResourceTagsForARN(ctx, arn)
	if err != nil || tags["env"] != "prod" {
		t.Fatalf("ResourceTagsForARN = %v err=%v", tags, err)
	}
	failing := New(tagErrorStore{err: errors.New("store down")})
	if _, err := failing.ResourceTagsForARN(ctx, arn); err == nil {
		t.Fatal("expected store error to propagate")
	}
	badARN := "arn:aws:glue:us-east-1:123456789012:table/bad"
	if err := res.Create(ctx, account, region, store.ResourceEntry{
		Type: rtGlueTags, ID: badARN, Data: []byte(`not-json`),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.ResourceTagsForARN(ctx, badARN); err == nil {
		t.Fatal("expected JSON error to propagate")
	}
}
