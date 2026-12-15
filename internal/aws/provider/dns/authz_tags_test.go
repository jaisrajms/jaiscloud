package dns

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

func TestRoute53TagsForRequestAccountScoping(t *testing.T) {
	res := store.NewMemoryResourceStore()
	ctx := context.Background()
	p := New(res)
	p.saveR53Tags(ctx, "222222222222", "hostedzone", "Z123", map[string]string{"env": "prod"})
	arn := "arn:aws:route53:::hostedzone/Z123"

	tags, _, _, handled, err := p.TagsForRequest(ctx, "route53:ChangeTagsForResource", arn, authz.Request{AccountID: "222222222222"})
	if err != nil || !handled || tags["env"] != "prod" {
		t.Fatalf("TagsForRequest matching account = %v handled=%v err=%v", tags, handled, err)
	}
	tags, _, _, handled, err = p.TagsForRequest(ctx, "route53:ChangeTagsForResource", arn, authz.Request{AccountID: "333333333333"})
	if err != nil || !handled || len(tags) != 0 {
		t.Fatalf("TagsForRequest other account = %v handled=%v err=%v", tags, handled, err)
	}
	// No synthetic default account when the request account is empty.
	tags, _, _, handled, err = p.TagsForRequest(ctx, "route53:ChangeTagsForResource", arn, authz.Request{})
	if err != nil || !handled || len(tags) != 0 {
		t.Fatalf("TagsForRequest empty account = %v handled=%v err=%v", tags, handled, err)
	}

	failing := New(tagErrorStore{err: errors.New("store down")})
	if _, _, _, _, err := failing.TagsForRequest(ctx, "route53:ChangeTagsForResource", arn, authz.Request{AccountID: "222222222222"}); err == nil {
		t.Fatal("expected store error to propagate")
	}
	if err := res.Create(ctx, "222222222222", store.GlobalRegion, store.ResourceEntry{
		Type: rtR53Tags, ID: r53TagKey("hostedzone", "ZBAD"), Data: []byte(`not-json`),
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, _, _, err := p.TagsForRequest(ctx, "route53:ChangeTagsForResource", "arn:aws:route53:::hostedzone/ZBAD", authz.Request{AccountID: "222222222222"}); err == nil {
		t.Fatal("expected JSON error to propagate")
	}
}
