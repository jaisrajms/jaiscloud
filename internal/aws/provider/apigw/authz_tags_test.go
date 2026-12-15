package apigw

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

func TestAPIGatewayTagLookupUsesRequestAccount(t *testing.T) {
	const (
		account = "111111111111"
		region  = "us-east-1"
	)
	arn := "arn:aws:apigateway:us-east-1::/restapis/abc"
	res := store.NewMemoryResourceStore()
	ctx := context.Background()
	if err := res.Create(ctx, account, region, store.ResourceEntry{
		Type: rtTag, ID: arn, Data: []byte(`{"resourceArn":"` + arn + `","tags":{"env":"prod"}}`),
	}); err != nil {
		t.Fatal(err)
	}
	p := New(res)

	// API Gateway ARNs omit account; the request account must be used.
	if tags, err := p.ResourceTagsForARN(ctx, arn); err != nil || len(tags) != 0 {
		t.Fatalf("accountless ResourceTagsForARN = %v err=%v", tags, err)
	}
	tags, _, _, handled, err := p.TagsForRequest(ctx, "apigateway:PUT", arn, authz.Request{AccountID: account, Region: region})
	if err != nil || !handled || tags["env"] != "prod" {
		t.Fatalf("TagsForRequest = %v handled=%v err=%v", tags, handled, err)
	}
	reg := authz.NewResourcePolicyRegistry()
	reg.RegisterNamespace("apigateway", p)
	tags, _, _, handled, err = reg.TagsForRequest(ctx, "apigateway:PUT", arn, authz.Request{AccountID: account, Region: region})
	if err != nil || !handled || tags["env"] != "prod" {
		t.Fatalf("registry TagsForRequest = %v handled=%v err=%v", tags, handled, err)
	}
	other, _, _, handled, err := p.TagsForRequest(ctx, "apigateway:PUT", arn, authz.Request{AccountID: "222222222222", Region: region})
	if err != nil || !handled || len(other) != 0 {
		t.Fatalf("other account TagsForRequest = %v handled=%v err=%v", other, handled, err)
	}

	// Store and JSON errors propagate.
	failing := New(tagErrorStore{err: errors.New("store down")})
	if _, _, _, _, err := failing.TagsForRequest(ctx, "apigateway:PUT", arn, authz.Request{AccountID: account, Region: region}); err == nil {
		t.Fatal("expected store error to propagate")
	}
	if err := res.Create(ctx, account, region, store.ResourceEntry{
		Type: rtTag, ID: "arn:aws:apigateway:us-east-1::/restapis/bad", Data: []byte(`not-json`),
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, _, _, err := p.TagsForRequest(ctx, "apigateway:PUT", "arn:aws:apigateway:us-east-1::/restapis/bad", authz.Request{AccountID: account, Region: region}); err == nil {
		t.Fatal("expected JSON error to propagate")
	}
}
