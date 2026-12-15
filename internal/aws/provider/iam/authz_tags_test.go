package iam_test

import (
	"context"
	"errors"
	"testing"

	"jaiscloud/internal/aws/provider/iam"
	"jaiscloud/internal/store"
)

type iamTagErrorStore struct {
	store.ResourceStore
	err error
}

func (s iamTagErrorStore) Get(context.Context, string, string, string, string) (store.ResourceEntry, error) {
	return store.ResourceEntry{}, s.err
}

func (s iamTagErrorStore) List(context.Context, string, string, string, string) ([]store.ResourceEntry, error) {
	return nil, s.err
}

func TestIAMResourceTagsLookupAndLifecycle(t *testing.T) {
	ctx := context.Background()
	rs := store.NewMemoryResourceStore()
	p := iam.New(rs)
	routes := p.Routes()
	trust := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}`

	created := callIAM(t, routes, "CreateRole", map[string]any{
		"RoleName":                 "tagged-role",
		"AssumeRolePolicyDocument": trust,
		"Tags":                     []any{map[string]any{"Key": "env", "Value": "prod"}},
	})
	roleARN := created["Role"].(map[string]any)["Arn"].(string)
	tags, err := p.ResourceTagsForARN(ctx, roleARN)
	if err != nil || tags["env"] != "prod" {
		t.Fatalf("role tags = %v err=%v", tags, err)
	}

	callIAM(t, routes, "TagRole", map[string]any{
		"RoleName": "tagged-role",
		"Tags":     []any{map[string]any{"Key": "team", "Value": "core"}},
	})
	tags, err = p.ResourceTagsForARN(ctx, roleARN)
	if err != nil || tags["env"] != "prod" || tags["team"] != "core" {
		t.Fatalf("updated role tags = %v err=%v", tags, err)
	}
	callIAM(t, routes, "UntagRole", map[string]any{
		"RoleName": "tagged-role",
		"TagKeys":  []any{"env"},
	})
	tags, err = p.ResourceTagsForARN(ctx, roleARN)
	if err != nil || tags["env"] != "" || tags["team"] != "core" {
		t.Fatalf("untagged role tags = %v err=%v", tags, err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, "arn:aws:iam::999999999999:role/tagged-role"); err != nil || len(tags) != 0 {
		t.Fatalf("other account tags = %v err=%v", tags, err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, "arn:aws:iam::000000000000:group/tagged-role"); err != nil || len(tags) != 0 {
		t.Fatalf("unsupported resource tags = %v err=%v", tags, err)
	}
	callIAM(t, routes, "DeleteRole", map[string]any{"RoleName": "tagged-role"})
	if tags, err := p.ResourceTagsForARN(ctx, roleARN); err != nil || len(tags) != 0 {
		t.Fatalf("deleted role tags = %v err=%v", tags, err)
	}

	// Store and JSON errors propagate.
	badRS := store.NewMemoryResourceStore()
	if err := badRS.Create(ctx, "000000000000", store.GlobalRegion, store.ResourceEntry{
		Type: "iam_roles", ID: "arn:aws:iam::000000000000:role/bad", Data: []byte("not-json"),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := iam.New(badRS).ResourceTagsForARN(ctx, "arn:aws:iam::000000000000:role/bad"); err == nil {
		t.Fatal("expected JSON error to propagate")
	}
	// A failing Get is surfaced by the List-backed lookup.
	failing := iam.New(iamTagErrorStore{ResourceStore: store.NewMemoryResourceStore(), err: errors.New("store down")})
	if _, err := failing.ResourceTagsForARN(ctx, roleARN); err == nil {
		t.Fatal("expected store error to propagate")
	}
}
