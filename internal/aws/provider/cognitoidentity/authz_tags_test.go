package cognitoidentity

import (
	"context"
	"errors"
	"testing"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

type cognitoIdentityTagErrorStore struct {
	store.ResourceStore
	err error
}

func (s cognitoIdentityTagErrorStore) Get(context.Context, string, string, string, string) (store.ResourceEntry, error) {
	return store.ResourceEntry{}, s.err
}

func cognitoIdentityTestNR(action string, params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:    "cognito-identity",
		Action:     action,
		AccountID:  "123456789012",
		Region:     "us-east-1",
		Params:     params,
		ResourceID: awsarn.ResourceID("us-east-1", "123456789012"),
	}
}

func identityPoolARN(poolID string) string {
	return "arn:aws:cognito-identity:us-east-1:123456789012:identitypool/" + poolID
}

func TestCognitoIdentityPoolTagPersistenceAndLookup(t *testing.T) {
	ctx := context.Background()
	res := store.NewMemoryResourceStore()
	p := New(res)
	routes := p.Routes()

	created, err := routes["CognitoIdentity.CreateIdentityPool"](ctx, cognitoIdentityTestNR("CreateIdentityPool", map[string]any{
		"IdentityPoolName":               "tagged-identity",
		"AllowUnauthenticatedIdentities": false,
		"IdentityPoolTags":               map[string]any{"env": "prod"},
	}))
	if err != nil {
		t.Fatal(err)
	}
	poolID := created.Data["IdentityPoolId"].(string)
	poolARN := identityPoolARN(poolID)
	tags, err := p.ResourceTagsForARN(ctx, poolARN)
	if err != nil || tags["env"] != "prod" {
		t.Fatalf("created identity pool tags = %v err=%v", tags, err)
	}

	// Omitted tags preserve existing tags.
	if _, err := routes["CognitoIdentity.UpdateIdentityPool"](ctx, cognitoIdentityTestNR("UpdateIdentityPool", map[string]any{
		"IdentityPoolId":   poolID,
		"IdentityPoolName": "renamed-identity",
	})); err != nil {
		t.Fatal(err)
	}
	tags, err = p.ResourceTagsForARN(ctx, poolARN)
	if err != nil || tags["env"] != "prod" {
		t.Fatalf("omitted update identity pool tags = %v err=%v", tags, err)
	}
	// Supplied tags replace the existing map.
	if _, err := routes["CognitoIdentity.UpdateIdentityPool"](ctx, cognitoIdentityTestNR("UpdateIdentityPool", map[string]any{
		"IdentityPoolId":   poolID,
		"IdentityPoolName": "renamed-identity",
		"IdentityPoolTags": map[string]any{"team": "identity"},
	})); err != nil {
		t.Fatal(err)
	}
	tags, err = p.ResourceTagsForARN(ctx, poolARN)
	if err != nil || tags["env"] != "" || tags["team"] != "identity" {
		t.Fatalf("replaced identity pool tags = %v err=%v", tags, err)
	}
	// An explicit empty map clears tags.
	if _, err := routes["CognitoIdentity.UpdateIdentityPool"](ctx, cognitoIdentityTestNR("UpdateIdentityPool", map[string]any{
		"IdentityPoolId":   poolID,
		"IdentityPoolName": "renamed-identity",
		"IdentityPoolTags": map[string]any{},
	})); err != nil {
		t.Fatal(err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, poolARN); err != nil || len(tags) != 0 {
		t.Fatalf("cleared identity pool tags = %v err=%v", tags, err)
	}

	if tags, err := p.ResourceTagsForARN(ctx, "arn:aws:cognito-identity:us-east-1:999999999999:identitypool/"+poolID); err != nil || len(tags) != 0 {
		t.Fatalf("other account tags = %v err=%v", tags, err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, "arn:aws:cognito-identity:us-east-1:123456789012:userpool/"+poolID); err != nil || len(tags) != 0 {
		t.Fatalf("unsupported resource tags = %v err=%v", tags, err)
	}

	if _, err := routes["CognitoIdentity.DeleteIdentityPool"](ctx, cognitoIdentityTestNR("DeleteIdentityPool", map[string]any{
		"IdentityPoolId": poolID,
	})); err != nil {
		t.Fatal(err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, poolARN); err != nil || len(tags) != 0 {
		t.Fatalf("deleted identity pool tags = %v err=%v", tags, err)
	}

	failing := New(cognitoIdentityTagErrorStore{ResourceStore: store.NewMemoryResourceStore(), err: errors.New("store down")})
	if _, err := failing.ResourceTagsForARN(ctx, poolARN); err == nil {
		t.Fatal("expected store error to propagate")
	}
	badARN := identityPoolARN("bad")
	if err := res.Create(ctx, "123456789012", "us-east-1", store.ResourceEntry{
		Type: rtIdentityPool, ID: "bad", Data: []byte("not-json"),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.ResourceTagsForARN(ctx, badARN); err == nil {
		t.Fatal("expected JSON error to propagate")
	}
}
