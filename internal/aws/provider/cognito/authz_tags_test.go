package cognito

import (
	"context"
	"errors"
	"testing"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

type cognitoTagErrorStore struct {
	store.ResourceStore
	err error
}

func (s cognitoTagErrorStore) Get(context.Context, string, string, string, string) (store.ResourceEntry, error) {
	return store.ResourceEntry{}, s.err
}

func cognitoTestNR(action string, params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:    "cognito-idp",
		Action:     action,
		AccountID:  "123456789012",
		Region:     "us-east-1",
		Params:     params,
		ResourceID: awsarn.ResourceID("us-east-1", "123456789012"),
	}
}

func TestCognitoUserPoolTagPersistenceAndLookup(t *testing.T) {
	ctx := context.Background()
	res := store.NewMemoryResourceStore()
	p := New(res)
	routes := p.Routes()

	created, err := routes["Cognito.CreateUserPool"](ctx, cognitoTestNR("CreateUserPool", map[string]any{
		"PoolName":     "tagged-pool",
		"UserPoolTags": map[string]any{"env": "prod"},
	}))
	if err != nil {
		t.Fatal(err)
	}
	pool := created.Data["UserPool"].(map[string]any)
	poolID := pool["Id"].(string)
	poolARN := pool["Arn"].(string)
	tags, err := p.ResourceTagsForARN(ctx, poolARN)
	if err != nil || tags["env"] != "prod" {
		t.Fatalf("created pool tags = %v err=%v", tags, err)
	}

	// Omitted tags preserve existing tags.
	if _, err := routes["Cognito.UpdateUserPool"](ctx, cognitoTestNR("UpdateUserPool", map[string]any{
		"UserPoolId": poolID,
	})); err != nil {
		t.Fatal(err)
	}
	tags, err = p.ResourceTagsForARN(ctx, poolARN)
	if err != nil || tags["env"] != "prod" {
		t.Fatalf("omitted update pool tags = %v err=%v", tags, err)
	}
	// Supplied tags replace the existing map.
	if _, err := routes["Cognito.UpdateUserPool"](ctx, cognitoTestNR("UpdateUserPool", map[string]any{
		"UserPoolId":   poolID,
		"UserPoolTags": map[string]any{"team": "identity"},
	})); err != nil {
		t.Fatal(err)
	}
	tags, err = p.ResourceTagsForARN(ctx, poolARN)
	if err != nil || tags["env"] != "" || tags["team"] != "identity" {
		t.Fatalf("replaced pool tags = %v err=%v", tags, err)
	}
	// An explicit empty map clears tags.
	if _, err := routes["Cognito.UpdateUserPool"](ctx, cognitoTestNR("UpdateUserPool", map[string]any{
		"UserPoolId":   poolID,
		"UserPoolTags": map[string]any{},
	})); err != nil {
		t.Fatal(err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, poolARN); err != nil || len(tags) != 0 {
		t.Fatalf("cleared pool tags = %v err=%v", tags, err)
	}

	if tags, err := p.ResourceTagsForARN(ctx, "arn:aws:cognito-idp:us-east-1:999999999999:userpool/"+poolID); err != nil || len(tags) != 0 {
		t.Fatalf("other account tags = %v err=%v", tags, err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, "arn:aws:cognito-idp:us-east-1:123456789012:identitypool/"+poolID); err != nil || len(tags) != 0 {
		t.Fatalf("unsupported resource tags = %v err=%v", tags, err)
	}

	if _, err := routes["Cognito.DeleteUserPool"](ctx, cognitoTestNR("DeleteUserPool", map[string]any{"UserPoolId": poolID})); err != nil {
		t.Fatal(err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, poolARN); err != nil || len(tags) != 0 {
		t.Fatalf("deleted pool tags = %v err=%v", tags, err)
	}

	failing := New(cognitoTagErrorStore{ResourceStore: store.NewMemoryResourceStore(), err: errors.New("store down")})
	if _, err := failing.ResourceTagsForARN(ctx, poolARN); err == nil {
		t.Fatal("expected store error to propagate")
	}
	badARN := "arn:aws:cognito-idp:us-east-1:123456789012:userpool/bad"
	if err := res.Create(ctx, "123456789012", "us-east-1", store.ResourceEntry{
		Type: rtUserPool, ID: "bad", Data: []byte("not-json"),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.ResourceTagsForARN(ctx, badARN); err == nil {
		t.Fatal("expected JSON error to propagate")
	}
}
