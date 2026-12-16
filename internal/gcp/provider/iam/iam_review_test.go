package iam

import (
	"context"
	"testing"

	"jaiscloud/internal/gcp/policy"
	"jaiscloud/internal/gcp/serviceaccount"
	"jaiscloud/internal/store"
)

func TestDeleteRemovesKeysWhenIAMEnabled(t *testing.T) {
	ctx := context.Background()
	res := store.NewMemoryResourceStore()
	p := New(res)
	if _, err := p.Create(ctx, newNR(map[string]any{"body": map[string]any{"accountId": "cleanup"}})); err != nil {
		t.Fatalf("create: %v", err)
	}
	email := "cleanup@proj.iam.gserviceaccount.com"
	if _, err := serviceaccount.CreateKey(ctx, res, "proj", email); err != nil {
		t.Fatalf("create key: %v", err)
	}
	policy.SetWriteValidation(true)
	t.Cleanup(func() { policy.SetWriteValidation(false); policy.SetWriteValidationHook(nil) })
	if _, err := p.Delete(ctx, newNR(map[string]any{"name": "serviceAccounts/" + email})); err != nil {
		t.Fatalf("delete: %v", err)
	}
	entries, err := res.List(ctx, "proj", store.GlobalRegion, serviceaccount.ResourceType, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		t.Fatalf("key record survived account delete: %s", e.ID)
	}
}

func TestGetIamPolicyRequestedVersionTypes(t *testing.T) {
	ctx := context.Background()
	p := New(store.NewMemoryResourceStore())
	if _, err := p.Create(ctx, newNR(map[string]any{"body": map[string]any{"accountId": "ver"}})); err != nil {
		t.Fatalf("create: %v", err)
	}
	email := "ver@proj.iam.gserviceaccount.com"
	for _, val := range []any{"3", 3, int32(3), int64(3), float64(3), "bad"} {
		resp, err := p.GetIamPolicy(ctx, newNR(map[string]any{
			"name": "serviceAccounts/" + email, "options.requestedPolicyVersion": val,
		}))
		if err != nil {
			t.Fatalf("GetIamPolicy(%T): %v", val, err)
		}
		want := 3
		if val == "bad" {
			want = 1
		}
		if v, _ := resp.Data["version"].(int); v != want {
			t.Fatalf("version for %T = %v, want %d", val, resp.Data["version"], want)
		}
	}
}
