package iamcredentials

import (
	"context"
	"encoding/json"
	"testing"

	"jaiscloud/internal/gcp/serviceaccount"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func TestCredentialLifecycleAndLocations(t *testing.T) {
	ctx := context.Background()
	s := newServiceWithAccount(t)
	s.SetIAMAuthEnabled(true)
	// Disabled account rejected.
	disabled, _ := json.Marshal(map[string]any{"email": testEmail, "disabled": true})
	if err := s.resources.Upsert(ctx, testProject, store.GlobalRegion, store.ResourceEntry{Type: serviceaccount.AccountResourceType, ID: testEmail, Data: disabled}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.GenerateAccessToken(ctx, "-", testEmail, []string{cloudScope}, 0, nil); err == nil {
		t.Fatal("disabled account token minted")
	}
	// Deleted account tombstone rejected when no live record exists.
	if err := s.resources.Delete(ctx, testProject, store.GlobalRegion, serviceaccount.AccountResourceType, testEmail); err != nil {
		t.Fatal(err)
	}
	tomb, _ := json.Marshal(map[string]any{"email": testEmail})
	_ = s.resources.Upsert(ctx, testProject, store.GlobalRegion, store.ResourceEntry{Type: serviceaccount.DeletedAccountResourceType, ID: testEmail, Data: tomb})
	if _, _, err := s.GenerateAccessToken(ctx, "-", testEmail, []string{cloudScope}, 0, nil); err == nil {
		t.Fatal("deleted account token minted")
	}
	// Re-enable account, disable system signing key -> rejected.
	enabled, _ := json.Marshal(map[string]any{"email": testEmail})
	_ = s.resources.Upsert(ctx, testProject, store.GlobalRegion, store.ResourceEntry{Type: serviceaccount.AccountResourceType, ID: testEmail, Data: enabled})
	_ = s.resources.Delete(ctx, testProject, store.GlobalRegion, serviceaccount.DeletedAccountResourceType, testEmail)
	k, err := serviceaccount.EnsureKey(ctx, s.resources, testProject, testEmail)
	if err != nil {
		t.Fatal(err)
	}
	k.Disabled = true
	raw, _ := json.Marshal(k)
	if err := s.resources.Upsert(ctx, testProject, store.GlobalRegion, store.ResourceEntry{Type: serviceaccount.ResourceType, ID: k.KeyID, Data: raw}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.GenerateAccessToken(ctx, "-", testEmail, []string{cloudScope}, 0, nil); err == nil {
		t.Fatal("disabled signing key token minted")
	}
	// Re-enable key, verify AllowedLocations and projectFor wildcard.
	k.Disabled = false
	raw, _ = json.Marshal(k)
	_ = s.resources.Upsert(ctx, testProject, store.GlobalRegion, store.ResourceEntry{Type: serviceaccount.ResourceType, ID: k.KeyID, Data: raw})
	locs, err := s.AllowedLocations(ctx)
	if err != nil || len(locs) != 1 || locs[0] != "global" {
		t.Fatalf("AllowedLocations = %v err=%v", locs, err)
	}
	if _, _, err := s.GenerateAccessToken(ctx, "-", testEmail, []string{cloudScope}, 0, nil); err != nil {
		t.Fatalf("re-enabled account token failed: %v", err)
	}
	if projectFor("p", "a@b.iam.gserviceaccount.com") != "p" || projectFor("-", "a@proj.iam.gserviceaccount.com") != "proj" {
		t.Fatal("projectFor mismatch")
	}
	_ = model.OriginWire
}
