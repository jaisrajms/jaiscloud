package policy

import (
	"context"
	"errors"
	"testing"

	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func TestValidateDocument(t *testing.T) {
	valid := Document{Version: 1, Bindings: []Binding{{Role: "roles/storage.objectViewer", Members: []string{"serviceAccount:sa@proj.iam.gserviceaccount.com", "allUsers"}}}}
	if err := ValidateDocument(valid, ValidationOptions{}); err != nil {
		t.Fatalf("valid document rejected: %v", err)
	}
	// public members restricted on project policies
	if err := ValidateDocument(valid, ValidationOptions{DisallowPublicMembers: true}); err == nil {
		t.Fatal("public member accepted with DisallowPublicMembers")
	}
	bad := []Document{
		{Version: 1, Bindings: []Binding{{Role: "", Members: []string{"allUsers"}}}},
		{Version: 1, Bindings: []Binding{{Role: "roles/viewer", Members: nil}}},
		{Version: 1, Bindings: []Binding{{Role: "roles/viewer", Members: []string{"bogus:member"}}}},
		{Version: 1, Bindings: []Binding{{Role: "roles/viewer", Members: []string{"serviceAccount:notanemail"}}}},
		{Version: 1, Bindings: []Binding{{Role: "roles/viewer", Members: []string{"allUsers", "allUsers"}}}},
		{Version: 1, Bindings: []Binding{{Role: "roles/viewer", Members: []string{"allUsers"}, Condition: &Condition{Title: "t", Expression: "true"}}}},
		{Version: 3, Bindings: []Binding{{Role: "roles/viewer", Members: []string{"allUsers"}, Condition: &Condition{Title: "", Expression: "true"}}}},
		{Version: 3, Bindings: []Binding{{Role: "roles/viewer", Members: []string{"allUsers"}, Condition: &Condition{Title: "t", Expression: ""}}}},
		{Version: 2, Bindings: nil},
		{Version: 1, Bindings: []Binding{
			{Role: "roles/viewer", Members: []string{"allUsers"}},
			{Role: "roles/viewer", Members: []string{"allUsers"}},
		}},
	}
	for i, doc := range bad {
		if err := ValidateDocument(doc, ValidationOptions{}); err == nil {
			t.Errorf("case %d: invalid document accepted", i)
		}
	}
	// Unknown/custom role names are syntactically valid but non-granting.
	if err := ValidateRole("roles/custom.unknown"); err != nil {
		t.Fatalf("unknown predefined role rejected: %v", err)
	}
	if err := ValidateRole("projects/p/roles/custom"); err != nil {
		t.Fatalf("custom role rejected: %v", err)
	}
	if err := ValidateRole("roles/*"); err == nil {
		t.Fatal("wildcard role accepted")
	}
	for _, m := range []string{"allUsers", "allAuthenticatedUsers", "serviceAccount:a@b.com", "user:u@example.com", "group:g@example.com", "domain:example.com", "principal://x/y", "principalSet://x/y", "deleted:serviceAccount:a@b.com"} {
		if err := ValidateMember(m); err != nil {
			t.Errorf("valid member %q rejected: %v", m, err)
		}
	}
}

func TestSetWriteValidationGate(t *testing.T) {
	ctx := context.Background()
	s := store.NewMemoryResourceStore()
	SetWriteValidation(false)
	t.Cleanup(func() { SetWriteValidation(false); SetWriteValidationHook(nil) })
	// Default-off preserves permissive storage of a malformed binding.
	if _, err := Set(ctx, s, "proj", "gcp_topic_policy", "t1", map[string]any{
		"policy": map[string]any{"bindings": []any{map[string]any{"role": "roles/viewer", "members": []any{"bogus:bad"}}}},
	}); err != nil {
		t.Fatalf("default-off rejected malformed binding: %v", err)
	}
	if pol := Load(ctx, s, "proj", "gcp_topic_policy", "t1"); len(pol.Bindings) != 1 {
		t.Fatalf("default-off did not store policy: %+v", pol)
	}

	SetWriteValidation(true)
	// Valid write with etag.
	valid, err := Set(ctx, s, "proj", "gcp_topic_policy", "t1", map[string]any{
		"policy": map[string]any{"etag": "does-not-match", "bindings": []any{map[string]any{"role": "roles/viewer", "members": []any{"allUsers"}}}},
	})
	if err == nil {
		t.Fatalf("stale etag accepted: %+v", valid)
	}
	before := Load(ctx, s, "proj", "gcp_topic_policy", "t1")
	_, err = Set(ctx, s, "proj", "gcp_topic_policy", "t1", map[string]any{
		"policy": map[string]any{"etag": before.Etag, "bindings": []any{map[string]any{"role": "roles/viewer", "members": []any{"bogus:bad"}}}},
	})
	var pe *model.ProviderError
	if !errors.As(err, &pe) || pe.Code != "InvalidArgument" || pe.HTTPStatus != 400 {
		t.Fatalf("invalid write error = %v, want InvalidArgument/400", err)
	}
	after := Load(ctx, s, "proj", "gcp_topic_policy", "t1")
	if after.Etag != before.Etag || len(after.Bindings) != len(before.Bindings) {
		t.Fatalf("invalid write mutated stored policy: before=%+v after=%+v", before, after)
	}

	// Service hook runs and can reject public members; failure is InvalidArgument.
	SetWriteValidationHook(func(doc Document) error {
		if err := ValidateDocument(doc, ValidationOptions{DisallowPublicMembers: true}); err != nil {
			return err
		}
		return nil
	})
	_, err = Set(ctx, s, "proj", "gcp_project_policy", "proj", map[string]any{
		"policy": map[string]any{"bindings": []any{map[string]any{"role": "roles/viewer", "members": []any{"allUsers"}}}},
	})
	if !errors.As(err, &pe) || pe.Code != "InvalidArgument" {
		t.Fatalf("hook rejection = %v, want InvalidArgument", err)
	}
	if pol := Load(ctx, s, "proj", "gcp_project_policy", "proj"); len(pol.Bindings) != 0 {
		t.Fatalf("hook-rejected policy was stored: %+v", pol)
	}
	// Atomic create with valid doc and version 3 condition.
	SetWriteValidationHook(nil)
	got, err := Set(ctx, s, "proj", "gcp_topic_policy", "t2", map[string]any{
		"policy": map[string]any{"bindings": []any{map[string]any{
			"role": "roles/viewer", "members": []any{"allUsers"},
			"condition": map[string]any{"title": "t", "expression": "true"},
		}}},
	})
	if err != nil {
		t.Fatalf("valid conditional write failed: %v", err)
	}
	if got.Version != 3 {
		t.Fatalf("version = %d, want 3", got.Version)
	}
}

func TestSetWriteValidationRejectsUnsupportedCondition(t *testing.T) {
	ctx := context.Background()
	s := store.NewMemoryResourceStore()
	SetWriteValidation(true)
	t.Cleanup(func() { SetWriteValidation(false); SetWriteValidationHook(nil) })
	_, err := Set(ctx, s, "proj", "gcp_topic_policy", "t1", map[string]any{
		"policy": map[string]any{"bindings": []any{map[string]any{
			"role": "roles/viewer", "members": []any{"allUsers"},
			"condition": map[string]any{"title": "bad", "expression": `resource.name.matches(".*")`},
		}}},
	})
	var pe *model.ProviderError
	if !errors.As(err, &pe) || pe.Code != "InvalidArgument" || pe.HTTPStatus != 400 {
		t.Fatalf("unsupported condition error = %v, want InvalidArgument/400", err)
	}
	if pol := Load(ctx, s, "proj", "gcp_topic_policy", "t1"); len(pol.Bindings) != 0 {
		t.Fatalf("invalid conditional policy stored: %+v", pol)
	}
}
