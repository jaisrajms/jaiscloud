package policy

import (
	"context"
	"errors"
	"strings"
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

func TestModelParsingAndValidationBranches(t *testing.T) {
	// ParsePolicy round-trips a raw policy and rejects malformed shapes.
	p, err := ParsePolicy(Policy{Version: 1, Etag: "e", Bindings: []any{
		map[string]any{"role": "roles/viewer", "members": []any{"allUsers"}},
	}})
	if err != nil || len(p.Bindings) != 1 {
		t.Fatalf("ParsePolicy = %+v err=%v", p, err)
	}
	for _, bad := range []any{
		"not-a-map",
		map[string]any{"role": "", "members": []any{"allUsers"}},
		map[string]any{"role": "roles/viewer", "members": "not-a-list"},
		map[string]any{"role": "roles/viewer", "members": []any{1}},
		map[string]any{"role": "roles/viewer", "members": []any{}},
		map[string]any{"role": "roles/viewer", "members": []any{"allUsers"}, "condition": "x"},
		map[string]any{"role": "roles/viewer", "members": []any{"allUsers"}, "condition": map[string]any{"title": 1}},
		map[string]any{"role": "roles/viewer", "members": []any{"allUsers"}, "condition": map[string]any{"expression": 1}},
		map[string]any{"role": "roles/viewer", "members": []any{"allUsers"}, "condition": map[string]any{"description": 1}},
		map[string]any{"role": "roles/viewer", "members": []any{"allUsers"}, "condition": map[string]any{"unknown": "x"}},
	} {
		if _, err := ParsePolicy(Policy{Bindings: []any{bad}}); err == nil {
			t.Errorf("malformed binding %v accepted", bad)
		}
	}
	// Members/roles error branches.
	for _, role := range []string{"", " roles/viewer", "roles/", "roles/a b", "projects/p/roles", "bogus"} {
		if err := ValidateRole(role); err == nil {
			t.Errorf("invalid role %q accepted", role)
		}
	}
	for _, member := range []string{"", " allUsers", "allUsers:x", "user:noat", "user:@x", "serviceAccount:x@", "group:a b", "domain:", "domain:a@b", "deleted:x", "principal:", "bogus:x"} {
		if err := ValidateMember(member); err == nil {
			t.Errorf("invalid member %q accepted", member)
		}
	}
	// Body validation error branches.
	for _, body := range []map[string]any{
		{"bindings": []string{"x"}},
		{"bindings": []any{map[string]any{"role": "", "members": []any{"allUsers"}}}},
		{"version": "bad", "bindings": []any{}},
	} {
		if err := ValidatePolicyBody(body); err == nil {
			t.Errorf("bad body %v accepted", body)
		}
	}
	if err := ValidatePolicyBody(map[string]any{"policy": map[string]any{"bindings": []any{map[string]any{"role": "roles/viewer", "members": []any{"allUsers"}}}}}); err != nil {
		t.Errorf("valid wrapped body rejected: %v", err)
	}
	// google.type.Expr.location is a valid condition field.
	locBody := map[string]any{"version": 3, "bindings": []any{map[string]any{
		"role": "roles/viewer", "members": []any{"user:a@example.com"},
		"condition": map[string]any{"title": "t", "expression": "true", "location": "us-central1"},
	}}}
	if err := ValidatePolicyBody(locBody); err != nil {
		t.Errorf("condition location rejected: %v", err)
	}
	if _, err := ParsePolicy(Policy{Bindings: []any{map[string]any{
		"role": "roles/viewer", "members": []any{"user:a@example.com"},
		"condition": map[string]any{"title": "t", "expression": "true", "location": 12},
	}}}); err == nil {
		t.Error("non-string condition location accepted")
	}
	// Condition validation limits.
	long := strings.Repeat("x", 600)
	badDocs := []Document{
		{Version: 3, Bindings: []Binding{{Role: "roles/viewer", Members: []string{"allUsers"}, Condition: &Condition{Title: long, Expression: "true"}}}},
		{Version: 3, Bindings: []Binding{{Role: "roles/viewer", Members: []string{"allUsers"}, Condition: &Condition{Title: "t", Expression: "true", Description: long}}}},
		{Version: 3, Bindings: []Binding{{Role: "roles/viewer", Members: []string{"allUsers"}, Condition: &Condition{Title: "t", Expression: strings.Repeat("x", 5000)}}}},
		{Version: 1, Bindings: []Binding{{Role: "roles/viewer", Members: []string{"allUsers"}, Condition: &Condition{Title: "t", Expression: "true"}}}},
	}
	for _, d := range badDocs {
		if err := ValidateDocument(d, ValidationOptions{}); err == nil {
			t.Errorf("bad doc accepted: %+v", d)
		}
	}
	if err := ValidateDocument(Document{Version: 1, Bindings: []Binding{{Role: "roles/custom.x", Members: []string{"user:a@b.com"}}}}, ValidationOptions{AllowedRoles: map[string]bool{"roles/custom.x": true}}); err != nil {
		t.Fatalf("allowed role rejected: %v", err)
	}
	if err := ValidateDocument(Document{Version: 1, Bindings: []Binding{{Role: "roles/viewer", Members: []string{"allUsers"}}}}, ValidationOptions{AllowedRoles: map[string]bool{"roles/viewer": false}}); err == nil {
		t.Fatal("disallowed role accepted")
	}
	// AllowedRoles + custom condition validator error.
	if err := ValidateDocument(Document{Version: 3, Bindings: []Binding{{Role: "roles/viewer", Members: []string{"allUsers"}, Condition: &Condition{Title: "t", Expression: "true"}}}}, ValidationOptions{ValidateConditionExpression: func(string) error { return errors.New("bad expr") }}); err == nil {
		t.Fatal("condition validator error accepted")
	}
	// Rendering helpers.
	if m := ToMap(Policy{Version: 1}); len(m["bindings"].([]any)) != 0 {
		t.Fatalf("ToMap nil bindings = %v", m)
	}
	if got := Permissions(map[string]any{"permissions": []any{"a", 1, "b"}}); len(got) != 2 {
		t.Fatalf("Permissions = %v", got)
	}
	_ = IsPublicMember("allAuthenticatedUsers")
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

func TestModelParsingAndValidationBranches(t *testing.T) {
	// ParsePolicy round-trips a raw policy and rejects malformed shapes.
	p, err := ParsePolicy(Policy{Version: 1, Etag: "e", Bindings: []any{
		map[string]any{"role": "roles/viewer", "members": []any{"allUsers"}},
	}})
	if err != nil || len(p.Bindings) != 1 {
		t.Fatalf("ParsePolicy = %+v err=%v", p, err)
	}
	for _, bad := range []any{
		"not-a-map",
		map[string]any{"role": "", "members": []any{"allUsers"}},
		map[string]any{"role": "roles/viewer", "members": "not-a-list"},
		map[string]any{"role": "roles/viewer", "members": []any{1}},
		map[string]any{"role": "roles/viewer", "members": []any{}},
		map[string]any{"role": "roles/viewer", "members": []any{"allUsers"}, "condition": "x"},
		map[string]any{"role": "roles/viewer", "members": []any{"allUsers"}, "condition": map[string]any{"title": 1}},
		map[string]any{"role": "roles/viewer", "members": []any{"allUsers"}, "condition": map[string]any{"expression": 1}},
		map[string]any{"role": "roles/viewer", "members": []any{"allUsers"}, "condition": map[string]any{"description": 1}},
		map[string]any{"role": "roles/viewer", "members": []any{"allUsers"}, "condition": map[string]any{"unknown": "x"}},
	} {
		if _, err := ParsePolicy(Policy{Bindings: []any{bad}}); err == nil {
			t.Errorf("malformed binding %v accepted", bad)
		}
	}
	// Members/roles error branches.
	for _, role := range []string{"", " roles/viewer", "roles/", "roles/a b", "projects/p/roles", "bogus"} {
		if err := ValidateRole(role); err == nil {
			t.Errorf("invalid role %q accepted", role)
		}
	}
	for _, member := range []string{"", " allUsers", "allUsers:x", "user:noat", "user:@x", "serviceAccount:x@", "group:a b", "domain:", "domain:a@b", "deleted:x", "principal:", "bogus:x"} {
		if err := ValidateMember(member); err == nil {
			t.Errorf("invalid member %q accepted", member)
		}
	}
	// Body parsing error branches.
	for _, body := range []map[string]any{
		{"bindings": "bad"},
		{"bindings": []string{"x"}},
		{"bindings": []any{map[string]any{"role": "", "members": []any{"allUsers"}}}},
		{"version": "bad", "bindings": []any{}},
	} {
		if _, err := ParseBody(body); err == nil {
			t.Errorf("bad body %v accepted", body)
		}
	}
	// Condition validation limits.
	long := strings.Repeat("x", 600)
	badDocs := []Document{
		{Version: 3, Bindings: []Binding{{Role: "roles/viewer", Members: []string{"allUsers"}, Condition: &Condition{Title: long, Expression: "true"}}}},
		{Version: 3, Bindings: []Binding{{Role: "roles/viewer", Members: []string{"allUsers"}, Condition: &Condition{Title: "t", Expression: "true", Description: long}}}},
		{Version: 3, Bindings: []Binding{{Role: "roles/viewer", Members: []string{"allUsers"}, Condition: &Condition{Title: "t", Expression: strings.Repeat("x", 5000)}}}},
		{Version: 1, Bindings: []Binding{{Role: "roles/viewer", Members: []string{"allUsers"}, Condition: &Condition{Title: "t", Expression: "true"}}}},
	}
	for _, d := range badDocs {
		if err := ValidateDocument(d, ValidationOptions{}); err == nil {
			t.Errorf("bad doc accepted: %+v", d)
		}
	}
	if err := ValidateDocument(Document{Version: 1, Bindings: []Binding{{Role: "roles/custom.x", Members: []string{"user:a@b.com"}}}}, ValidationOptions{AllowedRoles: map[string]bool{"roles/custom.x": true}}); err != nil {
		t.Fatalf("allowed role rejected: %v", err)
	}
	if err := ValidateDocument(Document{Version: 1, Bindings: []Binding{{Role: "roles/viewer", Members: []string{"allUsers"}}}}, ValidationOptions{AllowedRoles: map[string]bool{"roles/viewer": false}}); err == nil {
		t.Fatal("disallowed role accepted")
	}
	// AllowedRoles + custom condition validator error.
	if err := ValidateDocument(Document{Version: 3, Bindings: []Binding{{Role: "roles/viewer", Members: []string{"allUsers"}, Condition: &Condition{Title: "t", Expression: "true"}}}}, ValidationOptions{ValidateConditionExpression: func(string) error { return errors.New("bad expr") }}); err == nil {
		t.Fatal("condition validator error accepted")
	}
	// Rendering helpers.
	if m := ToMap(Policy{Version: 1}); len(m["bindings"].([]any)) != 0 {
		t.Fatalf("ToMap nil bindings = %v", m)
	}
	if got := Permissions(map[string]any{"permissions": []any{"a", 1, "b"}}); len(got) != 2 {
		t.Fatalf("Permissions = %v", got)
	}
	_ = IsPublicMember("allAuthenticatedUsers")
}
