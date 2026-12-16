package iamauth

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"jaiscloud/internal/gcp/policy"
	"jaiscloud/internal/store"
)

func putPolicy(t *testing.T, s *store.MemoryResourceStore, account, typ, id string, bindings []any) {
	t.Helper()
	version := 1
	for _, b := range bindings {
		if m, ok := b.(map[string]any); ok {
			if _, has := m["condition"]; has {
				version = 3
			}
		}
	}
	raw, _ := json.Marshal(policy.Policy{Version: version, Etag: "e", Bindings: bindings})
	if err := s.Upsert(context.Background(), account, store.GlobalRegion, store.ResourceEntry{Type: typ, ID: id, Data: raw}); err != nil {
		t.Fatal(err)
	}
}

func binding(role string, members ...string) map[string]any {
	ms := make([]any, len(members))
	for i, m := range members {
		ms[i] = m
	}
	return map[string]any{"role": role, "members": ms}
}

func condBinding(role, expr string, members ...string) map[string]any {
	b := binding(role, members...)
	b["condition"] = map[string]any{"title": "t", "expression": expr}
	return b
}

func TestEvaluatorAllowDenyAndInheritance(t *testing.T) {
	ctx := context.Background()
	s := store.NewMemoryResourceStore()
	ev := NewEvaluator(s)
	ev.Now = func() time.Time { return time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC) }
	sa := Principal{Kind: PrincipalServiceAccount, Email: "sa@proj.iam.gserviceaccount.com", Project: "proj", Authenticated: true, Validated: true}
	other := Principal{Kind: PrincipalServiceAccount, Email: "other@proj.iam.gserviceaccount.com", Project: "proj", Authenticated: true, Validated: true}

	putPolicy(t, s, "proj", ProjectPolicyType, "proj", []any{
		binding("roles/storage.objectViewer", "serviceAccount:sa@proj.iam.gserviceaccount.com"),
		binding("roles/storage.objectViewer", "serviceAccount:other@proj.iam.gserviceaccount.com"),
	})
	obj := GCSObjectResource("proj", "bkt", "obj")
	if ok, err := ev.Allowed(ctx, sa, "storage.objects.get", obj); err != nil || !ok {
		t.Fatalf("project inheritance allow = (%v,%v), want true", ok, err)
	}
	if ok, err := ev.Allowed(ctx, sa, "storage.objects.delete", obj); err != nil || ok {
		t.Fatalf("ungranted sibling permission = (%v,%v), want false", ok, err)
	}
	if ok, err := ev.Allowed(ctx, other, "storage.objects.get", obj); err != nil || !ok {
		t.Fatalf("other principal via project policy = (%v,%v), want true", ok, err)
	}
	if ok, _ := ev.Allowed(ctx, other, "storage.objects.delete", obj); ok {
		t.Fatal("ungranted delete allowed")
	}

	// Bucket policy grants one object permission but not another; project policy
	// still applies additively.
	putPolicy(t, s, "proj", GCSPolicyTypeBucket, "bkt", []any{
		binding("roles/storage.objectAdmin", "serviceAccount:sa@proj.iam.gserviceaccount.com"),
	})
	if ok, err := ev.Allowed(ctx, sa, "storage.objects.delete", obj); err != nil || !ok {
		t.Fatalf("bucket policy allow = (%v,%v), want true", ok, err)
	}
	if ok, _ := ev.Allowed(ctx, sa, "storage.objects.delete", GCSObjectResource("proj2", "bkt", "obj")); ok {
		t.Fatal("cross-project resource allowed via proj policy")
	}
	// Sibling bucket isolation
	if ok, _ := ev.Allowed(ctx, sa, "storage.objects.delete", GCSObjectResource("proj", "bkt2", "obj")); ok {
		t.Fatal("sibling bucket inherited bucket policy from bkt")
	}
	// Object policy overrides/adds on exact object only.
	putPolicy(t, s, "proj", GCSPolicyTypeObject, "bkt/obj", []any{
		binding("roles/storage.objectAdmin", "serviceAccount:other@proj.iam.gserviceaccount.com"),
	})
	if ok, err := ev.Allowed(ctx, other, "storage.objects.delete", obj); err != nil || !ok {
		t.Fatalf("object policy allow = (%v,%v)", ok, err)
	}
	if ok, _ := ev.Allowed(ctx, other, "storage.objects.delete", GCSObjectResource("proj", "bkt", "other")); ok {
		t.Fatal("object policy leaked to sibling object")
	}
}

func TestEvaluatorMembersAndAnonymous(t *testing.T) {
	ctx := context.Background()
	s := store.NewMemoryResourceStore()
	ev := NewEvaluator(s)
	obj := GCSObjectResource("proj", "bkt", "obj")
	putPolicy(t, s, "proj", GCSPolicyTypeBucket, "bkt", []any{
		binding("roles/storage.objectViewer", "allUsers"),
		binding("roles/storage.objectAdmin", "allAuthenticatedUsers"),
		binding("roles/storage.objectAdmin", "serviceAccount:sa@proj.iam.gserviceaccount.com"),
		binding("roles/custom.unknown", "serviceAccount:sa@proj.iam.gserviceaccount.com"),
	})
	anon := AnonymousPrincipal()
	if ok, err := ev.Allowed(ctx, anon, "storage.objects.get", obj); err != nil || !ok {
		t.Fatalf("anonymous allUsers read = (%v,%v)", ok, err)
	}
	if ok, _ := ev.Allowed(ctx, anon, "storage.objects.delete", obj); ok {
		t.Fatal("anonymous delete granted")
	}
	authUser := Principal{Kind: PrincipalUser, Email: "u@example.com", Authenticated: true}
	if ok, err := ev.Allowed(ctx, authUser, "storage.objects.delete", obj); err != nil || !ok {
		t.Fatalf("authenticated allAuthenticatedUsers = (%v,%v)", ok, err)
	}
	// user: member is unsupported and non-matching, even for a matching email.
	putPolicy(t, s, "proj", GCSPolicyTypeBucket, "ubkt", []any{
		binding("roles/storage.objectAdmin", "user:u@example.com"),
		binding("roles/storage.objectAdmin", "group:g@example.com"),
		binding("roles/storage.objectAdmin", "domain:example.com"),
		binding("roles/storage.objectAdmin", "principal://x/y"),
	})
	if ok, _ := ev.Allowed(ctx, authUser, "storage.objects.create", GCSObjectResource("proj", "ubkt", "obj")); ok {
		t.Fatal("unsupported member type matched")
	}
	// Unknown/custom role grants nothing, and does not block known grants.
	sa := Principal{Kind: PrincipalServiceAccount, Email: "sa@proj.iam.gserviceaccount.com", Authenticated: true}
	if ok, err := ev.Allowed(ctx, sa, "storage.objects.delete", obj); err != nil || !ok {
		t.Fatalf("known grant blocked by unknown role binding = (%v,%v)", ok, err)
	}
	if ok, _ := ev.Allowed(ctx, sa, "storage.buckets.update", GCSBucketResource("proj", "bkt")); ok {
		t.Fatal("unknown role granted permission")
	}
}

func TestEvaluatorConditions(t *testing.T) {
	ctx := context.Background()
	s := store.NewMemoryResourceStore()
	ev := NewEvaluator(s)
	ev.Now = func() time.Time { return time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC) }
	sa := Principal{Kind: PrincipalServiceAccount, Email: "sa@proj.iam.gserviceaccount.com", Authenticated: true}
	bucket := GCSBucketResource("proj", "bkt")
	putPolicy(t, s, "proj", GCSPolicyTypeBucket, "bkt", []any{
		condBinding("roles/storage.objectViewer", `request.time < timestamp("2027-01-01T00:00:00Z") && resource.name.startsWith("projects/_/buckets/bkt")`, "serviceAccount:sa@proj.iam.gserviceaccount.com"),
		condBinding("roles/storage.objectAdmin", `request.time < timestamp("2020-01-01T00:00:00Z")`, "serviceAccount:sa@proj.iam.gserviceaccount.com"),
	})
	if ok, err := ev.Allowed(ctx, sa, "storage.objects.get", bucket); err != nil || !ok {
		t.Fatalf("true condition denied: %v %v", ok, err)
	}
	if ok, _ := ev.Allowed(ctx, sa, "storage.objects.delete", bucket); ok {
		t.Fatal("false time condition granted")
	}
}

func TestEvaluatorFailClosed(t *testing.T) {
	ctx := context.Background()
	s := store.NewMemoryResourceStore()
	ev := NewEvaluator(s)
	sa := Principal{Kind: PrincipalServiceAccount, Email: "sa@proj.iam.gserviceaccount.com", Authenticated: true}
	obj := GCSObjectResource("proj", "bkt", "obj")
	// Missing owning project -> fail closed for non-project resource.
	bad := obj
	bad.Project = ""
	bad.Account = ""
	if ok, err := ev.Allowed(ctx, sa, "storage.objects.get", bad); err == nil || ok {
		t.Fatalf("missing project = (%v,%v), want error", ok, err)
	}
	// Malformed stored policy -> fail closed even if another policy would allow.
	putPolicy(t, s, "proj", ProjectPolicyType, "proj", []any{binding("roles/owner", "serviceAccount:sa@proj.iam.gserviceaccount.com")})
	if err := s.Upsert(ctx, "proj", store.GlobalRegion, store.ResourceEntry{Type: GCSPolicyTypeBucket, ID: "bkt", Data: []byte("{bad JSON")}); err != nil {
		t.Fatal(err)
	}
	if ok, err := ev.Allowed(ctx, sa, "storage.objects.get", obj); err == nil || ok {
		t.Fatalf("malformed stored policy = (%v,%v), want fail closed", ok, err)
	}
	// Malformed member in stored policy -> fail closed.
	putPolicy(t, s, "proj", GCSPolicyTypeBucket, "bkt", []any{binding("roles/owner", "bogus:member")})
	if ok, err := ev.Allowed(ctx, sa, "storage.objects.get", obj); err == nil || ok {
		t.Fatalf("invalid stored binding = (%v,%v), want fail closed", ok, err)
	}
	// Authorize multi-check denies if any check fails.
	putPolicy(t, s, "proj", ProjectPolicyType, "proj", []any{})
	putPolicy(t, s, "proj", GCSPolicyTypeBucket, "bkt", []any{binding("roles/storage.objectViewer", "allUsers")})
	d := ev.Authorize(ctx, sa, []Check{
		{Permission: "storage.objects.get", Resource: obj},
		{Permission: "storage.objects.delete", Resource: obj},
	})
	if d.Allowed || d.FailedCheck == nil || d.FailedCheck.Permission != "storage.objects.delete" {
		t.Fatalf("multi-check decision = %+v", d)
	}
}

type fakeBuckets map[string]map[string]any

func (f fakeBuckets) GetBucket(_ context.Context, name string) (map[string]any, error) {
	m, ok := f[name]
	if !ok {
		return nil, errors.New("not found")
	}
	return m, nil
}

func TestResolveGCSBucketProject(t *testing.T) {
	ctx := context.Background()
	f := fakeBuckets{"bkt": {"projectId": "proj"}, "corrupt": {"projectId": 12}, "empty": {}}
	if p, err := ResolveGCSBucketProject(ctx, f, "bkt"); err != nil || p != "proj" {
		t.Fatalf("resolve = (%q,%v)", p, err)
	}
	for _, b := range []string{"missing", "corrupt", "empty"} {
		if _, err := ResolveGCSBucketProject(ctx, f, b); err == nil {
			t.Errorf("bucket %q resolved without valid projectId", b)
		}
	}
	if _, err := ResolveGCSBucketProject(ctx, nil, "bkt"); err == nil {
		t.Fatal("nil bucket store accepted")
	}
}

func TestFilterPermissions(t *testing.T) {
	ctx := context.Background()
	s := store.NewMemoryResourceStore()
	ev := NewEvaluator(s)
	putPolicy(t, s, "proj", GCSPolicyTypeBucket, "bkt", []any{binding("roles/storage.objectViewer", "allUsers")})
	got := ev.FilterPermissions(ctx, AnonymousPrincipal(), GCSBucketResource("proj", "bkt"),
		[]string{"storage.objects.get", "storage.objects.delete", "storage.objects.list"})
	if len(got) != 2 || got[0] != "storage.objects.get" || got[1] != "storage.objects.list" {
		t.Fatalf("FilterPermissions = %v", got)
	}
}

func TestConditionResourceAttributesUseCanonicalValues(t *testing.T) {
	ctx := context.Background()
	s := store.NewMemoryResourceStore()
	putPolicy(t, s, "proj", GCSPolicyTypeBucket, "bkt", []any{
		condBinding("roles/storage.objectViewer",
			`resource.service == "storage.googleapis.com" && resource.type == "storage.googleapis.com/Bucket" && resource.name.endsWith("/buckets/bkt")`,
			"serviceAccount:sa@proj.iam.gserviceaccount.com"),
		condBinding("roles/storage.objectViewer",
			`resource.service == "storage" || resource.type == "bucket"`,
			"serviceAccount:other@proj.iam.gserviceaccount.com"),
	})
	ev := NewEvaluator(s)
	principal := Principal{Kind: PrincipalServiceAccount, Email: "sa@proj.iam.gserviceaccount.com", Project: "proj", Authenticated: true}
	resource := GCSBucketResource("proj", "bkt")
	allowed, err := ev.PolicyAllows(ctx, principal, "storage.objects.get", resource)
	if err != nil || !allowed {
		t.Fatalf("canonical condition not honored: allowed=%v err=%v", allowed, err)
	}
	// The short adapter aliases are not IAM Conditions values and must not match.
	other := Principal{Kind: PrincipalServiceAccount, Email: "other@proj.iam.gserviceaccount.com", Project: "proj", Authenticated: true}
	allowed, err = ev.PolicyAllows(ctx, other, "storage.objects.get", resource)
	if err != nil {
		t.Fatal(err)
	}
	if allowed {
		t.Fatal("short alias condition matched")
	}
}
