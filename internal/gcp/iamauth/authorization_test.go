package iamauth

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	gcauth "jaiscloud/internal/gcp/auth"
	"jaiscloud/internal/gcp/policy"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func TestAuthorizationServiceDecisionEnvelopes(t *testing.T) {
	ctx := context.Background()
	s := store.NewMemoryResourceStore()
	putPolicy(t, s, "proj", GCSPolicyTypeBucket, "bkt", []any{binding("roles/storage.objectViewer", "allUsers")})
	reg := NewRegistry()
	mode := Mode{Enforcement: true}
	svc := NewAuthorizationService(mode, s, reg, slog.New(slog.NewTextHandler(discard{}, nil)))
	op := Operation{ID: "storage.ObjectsGet", Service: "storage", Action: "ObjectsGet", Permissions: []string{"storage.objects.get"}, ResourceType: "object"}
	res := Resolution{Operation: op, Checks: []Check{{Permission: "storage.objects.get", Resource: GCSObjectResource("proj", "bkt", "obj")}}}
	out := svc.Authorize(ctx, AnonymousPrincipal(), res, "rest")
	if !out.Allowed || out.Error != nil {
		t.Fatalf("allowed decision = %+v", out)
	}
	// denied permission -> 403 PERMISSION_DENIED canonical envelope
	denied := Resolution{Operation: op, Checks: []Check{{Permission: "storage.objects.delete", Resource: GCSObjectResource("proj", "bkt", "obj")}}}
	out = svc.Authorize(ctx, AnonymousPrincipal(), denied, "rest")
	var pe *model.ProviderError
	if out.Allowed || !errors.As(out.Error, &pe) || pe.HTTPStatus != 403 || pe.Status != "PERMISSION_DENIED" {
		t.Fatalf("denied decision = %+v", out)
	}
	if out.Denial == nil || out.Denial.Permission != "storage.objects.delete" || out.Denial.Service != "storage" {
		t.Fatalf("denial = %+v", out.Denial)
	}

	// unmapped operation fails closed FAILED_PRECONDITION
	out = svc.Authorize(ctx, AnonymousPrincipal(), Resolution{Operation: op, Unmapped: true}, "rest")
	if out.Allowed || !errors.As(out.Error, &pe) || pe.Status != "FAILED_PRECONDITION" {
		t.Fatalf("unmapped decision = %+v", out)
	}
	// known-unmapped fails closed with reason
	ku := op
	ku.KnownUnmapped = true
	ku.Reason = "data plane out of scope"
	out = svc.Authorize(ctx, AnonymousPrincipal(), Resolution{Operation: ku}, "rest")
	if out.Allowed || !errors.As(out.Error, &pe) || pe.Status != "FAILED_PRECONDITION" {
		t.Fatalf("known-unmapped decision = %+v", out)
	}
	// no-auth operation allowed without checks
	na := Operation{ID: "oauth.Token", Service: "oauth", Action: "Token", NoAuth: true}
	if out := svc.Authorize(ctx, AnonymousPrincipal(), Resolution{Operation: na}, "rest"); !out.Allowed {
		t.Fatal("no-auth operation denied")
	}
	// malformed stored policy fails closed with permission denied envelope
	putPolicy(t, s, "proj", GCSPolicyTypeBucket, "bad", []any{binding("roles/owner", "bogus:member")})
	out = svc.Authorize(ctx, AnonymousPrincipal(), Resolution{Operation: op, Checks: []Check{{Permission: "storage.objects.get", Resource: GCSObjectResource("proj", "bad", "obj")}}}, "rest")
	if out.Allowed || out.Denial == nil || out.Denial.Reason != "failClosed" || out.Error == nil || out.Error.Status != "PERMISSION_DENIED" {
		t.Fatalf("fail-closed decision = %+v", out)
	}
}

func TestAuthorizationServiceSoftModeAndAuthFailure(t *testing.T) {
	ctx := context.Background()
	s := store.NewMemoryResourceStore()
	svc := NewAuthorizationService(Mode{Enforcement: true, SoftMode: true}, s, NewRegistry(), slog.New(slog.NewTextHandler(discard{}, nil)))
	op := Operation{ID: "storage.ObjectsDelete", Service: "storage", Action: "ObjectsDelete", Permissions: []string{"storage.objects.delete"}, ResourceType: "object"}
	res := Resolution{Operation: op, Checks: []Check{{Permission: "storage.objects.delete", Resource: GCSObjectResource("proj", "bkt", "obj")}}}
	out := svc.Authorize(ctx, AnonymousPrincipal(), res, "rest")
	if !out.Allowed || !out.SoftDenied || out.Denial == nil || out.Error != nil {
		t.Fatalf("soft-mode policy denial = %+v", out)
	}
	// Authentication failures remain hard failures in soft mode.
	pe := svc.LogAuthenticationFailure(ctx, "storage", "ObjectsGet", "rest", "invalid", "bad token")
	if pe == nil || pe.HTTPStatus != 401 || pe.Status != "UNAUTHENTICATED" {
		t.Fatalf("auth failure = %+v", pe)
	}
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }

func TestTestIamPermissionsFiltering(t *testing.T) {
	ctx := context.Background()
	s := store.NewMemoryResourceStore()
	putPolicy(t, s, "proj", GCSPolicyTypeBucket, "bkt", []any{binding("roles/storage.objectViewer", "allUsers")})
	svc := NewAuthorizationService(Mode{Enforcement: true}, s, NewRegistry(), slog.New(slog.NewTextHandler(discard{}, nil)))
	got := svc.TestIamPermissions(ctx, AnonymousPrincipal(), "storage", "TestIamPermissions",
		GCSBucketResource("proj", "bkt"), []string{"storage.objects.get", "storage.objects.delete", "storage.objects.list"})
	if len(got) != 2 || got[0] != "storage.objects.get" || got[1] != "storage.objects.list" {
		t.Fatalf("filtered permissions = %v", got)
	}
	// Default-off policy.TestPermissions still echoes unchanged.
	if echoed := policy.TestPermissions([]string{"storage.objects.get", "storage.objects.delete"}); len(echoed) != 2 {
		t.Fatalf("default-off echo changed: %v", echoed)
	}
}

func TestSeedAdmin(t *testing.T) {
	ctx := context.Background()
	s := store.NewMemoryResourceStore()
	off := NewAuthorizationService(Mode{Enforcement: true}, s, NewRegistry(), slog.New(slog.NewTextHandler(discard{}, nil)))
	if err := off.SeedAdmin(ctx, []string{"proj"}, "sa@proj.iam.gserviceaccount.com"); err != nil {
		t.Fatal(err)
	}
	pol, _, _ := off.Evaluator.loadPolicy(ctx, "proj", ProjectPolicyType, "proj")
	if len(pol.Bindings) != 0 {
		t.Fatal("seed ran while disabled")
	}
	on := NewAuthorizationService(Mode{Enforcement: true, SeedAdmin: true}, s, NewRegistry(), slog.New(slog.NewTextHandler(discard{}, nil)))
	on.ConfigureAdminSeed([]string{"proj", "proj2"}, "sa@proj.iam.gserviceaccount.com")
	if err := on.SeedAdmin(ctx, []string{"proj", "proj2"}, "sa@proj.iam.gserviceaccount.com"); err != nil {
		t.Fatal(err)
	}
	doc, _, err := on.Evaluator.loadPolicy(ctx, "proj", ProjectPolicyType, "proj")
	if err != nil || len(doc.Bindings) != 1 || doc.Bindings[0].Role != "roles/owner" {
		t.Fatalf("seeded policy = %+v err=%v", doc, err)
	}
	// Running again preserves the same policy (no duplicate bindings).
	if err := on.SeedAdmin(ctx, []string{"proj"}, "sa@proj.iam.gserviceaccount.com"); err != nil {
		t.Fatal(err)
	}
	doc, _, _ = on.Evaluator.loadPolicy(ctx, "proj", ProjectPolicyType, "proj")
	if len(doc.Bindings) != 1 {
		t.Fatalf("re-seed changed policy: %+v", doc)
	}
	// Existing user policy is preserved (even an empty or different one).
	putPolicy(t, s, "proj", ProjectPolicyType, "proj", []any{binding("roles/viewer", "allUsers")})
	if err := on.SeedAdmin(ctx, []string{"proj"}, "sa@proj.iam.gserviceaccount.com"); err != nil {
		t.Fatal(err)
	}
	doc, _, _ = on.Evaluator.loadPolicy(ctx, "proj", ProjectPolicyType, "proj")
	if len(doc.Bindings) != 1 || doc.Bindings[0].Role != "roles/viewer" {
		t.Fatalf("seed overwrote existing user policy: %+v", doc)
	}
	// Reset re-seeds missing project deterministically.
	s.Reset(ctx)
	on.Reset(ctx)
	doc, _, err = on.Evaluator.loadPolicy(ctx, "proj", ProjectPolicyType, "proj")
	if err != nil || len(doc.Bindings) != 1 || doc.Bindings[0].Role != "roles/owner" {
		t.Fatalf("reset re-seed = %+v err=%v", doc, err)
	}
}

func TestAuthorizeInternalDelivery(t *testing.T) {
	ctx := context.Background()
	s := store.NewMemoryResourceStore()
	putPolicy(t, s, "proj", GCSPolicyTypeBucket, "bkt", []any{binding("roles/storage.objectCreator", "serviceAccount:svc@proj.iam.gserviceaccount.com")})
	// default-off is a no-op
	off := NewAuthorizationService(Mode{}, s, NewRegistry(), slog.New(slog.NewTextHandler(discard{}, nil)))
	if pe := off.AuthorizeInternalDelivery(ctx, InternalDeliveryRequest{ServicePrincipal: "svc@proj.iam.gserviceaccount.com", Project: "proj", Service: "storage", Action: "ObjectsInsert",
		Checks: []Check{{Permission: "storage.objects.create", Resource: GCSObjectResource("proj", "bkt", "o")}}}); pe != nil {
		t.Fatalf("default-off internal delivery denied: %+v", pe)
	}
	on := NewAuthorizationService(Mode{Enforcement: true}, s, NewRegistry(), slog.New(slog.NewTextHandler(discard{}, nil)))
	if pe := on.AuthorizeInternalDelivery(ctx, InternalDeliveryRequest{ServicePrincipal: "svc@proj.iam.gserviceaccount.com", Project: "proj", Service: "storage", Action: "ObjectsInsert",
		Checks: []Check{{Permission: "storage.objects.create", Resource: GCSObjectResource("proj", "bkt", "o")}}}); pe != nil {
		t.Fatalf("allowed internal delivery denied: %+v", pe)
	}
	if pe := on.AuthorizeInternalDelivery(ctx, InternalDeliveryRequest{ServicePrincipal: "svc@proj.iam.gserviceaccount.com", Project: "proj", Service: "storage", Action: "ObjectsDelete",
		Checks: []Check{{Permission: "storage.objects.delete", Resource: GCSObjectResource("proj", "bkt", "o")}}}); pe == nil || pe.Status != "PERMISSION_DENIED" {
		t.Fatalf("denied internal delivery = %+v", pe)
	}
	if pe := on.AuthorizeInternalDelivery(ctx, InternalDeliveryRequest{Project: "proj", Service: "storage", Action: "X", Checks: []Check{{Permission: "storage.objects.create", Resource: GCSBucketResource("proj", "bkt")}}}); pe == nil {
		t.Fatal("missing internal service principal accepted")
	}
	// A wire request cannot smuggle a service principal through a header.
	req := httptest.NewRequest("GET", "/storage/v1/b/bkt/o/o", nil)
	req.Header.Set("X-Jaiscloud-Service-Principal", "svc@proj.iam.gserviceaccount.com")
	req.Header.Set("X-Jaiscloud-Internal-Origin", "true")
	nr := &model.NormalizedRequest{Service: "storage", Action: "ObjectsDelete", Params: map[string]any{"bucket": "bkt", "object": "o"}}
	if pe := attachRESTAuthorizer(t, s, on).AuthorizeRequest(req, nil, nr); pe == nil || pe.Status != "PERMISSION_DENIED" {
		t.Fatalf("forged internal headers = %+v, want PermissionDenied", pe)
	}
	_ = http.MethodGet
}

func attachRESTAuthorizer(t *testing.T, res store.ResourceStore, svc *AuthorizationService) *RESTServerAuthorizer {
	t.Helper()
	reg := NewRegistry()
	reg.Register(newStorageAdapter())
	v := gcauth.NewVerifier(res, "proj", "sa@proj.iam.gserviceaccount.com")
	_ = v
	return NewRESTServerAuthorizer(RESTOptions{Service: svc, Registry: reg, Mode: svc.Mode, Env: &AdapterEnv{Resources: res, BucketMetadata: nil, DefaultProject: "proj"}})
}
