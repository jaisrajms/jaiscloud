package iamauth

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	gcauth "jaiscloud/internal/gcp/auth"
	"jaiscloud/internal/gcp/downscope"
	"jaiscloud/internal/gcp/policy"
	gcsstore "jaiscloud/internal/gcp/store/gcs"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func storageTestEnv(t *testing.T) (*RESTServerAuthorizer, *store.MemoryResourceStore, *gcsstore.MemoryObjectStore) {
	t.Helper()
	res := store.NewMemoryResourceStore()
	objects := gcsstore.NewMemoryObjectStore()
	if err := objects.CreateBucket(context.Background(), "proj", "bkt", map[string]any{"name": "bkt"}); err != nil {
		t.Fatal(err)
	}
	reg := NewRegistry()
	env := &AdapterEnv{Resources: res, BucketMetadata: objects, DefaultProject: "proj"}
	RegisterDefaultAdapters(reg, env)
	mode := Mode{Enforcement: true}
	svc := NewAuthorizationService(mode, res, reg, nil)
	verifier := gcauth.NewVerifier(res, "proj", "sa@proj.iam.gserviceaccount.com")
	a := NewRESTServerAuthorizer(RESTOptions{Service: svc, Registry: reg, Verifier: verifier, Mode: mode, Env: env, DefaultProject: "proj"})
	return a, res, objects
}

func authorizeStorage(t *testing.T, a *RESTServerAuthorizer, method, action string, params map[string]any, token string) *model.ProviderError {
	t.Helper()
	req := httptest.NewRequest(method, "/storage/v1/b/bkt/o/o", nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	nr := &model.NormalizedRequest{Service: "storage", Action: action, Params: params}
	return a.AuthorizeRequest(req, nil, nr)
}

func TestStorageRESTAuthorizationAndInheritance(t *testing.T) {
	a, res, _ := storageTestEnv(t)
	sa := Principal{Kind: PrincipalServiceAccount, Email: "sa@proj.iam.gserviceaccount.com", Authenticated: true, Validated: true}
	seedPolicyDoc(t, res, "proj", ProjectPolicyType, "proj", []any{binding("roles/viewer", "serviceAccount:sa@proj.iam.gserviceaccount.com")})
	bucketParams := map[string]any{"bucket": "bkt"}
	objParams := map[string]any{"bucket": "bkt", "object": "o"}
	token := gcauth.MintAccessToken("sa@proj.iam.gserviceaccount.com", "proj")

	if pe := authorizeStorage(t, a, http.MethodGet, "ObjectsGet", objParams, token); pe != nil {
		t.Fatalf("project-inherited object get denied: %+v", pe)
	}
	if pe := authorizeStorage(t, a, http.MethodDelete, "ObjectsDelete", objParams, token); pe == nil || pe.HTTPStatus != 403 || pe.Status != "PERMISSION_DENIED" {
		t.Fatalf("ungranted object delete = %+v, want 403", pe)
	}
	if pe := authorizeStorage(t, a, http.MethodGet, "BucketsGet", bucketParams, token); pe != nil {
		t.Fatalf("bucket get via project viewer denied: %+v", pe)
	}
	// Bucket policy grants sa object delete on bkt only.
	seedPolicyDoc(t, res, "proj", GCSPolicyTypeBucket, "bkt", []any{binding("roles/storage.objectAdmin", "serviceAccount:sa@proj.iam.gserviceaccount.com")})
	if pe := authorizeStorage(t, a, http.MethodDelete, "ObjectsDelete", objParams, token); pe != nil {
		t.Fatalf("bucket policy object admin denied: %+v", pe)
	}
	// Sibling bucket lacks policy; project viewer still only grants get.
	_ = res
	if pe := authorizeStorage(t, a, http.MethodDelete, "ObjectsDelete", map[string]any{"bucket": "other", "object": "o"}, token); pe == nil || pe.HTTPStatus != 403 {
		t.Fatalf("sibling bucket delete = %+v, want deny/fail-closed", pe)
	}
	// Anonymous public read allowed by allUsers; delete denied.
	seedPolicyDoc(t, res, "proj", GCSPolicyTypeObject, "bkt/o", []any{binding("roles/storage.objectViewer", "allUsers")})
	if pe := authorizeStorage(t, a, http.MethodGet, "ObjectsGetMedia", objParams, ""); pe != nil {
		t.Fatalf("anonymous public get denied: %+v", pe)
	}
	if pe := authorizeStorage(t, a, http.MethodDelete, "ObjectsDelete", objParams, ""); pe == nil || pe.HTTPStatus != 403 {
		t.Fatalf("anonymous delete = %+v, want deny", pe)
	}
	// Missing bucket metadata fails closed.
	if pe := authorizeStorage(t, a, http.MethodGet, "ObjectsGet", map[string]any{"bucket": "ghost", "object": "o"}, token); pe == nil || pe.HTTPStatus != 403 {
		t.Fatalf("missing bucket metadata = %+v, want fail closed", pe)
	}
	_ = sa
}

func TestStorageRESTCABOrdering(t *testing.T) {
	a, res, _ := storageTestEnv(t)
	// Bucket policy allows sa object viewer; CAB restricts to prefix allowed/.
	seedPolicyDoc(t, res, "proj", ProjectPolicyType, "proj", []any{binding("roles/owner", "serviceAccount:sa@proj.iam.gserviceaccount.com")})
	seedPolicyDoc(t, res, "proj", GCSPolicyTypeBucket, "bkt", []any{binding("roles/storage.objectAdmin", "serviceAccount:sa@proj.iam.gserviceaccount.com")})
	options := `{"accessBoundary":{"accessBoundaryRules":[{"availableResource":"//storage.googleapis.com/projects/_/buckets/bkt","availablePermissions":["inRole:roles/storage.objectViewer"],"availabilityCondition":{"expression":"resource.name.startsWith('projects/_/buckets/bkt/objects/allowed/')"}}]}}`
	rules, err := downscope.ParseOptions(options)
	if err != nil {
		t.Fatal(err)
	}
	token := gcauth.MintDownscopedToken("sa@proj.iam.gserviceaccount.com", "proj", rules)
	if pe := authorizeStorage(t, a, http.MethodGet, "ObjectsGet", map[string]any{"bucket": "bkt", "object": "allowed/file"}, token); pe != nil {
		t.Fatalf("CAB-allowed read denied: %+v", pe)
	}
	// CAB excludes the object even though IAM allows delete.
	if pe := authorizeStorage(t, a, http.MethodGet, "ObjectsGet", map[string]any{"bucket": "bkt", "object": "denied/file"}, token); pe == nil || pe.HTTPStatus != 403 {
		t.Fatalf("CAB excluded read = %+v, want 403", pe)
	}
	if pe := authorizeStorage(t, a, http.MethodDelete, "ObjectsDelete", map[string]any{"bucket": "bkt", "object": "allowed/file"}, token); pe == nil || pe.HTTPStatus != 403 {
		t.Fatalf("CAB excluded delete = %+v, want 403", pe)
	}
	// IAM still denies when CAB would allow: remove bucket/project grants.
	seedPolicyDoc(t, res, "proj", ProjectPolicyType, "proj", []any{})
	seedPolicyDoc(t, res, "proj", GCSPolicyTypeBucket, "bkt", []any{})
	if pe := authorizeStorage(t, a, http.MethodGet, "ObjectsGet", map[string]any{"bucket": "bkt", "object": "allowed/file"}, token); pe == nil || pe.HTTPStatus != 403 {
		t.Fatalf("IAM deny with CAB allow = %+v, want 403", pe)
	}
}

func TestStorageMultiResourceResolutions(t *testing.T) {
	env := &AdapterEnv{}
	_ = env
	res := store.NewMemoryResourceStore()
	objects := gcsstore.NewMemoryObjectStore()
	_ = objects.CreateBucket(context.Background(), "proj", "src", nil)
	_ = objects.CreateBucket(context.Background(), "proj", "dst", nil)
	env = &AdapterEnv{Resources: res, BucketMetadata: objects, DefaultProject: "proj"}
	reg := NewRegistry()
	reg.Register(newStorageAdapter())
	adapter, _ := reg.Adapter("storage")
	resolver := adapter.(RESTResolver)
	nr := &model.NormalizedRequest{Service: "storage", Action: "ObjectsMove", Params: map[string]any{
		"sourceBucket": "src", "sourceObject": "a", "destinationBucket": "dst", "destinationObject": "b",
	}}
	r, err := resolver.ResolveREST(context.Background(), env, nr)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Checks) != 3 {
		t.Fatalf("move checks = %+v, want 3", r.Checks)
	}
	compose := &model.NormalizedRequest{Service: "storage", Action: "ObjectsCompose", Params: map[string]any{
		"bucket": "dst", "object": "out", "body": map[string]any{"sourceObjects": []any{map[string]any{"name": "a"}, map[string]any{"name": "b"}}},
	}}
	r, err = resolver.ResolveREST(context.Background(), env, compose)
	if err != nil || len(r.Checks) != 3 {
		t.Fatalf("compose resolution = %+v err=%v", r.Checks, err)
	}
}

func seedPolicyDoc(t *testing.T, res *store.MemoryResourceStore, account, typ, id string, bindings []any) {
	t.Helper()
	raw, _ := json.Marshal(policy.Policy{Version: 1, Etag: "e", Bindings: bindings})
	if err := res.Upsert(context.Background(), account, store.GlobalRegion, store.ResourceEntry{Type: typ, ID: id, Data: raw}); err != nil {
		t.Fatal(err)
	}
}

func TestStorageRESTTestPermissionsResolutionAndFiltering(t *testing.T) {
	a, res, objects := storageTestEnv(t)
	if err := objects.PutObjectMeta(context.Background(), "bkt", "obj", gcsstore.ObjectMeta{
		Bucket: "bkt", Name: "obj", Generation: "1", Metageneration: "1", StorageClass: "STANDARD",
	}); err != nil {
		t.Fatal(err)
	}
	adapter, ok := a.registry.Adapter("storage")
	if !ok {
		t.Fatal("storage adapter not registered")
	}
	resolver, ok := adapter.(RESTResolver)
	if !ok {
		t.Fatal("storage adapter does not implement RESTResolver")
	}
	env := &AdapterEnv{Resources: res, BucketMetadata: objects, DefaultProject: "proj"}

	bucketRes, err := resolver.ResolveREST(context.Background(), env, &model.NormalizedRequest{
		Service: "storage", Action: "BucketsTestIamPermissions", Params: map[string]any{"bucket": "bkt"},
	})
	if err != nil || !bucketRes.Operation.FilterPermissions || len(bucketRes.Checks) != 1 || bucketRes.Checks[0].Resource.Type != "bucket" {
		t.Fatalf("bucket testPermissions resolution = %+v err=%v", bucketRes, err)
	}
	objRes, err := resolver.ResolveREST(context.Background(), env, &model.NormalizedRequest{
		Service: "storage", Action: "ObjectsTestIamPermissions", Params: map[string]any{"bucket": "bkt", "object": "obj"},
	})
	if err != nil || !objRes.Operation.FilterPermissions || len(objRes.Checks) != 1 || objRes.Checks[0].Resource.Type != "object" {
		t.Fatalf("object testPermissions resolution = %+v err=%v", objRes, err)
	}
	// Absent resource probes still resolve so the provider can answer [].
	missing, err := resolver.ResolveREST(context.Background(), env, &model.NormalizedRequest{
		Service: "storage", Action: "BucketsTestIamPermissions", Params: map[string]any{"bucket": "ghost"},
	})
	if err != nil || !missing.Operation.FilterPermissions {
		t.Fatalf("missing bucket testPermissions resolution = %+v err=%v", missing, err)
	}

	// Enforcement filters requested permissions on the resolved resource and
	// honors project inheritance, matching the gRPC TestIamPermissions path.
	seedPolicyDoc(t, res, "proj", GCSPolicyTypeBucket, "bkt", []any{binding("roles/storage.legacyBucketReader", "serviceAccount:sa@proj.iam.gserviceaccount.com")})
	svc := NewAuthorizationService(Mode{Enforcement: true}, res, NewRegistry(), nil)
	principal := Principal{Kind: PrincipalServiceAccount, Email: "sa@proj.iam.gserviceaccount.com", Authenticated: true}
	got := svc.TestIamPermissions(context.Background(), principal, "storage", "testIamPermissions", bucketRes.Checks[0].Resource,
		[]string{"storage.buckets.get", "storage.buckets.delete", "storage.objects.list"})
	if len(got) != 2 || got[0] != "storage.buckets.get" || got[1] != "storage.objects.list" {
		t.Fatalf("filtered bucket permissions = %v, want get+list", got)
	}
}
