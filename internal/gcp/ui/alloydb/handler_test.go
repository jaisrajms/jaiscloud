package alloydbui

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/config"
	"jaiscloud/internal/gcp/provider/alloydb"
	"jaiscloud/internal/store"
)

func testCfg() *config.Config {
	return &config.Config{
		Port:      8080,
		UIPort:    4567,
		Region:    "global",
		AccountID: "test-project",
		ProjectID: "test-project",
		Clock:     clock.RealClock{},
	}
}

func newTestRouter() http.Handler {
	return BuildRouter(alloydb.New(store.NewMemoryResourceStore()), testCfg())
}

func request(t *testing.T, router http.Handler, method, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var reader *bytes.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		reader = bytes.NewReader(raw)
	} else {
		reader = bytes.NewReader(nil)
	}
	req := httptest.NewRequest(method, path, reader)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	return w
}

func decode[T any](t *testing.T, w *httptest.ResponseRecorder) T {
	t.Helper()
	var out T
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode response (%d): %v\n%s", w.Code, err, w.Body.String())
	}
	return out
}

func TestAlloyDBClusterLifecycle(t *testing.T) {
	router := newTestRouter()

	w := request(t, router, http.MethodPost, "/clusters", map[string]any{
		"clusterId":       "prod",
		"location":        "us-central1",
		"displayName":     "Production",
		"clusterType":     "PRIMARY",
		"databaseVersion": "POSTGRES_16",
		"network":         "projects/test-project/global/networks/default",
		"initialUser":     map[string]any{"user": "postgres", "password": "secret"},
		"labels":          map[string]string{"env": "prod"},
	})
	if w.Code != http.StatusCreated {
		t.Fatalf("create status = %d, want 201: %s", w.Code, w.Body.String())
	}
	created := decode[Cluster](t, w)
	if created.ClusterID != "prod" || created.Location != "us-central1" || created.DatabaseVersion != "POSTGRES_16" {
		t.Fatalf("created cluster = %+v", created)
	}
	if created.State != "READY" || created.ClusterType != "PRIMARY" || created.DisplayName != "Production" {
		t.Fatalf("cluster fields = %+v", created)
	}
	if created.Labels["env"] != "prod" {
		t.Fatalf("labels = %v", created.Labels)
	}
	if created.NetworkConfig["network"] != "projects/test-project/global/networks/default" {
		t.Fatalf("networkConfig = %v", created.NetworkConfig)
	}
	if created.Name != "projects/test-project/locations/us-central1/clusters/prod" {
		t.Fatalf("name = %q", created.Name)
	}
	// initialUser is input-only; its password must never be echoed.
	if bytes.Contains(w.Body.Bytes(), []byte("secret")) {
		t.Fatalf("response leaked initialUser password: %s", w.Body.String())
	}

	// A second cluster in another region proves the list aggregates locations.
	if w := request(t, router, http.MethodPost, "/clusters", map[string]any{
		"clusterId": "staging",
		"location":  "europe-west1",
	}); w.Code != http.StatusCreated {
		t.Fatalf("create second cluster: %d %s", w.Code, w.Body.String())
	}

	w = request(t, router, http.MethodGet, "/clusters", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("list status = %d: %s", w.Code, w.Body.String())
	}
	list := decode[ListClustersResponse](t, w)
	if list.Total != 2 || len(list.Clusters) != 2 {
		t.Fatalf("list = %+v", list)
	}
	if list.Clusters[0].Location != "europe-west1" || list.Clusters[1].Location != "us-central1" {
		t.Fatalf("list not sorted by location: %+v", list.Clusters)
	}

	w = request(t, router, http.MethodGet, "/clusters?location=us-central1", nil)
	filtered := decode[ListClustersResponse](t, w)
	if filtered.Total != 1 || filtered.Clusters[0].ClusterID != "prod" {
		t.Fatalf("location filter = %+v", filtered)
	}

	w = request(t, router, http.MethodGet, "/clusters/us-central1/prod", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("get status = %d: %s", w.Code, w.Body.String())
	}
	if got := decode[Cluster](t, w); got.DisplayName != "Production" {
		t.Fatalf("get = %+v", got)
	}

	w = request(t, router, http.MethodPatch, "/clusters/us-central1/prod", map[string]any{
		"displayName": "Production 2",
		"labels":      map[string]string{"env": "prod", "tier": "critical"},
	})
	if w.Code != http.StatusOK {
		t.Fatalf("patch status = %d: %s", w.Code, w.Body.String())
	}
	patched := decode[Cluster](t, w)
	if patched.DisplayName != "Production 2" || patched.Labels["tier"] != "critical" {
		t.Fatalf("patched = %+v", patched)
	}

	w = request(t, router, http.MethodDelete, "/clusters/us-central1/prod", nil)
	if w.Code != http.StatusNoContent {
		t.Fatalf("delete status = %d, want 204: %s", w.Code, w.Body.String())
	}
	w = request(t, router, http.MethodGet, "/clusters/us-central1/prod", nil)
	if w.Code != http.StatusNotFound {
		t.Fatalf("get deleted cluster status = %d, want 404", w.Code)
	}
}

func TestAlloyDBInstanceAndUserFlows(t *testing.T) {
	router := newTestRouter()
	if w := request(t, router, http.MethodPost, "/clusters", map[string]any{
		"clusterId": "db", "location": "us-central1",
		"initialUser": map[string]any{"user": "postgres", "password": "pw"},
	}); w.Code != http.StatusCreated {
		t.Fatalf("seed cluster: %d %s", w.Code, w.Body.String())
	}

	// Instances
	w := request(t, router, http.MethodPost, "/clusters/us-central1/db/instances", map[string]any{
		"instanceId":    "primary",
		"displayName":   "Primary",
		"instanceType":  "PRIMARY",
		"machineConfig": map[string]any{"cpuCount": 2},
		"networkConfig": map[string]any{"enablePublicIp": true},
	})
	if w.Code != http.StatusCreated {
		t.Fatalf("create instance: %d %s", w.Code, w.Body.String())
	}
	inst := decode[Instance](t, w)
	if inst.InstanceID != "primary" || inst.ClusterID != "db" || inst.Location != "us-central1" {
		t.Fatalf("instance identity = %+v", inst)
	}
	if inst.State != "READY" || inst.InstanceType != "PRIMARY" || inst.IPAddress == "" {
		t.Fatalf("instance fields = %+v", inst)
	}
	if inst.PublicIPAddress == "" || inst.AvailabilityType != "REGIONAL" {
		t.Fatalf("instance computed fields = %+v", inst)
	}

	w = request(t, router, http.MethodGet, "/clusters/us-central1/db/instances", nil)
	list := decode[ListInstancesResponse](t, w)
	if list.Total != 1 || list.Instances[0].InstanceID != "primary" {
		t.Fatalf("instances = %+v", list)
	}

	w = request(t, router, http.MethodPatch, "/clusters/us-central1/db/instances/primary", map[string]any{
		"activationPolicy": "NEVER",
		"updateMask":       "activationPolicy",
	})
	if w.Code != http.StatusOK {
		t.Fatalf("patch instance: %d %s", w.Code, w.Body.String())
	}
	if got := decode[Instance](t, w); got.ActivationPolicy != "NEVER" || got.InstanceType != "PRIMARY" {
		t.Fatalf("patched instance = %+v", got)
	}

	// Users: the initial user materialized by the cluster create is listed too.
	w = request(t, router, http.MethodPost, "/clusters/us-central1/db/users", map[string]any{
		"userId":        "app",
		"userType":      "ALLOYDB_BUILT_IN",
		"databaseRoles": []string{"alloydbsuperuser"},
		"password":      "topsecret",
	})
	if w.Code != http.StatusCreated {
		t.Fatalf("create user: %d %s", w.Code, w.Body.String())
	}
	if bytes.Contains(w.Body.Bytes(), []byte("topsecret")) {
		t.Fatalf("response leaked user password: %s", w.Body.String())
	}
	user := decode[User](t, w)
	if user.UserID != "app" || user.UserType != "ALLOYDB_BUILT_IN" || len(user.DatabaseRoles) != 1 {
		t.Fatalf("user = %+v", user)
	}

	w = request(t, router, http.MethodPatch, "/clusters/us-central1/db/users/app", map[string]any{
		"databaseRoles": []string{},
	})
	if w.Code != http.StatusOK {
		t.Fatalf("patch user: %d %s", w.Code, w.Body.String())
	}
	if got := decode[User](t, w); len(got.DatabaseRoles) != 0 {
		t.Fatalf("roles not cleared: %+v", got)
	}

	w = request(t, router, http.MethodGet, "/clusters/us-central1/db/users", nil)
	users := decode[ListUsersResponse](t, w)
	if users.Total != 2 {
		t.Fatalf("users = %+v", users)
	}
	if users.Users[0].UserID != "app" || users.Users[1].UserID != "postgres" {
		t.Fatalf("users not sorted/status = %+v", users.Users)
	}

	if w := request(t, router, http.MethodDelete, "/clusters/us-central1/db/users/app", nil); w.Code != http.StatusNoContent {
		t.Fatalf("delete user: %d %s", w.Code, w.Body.String())
	}
	if w := request(t, router, http.MethodDelete, "/clusters/us-central1/db/instances/primary", nil); w.Code != http.StatusNoContent {
		t.Fatalf("delete instance: %d %s", w.Code, w.Body.String())
	}
	w = request(t, router, http.MethodGet, "/clusters/us-central1/db/instances", nil)
	if got := decode[ListInstancesResponse](t, w); got.Total != 0 {
		t.Fatalf("instances after delete = %+v", got)
	}
}

func TestAlloyDBOperationsAndLocations(t *testing.T) {
	router := newTestRouter()
	request(t, router, http.MethodPost, "/clusters", map[string]any{
		"clusterId": "ops1", "location": "us-central1",
	})
	request(t, router, http.MethodPost, "/clusters", map[string]any{
		"clusterId": "ops2", "location": "europe-west1",
	})

	w := request(t, router, http.MethodGet, "/locations", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("list locations: %d %s", w.Code, w.Body.String())
	}
	locs := decode[ListLocationsResponse](t, w)
	if locs.Total == 0 {
		t.Fatalf("locations = %+v", locs)
	}

	w = request(t, router, http.MethodGet, "/operations", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("list operations: %d %s", w.Code, w.Body.String())
	}
	ops := decode[ListOperationsResponse](t, w)
	if ops.Total != 2 {
		t.Fatalf("operations = %+v", ops)
	}
	for _, op := range ops.Operations {
		if op.Verb == "" || op.Target == "" || !op.Done || op.Location == "" {
			t.Fatalf("operation missing fields: %+v", op)
		}
	}

	w = request(t, router, http.MethodGet, "/operations?location=us-central1", nil)
	filtered := decode[ListOperationsResponse](t, w)
	if filtered.Total != 1 || filtered.Operations[0].Location != "us-central1" {
		t.Fatalf("filtered operations = %+v", filtered)
	}
}

func TestAlloyDBValidationErrors(t *testing.T) {
	router := newTestRouter()

	if w := request(t, router, http.MethodPost, "/clusters", map[string]any{"location": "us-central1"}); w.Code != http.StatusBadRequest {
		t.Fatalf("missing cluster id status = %d, want 400", w.Code)
	}
	if w := request(t, router, http.MethodPost, "/clusters", map[string]any{"clusterId": "x"}); w.Code != http.StatusBadRequest {
		t.Fatalf("missing location status = %d, want 400", w.Code)
	}
	if w := request(t, router, http.MethodPost, "/clusters", map[string]any{}); w.Code != http.StatusBadRequest {
		t.Fatalf("empty body status = %d, want 400", w.Code)
	}
	if w := request(t, router, http.MethodPost, "/clusters", "not-an-object"); w.Code != http.StatusBadRequest {
		t.Fatalf("malformed JSON status = %d, want 400", w.Code)
	}

	request(t, router, http.MethodPost, "/clusters", map[string]any{"clusterId": "c", "location": "us-central1"})
	if w := request(t, router, http.MethodPost, "/clusters/us-central1/c/instances", map[string]any{}); w.Code != http.StatusBadRequest {
		t.Fatalf("missing instance id status = %d, want 400", w.Code)
	}
	if w := request(t, router, http.MethodPost, "/clusters/us-central1/c/users", map[string]any{}); w.Code != http.StatusBadRequest {
		t.Fatalf("missing user id status = %d, want 400", w.Code)
	}
	if w := request(t, router, http.MethodGet, "/clusters/us-central1/missing", nil); w.Code != http.StatusNotFound {
		t.Fatalf("missing cluster status = %d, want 404", w.Code)
	}
	// Duplicate cluster maps the provider's AlreadyExists to 409.
	if w := request(t, router, http.MethodPost, "/clusters", map[string]any{"clusterId": "c", "location": "us-central1"}); w.Code != http.StatusConflict {
		t.Fatalf("duplicate cluster status = %d, want 409", w.Code)
	}
}
