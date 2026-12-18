package cloudsqlui

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/config"
	"jaiscloud/internal/gcp/provider/cloudsql"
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
	return BuildRouter(cloudsql.New(store.NewMemoryResourceStore()), testCfg())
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

func TestCloudSQLInstanceLifecycle(t *testing.T) {
	router := newTestRouter()

	w := request(t, router, http.MethodPost, "/instances", map[string]any{
		"name":            "db-1",
		"region":          "us-central1",
		"databaseVersion": "POSTGRES_15",
		"rootPassword":    "secret",
		"settings": map[string]any{
			"tier":             "db-f1-micro",
			"dataDiskSizeGb":   "20",
			"availabilityType": "ZONAL",
		},
	})
	if w.Code != http.StatusCreated {
		t.Fatalf("create status = %d, want 201: %s", w.Code, w.Body.String())
	}
	created := decode[Instance](t, w)
	if created.Name != "db-1" || created.Region != "us-central1" || created.DatabaseVersion != "POSTGRES_15" {
		t.Fatalf("created instance = %+v", created)
	}
	if created.Tier != "db-f1-micro" || created.DataDiskSizeGb != "20" || created.AvailabilityType != "ZONAL" {
		t.Fatalf("settings not flattened: %+v", created)
	}
	if created.ConnectionName != "test-project:us-central1:db-1" {
		t.Fatalf("connectionName = %q", created.ConnectionName)
	}
	if created.State != "RUNNABLE" || len(created.IPAddresses) == 0 {
		t.Fatalf("missing state/ip: %+v", created)
	}

	w = request(t, router, http.MethodGet, "/instances", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("list status = %d: %s", w.Code, w.Body.String())
	}
	list := decode[ListInstancesResponse](t, w)
	if list.Total != 1 || len(list.Instances) != 1 || list.Instances[0].Name != "db-1" {
		t.Fatalf("list = %+v", list)
	}

	w = request(t, router, http.MethodPatch, "/instances/db-1", map[string]any{
		"settings": map[string]any{"tier": "db-n1-standard-1"},
	})
	if w.Code != http.StatusOK {
		t.Fatalf("patch status = %d: %s", w.Code, w.Body.String())
	}
	patched := decode[Instance](t, w)
	if patched.Tier != "db-n1-standard-1" || patched.DataDiskSizeGb != "20" {
		t.Fatalf("patch did not merge settings: %+v", patched)
	}

	w = request(t, router, http.MethodPost, "/instances/db-1/restart", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("restart status = %d: %s", w.Code, w.Body.String())
	}

	w = request(t, router, http.MethodDelete, "/instances/db-1", nil)
	if w.Code != http.StatusNoContent {
		t.Fatalf("delete status = %d, want 204: %s", w.Code, w.Body.String())
	}
	w = request(t, router, http.MethodGet, "/instances/db-1", nil)
	if w.Code != http.StatusNotFound {
		t.Fatalf("get deleted instance status = %d, want 404", w.Code)
	}
}

func TestCloudSQLDatabaseUserSslCertFlows(t *testing.T) {
	router := newTestRouter()
	if w := request(t, router, http.MethodPost, "/instances", map[string]any{"name": "db-2"}); w.Code != http.StatusCreated {
		t.Fatalf("seed instance: %d %s", w.Code, w.Body.String())
	}

	// Databases
	w := request(t, router, http.MethodPost, "/instances/db-2/databases", map[string]any{
		"name": "app", "charset": "UTF8", "collation": "en_US.UTF8",
	})
	if w.Code != http.StatusCreated {
		t.Fatalf("create database: %d %s", w.Code, w.Body.String())
	}
	w = request(t, router, http.MethodPatch, "/instances/db-2/databases/app", map[string]any{
		"charset": "UTF8MB4",
	})
	if w.Code != http.StatusOK {
		t.Fatalf("patch database: %d %s", w.Code, w.Body.String())
	}
	w = request(t, router, http.MethodGet, "/instances/db-2/databases", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("list databases: %d %s", w.Code, w.Body.String())
	}
	dbs := decode[ListDatabasesResponse](t, w)
	if dbs.Total != 1 || dbs.Databases[0].Charset != "UTF8MB4" {
		t.Fatalf("databases = %+v", dbs)
	}
	if w := request(t, router, http.MethodDelete, "/instances/db-2/databases/app", nil); w.Code != http.StatusNoContent {
		t.Fatalf("delete database: %d %s", w.Code, w.Body.String())
	}

	// Users
	w = request(t, router, http.MethodPost, "/instances/db-2/users", map[string]any{
		"name": "appuser", "host": "%", "password": "secret", "type": "BUILT_IN",
	})
	if w.Code != http.StatusCreated {
		t.Fatalf("create user: %d %s", w.Code, w.Body.String())
	}
	w = request(t, router, http.MethodPut, "/instances/db-2/users/appuser?host=%25", map[string]any{
		"type": "CLOUD_IAM_USER",
	})
	if w.Code != http.StatusOK {
		t.Fatalf("update user: %d %s", w.Code, w.Body.String())
	}
	w = request(t, router, http.MethodGet, "/instances/db-2/users", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("list users: %d %s", w.Code, w.Body.String())
	}
	users := decode[ListUsersResponse](t, w)
	if users.Total != 1 || users.Users[0].Name != "appuser" || users.Users[0].Type != "CLOUD_IAM_USER" {
		t.Fatalf("users = %+v", users)
	}
	if w := request(t, router, http.MethodDelete, "/instances/db-2/users/appuser?host=%25", nil); w.Code != http.StatusNoContent {
		t.Fatalf("delete user: %d %s", w.Code, w.Body.String())
	}

	// SSL certs: private key only on create, list omits it.
	w = request(t, router, http.MethodPost, "/instances/db-2/sslCerts", map[string]any{"commonName": "console-client"})
	if w.Code != http.StatusCreated {
		t.Fatalf("create cert: %d %s", w.Code, w.Body.String())
	}
	inserted := decode[SslCertInsertResponse](t, w)
	if inserted.ClientCert.CertPrivateKey == "" || inserted.ClientCert.CertInfo.Sha1Fingerprint == "" {
		t.Fatalf("create cert response missing material: %+v", inserted)
	}
	w = request(t, router, http.MethodGet, "/instances/db-2/sslCerts", nil)
	certs := decode[ListSslCertsResponse](t, w)
	if certs.Total != 1 || certs.Certs[0].CommonName != "console-client" {
		t.Fatalf("certs = %+v", certs)
	}
	w = request(t, router, http.MethodDelete, "/instances/db-2/sslCerts/"+inserted.ClientCert.CertInfo.Sha1Fingerprint, nil)
	if w.Code != http.StatusNoContent {
		t.Fatalf("delete cert: %d %s", w.Code, w.Body.String())
	}
}

func TestCloudSQLOperationsAndTiers(t *testing.T) {
	router := newTestRouter()
	request(t, router, http.MethodPost, "/instances", map[string]any{"name": "db-3"})

	w := request(t, router, http.MethodGet, "/operations", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("list operations: %d %s", w.Code, w.Body.String())
	}
	ops := decode[ListOperationsResponse](t, w)
	if ops.Total == 0 || ops.Operations[0].OperationType == "" {
		t.Fatalf("operations = %+v", ops)
	}

	w = request(t, router, http.MethodGet, "/tiers", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("list tiers: %d %s", w.Code, w.Body.String())
	}
	tiers := decode[ListTiersResponse](t, w)
	if tiers.Total == 0 || tiers.Tiers[0].Tier == "" {
		t.Fatalf("tiers = %+v", tiers)
	}
}

func TestCloudSQLCreateRequiresName(t *testing.T) {
	router := newTestRouter()
	w := request(t, router, http.MethodPost, "/instances", map[string]any{"region": "us-central1"})
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400: %s", w.Code, w.Body.String())
	}
}
