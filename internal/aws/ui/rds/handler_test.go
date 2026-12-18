package rdsui

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/config"
	"jaiscloud/internal/model"
)

type mockRDSProvider struct {
	resp   *model.ProviderResponse
	err    error
	lastNR *model.NormalizedRequest
}

func (m *mockRDSProvider) capture(nr *model.NormalizedRequest) { m.lastNR = nr }

func (m *mockRDSProvider) DescribeDBInstances(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	m.capture(nr)
	if m.err != nil {
		return nil, m.err
	}
	if m.resp != nil {
		return m.resp, nil
	}
	return &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{"DBInstances": []any{}}}, nil
}

func (m *mockRDSProvider) CreateDBInstance(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	m.capture(nr)
	if m.err != nil {
		return nil, m.err
	}
	return &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{"DBInstance": map[string]any{"DBInstanceIdentifier": nr.Params["DBInstanceIdentifier"]}}}, nil
}

func (m *mockRDSProvider) DeleteDBInstance(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	m.capture(nr)
	return &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{}}, m.err
}

func (m *mockRDSProvider) StartDBInstance(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	m.capture(nr)
	return &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{}}, m.err
}

func (m *mockRDSProvider) StopDBInstance(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	m.capture(nr)
	return &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{}}, m.err
}

func testRDSCfg() *config.Config {
	return &config.Config{
		Port:      4566,
		UIPort:    4567,
		Region:    "us-east-1",
		AccountID: "000000000000",
		Clock:     clock.RealClock{},
	}
}

func newRDSRouteCtx(params map[string]string) context.Context {
	rctx := chi.NewRouteContext()
	for k, v := range params {
		rctx.URLParams.Add(k, v)
	}
	return context.WithValue(context.Background(), chi.RouteCtxKey, rctx)
}

func TestRDSListInstances_Returns200(t *testing.T) {
	mock := &mockRDSProvider{}
	h := NewHandler(mock, testRDSCfg())

	req := httptest.NewRequest(http.MethodGet, "/instances", nil)
	w := httptest.NewRecorder()
	h.ListDBInstances(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}
	var resp ListDBInstancesResponse
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.Items == nil {
		t.Fatal("expected non-nil items")
	}
}

func TestRDSCreateInstance_Returns201(t *testing.T) {
	mock := &mockRDSProvider{}
	h := NewHandler(mock, testRDSCfg())

	body, _ := json.Marshal(map[string]any{"id": "my-db", "engine": "mysql", "class": "db.t3.micro"})
	req := httptest.NewRequest(http.MethodPost, "/instances", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.CreateDBInstance(w, req)

	if w.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d", w.Code)
	}
	if mock.lastNR.Params["DBInstanceIdentifier"] != "my-db" {
		t.Fatalf("expected DBInstanceIdentifier=my-db, got %v", mock.lastNR.Params["DBInstanceIdentifier"])
	}
	if mock.lastNR.Params["Engine"] != "mysql" {
		t.Fatalf("expected Engine=mysql, got %v", mock.lastNR.Params["Engine"])
	}
}

func TestRDSCreateInstance_RequiresID(t *testing.T) {
	mock := &mockRDSProvider{}
	h := NewHandler(mock, testRDSCfg())

	body, _ := json.Marshal(map[string]any{"engine": "mysql"})
	req := httptest.NewRequest(http.MethodPost, "/instances", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.CreateDBInstance(w, req)

	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", w.Code)
	}
}

func TestRDSDeleteInstance_Returns204(t *testing.T) {
	mock := &mockRDSProvider{}
	h := NewHandler(mock, testRDSCfg())

	req := httptest.NewRequest(http.MethodDelete, "/instances/my-db", nil)
	req = req.WithContext(newRDSRouteCtx(map[string]string{"id": "my-db"}))
	w := httptest.NewRecorder()
	h.DeleteDBInstance(w, req)

	if w.Code != http.StatusNoContent {
		t.Fatalf("expected 204, got %d", w.Code)
	}
	if mock.lastNR.Params["DBInstanceIdentifier"] != "my-db" {
		t.Fatalf("expected DBInstanceIdentifier=my-db, got %v", mock.lastNR.Params["DBInstanceIdentifier"])
	}
}

func TestRDSStartInstance_Returns204(t *testing.T) {
	mock := &mockRDSProvider{}
	h := NewHandler(mock, testRDSCfg())

	req := httptest.NewRequest(http.MethodPost, "/instances/my-db/start", nil)
	req = req.WithContext(newRDSRouteCtx(map[string]string{"id": "my-db"}))
	w := httptest.NewRecorder()
	h.StartDBInstance(w, req)

	if w.Code != http.StatusNoContent {
		t.Fatalf("expected 204, got %d", w.Code)
	}
}

func TestRDSNR_ServiceIsRds(t *testing.T) {
	mock := &mockRDSProvider{}
	h := NewHandler(mock, testRDSCfg())

	req := httptest.NewRequest(http.MethodGet, "/instances", nil)
	w := httptest.NewRecorder()
	h.ListDBInstances(w, req)

	if mock.lastNR.Service != "rds" {
		t.Fatalf("expected service=rds, got %s", mock.lastNR.Service)
	}
}

func TestRDSListInstances_ParsesStringPortAndFields(t *testing.T) {
	mock := &mockRDSProvider{resp: &model.ProviderResponse{HTTPStatus: 200, Data: map[string]any{
		"DBInstances": []any{map[string]any{
			"DBInstanceIdentifier":   "db-1",
			"DBInstanceStatus":       "available",
			"Engine":                 "postgres",
			"EngineVersion":          "15",
			"DBInstanceClass":        "db.t3.micro",
			"DBInstanceArn":          "arn:aws:rds:us-east-1:000000000000:db:db-1",
			"AllocatedStorage":       "20",
			"MultiAZ":                "true",
			"PubliclyAccessible":     "false",
			"StorageEncrypted":       "true",
			"AvailabilityZone":       "us-east-1a",
			"Endpoint":               map[string]any{"Address": "db-1.us-east-1.rds.localhost", "Port": "5432"},
			"DBParameterGroups":      []any{map[string]any{"DBParameterGroupName": "default.postgres15"}},
			"OptionGroupMemberships": []any{map[string]any{"OptionGroupName": "default:postgres-15"}},
		}},
	}}}
	h := NewHandler(mock, testRDSCfg())
	req := httptest.NewRequest(http.MethodGet, "/instances", nil)
	w := httptest.NewRecorder()
	h.ListDBInstances(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", w.Code, w.Body.String())
	}
	var resp ListDBInstancesResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(resp.Items) != 1 {
		t.Fatalf("items = %+v", resp.Items)
	}
	got := resp.Items[0]
	if got.Port != 5432 {
		t.Fatalf("port = %d, want 5432 (string Port must be parsed)", got.Port)
	}
	if got.EngineVersion != "15" || got.AllocatedStorage != 20 || !got.MultiAZ || !got.StorageEncrypted {
		t.Fatalf("fields not mapped: %+v", got)
	}
	if got.ParameterGroup != "default.postgres15" || got.OptionGroup != "default:postgres-15" {
		t.Fatalf("groups not mapped: %+v", got)
	}
}

func TestRDSCreateInstance_ForwardsOptionalParams(t *testing.T) {
	mock := &mockRDSProvider{}
	h := NewHandler(mock, testRDSCfg())
	body, _ := json.Marshal(map[string]any{
		"id": "db-2", "engine": "postgres", "class": "db.t3.micro",
		"allocatedStorage": 50, "multiAZ": true, "publiclyAccessible": true,
		"dbName": "app", "engineVersion": "15", "port": 5433,
	})
	req := httptest.NewRequest(http.MethodPost, "/instances", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.CreateDBInstance(w, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("status = %d: %s", w.Code, w.Body.String())
	}
	if mock.lastNR.Params["AllocatedStorage"] != 50 || mock.lastNR.Params["MultiAZ"] != true || mock.lastNR.Params["PubliclyAccessible"] != true {
		t.Fatalf("optional params not forwarded: %+v", mock.lastNR.Params)
	}
	if mock.lastNR.Params["DBName"] != "app" || mock.lastNR.Params["Port"] != 5433 {
		t.Fatalf("db name/port not forwarded: %+v", mock.lastNR.Params)
	}
}
