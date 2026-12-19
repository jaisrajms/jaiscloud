package alloydbui

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	alloydb "jaiscloud/internal/gcp/provider/alloydb"
	"jaiscloud/internal/store"
)

func TestGetDataPlaneOffAndShared(t *testing.T) {
	off := alloydb.New(store.NewMemoryResourceStore())
	h := NewHandler(off, testCfg())
	rec := httptest.NewRecorder()
	h.GetDataPlane(rec, httptest.NewRequest(http.MethodGet, "/dataplane", nil))
	var info map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &info); err != nil {
		t.Fatal(err)
	}
	if info["mode"] != "off" {
		t.Fatalf("off info = %v", info)
	}
	dp, err := alloydb.NewSharedDataPlane(alloydb.DataPlaneConfig{Mode: "shared", Runtime: "docker", Version: 18, Port: 55432, InstanceID: "u"})
	if err != nil {
		t.Fatal(err)
	}
	shared := alloydb.New(store.NewMemoryResourceStore(), alloydb.WithDataPlane(dp))
	h2 := NewHandler(shared, testCfg())
	rec = httptest.NewRecorder()
	h2.GetDataPlane(rec, httptest.NewRequest(http.MethodGet, "/dataplane", nil))
	if err := json.Unmarshal(rec.Body.Bytes(), &info); err != nil {
		t.Fatal(err)
	}
	if info["mode"] != "shared" || info["runtime"] != "docker" || info["port"].(float64) != 55432 {
		t.Fatalf("shared info = %v", info)
	}
	if _, ok := info["adminPassword"]; ok {
		t.Fatalf("password must not be exposed: %v", info)
	}
	if _, ok := info["dsn"]; ok {
		t.Fatalf("dsn must not be exposed: %v", info)
	}
}

type nilInfoProvider struct{ ProviderInterface }

func (nilInfoProvider) DataPlaneInfo() map[string]any { return nil }

func TestGetDataPlaneNilInfoFallsBackToOff(t *testing.T) {
	h := NewHandler(nilInfoProvider{}, testCfg())
	rec := httptest.NewRecorder()
	h.GetDataPlane(rec, httptest.NewRequest(http.MethodGet, "/dataplane", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"mode":"off"`) {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body.String())
	}
}
