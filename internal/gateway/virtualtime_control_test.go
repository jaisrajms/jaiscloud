package gateway

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/admin"
	"jaiscloud/internal/config"
	"jaiscloud/internal/virtualtime"
)

func controlTestHandler(t *testing.T, state virtualtime.State) *admin.Handler {
	t.Helper()
	h := admin.NewHandler()
	h.SetMeta(admin.HandlerMeta{Cloud: "aws", Version: "test"})
	h.SetVirtualTime(admin.NewVirtualTimeIntegration(gatewayOwnerInState(t, state), nil, virtualtime.Config{
		SourceURL:     "https://vt.example.invalid",
		WorldID:       "world-a",
		ParticipantID: "participant-a",
		Token:         "tok-secret-must-not-leak",
	}))
	return h
}

func TestVirtualControlHandlerConnectingMatrix(t *testing.T) {
	h := controlTestHandler(t, virtualtime.StateConnecting)
	handler := NewVirtualControlHandler(h)

	check := func(method, path, body string, wantStatus int, wantCode virtualtime.Code, wantContains string) *httptest.ResponseRecorder {
		t.Helper()
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		handler.ServeHTTP(rec, req)
		if rec.Code != wantStatus {
			t.Fatalf("%s %s status = %d, want %d (%s)", method, path, rec.Code, wantStatus, rec.Body.String())
		}
		if wantCode != "" {
			var env virtualtime.ErrorEnvelope
			if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil || env.Error == nil || env.Error.Code != wantCode {
				t.Fatalf("%s %s envelope = %s, want code %s", method, path, rec.Body.String(), wantCode)
			}
		}
		if wantContains != "" && !strings.Contains(rec.Body.String(), wantContains) {
			t.Fatalf("%s %s body = %s, want %q", method, path, rec.Body.String(), wantContains)
		}
		assertSecretRedacted(t, rec.Body.Bytes())
		return rec
	}

	check(http.MethodGet, "/_jaiscloud/health", "", http.StatusOK, "", `"state":"connecting"`)
	check(http.MethodGet, "/_jaiscloud/doctor", "", http.StatusOK, "", `"state":"connecting"`)
	check(http.MethodGet, "/_jaiscloud/clock", "", http.StatusOK, "", `"mode":"virtual"`)
	check(http.MethodGet, "/_jaiscloud/ready", "", http.StatusServiceUnavailable, virtualtime.CodeUnavailable, "")
	check(http.MethodPost, "/_jaiscloud/clock", `{"mode":"real"}`, http.StatusConflict, virtualtime.CodeManaged, "")
	check(http.MethodPost, "/_jaiscloud/reset", "", http.StatusServiceUnavailable, virtualtime.CodeUnavailable, "")
	check(http.MethodPost, "/_jaiscloud/import", "{}", http.StatusServiceUnavailable, virtualtime.CodeUnavailable, "")
	check(http.MethodGet, "/_jaiscloud/export", "", http.StatusServiceUnavailable, virtualtime.CodeUnavailable, "")
	check(http.MethodGet, "/_jaiscloud/snapshots", "", http.StatusServiceUnavailable, virtualtime.CodeUnavailable, "")
	check(http.MethodPost, "/_jaiscloud/snapshot", `{"name":"s"}`, http.StatusServiceUnavailable, virtualtime.CodeUnavailable, "")
	check(http.MethodGet, "/storage/v1/b/bkt/o/x", "", http.StatusServiceUnavailable, virtualtime.CodeUnavailable, "")
	for _, path := range []string{
		"/_jaiscloud/ttl-sweep", "/_jaiscloud/eb-tick", "/_jaiscloud/scheduler-tick",
		"/_jaiscloud/tasks-tick", "/_jaiscloud/monitoring-tick", "/_jaiscloud/cw-evaluate",
		"/_jaiscloud/firehose/flush",
	} {
		check(http.MethodPost, path, "", http.StatusConflict, virtualtime.CodeManaged, "")
	}
}

func TestVirtualControlHandlerHealthyIdleStillDeniesBusiness(t *testing.T) {
	h := controlTestHandler(t, virtualtime.StateHealthyIdle)
	handler := NewVirtualControlHandler(h)
	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/storage/v1/b/bkt/o/x"},
		{http.MethodPost, "/_jaiscloud/reset"},
		{http.MethodGet, "/_jaiscloud/export"},
	} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s %s = %d, want 503 while control-only listener active", tc.method, tc.path, rec.Code)
		}
	}
}

func TestStartVirtualControlServerSetsBoundedTimeouts(t *testing.T) {
	h := controlTestHandler(t, virtualtime.StateConnecting)
	ctrl, err := StartVirtualControlServer(&config.Config{Port: 0}, h)
	if err != nil {
		t.Fatalf("StartVirtualControlServer: %v", err)
	}
	defer ctrl.Stop()
	if ctrl.srv.ReadHeaderTimeout <= 0 || ctrl.srv.ReadHeaderTimeout > 30*time.Second {
		t.Fatalf("ReadHeaderTimeout = %v, want bounded positive", ctrl.srv.ReadHeaderTimeout)
	}
	if ctrl.srv.ReadTimeout <= 0 || ctrl.srv.ReadTimeout > 30*time.Second {
		t.Fatalf("ReadTimeout = %v, want bounded positive", ctrl.srv.ReadTimeout)
	}
	if ctrl.srv.WriteTimeout <= 0 || ctrl.srv.WriteTimeout > 30*time.Second {
		t.Fatalf("WriteTimeout = %v, want bounded positive", ctrl.srv.WriteTimeout)
	}
	if ctrl.srv.IdleTimeout <= 0 || ctrl.srv.IdleTimeout > 2*time.Minute {
		t.Fatalf("IdleTimeout = %v, want bounded positive", ctrl.srv.IdleTimeout)
	}
}

func TestStartVirtualControlServerServesAndStops(t *testing.T) {
	h := controlTestHandler(t, virtualtime.StateConnecting)
	ctrl, err := StartVirtualControlServer(&config.Config{Port: 0}, h)
	if err != nil {
		t.Fatalf("StartVirtualControlServer: %v", err)
	}
	addr := ctrl.Addr()
	if addr == "" {
		t.Fatal("control server has empty address")
	}
	client := &http.Client{Transport: &http.Transport{Proxy: nil}}
	resp, err := client.Get("http://" + addr + "/_jaiscloud/ready")
	if err != nil {
		t.Fatalf("GET ready: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("ready status = %d, want 503", resp.StatusCode)
	}
	ctrl.Stop()
}

// assertSecretRedacted is shared with gateway tests.
func assertSecretRedacted(t *testing.T, body []byte) {
	t.Helper()
	if strings.Contains(string(body), "tok-secret-must-not-leak") {
		t.Fatalf("response leaked token: %s", body)
	}
}
