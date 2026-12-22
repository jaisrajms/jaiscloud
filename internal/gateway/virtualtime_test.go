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
	"jaiscloud/internal/provider"
	"jaiscloud/internal/virtualtime"
)

func gatewayOwnerInState(t *testing.T, state virtualtime.State) *virtualtime.Owner {
	t.Helper()
	o := virtualtime.NewOwner()
	held := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	var err error
	switch state {
	case virtualtime.StateConnecting:
		return o
	case virtualtime.StateHealthyIdle:
		err = o.MarkHealthy(false, &held)
	case virtualtime.StateHealthyActive:
		if err = o.MarkHealthy(true, &held); err == nil {
			err = o.SetSlotPhase(virtualtime.SlotPhaseActive)
		}
	case virtualtime.StateDegraded:
		err = o.MarkDegraded(virtualtime.NewError(virtualtime.CodeUnavailable, "stream lost"))
	case virtualtime.StateLost:
		err = o.MarkLost(virtualtime.CodeConnectFailed, "connect failed")
	case virtualtime.StateIncomplete:
		err = o.MarkIncomplete(virtualtime.CodeIncomplete, "slot aborted")
	}
	if err != nil {
		t.Fatalf("owner state %s: %v", state, err)
	}
	return o
}

func newGatewayServer(t *testing.T, state virtualtime.State) (*Server, *admin.Handler, *stubStorageProvider) {
	t.Helper()
	h := admin.NewHandler()
	h.SetVirtualTime(admin.NewVirtualTimeIntegration(gatewayOwnerInState(t, state), nil, virtualtime.Config{
		SourceURL:     "https://vt.example.invalid",
		WorldID:       "world-a",
		ParticipantID: "participant-a",
		Token:         "tok-secret-must-not-leak",
	}))
	prov := &stubStorageProvider{}
	s := &Server{
		cfg:          &config.Config{Region: "global", AccountID: "proj", LogLevel: "error"},
		adminHandler: h,
		registry:     provider.NewRegistry().Register(prov),
		cloudAdapter: &stubFilterAdapter{},
	}
	s.buildRouter()
	return s, h, prov
}

func gatewayVTCode(t *testing.T, rec *httptest.ResponseRecorder) virtualtime.Code {
	t.Helper()
	var env virtualtime.ErrorEnvelope
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil || env.Error == nil {
		t.Fatalf("not a virtual-time error envelope (status %d): %q", rec.Code, rec.Body.String())
	}
	return env.Error.Code
}

func TestGatewayVirtualBusinessGateByState(t *testing.T) {
	states := []virtualtime.State{
		virtualtime.StateConnecting,
		virtualtime.StateHealthyIdle,
		virtualtime.StateHealthyActive,
		virtualtime.StateDegraded,
		virtualtime.StateLost,
		virtualtime.StateIncomplete,
	}
	for _, state := range states {
		t.Run(string(state), func(t *testing.T) {
			s, _, prov := newGatewayServer(t, state)
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/storage/v1/b/bkt/o/x", nil)
			s.router.ServeHTTP(rec, req)
			if state == virtualtime.StateHealthyIdle {
				if rec.Code != http.StatusOK || prov.calls != 1 {
					t.Fatalf("healthy idle business route = %d calls=%d body=%s", rec.Code, prov.calls, rec.Body.String())
				}
				return
			}
			if rec.Code != http.StatusServiceUnavailable {
				t.Fatalf("business status = %d, want 503 (%s)", rec.Code, rec.Body.String())
			}
			if prov.calls != 0 {
				t.Fatalf("provider dispatched %d time(s) while %s", prov.calls, state)
			}
			want := virtualtime.CodeUnavailable
			switch state {
			case virtualtime.StateHealthyActive:
				want = virtualtime.CodeAdvanceInProgress
			case virtualtime.StateIncomplete:
				want = virtualtime.CodeIncomplete
			}
			if got := gatewayVTCode(t, rec); got != want {
				t.Fatalf("code = %s, want %s", got, want)
			}
		})
	}
}

func TestGatewayVirtualReadyRouteAndAdminMatrix(t *testing.T) {
	states := []virtualtime.State{
		virtualtime.StateConnecting,
		virtualtime.StateHealthyIdle,
		virtualtime.StateHealthyActive,
		virtualtime.StateDegraded,
		virtualtime.StateLost,
		virtualtime.StateIncomplete,
	}
	for _, state := range states {
		t.Run(string(state), func(t *testing.T) {
			s, _, _ := newGatewayServer(t, state)

			rec := httptest.NewRecorder()
			s.router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/ready", nil))
			if state == virtualtime.StateHealthyIdle {
				if rec.Code != http.StatusOK {
					t.Fatalf("ready = %d %s", rec.Code, rec.Body.String())
				}
			} else {
				want := virtualtime.CodeUnavailable
				switch state {
				case virtualtime.StateHealthyActive:
					want = virtualtime.CodeAdvanceInProgress
				case virtualtime.StateIncomplete:
					want = virtualtime.CodeIncomplete
				}
				if rec.Code != http.StatusServiceUnavailable {
					t.Fatalf("ready status = %d, want 503", rec.Code)
				}
				if got := gatewayVTCode(t, rec); got != want {
					t.Fatalf("ready code = %s, want %s", got, want)
				}
			}

			// Health/doctor/clock GET always available; clock POST always 409 Managed.
			for _, tc := range []struct {
				method string
				path   string
				body   string
			}{
				{http.MethodGet, "/_jaiscloud/health", ""},
				{http.MethodGet, "/_jaiscloud/doctor", ""},
				{http.MethodGet, "/_jaiscloud/clock", ""},
				{http.MethodPost, "/_jaiscloud/clock", `{"mode":"real"}`},
			} {
				rec := httptest.NewRecorder()
				req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
				s.router.ServeHTTP(rec, req)
				wantStatus := http.StatusOK
				if tc.path == "/_jaiscloud/clock" && tc.method == http.MethodPost {
					wantStatus = http.StatusConflict
				}
				if rec.Code != wantStatus {
					t.Fatalf("%s %s = %d, want %d (%s)", tc.method, tc.path, rec.Code, wantStatus, rec.Body.String())
				}
				if strings.Contains(rec.Body.String(), "tok-secret-must-not-leak") {
					t.Fatalf("response leaked token: %s", rec.Body.String())
				}
			}

			// Other admin routes follow the §4.9 admin matrix. Healthy-idle
			// export is read-only and succeeds with sanitized metadata.
			rec = httptest.NewRecorder()
			s.router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/export", nil))
			if state == virtualtime.StateHealthyIdle {
				if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != "application/gzip" {
					t.Fatalf("export in healthy_idle = %d %q", rec.Code, rec.Header().Get("Content-Type"))
				}
				if strings.Contains(rec.Body.String(), "tok-secret-must-not-leak") {
					t.Fatal("healthy-idle export leaked token")
				}
			} else {
				want := virtualtime.CodeUnavailable
				switch state {
				case virtualtime.StateHealthyActive:
					want = virtualtime.CodeBarrierActive
				case virtualtime.StateIncomplete:
					want = virtualtime.CodeIncomplete
				}
				if rec.Code != http.StatusServiceUnavailable || gatewayVTCode(t, rec) != want {
					t.Fatalf("export in %s = %d %s, want code %s", state, rec.Code, rec.Body.String(), want)
				}
			}

			// Static admin route (sns cert) is also an "other admin route".
			rec = httptest.NewRecorder()
			s.router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/sns/SimpleNotificationService.pem", nil))
			if state == virtualtime.StateHealthyIdle {
				if rec.Code != http.StatusOK {
					t.Fatalf("healthy idle sns cert = %d", rec.Code)
				}
			} else if rec.Code != http.StatusServiceUnavailable {
				t.Fatalf("sns cert in %s = %d, want 503", state, rec.Code)
			}
		})
	}
}

func TestGatewayDefaultModeHasNoVirtualRoutesOrGuards(t *testing.T) {
	h := admin.NewHandler()
	h.SetMeta(admin.HandlerMeta{Cloud: "aws", Version: "test"})
	prov := &stubStorageProvider{}
	s := &Server{
		cfg:          &config.Config{Region: "global", AccountID: "proj", LogLevel: "error"},
		adminHandler: h,
		registry:     provider.NewRegistry().Register(prov),
		cloudAdapter: &stubFilterAdapter{},
	}
	s.buildRouter()

	rec := httptest.NewRecorder()
	s.router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/ready", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("default /ready status = %d, want 404", rec.Code)
	}
	rec = httptest.NewRecorder()
	s.router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/health", nil))
	if rec.Code != http.StatusOK || rec.Body.String() != "{\"status\":\"ok\"}\n" {
		t.Fatalf("default health = %d %q", rec.Code, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	s.router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/doctor", nil))
	if strings.Contains(rec.Body.String(), "virtual_time") {
		t.Fatalf("default doctor contains virtual_time: %s", rec.Body.String())
	}
	rec = httptest.NewRecorder()
	s.router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/storage/v1/b/bkt/o/x", nil))
	if rec.Code != http.StatusOK || prov.calls != 1 {
		t.Fatalf("default business route = %d calls=%d", rec.Code, prov.calls)
	}
}
