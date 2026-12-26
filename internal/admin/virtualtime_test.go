package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/persistence/snapshot"
	"jaiscloud/internal/persistence/version"
	"jaiscloud/internal/virtualtime"

	"github.com/go-chi/chi/v5"
)

var vtHeld = time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)

func ownerInState(t *testing.T, state virtualtime.State) *virtualtime.Owner {
	t.Helper()
	o := virtualtime.NewOwner()
	held := vtHeld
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
		t.Fatalf("set owner state %s: %v", state, err)
	}
	return o
}

func virtualHandlerForOwner(owner *virtualtime.Owner) *Handler {
	h := NewHandler()
	h.SetMeta(HandlerMeta{Cloud: "aws", Version: "test"})
	h.SetVirtualTime(NewVirtualTimeIntegration(owner, nil, virtualtime.Config{
		SourceURL:       "https://vt.example.invalid",
		WorldID:         "world-a",
		ParticipantID:   "participant-a",
		ProtocolVersion: virtualtime.ProtocolVersion,
		Token:           "tok-secret-must-not-leak",
	}))
	return h
}

func decodeVTError(t *testing.T, rec *httptest.ResponseRecorder) *virtualtime.Error {
	t.Helper()
	var env virtualtime.ErrorEnvelope
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil || env.Error == nil {
		t.Fatalf("response %d is not virtual-time error envelope: %q (err=%v)", rec.Code, rec.Body.String(), err)
	}
	return env.Error
}

func assertSecretRedacted(t *testing.T, body []byte) {
	t.Helper()
	if strings.Contains(string(body), "tok-secret-must-not-leak") {
		t.Fatalf("response leaked token: %s", body)
	}
}

type fakeTickEngine struct{ calls atomic.Int32 }

func (f *fakeTickEngine) SweepNow(context.Context)    { f.calls.Add(1) }
func (f *fakeTickEngine) TickNow(context.Context)     { f.calls.Add(1) }
func (f *fakeTickEngine) FlushAll(context.Context)    { f.calls.Add(1) }
func (f *fakeTickEngine) EvaluateAll(context.Context) { f.calls.Add(1) }

func TestVirtualTimeEndpointMatrix(t *testing.T) {
	states := []virtualtime.State{
		virtualtime.StateConnecting,
		virtualtime.StateHealthyIdle,
		virtualtime.StateHealthyActive,
		virtualtime.StateDegraded,
		virtualtime.StateLost,
		virtualtime.StateIncomplete,
	}
	ticks := []string{
		"/_jaiscloud/ttl-sweep", "/_jaiscloud/eb-tick", "/_jaiscloud/scheduler-tick",
		"/_jaiscloud/tasks-tick", "/_jaiscloud/monitoring-tick", "/_jaiscloud/cw-evaluate",
		"/_jaiscloud/firehose/flush",
	}
	for _, state := range states {
		t.Run(string(state), func(t *testing.T) {
			h := virtualHandlerForOwner(ownerInState(t, state))
			eng := &fakeTickEngine{}
			h.RegisterTTLSweeper(eng)
			h.RegisterEBScheduler(eng)
			h.RegisterSchedulerTicker(eng)
			h.RegisterTasksTicker(eng)
			h.RegisterMonitoringTicker(eng)
			h.SetFirehoseFlusher(eng)
			h.SetCWAlarmEvaluator(eng)

			// Health: liveness 200 in every state.
			rec := httptest.NewRecorder()
			h.Health(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/health", nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("health status = %d", rec.Code)
			}
			var health map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &health); err != nil {
				t.Fatalf("health JSON: %v", err)
			}
			if health["status"] != "ok" || health["virtual_time_state"] != string(state) {
				t.Fatalf("health body = %v", health)
			}
			assertSecretRedacted(t, rec.Body.Bytes())

			// Ready: state-specific 200/503.
			rec = httptest.NewRecorder()
			h.Ready(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/ready", nil))
			if state == virtualtime.StateHealthyIdle {
				if rec.Code != http.StatusOK {
					t.Fatalf("ready healthy idle = %d %s", rec.Code, rec.Body.String())
				}
			} else {
				wantCode := virtualtime.CodeUnavailable
				switch state {
				case virtualtime.StateHealthyActive:
					wantCode = virtualtime.CodeAdvanceInProgress
				case virtualtime.StateIncomplete:
					wantCode = virtualtime.CodeIncomplete
				}
				if rec.Code != http.StatusServiceUnavailable {
					t.Fatalf("ready status = %d, want 503", rec.Code)
				}
				if e := decodeVTError(t, rec); e.Code != wantCode {
					t.Fatalf("ready code = %s, want %s", e.Code, wantCode)
				}
			}

			// Doctor: always 200, sanitized, virtual section present.
			rec = httptest.NewRecorder()
			h.Doctor(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/doctor", nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("doctor status = %d", rec.Code)
			}
			var doc map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
				t.Fatalf("doctor JSON: %v", err)
			}
			vsec, ok := doc["virtual_time"].(map[string]any)
			if !ok {
				t.Fatalf("doctor missing virtual_time section: %v", doc)
			}
			if vsec["state"] != string(state) || vsec["source_origin"] != "https://vt.example.invalid" || vsec["strictness"] != "fail-closed" {
				t.Fatalf("doctor virtual_time = %v", vsec)
			}
			if state == virtualtime.StateLost || state == virtualtime.StateIncomplete {
				if rec := vsec["recovery"]; rec == nil || rec == "" {
					t.Fatalf("doctor missing recovery instructions for %s: %v", state, vsec)
				}
			}
			assertSecretRedacted(t, rec.Body.Bytes())

			// Clock GET: 200 all states, virtual mode/state/held time.
			rec = httptest.NewRecorder()
			h.GetClock(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/clock", nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("clock GET status = %d", rec.Code)
			}
			var clk map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &clk); err != nil {
				t.Fatalf("clock GET JSON: %v", err)
			}
			if clk["mode"] != "virtual" || clk["state"] != string(state) {
				t.Fatalf("clock GET = %v", clk)
			}

			// Clock POST: 409 VirtualTimeManaged in every state.
			rec = httptest.NewRecorder()
			h.SetClock(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/clock", strings.NewReader(`{"mode":"real"}`)))
			if rec.Code != http.StatusConflict {
				t.Fatalf("clock POST status = %d, want 409", rec.Code)
			}
			if e := decodeVTError(t, rec); e.Code != virtualtime.CodeManaged {
				t.Fatalf("clock POST code = %s, want Managed", e.Code)
			}

			// Tick endpoints: 409 VirtualTimeManaged in every state, no side effects.
			for _, path := range ticks {
				rec = httptest.NewRecorder()
				req := httptest.NewRequest(http.MethodPost, path, nil)
				switch path {
				case "/_jaiscloud/ttl-sweep":
					h.TTLSweepHandler(rec, req)
				case "/_jaiscloud/eb-tick":
					h.EBTickHandler(rec, req)
				case "/_jaiscloud/scheduler-tick":
					h.SchedulerTickHandler(rec, req)
				case "/_jaiscloud/tasks-tick":
					h.TasksTickHandler(rec, req)
				case "/_jaiscloud/monitoring-tick":
					h.MonitoringTickHandler(rec, req)
				case "/_jaiscloud/cw-evaluate":
					h.CWEvaluateHandler(rec, req)
				case "/_jaiscloud/firehose/flush":
					h.FirehoseFlushHandler(rec, req)
				}
				if rec.Code != http.StatusConflict {
					t.Fatalf("%s status = %d, want 409", path, rec.Code)
				}
				if e := decodeVTError(t, rec); e.Code != virtualtime.CodeManaged {
					t.Fatalf("%s code = %s, want Managed", path, e.Code)
				}
			}
			if got := eng.calls.Load(); got != 0 {
				t.Fatalf("tick engines ran %d time(s) in virtual mode", got)
			}

			// Admin mutations/export/other routes per §4.9.
			adminOps := []struct {
				name string
				call func(http.ResponseWriter, *http.Request)
				req  *http.Request
			}{
				{"reset", h.Reset, httptest.NewRequest(http.MethodPost, "/_jaiscloud/reset", nil)},
				{"import", h.Import, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import", strings.NewReader("{}"))},
				{"export", h.Export, httptest.NewRequest(http.MethodGet, "/_jaiscloud/export", nil)},
				{"snapshot create", h.SnapshotCreate, httptest.NewRequest(http.MethodPost, "/_jaiscloud/snapshot", strings.NewReader(`{"name":"s"}`))},
				{"snapshot list", h.SnapshotList, httptest.NewRequest(http.MethodGet, "/_jaiscloud/snapshots", nil)},
				{"snapshot revert", h.SnapshotRevert, httptest.NewRequest(http.MethodPost, "/_jaiscloud/snapshot/s/revert", nil)},
				{"snapshot delete", h.SnapshotDelete, httptest.NewRequest(http.MethodDelete, "/_jaiscloud/snapshot/s?yes=true", nil)},
				{"snapshot inspect", h.SnapshotInspect, httptest.NewRequest(http.MethodGet, "/_jaiscloud/snapshot/s", nil)},
				{"park", h.Park, httptest.NewRequest(http.MethodPost, "/_jaiscloud/park", nil)},
				{"resume", h.Resume, httptest.NewRequest(http.MethodPost, "/_jaiscloud/resume", nil)},
			}
			if state != virtualtime.StateHealthyIdle {
				wantCode := virtualtime.CodeUnavailable
				wantStatus := http.StatusServiceUnavailable
				switch state {
				case virtualtime.StateHealthyActive:
					wantCode = virtualtime.CodeBarrierActive
				case virtualtime.StateIncomplete:
					wantCode = virtualtime.CodeIncomplete
				}
				for _, op := range adminOps {
					rec := httptest.NewRecorder()
					op.call(rec, op.req)
					if rec.Code != wantStatus {
						t.Fatalf("%s %s status = %d, want %d (%s)", state, op.name, rec.Code, wantStatus, rec.Body.String())
					}
					if e := decodeVTError(t, rec); e.Code != wantCode {
						t.Fatalf("%s %s code = %s, want %s", state, op.name, e.Code, wantCode)
					}
				}
			}
		})
	}
}

func TestVirtualTimeHealthyIdleAdminLifecycleRequiresSource(t *testing.T) {
	h := virtualHandlerForOwner(ownerInState(t, virtualtime.StateHealthyIdle))
	var resets atomic.Int32
	h.RegisterResetter(resetterFunc(func(context.Context) { resets.Add(1) }))
	dir := t.TempDir()
	h.SetDataDir(dir)

	// Reset without attached source client fails closed before local mutation.
	rec := httptest.NewRecorder()
	h.Reset(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/reset", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("reset status = %d, want 503", rec.Code)
	}
	if e := decodeVTError(t, rec); e.Code != virtualtime.CodeUnavailable {
		t.Fatalf("reset code = %s", e.Code)
	}
	if resets.Load() != 0 {
		t.Fatal("reset mutated local stores without an attached source client")
	}

	// Import/snapshot revert require an attached source client.
	rec = httptest.NewRecorder()
	h.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import", strings.NewReader("{}")))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("import status = %d, want 503", rec.Code)
	}
	if e := decodeVTError(t, rec); e.Code != virtualtime.CodeUnavailable {
		t.Fatalf("import code = %s", e.Code)
	}
	snapPath := filepath.Join(dir, "snapshots", "s1", "snapshot.tar.gz")
	if err := os.MkdirAll(filepath.Dir(snapPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(snapPath, []byte("dummy"), 0o600); err != nil {
		t.Fatal(err)
	}
	rec = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/_jaiscloud/snapshot/s1/revert", nil)
	rctx := chi.NewRouteContext()
	rctx.URLParams.Add("name", "s1")
	req = req.WithContext(context.WithValue(req.Context(), chi.RouteCtxKey, rctx))
	h.SnapshotRevert(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("snapshot revert status = %d, want 503: %s", rec.Code, rec.Body.String())
	}
	if e := decodeVTError(t, rec); e.Code != virtualtime.CodeUnavailable {
		t.Fatalf("snapshot revert code = %s", e.Code)
	}

	// Export in healthy idle is read-only and returns 200 with sanitized metadata.
	rec = httptest.NewRecorder()
	h.Export(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/export", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("export status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	entries := tarEntries(t, rec.Body.Bytes())
	if _, ok := entries[VirtualTimeMetadataFilename]; !ok {
		t.Fatalf("export missing %s entry", VirtualTimeMetadataFilename)
	}
	assertSecretRedacted(t, rec.Body.Bytes())
	rec = httptest.NewRecorder()
	h.SnapshotList(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/snapshots", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("snapshot list status = %d, want 200", rec.Code)
	}
}

type resetterFunc func(context.Context)

func (f resetterFunc) Reset(ctx context.Context) { f(ctx) }

// fakeAuthority is a small test virtual-time authority covering attach, status,
// participant-scoped reset, and timer registration/cancellation.
type fakeAuthority struct {
	t                 *testing.T
	server            *httptest.Server
	failReset         atomic.Bool
	failResetFor      atomic.Value // string participant id
	failRegister      atomic.Bool
	failCancel        atomic.Bool
	failCancelOnce    atomic.Int32
	mu                sync.Mutex
	resetCalls        int
	resetPaths        []string
	lastResetExpected string
	participants      map[string]string
	incSeq            int
	epoch             string
	committed         time.Time
	timers            map[string][]map[string]any
	timerSeq          int
	registerCalls     int
	cancelCalls       int
}

func newFakeAuthority(t *testing.T) *fakeAuthority {
	t.Helper()
	f := &fakeAuthority{
		t:            t,
		participants: map[string]string{},
		epoch:        "E1",
		committed:    vtHeld,
		timers:       map[string][]map[string]any{},
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/attach", func(w http.ResponseWriter, r *http.Request) {
		var req virtualtime.AttachRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		participant := req.ParticipantID
		if participant == "" {
			participant = "participant-a"
		}
		f.mu.Lock()
		inc := f.participants[participant]
		if inc == "" {
			inc = "I1"
			f.participants[participant] = inc
		}
		timers := append([]map[string]any(nil), f.timers[participant]...)
		epoch := f.epoch
		committed := f.committed
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		writeResetJSON(t, w, map[string]any{
			"protocol_version":  virtualtime.ProtocolVersion,
			"world_id":          firstNonEmpty(req.WorldID, "world-a"),
			"participant_id":    participant,
			"incarnation":       inc,
			"epoch":             epoch,
			"committed_time":    committed.Format(virtualtime.ProtocolTimeLayout),
			"snapshot_sequence": 0,
			"active_slot":       nil,
			"pending_timers":    timers,
		})
	})
	mux.HandleFunc("/v1/status", func(w http.ResponseWriter, r *http.Request) {
		participant := r.Header.Get(virtualtime.HeaderParticipant)
		if participant == "" {
			participant = "participant-a"
		}
		f.mu.Lock()
		inc := f.participants[participant]
		if inc == "" {
			inc = "I1"
			f.participants[participant] = inc
		}
		timers := append([]map[string]any(nil), f.timers[participant]...)
		epoch := f.epoch
		committed := f.committed
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		writeResetJSON(t, w, map[string]any{
			"protocol_version":  virtualtime.ProtocolVersion,
			"world_id":          "world-a",
			"participant_id":    participant,
			"incarnation":       inc,
			"epoch":             epoch,
			"committed_time":    committed.Format(virtualtime.ProtocolTimeLayout),
			"snapshot_sequence": 0,
			"active_slot":       nil,
			"pending_timers":    timers,
		})
	})
	mux.HandleFunc("/v1/participants/", func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, "/v1/participants/")
		participant := strings.TrimSuffix(path, "/reset")
		var req virtualtime.ResetRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		f.mu.Lock()
		f.resetCalls++
		f.resetPaths = append(f.resetPaths, r.URL.Path)
		f.lastResetExpected = req.ExpectedIncarnation
		failFor, _ := f.failResetFor.Load().(string)
		fail := f.failReset.Load() || (failFor != "" && failFor == participant)
		epoch := f.epoch
		committed := f.committed
		var inc string
		if !fail {
			f.incSeq++
			inc = "I" + strconv.Itoa(f.incSeq+1)
			f.participants[participant] = inc
			// Participant-scoped reset cancels only this participant's timers.
			f.timers[participant] = nil
		}
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if fail {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `{"error":{"code":"VirtualTimeUnavailable","message":"source unavailable","retryable":true}}`)
			return
		}
		writeResetJSON(t, w, map[string]any{
			"protocol_version":  virtualtime.ProtocolVersion,
			"world_id":          "world-a",
			"participant_id":    participant,
			"epoch":             epoch,
			"incarnation":       inc,
			"committed_time":    committed.Format(virtualtime.ProtocolTimeLayout),
			"snapshot_sequence": 0,
		})
	})
	mux.HandleFunc("/v1/timers", func(w http.ResponseWriter, r *http.Request) {
		var req virtualtime.TimerRegisterRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		f.mu.Lock()
		if f.failRegister.Load() {
			f.mu.Unlock()
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `{"error":{"code":"VirtualTimeUnavailable","message":"timer register unavailable","retryable":true}}`)
			return
		}
		f.registerCalls++
		f.timerSeq++
		inc := f.participants[req.ParticipantID]
		if inc == "" {
			inc = req.Incarnation
		}
		state := "pending"
		entry := map[string]any{
			"timer_id":        req.TimerID,
			"idempotency_key": req.IdempotencyKey,
			"owner_id":        req.OwnerID,
			"due_time":        req.DueTime.Time.UTC().Format(virtualtime.ProtocolTimeLayout),
			"kind":            req.Kind,
			"payload":         req.Payload,
			"state":           state,
		}
		// Replace an existing restored timer with the same id (rollback path).
		replaced := false
		for i, t := range f.timers[req.ParticipantID] {
			if t["timer_id"] == req.TimerID {
				f.timers[req.ParticipantID][i] = entry
				replaced = true
				break
			}
		}
		if !replaced {
			f.timers[req.ParticipantID] = append(f.timers[req.ParticipantID], entry)
		}
		epoch := f.epoch
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		writeResetJSON(t, w, map[string]any{
			"protocol_version": virtualtime.ProtocolVersion,
			"world_id":         req.WorldID,
			"participant_id":   req.ParticipantID,
			"epoch":            epoch,
			"incarnation":      inc,
			"state":            state,
			"lease_token":      "L" + strconv.Itoa(f.timerSeq),
			"as_of_sequence":   0,
			"timer":            entry,
		})
	})
	mux.HandleFunc("/v1/timers/", func(w http.ResponseWriter, r *http.Request) {
		rest := strings.TrimPrefix(r.URL.Path, "/v1/timers/")
		timerID := strings.TrimSuffix(rest, "/cancel")
		var req virtualtime.TimerCancelRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		f.mu.Lock()
		f.cancelCalls++
		failOnce := f.failCancelOnce.Add(-1) >= 0
		if failOnce || f.failCancel.Load() {
			f.mu.Unlock()
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `{"error":{"code":"VirtualTimeUnavailable","message":"timer cancel unavailable","retryable":true}}`)
			return
		}
		remaining := f.timers[req.ParticipantID][:0]
		for _, t := range f.timers[req.ParticipantID] {
			if t["timer_id"] != timerID {
				remaining = append(remaining, t)
			}
		}
		f.timers[req.ParticipantID] = remaining
		inc := f.participants[req.ParticipantID]
		if inc == "" {
			inc = req.Incarnation
		}
		epoch := f.epoch
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		writeResetJSON(t, w, map[string]any{
			"protocol_version": virtualtime.ProtocolVersion,
			"world_id":         req.WorldID,
			"participant_id":   req.ParticipantID,
			"epoch":            epoch,
			"incarnation":      inc,
			"state":            "canceled",
			"as_of_sequence":   0,
			"timer":            map[string]any{"timer_id": timerID, "state": "canceled"},
		})
	})
	f.server = httptest.NewServer(mux)
	t.Cleanup(f.server.Close)
	return f
}

func writeResetJSON(t *testing.T, w http.ResponseWriter, v any) {
	t.Helper()
	if err := json.NewEncoder(w).Encode(v); err != nil {
		t.Errorf("encode response: %v", err)
	}
}

func (f *fakeAuthority) addPendingTimer(participant, timerID, owner string, due time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.timers[participant] = append(f.timers[participant], map[string]any{
		"timer_id":        timerID,
		"idempotency_key": timerID + "/idem",
		"owner_id":        owner,
		"due_time":        due.UTC().Format(virtualtime.ProtocolTimeLayout),
		"kind":            "test",
		"state":           "pending",
	})
}

func (f *fakeAuthority) timerCount(participant string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.timers[participant])
}

func newAttachedIntegration(t *testing.T, auth *fakeAuthority) (*VirtualTimeIntegration, *virtualtime.Owner, *virtualtime.Client, virtualtime.Config) {
	t.Helper()
	return newAttachedIntegrationFor(t, auth, "participant-a")
}

func newAttachedIntegrationFor(t *testing.T, auth *fakeAuthority, participant string) (*VirtualTimeIntegration, *virtualtime.Owner, *virtualtime.Client, virtualtime.Config) {
	t.Helper()
	cfg := virtualtime.Config{
		SourceURL:             auth.server.URL,
		WorldID:               "world-a",
		ParticipantID:         participant,
		Token:                 "tok-secret-must-not-leak",
		AllowInsecureLoopback: true,
	}
	owner := virtualtime.NewOwner()
	if _, err := owner.InstallVirtualClock(); err != nil {
		t.Fatalf("InstallVirtualClock: %v", err)
	}
	t.Cleanup(owner.UninstallVirtualClockForTesting)
	client, err := virtualtime.NewClient(cfg,
		virtualtime.WithOwner(owner),
		virtualtime.WithSleep(func(ctx context.Context, d time.Duration) error { return ctx.Err() }),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if err := client.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return NewVirtualTimeIntegration(owner, client, cfg), owner, client, cfg
}

func TestVirtualTimeResetWorkflowAndScopedRejection(t *testing.T) {
	auth := newFakeAuthority(t)
	vt, owner, client, _ := newAttachedIntegration(t, auth)
	h := NewHandler()
	h.SetVirtualTime(vt)
	h.SetBarrier(snapshot.NewBarrier())
	var resets atomic.Int32
	h.RegisterResetter(resetterFunc(func(ctx context.Context) { resets.Add(1) }))

	rec := httptest.NewRecorder()
	h.Reset(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/reset", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("reset status = %d: %s", rec.Code, rec.Body.String())
	}
	if resets.Load() != 1 {
		t.Fatalf("local reset calls = %d, want 1", resets.Load())
	}
	auth.mu.Lock()
	resetCalls := auth.resetCalls
	paths := append([]string(nil), auth.resetPaths...)
	expected := auth.lastResetExpected
	auth.mu.Unlock()
	if resetCalls != 1 || len(paths) != 1 || paths[0] != "/v1/participants/participant-a/reset" {
		t.Fatalf("source reset = calls %d paths %v", resetCalls, paths)
	}
	if expected != "I1" {
		t.Fatalf("reset expected_incarnation = %q, want I1", expected)
	}
	epoch, inc := client.Identity()
	if inc == "I1" || inc == "" || epoch != "E1" {
		t.Fatalf("identity after reset = %q/%q, want E1/new incarnation", epoch, inc)
	}
	if owner.State() != virtualtime.StateHealthyIdle || owner.Mode() != "virtual" {
		t.Fatalf("owner state/mode = %s/%s", owner.State(), owner.Mode())
	}
	if !clock.Now().Equal(vtHeld) {
		t.Fatalf("virtual instant changed after reset: %v", clock.Now())
	}
	if clock.CurrentVirtualClock() == nil {
		t.Fatal("virtual clock guard removed after reset")
	}
	if err := clock.TrySetGlobalClock(clock.RealClock{}); !errors.Is(err, clock.ErrVirtualTimeManaged) {
		t.Fatalf("TrySetGlobalClock(real) after reset = %v, want ErrVirtualTimeManaged", err)
	}
	rec = httptest.NewRecorder()
	h.GetClock(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/clock", nil))
	var clk map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &clk)
	if clk["mode"] != "virtual" {
		t.Fatalf("clock mode after reset = %v", clk["mode"])
	}

	// Scoped resets are rejected without touching source or local state.
	for _, q := range []string{"?service=pubsub", "?account=proj", "?services=pubsub,storage"} {
		rec = httptest.NewRecorder()
		h.Reset(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/reset"+q, nil))
		if rec.Code != http.StatusConflict || decodeVTError(t, rec).Code != virtualtime.CodeManaged {
			t.Fatalf("scoped reset %s = %d %s, want 409 VirtualTimeManaged", q, rec.Code, rec.Body.String())
		}
	}
	if resets.Load() != 1 {
		t.Fatalf("scoped reset mutated local state")
	}
	auth.mu.Lock()
	resetCalls = auth.resetCalls
	auth.mu.Unlock()
	if resetCalls != 1 {
		t.Fatalf("scoped reset called source reset %d time(s), want 1 total", resetCalls)
	}

	// Source reset failure leaves local state and identity untouched.
	auth.failReset.Store(true)
	rec = httptest.NewRecorder()
	h.Reset(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/reset", nil))
	if rec.Code != http.StatusServiceUnavailable || decodeVTError(t, rec).Code != virtualtime.CodeUnavailable {
		t.Fatalf("failing source reset = %d %s, want 503 VirtualTimeUnavailable", rec.Code, rec.Body.String())
	}
	if resets.Load() != 1 {
		t.Fatal("source reset failure mutated local state")
	}
	_, incAfterFail := client.Identity()
	if incAfterFail != inc {
		t.Fatalf("incarnation changed on failed reset: %q -> %q", inc, incAfterFail)
	}
	if !clock.Now().Equal(vtHeld) {
		t.Fatalf("clock changed on failed reset: %v", clock.Now())
	}
}

// barrierCheckingResetter verifies the persistence barrier write lock is held.
type barrierCheckingResetter struct {
	barrier *snapshot.Barrier
	calls   atomic.Int32
	blocked atomic.Bool
}

func (r *barrierCheckingResetter) Reset(context.Context) {
	r.calls.Add(1)
	if _, ok := r.barrier.TryReadBegin(); !ok {
		r.blocked.Store(true)
	}
}

func TestVirtualTimeResetHoldsPersistenceBarrier(t *testing.T) {
	auth := newFakeAuthority(t)
	vt, _, _, _ := newAttachedIntegration(t, auth)
	h := NewHandler()
	h.SetVirtualTime(vt)
	barrier := snapshot.NewBarrier()
	h.SetBarrier(barrier)
	rs := &barrierCheckingResetter{barrier: barrier}
	h.RegisterResetter(rs)
	rec := httptest.NewRecorder()
	h.Reset(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/reset", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("reset status = %d: %s", rec.Code, rec.Body.String())
	}
	if rs.calls.Load() != 1 || !rs.blocked.Load() {
		t.Fatalf("resetter calls=%d barrier_blocked=%v, want 1/true", rs.calls.Load(), rs.blocked.Load())
	}
}

// barrierCheckingHook verifies post-restore/plugin hooks run under the held
// admin persistence barrier.
type barrierCheckingHook struct {
	barrier *snapshot.Barrier
	calls   atomic.Int32
	blocked atomic.Bool
}

func (h *barrierCheckingHook) Name() string { return "barrier-check" }
func (h *barrierCheckingHook) OnRestore(context.Context) error {
	h.calls.Add(1)
	if _, ok := h.barrier.TryReadBegin(); !ok {
		h.blocked.Store(true)
	}
	return nil
}

func TestVirtualTimeExportImportSnapshotRevertRoundTrip(t *testing.T) {
	auth := newFakeAuthority(t)
	auth.addPendingTimer("participant-a", "timer-1", "gcp-kms", vtHeld.Add(time.Hour))
	vt, owner, client, _ := newAttachedIntegration(t, auth)
	h := NewHandler()
	h.SetVirtualTime(vt)
	barrier := snapshot.NewBarrier()
	h.SetBarrier(barrier)
	hook := &barrierCheckingHook{barrier: barrier}
	h.RegisterPostRestoreHook(hook)
	dir := t.TempDir()
	h.SetDataDir(dir)
	store := &mapSnapshotter{data: map[string]any{"key": "value"}}
	h.RegisterSnapshotter("stub", store)
	h.RegisterResetter(store)
	h.RegisterSnapshotter("empty", &mapSnapshotter{empty: true})
	h.RegisterResetter(&mapSnapshotter{empty: true})

	if got := clock.Now(); !got.Equal(vtHeld) {
		t.Fatalf("initial virtual clock = %v, want %v", got, vtHeld)
	}
	if len(client.PendingTimers()) != 1 {
		t.Fatalf("initial pending timers = %d, want 1", len(client.PendingTimers()))
	}

	// Export includes sanitized virtual-time metadata and no secret material.
	rec := httptest.NewRecorder()
	h.Export(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/export", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("export status = %d: %s", rec.Code, rec.Body.String())
	}
	entries := tarEntries(t, rec.Body.Bytes())
	rawMeta, ok := entries[VirtualTimeMetadataFilename]
	if !ok {
		t.Fatalf("export missing %s: entries=%v", VirtualTimeMetadataFilename, len(entries))
	}
	assertSecretRedacted(t, rec.Body.Bytes())
	var meta virtualtime.VirtualTimeMetadata
	if err := json.Unmarshal([]byte(rawMeta), &meta); err != nil {
		t.Fatalf("parse exported metadata: %v", err)
	}
	if meta.Schema != virtualtime.MetadataSchema || meta.ProtocolVersion != virtualtime.ProtocolVersion ||
		meta.WorldID != "world-a" || meta.ParticipantID != "participant-a" || meta.Epoch != "E1" {
		t.Fatalf("export metadata binding = %+v", meta)
	}
	if !meta.CommittedTime.Time.Equal(vtHeld) {
		t.Fatalf("export committed_time = %v, want %v", meta.CommittedTime, vtHeld)
	}
	if len(meta.Timers) != 1 || meta.Timers[0].TimerID != "timer-1" || meta.Timers[0].OwnerID != "gcp-kms" {
		t.Fatalf("export timers = %+v", meta.Timers)
	}
	if strings.Contains(rawMeta, "tok-secret-must-not-leak") {
		t.Fatalf("export metadata leaked token: %s", rawMeta)
	}
	if !clock.Now().Equal(vtHeld) {
		t.Fatal("export changed the virtual clock")
	}

	// Named snapshot create includes the same metadata and snapshot revert
	// restores local state and re-registers restored timers.
	rec = httptest.NewRecorder()
	h.SnapshotCreate(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/snapshot", strings.NewReader(`{"name":"s1"}`)))
	if rec.Code != http.StatusCreated {
		t.Fatalf("snapshot create = %d %s", rec.Code, rec.Body.String())
	}
	store.data = map[string]any{"key": "changed"}
	rec = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/_jaiscloud/snapshot/s1/revert", nil)
	rctx := chi.NewRouteContext()
	rctx.URLParams.Add("name", "s1")
	req = req.WithContext(context.WithValue(req.Context(), chi.RouteCtxKey, rctx))
	h.SnapshotRevert(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("snapshot revert = %d %s", rec.Code, rec.Body.String())
	}
	if store.data["key"] != "value" {
		t.Fatalf("store after snapshot revert = %v, want restored value", store.data)
	}
	auth.mu.Lock()
	resetCalls := auth.resetCalls
	registerCalls := auth.registerCalls
	auth.mu.Unlock()
	if resetCalls == 0 || registerCalls == 0 {
		t.Fatalf("snapshot revert resetCalls=%d registerCalls=%d, want both >0", resetCalls, registerCalls)
	}
	_, newInc := client.Identity()
	if newInc == "" || newInc == "I1" {
		t.Fatalf("incarnation after snapshot revert = %q, want new incarnation", newInc)
	}
	if got := len(client.PendingTimers()); got != 1 {
		t.Fatalf("pending timers after snapshot revert = %d, want 1", got)
	}
	auth.mu.Lock()
	count := len(auth.timers["participant-a"])
	auth.mu.Unlock()
	if count != 1 {
		t.Fatalf("authority timers after snapshot revert = %d, want 1", count)
	}
	if owner.State() != virtualtime.StateHealthyIdle || !clock.Now().Equal(vtHeld) {
		t.Fatalf("state/clock after snapshot revert = %s/%v", owner.State(), clock.Now())
	}
	if hook.calls.Load() == 0 || !hook.blocked.Load() {
		t.Fatalf("post-restore hook calls=%d barrier_blocked=%v, want >0/true", hook.calls.Load(), hook.blocked.Load())
	}

	// Past-due restored timers are rejected (422 TimerInPast) with no source
	// reset or local mutation.
	resetBefore := resetCalls
	store.data = map[string]any{"key": "pre-past"}
	pastMeta := meta
	pastMeta.Timers = []virtualtime.TimerManifest{{
		TimerID: "past-timer", OwnerID: "gcp-kms",
		DueTime: virtualtime.NewTimestamp(vtHeld.Add(-time.Second)),
		State:   "pending",
	}}
	body, _ := json.Marshal(SnapshotEnvelope{
		SchemaVersion: version.CodeSnapshotVersion,
		Cloud:         "aws",
		Stores:        map[string]json.RawMessage{"stub": json.RawMessage(`{"key":"imported"}`)},
		VirtualTime:   &pastMeta,
	})
	rec = httptest.NewRecorder()
	h.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import?reset_first=true", bytes.NewReader(body)))
	if rec.Code != http.StatusUnprocessableEntity || decodeVTError(t, rec).Code != virtualtime.CodeTimerInPast {
		t.Fatalf("past timer import = %d %s, want 422 TimerInPast", rec.Code, rec.Body.String())
	}
	auth.mu.Lock()
	resetAfter := auth.resetCalls
	auth.mu.Unlock()
	if resetAfter != resetBefore || store.data["key"] != "pre-past" {
		t.Fatalf("past timer rejection mutated state: resetCalls %d->%d data=%v", resetBefore, resetAfter, store.data)
	}

	// World mismatch is rejected before mutation.
	wrongWorld := meta
	wrongWorld.WorldID = "world-b"
	wrongWorld.Timers = []virtualtime.TimerManifest{}
	body, _ = json.Marshal(SnapshotEnvelope{
		SchemaVersion: version.CodeSnapshotVersion,
		Cloud:         "aws",
		Stores:        map[string]json.RawMessage{"stub": json.RawMessage(`{"key":"imported"}`)},
		VirtualTime:   &wrongWorld,
	})
	rec = httptest.NewRecorder()
	h.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import?reset_first=true", bytes.NewReader(body)))
	if rec.Code != http.StatusConflict || decodeVTError(t, rec).Code != virtualtime.CodeWorldMismatch {
		t.Fatalf("world mismatch import = %d %s, want 409 WorldMismatch", rec.Code, rec.Body.String())
	}
	if store.data["key"] != "pre-past" {
		t.Fatalf("world mismatch mutated local state: %v", store.data)
	}
}

// flakySnapshotter fails the first Restore call after a reset/import so the
// virtual import rollback path is exercised, then restores normally.
type flakySnapshotter struct {
	mu       sync.Mutex
	data     map[string]any
	failNext bool
	resets   int
	restores int
}

func (f *flakySnapshotter) Snapshot(_ context.Context, w io.Writer) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return json.NewEncoder(w).Encode(f.data)
}
func (f *flakySnapshotter) Restore(_ context.Context, r io.Reader) error {
	var out map[string]any
	if err := json.NewDecoder(r).Decode(&out); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.restores++
	if f.failNext && f.restores == 1 {
		return errors.New("restore boom")
	}
	f.data = out
	return nil
}
func (f *flakySnapshotter) IsEmpty(context.Context) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.data) == 0, nil
}
func (f *flakySnapshotter) Reset(context.Context) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.resets++
	f.data = map[string]any{}
}

func TestVirtualTimeImportRollbackRestoresPriorStateAndTimers(t *testing.T) {
	auth := newFakeAuthority(t)
	auth.addPendingTimer("participant-a", "prior-timer", "gcp-kms", vtHeld.Add(time.Hour))
	vt, owner, client, cfg := newAttachedIntegration(t, auth)
	h := NewHandler()
	h.SetVirtualTime(vt)
	h.SetBarrier(snapshot.NewBarrier())
	dir := t.TempDir()
	h.SetDataDir(dir)
	store := &flakySnapshotter{data: map[string]any{"key": "prior"}, failNext: true}
	h.RegisterSnapshotter("stub", store)
	h.RegisterResetter(store)

	meta := virtualtime.VirtualTimeMetadata{
		Schema:          virtualtime.MetadataSchema,
		ProtocolVersion: virtualtime.ProtocolVersion,
		WorldID:         cfg.WorldID,
		ParticipantID:   cfg.ParticipantID,
		Epoch:           "E1",
		CommittedTime:   virtualtime.NewTimestamp(vtHeld),
		Timers: []virtualtime.TimerManifest{{
			TimerID: "restored-timer", OwnerID: "gcp-kms",
			DueTime: virtualtime.NewTimestamp(vtHeld.Add(time.Hour)),
			State:   "pending",
		}},
	}
	body, _ := json.Marshal(SnapshotEnvelope{
		SchemaVersion: version.CodeSnapshotVersion,
		Cloud:         "aws",
		Stores:        map[string]json.RawMessage{"stub": json.RawMessage(`{"key":"imported"}`)},
		VirtualTime:   &meta,
	})
	rec := httptest.NewRecorder()
	h.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import?reset_first=true", bytes.NewReader(body)))
	if rec.Code != http.StatusServiceUnavailable || decodeVTError(t, rec).Code != virtualtime.CodeIncomplete {
		t.Fatalf("failing import status = %d, want 503 VirtualTimeIncomplete: %s", rec.Code, rec.Body.String())
	}
	store.mu.Lock()
	got := fmt.Sprint(store.data["key"])
	resets := store.resets
	store.mu.Unlock()
	if got != "prior" {
		t.Fatalf("rollback store data = %v, want prior", store.data)
	}
	if resets < 2 {
		t.Fatalf("store resets = %d, want reset_first + rollback reset", resets)
	}
	if len(client.PendingTimers()) != 1 || client.PendingTimers()[0].TimerID != "prior-timer" {
		t.Fatalf("pending timers after rollback = %+v, want prior-timer", client.PendingTimers())
	}
	if auth.timerCount("participant-a") != 1 {
		t.Fatalf("authority timers after rollback = %d, want 1 prior timer", auth.timerCount("participant-a"))
	}
	if owner.State() != virtualtime.StateHealthyIdle || !clock.Now().Equal(vtHeld) {
		t.Fatalf("state/clock after rollback = %s/%v", owner.State(), clock.Now())
	}

	// Source unavailable fails before any local mutation.
	auth.failReset.Store(true)
	store.mu.Lock()
	store.failNext = false
	store.data = map[string]any{"key": "pre-source-fail"}
	restoresBefore := store.restores
	store.mu.Unlock()
	rec = httptest.NewRecorder()
	h.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import?reset_first=true", bytes.NewReader(body)))
	if rec.Code != http.StatusServiceUnavailable || decodeVTError(t, rec).Code != virtualtime.CodeUnavailable {
		t.Fatalf("source unavailable import = %d %s, want 503 VirtualTimeUnavailable", rec.Code, rec.Body.String())
	}
	store.mu.Lock()
	dataAfter := fmt.Sprint(store.data["key"])
	store.mu.Unlock()
	if dataAfter != "pre-source-fail" {
		t.Fatalf("source failure mutated local store: %v", dataAfter)
	}
	if store.restores != restoresBefore {
		t.Fatal("source failure ran a local restore")
	}
}

func TestVirtualTimeLifecycleIsolationAndRedaction(t *testing.T) {
	auth := newFakeAuthority(t)
	auth.addPendingTimer("participant-a", "timer-a", "gcp-kms", vtHeld.Add(time.Hour))
	auth.addPendingTimer("participant-b", "timer-b", "gcp-kms", vtHeld.Add(2*time.Hour))
	vtA, owner, clientA, _ := newAttachedIntegrationFor(t, auth, "participant-a")
	cfgB := virtualtime.Config{
		SourceURL:             auth.server.URL,
		WorldID:               "world-a",
		ParticipantID:         "participant-b",
		Token:                 "tok-secret-must-not-leak",
		AllowInsecureLoopback: true,
	}
	clientB, err := virtualtime.NewClient(cfgB,
		virtualtime.WithOwner(owner),
		virtualtime.WithSleep(func(ctx context.Context, d time.Duration) error { return ctx.Err() }),
	)
	if err != nil {
		t.Fatalf("NewClient B: %v", err)
	}
	if err := clientB.Connect(context.Background()); err != nil {
		t.Fatalf("Connect B: %v", err)
	}
	vtB := NewVirtualTimeIntegration(owner, clientB, cfgB)
	hA := NewHandler()
	hA.SetVirtualTime(vtA)
	hA.RegisterResetter(resetterFunc(func(context.Context) {}))
	hB := NewHandler()
	hB.SetVirtualTime(vtB)
	hB.RegisterResetter(resetterFunc(func(context.Context) {}))

	if len(clientA.PendingTimers()) != 1 || len(clientB.PendingTimers()) != 1 {
		t.Fatalf("initial timers A=%d B=%d, want 1/1", len(clientA.PendingTimers()), len(clientB.PendingTimers()))
	}
	_, incBBefore := clientB.Identity()

	rec := httptest.NewRecorder()
	hA.Reset(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/reset", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("reset A = %d %s", rec.Code, rec.Body.String())
	}
	if len(clientA.PendingTimers()) != 0 {
		t.Fatalf("A timers after reset = %d, want 0", len(clientA.PendingTimers()))
	}
	if auth.timerCount("participant-a") != 0 || auth.timerCount("participant-b") != 1 {
		t.Fatalf("authority timers after A reset = A:%d B:%d, want 0/1", auth.timerCount("participant-a"), auth.timerCount("participant-b"))
	}
	if len(clientB.PendingTimers()) != 1 || clientB.PendingTimers()[0].TimerID != "timer-b" {
		t.Fatalf("B timers changed by A reset: %+v", clientB.PendingTimers())
	}
	_, incBAfter := clientB.Identity()
	if incBAfter != incBBefore {
		t.Fatalf("B incarnation changed by A reset: %q -> %q", incBBefore, incBAfter)
	}
	auth.mu.Lock()
	paths := append([]string(nil), auth.resetPaths...)
	auth.mu.Unlock()
	if len(paths) != 1 || paths[0] != "/v1/participants/participant-a/reset" {
		t.Fatalf("reset paths = %v, want only participant-a", paths)
	}

	// Export A is scoped to A and redacts secrets / other participant details.
	rec = httptest.NewRecorder()
	hA.Export(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/export", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("A export = %d %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if strings.Contains(body, "tok-secret-must-not-leak") {
		t.Fatal("A export leaked bearer token")
	}
	if strings.Contains(body, "timer-b") || strings.Contains(body, "participant-b") {
		t.Fatal("A export leaked another participant's metadata")
	}
	entries := tarEntries(t, rec.Body.Bytes())
	var metaA virtualtime.VirtualTimeMetadata
	if err := json.Unmarshal([]byte(entries[VirtualTimeMetadataFilename]), &metaA); err != nil {
		t.Fatalf("parse A export metadata: %v", err)
	}
	if metaA.ParticipantID != "participant-a" || len(metaA.Timers) != 0 {
		t.Fatalf("A export metadata leaked/unexpected: %+v", metaA)
	}
	// Doctor B also redacts the token and reports B's identity.
	rec = httptest.NewRecorder()
	hB.Doctor(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/doctor", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("doctor B = %d", rec.Code)
	}
	assertSecretRedacted(t, rec.Body.Bytes())
	var docB map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &docB)
	vtb, _ := docB["virtual_time"].(map[string]any)
	if vtb["participant_id"] != "participant-b" {
		t.Fatalf("doctor B virtual_time participant = %v", vtb["participant_id"])
	}

	// Importing participant A's export into participant B is rejected with
	// ParticipantMismatch and does not reset B or cancel B's timers.
	auth.mu.Lock()
	resetCallsBefore := auth.resetCalls
	auth.mu.Unlock()
	rec = httptest.NewRecorder()
	hA.Export(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/export", nil))
	exportA := append([]byte(nil), rec.Body.Bytes()...)
	rec = httptest.NewRecorder()
	hB.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import?reset_first=true", bytes.NewReader(exportA)))
	if rec.Code != http.StatusConflict || decodeVTError(t, rec).Code != virtualtime.CodeParticipantMismatch {
		t.Fatalf("cross-participant import = %d %s, want 409 ParticipantMismatch", rec.Code, rec.Body.String())
	}
	auth.mu.Lock()
	resetCallsAfter := auth.resetCalls
	auth.mu.Unlock()
	if resetCallsAfter != resetCallsBefore {
		t.Fatal("cross-participant import reset the source participant")
	}
	if auth.timerCount("participant-b") != 1 {
		t.Fatalf("B timers after rejected import = %d, want 1", auth.timerCount("participant-b"))
	}
}

// flakySnapshotter helper is used by rollback tests above; ensure Stringer not unused.
var _ = fmt.Sprint

type countedSnapshotter struct{ restores *atomic.Int32 }

func (s *countedSnapshotter) Snapshot(context.Context, io.Writer) error { return nil }
func (s *countedSnapshotter) Restore(context.Context, io.Reader) error {
	s.restores.Add(1)
	return nil
}
func (s *countedSnapshotter) IsEmpty(context.Context) (bool, error) { return true, nil }
func (s *countedSnapshotter) Reset(context.Context)                 {}

func TestDefaultModeAdminOutputsUnchanged(t *testing.T) {
	h := NewHandler()
	h.SetMeta(HandlerMeta{Cloud: "aws", Version: "test"})
	if h.VirtualEnabled() {
		t.Fatal("default handler must not report virtual enabled")
	}
	rec := httptest.NewRecorder()
	h.Health(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/health", nil))
	if rec.Code != http.StatusOK || rec.Body.String() != "{\"status\":\"ok\"}\n" {
		t.Fatalf("default health = %d %q", rec.Code, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	h.Doctor(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/doctor", nil))
	var doc map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if _, ok := doc["virtual_time"]; ok {
		t.Fatalf("default doctor must not include virtual_time: %v", doc)
	}
	rec = httptest.NewRecorder()
	h.GetClock(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/clock", nil))
	var clk map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &clk)
	if clk["mode"] != "real" {
		t.Fatalf("default clock mode = %v, want real", clk["mode"])
	}
	rec = httptest.NewRecorder()
	h.Ready(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/ready", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("default ready status = %d, want 404", rec.Code)
	}
	// Default SetClock still works.
	rec = httptest.NewRecorder()
	h.SetClock(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/clock", bytes.NewReader([]byte(`{"mode":"fixed","time":"2026-12-21T00:00:00Z"}`))))
	if rec.Code != http.StatusNoContent {
		t.Fatalf("default SetClock status = %d: %s", rec.Code, rec.Body.String())
	}
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	if !clock.Now().Equal(vtHeld) {
		t.Fatalf("default fixed clock = %v, want %v", clock.Now(), vtHeld)
	}
}
