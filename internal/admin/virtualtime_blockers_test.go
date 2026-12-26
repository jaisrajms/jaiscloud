package admin

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/persistence/snapshot"
	"jaiscloud/internal/persistence/version"
	"jaiscloud/internal/virtualtime"

	schedulercore "jaiscloud/internal/gcp/service/scheduler"
	schedstore "jaiscloud/internal/gcp/store/scheduler"
)

type errorResetter struct {
	calls int
	err   error
}

func (e *errorResetter) Reset(context.Context) {}
func (e *errorResetter) ResetContext(context.Context) error {
	e.calls++
	return e.err
}

type failingBlobStore struct{}

func (failingBlobStore) CreateSnapshot(_ context.Context, tw *tar.Writer) error {
	data := []byte("partial-blob")
	if err := tw.WriteHeader(&tar.Header{Name: "blobs/partial", Mode: 0o600, Size: int64(len(data))}); err != nil {
		return err
	}
	_, _ = tw.Write(data)
	return errors.New("blob snapshot failed")
}
func (failingBlobStore) RestoreSnapshot(context.Context, *tar.Reader) error { return nil }

type failingDP struct{}

func (failingDP) Name() string { return "failing" }
func (failingDP) CreateSnapshot(_ context.Context, tw *tar.Writer, _ bool) error {
	data := []byte("partial-dp")
	if err := tw.WriteHeader(&tar.Header{Name: "dataplanes/failing/partial", Mode: 0o600, Size: int64(len(data))}); err != nil {
		return err
	}
	_, _ = tw.Write(data)
	return errors.New("dataplane snapshot failed")
}
func (failingDP) InspectSnapshot(context.Context, string) (map[string]any, error) {
	return map[string]any{"valid": true}, nil
}
func (failingDP) ValidateRestore(context.Context, string, bool) error { return nil }
func (failingDP) Restore(context.Context, string) error               { return nil }
func (failingDP) CleanupRestore(context.Context)                      {}

type ownerFlipSnapshotter struct{ owner *virtualtime.Owner }

func (s *ownerFlipSnapshotter) Snapshot(_ context.Context, w io.Writer) error {
	_, _ = w.Write([]byte(`{"k":"v"}`))
	_ = s.owner.MarkLost(virtualtime.CodeUnavailable, "injected metadata failure")
	return nil
}
func (s *ownerFlipSnapshotter) Restore(context.Context, io.Reader) error { return nil }
func (s *ownerFlipSnapshotter) IsEmpty(context.Context) (bool, error)    { return false, nil }

func TestVirtualTimeResetPropagatesLocalResetErrors(t *testing.T) {
	auth := newFakeAuthority(t)
	vt, owner, _, _ := newAttachedIntegration(t, auth)
	h := NewHandler()
	h.SetVirtualTime(vt)
	rs := &errorResetter{err: errors.New("local reset exploded")}
	h.RegisterResetter(rs)

	rec := httptest.NewRecorder()
	h.Reset(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/reset", nil))
	if rec.Code != http.StatusServiceUnavailable || decodeVTError(t, rec).Code != virtualtime.CodeIncomplete {
		t.Fatalf("reset with failing local resetter = %d %s, want 503 VirtualTimeIncomplete", rec.Code, rec.Body.String())
	}
	if rs.calls != 1 {
		t.Fatalf("error resetter calls = %d, want 1", rs.calls)
	}
	if owner.State() != virtualtime.StateIncomplete {
		t.Fatalf("owner state = %s, want incomplete after aborted reset", owner.State())
	}
	doc := httptest.NewRecorder()
	h.Doctor(doc, httptest.NewRequest(http.MethodGet, "/_jaiscloud/doctor", nil))
	if !strings.Contains(doc.Body.String(), "operator recovery") {
		t.Fatalf("doctor missing recovery instructions: %s", doc.Body.String())
	}
}

func TestVirtualTimeResetPropagatesVirtualStateHookError(t *testing.T) {
	auth := newFakeAuthority(t)
	vt, owner, _, _ := newAttachedIntegration(t, auth)
	h := NewHandler()
	h.SetVirtualTime(vt)
	h.RegisterVirtualStateResetter("engine", func(context.Context) error {
		return errors.New("timer cancel failed")
	})
	rec := httptest.NewRecorder()
	h.Reset(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/reset", nil))
	if rec.Code != http.StatusServiceUnavailable || decodeVTError(t, rec).Code != virtualtime.CodeIncomplete {
		t.Fatalf("reset with failing virtual hook = %d %s, want 503 VirtualTimeIncomplete", rec.Code, rec.Body.String())
	}
	if owner.State() != virtualtime.StateIncomplete {
		t.Fatalf("owner state = %s, want incomplete", owner.State())
	}
}

func TestVirtualTimeSessionPersistenceFailureFailsResetAndImport(t *testing.T) {
	t.Run("reset", func(t *testing.T) {
		auth := newFakeAuthority(t)
		vt, owner, _, _ := newAttachedIntegration(t, auth)
		h := NewHandler()
		h.SetVirtualTime(vt)
		h.RegisterResetter(resetterFunc(func(context.Context) {}))
		vt.SetSessionRecorder(func(string, string) error { return errors.New("session disk full") })
		rec := httptest.NewRecorder()
		h.Reset(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/reset", nil))
		if rec.Code != http.StatusServiceUnavailable || decodeVTError(t, rec).Code != virtualtime.CodeIncomplete {
			t.Fatalf("reset with session disk failure = %d %s, want 503 VirtualTimeIncomplete", rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), "session disk full") || !strings.Contains(strings.ToLower(rec.Body.String()), "recovery") {
			t.Fatalf("reset error lacks persistence failure/recovery instructions: %s", rec.Body.String())
		}
		if owner.State() != virtualtime.StateIncomplete {
			t.Fatalf("owner state = %s, want incomplete", owner.State())
		}
	})
	t.Run("import", func(t *testing.T) {
		auth := newFakeAuthority(t)
		vt, owner, _, cfg := newAttachedIntegration(t, auth)
		h := NewHandler()
		h.SetVirtualTime(vt)
		store := &mapSnapshotter{empty: true}
		h.RegisterSnapshotter("stub", store)
		h.RegisterResetter(store)
		meta := virtualtime.VirtualTimeMetadata{
			Schema:          virtualtime.MetadataSchema,
			ProtocolVersion: virtualtime.ProtocolVersion,
			WorldID:         cfg.WorldID,
			ParticipantID:   cfg.ParticipantID,
			Epoch:           "E1",
			CommittedTime:   virtualtime.NewTimestamp(vtHeld),
			Timers:          []virtualtime.TimerManifest{},
		}
		body, _ := json.Marshal(SnapshotEnvelope{
			SchemaVersion: version.CodeSnapshotVersion,
			Cloud:         "aws",
			Stores:        map[string]json.RawMessage{"stub": json.RawMessage(`{"key":"imported"}`)},
			VirtualTime:   &meta,
		})
		vt.SetSessionRecorder(func(string, string) error { return errors.New("session import disk full") })
		rec := httptest.NewRecorder()
		h.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import", bytes.NewReader(body)))
		if rec.Code != http.StatusServiceUnavailable || decodeVTError(t, rec).Code != virtualtime.CodeIncomplete {
			t.Fatalf("import with session disk failure = %d %s, want 503 VirtualTimeIncomplete", rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), "session import disk full") || !strings.Contains(strings.ToLower(rec.Body.String()), "recovery") {
			t.Fatalf("import error lacks persistence failure/recovery instructions: %s", rec.Body.String())
		}
		if owner.State() != virtualtime.StateIncomplete {
			t.Fatalf("owner state = %s, want incomplete", owner.State())
		}
	})
}

func TestVirtualTimeExportFailuresNeverReturnPartial200(t *testing.T) {
	isGzip := func(b []byte) bool { return len(b) >= 2 && b[0] == 0x1f && b[1] == 0x8b }

	t.Run("blob failure", func(t *testing.T) {
		auth := newFakeAuthority(t)
		vt, _, _, _ := newAttachedIntegration(t, auth)
		h := NewHandler()
		h.SetVirtualTime(vt)
		h.RegisterSnapshotter("stub", &mapSnapshotter{data: map[string]any{"k": "v"}})
		h.RegisterBlobStore(failingBlobStore{})
		rec := httptest.NewRecorder()
		h.Export(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/export", nil))
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("blob failure export = %d %s, want 500", rec.Code, rec.Body.String())
		}
		if isGzip(rec.Body.Bytes()) || !strings.Contains(rec.Body.String(), "blob snapshot failed") {
			t.Fatalf("blob failure returned partial archive: %q", rec.Body.String())
		}
	})
	t.Run("dataplane failure", func(t *testing.T) {
		auth := newFakeAuthority(t)
		vt, _, _, _ := newAttachedIntegration(t, auth)
		h := NewHandler()
		h.SetVirtualTime(vt)
		h.RegisterSnapshotter("stub", &mapSnapshotter{data: map[string]any{"k": "v"}})
		h.RegisterDataPlaneSnapshotter(failingDP{})
		rec := httptest.NewRecorder()
		h.Export(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/export", nil))
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("dataplane failure export = %d %s, want 500", rec.Code, rec.Body.String())
		}
		if isGzip(rec.Body.Bytes()) || !strings.Contains(rec.Body.String(), "dataplane snapshot failed") {
			t.Fatalf("dataplane failure returned partial archive: %q", rec.Body.String())
		}
	})
	t.Run("metadata failure", func(t *testing.T) {
		auth := newFakeAuthority(t)
		vt, owner, _, _ := newAttachedIntegration(t, auth)
		h := NewHandler()
		h.SetVirtualTime(vt)
		h.RegisterSnapshotter("flip", &ownerFlipSnapshotter{owner: owner})
		// Snapshot callback flips owner to lost after ValidateExport passed, so
		// metadata generation fails inside the archive build.
		rec := httptest.NewRecorder()
		h.Export(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/export", nil))
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("metadata failure export = %d %s, want 503", rec.Code, rec.Body.String())
		}
		if isGzip(rec.Body.Bytes()) {
			t.Fatalf("metadata failure returned partial archive: %q", rec.Body.String())
		}
		if e := decodeVTError(t, rec); e.Code != virtualtime.CodeUnavailable {
			t.Fatalf("metadata failure code = %s, want VirtualTimeUnavailable", e.Code)
		}
	})
}

func TestVirtualTimeStateMetadataPreflight(t *testing.T) {
	auth := newFakeAuthority(t)
	vt, _, _, cfg := newAttachedIntegration(t, auth)
	ctx := context.Background()

	// Missing metadata fails closed.
	if err := vt.ValidateStateMetadata(ctx, nil); virtualtime.ErrorCode(err) != virtualtime.CodeRecoveryRequired {
		t.Fatalf("missing state metadata err = %v, want RecoveryRequired", err)
	}
	valid := virtualtime.VirtualTimeMetadata{
		Schema:          virtualtime.MetadataSchema,
		ProtocolVersion: virtualtime.ProtocolVersion,
		WorldID:         cfg.WorldID,
		ParticipantID:   cfg.ParticipantID,
		Epoch:           "E1",
		CommittedTime:   virtualtime.NewTimestamp(vtHeld),
		Timers: []virtualtime.TimerManifest{{
			TimerID: "t1", OwnerID: "gcp-kms",
			DueTime: virtualtime.NewTimestamp(vtHeld.Add(time.Hour)), State: "pending",
		}},
	}
	raw, _ := json.Marshal(valid)
	if err := vt.ValidateStateMetadata(ctx, raw); err != nil {
		t.Fatalf("valid state metadata rejected: %v", err)
	}
	badWorld := valid
	badWorld.WorldID = "world-other"
	raw, _ = json.Marshal(badWorld)
	if err := vt.ValidateStateMetadata(ctx, raw); virtualtime.ErrorCode(err) != virtualtime.CodeWorldMismatch {
		t.Fatalf("world mismatch state metadata err = %v", err)
	}
	badEpoch := valid
	badEpoch.Epoch = "E-other"
	raw, _ = json.Marshal(badEpoch)
	if err := vt.ValidateStateMetadata(ctx, raw); virtualtime.ErrorCode(err) != virtualtime.CodeEpochMismatch {
		t.Fatalf("epoch mismatch state metadata err = %v", err)
	}
	past := valid
	past.Timers = []virtualtime.TimerManifest{{
		TimerID: "past", OwnerID: "gcp-kms",
		DueTime: virtualtime.NewTimestamp(vtHeld.Add(-time.Second)), State: "pending",
	}}
	raw, _ = json.Marshal(past)
	if err := vt.ValidateStateMetadata(ctx, raw); virtualtime.ErrorCode(err) != virtualtime.CodeTimerInPast {
		t.Fatalf("past timer state metadata err = %v", err)
	}
}

func TestVirtualTimeRealSchedulerEngineResetAndTimerFailure(t *testing.T) {
	auth := newFakeAuthority(t)
	vt, owner, client, _ := newAttachedIntegration(t, auth)
	schedStore := schedstore.NewMemoryStore()
	engine := schedulercore.NewEngine(schedStore, schedulercore.NewRunner(nil))
	engine.SetEffectBoundary(client.Boundary())
	schedStore.SetEffectBoundary(client.Boundary())
	if err := engine.SetVirtualTimerContext(context.Background(), client); err != nil {
		t.Fatalf("scheduler SetVirtualTimerContext: %v", err)
	}
	svc := schedulercore.NewService(schedStore)
	svc.SetEngine(engine)
	createJob := func(name string) {
		t.Helper()
		_, err := svc.CreateJob(context.Background(), "proj", "us-central1", schedstore.Job{
			Name: name, Schedule: "* * * * *", TimeZone: "UTC",
			Target: schedstore.TargetHTTP,
			HTTP:   &schedstore.HttpTarget{URI: "http://127.0.0.1:1/", HTTPMethod: "GET"},
		})
		if err != nil {
			t.Fatalf("scheduler CreateJob: %v", err)
		}
	}
	createJob("j1")
	if len(client.PendingTimers()) != 1 {
		t.Fatalf("scheduler pending timers = %d, want 1", len(client.PendingTimers()))
	}

	h := NewHandler()
	h.SetVirtualTime(vt)
	h.SetBarrier(snapshot.NewBarrier())
	svcSnap := svc
	h.RegisterResetter(svcSnap)
	h.RegisterSnapshotter("scheduler", schedStore)

	// Real engine reset cancels its tracked timer and clears scheduler state.
	rec := httptest.NewRecorder()
	h.Reset(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/reset", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("real engine reset = %d %s", rec.Code, rec.Body.String())
	}
	if auth.cancelCalls == 0 {
		t.Fatal("real scheduler engine ResetVirtualState was not invoked")
	}
	if _, err := schedStore.GetJob(context.Background(), "proj", "us-central1", "j1"); !errors.Is(err, schedstore.ErrNoSuchJob) {
		t.Fatalf("scheduler job after reset err = %v, want ErrNoSuchJob", err)
	}

	// Timer cancellation failure from the real engine surfaces as a typed
	// incomplete reset, never 200.
	createJob("j2")
	auth.failCancel.Store(true)
	rec = httptest.NewRecorder()
	h.Reset(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/reset", nil))
	if rec.Code != http.StatusServiceUnavailable || decodeVTError(t, rec).Code != virtualtime.CodeIncomplete {
		t.Fatalf("real engine cancel failure reset = %d %s, want 503 VirtualTimeIncomplete", rec.Code, rec.Body.String())
	}
	if owner.State() != virtualtime.StateIncomplete {
		t.Fatalf("owner state after real engine reset failure = %s, want incomplete", owner.State())
	}
	_ = clock.Now()
}

func TestVirtualTimeRealSchedulerExportImportRoundTrip(t *testing.T) {
	auth := newFakeAuthority(t)
	vt, _, client, _ := newAttachedIntegration(t, auth)
	schedStore := schedstore.NewMemoryStore()
	engine := schedulercore.NewEngine(schedStore, schedulercore.NewRunner(nil))
	engine.SetEffectBoundary(client.Boundary())
	schedStore.SetEffectBoundary(client.Boundary())
	if err := engine.SetVirtualTimerContext(context.Background(), client); err != nil {
		t.Fatalf("scheduler SetVirtualTimerContext: %v", err)
	}
	svc := schedulercore.NewService(schedStore)
	svc.SetEngine(engine)
	if _, err := svc.CreateJob(context.Background(), "proj", "us-central1", schedstore.Job{
		Name: "j1", Schedule: "* * * * *", TimeZone: "UTC",
		Target: schedstore.TargetHTTP,
		HTTP:   &schedstore.HttpTarget{URI: "http://127.0.0.1:1/", HTTPMethod: "GET"},
	}); err != nil {
		t.Fatalf("scheduler CreateJob: %v", err)
	}
	h := NewHandler()
	h.SetVirtualTime(vt)
	h.SetBarrier(snapshot.NewBarrier())
	h.RegisterResetter(svc)
	h.RegisterSnapshotter("scheduler", schedStore)

	rec := httptest.NewRecorder()
	h.Export(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/export", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("real engine export = %d %s", rec.Code, rec.Body.String())
	}
	exported := append([]byte(nil), rec.Body.Bytes()...)
	if err := svc.DeleteJob(context.Background(), "proj", "us-central1", "j1"); err != nil {
		t.Fatalf("DeleteJob: %v", err)
	}
	rec = httptest.NewRecorder()
	h.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import?reset_first=true", bytes.NewReader(exported)))
	if rec.Code != http.StatusOK {
		t.Fatalf("real engine import = %d %s", rec.Code, rec.Body.String())
	}
	if _, err := schedStore.GetJob(context.Background(), "proj", "us-central1", "j1"); err != nil {
		t.Fatalf("scheduler job not restored: %v", err)
	}
	if len(client.PendingTimers()) != 1 {
		t.Fatalf("pending timers after real engine import = %d, want 1", len(client.PendingTimers()))
	}
}

type virtualHookFailure struct{ err error }

func (virtualHookFailure) Name() string                      { return "plugin-failing" }
func (f virtualHookFailure) OnRestore(context.Context) error { return f.err }

func TestVirtualTimeImportHookFailureRollsBack(t *testing.T) {
	auth := newFakeAuthority(t)
	auth.addPendingTimer("participant-a", "prior-timer", "gcp-kms", vtHeld.Add(time.Hour))
	vt, owner, client, cfg := newAttachedIntegration(t, auth)
	h := NewHandler()
	h.SetVirtualTime(vt)
	h.SetBarrier(snapshot.NewBarrier())
	store := &mapSnapshotter{data: map[string]any{"key": "prior"}}
	h.RegisterSnapshotter("stub", store)
	h.RegisterResetter(store)
	h.RegisterPostRestoreHook(virtualHookFailure{err: errors.New("plugin restore hook failed")})
	meta := virtualtime.VirtualTimeMetadata{
		Schema:          virtualtime.MetadataSchema,
		ProtocolVersion: virtualtime.ProtocolVersion,
		WorldID:         cfg.WorldID,
		ParticipantID:   cfg.ParticipantID,
		Epoch:           "E1",
		CommittedTime:   virtualtime.NewTimestamp(vtHeld),
		Timers: []virtualtime.TimerManifest{{
			TimerID: "restored-timer", OwnerID: "gcp-kms",
			DueTime: virtualtime.NewTimestamp(vtHeld.Add(time.Hour)), State: "pending",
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
		t.Fatalf("hook failure import = %d %s, want 503 VirtualTimeIncomplete", rec.Code, rec.Body.String())
	}
	if store.data["key"] != "prior" {
		t.Fatalf("hook failure did not restore prior store: %v", store.data)
	}
	if len(client.PendingTimers()) != 1 || client.PendingTimers()[0].TimerID != "prior-timer" {
		t.Fatalf("hook failure did not restore prior timers: %+v", client.PendingTimers())
	}
	if owner.State() != virtualtime.StateHealthyIdle {
		t.Fatalf("owner state after rolled-back hook failure = %s, want healthy_idle", owner.State())
	}
}

func TestVirtualTimeExportSpoolLargeAndFailingWrite(t *testing.T) {
	t.Run("large export streams completed temp file", func(t *testing.T) {
		auth := newFakeAuthority(t)
		vt, _, _, _ := newAttachedIntegration(t, auth)
		h := NewHandler()
		h.SetVirtualTime(vt)
		tmpDir := t.TempDir()
		h.exportTempFile = func() (*os.File, error) {
			return os.CreateTemp(tmpDir, "export-*.tar.gz")
		}
		big := make([]byte, 2<<20)
		var lcg uint32 = 1
		for i := range big {
			lcg = lcg*1664525 + 1013904223
			big[i] = byte('a' + lcg%26)
		}
		h.RegisterSnapshotter("big", &mapSnapshotter{data: map[string]any{"blob": string(big)}})
		rec := httptest.NewRecorder()
		h.Export(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/export", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("large export = %d %s", rec.Code, rec.Body.String())
		}
		if cl := rec.Header().Get("Content-Length"); cl == "" || cl != fmt.Sprintf("%d", rec.Body.Len()) {
			t.Fatalf("Content-Length=%q body=%d", cl, rec.Body.Len())
		}
		if rec.Body.Len() < 1<<20 {
			t.Fatalf("large export body unexpectedly tiny: %d bytes", rec.Body.Len())
		}
		ents, _ := os.ReadDir(tmpDir)
		if len(ents) != 0 {
			t.Fatalf("export temp files not cleaned: %v", ents)
		}
	})
	t.Run("failing spool write never returns 200", func(t *testing.T) {
		auth := newFakeAuthority(t)
		vt, _, _, _ := newAttachedIntegration(t, auth)
		h := NewHandler()
		h.SetVirtualTime(vt)
		tmpDir := t.TempDir()
		h.exportTempFile = func() (*os.File, error) {
			f, err := os.CreateTemp(tmpDir, "export-*.tar.gz")
			if err == nil {
				_ = f.Close() // every subsequent write fails
			}
			return f, err
		}
		h.RegisterSnapshotter("stub", &mapSnapshotter{data: map[string]any{"k": "v"}})
		rec := httptest.NewRecorder()
		h.Export(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/export", nil))
		if rec.Code == http.StatusOK {
			t.Fatalf("failing spool write returned 200 with %d bytes", rec.Body.Len())
		}
		if strings.HasPrefix(rec.Body.String(), "\x1f\x8b") {
			t.Fatalf("failing spool write returned partial archive")
		}
		ents, _ := os.ReadDir(tmpDir)
		if len(ents) != 0 {
			t.Fatalf("failed export temp files not cleaned: %v", ents)
		}
	})
}

func TestVirtualTimeTransientCancelFailureAbortsReset(t *testing.T) {
	auth := newFakeAuthority(t)
	vt, owner, client, _ := newAttachedIntegration(t, auth)
	schedStore := schedstore.NewMemoryStore()
	engine := schedulercore.NewEngine(schedStore, schedulercore.NewRunner(nil))
	engine.SetEffectBoundary(client.Boundary())
	schedStore.SetEffectBoundary(client.Boundary())
	if err := engine.SetVirtualTimerContext(context.Background(), client); err != nil {
		t.Fatalf("scheduler SetVirtualTimerContext: %v", err)
	}
	svc := schedulercore.NewService(schedStore)
	svc.SetEngine(engine)
	if _, err := svc.CreateJob(context.Background(), "proj", "us-central1", schedstore.Job{
		Name: "j1", Schedule: "* * * * *", TimeZone: "UTC",
		Target: schedstore.TargetHTTP,
		HTTP:   &schedstore.HttpTarget{URI: "http://127.0.0.1:1/", HTTPMethod: "GET"},
	}); err != nil {
		t.Fatalf("scheduler CreateJob: %v", err)
	}
	h := NewHandler()
	h.SetVirtualTime(vt)
	h.SetBarrier(snapshot.NewBarrier())
	h.RegisterResetter(svc)
	h.RegisterSnapshotter("scheduler", schedStore)

	// One transient cancellation failure spanning the client's retry budget:
	// the engine exposes both void Reset and ResetVirtualState. Reset must
	// abort with VirtualTimeIncomplete and must not report 200 while the job
	// survives.
	auth.failCancelOnce.Store(3)
	rec := httptest.NewRecorder()
	h.Reset(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/reset", nil))
	if rec.Code != http.StatusServiceUnavailable || decodeVTError(t, rec).Code != virtualtime.CodeIncomplete {
		t.Fatalf("transient cancel failure reset = %d %s, want 503 VirtualTimeIncomplete", rec.Code, rec.Body.String())
	}
	if _, err := schedStore.GetJob(context.Background(), "proj", "us-central1", "j1"); err != nil {
		t.Fatalf("job did not survive aborted reset: %v", err)
	}
	if owner.State() != virtualtime.StateIncomplete {
		t.Fatalf("owner state = %s, want incomplete", owner.State())
	}
	if auth.resetCalls == 0 {
		t.Fatal("source reset was not attempted before local failure")
	}
}

type dualResetPathEngine struct {
	virtualCalls int
	voidCalls    int
	virtualErr   error
}

func (e *dualResetPathEngine) Reset(context.Context) { e.voidCalls++ }
func (e *dualResetPathEngine) ResetVirtualState(context.Context) error {
	e.virtualCalls++
	return e.virtualErr
}

func TestVirtualTimeResetErrorPathBeforeLegacyOrder(t *testing.T) {
	t.Run("virtual failure aborts before legacy reset", func(t *testing.T) {
		auth := newFakeAuthority(t)
		vt, owner, _, _ := newAttachedIntegration(t, auth)
		h := NewHandler()
		h.SetVirtualTime(vt)
		eng := &dualResetPathEngine{virtualErr: errors.New("transient cancel failure")}
		h.RegisterResetter(eng)
		rec := httptest.NewRecorder()
		h.Reset(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/reset", nil))
		if rec.Code != http.StatusServiceUnavailable || decodeVTError(t, rec).Code != virtualtime.CodeIncomplete {
			t.Fatalf("dual-path reset = %d %s, want 503 VirtualTimeIncomplete", rec.Code, rec.Body.String())
		}
		if eng.virtualCalls != 1 {
			t.Fatalf("ResetVirtualState calls = %d, want 1", eng.virtualCalls)
		}
		if eng.voidCalls != 0 {
			t.Fatalf("legacy void Reset ran after virtual failure (%d calls); failure would be masked", eng.voidCalls)
		}
		if owner.State() != virtualtime.StateIncomplete {
			t.Fatalf("owner state = %s, want incomplete", owner.State())
		}
	})
	t.Run("successful virtual reset runs legacy cleanup once", func(t *testing.T) {
		auth := newFakeAuthority(t)
		vt, _, _, _ := newAttachedIntegration(t, auth)
		h := NewHandler()
		h.SetVirtualTime(vt)
		eng := &dualResetPathEngine{}
		h.RegisterResetter(eng)
		if err := resetOneResetter(context.Background(), eng); err != nil {
			t.Fatalf("resetOneResetter: %v", err)
		}
		if eng.virtualCalls != 1 || eng.voidCalls != 1 {
			t.Fatalf("calls virtual=%d void=%d, want each once", eng.virtualCalls, eng.voidCalls)
		}
	})
}
