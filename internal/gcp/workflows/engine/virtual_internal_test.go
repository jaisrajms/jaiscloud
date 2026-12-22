package engine

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	workflowsstore "jaiscloud/internal/gcp/store/workflows"
	"jaiscloud/internal/virtualtime"
)

var wfIntBase = time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)

type wfFakeVT struct {
	mu           sync.Mutex
	registers    []virtualtime.TimerRegisterRequest
	cancels      []string
	timers       map[string]virtualtime.Timer
	registerHook func(virtualtime.TimerRegisterRequest) error
	cancelHook   func(string) error
	boundary     *virtualtime.EffectBoundary
	limits       virtualtime.Limits
}

func newWFFakeVT() *wfFakeVT {
	return &wfFakeVT{timers: make(map[string]virtualtime.Timer)}
}

func (f *wfFakeVT) RegisterTimer(_ context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.registerHook != nil {
		if err := f.registerHook(req); err != nil {
			return nil, err
		}
	}
	cp := req
	cp.Payload = append(json.RawMessage(nil), req.Payload...)
	f.registers = append(f.registers, cp)
	tm := virtualtime.Timer{TimerID: req.TimerID, IdempotencyKey: req.IdempotencyKey, OwnerID: req.OwnerID,
		DueTime: req.DueTime, Kind: req.Kind, Payload: append(json.RawMessage(nil), req.Payload...),
		State: "pending", LeaseToken: "lease-" + req.TimerID}
	f.timers[tm.TimerID] = tm
	return &virtualtime.TimerRegisterResponse{ProtocolVersion: virtualtime.ProtocolVersion,
		WorldID: "w", Epoch: "E", ParticipantID: "p", Incarnation: "I", Timer: tm, State: "pending", LeaseToken: tm.LeaseToken}, nil
}

func (f *wfFakeVT) CancelTimer(_ context.Context, timerID string) (*virtualtime.TimerCancelResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cancelHook != nil {
		if err := f.cancelHook(timerID); err != nil {
			return nil, err
		}
	}
	f.cancels = append(f.cancels, timerID)
	delete(f.timers, timerID)
	return &virtualtime.TimerCancelResponse{ProtocolVersion: virtualtime.ProtocolVersion,
		WorldID: "w", Epoch: "E", ParticipantID: "p", Incarnation: "I", TimerID: timerID, State: "canceled"}, nil
}

func (f *wfFakeVT) Boundary() *virtualtime.EffectBoundary {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.boundary
}

func (f *wfFakeVT) setBoundary(b *virtualtime.EffectBoundary) {
	f.mu.Lock()
	f.boundary = b
	f.mu.Unlock()
}

func (f *wfFakeVT) EffectiveLimits() virtualtime.Limits { return f.limits }

func (f *wfFakeVT) PendingTimers() []virtualtime.Timer {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]virtualtime.Timer, 0, len(f.timers))
	for _, t := range f.timers {
		out = append(out, t)
	}
	return out
}

func (f *wfFakeVT) registersCopy() []virtualtime.TimerRegisterRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]virtualtime.TimerRegisterRequest(nil), f.registers...)
}

func (f *wfFakeVT) cancelsCopy() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.cancels...)
}

func (f *wfFakeVT) setRegisterHook(fn func(virtualtime.TimerRegisterRequest) error) {
	f.mu.Lock()
	f.registerHook = fn
	f.mu.Unlock()
}

func (f *wfFakeVT) setCancelHook(fn func(string) error) {
	f.mu.Lock()
	f.cancelHook = fn
	f.mu.Unlock()
}

const wfSleepSource = `main:
  steps:
    - nap:
        call: sys.sleep
        args:
          seconds: 5
    - done:
        return: "ok"
`

func TestVirtualWorkflowGuardPoisonAndNoBypass(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: wfIntBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	eng := New()
	fake := newWFFakeVT()
	b := virtualtime.NewEffectBoundary()
	tr := virtualtime.NewVirtualTaskTracker("S-wf-guard", wfIntBase)
	t.Cleanup(func() { b.ClearSlot(tr); tr.Close() })
	eng.SetEffectBoundary(b)
	eng.setVirtualTimerClient(fake)
	b.BindSlot(tr)
	res := eng.ExecuteWithContext(context.Background(), wfSleepSource, nil, WorkflowContext{ExecutionID: "e-guard"})
	if res.Err == nil || !virtualtime.IsCode(res.Err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked ExecuteWithContext err = %v, want VirtualTimeIncomplete", res.Err)
	}
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("tracker = %+v, want poisoned/non-quiescent", tr.Snapshot())
	}
	if len(fake.registersCopy()) != 0 {
		t.Fatalf("untracked execution registered timers: %+v", fake.registersCopy())
	}
	// Tracked execution succeeds on a fresh tracker.
	b2 := virtualtime.NewEffectBoundary()
	tr2 := virtualtime.NewVirtualTaskTracker("S-wf-guard-2", wfIntBase)
	t.Cleanup(func() { b2.ClearSlot(tr2); tr2.Close() })
	eng2 := New()
	eng2.SetEffectBoundary(b2)
	eng2.setVirtualTimerClient(fake)
	b2.BindSlot(tr2)
	var got Result
	err := tr2.TrackKind(context.Background(), virtualtime.TaskWake, "start", func(ctx context.Context) error {
		got = eng2.ExecuteWithContext(ctx, wfSleepSource, nil, WorkflowContext{ExecutionID: "e-tracked"})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.Err != nil || !got.Paused || got.TimerID == "" {
		t.Fatalf("tracked result = %+v", got)
	}
	if tr2.Poisoned() {
		t.Fatalf("tracked execution poisoned: %+v", tr2.Snapshot())
	}
	regs := fake.registersCopy()
	if len(regs) != 1 || regs[0].OwnerID != VirtualTimerOwnerID {
		t.Fatalf("registered = %+v", regs)
	}
	// Untracked wake on a fenced tracker poisons and returns incomplete
	// without mutating execution/timer state.
	b2.ClearSlot(tr2)
	tr2.Close()
	b3 := virtualtime.NewEffectBoundary()
	tr3 := virtualtime.NewVirtualTaskTracker("S-wf-guard-3", wfIntBase)
	t.Cleanup(func() { b3.ClearSlot(tr3); tr3.Close() })
	eng2.SetEffectBoundary(b3)
	b3.BindSlot(tr3)
	due := wfIntBase.Add(5 * time.Second)
	wake := virtualtime.WakeEvent{WakeID: "W1", SlotID: "S-wf-guard-3", TimerID: got.TimerID,
		LeaseToken: "lease-" + got.TimerID, DueTime: virtualtime.NewTimestamp(due), SlotTime: virtualtime.NewTimestamp(due)}
	wres, werr := eng2.HandleVirtualWake(context.Background(), wake)
	if werr != nil || wres.Result != virtualtime.AckIncomplete {
		t.Fatalf("untracked wake = %+v err=%v, want incomplete", wres, werr)
	}
	if !tr3.Poisoned() || tr3.Quiescent() {
		t.Fatalf("wake tracker = %+v, want poisoned", tr3.Snapshot())
	}
	if len(fake.cancelsCopy()) != 0 || len(fake.registersCopy()) != 1 {
		t.Fatalf("untracked wake mutated timers: cancels=%v regs=%d", fake.cancelsCopy(), len(fake.registersCopy()))
	}
	b3.ClearSlot(tr3)
	tr3.Close()
}

type failingUpdateStore struct {
	*wfStoreWrap
	failNext bool
}

type wfStoreWrap struct {
	workflowsstore.Store
}

func (s *failingUpdateStore) UpdateExecution(ctx context.Context, p, l, w, id string, e workflowsstore.Execution) error {
	if s.failNext {
		s.failNext = false
		return errors.New("injected update failure")
	}
	return s.Store.UpdateExecution(ctx, p, l, w, id, e)
}

func TestVirtualWorkflowTimerRollbackFreshKeysAndCancel(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: wfIntBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	base := workflowsstore.NewMemoryStore()
	store := &failingUpdateStore{wfStoreWrap: &wfStoreWrap{Store: base}}
	eng := New()
	fake := newWFFakeVT()
	eng.SetExecutionStore(store)
	eng.setVirtualTimerClient(fake)
	req := VirtualExecutionRequest{
		ProjectID: "proj", Location: "us-central1", WorkflowID: "wf1", ExecutionID: "e1",
		Source: wfSleepSource, ArgumentJSON: "",
		StartTime: wfIntBase,
	}
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
		return virtualtime.NewError(virtualtime.CodeUnavailable, "injected register failure")
	})
	if _, err := eng.StartVirtualExecution(context.Background(), req); err == nil {
		t.Fatal("StartVirtualExecution succeeded despite timer registration failure")
	}
	if execs, _ := base.ListExecutions(context.Background(), "proj", "us-central1", "wf1"); len(execs) != 0 {
		t.Fatalf("failed start persisted executions: %+v", execs)
	}
	eng.timerMu.Lock()
	lt, le := len(eng.timers), len(eng.executions)
	eng.timerMu.Unlock()
	if lt != 0 || le != 0 {
		t.Fatalf("failed start left local state timers=%d execs=%d", lt, le)
	}
	fake.setRegisterHook(nil)
	exec, err := eng.StartVirtualExecution(context.Background(), req)
	if err != nil {
		t.Fatalf("StartVirtualExecution: %v", err)
	}
	if exec.State != "ACTIVE" || !strings.Contains(exec.Labels[VirtualExecutionStateLabel], "e1") {
		t.Fatalf("active execution = %+v", exec)
	}
	regs := fake.registersCopy()
	if len(regs) != 1 {
		t.Fatalf("registers = %d, want 1", len(regs))
	}
	firstKey := regs[0].IdempotencyKey
	// Cancel with update failure: timer cancel is rolled back with a fresh key
	// and the stored execution remains ACTIVE.
	store.failNext = true
	if _, err := eng.CancelVirtualExecution(context.Background(), "proj", "us-central1", "wf1", "e1"); err == nil {
		t.Fatal("CancelVirtualExecution succeeded despite store update failure")
	}
	regs = fake.registersCopy()
	if len(regs) != 2 {
		t.Fatalf("rollback registers = %d, want 2", len(regs))
	}
	if regs[1].TimerID != regs[0].TimerID || regs[1].IdempotencyKey == firstKey {
		t.Fatalf("fresh-key restore wrong: first=%+v restored=%+v", regs[0], regs[1])
	}
	got, err := base.GetExecution(context.Background(), "proj", "us-central1", "wf1", "e1")
	if err != nil || got.State != "ACTIVE" || got.Labels[VirtualExecutionStateLabel] == "" {
		t.Fatalf("store after failed cancel = %+v err=%v", got, err)
	}
	// Clear injected failure and cancel for real.
	store.failNext = false
	cancelled, err := eng.CancelVirtualExecution(context.Background(), "proj", "us-central1", "wf1", "e1")
	if err != nil {
		t.Fatalf("CancelVirtualExecution: %v", err)
	}
	if cancelled.State != "CANCELLED" || cancelled.Labels != nil {
		t.Fatalf("cancelled execution = %+v", cancelled)
	}
	if len(fake.cancelsCopy()) < 2 {
		t.Fatalf("cancels = %v, want cancel + retry cancel", fake.cancelsCopy())
	}
	eng.timerMu.Lock()
	lt = len(eng.timers)
	eng.timerMu.Unlock()
	if lt != 0 {
		t.Fatalf("timers left after cancel: %d", lt)
	}
}

func TestVirtualWorkflowWakeRegisterFailureRollbackAndFreshKey(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: wfIntBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	eng := New()
	fake := newWFFakeVT()
	eng.setVirtualTimerClient(fake)
	eng.SetEffectBoundary(fake.Boundary())
	source := `main:
  steps:
    - nap1:
        call: sys.sleep
        args:
          seconds: 5
    - nap2:
        call: sys.sleep
        args:
          seconds: 5
`
	res := eng.ExecuteWithContext(context.Background(), source, nil, WorkflowContext{ExecutionID: "e-wake"})
	if res.Err != nil || !res.Paused {
		t.Fatalf("start = %+v", res)
	}
	first := fake.registersCopy()[0]
	due := wfIntBase.Add(5 * time.Second)
	fake.setRegisterHook(func(req virtualtime.TimerRegisterRequest) error {
		if strings.Contains(req.TimerID, "/2/") {
			return virtualtime.NewError(virtualtime.CodeUnavailable, "injected wake register failure")
		}
		return nil
	})
	wake := virtualtime.WakeEvent{WakeID: "W1", SlotID: "S1", TimerID: first.TimerID,
		LeaseToken: "lease-" + first.TimerID, DueTime: virtualtime.NewTimestamp(due), SlotTime: virtualtime.NewTimestamp(due)}
	wres, err := eng.HandleVirtualWake(context.Background(), wake)
	if err != nil || wres.Result != virtualtime.AckIncomplete {
		t.Fatalf("wake with register failure = %+v err=%v, want incomplete", wres, err)
	}
	eng.timerMu.Lock()
	_, oldStill := eng.timers[first.TimerID]
	nextLocal := 0
	for id := range eng.timers {
		if strings.Contains(id, "/2/") {
			nextLocal++
		}
	}
	eng.timerMu.Unlock()
	if !oldStill || nextLocal != 0 {
		t.Fatalf("rollback local timers wrong: old=%v next=%d", oldStill, nextLocal)
	}
	// Clear failure; the retry of the same wake registers the second timer with
	// a fresh idempotency key and cascades.
	fake.setRegisterHook(nil)
	wres, err = eng.HandleVirtualWake(context.Background(), wake)
	if err != nil || wres.Result != virtualtime.AckOK || len(wres.CascadedTimerIDs) != 1 {
		t.Fatalf("wake after clear = %+v err=%v", wres, err)
	}
	regs := fake.registersCopy()
	if len(regs) != 2 {
		t.Fatalf("registers = %d, want 2 (first + successful retry)", len(regs))
	}
	if regs[1].TimerID != wres.CascadedTimerIDs[0] {
		t.Fatalf("cascaded id = %v, want %s", wres.CascadedTimerIDs, regs[1].TimerID)
	}
	if regs[1].IdempotencyKey == "" {
		t.Fatal("retry idempotency key is empty")
	}
	if !regs[1].DueTime.Time.Equal(due.Add(5 * time.Second)) {
		t.Fatalf("next due = %v, want %v", regs[1].DueTime.Time, due.Add(5*time.Second))
	}
	// Duplicate wake is idempotent.
	dup, err := eng.HandleVirtualWake(context.Background(), wake)
	if err != nil || dup.Result != wres.Result || len(fake.registersCopy()) != 2 {
		t.Fatalf("duplicate wake = %+v err=%v regs=%d", dup, err, len(fake.registersCopy()))
	}
}

func wfEngineWithTimers(t *testing.T, fake *wfFakeVT) *Engine {
	t.Helper()
	eng := New()
	eng.setVirtualTimerClient(fake)
	for _, id := range []string{"e-a", "e-b"} {
		res := eng.ExecuteWithContext(context.Background(), wfSleepSource, nil, WorkflowContext{
			ProjectID: "proj", Location: "us-central1", WorkflowID: "wf1", ExecutionID: id,
		})
		if res.Err != nil || !res.Paused {
			t.Fatalf("start %s = %+v", id, res)
		}
	}
	return eng
}

func TestVirtualWorkflowMultiExecutionAttachFailureRollbackFreshKeys(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: wfIntBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	store := workflowsstore.NewMemoryStore()
	oldFake := newWFFakeVT()
	eng1 := New()
	eng1.SetExecutionStore(store)
	eng1.setVirtualTimerClient(oldFake)
	for _, id := range []string{"att-a", "att-b"} {
		if _, err := eng1.StartVirtualExecution(context.Background(), VirtualExecutionRequest{
			ProjectID: "proj", Location: "us-central1", WorkflowID: "wf1", ExecutionID: id,
			Source: wfSleepSource, StartTime: wfIntBase,
		}); err != nil {
			t.Fatalf("start %s: %v", id, err)
		}
	}
	if got := len(oldFake.PendingTimers()); got != 2 {
		t.Fatalf("old timers = %d, want 2", got)
	}
	newFake := newWFFakeVT()
	calls := 0
	newFake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
		calls++
		if calls == 2 {
			return virtualtime.NewError(virtualtime.CodeUnavailable, "injected attach register failure")
		}
		return nil
	})
	eng2 := New()
	eng2.SetExecutionStore(store)
	if err := eng2.setVirtualTimerClientContext(context.Background(), newFake); err == nil {
		t.Fatal("attach reconcile succeeded despite second execution register failure")
	}
	if eng2.virtualClient() != nil {
		t.Fatal("failed attach left new client installed")
	}
	if got := len(newFake.PendingTimers()); got != 0 {
		t.Fatalf("failed attach left replacement timers: %+v", newFake.PendingTimers())
	}
	if got := len(newFake.cancelsCopy()); got != 1 {
		t.Fatalf("failed attach rollback cancels = %v, want 1", newFake.cancelsCopy())
	}
	if got := len(oldFake.PendingTimers()); got != 2 {
		t.Fatalf("failed attach mutated old client timers: %+v", oldFake.PendingTimers())
	}
	eng2.timerMu.Lock()
	lt, le := len(eng2.timers), len(eng2.executions)
	eng2.timerMu.Unlock()
	if lt != 0 || le != 0 {
		t.Fatalf("failed attach local state timers=%d execs=%d, want 0/0", lt, le)
	}
	firstFailedKey := newFake.registersCopy()[0].IdempotencyKey
	newFake.setRegisterHook(nil)
	if err := eng2.setVirtualTimerClientContext(context.Background(), newFake); err != nil {
		t.Fatalf("attach retry: %v", err)
	}
	if got := len(newFake.PendingTimers()); got != 2 {
		t.Fatalf("attach retry timers = %d, want 2", got)
	}
	regs := newFake.registersCopy()
	if len(regs) != 3 {
		t.Fatalf("replacement registers = %d, want 3 (1 failed attempt + 2 retry)", len(regs))
	}
	if regs[1].IdempotencyKey == firstFailedKey {
		t.Fatalf("attach retry reused failed timer key %q", regs[1].IdempotencyKey)
	}
}

func TestVirtualWorkflowDetachRollbackAndSuccess(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: wfIntBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	oldFake := newWFFakeVT()
	eng := wfEngineWithTimers(t, oldFake)
	oldRegs := oldFake.registersCopy()
	if len(oldRegs) != 2 {
		t.Fatalf("setup registers = %d", len(oldRegs))
	}
	origKey := oldRegs[0].IdempotencyKey
	calls := 0
	oldFake.setCancelHook(func(string) error {
		calls++
		if calls == 2 {
			return virtualtime.NewError(virtualtime.CodeUnavailable, "injected detach cancel failure")
		}
		return nil
	})
	if err := eng.setVirtualTimerClientContext(context.Background(), nil); err == nil {
		t.Fatal("detach succeeded despite cancel failure")
	}
	if eng.virtualClient() != oldFake {
		t.Fatal("failed detach cleared virtual client")
	}
	if got := len(oldFake.PendingTimers()); got != 2 {
		t.Fatalf("failed detach old pending = %d, want 2 restored", got)
	}
	regs := oldFake.registersCopy()
	if len(regs) != 3 || regs[2].TimerID != oldRegs[0].TimerID || regs[2].IdempotencyKey == origKey {
		t.Fatalf("failed detach restore wrong: %+v", regs)
	}
	oldFake.setCancelHook(nil)
	if err := eng.setVirtualTimerClientContext(context.Background(), nil); err != nil {
		t.Fatalf("detach after clear: %v", err)
	}
	if eng.virtualClient() != nil {
		t.Fatal("successful detach kept client")
	}
	if got := len(oldFake.PendingTimers()); got != 0 {
		t.Fatalf("detach left old timers: %+v", oldFake.PendingTimers())
	}
	eng.timerMu.Lock()
	lt := len(eng.timers)
	eng.timerMu.Unlock()
	if lt != 0 {
		t.Fatalf("detach left local timers: %d", lt)
	}
}

func TestVirtualWorkflowSwapTransferAndRollback(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: wfIntBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	// New client register failure leaves old untouched and cancels new.
	oldFake := newWFFakeVT()
	eng := wfEngineWithTimers(t, oldFake)
	newFake := newWFFakeVT()
	calls := 0
	newFake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
		calls++
		if calls == 2 {
			return virtualtime.NewError(virtualtime.CodeUnavailable, "injected swap register failure")
		}
		return nil
	})
	if err := eng.setVirtualTimerClientContext(context.Background(), newFake); err == nil {
		t.Fatal("swap succeeded despite register failure")
	}
	if eng.virtualClient() != oldFake {
		t.Fatal("failed swap did not restore old client")
	}
	if got := len(oldFake.PendingTimers()); got != 2 {
		t.Fatalf("failed swap old pending = %d, want 2 untouched", got)
	}
	if got := len(newFake.PendingTimers()); got != 0 {
		t.Fatalf("failed swap left new timers: %+v", newFake.PendingTimers())
	}
	if got := len(newFake.cancelsCopy()); got != 1 {
		t.Fatalf("failed swap new cancels = %v, want 1", newFake.cancelsCopy())
	}
	newFake.setRegisterHook(nil)
	if err := eng.setVirtualTimerClientContext(context.Background(), newFake); err != nil {
		t.Fatalf("swap retry: %v", err)
	}
	if eng.virtualClient() != newFake {
		t.Fatal("swap did not install new client")
	}
	if got := len(oldFake.PendingTimers()); got != 0 {
		t.Fatalf("swap did not cancel old timers: %+v", oldFake.PendingTimers())
	}
	if got := len(newFake.PendingTimers()); got != 2 {
		t.Fatalf("swap new pending = %d, want 2", got)
	}
	eng.timerMu.Lock()
	lt := len(eng.timers)
	eng.timerMu.Unlock()
	if lt != 2 {
		t.Fatalf("swap local timers = %d, want 2", lt)
	}

	// Old client cancel failure rollback: new timers canceled, old restored.
	oldFake3 := newWFFakeVT()
	eng3 := wfEngineWithTimers(t, oldFake3)
	oldRegs3 := oldFake3.registersCopy()
	origKey := oldRegs3[0].IdempotencyKey
	cancelCalls := 0
	oldFake3.setCancelHook(func(string) error {
		cancelCalls++
		if cancelCalls == 2 {
			return virtualtime.NewError(virtualtime.CodeUnavailable, "injected old cancel failure")
		}
		return nil
	})
	newFake3 := newWFFakeVT()
	if err := eng3.setVirtualTimerClientContext(context.Background(), newFake3); err == nil {
		t.Fatal("swap succeeded despite old cancel failure")
	}
	if eng3.virtualClient() != oldFake3 {
		t.Fatal("old-cancel rollback did not restore old client")
	}
	if got := len(newFake3.PendingTimers()); got != 0 {
		t.Fatalf("old-cancel rollback left new timers: %+v", newFake3.PendingTimers())
	}
	if got := len(oldFake3.PendingTimers()); got != 2 {
		t.Fatalf("old-cancel rollback old pending = %d, want 2 restored", got)
	}
	regs3 := oldFake3.registersCopy()
	if len(regs3) != 3 || regs3[2].IdempotencyKey == origKey {
		t.Fatalf("old restore did not use fresh key: %+v", regs3)
	}
}

func TestEngineResetVirtualStateCancelsClearsAndAllowsFreshTimer(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: wfIntBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	ctx := context.Background()
	eng := New()
	fake := newWFFakeVT()
	eng.setVirtualTimerClient(fake)
	res := eng.ExecuteWithContext(ctx, wfSleepSource, nil, WorkflowContext{ExecutionID: "e-reset-1"})
	if res.Err != nil || !res.Paused || res.TimerID == "" {
		t.Fatalf("initial execution = %+v", res)
	}
	first := fake.registersCopy()
	if len(first) != 1 || len(fake.PendingTimers()) != 1 {
		t.Fatalf("initial registers=%d pending=%d, want 1/1", len(first), len(fake.PendingTimers()))
	}
	fake.setCancelHook(func(string) error {
		return virtualtime.NewError(virtualtime.CodeUnavailable, "injected cancel failure")
	})
	if err := eng.ResetVirtualState(ctx); err == nil {
		t.Fatal("ResetVirtualState with cancel failure returned nil")
	}
	eng.timerMu.Lock()
	remaining := len(eng.timers)
	eng.timerMu.Unlock()
	if remaining != 1 || len(fake.PendingTimers()) != 1 {
		t.Fatalf("failed reset state timers=%d pending=%d", remaining, len(fake.PendingTimers()))
	}
	fake.setCancelHook(nil)
	if err := eng.ResetVirtualState(ctx); err != nil {
		t.Fatalf("ResetVirtualState: %v", err)
	}
	if len(fake.PendingTimers()) != 0 {
		t.Fatalf("reset left pending timers: %+v", fake.PendingTimers())
	}
	eng.timerMu.Lock()
	tm, ex := len(eng.timers), len(eng.executions)
	eng.timerMu.Unlock()
	if tm != 0 || ex != 0 {
		t.Fatalf("reset left timers=%d executions=%d", tm, ex)
	}
	res2 := eng.ExecuteWithContext(ctx, wfSleepSource, nil, WorkflowContext{ExecutionID: "e-reset-2"})
	if res2.Err != nil || !res2.Paused || res2.TimerID == "" {
		t.Fatalf("recreated execution = %+v", res2)
	}
	regs := fake.registersCopy()
	if len(regs) != 2 || regs[1].IdempotencyKey == first[0].IdempotencyKey {
		t.Fatalf("recreated workflow timer = %+v, want fresh idempotency key", regs)
	}
}
