package engine

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/aws/provider/stepfunctions/asl"
	sfnstore "jaiscloud/internal/aws/store/stepfunctions"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/virtualtime"
)

var vIntBase = time.Date(2026, 12, 21, 2, 0, 0, 0, time.UTC)

type fakeSFNVT struct {
	mu           sync.Mutex
	registers    []virtualtime.TimerRegisterRequest
	cancels      []string
	registerErr  error
	cancelErr    error
	registerHook func(virtualtime.TimerRegisterRequest) error
	cancelHook   func(string) error
	boundary     *virtualtime.EffectBoundary
	pending      map[string]virtualtime.Timer
	limits       virtualtime.Limits
}

func newFakeSFNVT(boundary *virtualtime.EffectBoundary) *fakeSFNVT {
	return &fakeSFNVT{boundary: boundary, pending: map[string]virtualtime.Timer{}}
}
func (f *fakeSFNVT) RegisterTimer(_ context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.registerHook != nil {
		if err := f.registerHook(req); err != nil {
			return nil, err
		}
	}
	if f.registerErr != nil {
		return nil, f.registerErr
	}
	cp := req
	cp.Payload = append(json.RawMessage(nil), req.Payload...)
	f.registers = append(f.registers, cp)
	tm := virtualtime.Timer{TimerID: req.TimerID, IdempotencyKey: req.IdempotencyKey, OwnerID: req.OwnerID, DueTime: req.DueTime, Kind: req.Kind, Payload: append(json.RawMessage(nil), req.Payload...), State: "pending", LeaseToken: "lease-" + req.TimerID}
	f.pending[tm.TimerID] = tm
	return &virtualtime.TimerRegisterResponse{ProtocolVersion: virtualtime.ProtocolVersion, WorldID: "world-a", Epoch: "E1", ParticipantID: "p1", Incarnation: "I1", Timer: tm, State: "pending", LeaseToken: tm.LeaseToken}, nil
}
func (f *fakeSFNVT) CancelTimer(_ context.Context, id string) (*virtualtime.TimerCancelResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cancelHook != nil {
		if err := f.cancelHook(id); err != nil {
			return nil, err
		}
	}
	if f.cancelErr != nil {
		return nil, f.cancelErr
	}
	f.cancels = append(f.cancels, id)
	delete(f.pending, id)
	return &virtualtime.TimerCancelResponse{ProtocolVersion: virtualtime.ProtocolVersion, WorldID: "world-a", Epoch: "E1", ParticipantID: "p1", Incarnation: "I1", TimerID: id, State: "canceled"}, nil
}
func (f *fakeSFNVT) Boundary() *virtualtime.EffectBoundary { return f.boundary }
func (f *fakeSFNVT) EffectiveLimits() virtualtime.Limits {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.limits
}
func (f *fakeSFNVT) PendingTimers() []virtualtime.Timer {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]virtualtime.Timer, 0, len(f.pending))
	for _, t := range f.pending {
		out = append(out, t)
	}
	return out
}
func (f *fakeSFNVT) setLimits(l virtualtime.Limits) { f.mu.Lock(); f.limits = l; f.mu.Unlock() }
func (f *fakeSFNVT) setRegisterErr(err error)       { f.mu.Lock(); f.registerErr = err; f.mu.Unlock() }
func (f *fakeSFNVT) setCancelErr(err error)         { f.mu.Lock(); f.cancelErr = err; f.mu.Unlock() }
func (f *fakeSFNVT) registersCopy() []virtualtime.TimerRegisterRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]virtualtime.TimerRegisterRequest(nil), f.registers...)
}
func (f *fakeSFNVT) cancelsCopy() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.cancels...)
}
func (f *fakeSFNVT) registerCount() int { f.mu.Lock(); defer f.mu.Unlock(); return len(f.registers) }

func fixedSFNClock(t *testing.T, at time.Time) {
	t.Helper()
	clock.SetGlobalClock(clock.FixedClock{T: at})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
}

func newInternalVEngine(t *testing.T, disp interface {
	Dispatch(context.Context, string, string, map[string]any) (map[string]any, error)
}) (*ExecutionEngine, *sfnstore.MemoryStepFunctionsStore) {
	t.Helper()
	store := sfnstore.NewMemoryStepFunctionsStore()
	var eng *ExecutionEngine
	if disp == nil {
		eng = New(store, nil)
	} else {
		eng = New(store, disp)
	}
	return eng, store
}

func seedInternalVExec(t *testing.T, store *sfnstore.MemoryStepFunctionsStore, name, def, input string) (string, *asl.StateMachineDefinition) {
	t.Helper()
	smARN := "arn:aws:states:us-east-1:000000000000:stateMachine:" + name
	if err := store.CreateStateMachine(&sfnstore.StateMachine{Name: name, ARN: smARN, Definition: def, Status: sfnstore.StateMachineStatusActive}); err != nil {
		t.Fatal(err)
	}
	execARN := "arn:aws:states:us-east-1:000000000000:execution:" + name + "/run1"
	if err := store.StartExecution(&sfnstore.Execution{Name: "run1", ARN: execARN, StateMachineARN: smARN, Status: sfnstore.ExecutionStatusRunning, StartDate: clock.Now(), Input: input, History: []sfnstore.HistoryEvent{}}); err != nil {
		t.Fatal(err)
	}
	sm, err := asl.Parse(def)
	if err != nil {
		t.Fatal(err)
	}
	return execARN, sm
}

type blockingDispatcher struct {
	mu       sync.Mutex
	calls    int
	release  chan struct{}
	honorCtx bool
}

func (d *blockingDispatcher) Dispatch(ctx context.Context, _, _ string, _ map[string]any) (map[string]any, error) {
	d.mu.Lock()
	d.calls++
	d.mu.Unlock()
	if d.honorCtx {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-d.release:
		}
	} else {
		<-d.release
	}
	return map[string]any{"ok": true}, nil
}
func (d *blockingDispatcher) count() int { d.mu.Lock(); defer d.mu.Unlock(); return d.calls }

func TestVirtualInternalDuplicateWakeIdempotentAndStale(t *testing.T) {
	fixedSFNClock(t, vIntBase)
	fake := newFakeSFNVT(nil)
	eng, store := newInternalVEngine(t, nil)
	if err := eng.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatal(err)
	}
	def := `{"StartAt":"W","States":{"W":{"Type":"Wait","Seconds":10,"Next":"D"},"D":{"Type":"Succeed"}}}`
	execARN, sm := seedInternalVExec(t, store, "dup", def, `{}`)
	if err := eng.StartWithContext(context.Background(), execARN, sm, `{}`); err != nil {
		t.Fatal(err)
	}
	regs := fake.registersCopy()
	if len(regs) != 1 {
		t.Fatalf("regs=%d", len(regs))
	}
	tm := fake.PendingTimers()[0]
	wake := virtualtime.WakeEvent{WakeID: "W1", SlotID: "S1", TimerID: tm.TimerID, LeaseToken: tm.LeaseToken, DueTime: virtualtime.NewTimestamp(vIntBase.Add(10 * time.Second)), SlotTime: virtualtime.NewTimestamp(vIntBase.Add(10 * time.Second))}
	res1, err := eng.HandleVirtualWake(context.Background(), wake)
	if err != nil {
		t.Fatal(err)
	}
	if res1.Result != virtualtime.AckOK {
		t.Fatalf("res1=%+v", res1)
	}
	exec, _ := store.GetExecution(execARN)
	if exec.Status != sfnstore.ExecutionStatusSucceeded {
		t.Fatalf("status=%s", exec.Status)
	}
	hist1, _ := store.GetExecutionHistory(execARN, false)
	regCount := fake.registerCount()
	res2, err := eng.HandleVirtualWake(context.Background(), wake)
	if err != nil {
		t.Fatal(err)
	}
	if res2.Result != res1.Result {
		t.Fatalf("duplicate res=%+v", res2)
	}
	hist2, _ := store.GetExecutionHistory(execARN, false)
	if len(hist2) != len(hist1) || fake.registerCount() != regCount {
		t.Fatalf("duplicate wake mutated history/regs")
	}
	// stale lease for an unknown timer is an idempotent no-op
	stale := wake
	stale.WakeID = "W2"
	stale.LeaseToken = "bogus"
	res3, err := eng.HandleVirtualWake(context.Background(), stale)
	if err != nil {
		t.Fatal(err)
	}
	if res3.Result != virtualtime.AckOK {
		t.Fatalf("stale res=%+v", res3)
	}
}

func TestVirtualInternalGuardRejectsUntrackedAndPoisons(t *testing.T) {
	fixedSFNClock(t, vIntBase)
	b := virtualtime.NewEffectBoundary()
	tr := virtualtime.NewVirtualTaskTracker("S-guard", vIntBase)
	t.Cleanup(func() { b.ClearSlot(tr); tr.Close() })
	fake := newFakeSFNVT(b)
	eng, _ := newInternalVEngine(t, nil)
	if err := eng.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatal(err)
	}
	b.BindSlot(tr)
	// Reconcile without tracked context while fenced rejects without poison.
	if err := eng.ReconcileVirtualTimers(context.Background()); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("reconcile fenced err=%v", err)
	}
	if tr.Poisoned() {
		t.Fatal("reconcile fence rejection poisoned tracker")
	}
	// Untracked wake preflight mutates through boundary and poisons.
	res, err := eng.HandleVirtualWake(context.Background(), virtualtime.WakeEvent{WakeID: "W", SlotID: "S-guard", TimerID: "aws-stepfunctions/stepfunctions-wait/x/y/0/1"})
	if err != nil {
		t.Fatal(err)
	}
	if res.Result != virtualtime.AckIncomplete || !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("untracked wake res=%+v tracker=%+v", res, tr.Snapshot())
	}
}

func TestVirtualInternalSlowExternalBoundedIncompleteAndTracked(t *testing.T) {
	fixedSFNClock(t, vIntBase)
	b := virtualtime.NewEffectBoundary()
	tr := virtualtime.NewVirtualTaskTracker("S-slow", vIntBase)
	t.Cleanup(func() { b.ClearSlot(tr); tr.Close() })
	fake := newFakeSFNVT(b)
	fake.setLimits(virtualtime.Limits{AckTimeoutMS: 120})
	disp := &blockingDispatcher{release: make(chan struct{}), honorCtx: false}
	eng, store := newInternalVEngine(t, disp)
	if err := eng.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatal(err)
	}
	def := `{"StartAt":"W","States":{"W":{"Type":"Wait","Seconds":1,"Next":"T"},"T":{"Type":"Task","Resource":"arn:aws:states:::lambda:invoke","End":true}}}`
	execARN, sm := seedInternalVExec(t, store, "slow", def, `{}`)
	if err := eng.StartWithContext(context.Background(), execARN, sm, `{}`); err != nil {
		t.Fatal(err)
	}
	b.BindSlot(tr)
	tm := fake.PendingTimers()[0]
	wake := virtualtime.WakeEvent{WakeID: "W1", SlotID: "S-slow", TimerID: tm.TimerID, LeaseToken: tm.LeaseToken, DueTime: virtualtime.NewTimestamp(vIntBase.Add(time.Second)), SlotTime: virtualtime.NewTimestamp(vIntBase.Add(time.Second))}
	start := time.Now()
	var res virtualtime.WakeResult
	var werr error
	trackErr := tr.TrackKind(context.Background(), virtualtime.TaskWake, "wake", func(ctx context.Context) error {
		res, werr = eng.HandleVirtualWake(ctx, wake)
		return nil
	})
	if trackErr != nil || werr != nil {
		t.Fatalf("trackErr=%v werr=%v", trackErr, werr)
	}
	elapsed := time.Since(start)
	if res.Result != virtualtime.AckIncomplete {
		t.Fatalf("res=%+v want incomplete", res)
	}
	if elapsed >= 120*time.Millisecond {
		t.Fatalf("slow invocation not bounded below AckTimeout: elapsed=%v", elapsed)
	}
	if tr.Pending() == 0 || tr.Quiescent() {
		t.Fatalf("tracked effect not pending: %+v", tr.Snapshot())
	}
	close(disp.release)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && tr.Pending() != 0 {
		time.Sleep(time.Millisecond)
	}
	if tr.Pending() != 0 {
		t.Fatalf("tracked effect did not settle after release: %+v", tr.Snapshot())
	}
}

func TestVirtualInternalStopCancelFailureRollback(t *testing.T) {
	fixedSFNClock(t, vIntBase)
	fake := newFakeSFNVT(nil)
	eng, store := newInternalVEngine(t, nil)
	if err := eng.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatal(err)
	}
	def := `{"StartAt":"W","States":{"W":{"Type":"Wait","Seconds":10,"End":true}}}`
	execARN, sm := seedInternalVExec(t, store, "stop", def, `{}`)
	if err := eng.StartWithContext(context.Background(), execARN, sm, `{}`); err != nil {
		t.Fatal(err)
	}
	fake.setCancelErr(errors.New("cancel down"))
	if err := eng.StopContext(context.Background(), execARN, "Manual", "stop"); err == nil {
		t.Fatal("stop succeeded despite cancel failure")
	}
	exec, _ := store.GetExecution(execARN)
	if exec.Status != sfnstore.ExecutionStatusRunning {
		t.Fatalf("status=%s want RUNNING", exec.Status)
	}
	if len(fake.PendingTimers()) != 1 {
		t.Fatalf("timer lost on failed stop")
	}
	if eng.getVirtualExecution(execARN) == nil {
		t.Fatal("virtual continuation lost on failed stop")
	}
	fake.setCancelErr(nil)
	if err := eng.StopContext(context.Background(), execARN, "Manual", "stop"); err != nil {
		t.Fatalf("stop retry: %v", err)
	}
	exec, _ = store.GetExecution(execARN)
	if exec.Status != sfnstore.ExecutionStatusAborted {
		t.Fatalf("status=%s want ABORTED", exec.Status)
	}
	if len(fake.PendingTimers()) != 0 {
		t.Fatalf("pending timers after stop=%d", len(fake.PendingTimers()))
	}
}

func TestVirtualInternalDetachCancelFailureKeepsOldClient(t *testing.T) {
	fixedSFNClock(t, vIntBase)
	fake := newFakeSFNVT(nil)
	eng, store := newInternalVEngine(t, nil)
	if err := eng.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatal(err)
	}
	def := `{"StartAt":"W","States":{"W":{"Type":"Wait","Seconds":10,"End":true}}}`
	execARN, sm := seedInternalVExec(t, store, "detach", def, `{}`)
	if err := eng.StartWithContext(context.Background(), execARN, sm, `{}`); err != nil {
		t.Fatal(err)
	}
	fake.setCancelErr(errors.New("cancel down"))
	if err := eng.setVirtualTimerClientContext(context.Background(), nil); err == nil {
		t.Fatal("detach succeeded despite cancel failure")
	}
	if eng.virtualClient() != fake {
		t.Fatal("detach cleared virtual client on cancel failure")
	}
	if len(fake.PendingTimers()) != 1 {
		t.Fatalf("timer lost on failed detach")
	}
	fake.setCancelErr(nil)
	if err := eng.setVirtualTimerClientContext(context.Background(), nil); err != nil {
		t.Fatalf("detach retry: %v", err)
	}
	if eng.virtualClient() != nil {
		t.Fatal("detach did not clear client")
	}
}

func TestVirtualInternalReconcileRegisterFailureRollsBackPhantom(t *testing.T) {
	fixedSFNClock(t, vIntBase)
	def := `{"StartAt":"W","States":{"W":{"Type":"Wait","Seconds":10,"End":true}}}`
	hist := []sfnstore.HistoryEvent{
		{ID: 1, Timestamp: vIntBase, Type: "ExecutionStarted", ExecutionStartedEventDetails: &sfnstore.ExecutionStartedEventDetails{Input: `{}`}},
		{ID: 2, PreviousEventID: 1, Timestamp: vIntBase, Type: "WaitStateEntered", StateEnteredEventDetails: &sfnstore.StateEnteredEventDetails{Name: "W", Input: `{}`}},
	}
	st := sfnstore.NewMemoryStepFunctionsStore()
	smARN := "arn:aws:states:us-east-1:000000000000:stateMachine:recon2"
	if err := st.CreateStateMachine(&sfnstore.StateMachine{Name: "recon2", ARN: smARN, Definition: def, Status: sfnstore.StateMachineStatusActive}); err != nil {
		t.Fatal(err)
	}
	execARN := "arn:aws:states:us-east-1:000000000000:execution:recon2/run1"
	if err := st.StartExecution(&sfnstore.Execution{Name: "run1", ARN: execARN, StateMachineARN: smARN, Status: sfnstore.ExecutionStatusRunning, StartDate: vIntBase, Input: `{}`, History: hist}); err != nil {
		t.Fatal(err)
	}
	fake := newFakeSFNVT(nil)
	eng := New(st, nil)
	fake.setRegisterErr(errors.New("register down"))
	if err := eng.setVirtualTimerClientContext(context.Background(), fake); err == nil {
		t.Fatal("attach reconcile succeeded despite register failure")
	}
	if len(fake.PendingTimers()) != 0 {
		t.Fatalf("phantom pending timers=%d", len(fake.PendingTimers()))
	}
	if eng.getVirtualExecution(execARN) != nil {
		t.Fatal("reconcile failure left phantom vexec")
	}
	fake.setRegisterErr(nil)
	if err := eng.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("reconcile retry: %v", err)
	}
	if len(fake.PendingTimers()) != 1 {
		t.Fatalf("reconcile retry pending=%d", len(fake.PendingTimers()))
	}
}

type okDispatcher struct{ calls int }

func (d *okDispatcher) Dispatch(context.Context, string, string, map[string]any) (map[string]any, error) {
	d.calls++
	return map[string]any{"ok": true}, nil
}

func seedRestoredTaskTimeoutExec(t *testing.T, name, def, input string) (*sfnstore.MemoryStepFunctionsStore, string) {
	t.Helper()
	hist := []sfnstore.HistoryEvent{
		{ID: 1, Timestamp: vIntBase, Type: "ExecutionStarted", ExecutionStartedEventDetails: &sfnstore.ExecutionStartedEventDetails{Input: input}},
		{ID: 2, PreviousEventID: 1, Timestamp: vIntBase, Type: "TaskStateEntered", StateEnteredEventDetails: &sfnstore.StateEnteredEventDetails{Name: "T", Input: input}},
		{ID: 3, PreviousEventID: 2, Timestamp: vIntBase, Type: "TaskScheduled", TaskScheduledEventDetails: &sfnstore.TaskScheduledEventDetails{ResourceType: "task", Resource: "arn:aws:states:::lambda:invoke", Parameters: "{}"}},
	}
	st := sfnstore.NewMemoryStepFunctionsStore()
	smARN := "arn:aws:states:us-east-1:000000000000:stateMachine:" + name
	if err := st.CreateStateMachine(&sfnstore.StateMachine{Name: name, ARN: smARN, Definition: def, Status: sfnstore.StateMachineStatusActive}); err != nil {
		t.Fatal(err)
	}
	execARN := "arn:aws:states:us-east-1:000000000000:execution:" + name + "/run1"
	if err := st.StartExecution(&sfnstore.Execution{Name: "run1", ARN: execARN, StateMachineARN: smARN, Status: sfnstore.ExecutionStatusRunning, StartDate: vIntBase, Input: input, History: hist}); err != nil {
		t.Fatal(err)
	}
	return st, execARN
}

type captureCtxDispatcher struct {
	onCall func(ctx context.Context, params map[string]any)
	calls  int
}

func (d *captureCtxDispatcher) Dispatch(ctx context.Context, _, _ string, params map[string]any) (map[string]any, error) {
	d.calls++
	if d.onCall != nil {
		d.onCall(ctx, params)
	}
	return map[string]any{"ok": true}, nil
}

func TestVirtualInternalRestoredTaskTimeoutWakeStaleAndDuplicate(t *testing.T) {
	fixedSFNClock(t, vIntBase)
	def := `{"StartAt":"T","States":{"T":{"Type":"Task","Resource":"arn:aws:states:::lambda:invoke","TimeoutSeconds":7,"End":true}}}`
	st, execARN := seedRestoredTaskTimeoutExec(t, "taskto", def, `{}`)
	fake := newFakeSFNVT(nil)
	eng := New(st, nil)
	if err := eng.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatalf("attach/reconcile: %v", err)
	}
	tm := fake.PendingTimers()[0]
	wake := virtualtime.WakeEvent{
		WakeID: "W-task-1", SlotID: "S-task",
		TimerID: tm.TimerID, LeaseToken: tm.LeaseToken,
		DueTime: virtualtime.NewTimestamp(tm.DueTime.Time), SlotTime: virtualtime.NewTimestamp(vIntBase.Add(7 * time.Second)),
	}
	res, err := eng.HandleVirtualWake(context.Background(), wake)
	if err != nil {
		t.Fatal(err)
	}
	if res.Result != virtualtime.AckFailed || res.Error == nil || res.Error.Code != "States.Timeout" {
		t.Fatalf("restored task timeout wake = %+v, want AckFailed States.Timeout", res)
	}
	exec, _ := st.GetExecution(execARN)
	if exec.Status != sfnstore.ExecutionStatusFailed || exec.Error != "States.Timeout" {
		t.Fatalf("status/error = %s/%s, want FAILED/States.Timeout", exec.Status, exec.Error)
	}
	hist1, _ := st.GetExecutionHistory(execARN, false)
	res2, err := eng.HandleVirtualWake(context.Background(), wake)
	if err != nil || res2.Result != res.Result {
		t.Fatalf("duplicate wake res=%+v err=%v, want cached %+v", res2, err, res)
	}
	stale := wake
	stale.WakeID = "W-task-stale"
	res3, err := eng.HandleVirtualWake(context.Background(), stale)
	if err != nil || res3.Result != virtualtime.AckOK {
		t.Fatalf("stale task timeout wake res=%+v err=%v, want AckOK", res3, err)
	}
	hist2, _ := st.GetExecutionHistory(execARN, false)
	if len(hist2) != len(hist1) {
		t.Fatalf("duplicate/stale task timeout wake mutated history: %d -> %d", len(hist1), len(hist2))
	}
	if len(eng.timersByExecution(execARN)) != 0 {
		t.Fatalf("local tracked timers left after timeout")
	}
}

func TestVirtualInternalTimedTaskFastCompletionRegistersAndCancelsTimeout(t *testing.T) {
	fixedSFNClock(t, vIntBase)
	fake := newFakeSFNVT(nil)
	disp := &okDispatcher{}
	eng, store := newInternalVEngine(t, disp)
	if err := eng.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatal(err)
	}
	def := `{"StartAt":"T","States":{"T":{"Type":"Task","Resource":"arn:aws:states:::lambda:invoke","TimeoutSeconds":7,"End":true}}}`
	execARN, sm := seedInternalVExec(t, store, "taskfast", def, `{}`)
	if err := eng.StartWithContext(context.Background(), execARN, sm, `{}`); err != nil {
		t.Fatalf("Start: %v", err)
	}
	exec, _ := store.GetExecution(execARN)
	if exec.Status != sfnstore.ExecutionStatusSucceeded {
		t.Fatalf("status = %s, want SUCCEEDED", exec.Status)
	}
	regs := fake.registersCopy()
	if len(regs) != 1 || regs[0].Kind != "stepfunctions-task-timeout" {
		t.Fatalf("registered timers = %+v, want one task-timeout", regs)
	}
	if cancels := fake.cancelsCopy(); len(cancels) != 1 || cancels[0] != regs[0].TimerID {
		t.Fatalf("cancels = %v, want [%s]", cancels, regs[0].TimerID)
	}
	if len(fake.PendingTimers()) != 0 {
		t.Fatalf("pending timers = %d, want 0", len(fake.PendingTimers()))
	}
}

func TestVirtualInternalTimedTaskIdleIgnoreContextBoundedIncompleteNoMutationAfterRelease(t *testing.T) {
	fixedSFNClock(t, vIntBase)
	fake := newFakeSFNVT(nil)
	fake.setLimits(virtualtime.Limits{AckTimeoutMS: 120})
	release := make(chan struct{})
	disp := &blockingDispatcher{release: release, honorCtx: false}
	eng, store := newInternalVEngine(t, disp)
	if err := eng.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatal(err)
	}
	def := `{"StartAt":"T","States":{"T":{"Type":"Task","Resource":"arn:aws:states:::lambda:invoke","TimeoutSeconds":5,"End":true}}}`
	execARN, sm := seedInternalVExec(t, store, "taskidle", def, `{}`)
	start := time.Now()
	err := eng.StartWithContext(context.Background(), execARN, sm, `{}`)
	elapsed := time.Since(start)
	if !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("Start err = %v, want VirtualTimeIncomplete", err)
	}
	if elapsed >= 120*time.Millisecond {
		t.Fatalf("timed task not bounded below AckTimeout: elapsed=%v", elapsed)
	}
	if len(fake.PendingTimers()) != 0 {
		t.Fatalf("orphan timers after incomplete start: %+v", fake.PendingTimers())
	}
	if len(eng.timersByExecution(execARN)) != 0 {
		t.Fatalf("local tracked timers left after incomplete start")
	}
	exec1, _ := store.GetExecution(execARN)
	hist1, _ := store.GetExecutionHistory(execARN, false)
	if exec1.Status != sfnstore.ExecutionStatusRunning {
		t.Fatalf("status after incomplete start = %s, want RUNNING", exec1.Status)
	}
	close(release)
	time.Sleep(10 * time.Millisecond)
	exec2, _ := store.GetExecution(execARN)
	hist2, _ := store.GetExecutionHistory(execARN, false)
	if exec2.Status != exec1.Status || len(hist2) != len(hist1) {
		t.Fatalf("release mutated execution without wake: status %s->%s history %d->%d", exec1.Status, exec2.Status, len(hist1), len(hist2))
	}
	if len(fake.PendingTimers()) != 0 || len(eng.timersByExecution(execARN)) != 0 {
		t.Fatalf("release mutated timers without wake")
	}
}

func TestVirtualInternalDispatcherContextCarriesSlotTokenAndTracking(t *testing.T) {
	fixedSFNClock(t, vIntBase)
	b := virtualtime.NewEffectBoundary()
	tr := virtualtime.NewVirtualTaskTracker("S-ctx", vIntBase.Add(time.Second))
	t.Cleanup(func() { b.ClearSlot(tr); tr.Close() })
	fake := newFakeSFNVT(b)
	var sawToken, validToken, tracked bool
	disp := &captureCtxDispatcher{onCall: func(ctx context.Context, _ map[string]any) {
		tok, ok := virtualtime.SlotTokenFromContext(ctx)
		sawToken, validToken = ok, ok && tok.Valid()
		if b.CurrentTracker() != nil {
			tracked = true
		}
	}}
	eng, store := newInternalVEngine(t, disp)
	if err := eng.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatal(err)
	}
	def := `{"StartAt":"W","States":{"W":{"Type":"Wait","Seconds":1,"Next":"T"},"T":{"Type":"Task","Resource":"arn:aws:states:::lambda:invoke","TimeoutSeconds":5,"End":true}}}`
	execARN, sm := seedInternalVExec(t, store, "ctx", def, `{}`)
	if err := eng.StartWithContext(context.Background(), execARN, sm, `{}`); err != nil {
		t.Fatal(err)
	}
	b.BindSlot(tr)
	tm := fake.PendingTimers()[0]
	wake := virtualtime.WakeEvent{WakeID: "W-ctx", SlotID: "S-ctx", TimerID: tm.TimerID, LeaseToken: tm.LeaseToken,
		DueTime: virtualtime.NewTimestamp(vIntBase.Add(time.Second)), SlotTime: virtualtime.NewTimestamp(vIntBase.Add(time.Second))}
	var res virtualtime.WakeResult
	var werr error
	if err := tr.TrackKind(context.Background(), virtualtime.TaskWake, "wake", func(ctx context.Context) error {
		res, werr = eng.HandleVirtualWake(ctx, wake)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if werr != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("wake res=%+v err=%v, want AckOK", res, werr)
	}
	if !sawToken || !validToken || !tracked {
		t.Fatalf("dispatcher ctx token/tracking = saw=%v valid=%v tracked=%v", sawToken, validToken, tracked)
	}
	exec, _ := store.GetExecution(execARN)
	if exec.Status != sfnstore.ExecutionStatusSucceeded {
		t.Fatalf("status = %s, want SUCCEEDED", exec.Status)
	}
	if tr.Poisoned() || !tr.Quiescent() {
		t.Fatalf("tracker poisoned=%v quiescent=%v", tr.Poisoned(), tr.Quiescent())
	}
	// Only the fired Wait timer existed; no orphan task-timeout timer was armed in-slot.
	for _, reg := range fake.registersCopy() {
		if reg.Kind == "stepfunctions-task-timeout" {
			t.Fatalf("in-wake timed task armed orphan task-timeout timer: %+v", reg)
		}
	}
	if len(eng.timersByExecution(execARN)) != 0 {
		t.Fatalf("local timers left after completion")
	}
}

func TestVirtualInternalInWakeIgnoreContextBoundedIncompleteNoOrphanTimer(t *testing.T) {
	fixedSFNClock(t, vIntBase)
	b := virtualtime.NewEffectBoundary()
	tr := virtualtime.NewVirtualTaskTracker("S-ignore", vIntBase.Add(time.Second))
	t.Cleanup(func() { b.ClearSlot(tr); tr.Close() })
	fake := newFakeSFNVT(b)
	fake.setLimits(virtualtime.Limits{AckTimeoutMS: 120})
	release := make(chan struct{})
	disp := &blockingDispatcher{release: release, honorCtx: false}
	eng, store := newInternalVEngine(t, disp)
	if err := eng.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatal(err)
	}
	def := `{"StartAt":"W","States":{"W":{"Type":"Wait","Seconds":1,"Next":"T"},"T":{"Type":"Task","Resource":"arn:aws:states:::lambda:invoke","TimeoutSeconds":5,"End":true}}}`
	execARN, sm := seedInternalVExec(t, store, "ignore", def, `{}`)
	if err := eng.StartWithContext(context.Background(), execARN, sm, `{}`); err != nil {
		t.Fatal(err)
	}
	b.BindSlot(tr)
	tm := fake.PendingTimers()[0]
	wake := virtualtime.WakeEvent{WakeID: "W-ignore", SlotID: "S-ignore", TimerID: tm.TimerID, LeaseToken: tm.LeaseToken,
		DueTime: virtualtime.NewTimestamp(vIntBase.Add(time.Second)), SlotTime: virtualtime.NewTimestamp(vIntBase.Add(time.Second))}
	start := time.Now()
	var res virtualtime.WakeResult
	trackErr := tr.TrackKind(context.Background(), virtualtime.TaskWake, "wake", func(ctx context.Context) error {
		var werr error
		res, werr = eng.HandleVirtualWake(ctx, wake)
		return werr
	})
	elapsed := time.Since(start)
	if trackErr != nil {
		t.Fatal(trackErr)
	}
	if res.Result != virtualtime.AckIncomplete {
		t.Fatalf("ignore-context wake res = %+v, want incomplete", res)
	}
	if elapsed >= 120*time.Millisecond {
		t.Fatalf("ignore-context dispatcher not bounded below AckTimeout: elapsed=%v", elapsed)
	}
	for _, reg := range fake.registersCopy() {
		if reg.Kind == "stepfunctions-task-timeout" {
			t.Fatalf("incomplete wake armed orphan task-timeout timer: %+v", reg)
		}
	}
	if len(eng.timersByExecution(execARN)) != 0 {
		t.Fatalf("local timers left after incomplete wake")
	}
	if tr.Pending() == 0 || tr.Quiescent() || tr.Poisoned() {
		t.Fatalf("ignore-context effect tracker = %+v, want tracked pending and unpoisoned", tr.Snapshot())
	}
	hist1, _ := store.GetExecutionHistory(execARN, false)
	exec1, _ := store.GetExecution(execARN)
	close(release)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && tr.Pending() != 0 {
		time.Sleep(time.Millisecond)
	}
	if tr.Pending() != 0 {
		t.Fatalf("tracked ignore-context effect did not settle after release: %+v", tr.Snapshot())
	}
	time.Sleep(10 * time.Millisecond)
	hist2, _ := store.GetExecutionHistory(execARN, false)
	exec2, _ := store.GetExecution(execARN)
	if exec2.Status != exec1.Status || len(hist2) != len(hist1) {
		t.Fatalf("released dispatcher mutated execution/timer without wake: status %s->%s history %d->%d", exec1.Status, exec2.Status, len(hist1), len(hist2))
	}
	if len(eng.timersByExecution(execARN)) != 0 {
		t.Fatalf("released dispatcher mutated timers without wake")
	}
}

func TestVirtualInternalReconcileRestoredTaskTimeout(t *testing.T) {
	fixedSFNClock(t, vIntBase)
	def := `{"StartAt":"T","States":{"T":{"Type":"Task","Resource":"arn:aws:states:::lambda:invoke","TimeoutSeconds":5,"End":true}}}`
	hist := []sfnstore.HistoryEvent{
		{ID: 1, Timestamp: vIntBase, Type: "ExecutionStarted", ExecutionStartedEventDetails: &sfnstore.ExecutionStartedEventDetails{Input: `{}`}},
		{ID: 2, PreviousEventID: 1, Timestamp: vIntBase, Type: "TaskStateEntered", StateEnteredEventDetails: &sfnstore.StateEnteredEventDetails{Name: "T", Input: `{}`}},
		{ID: 3, PreviousEventID: 2, Timestamp: vIntBase, Type: "TaskScheduled", TaskScheduledEventDetails: &sfnstore.TaskScheduledEventDetails{ResourceType: "task", Resource: "arn:aws:states:::lambda:invoke", Parameters: `{}`}},
	}
	st := sfnstore.NewMemoryStepFunctionsStore()
	smARN := "arn:aws:states:us-east-1:000000000000:stateMachine:taskrestore"
	if err := st.CreateStateMachine(&sfnstore.StateMachine{Name: "taskrestore", ARN: smARN, Definition: def, Status: sfnstore.StateMachineStatusActive}); err != nil {
		t.Fatal(err)
	}
	execARN := "arn:aws:states:us-east-1:000000000000:execution:taskrestore/run1"
	if err := st.StartExecution(&sfnstore.Execution{Name: "run1", ARN: execARN, StateMachineARN: smARN, Status: sfnstore.ExecutionStatusRunning, StartDate: vIntBase, Input: `{}`, History: hist}); err != nil {
		t.Fatal(err)
	}
	fake := newFakeSFNVT(nil)
	eng := New(st, nil)
	if err := eng.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatalf("attach/reconcile: %v", err)
	}
	pending := fake.PendingTimers()
	if len(pending) != 1 || pending[0].Kind != "stepfunctions-task-timeout" || !pending[0].DueTime.Time.Equal(vIntBase.Add(5*time.Second)) {
		t.Fatalf("restored task timeout timer = %+v", pending)
	}
	tm := pending[0]
	wake := virtualtime.WakeEvent{
		WakeID: "W-restored-task", SlotID: "S-restored",
		TimerID: tm.TimerID, LeaseToken: tm.LeaseToken,
		DueTime: virtualtime.NewTimestamp(tm.DueTime.Time), SlotTime: virtualtime.NewTimestamp(vIntBase.Add(5 * time.Second)),
	}
	res, err := eng.HandleVirtualWake(context.Background(), wake)
	if err != nil {
		t.Fatal(err)
	}
	if res.Result != virtualtime.AckFailed || res.Error == nil || res.Error.Code != "States.Timeout" {
		t.Fatalf("restored task timeout wake = %+v, want AckFailed States.Timeout", res)
	}
	exec, _ := st.GetExecution(execARN)
	if exec.Status != sfnstore.ExecutionStatusFailed || exec.Error != "States.Timeout" {
		t.Fatalf("restored task timeout status/error = %s/%s", exec.Status, exec.Error)
	}
}

func TestVirtualInternalResetVirtualStateClearsAndSurfacesCancelFailure(t *testing.T) {
	fixedSFNClock(t, vIntBase)
	fake := newFakeSFNVT(nil)
	eng, store := newInternalVEngine(t, nil)
	if err := eng.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatal(err)
	}
	def := `{"StartAt":"W","States":{"W":{"Type":"Wait","Seconds":10,"End":true}}}`
	execARN, sm := seedInternalVExec(t, store, "reset-v", def, `{}`)
	if err := eng.StartWithContext(context.Background(), execARN, sm, `{}`); err != nil {
		t.Fatal(err)
	}
	old := fake.PendingTimers()
	if len(old) != 1 {
		t.Fatalf("pending before reset = %d, want 1", len(old))
	}
	fake.setCancelErr(errors.New("injected cancel failure"))
	if err := eng.ResetVirtualState(context.Background()); err == nil {
		t.Fatal("ResetVirtualState succeeded despite cancel failure")
	}
	if len(fake.PendingTimers()) != 1 {
		t.Fatalf("pending after failed reset = %d, want 1", len(fake.PendingTimers()))
	}
	eng.stateMu.Lock()
	localTimers := len(eng.vtimers)
	eng.stateMu.Unlock()
	if localTimers != 1 {
		t.Fatalf("local timers after failed reset = %d, want 1", localTimers)
	}
	fake.setCancelErr(nil)
	if err := eng.ResetVirtualState(context.Background()); err != nil {
		t.Fatalf("ResetVirtualState retry: %v", err)
	}
	if len(fake.PendingTimers()) != 0 {
		t.Fatalf("pending after reset = %d, want 0", len(fake.PendingTimers()))
	}
	eng.stateMu.Lock()
	vexecs, vtimers, vhandled, vtokens := len(eng.vexecs), len(eng.vtimers), len(eng.vhandled), len(eng.vtokens)
	eng.stateMu.Unlock()
	if vexecs != 0 || vtimers != 0 || vhandled != 0 || vtokens != 0 {
		t.Fatalf("local virtual state after reset execs=%d timers=%d handled=%d tokens=%d", vexecs, vtimers, vhandled, vtokens)
	}
	if err := eng.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("reconcile after reset: %v", err)
	}
	pending := fake.PendingTimers()
	if len(pending) != 1 {
		t.Fatalf("pending after reconcile = %d, want 1", len(pending))
	}
	if pending[0].IdempotencyKey == old[0].IdempotencyKey {
		t.Fatalf("post-reset sfn timer reused canceled idempotency key %q", pending[0].IdempotencyKey)
	}
}
