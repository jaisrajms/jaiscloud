package engine_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/aws/provider/stepfunctions/asl"
	"jaiscloud/internal/aws/provider/stepfunctions/engine"
	sfnstore "jaiscloud/internal/aws/store/stepfunctions"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

var vBase = time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)

func newVT(t *testing.T) (*authority.Authority, *virtualtime.Client) {
	t.Helper()
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(clock.UninstallVirtualClockForTesting)
	a := authority.New(authority.Config{
		WorldID: "world-a", Epoch: "E1", StartTime: vBase,
		Bindings: map[string]authority.Binding{"tok": {WorldID: "world-a", ParticipantID: "p1"}},
		Limits:   authority.Limits{AckTimeoutMs: 1000},
	})
	srv := httptest.NewServer(authority.NewServer(a).Handler())
	t.Cleanup(srv.Close)
	c, err := virtualtime.NewClient(virtualtime.Config{
		SourceURL: srv.URL, WorldID: "world-a", ParticipantID: "p1",
		Token: "tok", AllowInsecureLoopback: true,
	}, virtualtime.WithHTTPClient(srv.Client()),
		virtualtime.WithSleep(func(context.Context, time.Duration) error { return nil }),
		virtualtime.WithRNG(func() float64 { return 0 }))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if _, err := c.Owner().InstallVirtualClock(); err != nil {
		t.Fatalf("InstallVirtualClock: %v", err)
	}
	t.Cleanup(c.Owner().UninstallVirtualClockForTesting)
	if err := c.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return a, c
}

func startVExec(t *testing.T, store *sfnstore.MemoryStepFunctionsStore, eng *engine.ExecutionEngine, name, def, input string) string {
	t.Helper()
	smARN := "arn:aws:states:us-east-1:000000000000:stateMachine:" + name
	if err := store.CreateStateMachine(&sfnstore.StateMachine{Name: name, ARN: smARN, Definition: def, Status: sfnstore.StateMachineStatusActive}); err != nil {
		t.Fatal(err)
	}
	execARN := "arn:aws:states:us-east-1:000000000000:execution:" + name + "/run1"
	e := &sfnstore.Execution{Name: "run1", ARN: execARN, StateMachineARN: smARN, Status: sfnstore.ExecutionStatusRunning, StartDate: clock.Now(), Input: input, History: []sfnstore.HistoryEvent{}}
	if err := store.StartExecution(e); err != nil {
		t.Fatal(err)
	}
	sm, err := asl.Parse(def)
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.StartWithContext(context.Background(), execARN, sm, input); err != nil {
		t.Fatalf("Start: %v", err)
	}
	return execARN
}

func startClientRun(t *testing.T, c *virtualtime.Client, h virtualtime.WakeHandler) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, h) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("virtual client Run did not stop")
		}
	})
}

func requireAdvanceClean(t *testing.T, a *authority.Authority, target time.Time) *authority.AdvanceResult {
	t.Helper()
	res, aerr := a.ControlAdvance(target)
	if aerr != nil {
		t.Fatalf("ControlAdvance(%v): %v", target, aerr)
	}
	if res.Incomplete {
		t.Fatalf("advance incomplete: %+v", res)
	}
	return res
}

func TestVirtualWaitSlotTimeCatchUpAndDeterministicOrdering(t *testing.T) {
	a, c := newVT(t)
	store := sfnstore.NewMemoryStepFunctionsStore()
	eng := engine.New(store, nil)
	eng.SetEffectBoundary(c.Boundary())
	if err := eng.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatalf("SetVirtualTimerContext: %v", err)
	}
	def := `{"StartAt":"W","States":{"W":{"Type":"Wait","Seconds":10,"Next":"W2"},"W2":{"Type":"Wait","Seconds":5,"End":true}}}`
	arnA := startVExecNamed(t, store, eng, "order-a", "a", def, `{}`)
	arnB := startVExecNamed(t, store, eng, "order-b", "b", def, `{}`)
	if got := len(c.PendingTimers()); got != 2 {
		t.Fatalf("pending timers after start = %d, want 2", got)
	}
	for _, tm := range c.PendingTimers() {
		if tm.OwnerID != engine.VirtualTimerOwnerID || tm.Kind != "stepfunctions-wait" {
			t.Fatalf("timer identity = owner %q kind %q", tm.OwnerID, tm.Kind)
		}
	}
	startClientRun(t, c, eng.HandleVirtualWake)

	// Catch up across both waits for both executions: 10s then 15s slots.
	res := requireAdvanceClean(t, a, vBase.Add(15*time.Second))
	if len(res.Slots) != 2 {
		t.Fatalf("slots = %d, want 2 catch-up slots", len(res.Slots))
	}
	for i, slot := range res.Slots {
		wantT := vBase.Add(10 * time.Second)
		if i == 1 {
			wantT = vBase.Add(15 * time.Second)
		}
		gotT, perr := time.Parse(time.RFC3339Nano, slot.SlotTime)
		if perr != nil || !gotT.Equal(wantT) {
			t.Fatalf("slot[%d] time = %v, want %v", i, slot.SlotTime, wantT)
		}
		if len(slot.Wakes) != 2 {
			t.Fatalf("slot[%d] wakes = %d, want 2 deterministic wakes", i, len(slot.Wakes))
		}
		if slot.Wakes[0].TimerID >= slot.Wakes[1].TimerID {
			t.Fatalf("slot[%d] wake order not deterministic (%s >= %s)", i, slot.Wakes[0].TimerID, slot.Wakes[1].TimerID)
		}
	}
	for _, arn := range []string{arnA, arnB} {
		exec, err := store.GetExecution(arn)
		if err != nil {
			t.Fatal(err)
		}
		if exec.Status != sfnstore.ExecutionStatusSucceeded {
			t.Fatalf("%s status = %s, want SUCCEEDED", arn, exec.Status)
		}
		hist, _ := store.GetExecutionHistory(arn, false)
		sawWaitExit := false
		for _, ev := range hist {
			if ev.Type == "WaitStateExited" {
				sawWaitExit = true
				if !ev.Timestamp.Equal(vBase.Add(10*time.Second)) && !ev.Timestamp.Equal(vBase.Add(15*time.Second)) {
					t.Fatalf("%s wait exit timestamp = %v, want slot time", arn, ev.Timestamp)
				}
			}
		}
		if !sawWaitExit {
			t.Fatalf("%s missing WaitStateExited", arn)
		}
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending after completion = %d, want 0", got)
	}
	if c.Boundary().Poisoned() || !c.Boundary().Quiescent() {
		t.Fatalf("boundary poisoned=%v quiescent=%v", c.Boundary().Poisoned(), c.Boundary().Quiescent())
	}
}

func startVExecNamed(t *testing.T, store *sfnstore.MemoryStepFunctionsStore, eng *engine.ExecutionEngine, smName, run string, def, input string) string {
	t.Helper()
	smARN := "arn:aws:states:us-east-1:000000000000:stateMachine:" + smName
	if err := store.CreateStateMachine(&sfnstore.StateMachine{Name: smName, ARN: smARN, Definition: def, Status: sfnstore.StateMachineStatusActive}); err != nil {
		t.Fatal(err)
	}
	execARN := "arn:aws:states:us-east-1:000000000000:execution:" + smName + "/" + run
	e := &sfnstore.Execution{Name: run, ARN: execARN, StateMachineARN: smARN, Status: sfnstore.ExecutionStatusRunning, StartDate: clock.Now(), Input: input, History: []sfnstore.HistoryEvent{}}
	if err := store.StartExecution(e); err != nil {
		t.Fatal(err)
	}
	sm, err := asl.Parse(def)
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.StartWithContext(context.Background(), execARN, sm, input); err != nil {
		t.Fatalf("Start: %v", err)
	}
	return execARN
}

func TestVirtualWaitTimestampPathAndPastDue(t *testing.T) {
	a, c := newVT(t)
	store := sfnstore.NewMemoryStepFunctionsStore()
	eng := engine.New(store, nil)
	eng.SetEffectBoundary(c.Boundary())
	if err := eng.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	past := vBase.Add(-time.Minute).Format(time.RFC3339)
	def := `{"StartAt":"W","States":{"W":{"Type":"Wait","TimestampPath":"$.at","End":true}}}`
	execARN := startVExec(t, store, eng, "past", def, `{"at":"`+past+`"}`)
	exec, _ := store.GetExecution(execARN)
	if exec.Status != sfnstore.ExecutionStatusSucceeded {
		t.Fatalf("past-due Wait status = %s, want immediate SUCCEEDED", exec.Status)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("past-due Wait registered %d timers, want 0", got)
	}

	future := vBase.Add(45 * time.Second).Format(time.RFC3339)
	execARN2 := startVExecNamed(t, store, eng, "future", "run1", def, `{"at":"`+future+`"}`)
	pending := c.PendingTimers()
	if len(pending) != 1 || !pending[0].DueTime.Time.Equal(vBase.Add(45*time.Second)) {
		t.Fatalf("future timestamp pending = %+v", pending)
	}
	startClientRun(t, c, eng.HandleVirtualWake)
	requireAdvanceClean(t, a, vBase.Add(45*time.Second))
	exec2, _ := store.GetExecution(execARN2)
	if exec2.Status != sfnstore.ExecutionStatusSucceeded {
		t.Fatalf("future Wait status = %s, want SUCCEEDED", exec2.Status)
	}
}

type countDispatcher struct {
	mu     sync.Mutex
	calls  int
	fail   int
	tokens []string
	onCall func(ctx context.Context, params map[string]any)
}

func (d *countDispatcher) Dispatch(ctx context.Context, svc, action string, params map[string]any) (map[string]any, error) {
	d.mu.Lock()
	d.calls++
	n := d.calls
	if tok, ok := params["TaskToken"].(string); ok {
		d.tokens = append(d.tokens, tok)
	}
	fn := d.onCall
	fail := d.fail
	d.mu.Unlock()
	if fn != nil {
		fn(ctx, params)
	}
	if n <= fail {
		return nil, errors.New("boom")
	}
	return map[string]any{"ok": true, "n": n}, nil
}

func (d *countDispatcher) count() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.calls
}

func TestVirtualRetryDeterministicJitterBackoff(t *testing.T) {
	a, c := newVT(t)
	store := sfnstore.NewMemoryStepFunctionsStore()
	disp := &countDispatcher{fail: 2}
	eng := engine.New(store, disp)
	eng.SetEffectBoundary(c.Boundary())
	if err := eng.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	eng.SetJitterSource(func() float64 { return 0.5 })
	def := `{"StartAt":"T","States":{"T":{"Type":"Task","Resource":"arn:aws:states:::lambda:invoke","Retry":[{"ErrorEquals":["States.ALL"],"IntervalSeconds":5,"MaxAttempts":3,"BackoffRate":2,"JitterStrategy":"FULL"}],"End":true}}}`
	execARN := startVExec(t, store, eng, "retry", def, `{}`)
	pending := c.PendingTimers()
	if len(pending) != 1 || pending[0].Kind != "stepfunctions-retry" || !pending[0].DueTime.Time.Equal(vBase.Add(2500*time.Millisecond)) {
		t.Fatalf("first retry timer = %+v, want due +2.5s", pending)
	}
	startClientRun(t, c, eng.HandleVirtualWake)
	requireAdvanceClean(t, a, vBase.Add(2500*time.Millisecond))
	if disp.count() != 2 {
		t.Fatalf("attempts after first backoff = %d, want 2", disp.count())
	}
	pending = c.PendingTimers()
	if len(pending) != 1 || !pending[0].DueTime.Time.Equal(vBase.Add(7500*time.Millisecond)) {
		t.Fatalf("second retry timer = %+v, want due +7.5s", pending)
	}
	requireAdvanceClean(t, a, vBase.Add(7500*time.Millisecond))
	exec, _ := store.GetExecution(execARN)
	if exec.Status != sfnstore.ExecutionStatusSucceeded {
		t.Fatalf("status = %s, want SUCCEEDED", exec.Status)
	}
	if disp.count() != 3 {
		t.Fatalf("attempts = %d, want 3", disp.count())
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending after success = %d, want 0", got)
	}
}

func TestVirtualExecutionTimeoutAndStaleTimerWake(t *testing.T) {
	a, c := newVT(t)
	store := sfnstore.NewMemoryStepFunctionsStore()
	eng := engine.New(store, nil)
	eng.SetEffectBoundary(c.Boundary())
	if err := eng.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	def := `{"StartAt":"W","TimeoutSeconds":10,"States":{"W":{"Type":"Wait","Seconds":60,"End":true}}}`
	execARN := startVExec(t, store, eng, "to", def, `{}`)
	pending := c.PendingTimers()
	if len(pending) != 1 || pending[0].Kind != "stepfunctions-execution-timeout" {
		t.Fatalf("timeout pending = %+v, want execution timeout only", pending)
	}
	startClientRun(t, c, eng.HandleVirtualWake)
	requireAdvanceClean(t, a, vBase.Add(10*time.Second))
	exec, _ := store.GetExecution(execARN)
	if exec.Status != sfnstore.ExecutionStatusAborted || exec.Error != "States.Timeout" {
		t.Fatalf("timeout status/error = %s/%s, want ABORTED/States.Timeout", exec.Status, exec.Error)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending after timeout = %d, want 0", got)
	}

	// A Wait that finishes before the execution timeout must not duplicate state
	// transitions; any fenced execution-timeout timer fires as an idempotent
	// stale wake.
	def2 := `{"StartAt":"W","TimeoutSeconds":10,"States":{"W":{"Type":"Wait","Seconds":5,"End":true}}}`
	execARN2 := startVExecNamed(t, store, eng, "to-ok", "run1", def2, `{}`)
	requireAdvanceClean(t, a, vBase.Add(25*time.Second))
	exec2, _ := store.GetExecution(execARN2)
	if exec2.Status != sfnstore.ExecutionStatusSucceeded {
		t.Fatalf("early Wait status = %s, want SUCCEEDED", exec2.Status)
	}
	histBefore, _ := store.GetExecutionHistory(execARN2, false)
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending after stale timeout catch-up = %d, want 0: %+v", got, c.PendingTimers())
	}
	// Replayed stale execution timeout wake must not append history.
	histAfter, _ := store.GetExecutionHistory(execARN2, false)
	if len(histAfter) != len(histBefore) {
		t.Fatalf("stale timeout wake mutated history")
	}
}

func TestVirtualCallbackSuccessFailureAndTimeout(t *testing.T) {
	a, c := newVT(t)
	store := sfnstore.NewMemoryStepFunctionsStore()
	disp := &countDispatcher{}
	eng := engine.New(store, disp)
	eng.SetEffectBoundary(c.Boundary())
	if err := eng.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	def := `{"StartAt":"T","States":{"T":{"Type":"Task","Resource":"arn:aws:states:::lambda:invoke.waitForTaskToken","TimeoutSeconds":30,"End":true}}}`
	execARN := startVExec(t, store, eng, "cb", def, `{}`)
	pending := c.PendingTimers()
	if len(pending) != 1 || pending[0].Kind != "stepfunctions-callback-timeout" || !pending[0].DueTime.Time.Equal(vBase.Add(30*time.Second)) {
		t.Fatalf("callback timeout timer = %+v", pending)
	}
	disp.mu.Lock()
	tok := disp.tokens[0]
	disp.mu.Unlock()
	if err := eng.SendTaskSuccessContext(context.Background(), tok, `{"done":true}`); err != nil {
		t.Fatalf("SendTaskSuccess: %v", err)
	}
	exec, _ := store.GetExecution(execARN)
	if exec.Status != sfnstore.ExecutionStatusSucceeded || exec.Output != `{"done":true}` {
		t.Fatalf("callback success status/output = %s/%s", exec.Status, exec.Output)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending after callback success = %d, want 0", got)
	}
	if err := eng.SendTaskSuccessContext(context.Background(), tok, `{}`); err == nil {
		t.Fatal("duplicate callback succeeded after token cleanup")
	}

	// Callback timeout terminal failure.
	disp2 := &countDispatcher{}
	store2 := sfnstore.NewMemoryStepFunctionsStore()
	eng2 := engine.New(store2, disp2)
	eng2.SetEffectBoundary(c.Boundary())
	if err := eng2.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	execARN2 := startVExec(t, store2, eng2, "cbt", def, `{}`)
	startClientRun(t, c, eng2.HandleVirtualWake)
	adv, aerr := a.ControlAdvance(vBase.Add(30 * time.Second))
	if aerr != nil || adv.Incomplete {
		t.Fatalf("callback timeout advance err=%v res=%+v", aerr, adv)
	}
	exec2, _ := store2.GetExecution(execARN2)
	if exec2.Status != sfnstore.ExecutionStatusFailed || exec2.Error != "States.Timeout" {
		t.Fatalf("callback timeout status/error = %s/%s", exec2.Status, exec2.Error)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending after callback timeout = %d, want 0", got)
	}
}

func TestVirtualRestoreReconcileRegistersMissingTimer(t *testing.T) {
	_, c1 := newVT(t)
	store := sfnstore.NewMemoryStepFunctionsStore()
	eng1 := engine.New(store, nil)
	eng1.SetEffectBoundary(c1.Boundary())
	if err := eng1.SetVirtualTimerContext(context.Background(), c1); err != nil {
		t.Fatal(err)
	}
	def := `{"StartAt":"W","States":{"W":{"Type":"Wait","Seconds":30,"End":true}}}`
	execARN := startVExec(t, store, eng1, "restore", def, `{}`)

	a2, c2 := newVT(t)
	eng2 := engine.New(store, nil)
	eng2.SetEffectBoundary(c2.Boundary())
	if err := eng2.SetVirtualTimerContext(context.Background(), c2); err != nil {
		t.Fatalf("attach restored engine: %v", err)
	}
	pending := c2.PendingTimers()
	if len(pending) != 1 || pending[0].Kind != "stepfunctions-wait" || pending[0].OwnerID != engine.VirtualTimerOwnerID {
		t.Fatalf("restored pending timers = %+v", pending)
	}
	if !pending[0].DueTime.Time.Equal(vBase.Add(30 * time.Second)) {
		t.Fatalf("restored wait due = %v, want +30s", pending[0].DueTime.Time)
	}
	startClientRun(t, c2, eng2.HandleVirtualWake)
	requireAdvanceClean(t, a2, vBase.Add(30*time.Second))
	exec, _ := store.GetExecution(execARN)
	if exec.Status != sfnstore.ExecutionStatusSucceeded {
		t.Fatalf("restored execution status = %s, want SUCCEEDED", exec.Status)
	}
	if got := len(c2.PendingTimers()); got != 0 {
		t.Fatalf("pending after restored completion = %d", got)
	}
}

func TestVirtualDefaultModeGuardsAndAPIsInert(t *testing.T) {
	store := sfnstore.NewMemoryStepFunctionsStore()
	eng := engine.New(store, nil)
	if eng.IsVirtual() {
		t.Fatal("new engine reported virtual mode without a virtual timer client")
	}
	if eng.EffectBoundary() != nil {
		t.Fatal("new engine has a non-nil effect boundary")
	}
	if err := eng.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("default ReconcileVirtualTimers: %v", err)
	}
	def := `{"StartAt":"W","States":{"W":{"Type":"Wait","Seconds":0,"Next":"D"},"D":{"Type":"Succeed"}}}`
	execARN := startVExec(t, store, eng, "default", def, `{}`)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		exec, _ := store.GetExecution(execARN)
		if exec.Status == sfnstore.ExecutionStatusSucceeded {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("default wall-mode execution did not complete")
}

type ctxBlockingDispatcher struct {
	mu         sync.Mutex
	calls      int
	blockFirst int
	blockAll   bool
}

func (d *ctxBlockingDispatcher) Dispatch(ctx context.Context, _, _ string, _ map[string]any) (map[string]any, error) {
	d.mu.Lock()
	d.calls++
	n := d.calls
	blockFirst := d.blockFirst
	blockAll := d.blockAll
	d.mu.Unlock()
	if blockAll || n <= blockFirst {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return map[string]any{"ok": true, "n": n}, nil
}

func (d *ctxBlockingDispatcher) count() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.calls
}

func seedRestoredTaskExec(t *testing.T, store *sfnstore.MemoryStepFunctionsStore, name, def, input string) string {
	t.Helper()
	smARN := "arn:aws:states:us-east-1:000000000000:stateMachine:" + name
	if err := store.CreateStateMachine(&sfnstore.StateMachine{Name: name, ARN: smARN, Definition: def, Status: sfnstore.StateMachineStatusActive}); err != nil {
		t.Fatal(err)
	}
	execARN := "arn:aws:states:us-east-1:000000000000:execution:" + name + "/run1"
	hist := []sfnstore.HistoryEvent{
		{ID: 1, Timestamp: vBase, Type: "ExecutionStarted", ExecutionStartedEventDetails: &sfnstore.ExecutionStartedEventDetails{Input: input}},
		{ID: 2, PreviousEventID: 1, Timestamp: vBase, Type: "TaskStateEntered", StateEnteredEventDetails: &sfnstore.StateEnteredEventDetails{Name: "T", Input: input}},
		{ID: 3, PreviousEventID: 2, Timestamp: vBase, Type: "TaskScheduled", TaskScheduledEventDetails: &sfnstore.TaskScheduledEventDetails{ResourceType: "task", Resource: "arn:aws:states:::lambda:invoke", Parameters: "{}"}},
	}
	if err := store.StartExecution(&sfnstore.Execution{Name: "run1", ARN: execARN, StateMachineARN: smARN, Status: sfnstore.ExecutionStatusRunning, StartDate: vBase, Input: input, History: hist}); err != nil {
		t.Fatal(err)
	}
	return execARN
}

func TestVirtualTaskTimeoutStatesTimeoutAndPath(t *testing.T) {
	a, c := newVT(t)
	store := sfnstore.NewMemoryStepFunctionsStore()
	eng := engine.New(store, nil)
	def := `{"StartAt":"T","States":{"T":{"Type":"Task","Resource":"arn:aws:states:::lambda:invoke","TimeoutSecondsPath":"$.timeout","End":true}}}`
	execARN := seedRestoredTaskExec(t, store, "taskto", def, `{"timeout":5}`)
	eng.SetEffectBoundary(c.Boundary())
	if err := eng.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || pending[0].Kind != "stepfunctions-task-timeout" || !pending[0].DueTime.Time.Equal(vBase.Add(5*time.Second)) {
		t.Fatalf("task timeout timer = %+v, want task-timeout due +5s", pending)
	}
	exec, _ := store.GetExecution(execARN)
	if exec.Status != sfnstore.ExecutionStatusRunning {
		t.Fatalf("status after restore = %s, want RUNNING while task timeout pends", exec.Status)
	}
	startClientRun(t, c, eng.HandleVirtualWake)
	res := requireAdvanceClean(t, a, vBase.Add(5*time.Second))
	if len(res.Slots) != 1 || len(res.Slots[0].Wakes) != 1 {
		t.Fatalf("advance slots = %+v", res.Slots)
	}
	exec, _ = store.GetExecution(execARN)
	if exec.Status != sfnstore.ExecutionStatusFailed || exec.Error != "States.Timeout" {
		t.Fatalf("status/error = %s/%s, want FAILED/States.Timeout", exec.Status, exec.Error)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending after task timeout = %d, want 0", got)
	}
	hist, _ := store.GetExecutionHistory(execARN, false)
	sawFailed := false
	for _, ev := range hist {
		if ev.Type == "TaskFailed" && ev.TaskFailedEventDetails != nil && ev.TaskFailedEventDetails.Error == "States.Timeout" {
			sawFailed = true
		}
	}
	if !sawFailed {
		t.Fatalf("history missing TaskFailed States.Timeout: %+v", hist)
	}
}

func TestVirtualTaskTimeoutRetryThenSuccess(t *testing.T) {
	a, c := newVT(t)
	store := sfnstore.NewMemoryStepFunctionsStore()
	disp := &ctxBlockingDispatcher{}
	eng := engine.New(store, disp)
	def := `{"StartAt":"T","States":{"T":{"Type":"Task","Resource":"arn:aws:states:::lambda:invoke","TimeoutSeconds":5,"Retry":[{"ErrorEquals":["States.Timeout"],"IntervalSeconds":2,"MaxAttempts":2,"BackoffRate":1}],"End":true}}}`
	execARN := seedRestoredTaskExec(t, store, "taskretry", def, `{}`)
	eng.SetEffectBoundary(c.Boundary())
	if err := eng.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	if got := len(c.PendingTimers()); got != 1 || c.PendingTimers()[0].Kind != "stepfunctions-task-timeout" {
		t.Fatalf("initial timers = %+v", c.PendingTimers())
	}
	startClientRun(t, c, eng.HandleVirtualWake)
	res := requireAdvanceClean(t, a, vBase.Add(5*time.Second))
	if disp.count() != 0 || res.Wakes != 1 {
		t.Fatalf("after timeout calls=%d wakes=%d, want 0/1", disp.count(), res.Wakes)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || pending[0].Kind != "stepfunctions-retry" || !pending[0].DueTime.Time.Equal(vBase.Add(7*time.Second)) {
		t.Fatalf("retry timer = %+v, want retry due +7s", pending)
	}
	requireAdvanceClean(t, a, vBase.Add(7*time.Second))
	exec, _ := store.GetExecution(execARN)
	if exec.Status != sfnstore.ExecutionStatusSucceeded {
		t.Fatalf("retry status = %s (err=%s cause=%s), want SUCCEEDED", exec.Status, exec.Error, exec.Cause)
	}
	if disp.count() != 1 {
		t.Fatalf("attempts = %d, want 1", disp.count())
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending after retry success = %d", got)
	}
}

func TestVirtualTaskTimeoutCatch(t *testing.T) {
	a, c := newVT(t)
	store := sfnstore.NewMemoryStepFunctionsStore()
	disp := &ctxBlockingDispatcher{blockAll: true}
	eng := engine.New(store, disp)
	def := `{"StartAt":"T","States":{"T":{"Type":"Task","Resource":"arn:aws:states:::lambda:invoke","TimeoutSeconds":5,"Catch":[{"ErrorEquals":["States.Timeout"],"Next":"Recovered","ResultPath":"$.error"}],"End":true},"Recovered":{"Type":"Succeed"}}}`
	execARN := seedRestoredTaskExec(t, store, "taskcatch", def, `{"v":1}`)
	eng.SetEffectBoundary(c.Boundary())
	if err := eng.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	startClientRun(t, c, eng.HandleVirtualWake)
	requireAdvanceClean(t, a, vBase.Add(5*time.Second))
	exec, _ := store.GetExecution(execARN)
	if exec.Status != sfnstore.ExecutionStatusSucceeded {
		t.Fatalf("caught timeout status = %s (err=%s cause=%s), want SUCCEEDED", exec.Status, exec.Error, exec.Cause)
	}
	if exec.Output == "" || exec.Output == "{}" {
		t.Fatalf("caught output = %q, want error-injected output", exec.Output)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending after catch = %d", got)
	}
}

func TestVirtualDispatcherContextCarriesWakeAndSlotTokens(t *testing.T) {
	a, c := newVT(t)
	store := sfnstore.NewMemoryStepFunctionsStore()
	var sawSlot, validSlot bool
	var wakeToken string
	var calls int
	disp := &countDispatcher{onCall: func(ctx context.Context, _ map[string]any) {
		calls++
		tok, ok := virtualtime.SlotTokenFromContext(ctx)
		sawSlot, validSlot = ok, ok && tok.Valid()
		wakeToken = virtualtime.WakeTokenFromContext(ctx)
	}}
	eng := engine.New(store, disp)
	eng.SetEffectBoundary(c.Boundary())
	if err := eng.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	def := `{"StartAt":"W","States":{"W":{"Type":"Wait","Seconds":1,"Next":"T"},"T":{"Type":"Task","Resource":"arn:aws:states:::lambda:invoke","TimeoutSeconds":5,"End":true}}}`
	execARN := startVExec(t, store, eng, "ctxwake", def, `{}`)
	startClientRun(t, c, eng.HandleVirtualWake)
	requireAdvanceClean(t, a, vBase.Add(time.Second))
	if calls != 1 {
		t.Fatalf("dispatcher calls = %d, want 1", calls)
	}
	if !sawSlot || !validSlot || wakeToken == "" {
		t.Fatalf("dispatcher ctx slot=%v valid=%v wakeToken=%q", sawSlot, validSlot, wakeToken)
	}
	exec, _ := store.GetExecution(execARN)
	if exec.Status != sfnstore.ExecutionStatusSucceeded {
		t.Fatalf("status = %s, want SUCCEEDED", exec.Status)
	}
	if len(c.PendingTimers()) != 0 {
		t.Fatalf("pending timers after in-wake timed task = %+v", c.PendingTimers())
	}
}
