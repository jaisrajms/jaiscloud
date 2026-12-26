package engine_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	workflowexecutionscore "jaiscloud/internal/gcp/service/workflowexecutions"
	workflowsstore "jaiscloud/internal/gcp/store/workflows"
	workflowengine "jaiscloud/internal/gcp/workflows/engine"
	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

var wfBase = time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)

func newWFClient(t *testing.T, start time.Time, limits authority.Limits) (*authority.Authority, *virtualtime.Client) {
	t.Helper()
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(clock.UninstallVirtualClockForTesting)
	if limits.AckTimeoutMs == 0 {
		limits.AckTimeoutMs = 1000
	}
	a := authority.New(authority.Config{
		WorldID: "world-wf", Epoch: "E1", StartTime: start,
		Bindings: map[string]authority.Binding{"tok": {WorldID: "world-wf", ParticipantID: "p1"}},
		Limits:   limits,
	})
	srv := httptest.NewServer(authority.NewServer(a).Handler())
	t.Cleanup(srv.Close)
	c, err := virtualtime.NewClient(virtualtime.Config{
		SourceURL: srv.URL, WorldID: "world-wf", ParticipantID: "p1",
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

func startWFClientRun(t *testing.T, c *virtualtime.Client, h virtualtime.WakeHandler) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, h) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("client Run did not stop")
		}
	})
}

func newWFService(t *testing.T, source string, opt ...workflowengine.Option) (*workflowsstore.MemoryStore, *workflowengine.Engine, *workflowexecutionscore.Service) {
	t.Helper()
	st := workflowsstore.NewMemoryStore()
	w := workflowsstore.Workflow{ID: "wf1", Location: "us-central1", SourceContents: source,
		State: "ACTIVE", RevisionID: "000001-a4d"}
	if err := st.CreateWorkflow(context.Background(), "proj", "us-central1", "wf1", w); err != nil {
		t.Fatalf("create workflow: %v", err)
	}
	eng := workflowengine.New(opt...)
	svc := workflowexecutionscore.NewService(st, eng)
	return st, eng, svc
}

func TestVirtualWorkflowSleepCatchUpOrderSlotTimestamps(t *testing.T) {
	a, c := newWFClient(t, wfBase, authority.Limits{AckTimeoutMs: 1000})
	source := `main:
  steps:
    - t0:
        assign:
          - start: ${sys.now()}
    - nap1:
        call: sys.sleep
        args:
          seconds: 10
    - t1:
        assign:
          - mid: ${sys.now()}
    - nap2:
        call: sys.sleep
        args:
          seconds: 5
    - done:
        return: ${start + "|" + mid + "|" + sys.now()}
`
	_, eng, svc := newWFService(t, source)
	eng.SetEffectBoundary(c.Boundary())
	if err := eng.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatalf("SetVirtualTimerContext: %v", err)
	}
	ctx := context.Background()
	e1, err := svc.CreateExecution(ctx, "proj", "us-central1", "wf1", workflowexecutionscore.CreateExecutionInput{})
	if err != nil {
		t.Fatalf("create e1: %v", err)
	}
	e2, err := svc.CreateExecution(ctx, "proj", "us-central1", "wf1", workflowexecutionscore.CreateExecutionInput{})
	if err != nil {
		t.Fatalf("create e2: %v", err)
	}
	if e1.State != "ACTIVE" || e2.State != "ACTIVE" {
		t.Fatalf("states = %s/%s, want ACTIVE", e1.State, e2.State)
	}
	if e1.Labels != nil {
		if _, leaked := e1.Labels[workflowengine.VirtualExecutionStateLabel]; leaked {
			t.Fatalf("reserved continuation label leaked: %v", e1.Labels)
		}
	}
	pending := c.PendingTimers()
	if len(pending) != 2 {
		t.Fatalf("pending timers = %d, want 2", len(pending))
	}
	for _, tm := range pending {
		if tm.OwnerID != workflowengine.VirtualTimerOwnerID {
			t.Fatalf("owner = %q", tm.OwnerID)
		}
		if !tm.DueTime.Time.Equal(wfBase.Add(10 * time.Second)) {
			t.Fatalf("due = %v, want %v", tm.DueTime.Time, wfBase.Add(10*time.Second))
		}
	}
	startWFClientRun(t, c, eng.HandleVirtualWake)
	res, aerr := a.ControlAdvance(wfBase.Add(15 * time.Second))
	if aerr != nil || res.Incomplete {
		t.Fatalf("advance res=%+v err=%v", res, aerr)
	}
	if len(res.Slots) != 2 {
		t.Fatalf("slots = %d, want 2", len(res.Slots))
	}
	for i, slot := range res.Slots {
		want := wfBase.Add(10 * time.Second)
		if i == 1 {
			want = wfBase.Add(15 * time.Second)
		}
		gotT, _ := time.Parse(time.RFC3339Nano, slot.SlotTime)
		if !gotT.Equal(want) {
			t.Fatalf("slot %d time = %v, want %v", i, slot.SlotTime, want)
		}
		if len(slot.Wakes) != 2 || slot.Wakes[0].TimerID >= slot.Wakes[1].TimerID {
			t.Fatalf("slot %d wake order = %+v", i, slot.Wakes)
		}
	}
	for _, e := range []workflowsstore.Execution{e1, e2} {
		got, err := svc.GetExecution(ctx, "proj", "us-central1", "wf1", e.ID, workflowexecutionscore.ViewFull)
		if err != nil {
			t.Fatal(err)
		}
		if got.State != "SUCCEEDED" {
			t.Fatalf("%s state = %s err=%+v", e.ID, got.State, got.Error)
		}
		if !got.StartTime.Equal(wfBase) || !got.EndTime.Equal(wfBase.Add(15*time.Second)) {
			t.Fatalf("%s times = %v..%v", e.ID, got.StartTime, got.EndTime)
		}
		var val string
		if err := json.Unmarshal([]byte(got.Result), &val); err != nil {
			t.Fatalf("result %q: %v", got.Result, err)
		}
		want := wfBase.Format(time.RFC3339Nano) + "|" + wfBase.Add(10*time.Second).Format(time.RFC3339Nano) + "|" + wfBase.Add(15*time.Second).Format(time.RFC3339Nano)
		if val != want {
			t.Fatalf("value = %q, want %q", val, want)
		}
	}
	if len(c.PendingTimers()) != 0 {
		t.Fatalf("pending after completion = %d", len(c.PendingTimers()))
	}
	if c.Boundary().Poisoned() || !c.Boundary().Quiescent() {
		t.Fatalf("boundary poisoned=%v quiescent=%v", c.Boundary().Poisoned(), c.Boundary().Quiescent())
	}
}

func TestVirtualWorkflowSleepDuplicateWakeIdempotentAndHTTPOnce(t *testing.T) {
	a, c := newWFClient(t, wfBase, authority.Limits{AckTimeoutMs: 1000})
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	source := `main:
  params: [u]
  steps:
    - nap:
        call: sys.sleep
        args:
          seconds: 5
    - callIt:
        call: http.get
        args:
          url: ${u}
        result: r
    - done:
        return: ${r.body.ok}
`
	_, eng, svc := newWFService(t, source)
	eng.SetEffectBoundary(c.Boundary())
	if err := eng.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	e, err := svc.CreateExecution(context.Background(), "proj", "us-central1", "wf1", workflowexecutionscore.CreateExecutionInput{Argument: `{"u":"` + srv.URL + `"}`})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if e.State != "ACTIVE" {
		t.Fatalf("state = %s", e.State)
	}
	if err := a.ControlInject(authority.Injection{DuplicateWakeNext: true}); err != nil {
		t.Fatal(err)
	}
	startWFClientRun(t, c, eng.HandleVirtualWake)
	res, aerr := a.ControlAdvance(wfBase.Add(5 * time.Second))
	if aerr != nil || res.Incomplete {
		t.Fatalf("advance res=%+v err=%v", res, aerr)
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("http hits = %d, want 1", got)
	}
	got, err := svc.GetExecution(context.Background(), "proj", "us-central1", "wf1", e.ID, workflowexecutionscore.ViewFull)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != "SUCCEEDED" || got.Result != "true" {
		ctx := ""
		if got.Error != nil {
			ctx = got.Error.Context + " payload=" + got.Error.Payload
		}
		t.Fatalf("execution = %+v errctx=%s", got, ctx)
	}
}

func TestVirtualWorkflowRetryBackoffSlots(t *testing.T) {
	a, c := newWFClient(t, wfBase, authority.Limits{AckTimeoutMs: 1000})
	source := `main:
  steps:
    - attempt:
        try:
          steps:
            - boom:
                raise: "always"
        retry:
          max_retries: 2
          backoff:
            initial_delay: 2
            max_delay: 10
            multiplier: 2
`
	_, eng, svc := newWFService(t, source)
	eng.SetEffectBoundary(c.Boundary())
	if err := eng.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	e, err := svc.CreateExecution(context.Background(), "proj", "us-central1", "wf1", workflowexecutionscore.CreateExecutionInput{})
	if err != nil {
		t.Fatal(err)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || !pending[0].DueTime.Time.Equal(wfBase.Add(2*time.Second)) {
		t.Fatalf("first retry timer = %+v", pending)
	}
	startWFClientRun(t, c, eng.HandleVirtualWake)
	// Advance to first retry due: should schedule the next backoff at +4s.
	res, aerr := a.ControlAdvance(wfBase.Add(2 * time.Second))
	if aerr != nil || res.Incomplete {
		t.Fatalf("advance 2s res=%+v err=%v", res, aerr)
	}
	pending = c.PendingTimers()
	if len(pending) != 1 || !pending[0].DueTime.Time.Equal(wfBase.Add(6*time.Second)) {
		t.Fatalf("second retry timer = %+v, want due +6s", pending)
	}
	res, aerr = a.ControlAdvance(wfBase.Add(6 * time.Second))
	if aerr != nil || res.Incomplete {
		t.Fatalf("advance 6s res=%+v err=%v", res, aerr)
	}
	got, err := svc.GetExecution(context.Background(), "proj", "us-central1", "wf1", e.ID, workflowexecutionscore.ViewFull)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != "FAILED" || got.EndTime != wfBase.Add(6*time.Second) {
		t.Fatalf("execution state/time = %s/%v, want FAILED at %v", got.State, got.EndTime, wfBase.Add(6*time.Second))
	}
	if len(c.PendingTimers()) != 0 {
		t.Fatalf("pending after exhaustion = %+v", c.PendingTimers())
	}
}

func TestVirtualWorkflowBoundedIgnoreContextHTTPIncomplete(t *testing.T) {
	a, c := newWFClient(t, wfBase, authority.Limits{AckTimeoutMs: 120})
	release := make(chan struct{})
	var doneOnce sync.Once
	releaseFn := func() { doneOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseFn)
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		<-release // deliberately ignore req.Context()
		return &http.Response{StatusCode: 200, Body: ioNopCloser("{}"), Header: make(http.Header), Request: req}, nil
	})}
	source := `main:
  params: [u]
  steps:
    - nap:
        call: sys.sleep
        args:
          seconds: 1
    - callIt:
        call: http.get
        args:
          url: ${u}
`
	_, eng, svc := newWFService(t, source, workflowengine.WithHTTPClient(client))
	eng.SetEffectBoundary(c.Boundary())
	if err := eng.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	e, err := svc.CreateExecution(context.Background(), "proj", "us-central1", "wf1", workflowexecutionscore.CreateExecutionInput{Argument: `{"u":"http://example.test"}`})
	if err != nil {
		t.Fatal(err)
	}
	_ = a
	pending := c.PendingTimers()
	if len(pending) != 1 {
		t.Fatalf("pending = %d", len(pending))
	}
	// Bind a slot fence and call wake directly to measure the bound.
	tracker := virtualtime.NewVirtualTaskTracker("S-ignore", wfBase.Add(time.Second))
	b := virtualtime.NewEffectBoundary()
	t.Cleanup(func() { b.ClearSlot(tracker); tracker.Close() })
	// Swap boundary on engine to our tracker boundary.
	eng.SetEffectBoundary(b)
	b.BindSlot(tracker)
	start := time.Now()
	var wakeRes virtualtime.WakeResult
	trackErr := tracker.TrackKind(context.Background(), virtualtime.TaskWake, "wake", func(ctx context.Context) error {
		var werr error
		wakeRes, werr = eng.HandleVirtualWake(ctx, virtualtime.WakeEvent{
			WakeID: "W1", SlotID: "S-ignore", TimerID: pending[0].TimerID, LeaseToken: pending[0].LeaseToken,
			DueTime: virtualtime.NewTimestamp(wfBase.Add(time.Second)), SlotTime: virtualtime.NewTimestamp(wfBase.Add(time.Second)),
		})
		return werr
	})
	elapsed := time.Since(start)
	if trackErr != nil {
		t.Fatal(trackErr)
	}
	if wakeRes.Result != virtualtime.AckIncomplete {
		t.Fatalf("wake result = %+v, want incomplete", wakeRes)
	}
	if elapsed >= 120*time.Millisecond {
		t.Fatalf("ignore-context http not bounded: %v", elapsed)
	}
	if tracker.Pending() == 0 || tracker.Quiescent() || tracker.Poisoned() {
		t.Fatalf("tracker = %+v, want pending non-poisoned", tracker.Snapshot())
	}
	releaseFn()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && tracker.Pending() != 0 {
		time.Sleep(time.Millisecond)
	}
	if tracker.Pending() != 0 {
		t.Fatalf("tracked http effect did not settle after release: %+v", tracker.Snapshot())
	}
	// The execution remains ACTIVE and no new timer was armed.
	b.ClearSlot(tracker)
	tracker.Close()
	got, err := svc.GetExecution(context.Background(), "proj", "us-central1", "wf1", e.ID, workflowexecutionscore.ViewFull)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != "ACTIVE" {
		t.Fatalf("execution state mutated by incomplete wake: %s", got.State)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type nopCloser struct{ *strings.Reader }

func (nopCloser) Close() error        { return nil }
func ioNopCloser(s string) *nopCloser { return &nopCloser{strings.NewReader(s)} }

func TestVirtualWorkflowRestoreReconcileFutureAndOverdue(t *testing.T) {
	// Future restore: create paused execution, then wire a fresh engine/service
	// over the same store and authority client; reconcile adopts the timer.
	a, c := newWFClient(t, wfBase, authority.Limits{AckTimeoutMs: 1000})
	source := `main:
  steps:
    - nap:
        call: sys.sleep
        args:
          seconds: 10
    - done:
        return: "ok"
`
	st, eng, svc := newWFService(t, source)
	eng.SetEffectBoundary(c.Boundary())
	if err := eng.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	e, err := svc.CreateExecution(context.Background(), "proj", "us-central1", "wf1", workflowexecutionscore.CreateExecutionInput{})
	if err != nil || e.State != "ACTIVE" {
		t.Fatalf("create: %+v %v", e, err)
	}
	eng2 := workflowengine.New()
	svc2 := workflowexecutionscore.NewService(st, eng2)
	eng2.SetEffectBoundary(c.Boundary())
	if err := eng2.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatalf("restore attach: %v", err)
	}
	if err := eng2.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if got := len(c.PendingTimers()); got != 1 {
		t.Fatalf("pending after restore reconcile = %d, want 1", got)
	}
	startWFClientRun(t, c, eng2.HandleVirtualWake)
	res, aerr := a.ControlAdvance(wfBase.Add(10 * time.Second))
	if aerr != nil || res.Incomplete {
		t.Fatalf("advance res=%+v err=%v", res, aerr)
	}
	got, err := svc2.GetExecution(context.Background(), "proj", "us-central1", "wf1", e.ID, workflowexecutionscore.ViewFull)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != "SUCCEEDED" || got.Result != `"ok"` || !got.EndTime.Equal(wfBase.Add(10*time.Second)) {
		t.Fatalf("restored execution = %+v", got)
	}
}

func TestVirtualWorkflowRestoreOverdueAppliesAtCommittedInstant(t *testing.T) {
	// Create an ACTIVE execution at base with a 10s sleep using one authority,
	// then restore over the same store against an authority whose committed
	// instant is already base+10s and has no pending timer.
	_, c1 := newWFClient(t, wfBase, authority.Limits{AckTimeoutMs: 1000})
	source := `main:
  steps:
    - nap:
        call: sys.sleep
        args:
          seconds: 10
    - done:
        return: "done"
`
	st, eng1, svc1 := newWFService(t, source)
	eng1.SetEffectBoundary(c1.Boundary())
	if err := eng1.SetVirtualTimerContext(context.Background(), c1); err != nil {
		t.Fatal(err)
	}
	e, err := svc1.CreateExecution(context.Background(), "proj", "us-central1", "wf1", workflowexecutionscore.CreateExecutionInput{})
	if err != nil || e.State != "ACTIVE" {
		t.Fatalf("create: %+v %v", e, err)
	}
	_, c2 := newWFClient(t, wfBase.Add(10*time.Second), authority.Limits{AckTimeoutMs: 1000})
	eng2 := workflowengine.New()
	svc2 := workflowexecutionscore.NewService(st, eng2)
	eng2.SetEffectBoundary(c2.Boundary())
	if err := eng2.SetVirtualTimerContext(context.Background(), c2); err != nil {
		t.Fatalf("restore attach: %v", err)
	}
	if err := eng2.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("reconcile overdue: %v", err)
	}
	got, err := svc2.GetExecution(context.Background(), "proj", "us-central1", "wf1", e.ID, workflowexecutionscore.ViewFull)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != "SUCCEEDED" || got.Result != `"done"` || !got.EndTime.Equal(wfBase.Add(10*time.Second)) {
		t.Fatalf("overdue execution = %+v", got)
	}
	if len(c2.PendingTimers()) != 0 {
		t.Fatalf("pending after overdue reconcile = %+v", c2.PendingTimers())
	}
}

func TestVirtualWorkflowServiceCancelCancelsTimerAndPersistsCancelled(t *testing.T) {
	a, c := newWFClient(t, wfBase, authority.Limits{AckTimeoutMs: 1000})
	source := `main:
  steps:
    - nap:
        call: sys.sleep
        args:
          seconds: 10
    - done:
        return: "ok"
`
	_, eng, svc := newWFService(t, source)
	eng.SetEffectBoundary(c.Boundary())
	if err := eng.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	e, err := svc.CreateExecution(context.Background(), "proj", "us-central1", "wf1", workflowexecutionscore.CreateExecutionInput{})
	if err != nil || e.State != "ACTIVE" {
		t.Fatalf("create: %+v %v", e, err)
	}
	if len(c.PendingTimers()) != 1 {
		t.Fatalf("pending = %d", len(c.PendingTimers()))
	}
	cancelled, err := svc.CancelExecution(context.Background(), "proj", "us-central1", "wf1", e.ID)
	if err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if cancelled.State != "CANCELLED" || cancelled.Labels != nil {
		t.Fatalf("cancelled = %+v", cancelled)
	}
	if len(c.PendingTimers()) != 0 {
		t.Fatalf("pending after cancel = %+v", c.PendingTimers())
	}
	// Advancing after cancel is an idle slot and never resurrects the workflow.
	startWFClientRun(t, c, eng.HandleVirtualWake)
	res, aerr := a.ControlAdvance(wfBase.Add(10 * time.Second))
	if aerr != nil || res.Incomplete {
		t.Fatalf("advance res=%+v err=%v", res, aerr)
	}
	got, err := svc.GetExecution(context.Background(), "proj", "us-central1", "wf1", e.ID, workflowexecutionscore.ViewFull)
	if err != nil || got.State != "CANCELLED" {
		t.Fatalf("after cancel = %+v err=%v", got, err)
	}
}

func TestVirtualWorkflowConsecutiveHTTPLogAndHTTPToSleepJournalReplay(t *testing.T) {
	a, c := newWFClient(t, wfBase, authority.Limits{AckTimeoutMs: 1000})
	var mu sync.Mutex
	hits := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits[r.URL.Path]++
		n := hits[r.URL.Path]
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{"n": n, "path": r.URL.Path})
	}))
	defer srv.Close()
	source := `main:
  params: [base]
  steps:
    - first:
        call: http.get
        args:
          url: ${base + "/1"}
        result: r1
    - log1:
        call: sys.log
        args:
          text: "before-sleep"
    - nap:
        call: sys.sleep
        args:
          seconds: 5
    - second:
        call: http.get
        args:
          url: ${base + "/2"}
        result: r2
    - third:
        call: http.get
        args:
          url: ${base + "/2b"}
        result: r2b
    - log2:
        call: sys.log
        args:
          text: "mid"
    - log3:
        call: sys.log
        args:
          text: "mid2"
    - fourth:
        call: http.get
        args:
          url: ${base + "/3"}
        result: r3
    - done:
        return: ${r1.body.path + "|" + r2.body.path + "|" + r2b.body.path + "|" + r3.body.path}
`
	_, eng, svc := newWFService(t, source)
	eng.SetEffectBoundary(c.Boundary())
	if err := eng.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	e, err := svc.CreateExecution(context.Background(), "proj", "us-central1", "wf1", workflowexecutionscore.CreateExecutionInput{Argument: `{"base":"` + srv.URL + `"}`})
	if err != nil {
		t.Fatal(err)
	}
	if e.State != "ACTIVE" {
		t.Fatalf("state = %s, error=%+v", e.State, e.Error)
	}
	startWFClientRun(t, c, eng.HandleVirtualWake)
	res, aerr := a.ControlAdvance(wfBase.Add(5 * time.Second))
	if aerr != nil || res.Incomplete {
		t.Fatalf("advance res=%+v err=%v", res, aerr)
	}
	got, err := svc.GetExecution(context.Background(), "proj", "us-central1", "wf1", e.ID, workflowexecutionscore.ViewFull)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != "SUCCEEDED" || got.Result != `"/1|/2|/2b|/3"` {
		ctx := ""
		if got.Error != nil {
			ctx = got.Error.Context
		}
		t.Fatalf("execution = %+v errctx=%s", got, ctx)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, p := range []string{"/1", "/2", "/2b", "/3"} {
		if hits[p] != 1 {
			t.Fatalf("http %s hits = %d, want 1 (all=%v)", p, hits[p], hits)
		}
	}
}

func TestVirtualWorkflowRetryAfterHTTPReplayJournalCursor(t *testing.T) {
	a, c := newWFClient(t, wfBase, authority.Limits{AckTimeoutMs: 1000})
	var mu sync.Mutex
	attempts := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		attempts++
		n := attempts
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if n == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"err":true}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{"n": n})
	}))
	defer srv.Close()
	source := `main:
  params: [u]
  steps:
    - attempt:
        try:
          steps:
            - callIt:
                call: http.get
                args:
                  url: ${u}
                result: r
            - done:
                return: ${r.body.n}
        retry:
          max_retries: 1
          backoff:
            initial_delay: 2
            max_delay: 10
            multiplier: 2
`
	_, eng, svc := newWFService(t, source)
	eng.SetEffectBoundary(c.Boundary())
	if err := eng.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	e, err := svc.CreateExecution(context.Background(), "proj", "us-central1", "wf1", workflowexecutionscore.CreateExecutionInput{Argument: `{"u":"` + srv.URL + `"}`})
	if err != nil {
		t.Fatal(err)
	}
	if e.State != "ACTIVE" {
		t.Fatalf("state = %s err=%+v", e.State, e.Error)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || !pending[0].DueTime.Time.Equal(wfBase.Add(2*time.Second)) {
		t.Fatalf("retry timer = %+v", pending)
	}
	startWFClientRun(t, c, eng.HandleVirtualWake)
	res, aerr := a.ControlAdvance(wfBase.Add(2 * time.Second))
	if aerr != nil || res.Incomplete {
		t.Fatalf("advance res=%+v err=%v", res, aerr)
	}
	got, err := svc.GetExecution(context.Background(), "proj", "us-central1", "wf1", e.ID, workflowexecutionscore.ViewFull)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != "SUCCEEDED" || got.Result != "2" {
		t.Fatalf("execution = %+v", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if attempts != 2 {
		t.Fatalf("http attempts = %d, want 2", attempts)
	}
}

func TestVirtualWorkflowExecutionsServiceResetVirtualState(t *testing.T) {
	a, c := newWFClient(t, wfBase, authority.Limits{AckTimeoutMs: 1000})
	_ = a
	source := `main:
  steps:
    - nap:
        call: sys.sleep
        args:
          seconds: 5
    - done:
        return: "ok"
`
	_, eng, svc := newWFService(t, source)
	eng.SetEffectBoundary(c.Boundary())
	if err := eng.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatalf("SetVirtualTimerContext: %v", err)
	}
	ctx := context.Background()
	e1, err := svc.CreateExecution(ctx, "proj", "us-central1", "wf1", workflowexecutionscore.CreateExecutionInput{})
	if err != nil || e1.State != "ACTIVE" {
		t.Fatalf("create e1 = %+v, %v", e1, err)
	}
	if len(c.PendingTimers()) != 1 {
		t.Fatalf("pending timers after e1 = %d, want 1", len(c.PendingTimers()))
	}
	if err := svc.ResetVirtualState(ctx); err != nil {
		t.Fatalf("ResetVirtualState: %v", err)
	}
	if len(c.PendingTimers()) != 0 {
		t.Fatalf("reset left pending timers: %+v", c.PendingTimers())
	}
	e2, err := svc.CreateExecution(ctx, "proj", "us-central1", "wf1", workflowexecutionscore.CreateExecutionInput{})
	if err != nil || e2.State != "ACTIVE" {
		t.Fatalf("create e2 = %+v, %v", e2, err)
	}
	if len(c.PendingTimers()) != 1 {
		t.Fatalf("pending timers after e2 = %d, want 1", len(c.PendingTimers()))
	}
}
