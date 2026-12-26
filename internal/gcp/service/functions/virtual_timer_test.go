package functions

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/executor/container"
	"jaiscloud/internal/gcp/eventing"
	functionsstore "jaiscloud/internal/gcp/store/functions"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

var functionsVirtualBase = time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)

type vtDeliveryFakeClient struct {
	mu            sync.Mutex
	boundary      *virtualtime.EffectBoundary
	ackTimeoutMS  int
	pending       map[string]virtualtime.Timer
	registers     []virtualtime.TimerRegisterRequest
	cancels       []string
	registerHook  func(virtualtime.TimerRegisterRequest) error
	cancelHook    func(string) error
	registerCalls int
	cancelCalls   int
}

func newVTFakeDeliveryClient(b *virtualtime.EffectBoundary) *vtDeliveryFakeClient {
	return &vtDeliveryFakeClient{boundary: b, pending: make(map[string]virtualtime.Timer)}
}

func (f *vtDeliveryFakeClient) RegisterTimer(_ context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.registerCalls++
	if f.registerHook != nil {
		if err := f.registerHook(req); err != nil {
			return nil, err
		}
	}
	cp := req
	cp.Payload = append(json.RawMessage(nil), req.Payload...)
	f.registers = append(f.registers, cp)
	tm := virtualtime.Timer{
		TimerID:        req.TimerID,
		IdempotencyKey: req.IdempotencyKey,
		OwnerID:        req.OwnerID,
		DueTime:        req.DueTime,
		Kind:           req.Kind,
		Payload:        append(json.RawMessage(nil), req.Payload...),
		State:          "pending",
		LeaseToken:     "lease-" + req.TimerID + "-" + req.IdempotencyKey,
	}
	f.pending[tm.TimerID] = tm
	return &virtualtime.TimerRegisterResponse{
		ProtocolVersion: virtualtime.ProtocolVersion,
		WorldID:         "world-fn",
		Epoch:           "E1",
		ParticipantID:   "p1",
		Incarnation:     "I1",
		Timer:           tm,
		State:           "pending",
		LeaseToken:      tm.LeaseToken,
	}, nil
}

func (f *vtDeliveryFakeClient) CancelTimer(_ context.Context, timerID string) (*virtualtime.TimerCancelResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancelCalls++
	if f.cancelHook != nil {
		if err := f.cancelHook(timerID); err != nil {
			return nil, err
		}
	}
	f.cancels = append(f.cancels, timerID)
	delete(f.pending, timerID)
	return &virtualtime.TimerCancelResponse{TimerID: timerID, State: "canceled"}, nil
}

func (f *vtDeliveryFakeClient) Boundary() *virtualtime.EffectBoundary {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.boundary
}

func (f *vtDeliveryFakeClient) EffectiveLimits() virtualtime.Limits {
	f.mu.Lock()
	defer f.mu.Unlock()
	return virtualtime.Limits{AckTimeoutMS: f.ackTimeoutMS}
}

func (f *vtDeliveryFakeClient) PendingTimers() []virtualtime.Timer {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]virtualtime.Timer, 0, len(f.pending))
	for _, t := range f.pending {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].TimerID < out[j].TimerID })
	return out
}

func (f *vtDeliveryFakeClient) firstPending() virtualtime.Timer {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, t := range f.pending {
		return t
	}
	return virtualtime.Timer{}
}

func (f *vtDeliveryFakeClient) registerCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.registers)
}

func (f *vtDeliveryFakeClient) registersCopy() []virtualtime.TimerRegisterRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]virtualtime.TimerRegisterRequest, len(f.registers))
	copy(out, f.registers)
	return out
}

func (f *vtDeliveryFakeClient) cancellationsCopy() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.cancels))
	copy(out, f.cancels)
	return out
}

func (f *vtDeliveryFakeClient) setRegisterHook(fn func(virtualtime.TimerRegisterRequest) error) {
	f.mu.Lock()
	f.registerHook = fn
	f.mu.Unlock()
}

func (f *vtDeliveryFakeClient) setCancelHook(fn func(string) error) {
	f.mu.Lock()
	f.cancelHook = fn
	f.mu.Unlock()
}

type vtDeliveryRecordingExecutor struct {
	mu    sync.Mutex
	calls []time.Time
	funcs []string
	fn    func(n int, ctx context.Context, req container.Request) (container.Result, error)
}

func (e *vtDeliveryRecordingExecutor) Invoke(ctx context.Context, req container.Request) (container.Result, error) {
	e.mu.Lock()
	n := len(e.calls) + 1
	e.calls = append(e.calls, clock.Now())
	e.funcs = append(e.funcs, req.FunctionName)
	fn := e.fn
	e.mu.Unlock()
	if fn != nil {
		return fn(n, ctx, req)
	}
	return container.Result{Payload: req.Payload}, nil
}

func (e *vtDeliveryRecordingExecutor) DeleteFunction(context.Context, string) {}
func (e *vtDeliveryRecordingExecutor) Reset(context.Context)                  {}
func (e *vtDeliveryRecordingExecutor) Close() error                           { return nil }

func (e *vtDeliveryRecordingExecutor) snapshot() ([]time.Time, []string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]time.Time(nil), e.calls...), append([]string(nil), e.funcs...)
}

func (e *vtDeliveryRecordingExecutor) count() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.calls)
}

func newFunctionsVirtualClient(t *testing.T, limits authority.Limits, faults func(http.Handler) http.Handler) (*authority.Authority, *virtualtime.Client) {
	t.Helper()
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(clock.UninstallVirtualClockForTesting)
	if limits.AckTimeoutMs == 0 {
		limits.AckTimeoutMs = 1000
	}
	a := authority.New(authority.Config{
		WorldID:   "world-fn",
		Epoch:     "E1",
		StartTime: functionsVirtualBase,
		Bindings:  map[string]authority.Binding{"tok": {WorldID: "world-fn", ParticipantID: "p1"}},
		Limits:    limits,
	})
	var h http.Handler = authority.NewServer(a).Handler()
	if faults != nil {
		h = faults(h)
	}
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	c, err := virtualtime.NewClient(virtualtime.Config{
		SourceURL:             srv.URL,
		WorldID:               "world-fn",
		ParticipantID:         "p1",
		Token:                 "tok",
		AllowInsecureLoopback: true,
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

func startFunctionsVirtualRun(t *testing.T, c *virtualtime.Client, s *Service) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, s.HandleVirtualWake) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("client Run did not stop")
		}
	})
}

func functionsBoundTracker(t *testing.T, slot string, at time.Time) (*virtualtime.VirtualTaskTracker, *virtualtime.EffectBoundary) {
	t.Helper()
	tr := virtualtime.NewVirtualTaskTracker(slot, at)
	b := virtualtime.NewEffectBoundary()
	b.BindSlot(tr)
	t.Cleanup(func() {
		b.ClearSlot(tr)
		tr.Close()
	})
	return tr, b
}

func functionsTrackedWake(t *testing.T, tr *virtualtime.VirtualTaskTracker, s *Service, wake virtualtime.WakeEvent) virtualtime.WakeResult {
	t.Helper()
	var res virtualtime.WakeResult
	var err error
	trackErr := tr.TrackKind(context.Background(), virtualtime.TaskWake, "functions-wake", func(ctx context.Context) error {
		res, err = s.HandleVirtualWake(ctx, wake)
		return err
	})
	if trackErr != nil {
		t.Fatalf("track wake: %v", trackErr)
	}
	if err != nil {
		t.Fatalf("HandleVirtualWake: %v", err)
	}
	return res
}

func waitFunctionsTrackerQuiescent(t *testing.T, tr *virtualtime.VirtualTaskTracker, b *virtualtime.EffectBoundary) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if tr.Pending() == 0 && b.Quiescent() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("tracked tasks did not settle: pending=%d quiescent=%v", tr.Pending(), b.Quiescent())
}

func createRetryEventFunction(t *testing.T, s *Service, id string, retry bool) {
	t.Helper()
	in := FunctionInput{
		Runtime:    "nodejs20",
		EntryPoint: "handler",
		EventTrigger: &functionsstore.EventTrigger{
			EventType: "google.pubsub.topic.publish",
			Resource:  "projects/proj/topics/t",
			Retry:     retry,
		},
	}
	if _, _, err := s.CreateFunction(context.Background(), "proj", "us-central1", id, in, V2); err != nil {
		t.Fatalf("create %s: %v", id, err)
	}
}

func deliveriesForFunction(t *testing.T, s *Service, fn string) []functionsstore.Delivery {
	t.Helper()
	all := deliveries(t, s)
	var out []functionsstore.Delivery
	for _, d := range all {
		if d.FunctionID == fn {
			out = append(out, d)
		}
	}
	return out
}

func waitForDeliveryStatus(t *testing.T, s *Service, id, status string) functionsstore.Delivery {
	t.Helper()
	rec, err := s.functions.GetDelivery(context.Background(), "proj", "us-central1", id)
	if err != nil {
		t.Fatalf("GetDelivery(%s): %v", id, err)
	}
	if rec.Status != status {
		t.Fatalf("delivery %s status = %q, want %q (%+v)", id, rec.Status, status, rec)
	}
	return rec
}

func TestVirtualFunctionsRetryBackoffSlotTimeAndCatchUp(t *testing.T) {
	a, c := newFunctionsVirtualClient(t, authority.Limits{AckTimeoutMs: 1000}, nil)
	exec := &vtDeliveryRecordingExecutor{fn: func(n int, _ context.Context, req container.Request) (container.Result, error) {
		if n == 1 {
			return container.Result{}, errors.New("transient")
		}
		return container.Result{Payload: []byte("ok")}, nil
	}}
	fs := functionsstore.NewMemoryStore()
	s := NewService(fs, store.NewMemoryResourceStore(), WithExecutor(exec))
	createRetryEventFunction(t, s, "fn", true)
	s.SetEffectBoundary(c.Boundary())
	s.SetVirtualTimer(c)
	startFunctionsVirtualRun(t, c, s)

	dispatchToTopic(context.Background(), s, "ev1", "payload")
	pending := c.PendingTimers()
	if len(pending) != 1 {
		t.Fatalf("initial pending timers = %d, want 1", len(pending))
	}
	tm := pending[0]
	if tm.OwnerID != deliveryTimerOwnerID || tm.Kind != deliveryTimerKind {
		t.Fatalf("timer owner/kind = %q/%q, want %q/%q", tm.OwnerID, tm.Kind, deliveryTimerOwnerID, deliveryTimerKind)
	}
	if !tm.DueTime.Time.Equal(functionsVirtualBase) {
		t.Fatalf("initial due = %v, want %v", tm.DueTime.Time, functionsVirtualBase)
	}
	var pl deliveryTimerPayload
	if err := json.Unmarshal(tm.Payload, &pl); err != nil {
		t.Fatalf("timer payload: %v", err)
	}
	if pl.DeliveryID == "" || pl.Project != "proj" || pl.Location != "us-central1" || pl.Attempt != 1 {
		t.Fatalf("timer payload identity = %+v", pl)
	}

	res, aerr := a.ControlAdvance(functionsVirtualBase.Add(5 * time.Second))
	if aerr != nil {
		t.Fatalf("advance: %v", aerr)
	}
	if res.Incomplete {
		t.Fatalf("advance incomplete: %+v", res)
	}
	calls, _ := exec.snapshot()
	if len(calls) != 2 {
		t.Fatalf("invocations = %d, want 2", len(calls))
	}
	wantRetry := functionsVirtualBase.Add(200 * time.Millisecond)
	if !calls[0].Equal(functionsVirtualBase) || !calls[1].Equal(wantRetry) {
		t.Fatalf("invocation times = %v, want [%v %v]", calls, functionsVirtualBase, wantRetry)
	}
	got := deliveries(t, s)
	if len(got) != 1 {
		t.Fatalf("deliveries = %d, want 1", len(got))
	}
	rec := got[0]
	if rec.Status != functionsstore.DeliveryDelivered || rec.Attempts != 2 || rec.Result != "ok" {
		t.Fatalf("delivery = %+v", rec)
	}
	if !rec.UpdateTime.Equal(wantRetry) || !rec.CreateTime.Equal(functionsVirtualBase) {
		t.Fatalf("delivery timestamps create=%v update=%v, want %v/%v", rec.CreateTime, rec.UpdateTime, functionsVirtualBase, wantRetry)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending timers after success = %d, want 0", got)
	}
	if c.Boundary().Poisoned() || !c.Boundary().Quiescent() {
		t.Fatalf("boundary poisoned=%v quiescent=%v", c.Boundary().Poisoned(), c.Boundary().Quiescent())
	}
}

func TestVirtualFunctionsSameInstantDeterministicOrderAndSlotTimestamps(t *testing.T) {
	a, c := newFunctionsVirtualClient(t, authority.Limits{AckTimeoutMs: 1000}, nil)
	exec := &vtDeliveryRecordingExecutor{}
	fs := functionsstore.NewMemoryStore()
	s := NewService(fs, store.NewMemoryResourceStore(), WithExecutor(exec))
	createRetryEventFunction(t, s, "fna", false)
	createRetryEventFunction(t, s, "fnb", false)
	s.SetEffectBoundary(c.Boundary())
	s.SetVirtualTimer(c)
	startFunctionsVirtualRun(t, c, s)

	dispatchToTopic(context.Background(), s, "same", "payload")
	pending := c.PendingTimers()
	if len(pending) != 2 {
		t.Fatalf("pending timers = %d, want 2", len(pending))
	}
	sort.Slice(pending, func(i, j int) bool { return pending[i].TimerID < pending[j].TimerID })
	wantOrder := make([]string, 0, 2)
	for _, tm := range pending {
		var pl deliveryTimerPayload
		if err := json.Unmarshal(tm.Payload, &pl); err != nil {
			t.Fatalf("payload: %v", err)
		}
		rec, err := fs.GetDelivery(context.Background(), pl.Project, pl.Location, pl.DeliveryID)
		if err != nil {
			t.Fatalf("delivery lookup: %v", err)
		}
		wantOrder = append(wantOrder, rec.FunctionID)
	}
	res, aerr := a.ControlAdvance(functionsVirtualBase.Add(time.Second))
	if aerr != nil || res.Incomplete {
		t.Fatalf("advance res=%+v err=%v", res, aerr)
	}
	calls, funcs := exec.snapshot()
	if len(calls) != 2 || len(funcs) != 2 {
		t.Fatalf("invocations = %d funcs=%v, want 2", len(calls), funcs)
	}
	if funcs[0] != wantOrder[0] || funcs[1] != wantOrder[1] {
		t.Fatalf("invocation order = %v, want authority order %v", funcs, wantOrder)
	}
	for i, at := range calls {
		if !at.Equal(functionsVirtualBase) {
			t.Fatalf("call[%d] slot time = %v, want %v", i, at, functionsVirtualBase)
		}
	}
	for _, d := range deliveries(t, s) {
		if d.Status != functionsstore.DeliveryDelivered || !d.UpdateTime.Equal(functionsVirtualBase) || d.Attempts != 1 {
			t.Fatalf("delivery = %+v, want delivered at slot %v", d, functionsVirtualBase)
		}
	}
}

func TestVirtualFunctionsThrottleRepollAndExhaustion(t *testing.T) {
	t.Run("repoll at slot time", func(t *testing.T) {
		a, c := newFunctionsVirtualClient(t, authority.Limits{AckTimeoutMs: 1000}, nil)
		exec := &vtDeliveryRecordingExecutor{}
		fs := functionsstore.NewMemoryStore()
		s := NewService(fs, store.NewMemoryResourceStore(), WithExecutor(exec), WithAccountConcurrencyLimit(0))
		in := FunctionInput{
			Runtime:          "nodejs20",
			EntryPoint:       "handler",
			MaxInstanceCount: 1,
			EventTrigger: &functionsstore.EventTrigger{
				EventType: "google.pubsub.topic.publish", Resource: "projects/proj/topics/t",
			},
		}
		if _, _, err := s.CreateFunction(context.Background(), "proj", "us-central1", "fn", in, V2); err != nil {
			t.Fatalf("create: %v", err)
		}
		s.SetEffectBoundary(c.Boundary())
		s.SetVirtualTimer(c)
		startFunctionsVirtualRun(t, c, s)

		dispatchToTopic(context.Background(), s, "throttled", "payload")
		// Hold the single instance slot so CallFunction returns RESOURCE_EXHAUSTED.
		release, err := s.gate.acquire("proj", "proj/us-central1/fn", 1, 0)
		if err != nil {
			t.Fatalf("acquire slot: %v", err)
		}
		res, aerr := a.ControlStep(false)
		if aerr != nil {
			t.Fatalf("step first throttle: %v", aerr)
		}
		if res.Incomplete {
			t.Fatalf("throttle step incomplete: %+v", res)
		}
		if exec.count() != 0 {
			t.Fatalf("throttled delivery reached executor %d times", exec.count())
		}
		pending := c.PendingTimers()
		if len(pending) != 1 {
			t.Fatalf("pending after throttle = %d, want 1", len(pending))
		}
		wantRepoll := functionsVirtualBase.Add(200 * time.Millisecond)
		if !pending[0].DueTime.Time.Equal(wantRepoll) {
			t.Fatalf("throttle re-poll due = %v, want %v", pending[0].DueTime.Time, wantRepoll)
		}
		rec := deliveries(t, s)[0]
		if rec.Status != functionsstore.DeliveryPending || rec.Attempts != 0 || rec.Error != "" {
			t.Fatalf("record after throttle re-poll = %+v", rec)
		}
		release()

		res, aerr = a.ControlAdvance(functionsVirtualBase.Add(2 * time.Second))
		if aerr != nil || res.Incomplete {
			t.Fatalf("advance repoll res=%+v err=%v", res, aerr)
		}
		calls, _ := exec.snapshot()
		if len(calls) != 1 || !calls[0].Equal(wantRepoll) {
			t.Fatalf("invocation times = %v, want [%v]", calls, wantRepoll)
		}
		rec = deliveries(t, s)[0]
		if rec.Status != functionsstore.DeliveryDelivered || rec.Attempts != 1 || !rec.UpdateTime.Equal(wantRepoll) {
			t.Fatalf("delivered record = %+v", rec)
		}
	})

	t.Run("bounded exhaustion stays pending without DLQ", func(t *testing.T) {
		a, c := newFunctionsVirtualClient(t, authority.Limits{AckTimeoutMs: 1000}, nil)
		exec := &vtDeliveryRecordingExecutor{}
		subs := &fakeSubs{dlqTopic: "dlq", maxAttempts: 2, ok: true}
		fs := functionsstore.NewMemoryStore()
		s := NewService(fs, store.NewMemoryResourceStore(), WithExecutor(exec), WithSubscriptions(subs))
		in := FunctionInput{
			Runtime:          "nodejs20",
			EntryPoint:       "handler",
			MaxInstanceCount: 1,
			EventTrigger: &functionsstore.EventTrigger{
				EventType: "google.pubsub.topic.publish", Resource: "projects/proj/topics/t", Retry: true,
			},
		}
		if _, _, err := s.CreateFunction(context.Background(), "proj", "us-central1", "fn", in, V2); err != nil {
			t.Fatalf("create: %v", err)
		}
		setDeliverySubscription(t, fs, "fn", "sub")
		s.SetEffectBoundary(c.Boundary())
		s.SetVirtualTimer(c)
		startFunctionsVirtualRun(t, c, s)

		dispatchToTopic(context.Background(), s, "persist", "payload")
		release, err := s.gate.acquire("proj", "proj/us-central1/fn", 1, 0)
		if err != nil {
			t.Fatalf("acquire slot: %v", err)
		}
		defer release()
		res, aerr := a.ControlRunUntilIdle(nil)
		if aerr != nil || res.Incomplete {
			t.Fatalf("run until idle res=%+v err=%v", res, aerr)
		}
		if exec.count() != 0 {
			t.Fatalf("persistently throttled delivery invoked %d times", exec.count())
		}
		if len(c.PendingTimers()) != 0 {
			t.Fatalf("pending after throttle exhaustion = %d, want 0", len(c.PendingTimers()))
		}
		rec := deliveries(t, s)[0]
		if rec.Status != functionsstore.DeliveryPending || rec.Attempts != 0 || rec.Error == "" {
			t.Fatalf("exhausted throttle record = %+v", rec)
		}
		if rec.DeadLetterTopic != "" || subs.published != 0 {
			t.Fatalf("throttled delivery was dead-lettered: %+v published=%d", rec, subs.published)
		}
	})
}

func TestVirtualFunctionsDuplicateAndStaleWakeIdempotent(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: functionsVirtualBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	exec := &vtDeliveryRecordingExecutor{fn: func(int, context.Context, container.Request) (container.Result, error) {
		return container.Result{}, errors.New("fail once")
	}}
	s, _ := newDeliveryService(t, WithExecutor(exec))
	createRetryEventFunction(t, s, "fn", true)
	fake := newVTFakeDeliveryClient(nil)
	s.setVirtualTimerClient(fake)
	dispatchToTopic(context.Background(), s, "dup", "payload")
	first := fake.firstPending()
	if first.TimerID == "" {
		t.Fatal("no timer registered")
	}
	tr, b := functionsBoundTracker(t, "S1", functionsVirtualBase)
	s.SetEffectBoundary(b)
	wake := virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: first.TimerID, LeaseToken: first.LeaseToken,
		DueTime: first.DueTime, SlotTime: virtualtime.NewTimestamp(functionsVirtualBase),
	}
	res := functionsTrackedWake(t, tr, s, wake)
	if res.Result != virtualtime.AckRetry || len(res.CascadedTimerIDs) != 1 {
		t.Fatalf("first wake result = %+v, want retry with cascade", res)
	}
	if exec.count() != 1 {
		t.Fatalf("invocations = %d, want 1", exec.count())
	}
	regs := fake.registerCount()
	wake2 := wake
	wake2.WakeID = "W2"
	resDup := functionsTrackedWake(t, tr, s, wake2)
	if resDup.Result != res.Result || len(resDup.CascadedTimerIDs) != len(res.CascadedTimerIDs) {
		t.Fatalf("duplicate wake result = %+v, want cached %+v", resDup, res)
	}
	if exec.count() != 1 {
		t.Fatalf("duplicate wake invoked %d times, want 1", exec.count())
	}
	if fake.registerCount() != regs {
		t.Fatalf("duplicate wake registered extra timers: %d -> %d", regs, fake.registerCount())
	}
	rec := deliveries(t, s)[0]
	if rec.Attempts != 1 || rec.Status != functionsstore.DeliveryPending {
		t.Fatalf("record after duplicate retry wake = %+v", rec)
	}

	// Stale wake for a valid but missing/non-current delivery timer is a no-op.
	staleID := deliveryTimerID("proj", "us-central1", "missing", 1, functionsVirtualBase)
	resStale := functionsTrackedWake(t, tr, s, virtualtime.WakeEvent{
		WakeID: "W3", SlotID: "S1", TimerID: staleID, LeaseToken: "lease",
		DueTime: virtualtime.NewTimestamp(functionsVirtualBase), SlotTime: virtualtime.NewTimestamp(functionsVirtualBase),
	})
	if resStale.Result != virtualtime.AckOK {
		t.Fatalf("stale valid timer wake result = %+v, want ok", resStale)
	}
	if exec.count() != 1 {
		t.Fatalf("stale wake invoked executor: calls=%d", exec.count())
	}
	if !tr.Quiescent() || tr.Poisoned() {
		t.Fatalf("duplicate/stale wake left tracker non-quiescent: %+v", tr.Snapshot())
	}
}

func TestVirtualFunctionsBoundedIgnoreContextInvocationIncompleteAndTracked(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: functionsVirtualBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	exec := &vtDeliveryRecordingExecutor{fn: func(_ int, _ context.Context, _ container.Request) (container.Result, error) {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		return container.Result{Payload: []byte("ok")}, nil
	}}
	s, _ := newDeliveryService(t, WithExecutor(exec))
	createRetryEventFunction(t, s, "fn", true)
	fake := newVTFakeDeliveryClient(nil)
	fake.ackTimeoutMS = 300
	s.setVirtualTimerClient(fake)
	dispatchToTopic(context.Background(), s, "block", "payload")
	first := fake.firstPending()
	tr, b := functionsBoundTracker(t, "S1", functionsVirtualBase)
	s.SetEffectBoundary(b)
	wake := virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: first.TimerID, LeaseToken: first.LeaseToken,
		DueTime: first.DueTime, SlotTime: virtualtime.NewTimestamp(functionsVirtualBase),
	}
	start := time.Now()
	res := functionsTrackedWake(t, tr, s, wake)
	elapsed := time.Since(start)
	if res.Result != virtualtime.AckIncomplete || res.Error == nil || res.Error.Code != string(virtualtime.CodeIncomplete) {
		t.Fatalf("blocking invocation result = %+v, want incomplete", res)
	}
	if elapsed >= 300*time.Millisecond {
		t.Fatalf("blocking invocation returned after %v, want < AckTimeout 300ms", elapsed)
	}
	if tr.Pending() == 0 || b.Quiescent() {
		t.Fatalf("tracked effect obligation not pending: pending=%d quiescent=%v", tr.Pending(), b.Quiescent())
	}
	if fake.registerCount() != 1 || len(fake.PendingTimers()) != 1 {
		t.Fatalf("incomplete invocation registered extra timers: regs=%d pending=%d", fake.registerCount(), len(fake.PendingTimers()))
	}
	rec := deliveries(t, s)[0]
	if rec.Status != functionsstore.DeliveryPending || rec.Attempts != 0 {
		t.Fatalf("incomplete invocation mutated record: %+v", rec)
	}
	close(release)
	waitFunctionsTrackerQuiescent(t, tr, b)
	if tr.Poisoned() {
		t.Fatalf("tracker poisoned by bounded effect: %+v", tr.Snapshot())
	}
}

func TestVirtualFunctionsReconcileRestoreAndOverdue(t *testing.T) {
	t.Run("restore adopts pending authority timer", func(t *testing.T) {
		a, c := newFunctionsVirtualClient(t, authority.Limits{AckTimeoutMs: 1000}, nil)
		exec := &vtDeliveryRecordingExecutor{fn: func(n int, _ context.Context, req container.Request) (container.Result, error) {
			if n == 1 {
				return container.Result{}, errors.New("transient")
			}
			return container.Result{Payload: []byte("ok")}, nil
		}}
		fs := functionsstore.NewMemoryStore()
		s1 := NewService(fs, store.NewMemoryResourceStore(), WithExecutor(exec))
		createRetryEventFunction(t, s1, "fn", true)
		s1.SetEffectBoundary(c.Boundary())
		s1.SetVirtualTimer(c)
		var active atomic.Value
		active.Store(s1)
		runCtx, cancelRun := context.WithCancel(context.Background())
		runDone := make(chan error, 1)
		go func() {
			runDone <- c.Run(runCtx, func(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
				return active.Load().(*Service).HandleVirtualWake(ctx, wake)
			})
		}()
		t.Cleanup(func() {
			cancelRun()
			select {
			case <-runDone:
			case <-time.After(3 * time.Second):
				t.Error("client Run did not stop")
			}
		})
		dispatchToTopic(context.Background(), s1, "restore", "payload")
		// Execute the first attempt (fails) so a pending retry timer exists.
		res, aerr := a.ControlStep(false)
		if aerr != nil || res.Incomplete {
			t.Fatalf("first step res=%+v err=%v", res, aerr)
		}
		pending := c.PendingTimers()
		if len(pending) != 1 {
			t.Fatalf("pending retry timers = %d, want 1", len(pending))
		}
		// New service over the same store/client (post-restart state).
		exec2 := &vtDeliveryRecordingExecutor{}
		s2 := NewService(fs, store.NewMemoryResourceStore(), WithExecutor(exec2))
		s2.SetEffectBoundary(c.Boundary())
		if err := s2.SetVirtualTimerContext(context.Background(), c); err != nil {
			t.Fatalf("SetVirtualTimerContext restore: %v", err)
		}
		if got := len(c.PendingTimers()); got != 1 {
			t.Fatalf("pending after restore reconcile = %d, want 1", got)
		}
		if err := s2.ReconcileVirtualTimers(context.Background()); err != nil {
			t.Fatalf("ReconcileVirtualTimers: %v", err)
		}
		if got := len(c.PendingTimers()); got != 1 {
			t.Fatalf("idempotent reconcile pending = %d, want 1", got)
		}
		active.Store(s2)
		res, aerr = a.ControlAdvance(functionsVirtualBase.Add(time.Second))
		if aerr != nil || res.Incomplete {
			t.Fatalf("advance after restore res=%+v err=%v", res, aerr)
		}
		calls, _ := exec2.snapshot()
		wantRetry := functionsVirtualBase.Add(200 * time.Millisecond)
		if len(calls) != 1 || !calls[0].Equal(wantRetry) {
			t.Fatalf("restored invocations = %v, want [%v]", calls, wantRetry)
		}
		rec := deliveries(t, s2)[0]
		if rec.Status != functionsstore.DeliveryDelivered || rec.Attempts != 2 || !rec.UpdateTime.Equal(wantRetry) {
			t.Fatalf("restored delivery = %+v", rec)
		}
	})

	t.Run("overdue persisted pending delivery registers clamped timer", func(t *testing.T) {
		clock.SetGlobalClock(clock.FixedClock{T: functionsVirtualBase})
		t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
		fs := functionsstore.NewMemoryStore()
		seedSvc := NewService(fs, store.NewMemoryResourceStore())
		createRetryEventFunction(t, seedSvc, "fn", true)
		old := functionsVirtualBase.Add(-10 * time.Second)
		rec := functionsstore.Delivery{
			ID: "d-overdue", Project: "proj", Location: "us-central1", FunctionID: "fn",
			Source: eventing.SourcePubSub, EventType: eventing.TypePubSubPublish,
			Resource: "projects/proj/topics/t", EventID: "late", Data: "late-payload",
			Status: functionsstore.DeliveryPending, CreateTime: old, UpdateTime: old,
		}
		if err := fs.CreateDelivery(context.Background(), "proj", "us-central1", rec); err != nil {
			t.Fatalf("seed delivery: %v", err)
		}
		exec := &vtDeliveryRecordingExecutor{}
		s := NewService(fs, store.NewMemoryResourceStore(), WithExecutor(exec))
		fake := newVTFakeDeliveryClient(nil)
		s.setVirtualTimerClient(fake)
		if err := s.ReconcileVirtualTimers(context.Background()); err != nil {
			t.Fatalf("ReconcileVirtualTimers: %v", err)
		}
		regs := fake.registersCopy()
		if len(regs) != 1 {
			t.Fatalf("overdue reconcile registers = %d, want 1", len(regs))
		}
		if !regs[0].DueTime.Time.Equal(functionsVirtualBase) {
			t.Fatalf("overdue timer due = %v, want clamped committed time %v", regs[0].DueTime.Time, functionsVirtualBase)
		}
		if regs[0].OwnerID != deliveryTimerOwnerID || regs[0].Kind != deliveryTimerKind {
			t.Fatalf("overdue timer owner/kind = %q/%q", regs[0].OwnerID, regs[0].Kind)
		}
		if err := s.ReconcileVirtualTimers(context.Background()); err != nil {
			t.Fatalf("second reconcile: %v", err)
		}
		if got := len(fake.registersCopy()); got != 1 {
			t.Fatalf("idempotent reconcile registered extra timers: %d", got)
		}
		first := fake.firstPending()
		tr, b := functionsBoundTracker(t, "S-overdue", functionsVirtualBase)
		s.SetEffectBoundary(b)
		res := functionsTrackedWake(t, tr, s, virtualtime.WakeEvent{
			WakeID: "W-overdue", SlotID: "S-overdue", TimerID: first.TimerID, LeaseToken: first.LeaseToken,
			DueTime: first.DueTime, SlotTime: virtualtime.NewTimestamp(functionsVirtualBase),
		})
		if res.Result != virtualtime.AckOK {
			t.Fatalf("overdue wake result = %+v, want ok", res)
		}
		calls, _ := exec.snapshot()
		if len(calls) != 1 || !calls[0].Equal(functionsVirtualBase) {
			t.Fatalf("overdue invocation times = %v, want [%v]", calls, functionsVirtualBase)
		}
		got, err := fs.GetDelivery(context.Background(), "proj", "us-central1", "d-overdue")
		if err != nil {
			t.Fatalf("get delivery: %v", err)
		}
		if got.Status != functionsstore.DeliveryDelivered || got.Attempts != 1 || !got.UpdateTime.Equal(functionsVirtualBase) {
			t.Fatalf("overdue delivery = %+v", got)
		}
	})
}

func TestVirtualFunctionsTimerCRUDRollbackAndFreshKeys(t *testing.T) {
	newSeeded := func(t *testing.T, n int) (*Service, *vtDeliveryFakeClient, []string) {
		t.Helper()
		clock.SetGlobalClock(clock.FixedClock{T: functionsVirtualBase})
		t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
		s, _ := newDeliveryService(t, WithExecutor(&vtDeliveryRecordingExecutor{}))
		createRetryEventFunction(t, s, "fn", false)
		fake := newVTFakeDeliveryClient(nil)
		if err := s.setVirtualTimerClientContext(context.Background(), fake); err != nil {
			t.Fatalf("attach fake: %v", err)
		}
		subs := make([]string, 0, n)
		for i := 0; i < n; i++ {
			// Unique event IDs create distinct delivery records/timers.
			s.DispatchEvent(context.Background(), eventing.Event{
				Project: "proj", EventType: eventing.TypePubSubPublish,
				Resource: "projects/proj/topics/t", Source: eventing.SourcePubSub,
				EventID: "ev-" + string(rune('a'+i)), Data: []byte("x"),
			})
		}
		if got := len(fake.PendingTimers()); got != n {
			t.Fatalf("seeded pending timers = %d, want %d", got, n)
		}
		for _, tm := range fake.PendingTimers() {
			subs = append(subs, tm.TimerID)
		}
		return s, fake, subs
	}

	t.Run("detach cancel failure restores canceled timers with fresh keys", func(t *testing.T) {
		s, old, _ := newSeeded(t, 2)
		oldKeys := make(map[string]string)
		for _, tm := range old.PendingTimers() {
			oldKeys[tm.TimerID] = tm.IdempotencyKey
		}
		cancelCalls := 0
		old.setCancelHook(func(string) error {
			cancelCalls++
			if cancelCalls == 2 {
				return errors.New("injected cancel failure")
			}
			return nil
		})
		if err := s.SetVirtualTimerContext(context.Background(), nil); err == nil {
			t.Fatal("expected detach cancel failure")
		}
		if s.deliveries.virtualClient() != old {
			t.Fatal("failed detach changed active virtual client")
		}
		pending := old.PendingTimers()
		if len(pending) != 2 {
			t.Fatalf("pending after detach rollback = %d, want 2", len(pending))
		}
		for _, tm := range pending {
			if tm.State != "pending" {
				t.Fatalf("restored timer %s state = %q, want pending", tm.TimerID, tm.State)
			}
		}
		// The canceled+restored timer must use a fresh idempotency key.
		restoredFresh := false
		for _, tm := range pending {
			if tm.IdempotencyKey != oldKeys[tm.TimerID] {
				restoredFresh = true
			}
		}
		if !restoredFresh {
			t.Fatal("restored canceled timer reused old idempotency key")
		}
		old.setCancelHook(nil)
		if err := s.SetVirtualTimerContext(context.Background(), nil); err != nil {
			t.Fatalf("detach retry: %v", err)
		}
		if s.deliveries.virtualClient() != nil || len(old.PendingTimers()) != 0 {
			t.Fatalf("detach retry did not clear client/timers: client=%v pending=%d", s.deliveries.virtualClient(), len(old.PendingTimers()))
		}
	})

	t.Run("client swap cancel failure restores old timers with fresh keys", func(t *testing.T) {
		s, old, _ := newSeeded(t, 2)
		oldKeys := make(map[string]string)
		for _, tm := range old.PendingTimers() {
			oldKeys[tm.TimerID] = tm.IdempotencyKey
		}
		newClient := newVTFakeDeliveryClient(nil)
		cancelCalls := 0
		old.setCancelHook(func(string) error {
			cancelCalls++
			if cancelCalls == 2 {
				return errors.New("injected old cancel failure")
			}
			return nil
		})
		if err := s.setVirtualTimerClientContext(context.Background(), newClient); err == nil {
			t.Fatal("expected swap cancel failure")
		}
		if s.deliveries.virtualClient() != old {
			t.Fatal("failed swap changed active client")
		}
		if got := len(old.PendingTimers()); got != 2 {
			t.Fatalf("old pending after swap cancel rollback = %d, want 2", got)
		}
		if got := len(newClient.PendingTimers()); got != 0 {
			t.Fatalf("new pending after swap cancel rollback = %d, want 0", got)
		}
		restoredFresh := false
		for _, tm := range old.PendingTimers() {
			if tm.IdempotencyKey != oldKeys[tm.TimerID] {
				restoredFresh = true
			}
		}
		if !restoredFresh {
			t.Fatal("swap rollback did not restore canceled old timer with a fresh key")
		}
	})

	t.Run("client swap registration failure compensates new timers", func(t *testing.T) {
		s, old, _ := newSeeded(t, 2)
		newClient := newVTFakeDeliveryClient(nil)
		newCalls := 0
		newClient.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
			newCalls++
			if newCalls == 2 {
				return errors.New("injected replacement register failure")
			}
			return nil
		})
		if err := s.setVirtualTimerClientContext(context.Background(), newClient); err == nil {
			t.Fatal("expected swap register failure")
		}
		if s.deliveries.virtualClient() != old {
			t.Fatal("failed swap changed active client")
		}
		if got := len(old.PendingTimers()); got != 2 {
			t.Fatalf("old pending after swap rollback = %d, want 2", got)
		}
		if got := len(newClient.PendingTimers()); got != 0 {
			t.Fatalf("new pending after compensation = %d, want 0", got)
		}
		if len(newClient.cancellationsCopy()) == 0 {
			t.Fatal("new client's first replacement timer was not compensated/canceled")
		}
	})

	t.Run("compensation error is surfaced", func(t *testing.T) {
		s, old, _ := newSeeded(t, 2)
		cancelCalls := 0
		old.setCancelHook(func(string) error {
			cancelCalls++
			if cancelCalls == 2 {
				return errors.New("cancel fail")
			}
			return nil
		})
		old.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
			return errors.New("restore fail")
		})
		err := s.SetVirtualTimerContext(context.Background(), nil)
		if err == nil || !strings.Contains(err.Error(), "compensation failed") {
			t.Fatalf("compensation error not propagated: %v", err)
		}
		if s.deliveries.virtualClient() != old {
			t.Fatal("failed detach changed active client despite compensation error")
		}
	})

	t.Run("reconcile registration failure compensates partial timers", func(t *testing.T) {
		clock.SetGlobalClock(clock.FixedClock{T: functionsVirtualBase})
		t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
		fs := functionsstore.NewMemoryStore()
		seed := NewService(fs, store.NewMemoryResourceStore())
		createRetryEventFunction(t, seed, "fn", true)
		for i := 0; i < 2; i++ {
			if err := fs.CreateDelivery(context.Background(), "proj", "us-central1", functionsstore.Delivery{
				ID: "d" + string(rune('1'+i)), Project: "proj", Location: "us-central1", FunctionID: "fn",
				Source: eventing.SourcePubSub, EventType: eventing.TypePubSubPublish,
				Resource: "projects/proj/topics/t", Data: "x", Status: functionsstore.DeliveryPending,
				CreateTime: functionsVirtualBase, UpdateTime: functionsVirtualBase,
			}); err != nil {
				t.Fatalf("seed delivery: %v", err)
			}
		}
		s := NewService(fs, store.NewMemoryResourceStore())
		fake := newVTFakeDeliveryClient(nil)
		calls := 0
		fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
			calls++
			if calls == 2 {
				return errors.New("injected reconcile register failure")
			}
			return nil
		})
		if err := s.setVirtualTimerClientContext(context.Background(), fake); err == nil {
			t.Fatal("expected reconcile register failure")
		}
		if got := len(fake.PendingTimers()); got != 0 {
			t.Fatalf("pending after reconcile rollback = %d, want 0", got)
		}
		if len(fake.cancellationsCopy()) == 0 {
			t.Fatal("partial reconcile registration was not compensated")
		}
		s.deliveries.vtMu.Lock()
		localTimers := len(s.deliveries.timers)
		s.deliveries.vtMu.Unlock()
		if localTimers != 0 {
			t.Fatalf("local timers after failed reconcile = %d, want 0", localTimers)
		}
	})
}

func TestVirtualFunctionsReconcileAtomicWithConcurrentSlotFence(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: functionsVirtualBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	fs := functionsstore.NewMemoryStore()
	seed := NewService(fs, store.NewMemoryResourceStore())
	createRetryEventFunction(t, seed, "fn", true)
	if err := fs.CreateDelivery(context.Background(), "proj", "us-central1", functionsstore.Delivery{
		ID: "d-atomic", Project: "proj", Location: "us-central1", FunctionID: "fn",
		Source: eventing.SourcePubSub, EventType: eventing.TypePubSubPublish,
		Resource: "projects/proj/topics/t", Data: "x", Status: functionsstore.DeliveryPending,
		CreateTime: functionsVirtualBase, UpdateTime: functionsVirtualBase,
	}); err != nil {
		t.Fatalf("seed delivery: %v", err)
	}
	s := NewService(fs, store.NewMemoryResourceStore())
	fake := newVTFakeDeliveryClient(nil)
	boundary := virtualtime.NewEffectBoundary()
	s.SetEffectBoundary(boundary)
	tracker := virtualtime.NewVirtualTaskTracker("S-atomic", functionsVirtualBase)
	t.Cleanup(func() {
		boundary.ClearSlot(tracker)
		tracker.Close()
	})
	var hookOnce sync.Once
	var bindCompletedDuringIdle bool
	bindDone := make(chan struct{})
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
		hookOnce.Do(func() {
			go func() {
				boundary.BindSlot(tracker)
				close(bindDone)
			}()
			select {
			case <-bindDone:
				bindCompletedDuringIdle = true
			case <-time.After(50 * time.Millisecond):
			}
		})
		return nil
	})
	if err := s.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatalf("atomic attach/reconcile: %v", err)
	}
	select {
	case <-bindDone:
	case <-time.After(time.Second):
		t.Fatal("BindSlot did not complete after idle reconcile returned")
	}
	if bindCompletedDuringIdle {
		t.Fatal("BindSlot acquired boundary while idle reconcile still in progress")
	}
	if tracker.Poisoned() || tracker.UntrackedMutations() != 0 {
		t.Fatalf("concurrent fence poisoned tracker: %+v", tracker.Snapshot())
	}
	if got := len(fake.PendingTimers()); got != 1 {
		t.Fatalf("reconcile timers = %d, want 1", got)
	}
}

func TestVirtualFunctionsFencedAttachReconcileAndGuardPoison(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: functionsVirtualBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	exec := &vtDeliveryRecordingExecutor{}
	s, _ := newDeliveryService(t, WithExecutor(exec))
	createRetryEventFunction(t, s, "fn", true)
	fake1 := newVTFakeDeliveryClient(nil)
	if err := s.setVirtualTimerClientContext(context.Background(), fake1); err != nil {
		t.Fatalf("attach fake1: %v", err)
	}
	dispatchToTopic(context.Background(), s, "guarded", "payload")
	first := fake1.firstPending()
	if first.TimerID == "" {
		t.Fatal("no timer registered")
	}

	boundary := virtualtime.NewEffectBoundary()
	s.SetEffectBoundary(boundary)
	tracker := virtualtime.NewVirtualTaskTracker("S-fence", functionsVirtualBase)
	boundary.BindSlot(tracker)

	fake2 := newVTFakeDeliveryClient(nil)
	err := s.setVirtualTimerClientContext(context.Background(), fake2)
	if !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced attach error = %v, want VirtualTimeAdvanceInProgress", err)
	}
	if tracker.Poisoned() || tracker.UntrackedMutations() != 0 {
		t.Fatalf("fenced attach tracker = %+v, want unpoisoned", tracker.Snapshot())
	}
	if s.deliveries.virtualClient() != fake1 || len(fake2.PendingTimers()) != 0 {
		t.Fatal("fenced attach replaced client or registered timers")
	}
	if err := s.ReconcileVirtualTimers(context.Background()); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced reconcile error = %v, want VirtualTimeAdvanceInProgress", err)
	}
	if tracker.Poisoned() {
		t.Fatalf("fenced reconcile poisoned tracker: %+v", tracker.Snapshot())
	}
	// Untracked business dispatch during a bound slot fence poisons and must not
	// create a delivery/timer.
	beforeDeliveries := len(deliveries(t, s))
	dispatchToTopic(context.Background(), s, "blocked", "blocked")
	if !tracker.Poisoned() || tracker.Quiescent() || tracker.UntrackedMutations() == 0 {
		t.Fatalf("untracked dispatch tracker = %+v, want poisoned", tracker.Snapshot())
	}
	if got := len(deliveries(t, s)); got != beforeDeliveries {
		t.Fatalf("untracked dispatch created %d deliveries, want %d", got, beforeDeliveries)
	}
	if exec.count() != 0 {
		t.Fatalf("untracked dispatch invoked executor %d times", exec.count())
	}
	boundary.ClearSlot(tracker)
	tracker.Close()

	// Untracked direct wake during a fresh fence returns incomplete, poisons,
	// and never invokes or registers a cascade.
	tr2, b2 := functionsBoundTracker(t, "S-poison-wake", functionsVirtualBase)
	s.SetEffectBoundary(b2)
	res, err := s.HandleVirtualWake(context.Background(), virtualtime.WakeEvent{
		WakeID: "W-untracked", SlotID: "S-poison-wake", TimerID: first.TimerID,
		LeaseToken: first.LeaseToken, DueTime: first.DueTime,
		SlotTime: virtualtime.NewTimestamp(functionsVirtualBase),
	})
	if err != nil {
		t.Fatalf("HandleVirtualWake: %v", err)
	}
	if res.Result != virtualtime.AckIncomplete || res.Error == nil || res.Error.Code != string(virtualtime.CodeIncomplete) {
		t.Fatalf("untracked wake result = %+v, want incomplete", res)
	}
	if !tr2.Poisoned() || tr2.Quiescent() {
		t.Fatalf("untracked wake tracker = %+v, want poisoned", tr2.Snapshot())
	}
	if exec.count() != 0 || fake1.registerCount() != 1 {
		t.Fatalf("untracked wake invoked/registered: calls=%d regs=%d", exec.count(), fake1.registerCount())
	}
	b2.ClearSlot(tr2)
	tr2.Close()

	// Direct internal timer map mutation is guarded: untracked call fails and
	// poisons without changing the timer map.
	tr3, b3 := functionsBoundTracker(t, "S-poison-map", functionsVirtualBase)
	s.SetEffectBoundary(b3)
	if err := s.deliveries.forgetTimer(context.Background(), first.TimerID); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked timer map mutation error = %v, want VirtualTimeIncomplete", err)
	}
	if !tr3.Poisoned() || tr3.Quiescent() {
		t.Fatalf("untracked timer mutation tracker = %+v, want poisoned", tr3.Snapshot())
	}
	if _, ok := s.deliveries.timerState(first.TimerID); !ok {
		t.Fatal("rejected timer map mutation removed timer state")
	}
	b3.ClearSlot(tr3)
	tr3.Close()

	// A tracked wake settles quiescently and delivers once.
	tr4, b4 := functionsBoundTracker(t, "S-ok", functionsVirtualBase)
	s.SetEffectBoundary(b4)
	res2 := functionsTrackedWake(t, tr4, s, virtualtime.WakeEvent{
		WakeID: "W-ok", SlotID: "S-ok", TimerID: first.TimerID, LeaseToken: first.LeaseToken,
		DueTime: first.DueTime, SlotTime: virtualtime.NewTimestamp(functionsVirtualBase),
	})
	if res2.Result != virtualtime.AckOK {
		t.Fatalf("tracked wake result = %+v, want ok", res2)
	}
	if exec.count() != 1 {
		t.Fatalf("tracked wake invocations = %d, want 1", exec.count())
	}
	if !tr4.Quiescent() || tr4.Poisoned() {
		t.Fatalf("tracked wake did not settle quiescently: %+v", tr4.Snapshot())
	}
}

type vtDeliveryMinimalClient struct {
	inner *vtDeliveryFakeClient
}

func (m *vtDeliveryMinimalClient) RegisterTimer(ctx context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
	return m.inner.RegisterTimer(ctx, req)
}
func (m *vtDeliveryMinimalClient) CancelTimer(ctx context.Context, id string) (*virtualtime.TimerCancelResponse, error) {
	return m.inner.CancelTimer(ctx, id)
}
func (m *vtDeliveryMinimalClient) Boundary() *virtualtime.EffectBoundary { return m.inner.Boundary() }
func (m *vtDeliveryMinimalClient) EffectiveLimits() virtualtime.Limits {
	return m.inner.EffectiveLimits()
}

func TestVirtualFunctionsReconcileWithMinimalClientIsIdempotent(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: functionsVirtualBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	s, _ := newDeliveryService(t, WithExecutor(&vtDeliveryRecordingExecutor{}))
	createRetryEventFunction(t, s, "fn", true)
	fake := newVTFakeDeliveryClient(nil)
	minimal := &vtDeliveryMinimalClient{inner: fake}
	if err := s.setVirtualTimerClientContext(context.Background(), minimal); err != nil {
		t.Fatalf("attach minimal client: %v", err)
	}
	dispatchToTopic(context.Background(), s, "minimal", "payload")
	if got := fake.registerCount(); got != 1 {
		t.Fatalf("dispatch registers = %d, want 1", got)
	}
	for i := 0; i < 2; i++ {
		if err := s.ReconcileVirtualTimers(context.Background()); err != nil {
			t.Fatalf("ReconcileVirtualTimers(%d): %v", i, err)
		}
	}
	if got := fake.registerCount(); got != 1 {
		t.Fatalf("minimal reconcile registered extra timers: %d, want 1", got)
	}
}

func TestVirtualFunctionsIncompleteWakeRetriesAndSucceeds(t *testing.T) {
	t.Run("transient retry registration failure is not cached", func(t *testing.T) {
		clock.SetGlobalClock(clock.FixedClock{T: functionsVirtualBase})
		t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
		exec := &vtDeliveryRecordingExecutor{fn: func(n int, _ context.Context, _ container.Request) (container.Result, error) {
			if n == 1 {
				return container.Result{}, errors.New("transient invocation failure")
			}
			return container.Result{Payload: []byte("ok")}, nil
		}}
		s, _ := newDeliveryService(t, WithExecutor(exec))
		createRetryEventFunction(t, s, "fn", true)
		fake := newVTFakeDeliveryClient(nil)
		if err := s.setVirtualTimerClientContext(context.Background(), fake); err != nil {
			t.Fatalf("attach fake: %v", err)
		}
		dispatchToTopic(context.Background(), s, "recover-reg", "payload")
		first := fake.firstPending()
		if first.TimerID == "" {
			t.Fatal("no timer registered")
		}
		var failNext atomic.Bool
		failNext.Store(true)
		fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
			if failNext.Swap(false) {
				return errors.New("injected retry registration failure")
			}
			return nil
		})
		tr, b := functionsBoundTracker(t, "S-reg", functionsVirtualBase)
		s.SetEffectBoundary(b)
		wake := virtualtime.WakeEvent{
			WakeID: "W-reg-1", SlotID: "S-reg", TimerID: first.TimerID, LeaseToken: first.LeaseToken,
			DueTime: first.DueTime, SlotTime: virtualtime.NewTimestamp(functionsVirtualBase),
		}
		res := functionsTrackedWake(t, tr, s, wake)
		if res.Result != virtualtime.AckIncomplete {
			t.Fatalf("first wake result = %+v, want incomplete", res)
		}
		if _, cached := s.deliveries.cachedHandled(first.TimerID); cached {
			t.Fatal("AckIncomplete was cached as terminal handled result")
		}
		if _, ok := s.deliveries.timerState(first.TimerID); !ok {
			t.Fatal("retry registration failure removed original timer state")
		}
		fake.setRegisterHook(nil)
		// Replaying the same timer wake after clearing the transient failure must
		// execute and settle instead of returning cached incomplete forever.
		second := wake
		second.WakeID = "W-reg-2"
		res2 := functionsTrackedWake(t, tr, s, second)
		if res2.Result != virtualtime.AckOK {
			t.Fatalf("recovered wake result = %+v, want ok", res2)
		}
		calls, _ := exec.snapshot()
		if len(calls) != 2 {
			t.Fatalf("recovered invocations = %d, want 2", len(calls))
		}
		if _, ok := s.deliveries.timerState(first.TimerID); ok {
			t.Fatal("recovered delivered wake left local timer state")
		}
		rec := deliveries(t, s)[0]
		if rec.Status != functionsstore.DeliveryDelivered || rec.Attempts != 1 || rec.Result != "ok" {
			t.Fatalf("recovered delivery = %+v", rec)
		}
		if tr.Poisoned() {
			t.Fatalf("recovery wake poisoned tracker: %+v", tr.Snapshot())
		}
	})

	t.Run("effect timeout incomplete is not cached", func(t *testing.T) {
		clock.SetGlobalClock(clock.FixedClock{T: functionsVirtualBase})
		t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
		release := make(chan struct{})
		exec := &vtDeliveryRecordingExecutor{fn: func(n int, _ context.Context, _ container.Request) (container.Result, error) {
			if n == 1 {
				<-release
				return container.Result{Payload: []byte("first")}, nil
			}
			return container.Result{Payload: []byte("ok")}, nil
		}}
		s, _ := newDeliveryService(t, WithExecutor(exec))
		createRetryEventFunction(t, s, "fn", true)
		fake := newVTFakeDeliveryClient(nil)
		fake.ackTimeoutMS = 300
		if err := s.setVirtualTimerClientContext(context.Background(), fake); err != nil {
			t.Fatalf("attach fake: %v", err)
		}
		dispatchToTopic(context.Background(), s, "recover-timeout", "payload")
		first := fake.firstPending()
		tr, b := functionsBoundTracker(t, "S-timeout", functionsVirtualBase)
		s.SetEffectBoundary(b)
		wake := virtualtime.WakeEvent{
			WakeID: "W-timeout-1", SlotID: "S-timeout", TimerID: first.TimerID, LeaseToken: first.LeaseToken,
			DueTime: first.DueTime, SlotTime: virtualtime.NewTimestamp(functionsVirtualBase),
		}
		res := functionsTrackedWake(t, tr, s, wake)
		if res.Result != virtualtime.AckIncomplete {
			t.Fatalf("timeout wake result = %+v, want incomplete", res)
		}
		if _, cached := s.deliveries.cachedHandled(first.TimerID); cached {
			t.Fatal("timeout AckIncomplete was cached as terminal handled result")
		}
		if tr.Pending() == 0 || b.Quiescent() {
			t.Fatalf("timed-out effect obligation not tracked: pending=%d quiescent=%v", tr.Pending(), b.Quiescent())
		}
		close(release)
		waitFunctionsTrackerQuiescent(t, tr, b)
		second := wake
		second.WakeID = "W-timeout-2"
		res2 := functionsTrackedWake(t, tr, s, second)
		if res2.Result != virtualtime.AckOK {
			t.Fatalf("recovered timeout wake result = %+v, want ok", res2)
		}
		if tr.Poisoned() || !tr.Quiescent() {
			t.Fatalf("timeout recovery left tracker non-quiescent/poisoned: %+v", tr.Snapshot())
		}
		rec := deliveries(t, s)[0]
		if rec.Status != functionsstore.DeliveryDelivered || rec.Attempts != 1 || rec.Result != "ok" {
			t.Fatalf("timeout recovered delivery = %+v", rec)
		}
	})
}

func TestVirtualFunctionsDispatchAtomicWithConcurrentSlotFence(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: functionsVirtualBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	s, _ := newDeliveryService(t, WithExecutor(&vtDeliveryRecordingExecutor{}))
	createRetryEventFunction(t, s, "fn", true)
	fake := newVTFakeDeliveryClient(nil)
	if err := s.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatalf("attach fake: %v", err)
	}
	boundary := virtualtime.NewEffectBoundary()
	s.SetEffectBoundary(boundary)
	tracker := virtualtime.NewVirtualTaskTracker("S-dispatch-atomic", functionsVirtualBase)
	t.Cleanup(func() {
		boundary.ClearSlot(tracker)
		tracker.Close()
	})
	var hookOnce sync.Once
	var bindCompletedDuringIdle bool
	bindDone := make(chan struct{})
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
		hookOnce.Do(func() {
			go func() {
				boundary.BindSlot(tracker)
				close(bindDone)
			}()
			select {
			case <-bindDone:
				bindCompletedDuringIdle = true
			case <-time.After(50 * time.Millisecond):
			}
		})
		return nil
	})
	if err := s.DispatchEventContext(context.Background(), eventing.Event{
		Project: "proj", EventType: eventing.TypePubSubPublish,
		Resource: "projects/proj/topics/t", Source: eventing.SourcePubSub,
		EventID: "atomic", Data: []byte("payload"),
	}); err != nil {
		t.Fatalf("DispatchEventContext: %v", err)
	}
	select {
	case <-bindDone:
	case <-time.After(time.Second):
		t.Fatal("BindSlot did not complete after dispatch idle transaction returned")
	}
	if bindCompletedDuringIdle {
		t.Fatal("BindSlot acquired boundary while dispatch create/register transaction was in progress")
	}
	if tracker.Poisoned() || tracker.UntrackedMutations() != 0 {
		t.Fatalf("concurrent fence poisoned tracker: %+v", tracker.Snapshot())
	}
	if got := len(deliveries(t, s)); got != 1 {
		t.Fatalf("atomic dispatch deliveries = %d, want 1", got)
	}
	if got := len(fake.PendingTimers()); got != 1 {
		t.Fatalf("atomic dispatch timers = %d, want 1", got)
	}
	s.deliveries.vtMu.Lock()
	localTimers := len(s.deliveries.timers)
	s.deliveries.vtMu.Unlock()
	if localTimers != 1 {
		t.Fatalf("atomic dispatch local timers = %d, want 1", localTimers)
	}
}

func TestVirtualFunctionsDispatchRegistrationFailureRollsBackAndRetries(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: functionsVirtualBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	exec := &vtDeliveryRecordingExecutor{}
	s, _ := newDeliveryService(t, WithExecutor(exec))
	createRetryEventFunction(t, s, "fn", true)
	fake := newVTFakeDeliveryClient(nil)
	if err := s.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatalf("attach fake: %v", err)
	}
	var failNext atomic.Bool
	failNext.Store(true)
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
		if failNext.Swap(false) {
			return errors.New("injected dispatch registration failure")
		}
		return nil
	})
	ev := eventing.Event{
		Project: "proj", EventType: eventing.TypePubSubPublish,
		Resource: "projects/proj/topics/t", Source: eventing.SourcePubSub,
		EventID: "retry-reg", Data: []byte("payload"),
	}
	if err := s.DispatchEventContext(context.Background(), ev); err == nil {
		t.Fatal("DispatchEventContext succeeded despite registration failure")
	}
	if got := len(deliveries(t, s)); got != 0 {
		t.Fatalf("failed dispatch left %d pending deliveries, want 0", got)
	}
	if got := len(fake.PendingTimers()); got != 0 {
		t.Fatalf("failed dispatch left %d timers, want 0", got)
	}
	s.deliveries.vtMu.Lock()
	localTimers := len(s.deliveries.timers)
	s.deliveries.vtMu.Unlock()
	if localTimers != 0 {
		t.Fatalf("failed dispatch left %d local timers, want 0", localTimers)
	}
	if err := s.DispatchEventContext(context.Background(), ev); err != nil {
		t.Fatalf("DispatchEventContext retry: %v", err)
	}
	got := deliveries(t, s)
	if len(got) != 1 || got[0].Status != functionsstore.DeliveryPending {
		t.Fatalf("retry dispatch deliveries = %+v, want one pending", got)
	}
	if got := len(fake.PendingTimers()); got != 1 {
		t.Fatalf("retry dispatch timers = %d, want 1", got)
	}
	first := fake.firstPending()
	tr, b := functionsBoundTracker(t, "S-retry-dispatch", functionsVirtualBase)
	s.SetEffectBoundary(b)
	res := functionsTrackedWake(t, tr, s, virtualtime.WakeEvent{
		WakeID: "W-retry-dispatch", SlotID: "S-retry-dispatch", TimerID: first.TimerID,
		LeaseToken: first.LeaseToken, DueTime: first.DueTime,
		SlotTime: virtualtime.NewTimestamp(functionsVirtualBase),
	})
	if res.Result != virtualtime.AckOK {
		t.Fatalf("retried dispatch wake result = %+v, want ok", res)
	}
	got = deliveries(t, s)
	if len(got) != 1 || got[0].Status != functionsstore.DeliveryDelivered || got[0].Attempts != 1 {
		t.Fatalf("retried dispatch delivery = %+v, want delivered", got)
	}
	if exec.count() != 1 {
		t.Fatalf("retried dispatch invocations = %d, want 1", exec.count())
	}
}

func TestVirtualFunctionsLegacyVoidDispatchQueuesOutboxAndReconcileRecovers(t *testing.T) {
	t.Run("restore reconcile recovers queued legacy failure", func(t *testing.T) {
		clock.SetGlobalClock(clock.FixedClock{T: functionsVirtualBase})
		t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
		exec := &vtDeliveryRecordingExecutor{}
		fs := functionsstore.NewMemoryStore()
		s1 := NewService(fs, store.NewMemoryResourceStore(), WithExecutor(exec))
		createRetryEventFunction(t, s1, "fn", true)
		fake1 := newVTFakeDeliveryClient(nil)
		if err := s1.setVirtualTimerClientContext(context.Background(), fake1); err != nil {
			t.Fatalf("attach fake1: %v", err)
		}
		var failNext atomic.Bool
		failNext.Store(true)
		fake1.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
			if failNext.Swap(false) {
				return errors.New("transient legacy dispatch timer failure")
			}
			return nil
		})
		ev := eventing.Event{
			Project: "proj", EventType: eventing.TypePubSubPublish,
			Resource: "projects/proj/topics/t", Source: eventing.SourcePubSub,
			EventID: "legacy-outbox", Data: []byte("payload"),
		}
		// Legacy void DispatchEvent cannot return the failure; it must persist a
		// retryable outbox/pending delivery instead of losing the event.
		s1.DispatchEvent(context.Background(), ev)
		queued := deliveries(t, s1)
		if len(queued) != 1 {
			t.Fatalf("legacy failed dispatch deliveries = %d, want 1 queued outbox", len(queued))
		}
		if queued[0].Status != functionsstore.DeliveryPending || !isQueuedOutboxDelivery(queued[0]) {
			t.Fatalf("legacy failed dispatch record = %+v, want retryable pending outbox", queued[0])
		}
		if len(fake1.PendingTimers()) != 0 {
			t.Fatalf("legacy failed dispatch timers = %d, want 0", len(fake1.PendingTimers()))
		}

		// A fresh Service over the same persisted store reconciles the queued
		// outbox record and registers its delivery timer transactionally.
		fake2 := newVTFakeDeliveryClient(nil)
		s2 := NewService(fs, store.NewMemoryResourceStore(), WithExecutor(exec))
		if err := s2.setVirtualTimerClientContext(context.Background(), fake2); err != nil {
			t.Fatalf("attach fake2 reconcile: %v", err)
		}
		if got := len(deliveries(t, s2)); got != 1 {
			t.Fatalf("reconciled deliveries = %d, want 1", got)
		}
		pending := fake2.PendingTimers()
		if len(pending) != 1 {
			t.Fatalf("reconcile timers = %d, want 1", len(pending))
		}
		if pending[0].OwnerID != deliveryTimerOwnerID || pending[0].Kind != deliveryTimerKind {
			t.Fatalf("reconcile timer owner/kind = %q/%q", pending[0].OwnerID, pending[0].Kind)
		}
		if err := s2.ReconcileVirtualTimers(context.Background()); err != nil {
			t.Fatalf("second ReconcileVirtualTimers: %v", err)
		}
		if got := len(fake2.PendingTimers()); got != 1 {
			t.Fatalf("idempotent reconcile timers = %d, want 1", got)
		}
		tr, b := functionsBoundTracker(t, "S-outbox", functionsVirtualBase)
		s2.SetEffectBoundary(b)
		res := functionsTrackedWake(t, tr, s2, virtualtime.WakeEvent{
			WakeID: "W-outbox", SlotID: "S-outbox", TimerID: pending[0].TimerID,
			LeaseToken: pending[0].LeaseToken, DueTime: pending[0].DueTime,
			SlotTime: virtualtime.NewTimestamp(functionsVirtualBase),
		})
		if res.Result != virtualtime.AckOK {
			t.Fatalf("outbox recovered wake result = %+v, want ok", res)
		}
		got, err := fs.GetDelivery(context.Background(), "proj", "us-central1", queued[0].ID)
		if err != nil {
			t.Fatalf("get recovered delivery: %v", err)
		}
		if got.Status != functionsstore.DeliveryDelivered || got.Attempts != 1 || got.Error != "" || got.Result != "payload" {
			t.Fatalf("recovered legacy delivery = %+v", got)
		}
		calls, _ := exec.snapshot()
		if len(calls) != 1 {
			t.Fatalf("recovered legacy invocations = %d, want 1", len(calls))
		}
	})

	t.Run("repeated legacy and caller retry do not duplicate queued event", func(t *testing.T) {
		clock.SetGlobalClock(clock.FixedClock{T: functionsVirtualBase})
		t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
		exec := &vtDeliveryRecordingExecutor{}
		s, _ := newDeliveryService(t, WithExecutor(exec))
		createRetryEventFunction(t, s, "fn", true)
		fake := newVTFakeDeliveryClient(nil)
		if err := s.setVirtualTimerClientContext(context.Background(), fake); err != nil {
			t.Fatalf("attach fake: %v", err)
		}
		var failNext atomic.Bool
		failNext.Store(true)
		fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
			if failNext.Swap(false) {
				return errors.New("transient legacy dispatch timer failure")
			}
			return nil
		})
		ev := eventing.Event{
			Project: "proj", EventType: eventing.TypePubSubPublish,
			Resource: "projects/proj/topics/t", Source: eventing.SourcePubSub,
			EventID: "no-dup", Data: []byte("payload"),
		}
		s.DispatchEvent(context.Background(), ev)
		if got := deliveries(t, s); len(got) != 1 || !isQueuedOutboxDelivery(got[0]) {
			t.Fatalf("first legacy failure = %+v, want one queued outbox", got)
		}
		// A second legacy retry while the timer failure persists must not create
		// a second queued record; keep one retryable record.
		failNext.Store(true)
		s.DispatchEvent(context.Background(), ev)
		if got := deliveries(t, s); len(got) != 1 || !isQueuedOutboxDelivery(got[0]) {
			t.Fatalf("legacy retry while failing = %+v, want same single outbox", got)
		}
		// Caller retry after clearing the failure reuses the queued outbox record
		// and registers its timer without duplicating delivery/timer state.
		if err := s.DispatchEventContext(context.Background(), ev); err != nil {
			t.Fatalf("caller retry after legacy outbox: %v", err)
		}
		got := deliveries(t, s)
		if len(got) != 1 {
			t.Fatalf("caller retry duplicated deliveries: %d (%+v)", len(got), got)
		}
		if got[0].Status != functionsstore.DeliveryPending || isQueuedOutboxDelivery(got[0]) || got[0].Error != "" {
			t.Fatalf("caller retry delivery = %+v, want normal pending with marker cleared", got[0])
		}
		if pending := fake.PendingTimers(); len(pending) != 1 {
			t.Fatalf("caller retry timers = %d, want 1", len(pending))
		}
		s.deliveries.vtMu.Lock()
		localTimers := len(s.deliveries.timers)
		s.deliveries.vtMu.Unlock()
		if localTimers != 1 {
			t.Fatalf("caller retry local timers = %d, want 1", localTimers)
		}
		tr, b := functionsBoundTracker(t, "S-no-dup", functionsVirtualBase)
		s.SetEffectBoundary(b)
		first := fake.firstPending()
		res := functionsTrackedWake(t, tr, s, virtualtime.WakeEvent{
			WakeID: "W-no-dup", SlotID: "S-no-dup", TimerID: first.TimerID,
			LeaseToken: first.LeaseToken, DueTime: first.DueTime,
			SlotTime: virtualtime.NewTimestamp(functionsVirtualBase),
		})
		if res.Result != virtualtime.AckOK {
			t.Fatalf("no-dup wake result = %+v, want ok", res)
		}
		if exec.count() != 1 {
			t.Fatalf("no-dup invocations = %d, want 1", exec.count())
		}
		got = deliveries(t, s)
		if len(got) != 1 || got[0].Status != functionsstore.DeliveryDelivered || got[0].Attempts != 1 {
			t.Fatalf("no-dup final delivery = %+v, want one delivered", got)
		}
	})
}

func TestVirtualFunctionsDefaultModeRegressionAndVirtualStartNoWorkers(t *testing.T) {
	t.Run("default wall dispatch unchanged", func(t *testing.T) {
		clock.SetGlobalClock(clock.FixedClock{T: functionsVirtualBase})
		t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
		exec := &vtDeliveryRecordingExecutor{}
		s, _ := newDeliveryService(t, WithExecutor(exec))
		createRetryEventFunction(t, s, "fn", false)
		dispatchToTopic(context.Background(), s, "wall", "payload")
		calls, _ := exec.snapshot()
		if len(calls) != 1 {
			t.Fatalf("default invocations = %d, want 1", len(calls))
		}
		rec := deliveries(t, s)[0]
		if rec.Status != functionsstore.DeliveryDelivered || !rec.UpdateTime.Equal(functionsVirtualBase) || rec.Attempts != 1 {
			t.Fatalf("default delivery = %+v", rec)
		}
	})

	t.Run("virtual mode Start spawns no wall workers and detach restores wall behavior", func(t *testing.T) {
		clock.SetGlobalClock(clock.FixedClock{T: functionsVirtualBase})
		t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
		exec := &vtDeliveryRecordingExecutor{}
		s, _ := newDeliveryService(t, WithExecutor(exec))
		createRetryEventFunction(t, s, "fn", false)
		fake := newVTFakeDeliveryClient(nil)
		if err := s.setVirtualTimerClientContext(context.Background(), fake); err != nil {
			t.Fatalf("attach fake: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		s.Start(ctx)
		dispatchToTopic(context.Background(), s, "virt", "payload")
		if got := len(fake.PendingTimers()); got != 1 {
			t.Fatalf("virtual dispatch timers = %d, want 1", got)
		}
		if exec.count() != 0 {
			t.Fatalf("virtual dispatch invoked executor inline/worker %d times, want 0", exec.count())
		}
		// Detaching clears virtual timers and restores inline/wall behavior when
		// no wall workers were started in virtual mode.
		if err := s.SetVirtualTimerContext(context.Background(), nil); err != nil {
			t.Fatalf("detach: %v", err)
		}
		if got := len(fake.PendingTimers()); got != 0 {
			t.Fatalf("pending after detach = %d, want 0", got)
		}
		s.DispatchEvent(context.Background(), eventing.Event{
			Project: "proj", EventType: eventing.TypePubSubPublish,
			Resource: "projects/proj/topics/t", Source: eventing.SourcePubSub,
			EventID: "wall-after-detach", Data: []byte("payload"),
		})
		if exec.count() != 1 {
			t.Fatalf("wall dispatch after detach invoked %d times, want 1", exec.count())
		}
		if got := len(fake.PendingTimers()); got != 0 {
			t.Fatalf("wall dispatch registered virtual timers: %d", got)
		}
	})
}

func TestResetVirtualStateCancelsClearsAndAllowsFreshTimer(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: functionsVirtualBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	ctx := context.Background()
	fake := newVTFakeDeliveryClient(nil)
	exec := &vtDeliveryRecordingExecutor{}
	fs := functionsstore.NewMemoryStore()
	s := NewService(fs, store.NewMemoryResourceStore(), WithExecutor(exec))
	createRetryEventFunction(t, s, "reset-fn", true)
	s.setVirtualTimerClient(fake)
	dispatchToTopic(ctx, s, "ev-reset-1", "payload")
	first := fake.registersCopy()
	if len(first) != 1 || len(fake.PendingTimers()) != 1 {
		t.Fatalf("initial registers=%d pending=%d, want 1/1", len(first), len(fake.PendingTimers()))
	}
	fake.setCancelHook(func(string) error {
		return virtualtime.NewError(virtualtime.CodeUnavailable, "injected cancel failure")
	})
	if err := s.ResetVirtualState(ctx); err == nil {
		t.Fatal("ResetVirtualState with cancel failure returned nil")
	}
	if len(fake.PendingTimers()) != 1 {
		t.Fatalf("failed reset dropped pending timer: %+v", fake.PendingTimers())
	}
	fake.setCancelHook(nil)
	if err := s.ResetVirtualState(ctx); err != nil {
		t.Fatalf("ResetVirtualState: %v", err)
	}
	if len(fake.PendingTimers()) != 0 {
		t.Fatalf("reset left pending timers: %+v", fake.PendingTimers())
	}
	dispatchToTopic(ctx, s, "ev-reset-2", "payload")
	regs := fake.registersCopy()
	if len(regs) != 2 || regs[1].IdempotencyKey == first[0].IdempotencyKey {
		t.Fatalf("recreated delivery timer = %+v, want fresh idempotency key", regs)
	}
}
