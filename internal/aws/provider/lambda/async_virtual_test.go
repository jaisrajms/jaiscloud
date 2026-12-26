package lambda

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	lambdaexec "jaiscloud/internal/executor/awslambda"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

var lambdaVirtualBase = time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)

type asyncTimerFaults struct {
	mu                 sync.Mutex
	failRegisters      int
	failCancels        int
	failCancelOnCall   int
	failRegisterOnCall int
	registerCalls      int
	cancelCalls        int
}

func (f *asyncTimerFaults) failNextRegisters(n int) {
	f.mu.Lock()
	f.failRegisters += n
	f.mu.Unlock()
}

func (f *asyncTimerFaults) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		isReg := r.Method == http.MethodPost && r.URL.Path == "/v1/timers"
		isCancel := r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/v1/timers/") && strings.HasSuffix(r.URL.Path, "/cancel")
		if isReg || isCancel {
			f.mu.Lock()
			fail := false
			if isReg {
				f.registerCalls++
				if f.failRegisterOnCall > 0 && f.registerCalls == f.failRegisterOnCall {
					fail = true
				} else if f.failRegisters > 0 {
					f.failRegisters--
					fail = true
				}
			} else {
				f.cancelCalls++
				if f.failCancelOnCall > 0 && f.cancelCalls == f.failCancelOnCall {
					fail = true
				} else if f.failCancels > 0 {
					f.failCancels--
					fail = true
				}
			}
			f.mu.Unlock()
			if fail {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusConflict)
				_, _ = io.WriteString(w, `{"error":{"code":"TimerConflict","message":"injected","retryable":false}}`)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func newVirtualLambdaClient(t *testing.T, limits authority.Limits) (*authority.Authority, *virtualtime.Client, *asyncTimerFaults) {
	t.Helper()
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(clock.UninstallVirtualClockForTesting)
	if limits.AckTimeoutMs == 0 {
		limits.AckTimeoutMs = 1000
	}
	a := authority.New(authority.Config{
		WorldID:   "world-lambda",
		Epoch:     "E1",
		StartTime: lambdaVirtualBase,
		Bindings:  map[string]authority.Binding{"tok": {WorldID: "world-lambda", ParticipantID: "p1"}},
		Limits:    limits,
	})
	faults := &asyncTimerFaults{}
	srv := httptest.NewServer(faults.wrap(authority.NewServer(a).Handler()))
	t.Cleanup(srv.Close)
	c, err := virtualtime.NewClient(virtualtime.Config{
		SourceURL:             srv.URL,
		WorldID:               "world-lambda",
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
	return a, c, faults
}

func startLambdaVirtualRun(t *testing.T, c *virtualtime.Client, h virtualtime.WakeHandler) {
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

type recordingAsyncInvoker struct {
	mu      sync.Mutex
	calls   []time.Time
	payload [][]byte
	fn      func(n int, ctx context.Context) ([]byte, error)
}

func (r *recordingAsyncInvoker) InvokeInternal(ctx context.Context, _ string, payload []byte) ([]byte, error) {
	r.mu.Lock()
	n := len(r.calls) + 1
	r.calls = append(r.calls, clock.Now())
	r.payload = append(r.payload, append([]byte(nil), payload...))
	r.mu.Unlock()
	if r.fn != nil {
		return r.fn(n, ctx)
	}
	return []byte(`{"ok":true}`), nil
}

func (r *recordingAsyncInvoker) snapshot() ([]time.Time, [][]byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]time.Time(nil), r.calls...), append([][]byte(nil), r.payload...)
}

func TestVirtualAsyncRetryBackoffUsesSlotTimeAndCatchUpOrder(t *testing.T) {
	a, c, _ := newVirtualLambdaClient(t, authority.Limits{AckTimeoutMs: 1000})
	inv := &recordingAsyncInvoker{fn: func(n int, _ context.Context) ([]byte, error) {
		if n == 1 {
			return nil, errors.New("transient")
		}
		return []byte(`{"ok":true}`), nil
	}}
	var destMu sync.Mutex
	var destBodies []string
	destTimes := []time.Time{}
	send := func(_ context.Context, arn, body, _ string) error {
		destMu.Lock()
		destBodies = append(destBodies, body)
		destTimes = append(destTimes, clock.Now())
		destMu.Unlock()
		return nil
	}
	q := NewAsyncQueue(inv, send)
	q.SetEffectBoundary(c.Boundary())
	q.SetVirtualTimer(c)
	startLambdaVirtualRun(t, c, q.HandleVirtualWake)

	q.Enqueue(asyncInvokeJob{
		funcARN:     "arn:aws:lambda:us-east-1:000000000000:function:worker",
		payload:     []byte(`{"x":1}`),
		maxAttempts: 3,
		successARN:  "arn:aws:sqs:us-east-1:000000000000:ok",
	})
	pending := c.PendingTimers()
	if len(pending) != 1 {
		t.Fatalf("pending timers = %d, want 1", len(pending))
	}
	if pending[0].OwnerID != asyncTimerOwnerID || pending[0].Kind != asyncTimerKind {
		t.Fatalf("timer owner/kind = %q/%q", pending[0].OwnerID, pending[0].Kind)
	}
	if !pending[0].DueTime.Time.Equal(lambdaVirtualBase) {
		t.Fatalf("initial due = %v, want %v", pending[0].DueTime.Time, lambdaVirtualBase)
	}

	// Catch up across the retry due (base+1s) in one advance.
	res, aerr := a.ControlAdvance(lambdaVirtualBase.Add(5 * time.Second))
	if aerr != nil {
		t.Fatalf("advance: %v", aerr)
	}
	if res.Incomplete {
		t.Fatalf("advance incomplete: %+v", res)
	}
	calls, _ := inv.snapshot()
	if len(calls) != 2 {
		t.Fatalf("invocation calls = %d, want 2", len(calls))
	}
	if !calls[0].Equal(lambdaVirtualBase) || !calls[1].Equal(lambdaVirtualBase.Add(time.Second)) {
		t.Fatalf("invocation slot times = %v, want [%v %v]", calls, lambdaVirtualBase, lambdaVirtualBase.Add(time.Second))
	}
	destMu.Lock()
	if len(destBodies) != 1 || !destTimes[0].Equal(lambdaVirtualBase.Add(time.Second)) || !strings.Contains(destBodies[0], `"condition":"Success"`) {
		t.Fatalf("success destination bodies=%v times=%v", destBodies, destTimes)
	}
	destMu.Unlock()
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending timers after success = %d, want 0", got)
	}
	if c.Boundary().Poisoned() || !c.Boundary().Quiescent() {
		t.Fatalf("boundary poisoned=%v quiescent=%v", c.Boundary().Poisoned(), c.Boundary().Quiescent())
	}
}

func TestVirtualAsyncMaxAgeUsesBusinessClockAndDLQs(t *testing.T) {
	a, c, _ := newVirtualLambdaClient(t, authority.Limits{AckTimeoutMs: 1000})
	inv := &recordingAsyncInvoker{fn: func(int, context.Context) ([]byte, error) {
		return nil, errors.New("should not invoke expired job")
	}}
	var dlqBodies []string
	q := NewAsyncQueue(inv, func(_ context.Context, _, body, _ string) error {
		dlqBodies = append(dlqBodies, body)
		return nil
	})
	q.SetEffectBoundary(c.Boundary())
	q.SetVirtualTimer(c)
	startLambdaVirtualRun(t, c, q.HandleVirtualWake)

	// The business clock is at 2026-12-21. A job created 10s earlier with a 5s
	// max age must expire even though real wall elapsed time is ~0.
	q.Enqueue(asyncInvokeJob{
		funcARN:       "arn:aws:lambda:us-east-1:000000000000:function:worker",
		payload:       []byte(`{}`),
		maxAttempts:   2,
		createdAt:     lambdaVirtualBase.Add(-10 * time.Second),
		maxAgeSeconds: 5,
		dlqARN:        "arn:aws:sqs:us-east-1:000000000000:dlq",
	})

	res, aerr := a.ControlAdvance(lambdaVirtualBase.Add(time.Second))
	if aerr != nil {
		t.Fatalf("advance: %v", aerr)
	}
	if res.Incomplete {
		t.Fatalf("advance incomplete: %+v", res)
	}
	calls, _ := inv.snapshot()
	if len(calls) != 0 {
		t.Fatalf("expired job invoked %d times, want 0", len(calls))
	}
	if len(dlqBodies) != 1 || !strings.Contains(dlqBodies[0], "MaximumEventAgeInSeconds exceeded") {
		t.Fatalf("DLQ bodies = %v", dlqBodies)
	}
	// Timestamp is slot time, not wall time.
	var rec map[string]any
	if err := json.Unmarshal([]byte(dlqBodies[0]), &rec); err != nil {
		t.Fatal(err)
	}
	if rec["timestamp"] != lambdaVirtualBase.Format(time.RFC3339) {
		t.Fatalf("DLQ timestamp = %v, want %v", rec["timestamp"], lambdaVirtualBase.Format(time.RFC3339))
	}
}

func TestVirtualAsyncRetryMaxAgeExpiresAtRetrySlot(t *testing.T) {
	a, c, _ := newVirtualLambdaClient(t, authority.Limits{AckTimeoutMs: 1000})
	inv := &recordingAsyncInvoker{fn: func(int, context.Context) ([]byte, error) {
		return nil, errors.New("fail")
	}}
	var dlqBodies []string
	q := NewAsyncQueue(inv, func(_ context.Context, _, body, _ string) error {
		dlqBodies = append(dlqBodies, body)
		return nil
	})
	q.SetEffectBoundary(c.Boundary())
	q.SetVirtualTimer(c)
	startLambdaVirtualRun(t, c, q.HandleVirtualWake)

	q.Enqueue(asyncInvokeJob{
		funcARN:       "arn:aws:lambda:us-east-1:000000000000:function:worker",
		payload:       []byte(`{}`),
		maxAttempts:   10,
		maxAgeSeconds: 2,
		dlqARN:        "arn:aws:sqs:us-east-1:000000000000:dlq",
	})
	res, aerr := a.ControlAdvance(lambdaVirtualBase.Add(10 * time.Second))
	if aerr != nil {
		t.Fatalf("advance: %v", aerr)
	}
	if res.Incomplete {
		t.Fatalf("advance incomplete: %+v", res)
	}
	calls, _ := inv.snapshot()
	// Attempts at base (age 0) and base+1 (age 1) run; failure 2 delays the next
	// retry by 2s (linear attempts*1s), so the wake due at base+3 (age 3 > 2)
	// must take the max-age DLQ path instead of invoking again.
	if len(calls) != 2 {
		t.Fatalf("invocation calls = %d, want 2: %v", len(calls), calls)
	}
	lastCall := calls[len(calls)-1]
	if !lastCall.Equal(lambdaVirtualBase.Add(time.Second)) {
		t.Fatalf("last invocation = %v, want %v", lastCall, lambdaVirtualBase.Add(time.Second))
	}
	if len(dlqBodies) != 1 || !strings.Contains(dlqBodies[0], "MaximumEventAgeInSeconds exceeded") {
		t.Fatalf("DLQ bodies = %v", dlqBodies)
	}
}

func TestDefaultAsyncMaxAgeUsesFrozenBusinessClock(t *testing.T) {
	old := clock.Now
	_ = old
	base := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	inv := &recordingAsyncInvoker{}
	q := NewAsyncQueue(inv, nil)
	job := normalizeAsyncJob(asyncInvokeJob{
		funcARN:       "arn:aws:lambda:us-east-1:000000000000:function:worker",
		payload:       []byte(`{}`),
		maxAttempts:   1,
		createdAt:     base,
		maxAgeSeconds: 5,
	})
	q.processJob(context.Background(), job)
	calls, _ := inv.snapshot()
	if len(calls) != 1 {
		t.Fatalf("frozen business clock job invoked %d times, want 1", len(calls))
	}
}

// fakeAsyncTimerClient is an in-memory virtual timer client double for rollback,
// duplicate-wake and guard tests.
type fakeAsyncTimerClient struct {
	mu           sync.Mutex
	ackTimeoutMS int
	boundary     *virtualtime.EffectBoundary
	pending      map[string]virtualtime.Timer
	registers    []virtualtime.TimerRegisterRequest
	cancels      []string
	registerHook func(virtualtime.TimerRegisterRequest) error
	cancelHook   func(string) error
}

func newFakeAsyncTimerClient(b *virtualtime.EffectBoundary) *fakeAsyncTimerClient {
	return &fakeAsyncTimerClient{boundary: b, pending: make(map[string]virtualtime.Timer)}
}

func (f *fakeAsyncTimerClient) RegisterTimer(_ context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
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
	tm := virtualtime.Timer{
		TimerID: req.TimerID, IdempotencyKey: req.IdempotencyKey, OwnerID: req.OwnerID,
		DueTime: req.DueTime, Kind: req.Kind, Payload: append(json.RawMessage(nil), req.Payload...),
		State: "pending", LeaseToken: "lease-" + req.TimerID,
	}
	f.pending[tm.TimerID] = tm
	return &virtualtime.TimerRegisterResponse{
		ProtocolVersion: virtualtime.ProtocolVersion, WorldID: "w", Epoch: "E1",
		ParticipantID: "p1", Incarnation: "I1", Timer: tm, State: "pending", LeaseToken: tm.LeaseToken,
	}, nil
}

func (f *fakeAsyncTimerClient) CancelTimer(_ context.Context, timerID string) (*virtualtime.TimerCancelResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cancelHook != nil {
		if err := f.cancelHook(timerID); err != nil {
			return nil, err
		}
	}
	f.cancels = append(f.cancels, timerID)
	delete(f.pending, timerID)
	return &virtualtime.TimerCancelResponse{TimerID: timerID, State: "canceled"}, nil
}

func (f *fakeAsyncTimerClient) Boundary() *virtualtime.EffectBoundary { return f.boundary }

func (f *fakeAsyncTimerClient) EffectiveLimits() virtualtime.Limits {
	return virtualtime.Limits{AckTimeoutMS: f.ackTimeoutMS}
}

func (f *fakeAsyncTimerClient) PendingTimers() []virtualtime.Timer {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]virtualtime.Timer, 0, len(f.pending))
	for _, t := range f.pending {
		out = append(out, t)
	}
	return out
}

func (f *fakeAsyncTimerClient) registerCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.registers)
}

func (f *fakeAsyncTimerClient) cancelCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.cancels)
}

func (f *fakeAsyncTimerClient) firstPending() virtualtime.Timer {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, t := range f.pending {
		return t
	}
	return virtualtime.Timer{}
}

func lambdaBoundTracker(t *testing.T, slot string, at time.Time) (*virtualtime.VirtualTaskTracker, *virtualtime.EffectBoundary) {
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

func asyncWakeTracked(t *testing.T, tr *virtualtime.VirtualTaskTracker, q *AsyncQueue, wake virtualtime.WakeEvent) virtualtime.WakeResult {
	t.Helper()
	var res virtualtime.WakeResult
	var err error
	trackErr := tr.TrackKind(context.Background(), virtualtime.TaskWake, "async-wake", func(ctx context.Context) error {
		res, err = q.HandleVirtualWake(ctx, wake)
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

func TestVirtualAsyncDuplicateAndStaleWakeIdempotent(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	inv := &recordingAsyncInvoker{}
	q := NewAsyncQueue(inv, nil)
	fake := newFakeAsyncTimerClient(nil)
	if err := q.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatalf("attach fake: %v", err)
	}
	q.Enqueue(asyncInvokeJob{funcARN: "arn:aws:lambda:us-east-1:000000000000:function:worker", payload: []byte(`{}`), maxAttempts: 2})
	first := fake.firstPending()
	if first.TimerID == "" {
		t.Fatal("no timer registered")
	}
	tr, b := lambdaBoundTracker(t, "S1", base)
	q.SetEffectBoundary(b)
	wake := virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: first.TimerID, LeaseToken: first.LeaseToken,
		DueTime: first.DueTime, SlotTime: virtualtime.NewTimestamp(base),
	}
	res := asyncWakeTracked(t, tr, q, wake)
	if res.Result != virtualtime.AckOK {
		t.Fatalf("wake result = %+v, want ok", res)
	}
	calls, _ := inv.snapshot()
	if len(calls) != 1 {
		t.Fatalf("invocations = %d, want 1", len(calls))
	}
	regs := fake.registerCount()
	// Replay exact wake and a different wake id for the same timer.
	resDup := asyncWakeTracked(t, tr, q, wake)
	wake2 := wake
	wake2.WakeID = "W2"
	resDup2 := asyncWakeTracked(t, tr, q, wake2)
	if resDup.Result != virtualtime.AckOK || resDup2.Result != virtualtime.AckOK {
		t.Fatalf("duplicate results = %+v / %+v", resDup, resDup2)
	}
	calls, _ = inv.snapshot()
	if len(calls) != 1 {
		t.Fatalf("duplicate wake invoked %d times, want 1", len(calls))
	}
	if fake.registerCount() != regs {
		t.Fatalf("duplicate wake registered extra timers: %d -> %d", regs, fake.registerCount())
	}
}

func TestVirtualAsyncRetryRegistrationFailureIncompleteAndRollback(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	inv := &recordingAsyncInvoker{fn: func(int, context.Context) ([]byte, error) { return nil, errors.New("fail") }}
	q := NewAsyncQueue(inv, nil)
	fake := newFakeAsyncTimerClient(nil)
	if err := q.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatalf("attach fake: %v", err)
	}
	q.Enqueue(asyncInvokeJob{funcARN: "arn:aws:lambda:us-east-1:000000000000:function:worker", payload: []byte(`{}`), maxAttempts: 3})
	first := fake.firstPending()
	// Fail the next (retry) timer registration during the wake.
	fake.registerHook = func(virtualtime.TimerRegisterRequest) error {
		return errors.New("injected register failure")
	}
	tr, b := lambdaBoundTracker(t, "S1", base)
	q.SetEffectBoundary(b)
	wake := virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: first.TimerID, LeaseToken: first.LeaseToken,
		DueTime: first.DueTime, SlotTime: virtualtime.NewTimestamp(base),
	}
	res := asyncWakeTracked(t, tr, q, wake)
	if res.Result != virtualtime.AckIncomplete {
		t.Fatalf("result = %+v, want incomplete", res)
	}
	// Old timer state remains locally and no next timer is committed.
	if _, ok := q.timerState(first.TimerID); !ok {
		t.Fatal("failed retry registration removed old timer state")
	}
	if len(fake.PendingTimers()) != 1 {
		t.Fatalf("pending timers = %d, want 1", len(fake.PendingTimers()))
	}
	// Duplicate replay returns cached incomplete without invoking again.
	resDup := asyncWakeTracked(t, tr, q, wake)
	if resDup.Result != virtualtime.AckIncomplete {
		t.Fatalf("duplicate result = %+v", resDup)
	}
	calls, _ := inv.snapshot()
	if len(calls) != 1 {
		t.Fatalf("invocations = %d, want 1", len(calls))
	}
}

func TestVirtualAsyncClientSwapRollbackOnFailure(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	q := NewAsyncQueue(&recordingAsyncInvoker{}, nil)
	oldFake := newFakeAsyncTimerClient(nil)
	if err := q.setVirtualTimerClientContext(context.Background(), oldFake); err != nil {
		t.Fatalf("attach old: %v", err)
	}
	q.Enqueue(asyncInvokeJob{funcARN: "arn:aws:lambda:us-east-1:000000000000:function:worker", payload: []byte(`{}`), maxAttempts: 2})
	oldPending := len(oldFake.PendingTimers())
	if oldPending != 1 {
		t.Fatalf("old pending = %d, want 1", oldPending)
	}
	newFake := newFakeAsyncTimerClient(nil)
	newFake.registerHook = func(virtualtime.TimerRegisterRequest) error { return errors.New("failure") }
	if err := q.setVirtualTimerClientContext(context.Background(), newFake); err == nil {
		t.Fatal("expected client swap failure")
	}
	if q.virtualClient() != oldFake {
		t.Fatal("failed swap changed active client")
	}
	if len(oldFake.PendingTimers()) != 1 {
		t.Fatalf("old pending after rollback = %d, want 1", len(oldFake.PendingTimers()))
	}
	if oldFake.cancelCount() != 0 {
		t.Fatalf("old cancels = %d, want 0", oldFake.cancelCount())
	}
}

func TestVirtualAsyncGuardPoisonAndNoBypass(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	inv := &recordingAsyncInvoker{}
	q := NewAsyncQueue(inv, nil)
	fake := newFakeAsyncTimerClient(nil)
	if err := q.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatalf("attach fake: %v", err)
	}
	q.Enqueue(asyncInvokeJob{funcARN: "arn:aws:lambda:us-east-1:000000000000:function:worker", payload: []byte(`{}`), maxAttempts: 2})
	first := fake.firstPending()
	tr, b := lambdaBoundTracker(t, "S1", base)
	q.SetEffectBoundary(b)
	wake := virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: first.TimerID, LeaseToken: first.LeaseToken,
		DueTime: first.DueTime, SlotTime: virtualtime.NewTimestamp(base),
	}
	// Untracked direct call during a bound slot fence must be rejected/poison.
	res, err := q.HandleVirtualWake(context.Background(), wake)
	if err != nil {
		t.Fatalf("HandleVirtualWake returned error: %v", err)
	}
	if res.Result != virtualtime.AckIncomplete {
		t.Fatalf("untracked wake result = %+v, want incomplete", res)
	}
	if !tr.Poisoned() {
		t.Fatal("untracked wake did not poison slot tracker")
	}
	calls, _ := inv.snapshot()
	if len(calls) != 0 {
		t.Fatalf("untracked wake invoked handler %d times", len(calls))
	}
	if len(fake.PendingTimers()) != 1 {
		t.Fatalf("untracked wake mutated timers")
	}
}

func TestVirtualAsyncBoundedInvocationReturnsIncomplete(t *testing.T) {
	a, c, _ := newVirtualLambdaClient(t, authority.Limits{AckTimeoutMs: 200})
	inv := &recordingAsyncInvoker{fn: func(_ int, ctx context.Context) ([]byte, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	q := NewAsyncQueue(inv, nil)
	q.SetEffectBoundary(c.Boundary())
	q.SetVirtualTimer(c)
	startLambdaVirtualRun(t, c, q.HandleVirtualWake)
	q.Enqueue(asyncInvokeJob{funcARN: "arn:aws:lambda:us-east-1:000000000000:function:slow", payload: []byte(`{}`), maxAttempts: 2})
	res, aerr := a.ControlAdvance(lambdaVirtualBase.Add(time.Second))
	if aerr == nil && (res == nil || !res.Incomplete) {
		t.Fatalf("slow invocation advance not incomplete: res=%+v err=%v", res, aerr)
	}
	// No retry timer should have been registered/cascaded on incomplete.
	for _, tm := range c.PendingTimers() {
		if strings.Contains(tm.TimerID, "attempt-1") {
			t.Fatalf("incomplete wake cascaded retry timer %s", tm.TimerID)
		}
	}
}

func TestVirtualAsyncReconcileAdoptsPendingTimerAfterRestore(t *testing.T) {
	a, c, _ := newVirtualLambdaClient(t, authority.Limits{AckTimeoutMs: 1000})
	inv1 := &recordingAsyncInvoker{}
	q1 := NewAsyncQueue(inv1, nil)
	q1.SetEffectBoundary(c.Boundary())
	q1.SetVirtualTimer(c)
	q1.Enqueue(asyncInvokeJob{funcARN: "arn:aws:lambda:us-east-1:000000000000:function:worker", payload: []byte(`{"restore":true}`), maxAttempts: 2})
	if got := len(c.PendingTimers()); got != 1 {
		t.Fatalf("pending before restore = %d, want 1", got)
	}
	// New queue instance (post-restart state) adopts the authority pending timer.
	inv2 := &recordingAsyncInvoker{}
	q2 := NewAsyncQueue(inv2, nil)
	q2.SetEffectBoundary(c.Boundary())
	q2.SetVirtualTimer(c)
	if got := len(c.PendingTimers()); got != 1 {
		t.Fatalf("pending after reconcile = %d, want 1", got)
	}
	if err := q2.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("ReconcileVirtualTimers: %v", err)
	}
	startLambdaVirtualRun(t, c, q2.HandleVirtualWake)
	res, aerr := a.ControlAdvance(lambdaVirtualBase.Add(time.Second))
	if aerr != nil {
		t.Fatalf("advance: %v", aerr)
	}
	if res.Incomplete {
		t.Fatalf("advance incomplete: %+v", res)
	}
	calls1, _ := inv1.snapshot()
	calls2, payloads2 := inv2.snapshot()
	if len(calls1) != 0 || len(calls2) != 1 || string(payloads2[0]) != `{"restore":true}` {
		t.Fatalf("invocations q1=%d q2=%d payload=%q", len(calls1), len(calls2), payloads2)
	}
}

func TestRealAuthorityAsyncSwapRollbackCompensation(t *testing.T) {
	a1, c1, _ := newVirtualLambdaClient(t, authority.Limits{AckTimeoutMs: 1000})
	_, c2, f2 := newVirtualLambdaClient(t, authority.Limits{AckTimeoutMs: 1000})
	inv := &recordingAsyncInvoker{}
	q := NewAsyncQueue(inv, nil)
	q.SetEffectBoundary(c1.Boundary())
	q.SetVirtualTimer(c1)
	for i := 0; i < 2; i++ {
		q.Enqueue(asyncInvokeJob{
			funcARN:     "arn:aws:lambda:us-east-1:000000000000:function:worker",
			payload:     []byte(`{}`),
			maxAttempts: 2,
		})
	}
	if got := len(c1.PendingTimers()); got != 2 {
		t.Fatalf("old pending = %d, want 2", got)
	}
	// Fail the second replacement registration on the new authority. The first
	// newly registered timer must be compensated/canceled and old state retained.
	f2.mu.Lock()
	f2.failRegisterOnCall = 2
	f2.registerCalls = 0
	f2.mu.Unlock()
	if err := q.SetVirtualTimerContext(context.Background(), c2); err == nil {
		t.Fatal("expected injected swap registration failure")
	}
	if q.virtualClient() != c1 {
		t.Fatal("failed swap changed active client")
	}
	if got := len(c1.PendingTimers()); got != 2 {
		t.Fatalf("old pending after swap rollback = %d, want 2", got)
	}
	if got := len(c2.PendingTimers()); got != 0 {
		t.Fatalf("new client pending after compensation = %d, want 0", got)
	}
	// The old timers remain usable and fire after rollback.
	startLambdaVirtualRun(t, c1, q.HandleVirtualWake)
	res, aerr := a1.ControlAdvance(lambdaVirtualBase.Add(time.Second))
	if aerr != nil || (res != nil && res.Incomplete) {
		t.Fatalf("advance after swap rollback: res=%+v err=%v", res, aerr)
	}
	if calls, _ := inv.snapshot(); len(calls) != 2 {
		t.Fatalf("invocations after swap rollback = %d, want 2", len(calls))
	}
}

func TestRealAuthorityAsyncDetachRollbackRestoresCanceledTimerFreshKey(t *testing.T) {
	a, c, faults := newVirtualLambdaClient(t, authority.Limits{AckTimeoutMs: 1000})
	inv := &recordingAsyncInvoker{}
	q := NewAsyncQueue(inv, nil)
	q.SetEffectBoundary(c.Boundary())
	q.SetVirtualTimer(c)
	for i := 0; i < 2; i++ {
		q.Enqueue(asyncInvokeJob{
			funcARN:     "arn:aws:lambda:us-east-1:000000000000:function:worker",
			payload:     []byte(`{}`),
			maxAttempts: 2,
		})
	}
	if got := len(c.PendingTimers()); got != 2 {
		t.Fatalf("pending = %d, want 2", got)
	}
	// First cancel succeeds, second fails. Rollback must restore the first
	// canceled timer with a fresh idempotency key and refreshed lease.
	faults.mu.Lock()
	faults.failCancelOnCall = 2
	faults.cancelCalls = 0
	faults.mu.Unlock()
	if err := q.SetVirtualTimerContext(context.Background(), nil); err == nil {
		t.Fatal("expected injected detach cancel failure")
	}
	if q.virtualClient() != c {
		t.Fatal("failed detach changed active client")
	}
	pending := c.PendingTimers()
	if len(pending) != 2 {
		t.Fatalf("pending after detach rollback = %d, want 2", len(pending))
	}
	for _, tm := range pending {
		if tm.State != "pending" {
			t.Fatalf("timer %s state = %q, want pending", tm.TimerID, tm.State)
		}
	}
	// Restored timer must still fire (lease/local state refreshed).
	startLambdaVirtualRun(t, c, q.HandleVirtualWake)
	res, aerr := a.ControlAdvance(lambdaVirtualBase.Add(time.Second))
	if aerr != nil || (res != nil && res.Incomplete) {
		t.Fatalf("advance after detach rollback: res=%+v err=%v", res, aerr)
	}
	if calls, _ := inv.snapshot(); len(calls) != 2 {
		t.Fatalf("invocations after detach rollback = %d, want 2", len(calls))
	}
}

func TestVirtualAsyncSwapCompensationErrorPropagates(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	q := NewAsyncQueue(&recordingAsyncInvoker{}, nil)
	oldFake := newFakeAsyncTimerClient(nil)
	if err := q.setVirtualTimerClientContext(context.Background(), oldFake); err != nil {
		t.Fatal(err)
	}
	q.Enqueue(asyncInvokeJob{funcARN: "arn:aws:lambda:us-east-1:000000000000:function:w", payload: []byte(`{}`), maxAttempts: 2})
	newFake := newFakeAsyncTimerClient(nil)
	newFake.registerHook = func(virtualtime.TimerRegisterRequest) error { return errors.New("register fail") }
	newFake.cancelHook = func(string) error { return errors.New("compensation cancel fail") }
	// Register first fails immediately, no newRegistered; instead fail on second? Use cancel failure on detach after cancel first succeeds.
	if err := q.setVirtualTimerClientContext(context.Background(), newFake); err == nil {
		t.Fatal("expected swap failure")
	}
	// Detach rollback compensation failure: cancel first succeeds, second fails to cancel? Simpler old client with cancel hook failing on restore impossible; use fake old with two timers and cancelHook fails after 1 plus registerHook fails.
	oldFake2 := newFakeAsyncTimerClient(nil)
	q2 := NewAsyncQueue(&recordingAsyncInvoker{}, nil)
	if err := q2.setVirtualTimerClientContext(context.Background(), oldFake2); err != nil {
		t.Fatal(err)
	}
	q2.Enqueue(asyncInvokeJob{funcARN: "arn:aws:lambda:us-east-1:000000000000:function:w", payload: []byte(`a`), maxAttempts: 2})
	q2.Enqueue(asyncInvokeJob{funcARN: "arn:aws:lambda:us-east-1:000000000000:function:w", payload: []byte(`b`), maxAttempts: 2})
	cancelCalls := 0
	oldFake2.cancelHook = func(id string) error {
		cancelCalls++
		if cancelCalls == 2 {
			return errors.New("cancel fail")
		}
		return nil
	}
	oldFake2.registerHook = func(virtualtime.TimerRegisterRequest) error { return errors.New("restore fail") }
	err := q2.setVirtualTimerClientContext(context.Background(), nil)
	if err == nil || !strings.Contains(err.Error(), "compensation failed") {
		t.Fatalf("compensation error not propagated: %v", err)
	}
}

func TestVirtualAsyncIgnoreContextBlockingInvocationIncompleteAndTracked(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	release := make(chan struct{})
	doneCall := make(chan struct{}, 1)
	inv := &ignoreCtxAsyncInvoker{release: release, entered: doneCall}
	q := NewAsyncQueue(inv, nil)
	fake := newFakeAsyncTimerClient(nil)
	fake.ackTimeoutMS = 300
	if err := q.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatal(err)
	}
	q.Enqueue(asyncInvokeJob{funcARN: "arn:aws:lambda:us-east-1:000000000000:function:slow", payload: []byte(`{}`), maxAttempts: 2})
	first := fake.firstPending()
	tr, b := lambdaBoundTracker(t, "S1", base)
	q.SetEffectBoundary(b)
	wake := virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: first.TimerID, LeaseToken: first.LeaseToken,
		DueTime: first.DueTime, SlotTime: virtualtime.NewTimestamp(base),
	}
	start := time.Now()
	res := asyncWakeTracked(t, tr, q, wake)
	elapsed := time.Since(start)
	if res.Result != virtualtime.AckIncomplete || res.Error == nil || res.Error.Code != string(virtualtime.CodeIncomplete) {
		t.Fatalf("blocking invocation result = %+v, want incomplete", res)
	}
	if elapsed >= 300*time.Millisecond {
		t.Fatalf("blocking invocation returned after %v; want < AckTimeout 300ms", elapsed)
	}
	if tr.Pending() == 0 || b.Quiescent() {
		t.Fatalf("tracked obligation not pending: pending=%d quiescent=%v", tr.Pending(), b.Quiescent())
	}
	close(release)
	waitTrackerQuiescent(t, tr, b)
}

type ignoreCtxAsyncInvoker struct {
	release chan struct{}
	entered chan struct{}
}

func (i *ignoreCtxAsyncInvoker) InvokeInternal(context.Context, string, []byte) ([]byte, error) {
	select {
	case i.entered <- struct{}{}:
	default:
	}
	<-i.release
	return []byte(`{"ok":true}`), nil
}

func waitTrackerQuiescent(t *testing.T, tr *virtualtime.VirtualTaskTracker, b *virtualtime.EffectBoundary) {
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

func TestVirtualAsyncIgnoreContextBlockingDestinationIncompleteAndTracked(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	release := make(chan struct{})
	inv := &recordingAsyncInvoker{}
	send := func(context.Context, string, string, string) error {
		<-release
		return nil
	}
	q := NewAsyncQueue(inv, send)
	fake := newFakeAsyncTimerClient(nil)
	fake.ackTimeoutMS = 300
	if err := q.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatal(err)
	}
	q.Enqueue(asyncInvokeJob{
		funcARN:     "arn:aws:lambda:us-east-1:000000000000:function:slow",
		payload:     []byte(`{}`),
		maxAttempts: 1,
		successARN:  "arn:aws:sqs:us-east-1:000000000000:ok",
	})
	first := fake.firstPending()
	tr, b := lambdaBoundTracker(t, "S1", base)
	q.SetEffectBoundary(b)
	wake := virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: first.TimerID, LeaseToken: first.LeaseToken,
		DueTime: first.DueTime, SlotTime: virtualtime.NewTimestamp(base),
	}
	start := time.Now()
	res := asyncWakeTracked(t, tr, q, wake)
	if res.Result != virtualtime.AckIncomplete || res.Error == nil || res.Error.Code != string(virtualtime.CodeIncomplete) {
		t.Fatalf("blocking destination result = %+v, want incomplete", res)
	}
	if elapsed := time.Since(start); elapsed >= 300*time.Millisecond {
		t.Fatalf("blocking destination returned after %v; want < 300ms", elapsed)
	}
	if tr.Pending() == 0 || b.Quiescent() {
		t.Fatalf("destination obligation not pending: pending=%d quiescent=%v", tr.Pending(), b.Quiescent())
	}
	close(release)
	waitTrackerQuiescent(t, tr, b)
}

func TestRealAuthorityAsyncInvokePropagatesEnqueueRegistrationFailure(t *testing.T) {
	a, c, faults := newVirtualLambdaClient(t, authority.Limits{AckTimeoutMs: 1000})
	rs := store.NewMemoryResourceStore()
	cfg := functionConfig{
		FunctionName: "worker",
		FunctionArn:  "arn:aws:lambda:us-east-1:000000000000:function:worker",
		Runtime:      "provided",
		Handler:      "main",
		Timeout:      3,
	}
	data, _ := json.Marshal(cfg)
	if err := rs.Create(context.Background(), "000000000000", "us-east-1", store.ResourceEntry{
		Type: resTypeFunction, ID: "worker", Data: data,
	}); err != nil {
		t.Fatal(err)
	}
	p := NewWithExecutor(rs, &lambdaexec.MockExecutor{})
	p.SetEffectBoundary(c.Boundary())
	p.SetVirtualTimer(c)
	nr := &model.NormalizedRequest{
		AccountID: "000000000000",
		Region:    "us-east-1",
		Params: map[string]any{
			"_function_name":   "worker",
			"_invocation_type": "Event",
			"_payload":         []byte(`{"x":1}`),
		},
		ResourceID: func(_, name string) string {
			return "arn:aws:lambda:us-east-1:000000000000:function:" + name
		},
	}
	faults.failNextRegisters(1)
	_, err := p.InvokeFunction(context.Background(), nr)
	if err == nil {
		t.Fatal("async invoke acceptance did not propagate timer registration failure")
	}
	var pe *model.ProviderError
	if !errors.As(err, &pe) || pe.HTTPStatus != 503 || pe.Code != "ServiceException" {
		t.Fatalf("async invoke error = %#v, want typed ServiceException 503", err)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("failed enqueue left %d pending timers", got)
	}
	// Without failure the same invocation is accepted and its timer fires.
	resp, err := p.InvokeAsync(context.Background(), nr)
	if err != nil {
		t.Fatalf("InvokeAsync after clear failure: %v", err)
	}
	if resp.HTTPStatus != 202 || len(c.PendingTimers()) != 1 {
		t.Fatalf("accepted async invoke status=%d pending=%d", resp.HTTPStatus, len(c.PendingTimers()))
	}
	startLambdaVirtualRun(t, c, p.AsyncQueue().HandleVirtualWake)
	res, aerr := a.ControlAdvance(lambdaVirtualBase.Add(time.Second))
	if aerr != nil || (res != nil && res.Incomplete) {
		t.Fatalf("advance after async enqueue: res=%+v err=%v", res, aerr)
	}
}

func TestVirtualAsyncResetVirtualStateClearsAndSurfacesCancelFailure(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	q := NewAsyncQueue(&recordingAsyncInvoker{}, nil)
	fake := newFakeAsyncTimerClient(nil)
	if err := q.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatalf("attach fake: %v", err)
	}
	q.Enqueue(asyncInvokeJob{funcARN: "arn:aws:lambda:us-east-1:000000000000:function:worker", payload: []byte(`{}`), maxAttempts: 2})
	old := fake.firstPending()
	fake.mu.Lock()
	fake.cancelHook = func(string) error { return errors.New("injected cancel failure") }
	fake.mu.Unlock()
	if err := q.ResetVirtualState(context.Background()); err == nil {
		t.Fatal("ResetVirtualState succeeded despite cancel failure")
	}
	if len(fake.PendingTimers()) != 1 {
		t.Fatalf("pending after failed reset = %d, want 1", len(fake.PendingTimers()))
	}
	fake.mu.Lock()
	fake.cancelHook = nil
	fake.mu.Unlock()
	if err := q.ResetVirtualState(context.Background()); err != nil {
		t.Fatalf("ResetVirtualState retry: %v", err)
	}
	if len(fake.PendingTimers()) != 0 {
		t.Fatalf("pending after reset = %d, want 0", len(fake.PendingTimers()))
	}
	q.vtMu.Lock()
	localTimers, handled := len(q.timers), len(q.handled)
	q.vtMu.Unlock()
	if localTimers != 0 || handled != 0 {
		t.Fatalf("local state after reset timers=%d handled=%d", localTimers, handled)
	}
	// Recreate new work after reset; its timer must use fresh identity.
	q.Enqueue(asyncInvokeJob{funcARN: "arn:aws:lambda:us-east-1:000000000000:function:worker", payload: []byte(`{}`), maxAttempts: 2})
	pending := fake.PendingTimers()
	if len(pending) != 1 {
		t.Fatalf("pending after recreate = %d, want 1", len(pending))
	}
	if pending[0].IdempotencyKey == old.IdempotencyKey {
		t.Fatalf("post-reset timer reused canceled idempotency key %q", pending[0].IdempotencyKey)
	}
}
