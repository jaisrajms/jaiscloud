package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jaiscloud/internal/aws/provider/events/targets"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

var virtualTestBase = time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)

type capturedDispatch struct {
	target   targets.Target
	envelope map[string]any
}

type captureVirtualDispatcher struct {
	mu     sync.Mutex
	events []capturedDispatch
	before func(context.Context) error
	err    error
}

func (d *captureVirtualDispatcher) Send(ctx context.Context, t targets.Target, envelope map[string]any) error {
	if d.before != nil {
		if err := d.before(ctx); err != nil {
			return err
		}
	}
	envCopy := make(map[string]any, len(envelope))
	for k, v := range envelope {
		envCopy[k] = v
	}
	d.mu.Lock()
	d.events = append(d.events, capturedDispatch{target: t, envelope: envCopy})
	err := d.err
	d.mu.Unlock()
	return err
}

func (d *captureVirtualDispatcher) snapshot() []capturedDispatch {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]capturedDispatch(nil), d.events...)
}

const injectedTimerFaultBody = `{"error":{"code":"TimerConflict","message":"injected timer failure","retryable":false}}`

type timerFaultInjector struct {
	mu            sync.Mutex
	failRegisters int
	failCancels   int
	registerCalls int
	cancelCalls   int
	cancelPaths   []string
}

func (f *timerFaultInjector) failNextRegisters(n int) {
	f.mu.Lock()
	f.failRegisters += n
	f.mu.Unlock()
}

func (f *timerFaultInjector) failNextCancels(n int) {
	f.mu.Lock()
	f.failCancels += n
	f.mu.Unlock()
}

func (f *timerFaultInjector) counts() (registers, cancels int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.registerCalls, f.cancelCalls
}

func (f *timerFaultInjector) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		isRegister := r.Method == http.MethodPost && r.URL.Path == "/v1/timers"
		isCancel := r.Method == http.MethodPost &&
			strings.HasPrefix(r.URL.Path, "/v1/timers/") && strings.HasSuffix(r.URL.Path, "/cancel")
		if isRegister || isCancel {
			f.mu.Lock()
			fail := false
			if isRegister {
				f.registerCalls++
				if f.failRegisters > 0 {
					f.failRegisters--
					fail = true
				}
			} else {
				f.cancelCalls++
				f.cancelPaths = append(f.cancelPaths, r.URL.Path)
				if f.failCancels > 0 {
					f.failCancels--
					fail = true
				}
			}
			f.mu.Unlock()
			if fail {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusConflict)
				_, _ = io.WriteString(w, injectedTimerFaultBody)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func newVirtualSchedulerClient(t *testing.T) (*authority.Authority, *virtualtime.Client) {
	t.Helper()
	a, c, _ := newVirtualSchedulerClientWithFaults(t)
	return a, c
}

func newVirtualSchedulerClientWithFaults(t *testing.T) (*authority.Authority, *virtualtime.Client, *timerFaultInjector) {
	t.Helper()
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(clock.UninstallVirtualClockForTesting)

	a := authority.New(authority.Config{
		WorldID:   "world-a",
		Epoch:     "E1",
		StartTime: virtualTestBase,
		Bindings: map[string]authority.Binding{
			"test-token": {WorldID: "world-a", ParticipantID: "p1"},
		},
		Limits: authority.Limits{AckTimeoutMs: 5000},
	})
	faults := &timerFaultInjector{}
	srv := httptest.NewServer(faults.wrap(authority.NewServer(a).Handler()))
	t.Cleanup(srv.Close)

	c, err := virtualtime.NewClient(virtualtime.Config{
		SourceURL:             srv.URL,
		WorldID:               "world-a",
		ParticipantID:         "p1",
		Token:                 "test-token",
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

func localRuleState(s *Scheduler, ruleARN string) (expr string, due time.Time, timerID string, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, found := s.entries[ruleARN]
	if !found {
		return "", time.Time{}, "", false
	}
	return e.scheduleExpr, e.nextFire, e.timerID, true
}

func pendingTimerIDs(c *virtualtime.Client) []string {
	pending := c.PendingTimers()
	out := make([]string, 0, len(pending))
	for _, t := range pending {
		out = append(out, t.TimerID)
	}
	return out
}

func startVirtualSchedulerRun(t *testing.T, c *virtualtime.Client, handler virtualtime.WakeHandler) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- c.Run(ctx, handler)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second): //nolint:clock test deadline is real elapsed time
			t.Error("virtual-time client Run did not stop")
		}
	})
}

func TestVirtualAddRegistersTimer(t *testing.T) {
	a, c := newVirtualSchedulerClient(t)
	s := New(&captureVirtualDispatcher{})
	s.SetVirtualTimer(c)
	ruleARN := "arn:aws:events:us-east-1:000000000000:rule/scheduled-rule"
	hctx := HandlerCtx{Region: "us-east-1", AccountID: "000000000000"}

	if err := s.Add(ruleARN, "rate(1 minute)", hctx, []targets.Target{{
		ID:  "t1",
		Arn: "arn:aws:sqs:us-east-1:000000000000:target",
	}}); err != nil {
		t.Fatalf("Add: %v", err)
	}

	pending := c.PendingTimers()
	if len(pending) != 1 {
		t.Fatalf("pending timers = %+v, want 1", pending)
	}
	tm := pending[0]
	wantDue := virtualTestBase.Add(time.Minute)
	if tm.TimerID != virtualBaseTimerID(ruleARN) {
		t.Fatalf("timer id = %q, want %q", tm.TimerID, virtualBaseTimerID(ruleARN))
	}
	if tm.OwnerID != virtualTimerOwnerID || tm.Kind != virtualTimerKind {
		t.Fatalf("timer owner/kind = %q/%q, want %q/%q", tm.OwnerID, tm.Kind, virtualTimerOwnerID, virtualTimerKind)
	}
	if !tm.DueTime.Time.Equal(wantDue) {
		t.Fatalf("timer due = %v, want %v", tm.DueTime.Time, wantDue)
	}
	var payload virtualTimerPayload
	if err := json.Unmarshal(tm.Payload, &payload); err != nil {
		t.Fatalf("timer payload: %v", err)
	}
	if payload.RuleARN != ruleARN || payload.Schedule != "rate(1 minute)" || payload.NextFire != wantDue.Format(time.RFC3339Nano) {
		t.Fatalf("timer payload = %+v", payload)
	}
	if got := a.ControlMetrics().TimersRegistered; got != 1 {
		t.Fatalf("authority registered timers = %d, want 1", got)
	}
}

func TestVirtualUpdateReplacesTimer(t *testing.T) {
	a, c := newVirtualSchedulerClient(t)
	s := New(&captureVirtualDispatcher{})
	s.SetVirtualTimer(c)
	ruleARN := "arn:aws:events:us-east-1:000000000000:rule/scheduled-rule"
	hctx := HandlerCtx{Region: "us-east-1", AccountID: "000000000000"}

	if err := s.Add(ruleARN, "rate(1 minute)", hctx, nil); err != nil {
		t.Fatalf("Add first: %v", err)
	}
	if err := s.Add(ruleARN, "rate(2 minutes)", hctx, nil); err != nil {
		t.Fatalf("Add update: %v", err)
	}

	pending := c.PendingTimers()
	if len(pending) != 1 {
		t.Fatalf("pending timers after update = %+v, want 1", pending)
	}
	wantDue := virtualTestBase.Add(2 * time.Minute)
	if !pending[0].DueTime.Time.Equal(wantDue) {
		t.Fatalf("updated timer due = %v, want %v", pending[0].DueTime.Time, wantDue)
	}
	var payload virtualTimerPayload
	if err := json.Unmarshal(pending[0].Payload, &payload); err != nil {
		t.Fatalf("timer payload: %v", err)
	}
	if payload.Schedule != "rate(2 minutes)" {
		t.Fatalf("updated timer payload schedule = %q, want rate(2 minutes)", payload.Schedule)
	}
	metrics := a.ControlMetrics()
	if metrics.TimersCanceled < 1 || metrics.TimersRegistered < 2 {
		t.Fatalf("authority metrics after update = %+v, want cancel + re-register", metrics)
	}
}

func TestVirtualRemoveAndResetCancelTimers(t *testing.T) {
	a, c := newVirtualSchedulerClient(t)
	s := New(&captureVirtualDispatcher{})
	s.SetVirtualTimer(c)
	hctx := HandlerCtx{Region: "us-east-1", AccountID: "000000000000"}
	rule1 := "arn:aws:events:us-east-1:000000000000:rule/rule-1"
	rule2 := "arn:aws:events:us-east-1:000000000000:rule/rule-2"

	if err := s.Add(rule1, "rate(1 minute)", hctx, nil); err != nil {
		t.Fatalf("Add rule1: %v", err)
	}
	if err := s.Add(rule2, "rate(2 minutes)", hctx, nil); err != nil {
		t.Fatalf("Add rule2: %v", err)
	}
	if got := len(c.PendingTimers()); got != 2 {
		t.Fatalf("pending timers before remove = %d, want 2", got)
	}

	s.Remove(rule1)
	pending := c.PendingTimers()
	if len(pending) != 1 || pending[0].TimerID != virtualBaseTimerID(rule2) {
		t.Fatalf("pending timers after Remove = %+v, want only rule2", pending)
	}
	if got := a.ControlMetrics().TimersCanceled; got != 1 {
		t.Fatalf("authority canceled timers after Remove = %d, want 1", got)
	}

	s.Reset()
	if pending := c.PendingTimers(); len(pending) != 0 {
		t.Fatalf("pending timers after Reset = %+v, want none", pending)
	}
	if got := a.ControlMetrics().TimersCanceled; got != 2 {
		t.Fatalf("authority canceled timers after Reset = %d, want 2", got)
	}

	// Reset must not poison idempotency for a rule re-added at the same instant.
	if err := s.Add(rule1, "rate(1 minute)", hctx, nil); err != nil {
		t.Fatalf("re-Add after Reset: %v", err)
	}
	if pending := c.PendingTimers(); len(pending) != 1 || pending[0].TimerID != virtualBaseTimerID(rule1) {
		t.Fatalf("pending timers after re-Add = %+v, want rule1", pending)
	}
}

func TestVirtualWakeFiresOnceWithSlotTimeAndRegistersNextTimer(t *testing.T) {
	a, c := newVirtualSchedulerClient(t)
	d := &captureVirtualDispatcher{}
	s := New(d)
	s.SetEffectBoundary(c.Boundary())
	s.SetVirtualTimer(c)
	ruleARN := "arn:aws:events:us-east-1:000000000000:rule/scheduled-rule"
	hctx := HandlerCtx{Region: "us-east-1", AccountID: "000000000000"}
	if err := s.Add(ruleARN, "rate(1 minute)", hctx, []targets.Target{{
		ID:        "t1",
		Arn:       "arn:aws:sqs:us-east-1:000000000000:target",
		SourceArn: "arn:aws:sqs:us-east-1:000000000000:wrong",
	}}); err != nil {
		t.Fatalf("Add: %v", err)
	}
	startVirtualSchedulerRun(t, c, s.HandleVirtualWake)

	slotTime := virtualTestBase.Add(time.Minute)
	res, aerr := a.ControlAdvance(slotTime)
	if aerr != nil {
		t.Fatalf("ControlAdvance: %v", aerr)
	}
	if res.Incomplete || len(res.Slots) != 1 || res.Slots[0].Aborted || !res.Slots[0].Committed {
		t.Fatalf("advance result = %+v", res)
	}

	dispatched := d.snapshot()
	if len(dispatched) != 1 {
		t.Fatalf("dispatched events = %d, want 1", len(dispatched))
	}
	got := dispatched[0]
	if got.target.SourceArn != ruleARN {
		t.Fatalf("target SourceArn = %q, want %q", got.target.SourceArn, ruleARN)
	}
	if got.envelope["time"] != slotTime.Format(time.RFC3339) {
		t.Fatalf("envelope time = %v, want slot time %s", got.envelope["time"], slotTime.Format(time.RFC3339))
	}
	if got.envelope["account"] != hctx.AccountID || got.envelope["region"] != hctx.Region {
		t.Fatalf("envelope account/region = %v/%v", got.envelope["account"], got.envelope["region"])
	}

	pending := c.PendingTimers()
	if len(pending) != 1 {
		t.Fatalf("pending timers after wake = %+v, want 1", pending)
	}
	nextDue := virtualTestBase.Add(2 * time.Minute)
	if !pending[0].DueTime.Time.Equal(nextDue) {
		t.Fatalf("next timer due = %v, want %v", pending[0].DueTime.Time, nextDue)
	}
	if pending[0].OwnerID != virtualTimerOwnerID || pending[0].Kind != virtualTimerKind {
		t.Fatalf("next timer owner/kind = %q/%q", pending[0].OwnerID, pending[0].Kind)
	}
	if !strings.HasPrefix(pending[0].TimerID, virtualBaseTimerID(ruleARN)+"/") {
		t.Fatalf("next timer id = %q, want occurrence id under %q", pending[0].TimerID, virtualBaseTimerID(ruleARN))
	}
	if c.Boundary().Poisoned() || !c.Boundary().Quiescent() {
		t.Fatalf("boundary after wake: poisoned=%v quiescent=%v", c.Boundary().Poisoned(), c.Boundary().Quiescent())
	}
	if a.ControlMetrics().SlotsAborted != 0 {
		t.Fatalf("authority aborted %d slots", a.ControlMetrics().SlotsAborted)
	}
}

func TestVirtualScheduleCatchesUpEveryDueInstant(t *testing.T) {
	a, c := newVirtualSchedulerClient(t)
	d := &captureVirtualDispatcher{}
	s := New(d)
	s.SetEffectBoundary(c.Boundary())
	s.SetVirtualTimer(c)
	ruleARN := "arn:aws:events:us-east-1:000000000000:rule/scheduled-rule"
	if err := s.Add(ruleARN, "rate(1 minute)", HandlerCtx{Region: "us-east-1", AccountID: "000000000000"}, []targets.Target{{
		ID:  "t1",
		Arn: "arn:aws:sqs:us-east-1:000000000000:target",
	}}); err != nil {
		t.Fatalf("Add: %v", err)
	}
	startVirtualSchedulerRun(t, c, s.HandleVirtualWake)

	target := virtualTestBase.Add(3 * time.Minute)
	res, aerr := a.ControlAdvance(target)
	if aerr != nil {
		t.Fatalf("ControlAdvance: %v", aerr)
	}
	if res.Incomplete {
		t.Fatalf("advance incomplete: %+v", res)
	}
	dispatched := d.snapshot()
	if len(dispatched) != 3 {
		t.Fatalf("dispatched events = %d, want 3 (one per due instant)", len(dispatched))
	}
	for i, got := range dispatched {
		want := virtualTestBase.Add(time.Duration(i+1) * time.Minute).Format(time.RFC3339)
		if got.envelope["time"] != want {
			t.Fatalf("event[%d] time = %v, want %s", i, got.envelope["time"], want)
		}
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || !pending[0].DueTime.Time.Equal(virtualTestBase.Add(4*time.Minute)) {
		t.Fatalf("pending timers after catch-up = %+v, want one due at +4m", pending)
	}
}

func TestVirtualDuplicateWakeDeliversOnce(t *testing.T) {
	a, c := newVirtualSchedulerClient(t)
	d := &captureVirtualDispatcher{}
	s := New(d)
	s.SetEffectBoundary(c.Boundary())
	s.SetVirtualTimer(c)
	ruleARN := "arn:aws:events:us-east-1:000000000000:rule/scheduled-rule"
	if err := s.Add(ruleARN, "rate(1 minute)", HandlerCtx{Region: "us-east-1", AccountID: "000000000000"}, []targets.Target{{
		ID:  "t1",
		Arn: "arn:aws:sqs:us-east-1:000000000000:target",
	}}); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if aerr := a.ControlInject(authority.Injection{DuplicateWakeNext: true}); aerr != nil {
		t.Fatalf("ControlInject: %v", aerr)
	}
	startVirtualSchedulerRun(t, c, s.HandleVirtualWake)

	target := virtualTestBase.Add(time.Minute)
	res, aerr := a.ControlAdvance(target)
	if aerr != nil {
		t.Fatalf("ControlAdvance: %v", aerr)
	}
	if res.Incomplete || len(res.Slots) != 1 || len(res.Slots[0].Wakes) != 1 {
		t.Fatalf("advance result = %+v", res)
	}
	if got := len(d.snapshot()); got != 1 {
		t.Fatalf("dispatched events after authority duplicate wake = %d, want 1", got)
	}
	if got := a.ControlMetrics().DuplicateWakeInjected; got != 1 {
		t.Fatalf("authority duplicate wake injections = %d, want 1", got)
	}

	// A direct replay of the same wake payload is also idempotent: the stored
	// result is returned and no second delivery or next-timer registration runs.
	slot := res.Slots[0]
	w := slot.Wakes[0]
	dueTime, err := time.Parse(time.RFC3339Nano, w.DueTime)
	if err != nil {
		t.Fatalf("parse wake due: %v", err)
	}
	slotTime, err := time.Parse(time.RFC3339Nano, slot.SlotTime)
	if err != nil {
		t.Fatalf("parse slot time: %v", err)
	}
	replay := virtualtime.WakeEvent{
		WakeID:     w.WakeID,
		SlotID:     slot.SlotID,
		TimerID:    w.TimerID,
		LeaseToken: w.LeaseToken,
		BatchIndex: w.BatchIndex,
		DueTime:    virtualtime.NewTimestamp(dueTime),
		SlotTime:   virtualtime.NewTimestamp(slotTime),
	}
	replayRes, err := s.HandleVirtualWake(context.Background(), replay)
	if err != nil {
		t.Fatalf("direct duplicate wake: %v", err)
	}
	if replayRes.Result != virtualtime.AckOK {
		t.Fatalf("direct duplicate wake result = %+v, want ok", replayRes)
	}
	if got := len(d.snapshot()); got != 1 {
		t.Fatalf("dispatched events after direct duplicate wake = %d, want 1", got)
	}
	if pending := c.PendingTimers(); len(pending) != 1 {
		t.Fatalf("pending timers after direct duplicate wake = %+v, want 1", pending)
	}
}

func TestVirtualWakeTargetFailureReturnsAckFailedAndSchedulesNext(t *testing.T) {
	a, c := newVirtualSchedulerClient(t)
	d := &captureVirtualDispatcher{err: fmt.Errorf("target unavailable")}
	s := New(d)
	s.SetEffectBoundary(c.Boundary())
	s.SetVirtualTimer(c)
	ruleARN := "arn:aws:events:us-east-1:000000000000:rule/scheduled-rule"
	if err := s.Add(ruleARN, "rate(1 minute)", HandlerCtx{Region: "us-east-1", AccountID: "000000000000"}, []targets.Target{{
		ID:  "t1",
		Arn: "arn:aws:sqs:us-east-1:000000000000:target",
	}}); err != nil {
		t.Fatalf("Add: %v", err)
	}
	startVirtualSchedulerRun(t, c, s.HandleVirtualWake)

	res, aerr := a.ControlAdvance(virtualTestBase.Add(time.Minute))
	if aerr != nil {
		t.Fatalf("ControlAdvance: %v", aerr)
	}
	if res.Incomplete || len(res.Slots) != 1 || len(res.Slots[0].Wakes) != 1 {
		t.Fatalf("advance result = %+v", res)
	}
	if got := res.Slots[0].Wakes[0].Result; got != string(virtualtime.AckFailed) {
		t.Fatalf("wake ack result = %q, want %q", got, virtualtime.AckFailed)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || !pending[0].DueTime.Time.Equal(virtualTestBase.Add(2*time.Minute)) {
		t.Fatalf("pending timers after failed target delivery = %+v, want one at +2m", pending)
	}
}

func TestVirtualWakeTargetDispatchTrackedAndQuiescent(t *testing.T) {
	a, c := newVirtualSchedulerClient(t)
	var sawToken atomic.Bool
	var effects atomic.Int32
	d := &captureVirtualDispatcher{
		before: func(ctx context.Context) error {
			if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
				return fmt.Errorf("target dispatch context missing slot token")
			}
			sawToken.Store(true)
			return c.Boundary().Mutate(ctx, "target-effect", func() error {
				effects.Add(1)
				return nil
			})
		},
	}
	s := New(d)
	s.SetEffectBoundary(c.Boundary())
	s.SetVirtualTimer(c)
	ruleARN := "arn:aws:events:us-east-1:000000000000:rule/scheduled-rule"
	if err := s.Add(ruleARN, "rate(1 minute)", HandlerCtx{Region: "us-east-1", AccountID: "000000000000"}, []targets.Target{{
		ID:  "t1",
		Arn: "arn:aws:sqs:us-east-1:000000000000:target",
	}}); err != nil {
		t.Fatalf("Add: %v", err)
	}
	startVirtualSchedulerRun(t, c, s.HandleVirtualWake)

	res, aerr := a.ControlAdvance(virtualTestBase.Add(time.Minute))
	if aerr != nil {
		t.Fatalf("ControlAdvance: %v", aerr)
	}
	if res.Incomplete || len(res.Slots) != 1 || res.Slots[0].Aborted || !res.Slots[0].Committed {
		t.Fatalf("advance result = %+v", res)
	}
	if !sawToken.Load() || effects.Load() != 1 {
		t.Fatalf("target dispatch tracked=%v effects=%d, want true/1", sawToken.Load(), effects.Load())
	}
	if got := len(d.snapshot()); got != 1 {
		t.Fatalf("dispatched events = %d, want 1", got)
	}
	if c.Boundary().Poisoned() || !c.Boundary().Quiescent() {
		t.Fatalf("boundary after wake: poisoned=%v quiescent=%v", c.Boundary().Poisoned(), c.Boundary().Quiescent())
	}
}

func TestVirtualWakeUntrackedTargetEffectAbortsIncomplete(t *testing.T) {
	a, c := newVirtualSchedulerClient(t)
	d := &captureVirtualDispatcher{
		before: func(context.Context) error {
			return c.Boundary().Mutate(context.Background(), "untracked-target-effect", func() error {
				return nil
			})
		},
	}
	s := New(d)
	s.SetEffectBoundary(c.Boundary())
	s.SetVirtualTimer(c)
	ruleARN := "arn:aws:events:us-east-1:000000000000:rule/scheduled-rule"
	if err := s.Add(ruleARN, "rate(1 minute)", HandlerCtx{Region: "us-east-1", AccountID: "000000000000"}, []targets.Target{{
		ID:  "t1",
		Arn: "arn:aws:sqs:us-east-1:000000000000:target",
	}}); err != nil {
		t.Fatalf("Add: %v", err)
	}
	startVirtualSchedulerRun(t, c, s.HandleVirtualWake)

	res, aerr := a.ControlAdvance(virtualTestBase.Add(time.Minute))
	if aerr == nil && !res.Incomplete {
		t.Fatalf("untracked target effect advanced cleanly: %+v", res)
	}
	if a.ControlMetrics().SlotsAborted == 0 {
		t.Fatalf("authority metrics after untracked target effect = %+v, want aborted slot", a.ControlMetrics())
	}
}

func TestVirtualRunDoesNotCreateWallTimer(t *testing.T) {
	s := New(&captureVirtualDispatcher{})
	s.SetVirtualTimer(&virtualtime.Client{})
	done := make(chan struct{})
	go func() {
		s.Run(context.Background())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second): //nolint:clock test deadline is real elapsed time
		t.Fatal("Run did not return immediately in virtual mode")
	}
}

func TestDefaultModeWithNilVirtualTimerUnchanged(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	d := &captureSchedulerDispatcher{ch: make(chan targets.Target, 1)}
	s := New(d)
	// Explicitly switching back to nil restores default wall-mode scheduling.
	s.SetVirtualTimer(&virtualtime.Client{})
	s.SetVirtualTimer(nil)
	ruleARN := "arn:aws:events:us-east-1:000000000000:rule/scheduled-rule"
	if err := s.Add(ruleARN, "rate(1 minute)",
		HandlerCtx{Region: "us-east-1", AccountID: "000000000000"},
		[]targets.Target{{
			ID:        "t1",
			Arn:       "arn:aws:sqs:us-east-1:000000000000:target",
			SourceArn: "arn:aws:sqs:us-east-1:000000000000:wrong",
		}}); err != nil {
		t.Fatalf("Add: %v", err)
	}
	clock.SetGlobalClock(clock.FixedClock{T: base.Add(2 * time.Minute)})
	s.TickNow(context.Background())
	select {
	case got := <-d.ch:
		if got.SourceArn != ruleARN {
			t.Fatalf("scheduled target SourceArn = %q, want %q", got.SourceArn, ruleARN)
		}
	case <-time.After(2 * time.Second): //nolint:clock test deadline is real elapsed time
		t.Fatal("timed out waiting for default-mode scheduled target delivery")
	}
}

func TestSchedulerGuardRejectsUntrackedAddAndPoisonsSlot(t *testing.T) {
	slotTime := virtualTestBase.Add(time.Minute)
	tr := virtualtime.NewVirtualTaskTracker("S1", slotTime)
	b := virtualtime.NewEffectBoundary()
	t.Cleanup(func() {
		b.ClearSlot(tr)
		tr.Close()
	})
	s := New(&captureVirtualDispatcher{})
	s.SetEffectBoundary(b)
	b.BindSlot(tr)

	ruleARN := "arn:aws:events:us-east-1:000000000000:rule/scheduled-rule"
	err := s.Add(ruleARN, "rate(1 minute)", HandlerCtx{Region: "us-east-1", AccountID: "000000000000"}, nil)
	if !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Add error = %v, want VirtualTimeIncomplete", err)
	}
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("tracker after untracked Add = %+v, want poisoned/non-quiescent", tr.Snapshot())
	}
	s.mu.Lock()
	n := len(s.entries)
	s.mu.Unlock()
	if n != 0 {
		t.Fatalf("untracked Add left %d entries, want 0", n)
	}

	// With default (unfenced) guard state, idle mutations are accepted.
	tr2 := virtualtime.NewVirtualTaskTracker("S2", slotTime)
	b2 := virtualtime.NewEffectBoundary()
	t.Cleanup(func() {
		b2.ClearSlot(tr2)
		tr2.Close()
	})
	s2 := New(&captureVirtualDispatcher{})
	s2.SetEffectBoundary(b2)
	if err := s2.Add(ruleARN, "rate(1 minute)", HandlerCtx{Region: "us-east-1", AccountID: "000000000000"}, nil); err != nil {
		t.Fatalf("idle guarded Add: %v", err)
	}
	s2.mu.Lock()
	n = len(s2.entries)
	s2.mu.Unlock()
	if n != 1 {
		t.Fatalf("idle guarded Add left %d entries, want 1", n)
	}
	// Default nil-boundary behavior is unchanged.
	s3 := New(&captureVirtualDispatcher{})
	if err := s3.Add(ruleARN, "rate(1 minute)", HandlerCtx{Region: "us-east-1", AccountID: "000000000000"}, nil); err != nil {
		t.Fatalf("nil-guard Add: %v", err)
	}
}

func TestVirtualAddRegisterTimerErrorLeavesStateConsistent(t *testing.T) {
	a, c, faults := newVirtualSchedulerClientWithFaults(t)
	s := New(&captureVirtualDispatcher{})
	s.SetVirtualTimer(c)
	ruleARN := "arn:aws:events:us-east-1:000000000000:rule/rule-a"
	hctx := HandlerCtx{Region: "us-east-1", AccountID: "000000000000"}

	faults.failNextRegisters(1)
	if err := s.Add(ruleARN, "rate(1 minute)", hctx, nil); err == nil {
		t.Fatal("Add succeeded despite injected RegisterTimer error")
	}
	if _, _, _, ok := localRuleState(s, ruleARN); ok {
		t.Fatal("failed Add left a local rule entry")
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending client timers after failed Add = %d, want 0", got)
	}
	if got := a.ControlStatus().PendingTimers; got != 0 {
		t.Fatalf("authority pending timers after failed Add = %d, want 0", got)
	}
	if regs, _ := faults.counts(); regs != 1 {
		t.Fatalf("RegisterTimer calls = %d, want 1", regs)
	}

	if err := s.Add(ruleARN, "rate(1 minute)", hctx, nil); err != nil {
		t.Fatalf("Add retry: %v", err)
	}
	if ids := pendingTimerIDs(c); len(ids) != 1 || ids[0] != virtualBaseTimerID(ruleARN) {
		t.Fatalf("pending timers after retry = %v, want [%s]", ids, virtualBaseTimerID(ruleARN))
	}
	if got := a.ControlStatus().PendingTimers; got != 1 {
		t.Fatalf("authority pending timers after retry = %d, want 1", got)
	}
}

func TestVirtualUpdateRegisterTimerErrorKeepsOldTimer(t *testing.T) {
	a, c, faults := newVirtualSchedulerClientWithFaults(t)
	s := New(&captureVirtualDispatcher{})
	s.SetVirtualTimer(c)
	ruleARN := "arn:aws:events:us-east-1:000000000000:rule/rule-a"
	hctx := HandlerCtx{Region: "us-east-1", AccountID: "000000000000"}
	if err := s.Add(ruleARN, "rate(1 minute)", hctx, nil); err != nil {
		t.Fatalf("Add: %v", err)
	}
	oldDue := virtualTestBase.Add(time.Minute)
	oldID := virtualBaseTimerID(ruleARN)

	faults.failNextRegisters(1)
	if err := s.Add(ruleARN, "rate(2 minutes)", hctx, nil); err == nil {
		t.Fatal("update succeeded despite injected RegisterTimer error")
	}
	expr, due, timerID, ok := localRuleState(s, ruleARN)
	if !ok || expr != "rate(1 minute)" || !due.Equal(oldDue) || timerID != oldID {
		t.Fatalf("local rule after failed update = expr=%q due=%v id=%q ok=%v, want old rule", expr, due, timerID, ok)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || pending[0].TimerID != oldID || !pending[0].DueTime.Time.Equal(oldDue) {
		t.Fatalf("pending timers after failed update = %+v, want old timer", pending)
	}
	if got := a.ControlStatus().PendingTimers; got != 1 {
		t.Fatalf("authority pending timers after failed update = %d, want 1", got)
	}

	if err := s.Add(ruleARN, "rate(2 minutes)", hctx, nil); err != nil {
		t.Fatalf("update retry: %v", err)
	}
	pending = c.PendingTimers()
	if len(pending) != 1 || !pending[0].DueTime.Time.Equal(virtualTestBase.Add(2*time.Minute)) {
		t.Fatalf("pending timers after update retry = %+v, want one at +2m", pending)
	}
	if got := a.ControlStatus().PendingTimers; got != 1 {
		t.Fatalf("authority pending timers after update retry = %d, want 1", got)
	}
}

func TestVirtualUpdateCancelOldTimerErrorRollsBackReplacement(t *testing.T) {
	a, c, faults := newVirtualSchedulerClientWithFaults(t)
	s := New(&captureVirtualDispatcher{})
	s.SetVirtualTimer(c)
	ruleARN := "arn:aws:events:us-east-1:000000000000:rule/rule-a"
	hctx := HandlerCtx{Region: "us-east-1", AccountID: "000000000000"}
	if err := s.Add(ruleARN, "rate(1 minute)", hctx, nil); err != nil {
		t.Fatalf("Add: %v", err)
	}
	oldDue := virtualTestBase.Add(time.Minute)
	oldID := virtualBaseTimerID(ruleARN)

	for _, failCount := range []int{1, 2} {
		faults.failNextCancels(failCount)
		if err := s.Add(ruleARN, fmt.Sprintf("rate(%d minutes)", failCount+1), hctx, nil); err == nil {
			t.Fatalf("update succeeded despite %d injected CancelTimer error(s)", failCount)
		}
		expr, due, timerID, ok := localRuleState(s, ruleARN)
		if !ok || expr != "rate(1 minute)" || !due.Equal(oldDue) || timerID != oldID {
			t.Fatalf("local rule after cancel failure %d = expr=%q due=%v id=%q ok=%v, want old rule", failCount, expr, due, timerID, ok)
		}
		pending := c.PendingTimers()
		if len(pending) != 1 || pending[0].TimerID != oldID || !pending[0].DueTime.Time.Equal(oldDue) {
			t.Fatalf("pending timers after cancel failure %d = %+v, want only old timer", failCount, pending)
		}
		if got := a.ControlStatus().PendingTimers; got != 1 {
			t.Fatalf("authority pending timers after cancel failure %d = %d, want 1", failCount, got)
		}
		s.mu.Lock()
		bound := len(s.timers)
		s.mu.Unlock()
		if bound != 1 {
			t.Fatalf("local timer bindings after cancel failure %d = %d, want 1", failCount, bound)
		}
	}

	if err := s.Add(ruleARN, "rate(4 minutes)", hctx, nil); err != nil {
		t.Fatalf("update after cleared fault: %v", err)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || !pending[0].DueTime.Time.Equal(virtualTestBase.Add(4*time.Minute)) {
		t.Fatalf("pending timers after successful update = %+v, want one at +4m", pending)
	}
	if got := a.ControlStatus().PendingTimers; got != 1 {
		t.Fatalf("authority pending timers after successful update = %d, want 1", got)
	}
}

func TestVirtualRemoveCancelTimerErrorFailsClosed(t *testing.T) {
	a, c, faults := newVirtualSchedulerClientWithFaults(t)
	s := New(&captureVirtualDispatcher{})
	s.SetVirtualTimer(c)
	ruleARN := "arn:aws:events:us-east-1:000000000000:rule/rule-a"
	hctx := HandlerCtx{Region: "us-east-1", AccountID: "000000000000"}
	if err := s.Add(ruleARN, "rate(1 minute)", hctx, nil); err != nil {
		t.Fatalf("Add: %v", err)
	}
	oldID := virtualBaseTimerID(ruleARN)

	faults.failNextCancels(1)
	s.Remove(ruleARN)
	expr, due, timerID, ok := localRuleState(s, ruleARN)
	if !ok || expr != "rate(1 minute)" || !due.Equal(virtualTestBase.Add(time.Minute)) || timerID != oldID {
		t.Fatalf("local rule after failed Remove = expr=%q due=%v id=%q ok=%v, want preserved rule", expr, due, timerID, ok)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || pending[0].TimerID != oldID {
		t.Fatalf("pending timers after failed Remove = %+v, want old timer", pending)
	}
	if got := a.ControlStatus().PendingTimers; got != 1 {
		t.Fatalf("authority pending timers after failed Remove = %d, want 1", got)
	}

	s.Remove(ruleARN)
	if _, _, _, ok := localRuleState(s, ruleARN); ok {
		t.Fatal("Remove retry left a local rule entry")
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending client timers after Remove retry = %d, want 0", got)
	}
	if got := a.ControlStatus().PendingTimers; got != 0 {
		t.Fatalf("authority pending timers after Remove retry = %d, want 0", got)
	}
}

func TestVirtualResetCancelTimerErrorKeepsFailedRulesConsistent(t *testing.T) {
	a, c, faults := newVirtualSchedulerClientWithFaults(t)
	s := New(&captureVirtualDispatcher{})
	s.SetVirtualTimer(c)
	hctx := HandlerCtx{Region: "us-east-1", AccountID: "000000000000"}
	ruleA := "arn:aws:events:us-east-1:000000000000:rule/rule-a"
	ruleB := "arn:aws:events:us-east-1:000000000000:rule/rule-b"
	if err := s.Add(ruleA, "rate(1 minute)", hctx, nil); err != nil {
		t.Fatalf("Add ruleA: %v", err)
	}
	if err := s.Add(ruleB, "rate(2 minutes)", hctx, nil); err != nil {
		t.Fatalf("Add ruleB: %v", err)
	}

	// Fail cancellation of the first sorted rule (rule-a); rule-b is removed.
	faults.failNextCancels(1)
	s.Reset()
	_, _, idA, okA := localRuleState(s, ruleA)
	if !okA || idA != virtualBaseTimerID(ruleA) {
		t.Fatalf("rule-a after partial Reset: id=%q ok=%v, want preserved base timer", idA, okA)
	}
	if _, _, _, okB := localRuleState(s, ruleB); okB {
		t.Fatal("rule-b should have been removed by partial Reset")
	}
	ids := pendingTimerIDs(c)
	if len(ids) != 1 || ids[0] != virtualBaseTimerID(ruleA) {
		t.Fatalf("pending timers after partial Reset = %v, want only rule-a", ids)
	}
	if got := a.ControlStatus().PendingTimers; got != 1 {
		t.Fatalf("authority pending timers after partial Reset = %d, want 1", got)
	}
	s.mu.Lock()
	bound := len(s.timers)
	s.mu.Unlock()
	if bound != 1 {
		t.Fatalf("local timer bindings after partial Reset = %d, want 1", bound)
	}

	// All remaining cancellations failing keeps every rule scheduled.
	if err := s.Add(ruleB, "rate(2 minutes)", hctx, nil); err != nil {
		t.Fatalf("re-Add ruleB: %v", err)
	}
	faults.failNextCancels(2)
	s.Reset()
	for _, rule := range []string{ruleA, ruleB} {
		if _, _, _, ok := localRuleState(s, rule); !ok {
			t.Fatalf("rule %s removed despite CancelTimer failure", rule)
		}
	}
	if got := len(c.PendingTimers()); got != 2 {
		t.Fatalf("pending client timers after fail-closed Reset = %d, want 2", got)
	}
	if got := a.ControlStatus().PendingTimers; got != 2 {
		t.Fatalf("authority pending timers after fail-closed Reset = %d, want 2", got)
	}

	s.Reset()
	if _, _, _, okA := localRuleState(s, ruleA); okA {
		t.Fatal("rule-a left after successful Reset")
	}
	if _, _, _, okB := localRuleState(s, ruleB); okB {
		t.Fatal("rule-b left after successful Reset")
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending client timers after successful Reset = %d, want 0", got)
	}
	if got := a.ControlStatus().PendingTimers; got != 0 {
		t.Fatalf("authority pending timers after successful Reset = %d, want 0", got)
	}
}

func TestVirtualSchedulerResetVirtualStateClearsAndSurfacesCancelFailure(t *testing.T) {
	a, c, faults := newVirtualSchedulerClientWithFaults(t)
	s := New(&captureVirtualDispatcher{})
	s.SetVirtualTimer(c)
	ruleARN := "arn:aws:events:us-east-1:000000000000:rule/reset-rule"
	if err := s.Add(ruleARN, "rate(1 minute)", HandlerCtx{Region: "us-east-1", AccountID: "000000000000"}, nil); err != nil {
		t.Fatalf("Add: %v", err)
	}
	old := c.PendingTimers()
	if len(old) != 1 {
		t.Fatalf("pending before reset = %d, want 1", len(old))
	}
	faults.failNextCancels(1)
	if err := s.ResetVirtualState(context.Background()); err == nil {
		t.Fatal("ResetVirtualState succeeded despite cancel failure")
	}
	if _, _, _, ok := localRuleState(s, ruleARN); !ok {
		t.Fatal("failed ResetVirtualState removed local rule")
	}
	if len(c.PendingTimers()) != 1 || a.ControlStatus().PendingTimers != 1 {
		t.Fatalf("timers after failed reset pending=%d authority=%d, want 1/1", len(c.PendingTimers()), a.ControlStatus().PendingTimers)
	}
	if err := s.ResetVirtualState(context.Background()); err != nil {
		t.Fatalf("ResetVirtualState retry: %v", err)
	}
	if _, _, _, ok := localRuleState(s, ruleARN); ok {
		t.Fatal("successful ResetVirtualState left local rule")
	}
	if len(c.PendingTimers()) != 0 || a.ControlStatus().PendingTimers != 0 {
		t.Fatalf("timers after reset pending=%d authority=%d, want 0/0", len(c.PendingTimers()), a.ControlStatus().PendingTimers)
	}
	if err := s.Add(ruleARN, "rate(1 minute)", HandlerCtx{Region: "us-east-1", AccountID: "000000000000"}, nil); err != nil {
		t.Fatalf("re-Add after reset: %v", err)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 {
		t.Fatalf("pending after re-add = %d, want 1", len(pending))
	}
	if pending[0].IdempotencyKey == old[0].IdempotencyKey {
		t.Fatalf("post-reset rule reused canceled idempotency key %q", pending[0].IdempotencyKey)
	}
}
