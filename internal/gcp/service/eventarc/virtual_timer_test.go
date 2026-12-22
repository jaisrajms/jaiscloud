package eventarc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/eventing"
	eventarcstore "jaiscloud/internal/gcp/store/eventarc"
	workflowsstore "jaiscloud/internal/gcp/store/workflows"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

var evBase = time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)

func newEventarcAuthorityClient(t *testing.T, limits authority.Limits) (*authority.Authority, *virtualtime.Client) {
	t.Helper()
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(clock.UninstallVirtualClockForTesting)
	if limits.AckTimeoutMs == 0 {
		limits.AckTimeoutMs = 1000
	}
	a := authority.New(authority.Config{
		WorldID: "world-ev", Epoch: "E1", StartTime: evBase,
		Bindings: map[string]authority.Binding{"tok": {WorldID: "world-ev", ParticipantID: "p1"}},
		Limits:   limits,
	})
	srv := httptest.NewServer(authority.NewServer(a).Handler())
	t.Cleanup(srv.Close)
	c, err := virtualtime.NewClient(virtualtime.Config{
		SourceURL: srv.URL, WorldID: "world-ev", ParticipantID: "p1",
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

func startEventarcClientRun(t *testing.T, c *virtualtime.Client, svc *Service) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, svc.HandleVirtualWake) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("client Run did not stop")
		}
	})
}

func createEventarcRetryTrigger(t *testing.T, svc *Service, id, uri, policy string) {
	t.Helper()
	body := json.RawMessage(`{
		"destination":{"httpEndpoint":{"uri":"` + uri + `"}},
		"transport":{"pubsub":{"topic":"projects/proj/topics/t"}},
		"eventFilters":[{"attribute":"type","value":"google.cloud.pubsub.topic.v1.messagePublished"}]` + policy + `}`)
	if _, _, err := svc.CreateTrigger(context.Background(), "proj", "us-central1", id, body, false); err != nil {
		t.Fatalf("create trigger %s: %v", id, err)
	}
}

func TestVirtualEventarcCatchUpRetryBackoffOrderAndBudget(t *testing.T) {
	a, c := newEventarcAuthorityClient(t, authority.Limits{AckTimeoutMs: 1000})
	var mu sync.Mutex
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	resources := store.NewMemoryResourceStore()
	seedTopic(t, resources, "t")
	svc := NewService(eventarcstore.NewMemoryStore(), resources, workflowsstore.NewMemoryStore())
	svc.httpClient = srv.Client()
	svc.deliveryRetryBase = 100 * time.Millisecond
	if err := svc.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatalf("SetVirtualTimerContext: %v", err)
	}
	createEventarcRetryTrigger(t, svc, "trig-b", srv.URL+"/b", `,"retryPolicy":{"maxAttempts":2}`)
	createEventarcRetryTrigger(t, svc, "trig-a", srv.URL+"/a", `,"retryPolicy":{"maxAttempts":2}`)
	clock.SetGlobalClock(clock.FixedClock{T: evBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	svc.DispatchEvent(context.Background(), pubsubEvent())
	pending := c.PendingTimers()
	if len(pending) != 2 {
		t.Fatalf("pending timers = %d, want 2", len(pending))
	}
	for _, tm := range pending {
		if tm.OwnerID != eventarcTimerOwnerID || tm.Kind != eventarcTimerKind {
			t.Fatalf("timer identity = %+v", tm)
		}
		if !tm.DueTime.Time.Equal(evBase) {
			t.Fatalf("initial due = %v, want slot %v", tm.DueTime.Time, evBase)
		}
	}
	startEventarcClientRun(t, c, svc)
	// First slot at evBase delivers both in deterministic timer-id order and
	// schedules retries at T+100ms; second slot at T+100ms delivers retries.
	res, aerr := a.ControlAdvance(evBase.Add(100 * time.Millisecond))
	if aerr != nil || res.Incomplete {
		t.Fatalf("advance res=%+v err=%v", res, aerr)
	}
	if len(res.Slots) != 2 {
		t.Fatalf("slots = %d, want 2", len(res.Slots))
	}
	mu.Lock()
	gotPaths := append([]string(nil), paths...)
	mu.Unlock()
	want := []string{"/a", "/b", "/a", "/b"}
	if len(gotPaths) != len(want) {
		t.Fatalf("paths = %v, want %v", gotPaths, want)
	}
	for i := range want {
		if gotPaths[i] != want[i] {
			t.Fatalf("paths = %v, want %v", gotPaths, want)
		}
	}
	if len(c.PendingTimers()) != 0 {
		t.Fatalf("pending after retries = %+v", c.PendingTimers())
	}
	if c.Boundary().Poisoned() || !c.Boundary().Quiescent() {
		t.Fatalf("boundary poisoned=%v quiescent=%v", c.Boundary().Poisoned(), c.Boundary().Quiescent())
	}

	// maxRetryDuration is a business budget measured in virtual time: with
	// base 100ms and budget 150ms, attempt 1 schedules T+100ms and attempt 2
	// abandons because T+100ms+200ms exceeds the window.
	var hits atomic.Int32
	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv2.Close()
	resources2 := store.NewMemoryResourceStore()
	seedTopic(t, resources2, "t")
	svc2 := NewService(eventarcstore.NewMemoryStore(), resources2, workflowsstore.NewMemoryStore())
	svc2.httpClient = srv2.Client()
	svc2.deliveryRetryBase = 100 * time.Millisecond
	if err := svc2.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	createEventarcRetryTrigger(t, svc2, "budget", srv2.URL, `,"retryPolicy":{"maxAttempts":5,"maxRetryDuration":"150ms"}`)
	svc2.DispatchEvent(context.Background(), pubsubEvent())
	// advance from committed evBase+100ms to evBase+300ms
	res2, aerr := a.ControlAdvance(evBase.Add(300 * time.Millisecond))
	if aerr != nil || res2.Incomplete {
		t.Fatalf("advance budget res=%+v err=%v", res2, aerr)
	}
	if got := hits.Load(); got != 2 {
		t.Fatalf("budget attempts = %d, want 2", got)
	}
	if len(c.PendingTimers()) != 0 {
		t.Fatalf("pending after budget = %+v", c.PendingTimers())
	}
}

func TestVirtualEventarcDuplicateWakeIdempotent(t *testing.T) {
	a, c := newEventarcAuthorityClient(t, authority.Limits{AckTimeoutMs: 1000})
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	resources := store.NewMemoryResourceStore()
	seedTopic(t, resources, "t")
	svc := NewService(eventarcstore.NewMemoryStore(), resources, workflowsstore.NewMemoryStore())
	svc.httpClient = srv.Client()
	if err := svc.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	createEventarcRetryTrigger(t, svc, "once", srv.URL, "")
	clock.SetGlobalClock(clock.FixedClock{T: evBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	svc.DispatchEvent(context.Background(), pubsubEvent())
	if err := a.ControlInject(authority.Injection{DuplicateWakeNext: true}); err != nil {
		t.Fatal(err)
	}
	startEventarcClientRun(t, c, svc)
	res, aerr := a.ControlAdvance(evBase.Add(time.Second))
	if aerr != nil || res.Incomplete {
		t.Fatalf("advance res=%+v err=%v", res, aerr)
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("hits = %d, want 1", got)
	}
	if len(c.PendingTimers()) != 0 {
		t.Fatalf("pending = %+v", c.PendingTimers())
	}
}

func TestVirtualEventarcBoundedIgnoreContextDelivery(t *testing.T) {
	a, c := newEventarcAuthorityClient(t, authority.Limits{AckTimeoutMs: 120})
	release := make(chan struct{})
	var once sync.Once
	releaseFn := func() { once.Do(func() { close(release) }) }
	t.Cleanup(releaseFn)
	doer := ignoreCtxDoer{release: release}
	resources := store.NewMemoryResourceStore()
	seedTopic(t, resources, "t")
	svc := NewService(eventarcstore.NewMemoryStore(), resources, workflowsstore.NewMemoryStore())
	svc.httpClient = doer
	if err := svc.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	createEventarcRetryTrigger(t, svc, "ignore", "http://example.test", `,"retryPolicy":{"maxAttempts":3}`)
	clock.SetGlobalClock(clock.FixedClock{T: evBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	svc.DispatchEvent(context.Background(), pubsubEvent())
	_ = a
	pending := c.PendingTimers()
	if len(pending) != 1 {
		t.Fatalf("pending = %d", len(pending))
	}
	tracker := virtualtime.NewVirtualTaskTracker("S-ev-ignore", evBase)
	b := virtualtime.NewEffectBoundary()
	t.Cleanup(func() { b.ClearSlot(tracker); tracker.Close() })
	svc.SetEffectBoundary(b)
	b.BindSlot(tracker)
	start := time.Now()
	var res virtualtime.WakeResult
	err := tracker.TrackKind(context.Background(), virtualtime.TaskWake, "wake", func(ctx context.Context) error {
		var werr error
		res, werr = svc.HandleVirtualWake(ctx, virtualtime.WakeEvent{
			WakeID: "W1", SlotID: "S-ev-ignore", TimerID: pending[0].TimerID, LeaseToken: pending[0].LeaseToken,
			DueTime: virtualtime.NewTimestamp(evBase), SlotTime: virtualtime.NewTimestamp(evBase),
		})
		return werr
	})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	if res.Result != virtualtime.AckIncomplete {
		t.Fatalf("result = %+v, want incomplete", res)
	}
	if elapsed >= 120*time.Millisecond {
		t.Fatalf("ignore-context delivery not bounded: %v", elapsed)
	}
	if tracker.Pending() == 0 || tracker.Quiescent() || tracker.Poisoned() {
		t.Fatalf("tracker = %+v, want pending non-poisoned", tracker.Snapshot())
	}
	if len(c.PendingTimers()) != 1 {
		t.Fatalf("incomplete wake mutated timer set: %+v", c.PendingTimers())
	}
	releaseFn()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && tracker.Pending() != 0 {
		time.Sleep(time.Millisecond)
	}
	if tracker.Pending() != 0 {
		t.Fatalf("tracked effect did not settle after release: %+v", tracker.Snapshot())
	}
	b.ClearSlot(tracker)
	tracker.Close()
	// Releasing the blocked doer must not have delivered/retried on its own.
	time.Sleep(10 * time.Millisecond)
	if len(c.PendingTimers()) != 1 {
		t.Fatalf("post-release mutated timers without wake: %+v", c.PendingTimers())
	}
}

type ignoreCtxDoer struct{ release chan struct{} }

func (d ignoreCtxDoer) Do(req *http.Request) (*http.Response, error) {
	<-d.release
	return &http.Response{StatusCode: 200, Body: http.NoBody, Header: make(http.Header), Request: req}, nil
}

func TestVirtualEventarcGuardPoisonAndNoBypass(t *testing.T) {
	fake := newEventarcFakeVT()
	resources := store.NewMemoryResourceStore()
	seedTopic(t, resources, "t")
	svc := NewService(eventarcstore.NewMemoryStore(), resources, workflowsstore.NewMemoryStore())
	svc.deliveryRetryBase = time.Millisecond
	svc.httpClient = &http.Client{}
	createEventarcRetryTrigger(t, svc, "guarded", "http://example.test", "")
	b := virtualtime.NewEffectBoundary()
	tr := virtualtime.NewVirtualTaskTracker("S-ev-guard", evBase)
	t.Cleanup(func() { b.ClearSlot(tr); tr.Close() })
	svc.SetEffectBoundary(b)
	svc.setVirtualTimerClient(fake)
	b.BindSlot(tr)
	clock.SetGlobalClock(clock.FixedClock{T: evBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	err := svc.DispatchEventErr(context.Background(), pubsubEvent())
	if !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced DispatchEventErr = %v, want VirtualTimeAdvanceInProgress", err)
	}
	if tr.Poisoned() {
		t.Fatalf("fenced DispatchEvent poisoned tracker: %+v", tr.Snapshot())
	}
	if len(fake.registersCopy()) != 0 {
		t.Fatalf("fenced DispatchEvent registered timers: %+v", fake.registersCopy())
	}
	// A tracked dispatch succeeds on a fresh tracker.
	b2 := virtualtime.NewEffectBoundary()
	tr2 := virtualtime.NewVirtualTaskTracker("S-ev-guard-2", evBase)
	t.Cleanup(func() { b2.ClearSlot(tr2); tr2.Close() })
	svc2 := NewService(eventarcstore.NewMemoryStore(), resources, workflowsstore.NewMemoryStore())
	svc2.deliveryRetryBase = time.Millisecond
	svc2.httpClient = &http.Client{}
	createEventarcRetryTrigger(t, svc2, "tracked", "http://example.test", "")
	svc2.SetEffectBoundary(b2)
	svc2.setVirtualTimerClient(fake)
	b2.BindSlot(tr2)
	err = tr2.TrackKind(context.Background(), virtualtime.TaskWake, "wake", func(ctx context.Context) error {
		return svc2.DispatchEventErr(ctx, pubsubEvent())
	})
	if err != nil {
		t.Fatal(err)
	}
	regs := fake.registersCopy()
	if tr2.Poisoned() || len(regs) == 0 {
		t.Fatalf("tracked dispatch failed: tracker=%+v regs=%d", tr2.Snapshot(), len(regs))
	}
	// Untracked wake under a fenced boundary poisons and returns incomplete.
	b2.ClearSlot(tr2)
	tr2.Close()
	b3 := virtualtime.NewEffectBoundary()
	tr3 := virtualtime.NewVirtualTaskTracker("S-ev-guard-3", evBase)
	t.Cleanup(func() { b3.ClearSlot(tr3); tr3.Close() })
	svc2.SetEffectBoundary(b3)
	b3.BindSlot(tr3)
	first := regs[0]
	wres, werr := svc2.HandleVirtualWake(context.Background(), virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S-ev-guard-3", TimerID: first.TimerID,
		LeaseToken: "lease-" + first.TimerID, DueTime: virtualtime.NewTimestamp(evBase), SlotTime: virtualtime.NewTimestamp(evBase),
	})
	if werr != nil || wres.Result != virtualtime.AckIncomplete {
		t.Fatalf("untracked wake = %+v err=%v, want incomplete", wres, werr)
	}
	if !tr3.Poisoned() || tr3.Quiescent() {
		t.Fatalf("untracked wake tracker = %+v, want poisoned", tr3.Snapshot())
	}
	b3.ClearSlot(tr3)
	tr3.Close()
}

// eventarcFakeVT is a deterministic in-package timer client double with fault
// injection and optional pending snapshot support.
type eventarcFakeVT struct {
	mu           sync.Mutex
	timers       map[string]virtualtime.Timer
	registers    []virtualtime.TimerRegisterRequest
	cancels      []string
	registerErr  error
	cancelErr    error
	registerHook func(virtualtime.TimerRegisterRequest) error
	cancelHook   func(string) error
	boundary     *virtualtime.EffectBoundary
	limits       virtualtime.Limits
}

func newEventarcFakeVT() *eventarcFakeVT {
	return &eventarcFakeVT{timers: make(map[string]virtualtime.Timer)}
}

func (f *eventarcFakeVT) RegisterTimer(_ context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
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
	tm := virtualtime.Timer{
		TimerID: req.TimerID, IdempotencyKey: req.IdempotencyKey, OwnerID: req.OwnerID,
		DueTime: req.DueTime, Kind: req.Kind, Payload: append(json.RawMessage(nil), req.Payload...),
		State: "pending", LeaseToken: "lease-" + req.TimerID,
	}
	f.timers[tm.TimerID] = tm
	return &virtualtime.TimerRegisterResponse{
		ProtocolVersion: virtualtime.ProtocolVersion, WorldID: "world-a", Epoch: "E1",
		ParticipantID: "p1", Incarnation: "I1", Timer: tm, State: "pending", LeaseToken: tm.LeaseToken,
	}, nil
}

func (f *eventarcFakeVT) CancelTimer(_ context.Context, timerID string) (*virtualtime.TimerCancelResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cancelHook != nil {
		if err := f.cancelHook(timerID); err != nil {
			return nil, err
		}
	}
	if f.cancelErr != nil {
		return nil, f.cancelErr
	}
	f.cancels = append(f.cancels, timerID)
	delete(f.timers, timerID)
	return &virtualtime.TimerCancelResponse{
		ProtocolVersion: virtualtime.ProtocolVersion, WorldID: "world-a", Epoch: "E1",
		ParticipantID: "p1", Incarnation: "I1", TimerID: timerID, State: "canceled",
	}, nil
}

func (f *eventarcFakeVT) Boundary() *virtualtime.EffectBoundary {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.boundary
}

func (f *eventarcFakeVT) setBoundary(b *virtualtime.EffectBoundary) {
	f.mu.Lock()
	f.boundary = b
	f.mu.Unlock()
}

func (f *eventarcFakeVT) EffectiveLimits() virtualtime.Limits {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.limits
}

func (f *eventarcFakeVT) PendingTimers() []virtualtime.Timer {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]virtualtime.Timer, 0, len(f.timers))
	for _, t := range f.timers {
		out = append(out, t)
	}
	return out
}

func (f *eventarcFakeVT) registersCopy() []virtualtime.TimerRegisterRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]virtualtime.TimerRegisterRequest(nil), f.registers...)
}

func (f *eventarcFakeVT) cancelsCopy() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.cancels...)
}

func (f *eventarcFakeVT) setRegisterHook(fn func(virtualtime.TimerRegisterRequest) error) {
	f.mu.Lock()
	f.registerHook = fn
	f.mu.Unlock()
}

func (f *eventarcFakeVT) setCancelHook(fn func(string) error) {
	f.mu.Lock()
	f.cancelHook = fn
	f.mu.Unlock()
}

func TestVirtualEventarcTimerRollbackFreshKeyAndReconcileAdopt(t *testing.T) {
	fake := newEventarcFakeVT()
	resources := store.NewMemoryResourceStore()
	seedTopic(t, resources, "t")
	svc := NewService(eventarcstore.NewMemoryStore(), resources, workflowsstore.NewMemoryStore())
	svc.deliveryRetryBase = 10 * time.Millisecond
	svc.httpClient = &http.Client{}
	fake.setRegisterHook(func(req virtualtime.TimerRegisterRequest) error {
		if strings.Contains(req.TimerID, "/a1/") {
			return virtualtime.NewError(virtualtime.CodeUnavailable, "injected register failure")
		}
		return nil
	})
	svc.setVirtualTimerClient(fake)
	createEventarcRetryTrigger(t, svc, "rollback", "http://example.test", `,"retryPolicy":{"maxAttempts":2}`)
	clock.SetGlobalClock(clock.FixedClock{T: evBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	svc.DispatchEvent(context.Background(), pubsubEvent())
	if len(fake.registersCopy()) != 0 {
		t.Fatalf("failed registration left requests: %+v", fake.registersCopy())
	}
	svc.timerMu.Lock()
	localTimers := len(svc.timers)
	svc.timerMu.Unlock()
	if localTimers != 0 {
		t.Fatalf("failed registration left %d local timers", localTimers)
	}
	// Registration now succeeds; the queued event is retried by reconcile.
	fake.setRegisterHook(nil)
	if err := svc.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("reconcile queued dispatch: %v", err)
	}
	regs := fake.registersCopy()
	if len(regs) != 1 {
		t.Fatalf("registers = %d, want 1", len(regs))
	}
	first := regs[0]
	if !strings.Contains(first.TimerID, "/a1/") || first.OwnerID != eventarcTimerOwnerID {
		t.Fatalf("timer request = %+v", first)
	}
	// Inject a retry-timer registration failure: the fired timer remains
	// tracked and no local retry timer is left behind.
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	first.DueTime = virtualtime.NewTimestamp(evBase)
	wake := virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: first.TimerID,
		LeaseToken: "lease-" + first.TimerID, DueTime: virtualtime.NewTimestamp(evBase),
		SlotTime: virtualtime.NewTimestamp(evBase),
	}
	// Point the local trigger destination at the failing sink by updating the
	// stored payload spec on the existing timer state.
	svc.timerMu.Lock()
	st := svc.timers[first.TimerID]
	st.spec.URI = srv.URL
	svc.timers[first.TimerID] = st
	svc.httpClient = srv.Client()
	svc.timerMu.Unlock()
	fake.setRegisterHook(func(req virtualtime.TimerRegisterRequest) error {
		if strings.Contains(req.TimerID, "/a2/") {
			return virtualtime.NewError(virtualtime.CodeUnavailable, "injected retry failure")
		}
		return nil
	})
	res, err := svc.HandleVirtualWake(context.Background(), wake)
	if err != nil {
		t.Fatal(err)
	}
	if res.Result != virtualtime.AckIncomplete {
		t.Fatalf("retry register failure result = %+v, want incomplete", res)
	}
	if hits.Load() != 1 {
		t.Fatalf("hits = %d, want 1", hits.Load())
	}
	svc.timerMu.Lock()
	_, firedStill := svc.timers[first.TimerID]
	var secondLocal bool
	for id := range svc.timers {
		if strings.Contains(id, "/a2/") {
			secondLocal = true
		}
	}
	svc.timerMu.Unlock()
	if !firedStill || secondLocal {
		t.Fatalf("rollback local state wrong: fired=%v retry=%v", firedStill, secondLocal)
	}
	fake.setRegisterHook(nil)
	res, err = svc.HandleVirtualWake(context.Background(), wake)
	if err != nil {
		t.Fatal(err)
	}
	if res.Result != virtualtime.AckRetry || len(res.CascadedTimerIDs) != 1 {
		t.Fatalf("retry result = %+v, want retry+cascade", res)
	}
	regs = fake.registersCopy()
	if len(regs) != 2 || !strings.Contains(regs[1].TimerID, "/a2/") {
		t.Fatalf("registers after retry = %+v", regs)
	}
	if !regs[1].DueTime.Time.Equal(evBase.Add(10 * time.Millisecond)) {
		t.Fatalf("retry due = %v, want %v", regs[1].DueTime.Time, evBase.Add(10*time.Millisecond))
	}
	// Duplicate wake is idempotent: no extra attempt or timer.
	hitsBeforeDup := hits.Load()
	res2, err := svc.HandleVirtualWake(context.Background(), wake)
	if err != nil || res2.Result != virtualtime.AckRetry || hits.Load() != hitsBeforeDup {
		t.Fatalf("duplicate wake res=%+v err=%v hits=%d->%d", res2, err, hitsBeforeDup, hits.Load())
	}

	// Reconcile adopts pending timers into a fresh service instance.
	svc2 := NewService(eventarcstore.NewMemoryStore(), resources, workflowsstore.NewMemoryStore())
	svc2.httpClient = srv.Client()
	if err := svc2.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatalf("attach reconcile: %v", err)
	}
	svc2.timerMu.Lock()
	adopted := len(svc2.timers)
	svc2.timerMu.Unlock()
	if adopted != 1 {
		t.Fatalf("adopted timers = %d, want 1", adopted)
	}
	if err := svc2.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("idempotent reconcile: %v", err)
	}
	if len(fake.registersCopy()) != 2 {
		t.Fatalf("idempotent reconcile registered extra timer: %d", len(fake.registersCopy()))
	}

	// Reset rollback cancels timers transactionally; failure on the second
	// cancel restores the first with a fresh idempotency key.
	svc3 := NewService(eventarcstore.NewMemoryStore(), resources, workflowsstore.NewMemoryStore())
	svc3.httpClient = &http.Client{}
	svc3.setVirtualTimerClient(newEventarcFakeVT())
	fake3 := svc3.virtualClient().(*eventarcFakeVT)
	createEventarcRetryTrigger(t, svc3, "rz-a", "http://example.test", "")
	createEventarcRetryTrigger(t, svc3, "rz-b", "http://example.test", "")
	svc3.DispatchEvent(context.Background(), pubsubEvent())
	regs3 := fake3.registersCopy()
	if len(regs3) != 2 {
		t.Fatalf("registers = %d, want 2", len(regs3))
	}
	origKey := regs3[0].IdempotencyKey
	cancelCount := 0
	fake3.setCancelHook(func(string) error {
		cancelCount++
		if cancelCount == 2 {
			return virtualtime.NewError(virtualtime.CodeUnavailable, "injected cancel failure")
		}
		return nil
	})
	svc3.Reset(context.Background())
	if cancelCount != 2 {
		t.Fatalf("cancel calls = %d, want 2", cancelCount)
	}
	regs3 = fake3.registersCopy()
	if len(regs3) != 3 {
		t.Fatalf("rollback registrations = %d, want 3 (2 initial + restored)", len(regs3))
	}
	if regs3[2].TimerID != regs3[0].TimerID {
		t.Fatalf("restored timer id = %s, want %s", regs3[2].TimerID, regs3[0].TimerID)
	}
	if regs3[2].IdempotencyKey == origKey {
		t.Fatalf("restored timer reused idempotency key %q", origKey)
	}
}

func TestVirtualEventarcDispatchRegistrationFailureAtomicRetryable(t *testing.T) {
	fake := newEventarcFakeVT()
	resources := store.NewMemoryResourceStore()
	seedTopic(t, resources, "t")
	svc := NewService(eventarcstore.NewMemoryStore(), resources, workflowsstore.NewMemoryStore())
	svc.httpClient = &http.Client{}
	fake.setBoundary(virtualtime.NewEffectBoundary())
	svc.SetEffectBoundary(fake.boundary)
	svc.setVirtualTimerClient(fake)
	createEventarcRetryTrigger(t, svc, "fail-a", "http://example.test/a", "")
	createEventarcRetryTrigger(t, svc, "fail-b", "http://example.test/b", "")
	clock.SetGlobalClock(clock.FixedClock{T: evBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	calls := 0
	fake.mu.Lock()
	fake.registerHook = func(req virtualtime.TimerRegisterRequest) error {
		calls++
		if calls == 2 {
			return virtualtime.NewError(virtualtime.CodeUnavailable, "injected second register failure")
		}
		return nil
	}
	fake.mu.Unlock()
	err := svc.DispatchEventErr(context.Background(), pubsubEvent())
	if err != nil {
		t.Fatalf("queued-success DispatchEventErr = %v, want nil", err)
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("registers before rollback = %d, want 1", got)
	}
	firstRegister := fake.registersCopy()[0]
	if got := len(fake.cancelsCopy()); got != 1 {
		t.Fatalf("atomic rollback cancels = %v, want first timer canceled", fake.cancelsCopy())
	}
	if got := len(fake.PendingTimers()); got != 0 {
		t.Fatalf("atomic rollback left authority timers: %+v", fake.PendingTimers())
	}
	svc.timerMu.Lock()
	localTimers := len(svc.timers)
	pending := len(svc.pendingDispatches)
	svc.timerMu.Unlock()
	if localTimers != 0 || pending != 2 {
		t.Fatalf("after failure local timers=%d pending dispatches=%d, want 0/2", localTimers, pending)
	}
	// Retrying DispatchEventErr for the same queued event is idempotent.
	if err := svc.DispatchEventErr(context.Background(), pubsubEvent()); err != nil {
		t.Fatalf("idempotent retry DispatchEventErr = %v", err)
	}
	svc.timerMu.Lock()
	pending = len(svc.pendingDispatches)
	svc.timerMu.Unlock()
	if pending != 2 {
		t.Fatalf("idempotent retry duplicated pending dispatches: %d", pending)
	}
	// Clear the injected fault and retry through reconciliation; all matched
	// deliveries are registered atomically, with a fresh rollback key.
	fake.setRegisterHook(nil)
	if err := svc.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("ReconcileVirtualTimers retry: %v", err)
	}
	if got := len(fake.PendingTimers()); got != 2 {
		t.Fatalf("retried pending timers = %d, want 2", got)
	}
	regs := fake.registersCopy()
	if len(regs) != 3 {
		t.Fatalf("total registers = %d, want 2 initial attempt + 2 retry (minus failed not recorded)", len(regs))
	}
	if regs[1].TimerID == firstRegister.TimerID && regs[1].IdempotencyKey == firstRegister.IdempotencyKey {
		t.Fatalf("retry reused canceled timer key %q", regs[1].IdempotencyKey)
	}
	svc.timerMu.Lock()
	pending = len(svc.pendingDispatches)
	svc.timerMu.Unlock()
	if pending != 0 {
		t.Fatalf("pending dispatches after retry = %d, want 0", pending)
	}
}

func TestVirtualEventarcDispatchAtomicWithConcurrentFence(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: evBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	fake := newEventarcFakeVT()
	b := virtualtime.NewEffectBoundary()
	tracker := virtualtime.NewVirtualTaskTracker("S-ev-atomic", evBase)
	t.Cleanup(func() { b.ClearSlot(tracker); tracker.Close() })
	fake.setBoundary(b)
	resources := store.NewMemoryResourceStore()
	seedTopic(t, resources, "t")
	svc := NewService(eventarcstore.NewMemoryStore(), resources, workflowsstore.NewMemoryStore())
	svc.httpClient = &http.Client{}
	svc.SetEffectBoundary(b)
	svc.setVirtualTimerClient(fake)
	createEventarcRetryTrigger(t, svc, "atomic-a", "http://example.test/a", "")
	createEventarcRetryTrigger(t, svc, "atomic-b", "http://example.test/b", "")
	var hookOnce sync.Once
	var bindCompletedDuringIdle atomic.Bool
	bindDone := make(chan struct{})
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
		hookOnce.Do(func() {
			go func() {
				b.BindSlot(tracker)
				close(bindDone)
			}()
			select {
			case <-bindDone:
				bindCompletedDuringIdle.Store(true)
			case <-time.After(50 * time.Millisecond):
			}
		})
		return nil
	})
	if err := svc.DispatchEventErr(context.Background(), pubsubEvent()); err != nil {
		t.Fatalf("DispatchEventErr: %v", err)
	}
	select {
	case <-bindDone:
	case <-time.After(time.Second):
		t.Fatal("BindSlot did not complete after atomic dispatch")
	}
	if bindCompletedDuringIdle.Load() {
		t.Fatal("BindSlot acquired boundary during dispatch idle transaction")
	}
	if tracker.Poisoned() || tracker.UntrackedMutations() != 0 {
		t.Fatalf("concurrent fence poisoned tracker: %+v", tracker.Snapshot())
	}
	if got := len(fake.registersCopy()); got != 2 {
		t.Fatalf("atomic dispatch registers = %d, want 2", got)
	}
}

func TestVirtualEventarcDetachRollbackAndSuccess(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: evBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	fake := newEventarcFakeVT()
	resources := store.NewMemoryResourceStore()
	seedTopic(t, resources, "t")
	svc := NewService(eventarcstore.NewMemoryStore(), resources, workflowsstore.NewMemoryStore())
	svc.httpClient = &http.Client{}
	svc.setVirtualTimerClient(fake)
	createEventarcRetryTrigger(t, svc, "detach-a", "http://example.test/a", "")
	createEventarcRetryTrigger(t, svc, "detach-b", "http://example.test/b", "")
	if err := svc.DispatchEventErr(context.Background(), pubsubEvent()); err != nil {
		t.Fatal(err)
	}
	regs := fake.registersCopy()
	if len(regs) != 2 {
		t.Fatalf("setup registers = %d, want 2", len(regs))
	}
	origKey := regs[0].IdempotencyKey
	calls := 0
	fake.setCancelHook(func(string) error {
		calls++
		if calls == 2 {
			return virtualtime.NewError(virtualtime.CodeUnavailable, "injected cancel failure")
		}
		return nil
	})
	if err := svc.SetVirtualTimerContext(context.Background(), nil); err == nil {
		t.Fatal("detach succeeded despite cancel failure")
	}
	if svc.virtualClient() == nil {
		t.Fatal("failed detach cleared virtual client")
	}
	if got := len(fake.PendingTimers()); got != 2 {
		t.Fatalf("failed detach left pending timers = %d, want 2 restored", got)
	}
	regs = fake.registersCopy()
	if len(regs) != 3 || regs[2].TimerID != regs[0].TimerID || regs[2].IdempotencyKey == origKey {
		t.Fatalf("detach rollback restore wrong: regs=%+v", regs)
	}
	svc.timerMu.Lock()
	lt := len(svc.timers)
	svc.timerMu.Unlock()
	if lt != 2 {
		t.Fatalf("failed detach local timers = %d, want 2", lt)
	}
	fake.setCancelHook(nil)
	if err := svc.SetVirtualTimerContext(context.Background(), nil); err != nil {
		t.Fatalf("detach after clear: %v", err)
	}
	if svc.virtualClient() != nil {
		t.Fatal("successful detach kept virtual client")
	}
	if got := len(fake.PendingTimers()); got != 0 {
		t.Fatalf("detach left authority timers: %+v", fake.PendingTimers())
	}
	svc.timerMu.Lock()
	lt = len(svc.timers)
	svc.timerMu.Unlock()
	if lt != 0 {
		t.Fatalf("detach left local timers: %d", lt)
	}
}

func TestVirtualEventarcSwapTransferAndRollback(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: evBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	resources := store.NewMemoryResourceStore()
	seedTopic(t, resources, "t")
	newServiceWithOld := func() (*Service, *eventarcFakeVT, []virtualtime.TimerRegisterRequest) {
		svc := NewService(eventarcstore.NewMemoryStore(), resources, workflowsstore.NewMemoryStore())
		svc.httpClient = &http.Client{}
		oldFake := newEventarcFakeVT()
		svc.setVirtualTimerClient(oldFake)
		createEventarcRetryTrigger(t, svc, "swap-a", "http://example.test/a", "")
		createEventarcRetryTrigger(t, svc, "swap-b", "http://example.test/b", "")
		if err := svc.DispatchEventErr(context.Background(), pubsubEvent()); err != nil {
			t.Fatal(err)
		}
		regs := oldFake.registersCopy()
		if len(regs) != 2 {
			t.Fatalf("old registers = %d, want 2", len(regs))
		}
		return svc, oldFake, regs
	}

	// New-client register failure during swap rollback: old client/pending
	// untouched, newly registered timers canceled.
	svc, oldFake, _ := newServiceWithOld()
	newFake := newEventarcFakeVT()
	calls := 0
	newFake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
		calls++
		if calls == 2 {
			return virtualtime.NewError(virtualtime.CodeUnavailable, "injected swap register failure")
		}
		return nil
	})
	if err := svc.setVirtualTimerClientContext(context.Background(), newFake); err == nil {
		t.Fatal("swap succeeded despite register failure")
	}
	if svc.virtualClient() != oldFake {
		t.Fatal("failed swap did not restore old client")
	}
	if got := len(oldFake.PendingTimers()); got != 2 {
		t.Fatalf("failed swap old pending = %d, want 2 untouched", got)
	}
	if got := len(newFake.PendingTimers()); got != 0 {
		t.Fatalf("failed swap left new timers: %+v", newFake.PendingTimers())
	}
	if got := len(newFake.cancelsCopy()); got != 1 {
		t.Fatalf("failed swap new cancels = %v, want 1 rollback", newFake.cancelsCopy())
	}
	newFake.setRegisterHook(nil)
	if err := svc.setVirtualTimerClientContext(context.Background(), newFake); err != nil {
		t.Fatalf("swap retry: %v", err)
	}
	if svc.virtualClient() != newFake {
		t.Fatal("swap did not install new client")
	}
	if got := len(oldFake.PendingTimers()); got != 0 {
		t.Fatalf("swap did not cancel old timers: %+v", oldFake.PendingTimers())
	}
	if got := len(newFake.PendingTimers()); got != 2 {
		t.Fatalf("swap new pending = %d, want 2", got)
	}
	svc.timerMu.Lock()
	lt := len(svc.timers)
	svc.timerMu.Unlock()
	if lt != 2 {
		t.Fatalf("swap local timers = %d, want 2", lt)
	}

	// Old-client cancel failure during swap rollback: new timers canceled, old
	// canceled timers restored with fresh keys before old state is restored.
	svc3, oldFake3, old3Regs := newServiceWithOld()
	oldKey := old3Regs[0].IdempotencyKey
	cancelCalls := 0
	oldFake3.setCancelHook(func(string) error {
		cancelCalls++
		if cancelCalls == 2 {
			return virtualtime.NewError(virtualtime.CodeUnavailable, "injected old cancel failure")
		}
		return nil
	})
	newFake3 := newEventarcFakeVT()
	if err := svc3.setVirtualTimerClientContext(context.Background(), newFake3); err == nil {
		t.Fatal("swap succeeded despite old cancel failure")
	}
	if svc3.virtualClient() != oldFake3 {
		t.Fatal("old-cancel rollback did not restore old client")
	}
	if got := len(newFake3.PendingTimers()); got != 0 {
		t.Fatalf("old-cancel rollback left new timers: %+v", newFake3.PendingTimers())
	}
	if got := len(oldFake3.PendingTimers()); got != 2 {
		t.Fatalf("old-cancel rollback old pending = %d, want 2 restored", got)
	}
	regs3 := oldFake3.registersCopy()
	if len(regs3) != 3 || regs3[2].IdempotencyKey == oldKey {
		t.Fatalf("old restore did not use fresh key: %+v", regs3)
	}
}

func TestVirtualEventarcCompensateCancelFailureRollbackAndReconcileDedupe(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: evBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	var hitsA, hitsB atomic.Int32
	srvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hitsA.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srvA.Close()
	srvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hitsB.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srvB.Close()
	fake := newEventarcFakeVT()
	resources := store.NewMemoryResourceStore()
	seedTopic(t, resources, "t")
	svc := NewService(eventarcstore.NewMemoryStore(), resources, workflowsstore.NewMemoryStore())
	svc.httpClient = srvA.Client()
	svc.setVirtualTimerClient(fake)
	createEventarcRetryTrigger(t, svc, "rb-a", srvA.URL, "")
	createEventarcRetryTrigger(t, svc, "rb-b", srvB.URL, "")
	regCalls := 0
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
		regCalls++
		if regCalls == 2 {
			return virtualtime.NewError(virtualtime.CodeUnavailable, "injected second register failure")
		}
		return nil
	})
	cancelErr := virtualtime.NewError(virtualtime.CodeUnavailable, "injected rollback cancel failure")
	fake.setCancelHook(func(string) error { return cancelErr })
	err := svc.DispatchEventErr(context.Background(), pubsubEvent())
	if err == nil || !virtualtime.IsCode(err, virtualtime.CodeUnavailable) {
		t.Fatalf("rollback compensation failure DispatchEventErr = %v, want unavailable error", err)
	}
	if got := len(fake.PendingTimers()); got != 1 {
		t.Fatalf("live timer left after failed compensation = %d, want 1", got)
	}
	svc.timerMu.Lock()
	localTimers := len(svc.timers)
	pending := len(svc.pendingDispatches)
	svc.timerMu.Unlock()
	if localTimers != 1 || pending != 2 {
		t.Fatalf("after cancel failure local timers=%d pending=%d, want 1/2", localTimers, pending)
	}
	// Reconcile after clearing cancel fault must dedupe the still-live timer
	// and register the remaining queued trigger without duplicating.
	fake.setRegisterHook(nil)
	fake.setCancelHook(nil)
	if err := svc.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("ReconcileVirtualTimers after cancel fault: %v", err)
	}
	if got := len(fake.PendingTimers()); got != 2 {
		t.Fatalf("after reconcile pending timers = %d, want 2", got)
	}
	if got := len(fake.registersCopy()); got != 2 {
		t.Fatalf("after reconcile registers = %d, want 2 (no duplicate for live timer)", got)
	}
	svc.timerMu.Lock()
	pending = len(svc.pendingDispatches)
	svc.timerMu.Unlock()
	if pending != 0 {
		t.Fatalf("pending dispatches after reconcile = %d, want 0", pending)
	}
	// Deliver both timers once each: no duplicate HTTP.
	for _, tm := range fake.PendingTimers() {
		res, err := svc.HandleVirtualWake(context.Background(), virtualtime.WakeEvent{
			WakeID: "W-" + tm.TimerID, SlotID: "S-ev", TimerID: tm.TimerID, LeaseToken: tm.LeaseToken,
			DueTime: tm.DueTime, SlotTime: tm.DueTime,
		})
		if err != nil || res.Result != virtualtime.AckOK {
			t.Fatalf("wake %s = %+v err=%v", tm.TimerID, res, err)
		}
	}
	if hitsA.Load() != 1 || hitsB.Load() != 1 {
		t.Fatalf("http hits = %d/%d, want 1/1", hitsA.Load(), hitsB.Load())
	}
}

func TestVirtualEventarcPendingQueueLifecycleResetDetachAndRestore(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: evBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	resources := store.NewMemoryResourceStore()
	seedTopic(t, resources, "t")

	// Failure queues durably; Reset clears both local and persisted queue.
	store1 := eventarcstore.NewMemoryStore()
	fake1 := newEventarcFakeVT()
	svc1 := NewService(store1, resources, workflowsstore.NewMemoryStore())
	svc1.httpClient = &http.Client{}
	svc1.setVirtualTimerClient(fake1)
	createEventarcRetryTrigger(t, svc1, "life-1", "http://example.test/1", "")
	fake1.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
		return virtualtime.NewError(virtualtime.CodeUnavailable, "injected register failure")
	})
	if err := svc1.DispatchEventErr(context.Background(), pubsubEvent()); err != nil {
		t.Fatalf("queued success err = %v", err)
	}
	persisted, err := svc1.loadPersistedPendingDispatches(context.Background())
	if err != nil || len(persisted) != 1 {
		t.Fatalf("persisted queue = %d err=%v, want 1", len(persisted), err)
	}
	svc1.Reset(context.Background())
	svc1.timerMu.Lock()
	pending := len(svc1.pendingDispatches)
	svc1.timerMu.Unlock()
	if pending != 0 {
		t.Fatalf("Reset left queued dispatches: %d", pending)
	}
	persisted, err = svc1.loadPersistedPendingDispatches(context.Background())
	if err != nil || len(persisted) != 0 {
		t.Fatalf("Reset left persisted queue = %d err=%v", len(persisted), err)
	}

	// Failure queues; detach clears local and persisted queue and reattach does
	// not resurrect the queued event.
	store2 := eventarcstore.NewMemoryStore()
	fake2 := newEventarcFakeVT()
	svc2 := NewService(store2, resources, workflowsstore.NewMemoryStore())
	svc2.httpClient = &http.Client{}
	svc2.setVirtualTimerClient(fake2)
	createEventarcRetryTrigger(t, svc2, "life-2", "http://example.test/2", "")
	fake2.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
		return virtualtime.NewError(virtualtime.CodeUnavailable, "injected register failure")
	})
	if err := svc2.DispatchEventErr(context.Background(), pubsubEvent()); err != nil {
		t.Fatalf("queued success err = %v", err)
	}
	if err := svc2.SetVirtualTimerContext(context.Background(), nil); err != nil {
		t.Fatalf("detach: %v", err)
	}
	svc2.timerMu.Lock()
	pending = len(svc2.pendingDispatches)
	svc2.timerMu.Unlock()
	if pending != 0 {
		t.Fatalf("detach left queued dispatches: %d", pending)
	}
	persisted, err = svc2.loadPersistedPendingDispatches(context.Background())
	if err != nil || len(persisted) != 0 {
		t.Fatalf("detach left persisted queue = %d err=%v", len(persisted), err)
	}
	fake2b := newEventarcFakeVT()
	if err := svc2.setVirtualTimerClientContext(context.Background(), fake2b); err != nil {
		t.Fatalf("reattach: %v", err)
	}
	if got := len(fake2b.PendingTimers()); got != 0 {
		t.Fatalf("reattach resurrected timers: %+v", fake2b.PendingTimers())
	}

	// Restore across restart: snapshot store bytes, restore into a fresh store,
	// attach a fresh service/client; queued dispatch is recovered and timer
	// registered exactly once.
	store3 := eventarcstore.NewMemoryStore()
	fake3 := newEventarcFakeVT()
	svc3 := NewService(store3, resources, workflowsstore.NewMemoryStore())
	svc3.httpClient = &http.Client{}
	svc3.setVirtualTimerClient(fake3)
	createEventarcRetryTrigger(t, svc3, "life-3", "http://example.test/3", "")
	fake3.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
		return virtualtime.NewError(virtualtime.CodeUnavailable, "injected register failure")
	})
	if err := svc3.DispatchEventErr(context.Background(), pubsubEvent()); err != nil {
		t.Fatalf("queued success err = %v", err)
	}
	var snap bytes.Buffer
	if err := store3.Snapshot(context.Background(), &snap); err != nil {
		t.Fatalf("snapshot eventarc store: %v", err)
	}
	restoredStore := eventarcstore.NewMemoryStore()
	if err := restoredStore.Restore(context.Background(), bytes.NewReader(snap.Bytes())); err != nil {
		t.Fatalf("restore eventarc store: %v", err)
	}
	fake4 := newEventarcFakeVT()
	svc4 := NewService(restoredStore, resources, workflowsstore.NewMemoryStore())
	svc4.httpClient = &http.Client{}
	if err := svc4.setVirtualTimerClientContext(context.Background(), fake4); err != nil {
		t.Fatalf("restored attach reconcile: %v", err)
	}
	if got := len(fake4.PendingTimers()); got != 1 {
		t.Fatalf("restored pending timers = %d, want 1", got)
	}
	svc4.timerMu.Lock()
	pending = len(svc4.pendingDispatches)
	svc4.timerMu.Unlock()
	if pending != 0 {
		t.Fatalf("restored pending queue = %d, want 0 after recovery", pending)
	}
}

func TestVirtualEventarcDispatchRetryIdempotentStableKey(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: evBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	store1 := eventarcstore.NewMemoryStore()
	fake := newEventarcFakeVT()
	resources := store.NewMemoryResourceStore()
	seedTopic(t, resources, "t")
	svc := NewService(store1, resources, workflowsstore.NewMemoryStore())
	svc.httpClient = srv.Client()
	svc.setVirtualTimerClient(fake)
	createEventarcRetryTrigger(t, svc, "idem", srv.URL, "")
	regCalls := 0
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
		regCalls++
		if regCalls == 1 {
			return virtualtime.NewError(virtualtime.CodeUnavailable, "injected first register failure")
		}
		return nil
	})
	if err := svc.DispatchEventErr(context.Background(), pubsubEvent()); err != nil {
		t.Fatalf("first dispatch queued-success err = %v", err)
	}
	// Caller retries the same event several times: stable dedupe key prevents
	// duplicate queued entries and duplicate timers after recovery.
	for i := 0; i < 3; i++ {
		if err := svc.DispatchEventErr(context.Background(), pubsubEvent()); err != nil {
			t.Fatalf("retry %d DispatchEventErr = %v", i, err)
		}
	}
	svc.timerMu.Lock()
	pending := len(svc.pendingDispatches)
	svc.timerMu.Unlock()
	if pending != 1 {
		t.Fatalf("retries queued %d dispatch specs, want 1", pending)
	}
	fake.setRegisterHook(nil)
	if err := svc.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if got := len(fake.PendingTimers()); got != 1 {
		t.Fatalf("pending timers = %d, want 1", got)
	}
	// Retrying after the timer is live is also a no-op.
	if err := svc.DispatchEventErr(context.Background(), pubsubEvent()); err != nil {
		t.Fatalf("post-recover retry = %v", err)
	}
	if got := len(fake.PendingTimers()); got != 1 {
		t.Fatalf("post-recover pending timers = %d, want 1", got)
	}
	svc.timerMu.Lock()
	pending = len(svc.pendingDispatches)
	svc.timerMu.Unlock()
	if pending != 0 {
		t.Fatalf("post-recover pending queue = %d, want 0", pending)
	}
	tm := fake.PendingTimers()[0]
	res, err := svc.HandleVirtualWake(context.Background(), virtualtime.WakeEvent{
		WakeID: "W-idem", SlotID: "S-idem", TimerID: tm.TimerID, LeaseToken: tm.LeaseToken,
		DueTime: tm.DueTime, SlotTime: tm.DueTime,
	})
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("wake = %+v err=%v", res, err)
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("http hits = %d, want 1", got)
	}
}

var errEventarcInjectedStore = errors.New("injected eventarc store failure")

type eventarcFaultStore struct {
	eventarcstore.Store
	mu         sync.Mutex
	failCreate int
	failDelete int
}

func (s *eventarcFaultStore) CreateOperation(ctx context.Context, projectID, location string, op eventarcstore.Operation) error {
	s.mu.Lock()
	if s.failCreate > 0 {
		s.failCreate--
		s.mu.Unlock()
		return errEventarcInjectedStore
	}
	s.mu.Unlock()
	return s.Store.CreateOperation(ctx, projectID, location, op)
}

func (s *eventarcFaultStore) DeleteOperation(ctx context.Context, projectID, location, id string) error {
	s.mu.Lock()
	if s.failDelete > 0 {
		s.failDelete--
		s.mu.Unlock()
		return errEventarcInjectedStore
	}
	s.mu.Unlock()
	return s.Store.DeleteOperation(ctx, projectID, location, id)
}

func (s *eventarcFaultStore) injectCreateFailure(n int) {
	s.mu.Lock()
	s.failCreate = n
	s.mu.Unlock()
}

func (s *eventarcFaultStore) injectDeleteFailure(n int) {
	s.mu.Lock()
	s.failDelete = n
	s.mu.Unlock()
}

func TestVirtualEventarcStorageFinalizeDeleteCatchAllDistinctContentKeys(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: evBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	var delivered atomic.Int32
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		delivered.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer sink.Close()
	fake := newEventarcFakeVT()
	resources := store.NewMemoryResourceStore()
	seedTopic(t, resources, "t")
	svc := NewService(eventarcstore.NewMemoryStore(), resources, workflowsstore.NewMemoryStore())
	svc.httpClient = sink.Client()
	svc.setVirtualTimerClient(fake)
	// Catch-all Storage trigger (legacy object.change matches finalized and deleted).
	createStorageHTTPTrigger(t, svc, "gcs-catchall", sink.URL,
		`[{"attribute":"type","value":"providers/cloud.storage/eventTypes/object.change"},{"attribute":"bucket","value":"b"}]`)
	fin := storageEvent(eventing.TypeStorageFinalize, "b", "o")
	del := storageEvent(eventing.TypeStorageDelete, "b", "o")
	// Same EventID/Resource/OccurredAt as finalize, but distinct type/content.
	del.Data = []byte(`{"kind":"storage#object","bucket":"b","name":"o","generation":"1","eventType":"deleted"}`)
	if err := svc.DispatchEventErr(context.Background(), fin); err != nil {
		t.Fatalf("finalize dispatch: %v", err)
	}
	if err := svc.DispatchEventErr(context.Background(), del); err != nil {
		t.Fatalf("delete dispatch: %v", err)
	}
	// Distinct occurrence identity for same trigger and event type must also
	// produce a distinct key (content hash includes type/data/attrs/time).
	other := storageEvent(eventing.TypeStorageFinalize, "b", "o")
	other.Data = []byte(`{"kind":"storage#object","bucket":"b","name":"o","generation":"2"}`)
	if err := svc.DispatchEventErr(context.Background(), other); err != nil {
		t.Fatalf("other-content dispatch: %v", err)
	}
	pending := fake.PendingTimers()
	if len(pending) != 3 {
		t.Fatalf("pending timers = %d, want 3 (finalize + delete + distinct content): %+v", len(pending), pending)
	}
	seen := map[string]int{}
	for _, tm := range pending {
		seen[tm.TimerID]++
		res, err := svc.HandleVirtualWake(context.Background(), virtualtime.WakeEvent{
			WakeID: "W-" + tm.TimerID, SlotID: "S-storage", TimerID: tm.TimerID, LeaseToken: tm.LeaseToken,
			DueTime: tm.DueTime, SlotTime: tm.DueTime,
		})
		if err != nil || res.Result != virtualtime.AckOK {
			t.Fatalf("wake %s = %+v err=%v", tm.TimerID, res, err)
		}
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("timer %s seen %d", id, n)
		}
	}
	if got := delivered.Load(); got != 3 {
		t.Fatalf("delivered requests = %d, want 3", got)
	}
	// Retrying an already accepted event is still deduped.
	regsBefore := len(fake.registersCopy())
	if err := svc.DispatchEventErr(context.Background(), fin); err != nil {
		t.Fatalf("repeat finalize dispatch: %v", err)
	}
	if got := len(fake.registersCopy()); got != regsBefore {
		t.Fatalf("repeat dispatch registered timers: %d -> %d", regsBefore, got)
	}
	svc.timerMu.Lock()
	localTimers := len(svc.timers)
	svc.timerMu.Unlock()
	if localTimers != 0 {
		t.Fatalf("repeat dispatch created local timers: %d", localTimers)
	}
}

func TestVirtualEventarcDispatchQueuePersistFailureLeavesKeyUnaccepted(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: evBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	faults := &eventarcFaultStore{Store: eventarcstore.NewMemoryStore()}
	resources := store.NewMemoryResourceStore()
	seedTopic(t, resources, "t")
	fake := newEventarcFakeVT()
	svc := NewService(faults, resources, workflowsstore.NewMemoryStore())
	svc.httpClient = &http.Client{}
	svc.setVirtualTimerClient(fake)
	createEventarcRetryTrigger(t, svc, "persist-fail", "http://example.test/pf", "")
	failReg := true
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
		if failReg {
			return virtualtime.NewError(virtualtime.CodeUnavailable, "injected register failure")
		}
		return nil
	})
	faults.injectCreateFailure(1)
	err := svc.DispatchEventErr(context.Background(), pubsubEvent())
	if !errors.Is(err, errEventarcInjectedStore) {
		t.Fatalf("DispatchEventErr = %v, want injected queue-persist failure", err)
	}
	svc.timerMu.Lock()
	accepted := len(svc.acceptedKeys)
	localTimers := len(svc.timers)
	pending := len(svc.pendingDispatches)
	svc.timerMu.Unlock()
	if accepted != 0 || localTimers != 0 || pending != 0 {
		t.Fatalf("failed queue persist left accepted=%d timers=%d pending=%d, want 0/0/0", accepted, localTimers, pending)
	}
	persisted, perr := svc.loadPersistedPendingDispatches(context.Background())
	if perr != nil || len(persisted) != 0 {
		t.Fatalf("failed queue persist persisted %d err=%v", len(persisted), perr)
	}
	// Retry after clearing faults: the key was not marked accepted, so the
	// event is registered instead of silently dropped.
	failReg = false
	if err := svc.DispatchEventErr(context.Background(), pubsubEvent()); err != nil {
		t.Fatalf("retry DispatchEventErr = %v", err)
	}
	if got := len(fake.PendingTimers()); got != 1 {
		t.Fatalf("retry pending timers = %d, want 1", got)
	}
	svc.timerMu.Lock()
	accepted = len(svc.acceptedKeys)
	svc.timerMu.Unlock()
	if accepted != 1 {
		t.Fatalf("accepted after successful retry = %d, want 1", accepted)
	}
	if err := svc.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("reconcile idempotent: %v", err)
	}
	if got := len(fake.PendingTimers()); got != 1 {
		t.Fatalf("reconcile duplicated retry timer: %d", got)
	}
}

func eventarcSeedLiveAndQueued(t *testing.T, svc *Service, fake *eventarcFakeVT) (string, []string) {
	t.Helper()
	createEventarcRetryTrigger(t, svc, "txn", "http://example.test/txn", "")
	ev1 := pubsubEvent()
	ev1.EventID = "msg-live"
	if err := svc.DispatchEventErr(context.Background(), ev1); err != nil {
		t.Fatalf("dispatch live: %v", err)
	}
	ev2 := pubsubEvent()
	ev2.EventID = "msg-queued"
	ev2.Data = []byte("queued event")
	failQueued := true
	fake.setRegisterHook(func(req virtualtime.TimerRegisterRequest) error {
		if failQueued && strings.Contains(req.TimerID, "msg-queued") {
			return virtualtime.NewError(virtualtime.CodeUnavailable, "injected queued register failure")
		}
		return nil
	})
	if err := svc.DispatchEventErr(context.Background(), ev2); err != nil {
		t.Fatalf("queue event: %v", err)
	}
	fake.setRegisterHook(nil)
	ids := make([]string, 0, 2)
	for id := range fake.timers {
		ids = append(ids, id)
	}
	return ev1.EventID, ids
}

func TestVirtualEventarcDetachPersistenceFailureRestoresSnapshot(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: evBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	faults := &eventarcFaultStore{Store: eventarcstore.NewMemoryStore()}
	resources := store.NewMemoryResourceStore()
	seedTopic(t, resources, "t")
	fake := newEventarcFakeVT()
	svc := NewService(faults, resources, workflowsstore.NewMemoryStore())
	svc.httpClient = &http.Client{}
	svc.setVirtualTimerClient(fake)
	eventarcSeedLiveAndQueued(t, svc, fake)
	if got := len(fake.PendingTimers()); got != 1 {
		t.Fatalf("setup live timers = %d, want 1", got)
	}
	svc.timerMu.Lock()
	pendingBefore := len(svc.pendingDispatches)
	acceptedBefore := len(svc.acceptedKeys)
	timersBefore := len(svc.timers)
	svc.timerMu.Unlock()
	persistedBefore, _ := svc.loadPersistedPendingDispatches(context.Background())
	if pendingBefore != 1 || acceptedBefore != 2 || timersBefore != 1 || len(persistedBefore) != 1 {
		t.Fatalf("setup state pending=%d accepted=%d timers=%d persisted=%d", pendingBefore, acceptedBefore, timersBefore, len(persistedBefore))
	}
	faults.injectDeleteFailure(1)
	if err := svc.SetVirtualTimerContext(context.Background(), nil); !errors.Is(err, errEventarcInjectedStore) {
		t.Fatalf("detach error = %v, want injected delete failure", err)
	}
	if svc.virtualClient() != fake {
		t.Fatal("failed detach switched/cleared virtual client")
	}
	if got := len(fake.PendingTimers()); got != 1 {
		t.Fatalf("failed detach canceled live timers: %+v", fake.PendingTimers())
	}
	svc.timerMu.Lock()
	pendingAfter := len(svc.pendingDispatches)
	acceptedAfter := len(svc.acceptedKeys)
	timersAfter := len(svc.timers)
	svc.timerMu.Unlock()
	persistedAfter, _ := svc.loadPersistedPendingDispatches(context.Background())
	if pendingAfter != pendingBefore || acceptedAfter != acceptedBefore || timersAfter != timersBefore || len(persistedAfter) != 1 {
		t.Fatalf("failed detach changed state pending=%d->%d accepted=%d->%d timers=%d->%d persisted=%d",
			pendingBefore, pendingAfter, acceptedBefore, acceptedAfter, timersBefore, timersAfter, len(persistedAfter))
	}
	// Clear fault: detach completes and drops queue durably.
	if err := svc.SetVirtualTimerContext(context.Background(), nil); err != nil {
		t.Fatalf("detach after clear: %v", err)
	}
	if svc.virtualClient() != nil || len(fake.PendingTimers()) != 0 {
		t.Fatalf("detach did not complete cleanly: vt=%v timers=%d", svc.virtualClient() != nil, len(fake.PendingTimers()))
	}
	svc.timerMu.Lock()
	pendingAfter = len(svc.pendingDispatches)
	acceptedAfter = len(svc.acceptedKeys)
	svc.timerMu.Unlock()
	persistedAfter, _ = svc.loadPersistedPendingDispatches(context.Background())
	if pendingAfter != 0 || acceptedAfter != 0 || len(persistedAfter) != 0 {
		t.Fatalf("detach left state pending=%d accepted=%d persisted=%d", pendingAfter, acceptedAfter, len(persistedAfter))
	}
}

func TestVirtualEventarcResetPersistenceFailureRestoresSnapshot(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: evBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	faults := &eventarcFaultStore{Store: eventarcstore.NewMemoryStore()}
	resources := store.NewMemoryResourceStore()
	seedTopic(t, resources, "t")
	fake := newEventarcFakeVT()
	svc := NewService(faults, resources, workflowsstore.NewMemoryStore())
	svc.httpClient = &http.Client{}
	svc.setVirtualTimerClient(fake)
	eventarcSeedLiveAndQueued(t, svc, fake)
	svc.timerMu.Lock()
	pendingBefore := len(svc.pendingDispatches)
	acceptedBefore := len(svc.acceptedKeys)
	timersBefore := len(svc.timers)
	svc.timerMu.Unlock()
	persistedBefore, _ := svc.loadPersistedPendingDispatches(context.Background())
	faults.injectDeleteFailure(1)
	if err := svc.resetVirtual(context.Background()); !errors.Is(err, errEventarcInjectedStore) {
		t.Fatalf("resetVirtual error = %v, want injected delete failure", err)
	}
	if svc.virtualClient() != fake {
		t.Fatal("failed reset lost virtual client")
	}
	if got := len(fake.PendingTimers()); got != 1 {
		t.Fatalf("failed reset canceled live timers: %+v", fake.PendingTimers())
	}
	svc.timerMu.Lock()
	pendingAfter := len(svc.pendingDispatches)
	acceptedAfter := len(svc.acceptedKeys)
	timersAfter := len(svc.timers)
	svc.timerMu.Unlock()
	persistedAfter, _ := svc.loadPersistedPendingDispatches(context.Background())
	if pendingAfter != pendingBefore || acceptedAfter != acceptedBefore || timersAfter != timersBefore || len(persistedAfter) != len(persistedBefore) {
		t.Fatalf("failed reset changed state pending=%d->%d accepted=%d->%d timers=%d->%d persisted=%d->%d",
			pendingBefore, pendingAfter, acceptedBefore, acceptedAfter, timersBefore, timersAfter, len(persistedBefore), len(persistedAfter))
	}
	// Clear fault: full Reset completes and clears both local and durable state.
	svc.Reset(context.Background())
	svc.timerMu.Lock()
	pendingAfter = len(svc.pendingDispatches)
	acceptedAfter = len(svc.acceptedKeys)
	timersAfter = len(svc.timers)
	svc.timerMu.Unlock()
	persistedAfter, _ = svc.loadPersistedPendingDispatches(context.Background())
	if pendingAfter != 0 || acceptedAfter != 0 || timersAfter != 0 || len(persistedAfter) != 0 {
		t.Fatalf("reset left state pending=%d accepted=%d timers=%d persisted=%d", pendingAfter, acceptedAfter, timersAfter, len(persistedAfter))
	}
	if got := len(fake.PendingTimers()); got != 0 {
		t.Fatalf("reset left authority timers: %+v", fake.PendingTimers())
	}
}

func TestResetVirtualStateCancelsClearsAndAllowsFreshTimer(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: evBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	ctx := context.Background()
	fake := newEventarcFakeVT()
	resources := store.NewMemoryResourceStore()
	seedTopic(t, resources, "t")
	svc := NewService(eventarcstore.NewMemoryStore(), resources, workflowsstore.NewMemoryStore())
	svc.httpClient = &http.Client{}
	svc.setVirtualTimerClient(fake)
	createEventarcRetryTrigger(t, svc, "reset-trig", "http://example.test/ok", "")
	if err := svc.DispatchEventErr(ctx, pubsubEvent()); err != nil {
		t.Fatalf("DispatchEventErr: %v", err)
	}
	first := fake.registersCopy()
	if len(first) != 1 || len(fake.PendingTimers()) != 1 {
		t.Fatalf("initial registers=%d pending=%d, want 1/1", len(first), len(fake.PendingTimers()))
	}
	fake.setCancelHook(func(string) error {
		return virtualtime.NewError(virtualtime.CodeUnavailable, "injected cancel failure")
	})
	if err := svc.ResetVirtualState(ctx); err == nil {
		t.Fatal("ResetVirtualState with cancel failure returned nil")
	}
	if len(fake.PendingTimers()) != 1 {
		t.Fatalf("failed reset dropped pending timer: %+v", fake.PendingTimers())
	}
	fake.setCancelHook(nil)
	if err := svc.ResetVirtualState(ctx); err != nil {
		t.Fatalf("ResetVirtualState: %v", err)
	}
	if len(fake.PendingTimers()) != 0 {
		t.Fatalf("reset left pending timers: %+v", fake.PendingTimers())
	}
	svc.timerMu.Lock()
	lt := len(svc.timers)
	svc.timerMu.Unlock()
	if lt != 0 {
		t.Fatalf("reset left local timers: %d", lt)
	}
	if err := svc.DispatchEventErr(ctx, pubsubEvent()); err != nil {
		t.Fatalf("DispatchEventErr after reset: %v", err)
	}
	regs := fake.registersCopy()
	if len(regs) != 2 || regs[1].IdempotencyKey == first[0].IdempotencyKey {
		t.Fatalf("recreated eventarc timer = %+v, want fresh idempotency key", regs)
	}
}
