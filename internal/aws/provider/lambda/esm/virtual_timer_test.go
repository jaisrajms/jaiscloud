package esm

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	streamstore "jaiscloud/internal/aws/store/stream"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

var esmVirtualBase = time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)

type esmTimerFaults struct {
	mu                 sync.Mutex
	failRegisters      int
	failCancels        int
	failCancelOnCall   int
	failRegisterOnCall int
	registerCalls      int
	cancelCalls        int
}

func (f *esmTimerFaults) wrap(next http.Handler) http.Handler {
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

func newVirtualESMClient(t *testing.T, limits authority.Limits) (*authority.Authority, *virtualtime.Client, *esmTimerFaults) {
	t.Helper()
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(clock.UninstallVirtualClockForTesting)
	if limits.AckTimeoutMs == 0 {
		limits.AckTimeoutMs = 1000
	}
	a := authority.New(authority.Config{
		WorldID:   "world-esm",
		Epoch:     "E1",
		StartTime: esmVirtualBase,
		Bindings:  map[string]authority.Binding{"tok": {WorldID: "world-esm", ParticipantID: "p1"}},
		Limits:    limits,
	})
	faults := &esmTimerFaults{}
	srv := httptest.NewServer(faults.wrap(authority.NewServer(a).Handler()))
	t.Cleanup(srv.Close)
	c, err := virtualtime.NewClient(virtualtime.Config{
		SourceURL:             srv.URL,
		WorldID:               "world-esm",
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

func startESMVirtualRun(t *testing.T, c *virtualtime.Client, h virtualtime.WakeHandler) {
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

type scriptedQueue struct {
	mu       sync.Mutex
	receives int
	deleted  [][]string
	waitSecs []int
	recv     func(n int) ([]InternalMessage, error)
}

func (q *scriptedQueue) InternalReceive(_ context.Context, _ string, _ int, wait int) ([]InternalMessage, error) {
	q.mu.Lock()
	q.receives++
	q.waitSecs = append(q.waitSecs, wait)
	n := q.receives
	q.mu.Unlock()
	if q.recv != nil {
		return q.recv(n)
	}
	return nil, nil
}

func (q *scriptedQueue) InternalDeleteBatch(_ context.Context, _ string, handles []string) error {
	q.mu.Lock()
	q.deleted = append(q.deleted, append([]string(nil), handles...))
	q.mu.Unlock()
	return nil
}

func (q *scriptedQueue) receiveCount() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.receives
}

func (q *scriptedQueue) deleteCount() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.deleted)
}

type timedESMInvoker struct {
	mu    sync.Mutex
	times []time.Time
	fn    func(n int, ctx context.Context) ([]byte, error)
}

func (i *timedESMInvoker) InvokeInternal(ctx context.Context, _ string, _ []byte) ([]byte, error) {
	i.mu.Lock()
	n := len(i.times) + 1
	i.times = append(i.times, clock.Now())
	i.mu.Unlock()
	if i.fn != nil {
		return i.fn(n, ctx)
	}
	return []byte(`{"ok":true}`), nil
}

func (i *timedESMInvoker) snapshot() []time.Time {
	i.mu.Lock()
	defer i.mu.Unlock()
	return append([]time.Time(nil), i.times...)
}

func newVirtualESMProvider(t *testing.T, inv FunctionInvoker, q QueueInternalAPI, streams StreamStoreAPI) (*Provider, *store.MemoryResourceStore) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	rs := store.NewMemoryResourceStore()
	p := New(ctx, rs, inv, q, streams, slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(func() { cancel(); p.wg.Wait() })
	return p, rs
}

func persistEnabledSQS(t *testing.T, p *Provider, uuid string) EventSourceMapping {
	t.Helper()
	m := EventSourceMapping{
		UUID: uuid, FunctionName: "fn", FunctionArn: "arn:aws:lambda:us-east-1:000000000000:function:fn",
		EventSourceArn: "arn:aws:sqs:us-east-1:000000000000:q", State: ESMStateEnabled, Enabled: true,
		SourceType: ESMSourceSQS, BatchSize: 10, Cloud: "aws", Region: "us-east-1", AccountID: "000000000000",
	}
	m = p.restoreTransientFields(m)
	if err := p.persistESM(context.Background(), m); err != nil {
		t.Fatalf("persist mapping: %v", err)
	}
	return m
}

func TestVirtualESMSQSPollDeliveryRetryUsesSlotTime(t *testing.T) {
	a, c, _ := newVirtualESMClient(t, authority.Limits{AckTimeoutMs: 1000})
	inv := &timedESMInvoker{fn: func(n int, _ context.Context) ([]byte, error) {
		if n == 1 {
			return nil, errors.New("transient")
		}
		return []byte(`{"ok":true}`), nil
	}}
	q := &scriptedQueue{recv: func(n int) ([]InternalMessage, error) {
		if n <= 2 {
			return []InternalMessage{msg}, nil
		}
		return nil, nil
	}}
	p, _ := newVirtualESMProvider(t, inv, q, noStreams{})
	p.SetEffectBoundary(c.Boundary())
	if err := p.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatalf("SetVirtualTimerContext: %v", err)
	}
	startESMVirtualRun(t, c, p.HandleVirtualWake)
	m := persistEnabledSQS(t, p, "u-sqs-1")
	if err := p.startPollerForMappingContext(context.Background(), m); err != nil {
		t.Fatalf("start poller: %v", err)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 {
		t.Fatalf("pending timers = %d, want 1", len(pending))
	}
	if pending[0].OwnerID != esmTimerOwnerID || pending[0].Kind != esmTimerKind {
		t.Fatalf("timer owner/kind = %q/%q", pending[0].OwnerID, pending[0].Kind)
	}
	if !pending[0].DueTime.Time.Equal(esmVirtualBase) {
		t.Fatalf("initial poll due = %v, want %v", pending[0].DueTime.Time, esmVirtualBase)
	}

	res, aerr := a.ControlAdvance(esmVirtualBase.Add(2 * time.Second))
	if aerr != nil {
		t.Fatalf("advance: %v", aerr)
	}
	if res.Incomplete {
		t.Fatalf("advance incomplete: %+v", res)
	}
	times := inv.snapshot()
	if len(times) != 2 {
		t.Fatalf("invocations = %d, want 2: %v", len(times), times)
	}
	if !times[0].Equal(esmVirtualBase) || !times[1].Equal(esmVirtualBase.Add(time.Second)) {
		t.Fatalf("invocation slot times = %v, want [%v %v]", times, esmVirtualBase, esmVirtualBase.Add(time.Second))
	}
	if q.deleteCount() != 1 {
		t.Fatalf("delete batches = %d, want 1", q.deleteCount())
	}
	if q.receiveCount() < 3 {
		t.Fatalf("receives = %d, want >=3", q.receiveCount())
	}
	q.mu.Lock()
	for _, w := range q.waitSecs {
		if w != 0 {
			t.Fatalf("virtual SQS receive used waitTimeSec=%d, want 0", w)
		}
	}
	q.mu.Unlock()
	cur, err := p.loadESM(context.Background(), m.UUID)
	if err != nil {
		t.Fatal(err)
	}
	if cur.LastProcessingResult != "OK" || cur.State != ESMStateEnabled {
		t.Fatalf("mapping state=%s result=%q", cur.State, cur.LastProcessingResult)
	}
}

type fakeESMTimerClient struct {
	mu           sync.Mutex
	ackTimeoutMS int
	boundary     *virtualtime.EffectBoundary
	pending      map[string]virtualtime.Timer
	registers    []virtualtime.TimerRegisterRequest
	cancels      []string
	registerHook func(virtualtime.TimerRegisterRequest) error
	cancelHook   func(string) error
}

func newFakeESMTimerClient(b *virtualtime.EffectBoundary) *fakeESMTimerClient {
	return &fakeESMTimerClient{boundary: b, pending: make(map[string]virtualtime.Timer)}
}

func (f *fakeESMTimerClient) RegisterTimer(_ context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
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

func (f *fakeESMTimerClient) CancelTimer(_ context.Context, timerID string) (*virtualtime.TimerCancelResponse, error) {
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

func (f *fakeESMTimerClient) Boundary() *virtualtime.EffectBoundary { return f.boundary }

func (f *fakeESMTimerClient) EffectiveLimits() virtualtime.Limits {
	return virtualtime.Limits{AckTimeoutMS: f.ackTimeoutMS}
}

func (f *fakeESMTimerClient) PendingTimers() []virtualtime.Timer {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]virtualtime.Timer, 0, len(f.pending))
	for _, t := range f.pending {
		out = append(out, t)
	}
	return out
}

func (f *fakeESMTimerClient) registerCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.registers)
}

func (f *fakeESMTimerClient) firstPending() virtualtime.Timer {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, t := range f.pending {
		return t
	}
	return virtualtime.Timer{}
}

func (f *fakeESMTimerClient) pendingDue() []time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]time.Time, 0, len(f.pending))
	for _, t := range f.pending {
		out = append(out, t.DueTime.Time)
	}
	return out
}

func (f *fakeESMTimerClient) latestPending() virtualtime.Timer {
	f.mu.Lock()
	defer f.mu.Unlock()
	var best virtualtime.Timer
	for _, t := range f.pending {
		if best.TimerID == "" || t.DueTime.Time.After(best.DueTime.Time) {
			best = t
		}
	}
	return best
}

func esmBoundTracker(t *testing.T, slot string, at time.Time) (*virtualtime.VirtualTaskTracker, *virtualtime.EffectBoundary) {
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

func esmWakeTracked(t *testing.T, tr *virtualtime.VirtualTaskTracker, p *Provider, wake virtualtime.WakeEvent) virtualtime.WakeResult {
	t.Helper()
	var res virtualtime.WakeResult
	var err error
	trackErr := tr.TrackKind(context.Background(), virtualtime.TaskWake, "esm-wake", func(ctx context.Context) error {
		res, err = p.HandleVirtualWake(ctx, wake)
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

func TestVirtualESMDuplicateWakeIdempotent(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	inv := &timedESMInvoker{}
	q := &scriptedQueue{recv: func(int) ([]InternalMessage, error) { return []InternalMessage{msg}, nil }}
	p, _ := newVirtualESMProvider(t, inv, q, noStreams{})
	fake := newFakeESMTimerClient(nil)
	if err := p.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatalf("attach fake: %v", err)
	}
	m := persistEnabledSQS(t, p, "u-dup")
	if err := p.startPollerForMappingContext(context.Background(), m); err != nil {
		t.Fatalf("start poller: %v", err)
	}
	first := fake.firstPending()
	regs := fake.registerCount()
	tr, b := esmBoundTracker(t, "S1", base)
	p.SetEffectBoundary(b)
	wake := virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: first.TimerID, LeaseToken: first.LeaseToken,
		DueTime: first.DueTime, SlotTime: virtualtime.NewTimestamp(base),
	}
	res := esmWakeTracked(t, tr, p, wake)
	if res.Result != virtualtime.AckOK || len(res.CascadedTimerIDs) != 1 {
		t.Fatalf("wake result = %+v, want ok with cascade", res)
	}
	if len(inv.snapshot()) != 1 || q.deleteCount() != 1 {
		t.Fatalf("invocations=%d deletes=%d, want 1/1", len(inv.snapshot()), q.deleteCount())
	}
	regsAfter := fake.registerCount()
	resDup := esmWakeTracked(t, tr, p, wake)
	if resDup.Result != virtualtime.AckOK {
		t.Fatalf("duplicate result = %+v", resDup)
	}
	if len(inv.snapshot()) != 1 || q.deleteCount() != 1 {
		t.Fatalf("duplicate wake repeated side effects: invocations=%d deletes=%d", len(inv.snapshot()), q.deleteCount())
	}
	if fake.registerCount() != regsAfter || regsAfter != regs+1 {
		t.Fatalf("register counts regs=%d after=%d now=%d", regs, regsAfter, fake.registerCount())
	}
}

func TestVirtualESMOutageBackoffVirtualTimers(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	down := model.NewProviderError(model.CodePluginUnavailable, "down", 503)
	inv := &timedESMInvoker{}
	q := &scriptedQueue{recv: func(int) ([]InternalMessage, error) { return nil, down }}
	p, _ := newVirtualESMProvider(t, inv, q, noStreams{})
	fake := newFakeESMTimerClient(nil)
	if err := p.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatalf("attach fake: %v", err)
	}
	m := persistEnabledSQS(t, p, "u-outage")
	if err := p.startPollerForMappingContext(context.Background(), m); err != nil {
		t.Fatalf("start poller: %v", err)
	}
	tr, b := esmBoundTracker(t, "S1", base)
	p.SetEffectBoundary(b)
	wakeFor := func(slot time.Time, wakeID string) virtualtime.WakeResult {
		tm := fake.latestPending()
		wake := virtualtime.WakeEvent{
			WakeID: wakeID, SlotID: "S" + wakeID, TimerID: tm.TimerID, LeaseToken: tm.LeaseToken,
			DueTime: tm.DueTime, SlotTime: virtualtime.NewTimestamp(slot),
		}
		return esmWakeTracked(t, tr, p, wake)
	}
	res := wakeFor(base, "1")
	if res.Result != virtualtime.AckOK {
		t.Fatalf("first outage result = %+v", res)
	}
	if got := fake.latestPending().DueTime.Time; !got.Equal(base.Add(time.Second)) {
		t.Fatalf("first outage next due = %v, want %v", got, base.Add(time.Second))
	}
	// Advance the virtual clock to the scheduled backoff instants.
	clock.SetGlobalClock(clock.FixedClock{T: base.Add(time.Second)})
	res = wakeFor(base.Add(time.Second), "2")
	if res.Result != virtualtime.AckOK {
		t.Fatalf("second outage result = %+v", res)
	}
	if got := fake.latestPending().DueTime.Time; !got.Equal(base.Add(3 * time.Second)) {
		t.Fatalf("second outage next due = %v, want %v", got, base.Add(3*time.Second))
	}
	if len(inv.snapshot()) != 0 || q.deleteCount() != 0 {
		t.Fatalf("outage mutated delivery: inv=%d del=%d", len(inv.snapshot()), q.deleteCount())
	}
	cur, err := p.loadESM(context.Background(), m.UUID)
	if err != nil || cur.State != ESMStateEnabled {
		t.Fatalf("mapping during outage = %+v, %v", cur, err)
	}
}

func TestVirtualESMReconcileRestoresAndAdoptsPendingTimers(t *testing.T) {
	a, c, _ := newVirtualESMClient(t, authority.Limits{AckTimeoutMs: 1000})
	inv := &timedESMInvoker{}
	q := &scriptedQueue{recv: func(n int) ([]InternalMessage, error) {
		if n == 1 {
			return []InternalMessage{msg}, nil
		}
		return nil, nil
	}}
	rs := store.NewMemoryResourceStore()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p1 := New(ctx, rs, inv, q, noStreams{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(func() { p1.Shutdown(context.Background()) })
	p1.SetEffectBoundary(c.Boundary())
	if err := p1.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatalf("p1 attach: %v", err)
	}
	m1 := persistEnabledSQS(t, p1, "u-restore-1")
	if err := p1.startPollerForMappingContext(context.Background(), m1); err != nil {
		t.Fatalf("p1 start: %v", err)
	}
	// Second enabled mapping with no local timer/pending timer (restored row).
	m2 := persistEnabledSQS(t, p1, "u-restore-2")
	m2.EventSourceArn = "arn:aws:sqs:us-east-1:000000000000:q2"
	if err := p1.persistESM(context.Background(), m2); err != nil {
		t.Fatalf("persist m2: %v", err)
	}
	if got := len(c.PendingTimers()); got != 1 {
		t.Fatalf("p1 pending = %d, want 1", got)
	}

	// New provider after restore shares the resource store and authority.
	p2 := New(ctx, rs, inv, q, noStreams{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(func() { p2.Shutdown(context.Background()) })
	p2.SetEffectBoundary(c.Boundary())
	if err := p2.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatalf("p2 attach: %v", err)
	}
	// Reconcile adopts the existing pending timer and registers the missing one.
	if got := len(c.PendingTimers()); got != 2 {
		t.Fatalf("pending after reconcile = %d, want 2", got)
	}
	if err := p2.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("second reconcile: %v", err)
	}
	if got := len(c.PendingTimers()); got != 2 {
		t.Fatalf("idempotent reconcile pending = %d, want 2", got)
	}
	// OnRestore in virtual mode reconciles without starting wall pollers.
	if err := p2.OnRestore(context.Background()); err != nil {
		t.Fatalf("OnRestore: %v", err)
	}
	startESMVirtualRun(t, c, p2.HandleVirtualWake)
	res, aerr := a.ControlAdvance(esmVirtualBase.Add(time.Second))
	if aerr != nil {
		t.Fatalf("advance: %v", aerr)
	}
	if res.Incomplete {
		t.Fatalf("advance incomplete: %+v", res)
	}
	if len(inv.snapshot()) == 0 {
		t.Fatal("restored mapping did not poll/invoke")
	}
	if q.deleteCount() == 0 {
		t.Fatal("restored mapping did not delete processed message")
	}
}

func TestVirtualESMCRUDTimerSyncRollback(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	q := &scriptedQueue{}
	p, rs := newVirtualESMProvider(t, &timedESMInvoker{}, q, noStreams{})
	if err := rs.Create(context.Background(), "000000000000", "us-east-1", store.ResourceEntry{
		Type: "lambda_functions", ID: "fn", Data: []byte(`{}`),
	}); err != nil {
		t.Fatal(err)
	}
	fake := newFakeESMTimerClient(nil)
	fake.registerHook = func(virtualtime.TimerRegisterRequest) error { return errors.New("injected register failure") }
	if err := p.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatalf("attach fake: %v", err)
	}
	nr := esmRequest(map[string]any{
		"FunctionName": "fn", "EventSourceArn": "arn:aws:sqs:us-east-1:000000000000:q", "Enabled": true,
	})
	if _, err := p.CreateEventSourceMapping(context.Background(), nr); err == nil {
		t.Fatal("expected create timer registration failure")
	}
	entries, _ := rs.List(context.Background(), "", "", esmResourceType, "")
	if len(entries) != 0 {
		t.Fatalf("failed create left %d mappings persisted", len(entries))
	}
	if len(fake.PendingTimers()) != 0 {
		t.Fatalf("failed create left timers pending")
	}

	fake.registerHook = nil
	resp, err := p.CreateEventSourceMapping(context.Background(), nr)
	if err != nil {
		t.Fatalf("CreateEventSourceMapping: %v", err)
	}
	id, _ := resp.Data["UUID"].(string)
	if id == "" || len(fake.PendingTimers()) != 1 {
		t.Fatalf("created mapping id=%q pending=%d", id, len(fake.PendingTimers()))
	}
	// Disable cancels the poll timer.
	if _, err := p.handleUpdateESM(context.Background(), esmRequest(map[string]any{
		"_esm_uuid": id, "Enabled": false,
	})); err != nil {
		t.Fatalf("disable mapping: %v", err)
	}
	if len(fake.PendingTimers()) != 0 {
		t.Fatalf("disabled mapping still has pending timer")
	}
	// Re-enable registers a new timer, then delete cancel failure rolls back.
	if _, err := p.handleUpdateESM(context.Background(), esmRequest(map[string]any{
		"_esm_uuid": id, "Enabled": true,
	})); err != nil {
		t.Fatalf("enable mapping: %v", err)
	}
	if len(fake.PendingTimers()) != 1 {
		t.Fatalf("re-enabled mapping pending = %d, want 1", len(fake.PendingTimers()))
	}
	fake.cancelHook = func(string) error { return errors.New("injected cancel failure") }
	if _, err := p.DeleteEventSourceMapping(context.Background(), esmRequest(map[string]any{"_esm_uuid": id})); err == nil {
		t.Fatal("expected delete cancel failure")
	}
	if _, err := p.loadESM(context.Background(), id); err != nil {
		t.Fatalf("mapping lost after failed delete cancel: %v", err)
	}
	if len(fake.PendingTimers()) != 1 {
		t.Fatalf("pending timers changed after failed cancel: %d", len(fake.PendingTimers()))
	}
	fake.cancelHook = nil
	if _, err := p.DeleteEventSourceMapping(context.Background(), esmRequest(map[string]any{"_esm_uuid": id})); err != nil {
		t.Fatalf("delete mapping: %v", err)
	}
	if len(fake.PendingTimers()) != 0 {
		t.Fatalf("deleted mapping still has pending timer")
	}
}

func TestVirtualESMGuardPoisonAndNoBypass(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	inv := &timedESMInvoker{}
	q := &scriptedQueue{recv: func(int) ([]InternalMessage, error) { return []InternalMessage{msg}, nil }}
	p, _ := newVirtualESMProvider(t, inv, q, noStreams{})
	fake := newFakeESMTimerClient(nil)
	if err := p.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatalf("attach fake: %v", err)
	}
	m := persistEnabledSQS(t, p, "u-guard")
	if err := p.startPollerForMappingContext(context.Background(), m); err != nil {
		t.Fatalf("start poller: %v", err)
	}
	first := fake.firstPending()
	tr, b := esmBoundTracker(t, "S1", base)
	p.SetEffectBoundary(b)
	wake := virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: first.TimerID, LeaseToken: first.LeaseToken,
		DueTime: first.DueTime, SlotTime: virtualtime.NewTimestamp(base),
	}
	res, err := p.HandleVirtualWake(context.Background(), wake)
	if err != nil {
		t.Fatalf("HandleVirtualWake error: %v", err)
	}
	if res.Result != virtualtime.AckIncomplete {
		t.Fatalf("untracked wake result = %+v, want incomplete", res)
	}
	if !tr.Poisoned() {
		t.Fatal("untracked ESM wake did not poison slot tracker")
	}
	if len(inv.snapshot()) != 0 || q.receiveCount() != 0 || q.deleteCount() != 0 {
		t.Fatalf("untracked wake affected queue/invoker: inv=%d recv=%d del=%d", len(inv.snapshot()), q.receiveCount(), q.deleteCount())
	}
}

func TestVirtualESMBoundedPollReturnsIncomplete(t *testing.T) {
	a, c, _ := newVirtualESMClient(t, authority.Limits{AckTimeoutMs: 200})
	inv := &timedESMInvoker{}
	q := &scriptedQueue{recv: nil}
	q.recv = func(int) ([]InternalMessage, error) { return nil, nil }
	// Use a blocking queue implementation for the bounded poll check.
	blocking := &blockingQueue{queue: q}
	p, _ := newVirtualESMProvider(t, inv, blocking, noStreams{})
	p.SetEffectBoundary(c.Boundary())
	if err := p.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatalf("attach: %v", err)
	}
	startESMVirtualRun(t, c, p.HandleVirtualWake)
	m := persistEnabledSQS(t, p, "u-bound")
	if err := p.startPollerForMappingContext(context.Background(), m); err != nil {
		t.Fatalf("start: %v", err)
	}
	res, aerr := a.ControlAdvance(esmVirtualBase.Add(time.Second))
	if aerr == nil && (res == nil || !res.Incomplete) {
		t.Fatalf("blocking poll advance not incomplete: res=%+v err=%v", res, aerr)
	}
}

type blockingQueue struct {
	mu      sync.Mutex
	queue   *scriptedQueue
	entered chan struct{}
	once    sync.Once
}

func (b *blockingQueue) InternalReceive(ctx context.Context, _ string, _, _ int) ([]InternalMessage, error) {
	b.once.Do(func() {
		if b.entered != nil {
			close(b.entered)
		}
	})
	<-ctx.Done()
	return nil, ctx.Err()
}

func (b *blockingQueue) InternalDeleteBatch(ctx context.Context, arn string, handles []string) error {
	return b.queue.InternalDeleteBatch(ctx, arn, handles)
}

type scriptedStream struct {
	mu       sync.Mutex
	records  []streamstore.Record
	served   bool
	enabled  bool
	calls    int
	infoErr  error
	readErr  error
	sequence int
}

func (s *scriptedStream) GetStreamInfo(context.Context, string) (streamstore.StreamInfo, bool, error) {
	if s.infoErr != nil {
		return streamstore.StreamInfo{}, false, s.infoErr
	}
	return streamstore.StreamInfo{Enabled: s.enabled, TableName: "tbl"}, true, nil
}

func (s *scriptedStream) GetRecords(_ context.Context, _ string, after int) ([]streamstore.Record, int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.readErr != nil {
		return nil, after, s.readErr
	}
	if after >= s.sequence {
		return nil, after, nil
	}
	out := append([]streamstore.Record(nil), s.records...)
	return out, s.sequence, nil
}

func TestVirtualESMDynamoDBStreamsPollUsesSlotTimeAndCursor(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	inv := &timedESMInvoker{}
	streams := &scriptedStream{
		enabled:  true,
		sequence: 1,
		records:  []streamstore.Record{{SequenceNumber: 1, EventID: "e1", EventName: "INSERT"}},
	}
	p, _ := newVirtualESMProvider(t, inv, &scriptedQueue{recv: func(int) ([]InternalMessage, error) { return nil, nil }}, streams)
	fake := newFakeESMTimerClient(nil)
	if err := p.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatalf("attach fake: %v", err)
	}
	m := EventSourceMapping{
		UUID: "u-ddb", FunctionName: "fn", FunctionArn: "arn:aws:lambda:us-east-1:000000000000:function:fn",
		EventSourceArn: "arn:aws:dynamodb:us-east-1:000000000000:table/tbl/stream/2024", TableName: "tbl",
		State: ESMStateEnabled, Enabled: true, SourceType: ESMSourceDynamoDBStreams, BatchSize: 10,
		Cloud: "aws", Region: "us-east-1", AccountID: "000000000000",
	}
	m = p.restoreTransientFields(m)
	if err := p.persistESM(context.Background(), m); err != nil {
		t.Fatal(err)
	}
	if err := p.startPollerForMappingContext(context.Background(), m); err != nil {
		t.Fatal(err)
	}
	tr, b := esmBoundTracker(t, "S1", base)
	p.SetEffectBoundary(b)
	first := fake.firstPending()
	wake := virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: first.TimerID, LeaseToken: first.LeaseToken,
		DueTime: first.DueTime, SlotTime: virtualtime.NewTimestamp(base),
	}
	res := esmWakeTracked(t, tr, p, wake)
	if res.Result != virtualtime.AckOK || len(res.CascadedTimerIDs) != 1 {
		t.Fatalf("DDB wake result = %+v", res)
	}
	if len(inv.snapshot()) != 1 || !inv.snapshot()[0].Equal(base) {
		t.Fatalf("DDB invocations = %v, want one at %v", inv.snapshot(), base)
	}
	// Next poll at base+1s sees cursor already advanced and does not re-invoke.
	clock.SetGlobalClock(clock.FixedClock{T: base.Add(time.Second)})
	next := fake.latestPending()
	wake2 := virtualtime.WakeEvent{
		WakeID: "W2", SlotID: "S2", TimerID: next.TimerID, LeaseToken: next.LeaseToken,
		DueTime: next.DueTime, SlotTime: virtualtime.NewTimestamp(base.Add(time.Second)),
	}
	res2 := esmWakeTracked(t, tr, p, wake2)
	if res2.Result != virtualtime.AckOK {
		t.Fatalf("second DDB wake = %+v", res2)
	}
	if len(inv.snapshot()) != 1 {
		t.Fatalf("DDB poll re-invoked with unchanged cursor: %d", len(inv.snapshot()))
	}
}

func newESMRealFixture(t *testing.T, limits authority.Limits) (*authority.Authority, *virtualtime.Client, *esmTimerFaults, *Provider, *store.MemoryResourceStore, *timedESMInvoker, *scriptedQueue) {
	t.Helper()
	a, c, faults := newVirtualESMClient(t, limits)
	inv := &timedESMInvoker{}
	q := &scriptedQueue{recv: func(n int) ([]InternalMessage, error) {
		if n == 1 {
			return []InternalMessage{msg}, nil
		}
		return nil, nil
	}}
	p, rs := newVirtualESMProvider(t, inv, q, noStreams{})
	for _, fn := range []string{"fn", "fn2"} {
		if err := rs.Create(context.Background(), "000000000000", "us-east-1", store.ResourceEntry{
			Type: "lambda_functions", ID: fn, Data: []byte(`{}`),
		}); err != nil {
			t.Fatal(err)
		}
	}
	p.SetEffectBoundary(c.Boundary())
	if err := p.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatalf("SetVirtualTimerContext: %v", err)
	}
	return a, c, faults, p, rs, inv, q
}

func createESMMappingVirtual(t *testing.T, p *Provider) string {
	t.Helper()
	resp, err := p.CreateEventSourceMapping(context.Background(), esmRequest(map[string]any{
		"FunctionName": "fn", "EventSourceArn": "arn:aws:sqs:us-east-1:000000000000:q", "Enabled": true,
	}))
	if err != nil {
		t.Fatalf("CreateEventSourceMapping: %v", err)
	}
	id, _ := resp.Data["UUID"].(string)
	if id == "" {
		t.Fatal("missing UUID")
	}
	return id
}

func TestRealAuthorityESMFunctionUpdateKeepsPollTimerAndFires(t *testing.T) {
	a, c, _, p, _, inv, q := newESMRealFixture(t, authority.Limits{AckTimeoutMs: 1000})
	id := createESMMappingVirtual(t, p)
	if got := len(c.PendingTimers()); got != 1 {
		t.Fatalf("pending after create = %d, want 1", got)
	}
	if _, err := p.handleUpdateESM(context.Background(), esmRequest(map[string]any{
		"_esm_uuid": id, "FunctionName": "fn2",
	})); err != nil {
		t.Fatalf("function update: %v", err)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || pending[0].State != "pending" {
		t.Fatalf("pending after function update = %+v, want one pending timer", pending)
	}
	cur, err := p.loadESM(context.Background(), id)
	if err != nil || cur.FunctionName != "fn2" || cur.State != ESMStateEnabled {
		t.Fatalf("mapping after update = %+v, %v", cur, err)
	}
	startESMVirtualRun(t, c, p.HandleVirtualWake)
	res, aerr := a.ControlAdvance(esmVirtualBase.Add(time.Second))
	if aerr != nil || (res != nil && res.Incomplete) {
		t.Fatalf("advance: res=%+v err=%v", res, aerr)
	}
	if len(inv.snapshot()) != 1 || q.deleteCount() != 1 {
		t.Fatalf("updated mapping did not poll/fire: inv=%d del=%d", len(inv.snapshot()), q.deleteCount())
	}
}

func TestRealAuthorityESMFunctionUpdateRollbackRestoresTimer(t *testing.T) {
	a, c, faults, p, _, inv, q := newESMRealFixture(t, authority.Limits{AckTimeoutMs: 1000})
	id := createESMMappingVirtual(t, p)
	faults.mu.Lock()
	faults.failRegisters = 1
	faults.mu.Unlock()
	if _, err := p.handleUpdateESM(context.Background(), esmRequest(map[string]any{
		"_esm_uuid": id, "FunctionName": "fn2",
	})); err == nil {
		t.Fatal("expected function update rollback error")
	}
	cur, err := p.loadESM(context.Background(), id)
	if err != nil || cur.FunctionName != "fn" || cur.State != ESMStateEnabled || !cur.Enabled {
		t.Fatalf("mapping after failed update = %+v, %v", cur, err)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || pending[0].State != "pending" {
		t.Fatalf("pending after rollback = %+v, want one pending timer", pending)
	}
	startESMVirtualRun(t, c, p.HandleVirtualWake)
	res, aerr := a.ControlAdvance(esmVirtualBase.Add(time.Second))
	if aerr != nil || (res != nil && res.Incomplete) {
		t.Fatalf("advance after rollback: res=%+v err=%v", res, aerr)
	}
	if len(inv.snapshot()) != 1 || q.deleteCount() != 1 {
		t.Fatalf("restored mapping did not poll/fire: inv=%d del=%d", len(inv.snapshot()), q.deleteCount())
	}
}

func TestRealAuthorityESMDisableEnableSameCommittedInstant(t *testing.T) {
	a, c, _, p, _, inv, q := newESMRealFixture(t, authority.Limits{AckTimeoutMs: 1000})
	id := createESMMappingVirtual(t, p)
	if got := len(c.PendingTimers()); got != 1 {
		t.Fatalf("pending after create = %d, want 1", got)
	}
	if _, err := p.handleUpdateESM(context.Background(), esmRequest(map[string]any{
		"_esm_uuid": id, "Enabled": false,
	})); err != nil {
		t.Fatalf("disable: %v", err)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending after disable = %d, want 0", got)
	}
	if _, err := p.handleUpdateESM(context.Background(), esmRequest(map[string]any{
		"_esm_uuid": id, "Enabled": true,
	})); err != nil {
		t.Fatalf("re-enable at same instant: %v", err)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || pending[0].State != "pending" {
		t.Fatalf("pending after re-enable = %+v, want one pending timer", pending)
	}
	startESMVirtualRun(t, c, p.HandleVirtualWake)
	res, aerr := a.ControlAdvance(esmVirtualBase.Add(time.Second))
	if aerr != nil || (res != nil && res.Incomplete) {
		t.Fatalf("advance after re-enable: res=%+v err=%v", res, aerr)
	}
	if len(inv.snapshot()) != 1 || q.deleteCount() != 1 {
		t.Fatalf("re-enabled mapping did not poll/fire: inv=%d del=%d", len(inv.snapshot()), q.deleteCount())
	}
}

func TestVirtualESMDetachCompensationErrorPropagates(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	q := &scriptedQueue{recv: func(int) ([]InternalMessage, error) { return nil, nil }}
	p, _ := newVirtualESMProvider(t, &timedESMInvoker{}, q, noStreams{})
	fake := newFakeESMTimerClient(nil)
	if err := p.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatal(err)
	}
	m1 := persistEnabledSQS(t, p, "u-c1")
	m2 := persistEnabledSQS(t, p, "u-c2")
	m2.EventSourceArn = "arn:aws:sqs:us-east-1:000000000000:q2"
	if err := p.persistESM(context.Background(), m2); err != nil {
		t.Fatal(err)
	}
	if err := p.startPollerForMappingContext(context.Background(), m1); err != nil {
		t.Fatal(err)
	}
	if err := p.startPollerForMappingContext(context.Background(), m2); err != nil {
		t.Fatal(err)
	}
	cancelCalls := 0
	fake.cancelHook = func(string) error {
		cancelCalls++
		if cancelCalls == 2 {
			return errors.New("cancel fail")
		}
		return nil
	}
	fake.registerHook = func(virtualtime.TimerRegisterRequest) error { return errors.New("restore fail") }
	err := p.setVirtualTimerClientContext(context.Background(), nil)
	if err == nil || !strings.Contains(err.Error(), "compensation failed") {
		t.Fatalf("compensation error not propagated: %v", err)
	}
}

type ignoreCtxESMQueue struct {
	release chan struct{}
}

func (q *ignoreCtxESMQueue) InternalReceive(context.Context, string, int, int) ([]InternalMessage, error) {
	<-q.release
	return nil, nil
}

func (q *ignoreCtxESMQueue) InternalDeleteBatch(context.Context, string, []string) error { return nil }

type ignoreCtxESMInvoker struct {
	release chan struct{}
}

func (i *ignoreCtxESMInvoker) InvokeInternal(context.Context, string, []byte) ([]byte, error) {
	<-i.release
	return []byte(`{"ok":true}`), nil
}

func waitESMTrackerQuiescent(t *testing.T, tr *virtualtime.VirtualTaskTracker, b *virtualtime.EffectBoundary) {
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

func TestVirtualESMIgnoreContextBlockingQueueIncompleteAndTracked(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	release := make(chan struct{})
	p, _ := newVirtualESMProvider(t, &timedESMInvoker{}, &ignoreCtxESMQueue{release: release}, noStreams{})
	fake := newFakeESMTimerClient(nil)
	fake.ackTimeoutMS = 300
	if err := p.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatal(err)
	}
	m := persistEnabledSQS(t, p, "u-block-q")
	if err := p.startPollerForMappingContext(context.Background(), m); err != nil {
		t.Fatal(err)
	}
	first := fake.firstPending()
	tr, b := esmBoundTracker(t, "S1", base)
	p.SetEffectBoundary(b)
	wake := virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: first.TimerID, LeaseToken: first.LeaseToken,
		DueTime: first.DueTime, SlotTime: virtualtime.NewTimestamp(base),
	}
	start := time.Now()
	res := esmWakeTracked(t, tr, p, wake)
	elapsed := time.Since(start)
	if res.Result != virtualtime.AckIncomplete || res.Error == nil || res.Error.Code != string(virtualtime.CodeIncomplete) {
		t.Fatalf("blocking queue result = %+v, want incomplete", res)
	}
	if elapsed >= 300*time.Millisecond {
		t.Fatalf("blocking queue returned after %v; want < 300ms", elapsed)
	}
	if tr.Pending() == 0 || b.Quiescent() {
		t.Fatalf("queue obligation not pending: pending=%d quiescent=%v", tr.Pending(), b.Quiescent())
	}
	close(release)
	waitESMTrackerQuiescent(t, tr, b)
}

func TestVirtualESMIgnoreContextBlockingInvokeIncompleteAndTracked(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	release := make(chan struct{})
	q := &scriptedQueue{recv: func(int) ([]InternalMessage, error) { return []InternalMessage{msg}, nil }}
	p, _ := newVirtualESMProvider(t, &ignoreCtxESMInvoker{release: release}, q, noStreams{})
	fake := newFakeESMTimerClient(nil)
	fake.ackTimeoutMS = 300
	if err := p.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatal(err)
	}
	m := persistEnabledSQS(t, p, "u-block-inv")
	if err := p.startPollerForMappingContext(context.Background(), m); err != nil {
		t.Fatal(err)
	}
	first := fake.firstPending()
	tr, b := esmBoundTracker(t, "S1", base)
	p.SetEffectBoundary(b)
	wake := virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: first.TimerID, LeaseToken: first.LeaseToken,
		DueTime: first.DueTime, SlotTime: virtualtime.NewTimestamp(base),
	}
	start := time.Now()
	res := esmWakeTracked(t, tr, p, wake)
	elapsed := time.Since(start)
	if res.Result != virtualtime.AckIncomplete || res.Error == nil || res.Error.Code != string(virtualtime.CodeIncomplete) {
		t.Fatalf("blocking invoke result = %+v, want incomplete", res)
	}
	if elapsed >= 300*time.Millisecond {
		t.Fatalf("blocking invoke returned after %v; want < 300ms", elapsed)
	}
	if tr.Pending() == 0 || b.Quiescent() {
		t.Fatalf("invoke obligation not pending: pending=%d quiescent=%v", tr.Pending(), b.Quiescent())
	}
	close(release)
	waitESMTrackerQuiescent(t, tr, b)
}

func TestVirtualESMResetVirtualStateClearsAndSurfacesCancelFailure(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	inv := &timedESMInvoker{}
	q := &scriptedQueue{recv: func(int) ([]InternalMessage, error) { return nil, nil }}
	p, _ := newVirtualESMProvider(t, inv, q, noStreams{})
	fake := newFakeESMTimerClient(nil)
	if err := p.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatalf("attach fake: %v", err)
	}
	m := persistEnabledSQS(t, p, "u-reset")
	if err := p.startPollerForMappingContext(context.Background(), m); err != nil {
		t.Fatalf("start poller: %v", err)
	}
	old := fake.firstPending()
	fake.mu.Lock()
	fake.cancelHook = func(string) error { return errors.New("injected cancel failure") }
	fake.mu.Unlock()
	if err := p.ResetVirtualState(context.Background()); err == nil {
		t.Fatal("ResetVirtualState succeeded despite cancel failure")
	}
	if len(fake.PendingTimers()) != 1 {
		t.Fatalf("pending after failed reset = %d, want 1", len(fake.PendingTimers()))
	}
	fake.mu.Lock()
	fake.cancelHook = nil
	fake.mu.Unlock()
	if err := p.ResetVirtualState(context.Background()); err != nil {
		t.Fatalf("ResetVirtualState retry: %v", err)
	}
	if len(fake.PendingTimers()) != 0 {
		t.Fatalf("pending after reset = %d, want 0", len(fake.PendingTimers()))
	}
	if err := p.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("reconcile after reset: %v", err)
	}
	pending := fake.PendingTimers()
	if len(pending) != 1 {
		t.Fatalf("pending after reconcile = %d, want 1", len(pending))
	}
	if pending[0].IdempotencyKey == old.IdempotencyKey {
		t.Fatalf("post-reset timer reused canceled idempotency key %q", pending[0].IdempotencyKey)
	}
}
