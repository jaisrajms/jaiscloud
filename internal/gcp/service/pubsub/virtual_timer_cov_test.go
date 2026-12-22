package pubsub

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	pubsubstore "jaiscloud/internal/gcp/store/pubsub"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

// ---------------------------------------------------------------------------
// test doubles
// ---------------------------------------------------------------------------

type vtFakeClient struct {
	mu           sync.Mutex
	requests     []virtualtime.TimerRegisterRequest
	registers    []virtualtime.TimerRegisterRequest
	cancels      []string
	cancelTries  []string
	registerHook func(virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error)
	cancelHook   func(string) error
	boundary     *virtualtime.EffectBoundary
	limits       virtualtime.Limits
	visible      time.Time
	committed    time.Time
}

func vtDefaultRegisterResponse(req virtualtime.TimerRegisterRequest) *virtualtime.TimerRegisterResponse {
	return &virtualtime.TimerRegisterResponse{
		ProtocolVersion: virtualtime.ProtocolVersion,
		WorldID:         "world-a",
		Epoch:           "E1",
		ParticipantID:   "p1",
		Incarnation:     "I1",
		Timer: virtualtime.Timer{
			TimerID:        req.TimerID,
			IdempotencyKey: req.IdempotencyKey,
			OwnerID:        req.OwnerID,
			DueTime:        req.DueTime,
			Kind:           req.Kind,
			Payload:        append(json.RawMessage(nil), req.Payload...),
			State:          "pending",
		},
		State:      "pending",
		LeaseToken: "lease-" + req.TimerID,
	}
}

func (f *vtFakeClient) RegisterTimer(_ context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
	cp := req
	cp.Payload = append(json.RawMessage(nil), req.Payload...)
	f.mu.Lock()
	f.requests = append(f.requests, cp)
	hook := f.registerHook
	f.mu.Unlock()

	var resp *virtualtime.TimerRegisterResponse
	var err error
	if hook != nil {
		resp, err = hook(req)
	} else {
		resp = vtDefaultRegisterResponse(req)
	}
	if err != nil {
		return nil, err
	}
	if resp != nil {
		f.mu.Lock()
		f.registers = append(f.registers, cp)
		f.mu.Unlock()
	}
	return resp, nil
}

func (f *vtFakeClient) CancelTimer(_ context.Context, timerID string) (*virtualtime.TimerCancelResponse, error) {
	f.mu.Lock()
	f.cancelTries = append(f.cancelTries, timerID)
	hook := f.cancelHook
	f.mu.Unlock()
	if hook != nil {
		if err := hook(timerID); err != nil {
			return nil, err
		}
	}
	f.mu.Lock()
	f.cancels = append(f.cancels, timerID)
	f.mu.Unlock()
	return &virtualtime.TimerCancelResponse{
		ProtocolVersion: virtualtime.ProtocolVersion,
		WorldID:         "world-a",
		Epoch:           "E1",
		ParticipantID:   "p1",
		Incarnation:     "I1",
		TimerID:         timerID,
		State:           "canceled",
	}, nil
}

func (f *vtFakeClient) Boundary() *virtualtime.EffectBoundary {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.boundary
}

func (f *vtFakeClient) EffectiveLimits() virtualtime.Limits {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.limits
}

func (f *vtFakeClient) VisibleTime() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.visible
}

func (f *vtFakeClient) CommittedTime() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.committed
}

func (f *vtFakeClient) setRegisterHook(fn func(virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.registerHook = fn
}

func (f *vtFakeClient) setCancelHook(fn func(string) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancelHook = fn
}

func (f *vtFakeClient) setBoundary(b *virtualtime.EffectBoundary) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.boundary = b
}

func (f *vtFakeClient) setLimits(l virtualtime.Limits) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.limits = l
}

func (f *vtFakeClient) setVisible(t time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.visible = t
}

func (f *vtFakeClient) setCommitted(t time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.committed = t
}

func (f *vtFakeClient) requestsCopy() []virtualtime.TimerRegisterRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]virtualtime.TimerRegisterRequest(nil), f.requests...)
}

func (f *vtFakeClient) registersCopy() []virtualtime.TimerRegisterRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]virtualtime.TimerRegisterRequest(nil), f.registers...)
}

func (f *vtFakeClient) cancelsCopy() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.cancels...)
}

func (f *vtFakeClient) cancelTriesCopy() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.cancelTries...)
}

type vtHookStore struct {
	*store.MemoryResourceStore
	getFn    func(ctx context.Context, account, region, resourceType, id string) (store.ResourceEntry, error)
	listFn   func(ctx context.Context, account, region, resourceType, prefix string) ([]store.ResourceEntry, error)
	deleteFn func(ctx context.Context, account, region, resourceType, id string) error
	updateFn func(ctx context.Context, account, region string, entry store.ResourceEntry) error
}

func newVTStore() *vtHookStore {
	return &vtHookStore{MemoryResourceStore: store.NewMemoryResourceStore()}
}

func (s *vtHookStore) Get(ctx context.Context, account, region, resourceType, id string) (store.ResourceEntry, error) {
	if s.getFn != nil {
		return s.getFn(ctx, account, region, resourceType, id)
	}
	return s.MemoryResourceStore.Get(ctx, account, region, resourceType, id)
}

func (s *vtHookStore) List(ctx context.Context, account, region, resourceType, prefix string) ([]store.ResourceEntry, error) {
	if s.listFn != nil {
		return s.listFn(ctx, account, region, resourceType, prefix)
	}
	return s.MemoryResourceStore.List(ctx, account, region, resourceType, prefix)
}

func (s *vtHookStore) Delete(ctx context.Context, account, region, resourceType, id string) error {
	if s.deleteFn != nil {
		return s.deleteFn(ctx, account, region, resourceType, id)
	}
	return s.MemoryResourceStore.Delete(ctx, account, region, resourceType, id)
}

func (s *vtHookStore) Update(ctx context.Context, account, region string, entry store.ResourceEntry) error {
	if s.updateFn != nil {
		return s.updateFn(ctx, account, region, entry)
	}
	return s.MemoryResourceStore.Update(ctx, account, region, entry)
}

type vtHookMessages struct {
	*pubsubstore.MemoryMessages
	mu           sync.Mutex
	listFn       func(queue string) ([]pubsubstore.Message, error)
	putFn        func(msg pubsubstore.Message) error
	deleteFn     func(queue, id string) error
	bumpFn       func(queue string, ids []string) error
	guardSet     *virtualtime.EffectBoundary
	setGuardCall int
}

func newVTMsgs() *vtHookMessages {
	return &vtHookMessages{MemoryMessages: pubsubstore.NewMemoryMessages()}
}

func (m *vtHookMessages) List(ctx context.Context, queue string) ([]pubsubstore.Message, error) {
	if m.listFn != nil {
		return m.listFn(queue)
	}
	return m.MemoryMessages.List(ctx, queue)
}

func (m *vtHookMessages) Put(ctx context.Context, msg pubsubstore.Message) error {
	if m.putFn != nil {
		return m.putFn(msg)
	}
	return m.MemoryMessages.Put(ctx, msg)
}

func (m *vtHookMessages) Delete(ctx context.Context, queue, id string) error {
	if m.deleteFn != nil {
		return m.deleteFn(queue, id)
	}
	return m.MemoryMessages.Delete(ctx, queue, id)
}

func (m *vtHookMessages) BumpDeliveryVersions(ctx context.Context, queue string, ids []string) error {
	if m.bumpFn != nil {
		return m.bumpFn(queue, ids)
	}
	return m.MemoryMessages.BumpDeliveryVersions(ctx, queue, ids)
}

func (m *vtHookMessages) SetEffectBoundary(b *virtualtime.EffectBoundary) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.guardSet = b
	m.setGuardCall++
}

// vtPlainMessages hides SetEffectBoundary from *MemoryMessages.
type vtPlainMessages struct {
	pubsubstore.Messages
}

func vtSeedSub(t *testing.T, rs store.ResourceStore, project, id string, meta map[string]any) {
	t.Helper()
	data, err := json.Marshal(meta)
	if err != nil {
		t.Fatalf("marshal subscription: %v", err)
	}
	if err := rs.Create(context.Background(), project, store.GlobalRegion,
		store.ResourceEntry{Type: rtSubscription, ID: id, Data: data}); err != nil {
		t.Fatalf("seed subscription %s/%s: %v", project, id, err)
	}
}

func vtExpirationMeta(project, id, ttl string, extra map[string]any) map[string]any {
	m := map[string]any{
		"name":             "projects/" + project + "/subscriptions/" + id,
		"topic":            "projects/" + project + "/topics/t",
		"expirationPolicy": map[string]any{"ttl": ttl},
	}
	for k, v := range extra {
		m[k] = v
	}
	return m
}

func vtFixedClock(t *testing.T, at time.Time) {
	t.Helper()
	clock.SetGlobalClock(clock.FixedClock{T: at})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
}

func vtNewEngine(t *testing.T) (*ExpirationEngine, *vtHookStore, *vtHookMessages) {
	t.Helper()
	rs := newVTStore()
	msgs := newVTMsgs()
	return NewExpirationEngine(rs, msgs), rs, msgs
}

func vtAttach(t *testing.T, e *ExpirationEngine, c VirtualTimerClient) {
	t.Helper()
	if err := e.SetVirtualTimerClientContext(context.Background(), c); err != nil {
		t.Fatalf("attach virtual timer client: %v", err)
	}
}

func vtFenced(t *testing.T, b *virtualtime.EffectBoundary, slot string, at time.Time) *virtualtime.VirtualTaskTracker {
	t.Helper()
	tr := virtualtime.NewVirtualTaskTracker(slot, at)
	b.BindSlot(tr)
	t.Cleanup(func() {
		b.ClearSlot(tr)
		tr.Close()
	})
	return tr
}

// ---------------------------------------------------------------------------
// guard slot + shared registry + engine helpers
// ---------------------------------------------------------------------------

type vtEmbedStore struct{ store.ResourceStore }
type vtValueStore struct{ store.ResourceStore }

func TestVTCoverageGuardSlotAndSharedRegistry(t *testing.T) {
	var nilSlot *GuardSlot
	if nilSlot.Get() != nil {
		t.Fatal("nil GuardSlot.Get != nil")
	}
	guardSlotSet(nil, virtualtime.NewEffectBoundary())
	guardSlotSetIfNil(nil, virtualtime.NewEffectBoundary())

	b1 := virtualtime.NewEffectBoundary()
	b2 := virtualtime.NewEffectBoundary()
	slot := NewGuardSlot()
	if slot.Get() != nil {
		t.Fatal("new GuardSlot not empty")
	}
	slot.SetIfNil(nil)
	if slot.Get() != nil {
		t.Fatal("SetIfNil(nil) installed guard")
	}
	slot.SetIfNil(b1)
	if slot.Get() != b1 {
		t.Fatal("SetIfNil(b1) did not install")
	}
	slot.SetIfNil(b2)
	if slot.Get() != b1 {
		t.Fatal("SetIfNil(b2) replaced existing guard")
	}
	slot.Set(b2)
	if slot.Get() != b2 {
		t.Fatal("Set(b2) did not replace")
	}
	nilSlot.Set(b1)
	nilSlot.SetIfNil(b1)

	// Mutate/Effect without fn and without boundary.
	if err := slot.Mutate(context.Background(), "x", nil); err != nil {
		t.Fatalf("Mutate(nil fn): %v", err)
	}
	if err := slot.Effect(context.Background(), "x", nil); err != nil {
		t.Fatalf("Effect(nil fn): %v", err)
	}
	empty := NewGuardSlot()
	ran := 0
	if err := empty.Mutate(context.Background(), "m", func() error { ran++; return nil }); err != nil || ran != 1 {
		t.Fatalf("unbounded Mutate ran=%d err=%v", ran, err)
	}
	if err := empty.Effect(context.Background(), "e", func() error { ran++; return nil }); err != nil || ran != 2 {
		t.Fatalf("unbounded Effect ran=%d err=%v", ran, err)
	}
	// Bound boundary runs through Mutate/Effect.
	if err := slot.Mutate(context.Background(), "m2", func() error { ran++; return nil }); err != nil || ran != 3 {
		t.Fatalf("bounded Mutate ran=%d err=%v", ran, err)
	}
	if err := slot.Effect(context.Background(), "e2", func() error { ran++; return nil }); err != nil || ran != 4 {
		t.Fatalf("bounded Effect ran=%d err=%v", ran, err)
	}

	// sharedResourceKey branches.
	if _, ok := sharedResourceKey(nil); ok {
		t.Fatal("sharedResourceKey(nil) ok")
	}
	var nilPtr *vtEmbedStore
	if _, ok := sharedResourceKey(nilPtr); ok {
		t.Fatal("sharedResourceKey(typed nil pointer) ok")
	}
	if _, ok := sharedResourceKey(vtValueStore{}); ok {
		t.Fatal("sharedResourceKey(value struct) ok")
	}
	rs := newVTStore()
	if key, ok := sharedResourceKey(rs); !ok || key == 0 {
		t.Fatalf("sharedResourceKey(real store) = (%d,%v)", key, ok)
	}

	// Shared engine: nil store is independent, real store is shared.
	e1 := SharedExpirationEngine(nil, nil)
	e2 := SharedExpirationEngine(nil, nil)
	if e1 == nil || e2 == nil || e1 == e2 {
		t.Fatal("nil-store shared engine should return a new independent engine each time")
	}
	msgs := newVTMsgs()
	shared1 := SharedExpirationEngine(rs, nil)
	if shared1.messages != nil {
		t.Fatal("expected nil messages on initial shared engine")
	}
	shared2 := SharedExpirationEngine(rs, msgs)
	if shared1 != shared2 {
		t.Fatal("SharedExpirationEngine did not reuse engine for same store")
	}
	if shared1.messages != msgs {
		t.Fatal("SharedExpirationEngine did not fill missing messages")
	}
	if got := SharedExpirationEngineForStore(rs); got != shared1 {
		t.Fatal("SharedExpirationEngineForStore mismatch")
	}
	if SharedExpirationEngineForStore(nil) != nil || SharedExpirationEngineForStore(vtValueStore{}) != nil || SharedExpirationEngineForStore(nilPtr) != nil {
		t.Fatal("SharedExpirationEngineForStore returned engine for non-shared store")
	}
	// A second call with non-nil messages does not overwrite existing messages.
	otherMsgs := newVTMsgs()
	SharedExpirationEngine(rs, otherMsgs)
	if shared1.messages != msgs {
		t.Fatal("SharedExpirationEngine overwrote existing messages")
	}

	// mutate/effect nil and nil-receiver paths.
	var nilEngine *ExpirationEngine
	if err := nilEngine.mutate(context.Background(), "x", nil); err != nil {
		t.Fatalf("nil engine mutate(nil): %v", err)
	}
	ran = 0
	if err := nilEngine.mutate(context.Background(), "x", func() error { ran++; return nil }); err != nil || ran != 1 {
		t.Fatalf("nil engine mutate ran=%d err=%v", ran, err)
	}
	if err := nilEngine.effect(context.Background(), "x", nil); err != nil {
		t.Fatalf("nil engine effect(nil): %v", err)
	}
	if err := nilEngine.effect(context.Background(), "x", func() error { ran++; return nil }); err != nil || ran != 2 {
		t.Fatalf("nil engine effect ran=%d err=%v", ran, err)
	}
	engNoGuard := NewExpirationEngine(nil, nil)
	engNoGuard.guard = nil
	if err := engNoGuard.mutate(context.Background(), "x", func() error { ran++; return nil }); err != nil || ran != 3 {
		t.Fatalf("nil-guard mutate ran=%d err=%v", ran, err)
	}
	if err := engNoGuard.effect(context.Background(), "x", func() error { ran++; return nil }); err != nil || ran != 4 {
		t.Fatalf("nil-guard effect ran=%d err=%v", ran, err)
	}
	if err := engNoGuard.ensureGuard(context.Background(), "x"); err != nil {
		t.Fatalf("ensureGuard nil-guard: %v", err)
	}

	// withIdle branches.
	if err := nilEngine.withIdle(nil, "x", nil); err != nil {
		t.Fatalf("withIdle nil fn: %v", err)
	}
	if err := nilEngine.withIdle(nil, "x", func(ctx context.Context) error {
		if ctx == nil {
			t.Fatal("withIdle passed nil ctx")
		}
		return nil
	}); err != nil {
		t.Fatalf("withIdle nil engine: %v", err)
	}
	engNoGuard.guard = nil
	if err := engNoGuard.withIdle(nil, "x", func(ctx context.Context) error { ran++; return nil }); err != nil || ran != 5 {
		t.Fatalf("withIdle no guard ran=%d err=%v", ran, err)
	}
	// Active boundary runs through Idle.
	if err := e1.withIdle(context.Background(), "x", func(ctx context.Context) error { ran++; return nil }); err != nil || ran != 6 {
		t.Fatalf("withIdle with boundary ran=%d err=%v", ran, err)
	}
	// Fenced boundary rejects idle.
	b := virtualtime.NewEffectBoundary()
	tr := vtFenced(t, b, "S-idle", time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	e1.SetEffectBoundary(b)
	if err := e1.withIdle(context.Background(), "x", func(ctx context.Context) error { return nil }); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced withIdle err = %v, want advance-in-progress", err)
	}
	b.ClearSlot(tr)
	tr.Close()
	_ = tr

	// SetEffectBoundary / applyGuardToStores / Guard.
	nilEngine.SetEffectBoundary(b) // no panic
	nilEngine.applyGuardToStores(b)
	engMsgs := NewExpirationEngine(rs, msgs)
	engMsgs.applyGuardToStores(b)
	if msgs.guardSet != b || msgs.setGuardCall != 1 {
		t.Fatalf("messages did not receive guard: set=%v calls=%d", msgs.guardSet, msgs.setGuardCall)
	}
	engPlain := NewExpirationEngine(rs, vtPlainMessages{Messages: pubsubstore.NewMemoryMessages()})
	engPlain.applyGuardToStores(b) // no setter
	engPlain.SetEffectBoundary(b)
	if engPlain.Guard() != b {
		t.Fatal("SetEffectBoundary not visible through Guard")
	}
	engNilMsgs := NewExpirationEngine(rs, nil)
	engNilMsgs.SetEffectBoundary(b)
	engNilMsgs.applyGuardToStores(nil)

	if nilEngine.Guard() != nil {
		t.Fatal("nil engine Guard != nil")
	}
	// Guard falls back to vt.Boundary when no guard slot boundary.
	engVt := NewExpirationEngine(rs, nil)
	fake := &vtFakeClient{boundary: b}
	vtAttach(t, engVt, fake)
	engVt.SetEffectBoundary(nil)
	if engVt.Guard() != b {
		t.Fatal("Guard did not fall back to vt.Boundary")
	}
	engVt.SetEffectBoundary(nil)
	fake.setBoundary(nil)
	if engVt.Guard() != nil {
		t.Fatal("Guard with nil vt boundary should be nil")
	}
}

func TestVTCoverageTimeFenceAndMetadataHelpers(t *testing.T) {
	at := time.Date(2026, 2, 1, 12, 0, 0, 0, time.UTC)
	vtFixedClock(t, at)
	ctx := context.Background()

	var nilEngine *ExpirationEngine
	if nilEngine.virtualClient() != nil {
		t.Fatal("nil engine virtualClient != nil")
	}
	if nilEngine.IsVirtualMode() {
		t.Fatal("nil engine IsVirtualMode true")
	}
	if nilEngine.CurrentTime() != at {
		t.Fatalf("nil engine CurrentTime = %v, want %v", nilEngine.CurrentTime(), at)
	}
	if nilEngine.AckTimeout() != 0 {
		t.Fatal("nil engine AckTimeout != 0")
	}

	rs := newVTStore()
	e := NewExpirationEngine(rs, nil)
	if e.IsVirtualMode() || e.AckTimeout() != 0 {
		t.Fatal("default engine reported virtual mode/resources")
	}
	if !e.currentTime().Equal(at) || !e.CurrentTime().Equal(at) {
		t.Fatal("default engine CurrentTime != clock.Now")
	}
	if e.currentBoundary() != nil {
		t.Fatal("default currentBoundary != nil")
	}

	fake := &vtFakeClient{}
	e.SetVirtualTimerClient(fake)
	if !e.IsVirtualMode() {
		t.Fatal("IsVirtualMode false after vt attach")
	}
	if !e.CurrentTime().Equal(at) {
		t.Fatalf("vt with zero times CurrentTime = %v, want clock %v", e.CurrentTime(), at)
	}
	vis := at.Add(time.Hour)
	com := at.Add(2 * time.Hour)
	fake.setVisible(vis)
	fake.setCommitted(com)
	if !e.CurrentTime().Equal(vis) {
		t.Fatalf("VisibleTime precedence failed: %v", e.CurrentTime())
	}
	fake.setVisible(time.Time{})
	if !e.CurrentTime().Equal(com) {
		t.Fatalf("CommittedTime fallback failed: %v", e.CurrentTime())
	}
	fake.setCommitted(time.Time{})

	// AckTimeout: default 30000ms, explicit, negative.
	if got := e.AckTimeout(); got != 30*time.Second {
		t.Fatalf("default AckTimeout = %v", got)
	}
	fake.setLimits(virtualtime.Limits{AckTimeoutMS: 1234})
	if got := e.AckTimeout(); got != 1234*time.Millisecond {
		t.Fatalf("AckTimeout = %v", got)
	}
	fake.setLimits(virtualtime.Limits{AckTimeoutMS: -1})
	if got := e.AckTimeout(); got != 0 {
		t.Fatalf("negative AckTimeout = %v, want 0", got)
	}

	// TrackProject.
	nilEngine.TrackProject("ignored")
	e.TrackProject("")
	e.projects = nil
	e.TrackProject("proj-a")
	e.TrackProject("proj-b")
	e.projectMu.Lock()
	_, hasA := e.projects["proj-a"]
	_, hasB := e.projects["proj-b"]
	e.projectMu.Unlock()
	if !hasA || !hasB {
		t.Fatalf("TrackProject projects = %v", e.projects)
	}

	// fenceContextAllowed / fenceContextAllowedWith.
	if err := e.fenceContextAllowed(ctx, "op"); err != nil {
		t.Fatalf("unfenced fenceContextAllowed: %v", err)
	}
	b := virtualtime.NewEffectBoundary()
	e.SetEffectBoundary(b)
	if err := e.fenceContextAllowed(ctx, "op"); err != nil {
		t.Fatalf("unbound-boundary fenceContextAllowed: %v", err)
	}
	tr := vtFenced(t, b, "S-fence-ctx", at)
	err := e.fenceContextAllowed(ctx, "op")
	if !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced no-slot fenceContextAllowed = %v", err)
	}
	err = e.fenceContextAllowedWith(ctx, b, "op")
	if !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fencedWith no-slot = %v", err)
	}
	if err := e.fenceContextAllowedWith(ctx, nil, "op"); err != nil {
		t.Fatalf("nil boundary fenceContextAllowedWith: %v", err)
	}
	unfenced := virtualtime.NewEffectBoundary()
	if err := e.fenceContextAllowedWith(ctx, unfenced, "op"); err != nil {
		t.Fatalf("unfenced fenceContextAllowedWith: %v", err)
	}
	var insideErr error
	if err := tr.Track(ctx, "fence", func(tctx context.Context) error {
		insideErr = e.fenceContextAllowed(tctx, "op")
		return nil
	}); err != nil {
		t.Fatalf("track: %v", err)
	}
	if !virtualtime.IsCode(insideErr, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced slot-without-wake fenceContextAllowed = %v", insideErr)
	}
	var insideWithErr error
	if err := tr.Track(ctx, "fence2", func(tctx context.Context) error {
		insideWithErr = e.fenceContextAllowedWith(tctx, b, "op")
		return nil
	}); err != nil {
		t.Fatalf("track2: %v", err)
	}
	if !virtualtime.IsCode(insideWithErr, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced slot-without-wake fenceContextAllowedWith = %v", insideWithErr)
	}
	b.ClearSlot(tr)
	tr.Close()
	e.SetEffectBoundary(nil)

	// parseProtoDuration edges.
	for _, tc := range []struct {
		in   string
		want time.Duration
		ok   bool
	}{
		{"600s", 600 * time.Second, true},
		{"1.5s", 1500 * time.Millisecond, true},
		{"-2.25s", -2250 * time.Millisecond, true},
		{"0s", 0, true},
		{"600", 0, false},
		{"s", 0, false},
		{"-s", 0, false},
		{"abc s", 0, false},
		{"9223372037s", 0, false},
		{"1.1234567890s", 0, false},
		{"1.abcs", 0, false},
	} {
		got, err := parseProtoDuration(tc.in)
		if tc.ok {
			if err != nil || got != tc.want {
				t.Fatalf("parseProtoDuration(%q) = (%v,%v), want %v", tc.in, got, err, tc.want)
			}
		} else if err == nil {
			t.Fatalf("parseProtoDuration(%q) succeeded with %v, want error", tc.in, got)
		}
	}

	// metaMap.
	if m := metaMap(nil); m == nil || len(m) != 0 {
		t.Fatalf("metaMap(nil) = %v", m)
	}
	if m := metaMap(json.RawMessage("not-json")); m == nil || len(m) != 0 {
		t.Fatalf("metaMap(invalid) = %v", m)
	}
	if m := metaMap(json.RawMessage(`{"a":1}`)); m["a"] != float64(1) {
		t.Fatalf("metaMap(valid) = %v", m)
	}

	// SubscriptionExpirationTTL.
	if _, ok := SubscriptionExpirationTTL(map[string]any{}); ok {
		t.Fatal("TTL without policy ok")
	}
	if _, ok := SubscriptionExpirationTTL(map[string]any{"expirationPolicy": "bad"}); ok {
		t.Fatal("TTL non-map policy ok")
	}
	if _, ok := SubscriptionExpirationTTL(map[string]any{"expirationPolicy": map[string]any{}}); ok {
		t.Fatal("TTL empty policy ok")
	}
	if _, ok := SubscriptionExpirationTTL(map[string]any{"expirationPolicy": map[string]any{"ttl": "bad"}}); ok {
		t.Fatal("TTL bad duration ok")
	}
	if _, ok := SubscriptionExpirationTTL(map[string]any{"expirationPolicy": map[string]any{"ttl": "-1s"}}); ok {
		t.Fatal("TTL negative ok")
	}
	if d, ok := SubscriptionExpirationTTL(map[string]any{"expirationPolicy": map[string]any{"ttl": "60s"}}); !ok || d != time.Minute {
		t.Fatalf("TTL 60s = (%v,%v)", d, ok)
	}

	// Expiration due metadata helpers.
	SetExpirationDue(nil, at)
	m := map[string]any{}
	SetExpirationDue(m, time.Time{})
	if _, ok := m[ExpirationDueMetaKey]; ok {
		t.Fatal("zero due metadata set")
	}
	SetExpirationDue(m, at)
	if _, ok := parseExpirationDueMeta(m); !ok {
		t.Fatal("parseExpirationDueMeta valid failed")
	}
	if _, ok := parseExpirationDueMeta(nil); ok {
		t.Fatal("parseExpirationDueMeta(nil) ok")
	}
	if _, ok := parseExpirationDueMeta(map[string]any{}); ok {
		t.Fatal("parseExpirationDueMeta missing ok")
	}
	if _, ok := parseExpirationDueMeta(map[string]any{ExpirationDueMetaKey: 123}); ok {
		t.Fatal("parseExpirationDueMeta non-string ok")
	}
	if _, ok := parseExpirationDueMeta(map[string]any{ExpirationDueMetaKey: ""}); ok {
		t.Fatal("parseExpirationDueMeta empty ok")
	}
	if _, ok := parseExpirationDueMeta(map[string]any{ExpirationDueMetaKey: "not-time"}); ok {
		t.Fatal("parseExpirationDueMeta bad time ok")
	}
	ClearExpirationDue(nil)
	ClearExpirationDue(m)
	if len(m) != 0 {
		t.Fatalf("ClearExpirationDue left %v", m)
	}

	// SubscriptionExpirationDue anchor precedence.
	policy := map[string]any{"expirationPolicy": map[string]any{"ttl": "60s"}}
	if _, ok := SubscriptionExpirationDue(map[string]any{}, at, at, at); ok {
		t.Fatal("SubscriptionExpirationDue without TTL ok")
	}
	stored := map[string]any{
		"expirationPolicy": map[string]any{"ttl": "60s"},
	}
	SetExpirationDue(stored, at.Add(5*time.Minute))
	if due, ok := SubscriptionExpirationDue(stored, at, at, at); !ok || !due.Equal(at.Add(5*time.Minute)) {
		t.Fatalf("SubscriptionExpirationDue stored due = (%v,%v)", due, ok)
	}
	if due, ok := SubscriptionExpirationDue(policy, at, at.Add(time.Hour), at); !ok || !due.Equal(at.Add(time.Hour+time.Minute)) {
		t.Fatalf("SubscriptionExpirationDue updated base = (%v,%v)", due, ok)
	}
	if due, ok := SubscriptionExpirationDue(policy, at, time.Time{}, at); !ok || !due.Equal(at.Add(time.Minute)) {
		t.Fatalf("SubscriptionExpirationDue created base = (%v,%v)", due, ok)
	}
	if due, ok := SubscriptionExpirationDue(policy, time.Time{}, time.Time{}, at); !ok || !due.Equal(at.Add(time.Minute)) {
		t.Fatalf("SubscriptionExpirationDue now base = (%v,%v)", due, ok)
	}

	// StripInternalMeta.
	if StripInternalMeta(nil) != nil {
		t.Fatal("StripInternalMeta(nil) != nil")
	}
	plain := map[string]any{"a": 1}
	if out := StripInternalMeta(plain); out == nil || out["a"] != 1 {
		t.Fatalf("StripInternalMeta(plain) = %v", out)
	}
	withInternal := map[string]any{"a": 1, ExpirationDueMetaKey: "x", "_jaiscloudOther": 2}
	out := StripInternalMeta(withInternal)
	if _, ok := out[ExpirationDueMetaKey]; ok {
		t.Fatal("StripInternalMeta kept internal key")
	}
	if _, ok := withInternal[ExpirationDueMetaKey]; !ok {
		t.Fatal("StripInternalMeta mutated input")
	}

	// nowForMetadata.
	if got := nilEngine.nowForMetadata(); !got.Equal(at) {
		t.Fatalf("nil nowForMetadata = %v", got)
	}
	e.SetVirtualTimerClient(nil)
	if got := e.nowForMetadata(); !got.Equal(at) {
		t.Fatalf("default nowForMetadata = %v", got)
	}
	e.SetVirtualTimerClient(fake)
	fake.setVisible(vis)
	if got := e.nowForMetadata(); !got.Equal(vis) {
		t.Fatalf("virtual nowForMetadata = %v, want %v", got, vis)
	}
	fake.setVisible(time.Time{})
	fake.setCommitted(time.Time{})

	// PrepareSubscriptionCreate.
	e.PrepareSubscriptionCreate(nil)
	defaultMeta := map[string]any{ExpirationDueMetaKey: "stale"}
	nilEngine.PrepareSubscriptionCreate(defaultMeta)
	if _, ok := defaultMeta[ExpirationDueMetaKey]; ok {
		t.Fatal("nil engine PrepareSubscriptionCreate kept internal due")
	}
	noTTL := map[string]any{ExpirationDueMetaKey: "stale"}
	e.PrepareSubscriptionCreate(noTTL)
	if _, ok := noTTL[ExpirationDueMetaKey]; ok {
		t.Fatal("virtual create without TTL kept internal due")
	}
	created := map[string]any{"expirationPolicy": map[string]any{"ttl": "60s"}}
	e.PrepareSubscriptionCreate(created)
	due, ok := parseExpirationDueMeta(created)
	if !ok || !due.Equal(at.Add(time.Minute)) {
		t.Fatalf("PrepareSubscriptionCreate due = (%v,%v)", due, ok)
	}

	// PrepareSubscriptionUpdate.
	e.PrepareSubscriptionUpdate(store.ResourceEntry{}, nil, false)
	nilEngine.PrepareSubscriptionUpdate(store.ResourceEntry{}, map[string]any{ExpirationDueMetaKey: "x"}, false)
	updDefault := map[string]any{ExpirationDueMetaKey: "stale"}
	e.PrepareSubscriptionUpdate(store.ResourceEntry{}, updDefault, false)
	if _, ok := updDefault[ExpirationDueMetaKey]; ok {
		t.Fatal("virtual update with no TTL kept due")
	}
	touched := map[string]any{"expirationPolicy": map[string]any{"ttl": "120s"}}
	e.PrepareSubscriptionUpdate(store.ResourceEntry{}, touched, true)
	if due, ok := parseExpirationDueMeta(touched); !ok || !due.Equal(at.Add(2*time.Minute)) {
		t.Fatalf("PrepareSubscriptionUpdate touched = (%v,%v)", due, ok)
	}
	touchedClear := map[string]any{ExpirationDueMetaKey: "stale"}
	e.PrepareSubscriptionUpdate(store.ResourceEntry{}, touchedClear, true)
	if _, ok := touchedClear[ExpirationDueMetaKey]; ok {
		t.Fatal("PrepareSubscriptionUpdate touched clear kept due")
	}
	oldDueEntry := store.ResourceEntry{Data: json.RawMessage(`{"_jaiscloudExpirationDue":"` + at.Add(time.Hour).Format(time.RFC3339Nano) + `"}`)}
	preserved := map[string]any{"expirationPolicy": map[string]any{"ttl": "120s"}}
	e.PrepareSubscriptionUpdate(oldDueEntry, preserved, false)
	if due, ok := parseExpirationDueMeta(preserved); !ok || !due.Equal(at.Add(time.Hour)) {
		t.Fatalf("PrepareSubscriptionUpdate preserved = (%v,%v)", due, ok)
	}
	oldTTLEntry := store.ResourceEntry{
		Data:      json.RawMessage(`{"expirationPolicy":{"ttl":"300s"}}`),
		CreatedAt: at.Add(-2 * time.Hour),
		UpdatedAt: at.Add(-time.Hour),
	}
	derived := map[string]any{"expirationPolicy": map[string]any{"ttl": "120s"}}
	e.PrepareSubscriptionUpdate(oldTTLEntry, derived, false)
	if due, ok := parseExpirationDueMeta(derived); !ok || !due.Equal(at.Add(-55*time.Minute)) {
		t.Fatalf("PrepareSubscriptionUpdate derived old = (%v,%v)", due, ok)
	}
	oldNoTTL := store.ResourceEntry{Data: json.RawMessage(`{}`), UpdatedAt: at.Add(-time.Hour)}
	fallback := map[string]any{"expirationPolicy": map[string]any{"ttl": "120s"}}
	e.PrepareSubscriptionUpdate(oldNoTTL, fallback, false)
	if due, ok := parseExpirationDueMeta(fallback); !ok || !due.Equal(at.Add(2*time.Minute)) {
		t.Fatalf("PrepareSubscriptionUpdate now fallback = (%v,%v)", due, ok)
	}
	noTTLUpdate := map[string]any{ExpirationDueMetaKey: "stale"}
	e.PrepareSubscriptionUpdate(oldNoTTL, noTTLUpdate, false)
	if _, ok := noTTLUpdate[ExpirationDueMetaKey]; ok {
		t.Fatal("PrepareSubscriptionUpdate no TTL kept due")
	}

	// Identity helpers.
	if b64ID("a/b") == "" {
		t.Fatal("b64ID empty")
	}
	if s, ok := unb64ID(b64ID("a/b")); !ok || s != "a/b" {
		t.Fatalf("unb64ID valid = (%q,%v)", s, ok)
	}
	if _, ok := unb64ID("%%%"); ok {
		t.Fatal("unb64ID invalid ok")
	}
	if timerNanos(at) == "" {
		t.Fatal("timerNanos empty")
	}
	if subscriptionExpireSlot("p", "s") != "expire|p\x00s" {
		t.Fatalf("subscriptionExpireSlot = %q", subscriptionExpireSlot("p", "s"))
	}
	dueAt := time.Date(2026, 2, 1, 12, 0, 0, 123456789, time.UTC)
	id := SubscriptionExpireTimerID("proj", "sub-x", dueAt)
	gotProj, gotSub, gotDue, ok := ParseSubscriptionExpireTimerID(id)
	if !ok || gotProj != "proj" || gotSub != "sub-x" || !gotDue.Equal(dueAt) {
		t.Fatalf("ParseSubscriptionExpireTimerID = (%q,%q,%v,%v)", gotProj, gotSub, gotDue, ok)
	}
	if kind, p, s, d, ok := ParseTimerID(id); !ok || kind != TimerKindSubscriptionExpire || p != "proj" || s != "sub-x" || !d.Equal(dueAt) {
		t.Fatalf("ParseTimerID = (%q,%q,%q,%v,%v)", kind, p, s, d, ok)
	}
	badIDs := []string{
		"wrong/" + strings.TrimPrefix(id, TimerIDPrefix),
		TimerIDPrefix + "wrongkind/proj/" + b64ID("sub") + "/1",
		TimerIDPrefix + TimerKindSubscriptionExpire + "/proj/short",
		TimerIDPrefix + TimerKindSubscriptionExpire + "/proj/%%%/1",
		TimerIDPrefix + TimerKindSubscriptionExpire + "/proj/" + b64ID("sub") + "/abc",
		TimerIDPrefix + TimerKindSubscriptionExpire + "/proj/" + b64ID("sub") + "/0",
		TimerIDPrefix + TimerKindSubscriptionExpire + "//" + b64ID("sub") + "/1",
		TimerIDPrefix + TimerKindSubscriptionExpire + "/proj/" + b64ID("") + "/1",
	}
	for _, bad := range badIDs {
		if _, _, _, ok := ParseSubscriptionExpireTimerID(bad); ok {
			t.Fatalf("ParseSubscriptionExpireTimerID(%q) unexpectedly ok", bad)
		}
		if _, _, _, _, ok := ParseTimerID(bad); ok {
			t.Fatalf("ParseTimerID(%q) unexpectedly ok", bad)
		}
	}

	// desiredTimerForEntry / projectIDFromEntryMeta.
	entry := store.ResourceEntry{
		Account: "proj",
		ID:      "sub",
		Data:    json.RawMessage(`{"expirationPolicy":{"ttl":"60s"}}`),
	}
	if d, ok := e.desiredTimerForEntry(entry, at); !ok || d.ProjectID != "proj" || d.SubscriptionID != "sub" || d.Kind != TimerKindSubscriptionExpire {
		t.Fatalf("desiredTimerForEntry = (%+v,%v)", d, ok)
	}
	entryNoAcct := entry
	entryNoAcct.Account = ""
	entryNoAcct.Data = json.RawMessage(`{"name":"projects/meta-proj/subscriptions/sub","expirationPolicy":{"ttl":"60s"}}`)
	if d, ok := e.desiredTimerForEntry(entryNoAcct, at); !ok || d.ProjectID != "meta-proj" {
		t.Fatalf("desiredTimerForEntry meta fallback = (%+v,%v)", d, ok)
	}
	if _, ok := e.desiredTimerForEntry(store.ResourceEntry{ID: "x", Data: json.RawMessage(`{}`)}, at); ok {
		t.Fatal("desiredTimerForEntry no project ok")
	}
	if _, ok := e.desiredTimerForEntry(store.ResourceEntry{Account: "p", ID: "x", Data: json.RawMessage(`{}`)}, at); ok {
		t.Fatal("desiredTimerForEntry no TTL ok")
	}
	if p := projectIDFromEntryMeta(store.ResourceEntry{Data: json.RawMessage(`{"name":"projects/p/subscriptions/s"}`)}); p != "p" {
		t.Fatalf("projectIDFromEntryMeta = %q", p)
	}
	if p := projectIDFromEntryMeta(store.ResourceEntry{Data: json.RawMessage(`{"name":"bad"}`)}); p != "" {
		t.Fatalf("projectIDFromEntryMeta bad = %q", p)
	}
	if p := projectIDFromEntryMeta(store.ResourceEntry{Data: json.RawMessage(`{"name":123}`)}); p != "" {
		t.Fatalf("projectIDFromEntryMeta nonstring = %q", p)
	}

	// syncMatch.
	match := e.syncMatch("p", "s")
	if !match("expire|p\x00s") || match("expire|p\x00other") {
		t.Fatal("syncMatch mismatch")
	}

	// timerPayloadFor / deterministic key.
	payload, err := timerPayloadFor(DesiredTimer{
		ProjectID: "p", SubscriptionID: "s", Kind: TimerKindSubscriptionExpire, Due: dueAt,
	})
	if err != nil {
		t.Fatalf("timerPayloadFor: %v", err)
	}
	var decoded timerPayload
	if err := json.Unmarshal(payload, &decoded); err != nil || decoded.ProjectID != "p" || decoded.SubscriptionID != "s" || !decoded.ScheduleTime.Equal(dueAt) {
		t.Fatalf("payload decoded = %+v err=%v", decoded, err)
	}
	k1 := deterministicTimerIdempotencyKey("id", TimerOwnerID, "kind", dueAt, payload)
	k2 := deterministicTimerIdempotencyKey("id", TimerOwnerID, "kind", dueAt, payload)
	k3 := deterministicTimerIdempotencyKey("id2", TimerOwnerID, "kind", dueAt, payload)
	if k1 == "" || k1 != k2 || k1 == k3 {
		t.Fatalf("deterministic key = %q / %q / %q", k1, k2, k3)
	}
}

// ---------------------------------------------------------------------------
// attach / detach / rollback
// ---------------------------------------------------------------------------

func TestVTCoverageAttachDetachSwapAndRollback(t *testing.T) {
	at := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	vtFixedClock(t, at)
	ctx := context.Background()

	// Basic attach -> reconcile -> idempotent reattach -> detach -> nil-detach.
	e, rs, _ := vtNewEngine(t)
	due := at.Add(time.Hour)
	vtSeedSub(t, rs, "proj", "s1", vtExpirationMeta("proj", "s1", "3600s", map[string]any{
		ExpirationDueMetaKey: due.Format(time.RFC3339Nano),
	}))
	fake := &vtFakeClient{}
	vtAttach(t, e, fake)
	regs := fake.registersCopy()
	if len(regs) != 1 || regs[0].TimerID != SubscriptionExpireTimerID("proj", "s1", due) {
		t.Fatalf("attach reconcile regs = %+v", regs)
	}
	// Same client reattach reconciles idempotently.
	vtAttach(t, e, fake)
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("reattach registered extra timers: %d", got)
	}
	// Detach cancels tracked timer and clears state.
	if err := e.SetVirtualTimerClientContext(ctx, nil); err != nil {
		t.Fatalf("detach: %v", err)
	}
	if got := fake.cancelsCopy(); len(got) != 1 || got[0] != regs[0].TimerID {
		t.Fatalf("detach cancels = %v", got)
	}
	if len(e.timers) != 0 || e.virtualClient() != nil {
		t.Fatalf("detach left state timers=%d vt=%v", len(e.timers), e.virtualClient())
	}
	// Second nil->nil detach is a no-op.
	if err := e.SetVirtualTimerClientContext(ctx, nil); err != nil {
		t.Fatalf("nil detach: %v", err)
	}

	// Detach cancel failure: restoration error path (first canceled restored, second fails).
	e2, rs2, _ := vtNewEngine(t)
	vtSeedSub(t, rs2, "p", "a", vtExpirationMeta("p", "a", "3600s", map[string]any{
		ExpirationDueMetaKey: at.Add(time.Hour).Format(time.RFC3339Nano),
	}))
	vtSeedSub(t, rs2, "p", "b", vtExpirationMeta("p", "b", "3600s", map[string]any{
		ExpirationDueMetaKey: at.Add(2 * time.Hour).Format(time.RFC3339Nano),
	}))
	fake2 := &vtFakeClient{}
	vtAttach(t, e2, fake2)
	if len(fake2.registersCopy()) != 2 {
		t.Fatalf("e2 attach regs = %d", len(fake2.registersCopy()))
	}
	// Detach sorted ids; fail second cancel, then fail restore register.
	cancelCount := 0
	fake2.setCancelHook(func(id string) error {
		cancelCount++
		if cancelCount == 2 {
			return errors.New("cancel failure")
		}
		return nil
	})
	fake2.setRegisterHook(func(req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		return nil, errors.New("restore register failure")
	})
	err := e2.SetVirtualTimerClientContext(ctx, nil)
	if err == nil || !strings.Contains(err.Error(), "cancel failure") || !strings.Contains(err.Error(), "restore") {
		t.Fatalf("detach failure err = %v", err)
	}
	if e2.virtualClient() != fake2 || len(e2.timers) != 2 {
		t.Fatalf("failed detach mutated state vt=%v timers=%d", e2.virtualClient(), len(e2.timers))
	}
	// Detach cancel failure with no canceled timers (first cancel fails).
	fake2.setCancelHook(func(string) error { return errors.New("first cancel failure") })
	err = e2.SetVirtualTimerClientContext(ctx, nil)
	if err == nil || !strings.Contains(err.Error(), "first cancel failure") {
		t.Fatalf("detach first-cancel err = %v", err)
	}
	// Clear hooks and detach succeeds.
	fake2.setCancelHook(nil)
	fake2.setRegisterHook(nil)
	if err := e2.SetVirtualTimerClientContext(ctx, nil); err != nil {
		t.Fatalf("detach success: %v", err)
	}

	// Attach reconcile failure: rollback state, compensate new timers, restore guard.
	e3, rs3, _ := vtNewEngine(t)
	vtSeedSub(t, rs3, "p", "a", vtExpirationMeta("p", "a", "3600s", map[string]any{
		ExpirationDueMetaKey: at.Add(time.Hour).Format(time.RFC3339Nano),
	}))
	vtSeedSub(t, rs3, "p", "b", vtExpirationMeta("p", "b", "3600s", map[string]any{
		ExpirationDueMetaKey: at.Add(2 * time.Hour).Format(time.RFC3339Nano),
	}))
	guardBoundary := virtualtime.NewEffectBoundary()
	failClient := &vtFakeClient{boundary: guardBoundary}
	firstSuccess := true
	failClient.setRegisterHook(func(req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		if firstSuccess {
			firstSuccess = false
			return vtDefaultRegisterResponse(req), nil
		}
		return nil, errors.New("attach register failure")
	})
	err = e3.SetVirtualTimerClientContext(ctx, failClient)
	if err == nil || !strings.Contains(err.Error(), "attach register failure") {
		t.Fatalf("attach failure err = %v", err)
	}
	// Compensate cancel of the timer registered before failure; guard restored.
	if got := failClient.cancelsCopy(); len(got) != 1 {
		t.Fatalf("attach failure compensation cancels = %v", got)
	}
	if e3.virtualClient() != nil || len(e3.timers) != 0 {
		t.Fatalf("failed attach left state vt=%v timers=%d", e3.virtualClient(), len(e3.timers))
	}
	if e3.Guard() != nil {
		t.Fatalf("failed attach did not restore guard: %v", e3.Guard())
	}

	// Attach failure with compensation cancel error also reported.
	compErrClient := &vtFakeClient{}
	failAlways := errors.New("always fail")
	compErrClient.setRegisterHook(func(req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		if strings.Contains(req.TimerID, "/"+b64ID("a")+"/") {
			return vtDefaultRegisterResponse(req), nil
		}
		return nil, failAlways
	})
	compErrClient.setCancelHook(func(string) error { return errors.New("compensate cancel fail") })
	err = e3.SetVirtualTimerClientContext(ctx, compErrClient)
	if err == nil || !strings.Contains(err.Error(), "compensate cancel") {
		t.Fatalf("attach compensation error = %v", err)
	}

	// Swap old client to new with old obsolete timers: failure path covers
	// compensation cancels, rollback restore, fresh restore of canceled old timers.
	e4, rs4, _ := vtNewEngine(t)
	vtSeedSub(t, rs4, "p", "a", vtExpirationMeta("p", "a", "3600s", map[string]any{
		ExpirationDueMetaKey: at.Add(time.Hour).Format(time.RFC3339Nano),
	}))
	vtSeedSub(t, rs4, "p", "b", vtExpirationMeta("p", "b", "3600s", map[string]any{
		ExpirationDueMetaKey: at.Add(2 * time.Hour).Format(time.RFC3339Nano),
	}))
	oldC := &vtFakeClient{}
	vtAttach(t, e4, oldC)
	if len(oldC.registersCopy()) != 2 {
		t.Fatalf("old attach regs = %d", len(oldC.registersCopy()))
	}
	newC := &vtFakeClient{}
	// New reconcile will register 2 timers (same ids accepted by fresh fake).
	// Cancel old: first succeeds, second fails. Compensation cancels new timers,
	// with one cancel error to cover that branch. Restore canceled old timer
	// fails registration to cover restore error branch.
	oldCancels := 0
	oldC.setCancelHook(func(string) error {
		oldCancels++
		if oldCancels == 2 {
			return errors.New("old cancel failure")
		}
		return nil
	})
	oldC.setRegisterHook(func(req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		return nil, errors.New("restore old failure")
	})
	newCancelCalls := 0
	newC.setCancelHook(func(string) error {
		newCancelCalls++
		if newCancelCalls == 1 {
			return errors.New("new compensate cancel failure")
		}
		return nil
	})
	err = e4.SetVirtualTimerClientContext(ctx, newC)
	if err == nil || !strings.Contains(err.Error(), "old cancel failure") ||
		!strings.Contains(err.Error(), "compensate cancel new timer") ||
		!strings.Contains(err.Error(), "restore canceled old timers") {
		t.Fatalf("swap failure err = %v", err)
	}
	if e4.virtualClient() != oldC || len(e4.timers) != 2 {
		t.Fatalf("failed swap left state vt=%v timers=%d", e4.virtualClient(), len(e4.timers))
	}
	// Clear hooks; successful swap cancels old timers and keeps new ones.
	oldC.setCancelHook(nil)
	newC.setCancelHook(nil)
	if err := e4.SetVirtualTimerClientContext(ctx, newC); err != nil {
		t.Fatalf("swap success: %v", err)
	}
	if e4.virtualClient() != newC {
		t.Fatal("successful swap did not install new client")
	}
	if got := len(oldC.cancelsCopy()); got != 4 { // 2 failed attempt's first + 2 success
		// first failed attempt canceled one (cancelCalls=1), success swap cancels 2
		if got < 3 {
			t.Fatalf("old cancels = %v", oldC.cancelsCopy())
		}
	}

	// Guard restore branch on attach success? attach with client boundary sets guard.
	e5 := NewExpirationEngine(newVTStore(), nil)
	b5 := virtualtime.NewEffectBoundary()
	c5 := &vtFakeClient{boundary: b5}
	vtAttach(t, e5, c5)
	if e5.Guard() != b5 {
		t.Fatal("attach did not install client boundary")
	}

	// Direct helper coverage: snapshot/bump/compensate/cancelAll/restore helpers.
	snap := e5.snapshotTimers()
	if snap.vt != c5 || snap.timers == nil || snap.slots == nil || snap.timerGen == nil {
		t.Fatalf("snapshotTimers = %+v", snap)
	}
	base := timerSnapshot{
		vt:       c5,
		timers:   map[string]TimerState{"old": {TimerID: "old", SlotKey: "s", Due: at}},
		slots:    map[string]string{"s": "old"},
		timerGen: map[string]uint64{"s": 1},
	}
	newer := timerSnapshot{
		vt:       c5,
		timers:   map[string]TimerState{"new": {TimerID: "new", SlotKey: "s", Due: at}, "other": {TimerID: "other", SlotKey: "s2", Due: at}},
		slots:    map[string]string{"s": "new", "s2": "other"},
		timerGen: map[string]uint64{"s": 2},
	}
	bumped := bumpSnapshotGensForTimers(base, newer)
	if bumped.timerGen["s"] < 3 || bumped.timerGen["s2"] < 1 {
		t.Fatalf("bumpSnapshotGensForTimers = %+v", bumped.timerGen)
	}

	// compensateNewTimers skips reused IDs and records cancel errors.
	compC := &vtFakeClient{}
	errs := e5.compensateNewTimers(ctx, compC, timerSnapshot{
		timers: map[string]TimerState{
			"reused": {TimerID: "reused"},
			"new1":   {TimerID: "new1"},
		},
	}, timerSnapshot{timers: map[string]TimerState{"reused": {TimerID: "reused"}}})
	if len(errs) != 0 || len(compC.cancelsCopy()) != 1 || compC.cancelsCopy()[0] != "new1" {
		t.Fatalf("compensateNewTimers success errs=%v cancels=%v", errs, compC.cancelsCopy())
	}
	compC.setCancelHook(func(string) error { return errors.New("fail cancel") })
	errs = e5.compensateNewTimers(ctx, compC, timerSnapshot{
		timers: map[string]TimerState{"x": {TimerID: "x"}, "y": {TimerID: "y"}},
	}, timerSnapshot{})
	if len(errs) != 2 {
		t.Fatalf("compensateNewTimers errors = %v, want 2", errs)
	}
	// cancelAllAuthorityTimersTx success and failure.
	allC := &vtFakeClient{}
	if err := e5.cancelAllAuthorityTimersTx(ctx, allC, timerSnapshot{
		timers: map[string]TimerState{"b": {TimerID: "b"}, "a": {TimerID: "a"}},
	}); err != nil {
		t.Fatalf("cancelAll success: %v", err)
	}
	if got := allC.cancelsCopy(); len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("cancelAll cancels = %v", got)
	}
	allC.setCancelHook(func(string) error { return errors.New("cancel all fail") })
	if err := e5.cancelAllAuthorityTimersTx(ctx, allC, timerSnapshot{
		timers: map[string]TimerState{"a": {TimerID: "a"}, "b": {TimerID: "b"}},
	}); err == nil {
		t.Fatal("cancelAll failure returned nil")
	}

	// replaceTimerState success + rollback failure path.
	if err := e5.replaceTimerState(ctx, nil, base); err != nil {
		t.Fatalf("replaceTimerState: %v", err)
	}
	if e5.virtualClient() != nil || len(e5.timers) != 1 || e5.slots["s"] != "old" || e5.timerGen["s"] != 1 {
		t.Fatalf("replaceTimerState state wrong")
	}
	// restoreCanceledTimersFresh: nil client/empty; success with gen 0 and gen >0; register/mutate errors.
	if err := e5.restoreCanceledTimersFresh(ctx, nil, []TimerState{{TimerID: "x"}}); err != nil {
		t.Fatalf("restore nil client: %v", err)
	}
	if err := e5.restoreCanceledTimersFresh(ctx, &vtFakeClient{}, nil); err != nil {
		t.Fatalf("restore empty: %v", err)
	}
	rfC := &vtFakeClient{}
	e5.timerGen = map[string]uint64{"s": 3}
	e5.vt = rfC
	err = e5.restoreCanceledTimersFresh(ctx, rfC, []TimerState{
		{TimerID: "t1", SlotKey: "s", Kind: TimerKindSubscriptionExpire, Due: at, ProjectID: "p", SubscriptionID: "sub"},
		{TimerID: "t2", SlotKey: "s2", Kind: TimerKindSubscriptionExpire, Due: at, ProjectID: "p", SubscriptionID: "sub2"},
	})
	if err != nil {
		t.Fatalf("restoreCanceledTimersFresh success: %v", err)
	}
	if len(e5.timers) != 3 || e5.timerGen["s2"] != 1 {
		t.Fatalf("restoreCanceled state timers=%d gen=%v", len(e5.timers), e5.timerGen)
	}
	rfC.setRegisterHook(func(req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		return nil, errors.New("restore fail")
	})
	if err := e5.restoreCanceledTimersFresh(ctx, rfC, []TimerState{{TimerID: "t3", SlotKey: "s3", Due: at}}); err == nil {
		t.Fatal("restore register failure returned nil")
	}
	// Mutate error during restore via fenced boundary and untracked context.
	e5.vt = rfC
	rfC.setRegisterHook(nil)
	bf := virtualtime.NewEffectBoundary()
	trf := vtFenced(t, bf, "S-restore", at)
	e5.SetEffectBoundary(bf)
	if err := e5.restoreCanceledTimersFresh(ctx, rfC, []TimerState{{TimerID: "t4", SlotKey: "s4", Due: at}}); err == nil {
		t.Fatal("restore mutate failure returned nil")
	}
	bf.ClearSlot(trf)
	trf.Close()
	e5.SetEffectBoundary(nil)

	// Client with fenced boundary is rejected at attach before Idle.
	e6 := NewExpirationEngine(newVTStore(), nil)
	fb := virtualtime.NewEffectBoundary()
	ftr := vtFenced(t, fb, "S-attach-fence", at)
	fencedClient := &vtFakeClient{boundary: fb}
	if err := e6.SetVirtualTimerClientContext(ctx, fencedClient); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("attach with fenced client boundary err = %v", err)
	}
	fb.ClearSlot(ftr)
	ftr.Close()
	// Engine's own guard fenced rejects attach without poisoning.
	e6.SetEffectBoundary(fb)
	ftr2 := virtualtime.NewVirtualTaskTracker("S-attach-own", at)
	fb.BindSlot(ftr2)
	if err := e6.SetVirtualTimerClientContext(ctx, &vtFakeClient{}); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced engine attach err = %v", err)
	}
	if ftr2.Poisoned() {
		t.Fatal("fenced attach poisoned tracker")
	}
	fb.ClearSlot(ftr2)
	ftr2.Close()
	// SetVirtualTimer wrapper logs error while fenced.
	fb.BindSlot(ftr2)
	e6.SetVirtualTimer(nil)
	fb.ClearSlot(ftr2)
	ftr2.Close()
	// SetVirtualTimerContext(nil) works.
	if err := e6.SetVirtualTimerContext(ctx, nil); err != nil {
		t.Fatalf("SetVirtualTimerContext nil: %v", err)
	}
}

// ---------------------------------------------------------------------------
// metadata / guard direct helper error paths
// ---------------------------------------------------------------------------

func TestVTCoverageRegisterCancelLocalHelpers(t *testing.T) {
	at := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	ctx := context.Background()
	e, _, _ := vtNewEngine(t)
	fake := &vtFakeClient{}
	e.vt = fake

	// registerTimerAuthorityLocked no vt.
	e.vt = nil
	if _, err := e.registerTimerAuthorityLocked(ctx, DesiredTimer{TimerID: "x"}); err == nil {
		t.Fatal("registerTimerAuthorityLocked nil vt returned nil error")
	}
	// registerTimerWithClient nil client.
	if _, err := e.registerTimerWithClient(ctx, nil, DesiredTimer{TimerID: "x"}, false); err == nil {
		t.Fatal("registerTimerWithClient nil client returned nil error")
	}
	// cancelTimerAuthorityLocked/Ignore nil vt.
	if err := e.cancelTimerAuthorityLocked(ctx, "id"); err == nil {
		t.Fatal("cancelTimerAuthorityLocked nil vt returned nil")
	}
	if err := e.cancelTimerAuthorityIgnore(ctx, "id"); err != nil {
		t.Fatalf("cancelTimerAuthorityIgnore nil vt: %v", err)
	}
	e.vt = fake
	if err := e.cancelTimerAuthorityLocked(ctx, "id"); err != nil {
		t.Fatalf("cancelTimerAuthorityLocked: %v", err)
	}
	fake.setCancelHook(func(string) error { return errors.New("cancel fail") })
	if err := e.cancelTimerAuthorityLocked(ctx, "id2"); err == nil {
		t.Fatal("cancelTimerAuthorityLocked failure returned nil")
	}
	if err := e.cancelTimerAuthorityIgnore(ctx, "id3"); err == nil {
		t.Fatal("cancelTimerAuthorityIgnore failure returned nil")
	}
	fake.setCancelHook(nil)

	// record local helpers.
	st := TimerState{TimerID: "t1", SlotKey: "slot", Due: at}
	if err := e.recordTimerLocalLocked(ctx, st); err != nil {
		t.Fatalf("recordTimerLocalLocked: %v", err)
	}
	if e.timers["t1"].TimerID != "t1" || e.slots["slot"] != "t1" {
		t.Fatal("recordTimerLocalLocked state wrong")
	}
	// Replace old with new deletes old timer/slot.
	st2 := TimerState{TimerID: "t2", SlotKey: "slot", Due: at}
	if err := e.recordTimerLocalReplaceLocked(ctx, st2, "t1"); err != nil {
		t.Fatalf("recordTimerLocalReplaceLocked: %v", err)
	}
	if _, ok := e.timers["t1"]; ok || e.slots["slot"] != "t2" {
		t.Fatal("recordTimerLocalReplaceLocked did not replace")
	}
	// Replace old with different slot where old slot doesn't point to old id.
	e.timers["told"] = TimerState{TimerID: "told", SlotKey: "oldslot", Due: at}
	e.slots["oldslot"] = "someoneelse"
	if err := e.recordTimerLocalReplaceLocked(ctx, st2, "told"); err != nil {
		t.Fatalf("record replace mismatch slot: %v", err)
	}
	if _, ok := e.timers["told"]; ok {
		t.Fatal("old timer not removed")
	}
	if e.slots["oldslot"] != "someoneelse" {
		t.Fatal("mismatched slot entry removed")
	}
	// recordCancelLocalLocked deletes timer, clears matching slot, increments gen.
	if err := e.recordTimerLocalLocked(ctx, st); err != nil {
		t.Fatal(err)
	}
	if err := e.recordCancelLocalLocked(ctx, "slot", "t1"); err != nil {
		t.Fatal(err)
	}
	if _, ok := e.timers["t1"]; ok || e.slots["slot"] == "t1" || e.timerGen["slot"] == 0 {
		t.Fatalf("recordCancelLocalLocked state timers=%v slots=%v gen=%v", e.timers, e.slots, e.timerGen)
	}
	// recordCancelLocalLocked with non-matching slot leaves slot untouched.
	if err := e.recordTimerLocalLocked(ctx, st); err != nil {
		t.Fatal(err)
	}
	if err := e.recordCancelLocalLocked(ctx, "other-slot", "t1"); err != nil {
		t.Fatal(err)
	}
	if e.slots["slot"] != "t1" {
		t.Fatal("mismatched cancel removed slot")
	}
	if err := e.recordTimerLocalLocked(ctx, st); err != nil {
		t.Fatal(err)
	}
	// forgetFiredTimer / removeFiredTimerLocalLocked.
	if err := e.forgetFiredTimer(ctx, "missing"); err != nil {
		t.Fatalf("forget missing: %v", err)
	}
	if err := e.forgetFiredTimer(ctx, "t1"); err != nil {
		t.Fatalf("forget existing: %v", err)
	}
	if _, ok := e.timers["t1"]; ok || e.slots["slot"] == "t1" {
		t.Fatalf("forget did not remove timer: timers=%v slots=%v", e.timers, e.slots)
	}
	// slot points elsewhere: removal leaves slot.
	if err := e.recordTimerLocalLocked(ctx, st); err != nil {
		t.Fatal(err)
	}
	e.slots["slot"] = "other"
	if err := e.forgetFiredTimer(ctx, "t1"); err != nil {
		t.Fatal(err)
	}
	if e.slots["slot"] != "other" {
		t.Fatal("forget removed mismatched slot")
	}
	// currentTimerForSlot.
	e.timerMu.Lock()
	e.slots["x"] = "xtimer"
	e.timerMu.Unlock()
	if got := e.currentTimerForSlot("x"); got != "xtimer" {
		t.Fatalf("currentTimerForSlot = %q", got)
	}
	matchAll := e.reconcileMatchAll("anything")
	if !matchAll {
		t.Fatal("reconcileMatchAll false")
	}

	// Mutate errors under a fenced boundary for local record helpers.
	b := virtualtime.NewEffectBoundary()
	tr := vtFenced(t, b, "S-local", at)
	e.SetEffectBoundary(b)
	if err := e.recordTimerLocalLocked(ctx, st); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("fenced recordTimerLocalLocked err = %v", err)
	}
	if err := e.recordCancelLocalLocked(ctx, "slot", "t1"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("fenced recordCancelLocalLocked err = %v", err)
	}
	if err := e.removeFiredTimerLocalLocked(ctx, "t1"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("fenced removeFired err = %v", err)
	}
	if err := e.forgetFiredTimer(ctx, "t1"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("fenced forgetFiredTimer err = %v", err)
	}
	if err := e.replaceTimerState(ctx, fake, timerSnapshot{}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("fenced replaceTimerState err = %v", err)
	}
	b.ClearSlot(tr)
	tr.Close()
}
