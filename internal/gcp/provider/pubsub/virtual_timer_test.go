package pubsub

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/crypto"
	pubsubcore "jaiscloud/internal/gcp/service/pubsub"
	kmsstore "jaiscloud/internal/gcp/store/kms"
	pubsubstore "jaiscloud/internal/gcp/store/pubsub"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

type providerVTClient struct {
	mu          sync.Mutex
	registers   []virtualtime.TimerRegisterRequest
	cancels     []string
	registerErr error
	cancelErr   error
	boundary    *virtualtime.EffectBoundary
	visible     time.Time
	limits      virtualtime.Limits
}

func (f *providerVTClient) RegisterTimer(_ context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.registerErr != nil {
		return nil, f.registerErr
	}
	cp := req
	cp.Payload = append(json.RawMessage(nil), req.Payload...)
	f.registers = append(f.registers, cp)
	return &virtualtime.TimerRegisterResponse{
		ProtocolVersion: virtualtime.ProtocolVersion, WorldID: "world-a", Epoch: "E1",
		ParticipantID: "p1", Incarnation: "I1",
		Timer: virtualtime.Timer{
			TimerID: req.TimerID, IdempotencyKey: req.IdempotencyKey, OwnerID: req.OwnerID,
			DueTime: req.DueTime, Kind: req.Kind, Payload: append(json.RawMessage(nil), req.Payload...),
			State: "pending",
		},
		State: "pending", LeaseToken: "lease-" + req.TimerID,
	}, nil
}

func (f *providerVTClient) CancelTimer(_ context.Context, timerID string) (*virtualtime.TimerCancelResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cancelErr != nil {
		return nil, f.cancelErr
	}
	f.cancels = append(f.cancels, timerID)
	return &virtualtime.TimerCancelResponse{
		ProtocolVersion: virtualtime.ProtocolVersion, WorldID: "world-a", Epoch: "E1",
		ParticipantID: "p1", Incarnation: "I1", TimerID: timerID, State: "canceled",
	}, nil
}

func (f *providerVTClient) Boundary() *virtualtime.EffectBoundary {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.boundary
}

func (f *providerVTClient) EffectiveLimits() virtualtime.Limits {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.limits
}
func (f *providerVTClient) setLimits(l virtualtime.Limits) { f.mu.Lock(); f.limits = l; f.mu.Unlock() }
func (f *providerVTClient) VisibleTime() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.visible
}
func (f *providerVTClient) setVisible(t time.Time) { f.mu.Lock(); f.visible = t; f.mu.Unlock() }
func (f *providerVTClient) registersCopy() []virtualtime.TimerRegisterRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]virtualtime.TimerRegisterRequest, len(f.registers))
	copy(out, f.registers)
	return out
}
func (f *providerVTClient) cancelsCopy() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.cancels...)
}
func (f *providerVTClient) setRegisterErr(err error) { f.mu.Lock(); f.registerErr = err; f.mu.Unlock() }
func (f *providerVTClient) setCancelErr(err error)   { f.mu.Lock(); f.cancelErr = err; f.mu.Unlock() }

func providerVTWake(timerID string, due time.Time) virtualtime.WakeEvent {
	return virtualtime.WakeEvent{WakeID: "W-" + timerID, SlotID: "S1", TimerID: timerID,
		LeaseToken: "lease", DueTime: virtualtime.NewTimestamp(due), SlotTime: virtualtime.NewTimestamp(due)}
}

func newVTProvider(t *testing.T) (*Provider, *store.MemoryResourceStore, *pubsubstore.MemoryMessages) {
	t.Helper()
	resources := store.NewMemoryResourceStore()
	messages := pubsubstore.NewMemoryMessages()
	p := New(resources, messages, crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore()))
	return p, resources, messages
}

func createVTTopicAndSub(t *testing.T, p *Provider, subID string, body map[string]any) *pubsubcore.ExpirationEngine {
	t.Helper()
	ctx := context.Background()
	if _, err := p.TopicCreate(ctx, newNR(map[string]any{"name": "topics/t"})); err != nil {
		t.Fatalf("topic create: %v", err)
	}
	b := map[string]any{"topic": "projects/proj/topics/t"}
	for k, v := range body {
		b[k] = v
	}
	if _, err := p.SubscriptionCreate(ctx, newNR(map[string]any{"name": "subscriptions/" + subID, "body": b})); err != nil {
		t.Fatalf("subscription create: %v", err)
	}
	return p.ExpirationEngine()
}

func TestProviderVirtualSubscriptionExpirationTimerWakeAndDuplicate(t *testing.T) {
	ctx := context.Background()
	p, _, messages := newVTProvider(t)
	fake := &providerVTClient{}
	p.setVirtualTimerClient(fake)
	t0 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: t0})
	defer clock.SetGlobalClock(nil)
	p.TrackProject("proj")

	if _, err := p.TopicCreate(ctx, newNR(map[string]any{"name": "topics/t"})); err != nil {
		t.Fatal(err)
	}
	created, err := p.SubscriptionCreate(ctx, newNR(map[string]any{
		"name": "subscriptions/virt-sub",
		"body": map[string]any{"topic": "projects/proj/topics/t", "expirationPolicy": map[string]any{"ttl": "86400s"}},
	}))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, ok := created.Data["_jaiscloudExpirationDue"]; ok {
		t.Fatalf("internal expiration metadata leaked in response: %v", created.Data)
	}
	regs := fake.registersCopy()
	if len(regs) != 1 {
		t.Fatalf("registers = %d, want 1", len(regs))
	}
	due := t0.Add(24 * time.Hour)
	r := regs[0]
	if r.OwnerID != pubsubcore.TimerOwnerID || r.Kind != pubsubcore.TimerKindSubscriptionExpire || !r.DueTime.Time.Equal(due) {
		t.Fatalf("timer = %+v, want owner=%s kind=%s due=%v", r, pubsubcore.TimerOwnerID, pubsubcore.TimerKindSubscriptionExpire, due)
	}
	if want := pubsubcore.SubscriptionExpireTimerID("proj", "virt-sub", due); r.TimerID != want {
		t.Fatalf("timer id = %q, want %q", r.TimerID, want)
	}
	get, err := p.SubscriptionGet(ctx, newNR(map[string]any{"name": "subscriptions/virt-sub"}))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := get.Data["_jaiscloudExpirationDue"]; ok {
		t.Fatalf("internal expiration metadata leaked in get: %v", get.Data)
	}
	if _, err := p.TopicPublish(ctx, newNR(map[string]any{
		"name": "topics/t", "body": map[string]any{"messages": []any{map[string]any{"data": "aGk="}}},
	})); err != nil {
		t.Fatal(err)
	}
	if msgs, _ := messages.List(ctx, "virt-sub"); len(msgs) != 1 {
		t.Fatalf("backlog = %d, want 1", len(msgs))
	}

	clock.SetGlobalClock(clock.FixedClock{T: due})
	res, err := p.HandleVirtualWake(ctx, providerVTWake(r.TimerID, due))
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("wake = %+v, %v", res, err)
	}
	if _, err := p.SubscriptionGet(ctx, newNR(map[string]any{"name": "subscriptions/virt-sub"})); err == nil {
		t.Fatal("expired subscription still present")
	}
	if msgs, _ := messages.List(ctx, "virt-sub"); len(msgs) != 0 {
		t.Fatalf("expired backlog = %d, want 0", len(msgs))
	}
	res, err = p.HandleVirtualWake(ctx, providerVTWake(r.TimerID, due))
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("duplicate wake = %+v, %v", res, err)
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("duplicate wake registered timers: %d", got)
	}
}

func TestProviderVirtualExpirationAbsentPolicyAndDefaultRegression(t *testing.T) {
	ctx := context.Background()
	p, _, _ := newVTProvider(t)
	fake := &providerVTClient{}
	p.setVirtualTimerClient(fake)
	t0 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: t0})
	defer clock.SetGlobalClock(nil)

	// Empty expirationPolicy means never expire: no timer.
	createVTTopicAndSub(t, p, "never", map[string]any{"expirationPolicy": map[string]any{}})
	if got := len(fake.registersCopy()); got != 0 {
		t.Fatalf("never-expire subscription registered %d timers, want 0", got)
	}

	// Default wall mode: metadata only, no timers and no expiration deletion.
	p2, _, _ := newVTProvider(t)
	clock.SetGlobalClock(clock.FixedClock{T: t0})
	if _, err := p2.TopicCreate(ctx, newNR(map[string]any{"name": "topics/t"})); err != nil {
		t.Fatal(err)
	}
	if _, err := p2.SubscriptionCreate(ctx, newNR(map[string]any{
		"name": "subscriptions/lazy",
		"body": map[string]any{"topic": "projects/proj/topics/t", "expirationPolicy": map[string]any{"ttl": "86400s"}},
	})); err != nil {
		t.Fatal(err)
	}
	clock.SetGlobalClock(clock.FixedClock{T: t0.Add(48 * time.Hour)})
	if _, err := p2.SubscriptionGet(ctx, newNR(map[string]any{"name": "subscriptions/lazy"})); err != nil {
		t.Fatalf("default-mode subscription expired/exists check: %v", err)
	}
}

func TestProviderVirtualExpirationUpdateDeleteAndRollback(t *testing.T) {
	ctx := context.Background()
	p, resources, _ := newVTProvider(t)
	fake := &providerVTClient{}
	p.setVirtualTimerClient(fake)
	t0 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: t0})
	defer clock.SetGlobalClock(nil)

	if _, err := p.TopicCreate(ctx, newNR(map[string]any{"name": "topics/t"})); err != nil {
		t.Fatal(err)
	}
	fake.setRegisterErr(errors.New("authority down"))
	if _, err := p.SubscriptionCreate(ctx, newNR(map[string]any{
		"name": "subscriptions/rollback",
		"body": map[string]any{"topic": "projects/proj/topics/t", "expirationPolicy": map[string]any{"ttl": "86400s"}},
	})); err == nil {
		t.Fatal("create with timer failure succeeded")
	}
	entries, _ := resources.List(ctx, "proj", store.GlobalRegion, rtSubscription, "")
	if len(entries) != 0 {
		t.Fatalf("rolled-back create left %d subscriptions", len(entries))
	}

	fake.setRegisterErr(nil)
	fake.registers = nil
	fake.cancels = nil
	if _, err := p.SubscriptionCreate(ctx, newNR(map[string]any{
		"name": "subscriptions/upd",
		"body": map[string]any{"topic": "projects/proj/topics/t", "expirationPolicy": map[string]any{"ttl": "86400s"}},
	})); err != nil {
		t.Fatal(err)
	}
	regs := fake.registersCopy()
	if len(regs) != 1 {
		t.Fatalf("registers = %d, want 1", len(regs))
	}
	// Labels-only update must not drift the deadline or register a timer.
	if _, err := p.SubscriptionUpdate(ctx, newNR(map[string]any{
		"name": "subscriptions/upd", "body": map[string]any{"updateMask": "labels", "subscription": map[string]any{"labels": map[string]any{"a": "b"}}},
	})); err != nil {
		t.Fatal(err)
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("labels update registered extra timers: %d", got)
	}
	// Updating expirationPolicy replaces the timer and cancels the old one.
	if _, err := p.SubscriptionUpdate(ctx, newNR(map[string]any{
		"name": "subscriptions/upd", "body": map[string]any{"updateMask": "expirationPolicy", "subscription": map[string]any{"expirationPolicy": map[string]any{"ttl": "172800s"}}},
	})); err != nil {
		t.Fatal(err)
	}
	regs = fake.registersCopy()
	if len(regs) != 2 {
		t.Fatalf("registers after update = %d, want 2", len(regs))
	}
	if want := pubsubcore.SubscriptionExpireTimerID("proj", "upd", t0.Add(48*time.Hour)); regs[1].TimerID != want {
		t.Fatalf("replacement timer = %q, want %q", regs[1].TimerID, want)
	}
	if cancels := fake.cancelsCopy(); len(cancels) != 1 || cancels[0] != regs[0].TimerID {
		t.Fatalf("cancels = %v, want old %s", cancels, regs[0].TimerID)
	}
	// Failed renewal rolls the resource back; failed delete leaves subscription.
	fake.setRegisterErr(errors.New("authority down"))
	if _, err := p.SubscriptionUpdate(ctx, newNR(map[string]any{
		"name": "subscriptions/upd", "body": map[string]any{"updateMask": "expirationPolicy", "subscription": map[string]any{"expirationPolicy": map[string]any{"ttl": "259200s"}}},
	})); err == nil {
		t.Fatal("update with timer failure succeeded")
	}
	get, err := p.SubscriptionGet(ctx, newNR(map[string]any{"name": "subscriptions/upd"}))
	if err != nil {
		t.Fatal(err)
	}
	if ttl, _ := get.Data["expirationPolicy"].(map[string]any)["ttl"].(string); ttl != "172800s" {
		t.Fatalf("rollback left ttl %q, want 172800s", ttl)
	}
	fake.setRegisterErr(nil)
	fake.setCancelErr(errors.New("cannot cancel"))
	if _, err := p.SubscriptionDelete(ctx, newNR(map[string]any{"name": "subscriptions/upd"})); err == nil {
		t.Fatal("delete with timer cancel failure succeeded")
	}
	if _, err := p.SubscriptionGet(ctx, newNR(map[string]any{"name": "subscriptions/upd"})); err != nil {
		t.Fatalf("failed delete removed subscription: %v", err)
	}
	fake.setCancelErr(nil)
	if _, err := p.SubscriptionDelete(ctx, newNR(map[string]any{"name": "subscriptions/upd"})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.SubscriptionGet(ctx, newNR(map[string]any{"name": "subscriptions/upd"})); err == nil {
		t.Fatal("deleted subscription still present")
	}
}

func TestProviderVirtualReconcileRestoredOverdueAndFuture(t *testing.T) {
	ctx := context.Background()
	p, resources, _ := newVTProvider(t)
	t0 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: t0})
	defer clock.SetGlobalClock(nil)
	if _, err := p.TopicCreate(ctx, newNR(map[string]any{"name": "topics/t"})); err != nil {
		t.Fatal(err)
	}
	seed := func(id, ttl string) {
		meta := map[string]any{
			"name": "projects/proj/subscriptions/" + id, "topic": "projects/proj/topics/t",
			"expirationPolicy": map[string]any{"ttl": ttl}, "state": "ACTIVE",
		}
		data, _ := json.Marshal(meta)
		if err := resources.Create(ctx, "proj", store.GlobalRegion, store.ResourceEntry{Type: rtSubscription, ID: id, Data: data}); err != nil {
			t.Fatal(err)
		}
	}
	seed("overdue", "86400s")
	seed("future", "259200s")
	fake := &providerVTClient{}
	fake.setVisible(t0.Add(48 * time.Hour))
	if err := p.SetVirtualTimerClientContext(ctx, fake); err != nil {
		t.Fatalf("attach reconcile: %v", err)
	}
	if _, err := p.SubscriptionGet(ctx, newNR(map[string]any{"name": "subscriptions/overdue"})); err == nil {
		t.Fatal("overdue restored subscription not expired by reconcile")
	}
	if _, err := p.SubscriptionGet(ctx, newNR(map[string]any{"name": "subscriptions/future"})); err != nil {
		t.Fatalf("future subscription deleted: %v", err)
	}
	regs := fake.registersCopy()
	if len(regs) != 1 {
		t.Fatalf("registers = %d, want 1 future timer", len(regs))
	}
	if want := pubsubcore.SubscriptionExpireTimerID("proj", "future", t0.Add(72*time.Hour)); regs[0].TimerID != want {
		t.Fatalf("future timer = %q, want %q", regs[0].TimerID, want)
	}
	if err := p.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatal(err)
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("second reconcile registered duplicates: %d", got)
	}
}

func TestProviderVirtualGuardFenceAndTrackedWakeQuiescence(t *testing.T) {
	ctx := context.Background()
	p, _, _ := newVTProvider(t)
	fake := &providerVTClient{}
	p.setVirtualTimerClient(fake)
	t0 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: t0})
	defer clock.SetGlobalClock(nil)
	eng := createVTTopicAndSub(t, p, "guarded", map[string]any{"expirationPolicy": map[string]any{"ttl": "86400s"}})
	_ = eng
	regs := fake.registersCopy()
	if len(regs) != 1 {
		t.Fatalf("registers = %d, want 1", len(regs))
	}
	due := t0.Add(24 * time.Hour)
	boundary := virtualtime.NewEffectBoundary()
	p.SetEffectBoundary(boundary)

	// Fenced CRUD is denied cleanly (AdvanceInProgress) without poisoning.
	crud := virtualtime.NewVirtualTaskTracker("S-crud", due)
	boundary.BindSlot(crud)
	if _, err := p.SubscriptionCreate(ctx, newNR(map[string]any{
		"name": "subscriptions/blocked", "body": map[string]any{"topic": "projects/proj/topics/t"},
	})); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced create error = %v, want AdvanceInProgress", err)
	}
	if crud.Poisoned() || crud.UntrackedMutations() != 0 {
		t.Fatalf("fenced create poisoned tracker: %+v", crud.Snapshot())
	}
	boundary.ClearSlot(crud)
	crud.Close()

	// Tracked wake deletes the subscription and settles quiescently.
	clock.SetGlobalClock(clock.FixedClock{T: due})
	tr := virtualtime.NewVirtualTaskTracker("S-wake", due)
	boundary.BindSlot(tr)
	var wakeRes virtualtime.WakeResult
	if err := tr.TrackKind(ctx, virtualtime.TaskWake, "pubsub-expire", func(tctx context.Context) error {
		var herr error
		wakeRes, herr = p.HandleVirtualWake(tctx, providerVTWake(regs[0].TimerID, due))
		return herr
	}); err != nil {
		t.Fatalf("tracked wake: %v", err)
	}
	if wakeRes.Result != virtualtime.AckOK || !tr.Quiescent() || tr.Poisoned() {
		t.Fatalf("tracked wake result=%+v tracker=%+v", wakeRes, tr.Snapshot())
	}
	if _, err := p.SubscriptionGet(ctx, newNR(map[string]any{"name": "subscriptions/guarded"})); err == nil {
		t.Fatal("tracked wake did not expire subscription")
	}
	boundary.ClearSlot(tr)
	tr.Close()
}

func TestProviderResetVirtualStateCancelsClearsAndAllowsFreshTimer(t *testing.T) {
	ctx := context.Background()
	p, _, _ := newVTProvider(t)
	fake := &providerVTClient{}
	p.setVirtualTimerClient(fake)
	t0 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: t0})
	defer clock.SetGlobalClock(nil)
	p.TrackProject("proj")
	createVTTopicAndSub(t, p, "reset-sub", map[string]any{"expirationPolicy": map[string]any{"ttl": "86400s"}})
	first := fake.registersCopy()
	if len(first) != 1 {
		t.Fatalf("initial registers = %d, want 1", len(first))
	}
	fake.setCancelErr(errors.New("injected cancel failure"))
	if err := p.ResetVirtualState(ctx); err == nil {
		t.Fatal("ResetVirtualState with cancel failure returned nil")
	}
	if len(fake.cancelsCopy()) != 0 {
		t.Fatalf("failed reset canceled: %v", fake.cancelsCopy())
	}
	fake.setCancelErr(nil)
	if err := p.ResetVirtualState(ctx); err != nil {
		t.Fatalf("ResetVirtualState: %v", err)
	}
	if got := len(fake.cancelsCopy()); got != 1 {
		t.Fatalf("cancels = %d, want 1", got)
	}
	if err := p.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatalf("ReconcileVirtualTimers after reset: %v", err)
	}
	regs := fake.registersCopy()
	if len(regs) != 2 || regs[1].IdempotencyKey == first[0].IdempotencyKey {
		t.Fatalf("recreated timer = %+v, want fresh idempotency key", regs)
	}
}
