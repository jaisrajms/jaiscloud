package table

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	dynamostore "jaiscloud/internal/aws/store/dynamodb"
	streamstore "jaiscloud/internal/aws/store/stream"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

type fakeTTLVirtualClient struct {
	mu           sync.Mutex
	registers    []virtualtime.TimerRegisterRequest
	cancels      []string
	registerErr  error
	cancelErr    error
	registerHook func(virtualtime.TimerRegisterRequest) error
	cancelHook   func(string) error
	boundary     *virtualtime.EffectBoundary
	pending      map[string]virtualtime.Timer
}

func newFakeTTLVirtualClient(boundary *virtualtime.EffectBoundary) *fakeTTLVirtualClient {
	return &fakeTTLVirtualClient{boundary: boundary, pending: make(map[string]virtualtime.Timer)}
}

func (f *fakeTTLVirtualClient) RegisterTimer(_ context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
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
	f.pending[tm.TimerID] = tm
	return &virtualtime.TimerRegisterResponse{
		ProtocolVersion: virtualtime.ProtocolVersion, WorldID: "w", Epoch: "E1",
		ParticipantID: "p1", Incarnation: "I1", Timer: tm, State: "pending", LeaseToken: tm.LeaseToken,
	}, nil
}

func (f *fakeTTLVirtualClient) CancelTimer(_ context.Context, timerID string) (*virtualtime.TimerCancelResponse, error) {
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
	delete(f.pending, timerID)
	return &virtualtime.TimerCancelResponse{TimerID: timerID, State: "canceled"}, nil
}

func (f *fakeTTLVirtualClient) Boundary() *virtualtime.EffectBoundary { return f.boundary }

func (f *fakeTTLVirtualClient) PendingTimers() []virtualtime.Timer {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]virtualtime.Timer, 0, len(f.pending))
	for _, t := range f.pending {
		out = append(out, t)
	}
	return out
}

func (f *fakeTTLVirtualClient) registersCopy() []virtualtime.TimerRegisterRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]virtualtime.TimerRegisterRequest(nil), f.registers...)
}

func (f *fakeTTLVirtualClient) cancelsCopy() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.cancels...)
}

func (f *fakeTTLVirtualClient) setRegisterErr(err error) {
	f.mu.Lock()
	f.registerErr = err
	f.mu.Unlock()
}

func (f *fakeTTLVirtualClient) setCancelErr(err error) {
	f.mu.Lock()
	f.cancelErr = err
	f.mu.Unlock()
}

func ttlFixedClock(t *testing.T, at time.Time) {
	t.Helper()
	clock.SetGlobalClock(clock.FixedClock{T: at})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
}

func ttlBoundTracker(t *testing.T, slot string, at time.Time) (*virtualtime.VirtualTaskTracker, *virtualtime.EffectBoundary) {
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

func ttlWakeTracked(t *testing.T, tr *virtualtime.VirtualTaskTracker, w *TTLWorker, wake virtualtime.WakeEvent) virtualtime.WakeResult {
	t.Helper()
	var res virtualtime.WakeResult
	var err error
	trackErr := tr.TrackKind(context.Background(), virtualtime.TaskWake, "ttl-wake", func(ctx context.Context) error {
		res, err = w.HandleVirtualWake(ctx, wake)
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

func newTTLFixture(t *testing.T, expirySecs ...int64) (*TTLWorker, *store.MemoryResourceStore, *dynamostore.MemoryDynamoDBItemStore, *streamstore.MemoryStreamStore, time.Time) {
	t.Helper()
	base := time.Unix(1700000000, 0).UTC()
	ttlFixedClock(t, base)
	res := store.NewMemoryResourceStore()
	items := dynamostore.NewMemoryDynamoDBItemStore()
	streams := streamstore.NewMemoryStreamStore()
	streams.Enable("orders", "arn:aws:dynamodb:us-east-1:000000000000:table/orders/stream/1")
	ts := tableSchema{
		TableName: "orders", TableArn: "arn:aws:dynamodb:us-east-1:000000000000:table/orders",
		TableStatus: "ACTIVE", TTLSpec: &TTLSpecification{AttributeName: "expiry", Enabled: true},
		StreamEnabled: true, StreamViewType: "OLD_IMAGE",
	}
	data, _ := json.Marshal(ts)
	if err := res.Create(context.Background(), "000000000000", "us-east-1", store.ResourceEntry{Type: "dynamodb_tables", ID: "orders", Data: data}); err != nil {
		t.Fatalf("create table: %v", err)
	}
	for i, exp := range expirySecs {
		item := map[string]any{
			"id":     map[string]any{"S": string(rune('a' + i))},
			"expiry": map[string]any{"N": strings.TrimSpace(formatInt(exp))},
		}
		if _, err := items.PutItem(context.Background(), "000000000000", "us-east-1", "orders", dynamostore.MemoryItemPKHash(item), item, dynamostore.ConditionSpec{}); err != nil {
			t.Fatalf("put item: %v", err)
		}
	}
	w := NewTTLWorker(res, items, streams, "aws", "us-east-1", "000000000000", time.Hour)
	t.Cleanup(func() { w.Shutdown() })
	return w, res, items, streams, base
}

func formatInt(v int64) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func TestVirtualTTLReconcileSweepSlotTimeAndDuplicate(t *testing.T) {
	base := time.Unix(1700000000, 0).UTC()
	w, _, items, streams, _ := newTTLFixture(t, 1700000010, 1700000030, 1700000010)
	fake := newFakeTTLVirtualClient(nil)
	if err := w.setVirtualTimerClient(context.Background(), fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	regs := fake.registersCopy()
	if len(regs) != 1 {
		t.Fatalf("registers = %d, want 1", len(regs))
	}
	first := regs[0]
	if first.OwnerID != "aws-dynamodb-ttl" || first.Kind != ttlVirtualTimerKind {
		t.Fatalf("timer owner/kind = %s/%s", first.OwnerID, first.Kind)
	}
	wantDue := base.Add(10 * time.Second)
	if !first.DueTime.Time.Equal(wantDue) {
		t.Fatalf("due = %v, want %v", first.DueTime.Time, wantDue)
	}
	if first.TimerID != ttlTimerIDFor("orders", wantDue) {
		t.Fatalf("timer id = %q, want deterministic %q", first.TimerID, ttlTimerIDFor("orders", wantDue))
	}
	if err := w.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(fake.registersCopy()) != 1 {
		t.Fatalf("idempotent reconcile registered extra timers: %d", len(fake.registersCopy()))
	}

	slot := base.Add(10 * time.Second)
	clock.SetGlobalClock(clock.FixedClock{T: slot})
	tr, b := ttlBoundTracker(t, "S1", slot)
	w.SetEffectBoundary(b)
	wake := virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: first.TimerID, LeaseToken: "lease-" + first.TimerID,
		DueTime: virtualtime.NewTimestamp(first.DueTime.Time), SlotTime: virtualtime.NewTimestamp(slot),
	}
	res := ttlWakeTracked(t, tr, w, wake)
	if res.Result != virtualtime.AckOK {
		t.Fatalf("wake result = %+v, want ok", res)
	}
	itemsLeft, _, _, _ := items.Scan(context.Background(), "", "", "orders", dynamostore.ScanSpec{})
	if len(itemsLeft) != 1 {
		t.Fatalf("items left = %d, want 1 (only future expiry)", len(itemsLeft))
	}
	if got := itemsLeft[0]["expiry"].(map[string]any)["N"]; got != "1700000030" {
		t.Fatalf("survivor expiry = %v, want 1700000030", got)
	}
	records, _ := streams.GetRecords("orders", -1)
	if len(records) != 2 {
		t.Fatalf("stream records = %d, want 2", len(records))
	}
	for _, r := range records {
		if r.EventName != "REMOVE" || !r.ApproximateCreationDateTime.Equal(slot) {
			t.Fatalf("record = %+v, want REMOVE at slot %v", r, slot)
		}
		if r.UserIdentity == nil || r.UserIdentity.PrincipalId != "dynamodb.amazonaws.com" {
			t.Fatalf("record user identity = %+v", r.UserIdentity)
		}
	}
	regs = fake.registersCopy()
	if len(regs) != 2 {
		t.Fatalf("registers after wake = %d, want 2", len(regs))
	}
	next := regs[1]
	wantNext := base.Add(30 * time.Second)
	if !next.DueTime.Time.Equal(wantNext) {
		t.Fatalf("next due = %v, want %v", next.DueTime.Time, wantNext)
	}
	if len(res.CascadedTimerIDs) != 1 || res.CascadedTimerIDs[0] != next.TimerID {
		t.Fatalf("cascaded = %v, want [%s]", res.CascadedTimerIDs, next.TimerID)
	}

	// Duplicate replay is idempotent: no extra delete/stream/register.
	resDup := ttlWakeTracked(t, tr, w, wake)
	if resDup.Result != virtualtime.AckOK || len(fake.registersCopy()) != 2 {
		t.Fatalf("duplicate wake changed state: result=%+v registers=%d", resDup, len(fake.registersCopy()))
	}
	records, _ = streams.GetRecords("orders", -1)
	if len(records) != 2 {
		t.Fatalf("duplicate wake appended stream records: %d", len(records))
	}
	// Stale replay with a fresh wake id for the old occurrence is a no-op.
	resStale := ttlWakeTracked(t, tr, w, virtualtime.WakeEvent{
		WakeID: "W1-stale", SlotID: "S1", TimerID: first.TimerID, LeaseToken: "lease-" + first.TimerID,
		DueTime: virtualtime.NewTimestamp(first.DueTime.Time), SlotTime: virtualtime.NewTimestamp(slot),
	})
	if resStale.Result != virtualtime.AckOK || len(fake.registersCopy()) != 2 {
		t.Fatalf("stale replay = %+v registers=%d, want ok/no change", resStale, len(fake.registersCopy()))
	}
	if tr.Poisoned() {
		t.Fatalf("tracker poisoned unexpectedly: %+v", tr.Snapshot())
	}
	if !tr.Quiescent() {
		t.Fatalf("tracker not quiescent: %+v", tr.Snapshot())
	}

	// Next expiry slot removes the remaining item.
	slot2 := base.Add(30 * time.Second)
	clock.SetGlobalClock(clock.FixedClock{T: slot2})
	tr2, b2 := ttlBoundTracker(t, "S2", slot2)
	w.SetEffectBoundary(b2)
	res2 := ttlWakeTracked(t, tr2, w, virtualtime.WakeEvent{
		WakeID: "W2", SlotID: "S2", TimerID: next.TimerID, LeaseToken: "lease-" + next.TimerID,
		DueTime: virtualtime.NewTimestamp(next.DueTime.Time), SlotTime: virtualtime.NewTimestamp(slot2),
	})
	if res2.Result != virtualtime.AckOK || len(res2.CascadedTimerIDs) != 0 {
		t.Fatalf("second wake = %+v, want ok no cascade", res2)
	}
	itemsLeft, _, _, _ = items.Scan(context.Background(), "", "", "orders", dynamostore.ScanSpec{})
	if len(itemsLeft) != 0 {
		t.Fatalf("items left after second wake = %d, want 0", len(itemsLeft))
	}
	records, _ = streams.GetRecords("orders", -1)
	if len(records) != 3 || !records[2].ApproximateCreationDateTime.Equal(slot2) {
		t.Fatalf("stream after second wake = %+v", records)
	}
}

func TestVirtualTTLUntrackedWakePoisonsAndLeavesItems(t *testing.T) {
	w, _, items, streams, base := newTTLFixture(t, 1700000010)
	fake := newFakeTTLVirtualClient(nil)
	if err := w.setVirtualTimerClient(context.Background(), fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	first := fake.registersCopy()[0]
	slot := base.Add(10 * time.Second)
	clock.SetGlobalClock(clock.FixedClock{T: slot})
	tr, b := ttlBoundTracker(t, "S1", slot)
	w.SetEffectBoundary(b)
	res, err := w.HandleVirtualWake(context.Background(), virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: first.TimerID, LeaseToken: "lease-" + first.TimerID,
		DueTime: virtualtime.NewTimestamp(first.DueTime.Time), SlotTime: virtualtime.NewTimestamp(slot),
	})
	if err != nil {
		t.Fatalf("HandleVirtualWake: %v", err)
	}
	if res.Result != virtualtime.AckIncomplete {
		t.Fatalf("untracked wake result = %+v, want incomplete", res)
	}
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("tracker = %+v, want poisoned", tr.Snapshot())
	}
	itemsLeft, _, _, _ := items.Scan(context.Background(), "", "", "orders", dynamostore.ScanSpec{})
	if len(itemsLeft) != 1 {
		t.Fatalf("untracked wake deleted items: %d left", len(itemsLeft))
	}
	records, _ := streams.GetRecords("orders", -1)
	if len(records) != 0 {
		t.Fatalf("untracked wake appended stream records: %d", len(records))
	}
}

func TestVirtualTTLAttachReconcileFailureRollsBack(t *testing.T) {
	w, _, _, _, base := newTTLFixture(t, 1700000010)
	fake := newFakeTTLVirtualClient(nil)
	fake.setRegisterErr(errors.New("authority unavailable"))
	err := w.setVirtualTimerClient(context.Background(), fake)
	if err == nil {
		t.Fatal("attach succeeded despite register failure")
	}
	if w.virtualClient() == nil {
		t.Fatal("virtual client not installed after failed initial reconcile")
	}
	if len(fake.registersCopy()) != 0 {
		t.Fatalf("failed register recorded: %d", len(fake.registersCopy()))
	}
	w.vtMu.Lock()
	timerCount := len(w.timers)
	w.vtMu.Unlock()
	if timerCount != 0 {
		t.Fatalf("phantom local timers = %d", timerCount)
	}
	fake.setRegisterErr(nil)
	if err := w.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("retry reconcile: %v", err)
	}
	regs := fake.registersCopy()
	if len(regs) != 1 || !regs[0].DueTime.Time.Equal(base.Add(10*time.Second)) {
		t.Fatalf("retry registers = %+v", regs)
	}
}

func TestVirtualTTLDetachCancelFailureKeepsOldClient(t *testing.T) {
	w, _, _, _, _ := newTTLFixture(t, 1700000010)
	fake := newFakeTTLVirtualClient(nil)
	if err := w.setVirtualTimerClient(context.Background(), fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	fake.setCancelErr(errors.New("cancel failed"))
	if err := w.setVirtualTimerClient(context.Background(), nil); err == nil {
		t.Fatal("detach succeeded despite cancel failure")
	}
	if w.virtualClient() != fake {
		t.Fatal("detach cancel failure lost old client")
	}
	w.vtMu.Lock()
	count := len(w.timers)
	w.vtMu.Unlock()
	if count != 1 {
		t.Fatalf("local timers = %d, want 1 preserved", count)
	}
}

func TestTTLDefaultSweepNowUnchanged(t *testing.T) {
	w, _, items, streams, base := newTTLFixture(t, 1700000010, 1700000030)
	clock.SetGlobalClock(clock.FixedClock{T: base.Add(10 * time.Second)})
	w.SweepNow(context.Background())
	itemsLeft, _, _, _ := items.Scan(context.Background(), "", "", "orders", dynamostore.ScanSpec{})
	if len(itemsLeft) != 1 {
		t.Fatalf("items left = %d, want 1", len(itemsLeft))
	}
	records, _ := streams.GetRecords("orders", -1)
	if len(records) != 1 || records[0].EventName != "REMOVE" {
		t.Fatalf("stream records = %+v, want one REMOVE", records)
	}
}

type faultDeleteItemStore struct {
	dynamostore.DynamoDBItemStore
	fail bool
}

func (f *faultDeleteItemStore) DeleteItem(ctx context.Context, account, region, table, pkHash string, cond dynamostore.ConditionSpec) (map[string]any, error) {
	if f.fail {
		return nil, errors.New("injected delete item failure")
	}
	return f.DynamoDBItemStore.DeleteItem(ctx, account, region, table, pkHash, cond)
}

func TestVirtualTTLDeleteItemFailureReturnsIncompleteWithoutStreamRemove(t *testing.T) {
	w, res, items, streams, base := newTTLFixture(t, 1700000010)
	fault := &faultDeleteItemStore{DynamoDBItemStore: items}
	w2 := NewTTLWorker(res, fault, streams, "aws", "us-east-1", "000000000000", time.Hour)
	t.Cleanup(func() { w2.Shutdown() })
	fake := newFakeTTLVirtualClient(nil)
	if err := w2.setVirtualTimerClient(context.Background(), fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	first := fake.registersCopy()[0]
	fault.fail = true
	slot := base.Add(10 * time.Second)
	tr, b := ttlBoundTracker(t, "S1", slot)
	w2.SetEffectBoundary(b)
	resw := ttlWakeTracked(t, tr, w2, virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: first.TimerID, LeaseToken: "lease-" + first.TimerID,
		DueTime: virtualtime.NewTimestamp(first.DueTime.Time), SlotTime: virtualtime.NewTimestamp(slot),
	})
	if resw.Result != virtualtime.AckIncomplete {
		t.Fatalf("delete failure wake = %+v, want incomplete", resw)
	}
	left, _, _, _ := items.Scan(context.Background(), "", "", "orders", dynamostore.ScanSpec{})
	if len(left) != 1 {
		t.Fatalf("failed delete removed item: %d left", len(left))
	}
	records, _ := streams.GetRecords("orders", -1)
	if len(records) != 0 {
		t.Fatalf("failed delete appended stream records: %+v", records)
	}
	_ = w
}

func TestVirtualTTLSweepNowNoOpInVirtualMode(t *testing.T) {
	w, _, items, streams, base := newTTLFixture(t, 1700000010)
	fake := newFakeTTLVirtualClient(nil)
	if err := w.setVirtualTimerClient(context.Background(), fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	clock.SetGlobalClock(clock.FixedClock{T: base.Add(10 * time.Second)})
	w.SweepNow(context.Background())
	left, _, _, _ := items.Scan(context.Background(), "", "", "orders", dynamostore.ScanSpec{})
	if len(left) != 1 {
		t.Fatalf("virtual-mode SweepNow mutated items: %d left", len(left))
	}
	records, _ := streams.GetRecords("orders", -1)
	if len(records) != 0 {
		t.Fatalf("virtual-mode SweepNow appended stream records: %+v", records)
	}
}

func TestVirtualTTLResetVirtualStateClearsAndSurfacesCancelFailure(t *testing.T) {
	w, _, _, _, _ := newTTLFixture(t, 1700000010)
	fake := newFakeTTLVirtualClient(nil)
	if err := w.setVirtualTimerClient(context.Background(), fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	old := fake.registersCopy()
	if len(old) != 1 {
		t.Fatalf("registers = %d, want 1", len(old))
	}
	fake.setCancelErr(errors.New("injected cancel failure"))
	if err := w.ResetVirtualState(context.Background()); err == nil {
		t.Fatal("ResetVirtualState succeeded despite cancel failure")
	}
	if len(fake.PendingTimers()) != 1 {
		t.Fatalf("pending after failed reset = %d, want 1", len(fake.PendingTimers()))
	}
	fake.setCancelErr(nil)
	if err := w.ResetVirtualState(context.Background()); err != nil {
		t.Fatalf("ResetVirtualState retry: %v", err)
	}
	if len(fake.PendingTimers()) != 0 || len(fake.cancelsCopy()) != 1 {
		t.Fatalf("after reset pending=%d cancels=%d, want 0/1", len(fake.PendingTimers()), len(fake.cancelsCopy()))
	}
	w.vtMu.Lock()
	localTimers, handled := len(w.timers), len(w.handled)
	w.vtMu.Unlock()
	if localTimers != 0 || handled != 0 {
		t.Fatalf("local state after reset timers=%d handled=%d, want 0/0", localTimers, handled)
	}
	if err := w.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("reconcile after reset: %v", err)
	}
	regs := fake.registersCopy()
	if len(regs) != 2 {
		t.Fatalf("registers after reconcile = %d, want 2", len(regs))
	}
	if regs[1].IdempotencyKey == old[0].IdempotencyKey {
		t.Fatalf("post-reset timer reused canceled idempotency key %q", regs[1].IdempotencyKey)
	}
	if len(fake.PendingTimers()) != 1 {
		t.Fatalf("pending after reconcile = %d, want 1", len(fake.PendingTimers()))
	}
}
