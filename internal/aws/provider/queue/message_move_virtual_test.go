package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	sqsstore "jaiscloud/internal/aws/store/sqs"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/events"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

type fakeMoveVirtualClient struct {
	mu           sync.Mutex
	registers    []virtualtime.TimerRegisterRequest
	cancels      []string
	registerErr  error
	cancelErr    error
	registerHook func(virtualtime.TimerRegisterRequest) error
	cancelHook   func(string) error
	boundary     *virtualtime.EffectBoundary
	pending      map[string]virtualtime.Timer
	limits       virtualtime.Limits
}

func newFakeMoveVirtualClient(boundary *virtualtime.EffectBoundary) *fakeMoveVirtualClient {
	return &fakeMoveVirtualClient{boundary: boundary, pending: make(map[string]virtualtime.Timer)}
}

func (f *fakeMoveVirtualClient) RegisterTimer(_ context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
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

func (f *fakeMoveVirtualClient) CancelTimer(_ context.Context, timerID string) (*virtualtime.TimerCancelResponse, error) {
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

func (f *fakeMoveVirtualClient) Boundary() *virtualtime.EffectBoundary { return f.boundary }

func (f *fakeMoveVirtualClient) EffectiveLimits() virtualtime.Limits {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.limits
}

func (f *fakeMoveVirtualClient) PendingTimers() []virtualtime.Timer {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]virtualtime.Timer, 0, len(f.pending))
	for _, t := range f.pending {
		out = append(out, t)
	}
	return out
}

func (f *fakeMoveVirtualClient) registersCopy() []virtualtime.TimerRegisterRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]virtualtime.TimerRegisterRequest(nil), f.registers...)
}

func (f *fakeMoveVirtualClient) cancelsCopy() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.cancels...)
}

func (f *fakeMoveVirtualClient) setRegisterErr(err error) {
	f.mu.Lock()
	f.registerErr = err
	f.mu.Unlock()
}

func (f *fakeMoveVirtualClient) setCancelErr(err error) {
	f.mu.Lock()
	f.cancelErr = err
	f.mu.Unlock()
}

func moveFixedClock(t *testing.T, at time.Time) {
	t.Helper()
	clock.SetGlobalClock(clock.FixedClock{T: at})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
}

func moveNR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service: "sqs", Region: "us-east-1", AccountID: "000000000000", Port: 4566,
		Params: params,
		ResourceID: func(resourceType, name string) string {
			return "arn:aws:sqs:us-east-1:000000000000:" + name
		},
	}
}

func moveSetup(t *testing.T, base time.Time) (*QueueProvider, *fakeMoveVirtualClient, *sqsstore.MemoryMessageStore) {
	t.Helper()
	resetMoveTasks()
	t.Cleanup(resetMoveTasks)
	moveFixedClock(t, base)
	rs := store.NewMemoryResourceStore()
	ms := sqsstore.NewMemoryMessageStore()
	t.Cleanup(func() { ms.Reset(context.Background()) })
	p := New(rs, ms, events.NewEventBus())
	fake := newFakeMoveVirtualClient(nil)
	if err := p.setMoveVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatalf("attach move vt: %v", err)
	}
	return p, fake, ms
}

func createMoveQueue(t *testing.T, p *QueueProvider, name string) string {
	t.Helper()
	resp, err := p.Routes()["Queue.CreateQueue"](context.Background(), moveNR(map[string]any{"QueueName": name}))
	if err != nil {
		t.Fatalf("CreateQueue(%s): %v", name, err)
	}
	return resp.Data["QueueUrl"].(string)
}

func sendMoveMessage(t *testing.T, p *QueueProvider, url, body string) {
	t.Helper()
	if _, err := p.Routes()["Queue.SendMessage"](context.Background(), moveNR(map[string]any{
		"QueueUrl": url, "MessageBody": body,
	})); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
}

func messageBodies(t *testing.T, ms *sqsstore.MemoryMessageStore, url string) []string {
	t.Helper()
	msgs, _, err := ms.Peek(context.Background(), "", "", url, 0, 100)
	if err != nil {
		t.Fatalf("Peek: %v", err)
	}
	out := make([]string, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, m.Body)
	}
	return out
}

func moveListStatus(t *testing.T, p *QueueProvider, arn string) (status string, moved float64) {
	t.Helper()
	resp, err := p.Routes()["Queue.ListMessageMoveTasks"](context.Background(), moveNR(map[string]any{"SourceArn": arn}))
	if err != nil {
		t.Fatalf("ListMessageMoveTasks: %v", err)
	}
	results := resp.Data["Results"].([]map[string]any)
	if len(results) == 0 {
		return "", 0
	}
	return results[0]["Status"].(string), float64(results[0]["ApproximateNumberOfMessagesMoved"].(int))
}

func startMoveTask(t *testing.T, p *QueueProvider, srcARN, dstARN string) string {
	t.Helper()
	resp, err := p.Routes()["Queue.StartMessageMoveTask"](context.Background(), moveNR(map[string]any{
		"SourceArn": srcARN, "DestinationArn": dstARN, "MaxNumberOfMessagesPerSecond": 10,
	}))
	if err != nil {
		t.Fatalf("StartMessageMoveTask: %v", err)
	}
	return resp.Data["TaskHandle"].(string)
}

type moveBoundTracker struct {
	tracker  *virtualtime.VirtualTaskTracker
	boundary *virtualtime.EffectBoundary
}

func newMoveBoundTracker(t *testing.T, slot string, at time.Time) *moveBoundTracker {
	t.Helper()
	tr := virtualtime.NewVirtualTaskTracker(slot, at)
	b := virtualtime.NewEffectBoundary()
	b.BindSlot(tr)
	return &moveBoundTracker{tracker: tr, boundary: b}
}

func (bt *moveBoundTracker) close() {
	bt.boundary.ClearSlot(bt.tracker)
	bt.tracker.Close()
}

func (bt *moveBoundTracker) wake(t *testing.T, p *QueueProvider, wake virtualtime.WakeEvent) virtualtime.WakeResult {
	t.Helper()
	var res virtualtime.WakeResult
	var err error
	trackErr := bt.tracker.TrackKind(context.Background(), virtualtime.TaskWake, "move-wake", func(ctx context.Context) error {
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

func TestVirtualMessageMoveCatchUpAndDuplicate(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	p, fake, ms := moveSetup(t, base)
	srcURL := createMoveQueue(t, p, "src")
	dstURL := createMoveQueue(t, p, "dst")
	srcARN := "arn:aws:sqs:us-east-1:000000000000:src"
	dstARN := "arn:aws:sqs:us-east-1:000000000000:dst"
	sendMoveMessage(t, p, srcURL, "one")
	sendMoveMessage(t, p, srcURL, "two")

	handle := startMoveTask(t, p, srcARN, dstARN)
	regs := fake.registersCopy()
	if len(regs) != 1 {
		t.Fatalf("registers = %d, want 1", len(regs))
	}
	first := regs[0]
	if first.OwnerID != "aws-sqs-move" || first.Kind != queueMoveTimerKind {
		t.Fatalf("owner/kind = %s/%s", first.OwnerID, first.Kind)
	}
	wantDue := base.Add(100 * time.Millisecond)
	if !first.DueTime.Time.Equal(wantDue) {
		t.Fatalf("first due = %v, want %v", first.DueTime.Time, wantDue)
	}
	if first.TimerID != queueMoveTimerIDFor(handle, wantDue) {
		t.Fatalf("timer id = %q, want %q", first.TimerID, queueMoveTimerIDFor(handle, wantDue))
	}
	var payload queueMoveTimerPayload
	if err := json.Unmarshal(first.Payload, &payload); err != nil {
		t.Fatalf("payload: %v", err)
	}
	if payload.TaskHandle != handle || payload.MaxPerSecond != 10 || payload.SourceArn != srcARN || payload.DestinationArn != dstARN {
		t.Fatalf("payload = %+v", payload)
	}

	// Step 1 at due time moves exactly one message.
	slot1 := wantDue
	clock.SetGlobalClock(clock.FixedClock{T: slot1})
	bt1 := newMoveBoundTracker(t, "S1", slot1)
	p.SetEffectBoundary(bt1.boundary)
	wake1 := virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: first.TimerID, LeaseToken: "lease-" + first.TimerID,
		DueTime: virtualtime.NewTimestamp(first.DueTime.Time), SlotTime: virtualtime.NewTimestamp(slot1),
	}
	res1 := bt1.wake(t, p, wake1)
	if res1.Result != virtualtime.AckOK {
		t.Fatalf("wake1 = %+v", res1)
	}
	if got := messageBodies(t, ms, srcURL); len(got) != 1 {
		t.Fatalf("source after wake1 = %v, want 1", got)
	}
	if got := messageBodies(t, ms, dstURL); len(got) != 1 {
		t.Fatalf("dest after wake1 = %v, want 1", got)
	}
	regs = fake.registersCopy()
	if len(regs) != 2 {
		t.Fatalf("registers after wake1 = %d, want 2", len(regs))
	}
	next := regs[1]
	wantNext := slot1.Add(100 * time.Millisecond)
	if !next.DueTime.Time.Equal(wantNext) {
		t.Fatalf("next due = %v, want %v", next.DueTime.Time, wantNext)
	}
	if len(res1.CascadedTimerIDs) != 1 || res1.CascadedTimerIDs[0] != next.TimerID {
		t.Fatalf("cascaded = %v, want [%s]", res1.CascadedTimerIDs, next.TimerID)
	}
	// Duplicate replay performs no second move or registration.
	resDup := bt1.wake(t, p, wake1)
	if resDup.Result != virtualtime.AckOK {
		t.Fatalf("duplicate = %+v", resDup)
	}
	if len(messageBodies(t, ms, srcURL)) != 1 || len(messageBodies(t, ms, dstURL)) != 1 {
		t.Fatal("duplicate wake moved another message")
	}
	if len(fake.registersCopy()) != 2 {
		t.Fatalf("duplicate wake registered extra timer: %d", len(fake.registersCopy()))
	}
	if bt1.tracker.Poisoned() {
		t.Fatalf("tracker poisoned: %+v", bt1.tracker.Snapshot())
	}
	bt1.close()
	p.SetEffectBoundary(nil)

	// Step 2 moves the second message.
	slot2 := wantNext
	clock.SetGlobalClock(clock.FixedClock{T: slot2})
	bt2 := newMoveBoundTracker(t, "S2", slot2)
	p.SetEffectBoundary(bt2.boundary)
	res2 := bt2.wake(t, p, virtualtime.WakeEvent{
		WakeID: "W2", SlotID: "S2", TimerID: next.TimerID, LeaseToken: "lease-" + next.TimerID,
		DueTime: virtualtime.NewTimestamp(next.DueTime.Time), SlotTime: virtualtime.NewTimestamp(slot2),
	})
	if res2.Result != virtualtime.AckOK || len(messageBodies(t, ms, srcURL)) != 0 || len(messageBodies(t, ms, dstURL)) != 2 {
		t.Fatalf("wake2 = %+v src=%v dst=%v", res2, messageBodies(t, ms, srcURL), messageBodies(t, ms, dstURL))
	}
	regs = fake.registersCopy()
	third := regs[len(regs)-1]
	if len(regs) != 3 || !third.DueTime.Time.Equal(slot2.Add(100*time.Millisecond)) {
		t.Fatalf("third timer = %+v registers=%d", third, len(regs))
	}
	bt2.close()
	p.SetEffectBoundary(nil)

	// Step 3 finds the source empty and completes the task.
	slot3 := third.DueTime.Time
	clock.SetGlobalClock(clock.FixedClock{T: slot3})
	bt3 := newMoveBoundTracker(t, "S3", slot3)
	p.SetEffectBoundary(bt3.boundary)
	res3 := bt3.wake(t, p, virtualtime.WakeEvent{
		WakeID: "W3", SlotID: "S3", TimerID: third.TimerID, LeaseToken: "lease-" + third.TimerID,
		DueTime: virtualtime.NewTimestamp(third.DueTime.Time), SlotTime: virtualtime.NewTimestamp(slot3),
	})
	if res3.Result != virtualtime.AckOK || len(res3.CascadedTimerIDs) != 0 {
		t.Fatalf("wake3 = %+v, want ok no cascade", res3)
	}
	if len(fake.registersCopy()) != 3 {
		t.Fatalf("completed wake registered extra timer: %d", len(fake.registersCopy()))
	}
	if status, moved := moveListStatus(t, p, srcARN); status != "COMPLETED" || moved != 2 {
		t.Fatalf("task state = %s moved=%v, want COMPLETED/2", status, moved)
	}
	bt3.close()
	p.SetEffectBoundary(nil)
}

func TestVirtualMessageMoveCancellationFencingAndRollback(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	p, fake, ms := moveSetup(t, base)
	srcURL := createMoveQueue(t, p, "src")
	dstURL := createMoveQueue(t, p, "dst")
	srcARN := "arn:aws:sqs:us-east-1:000000000000:src"
	dstARN := "arn:aws:sqs:us-east-1:000000000000:dst"
	sendMoveMessage(t, p, srcURL, "one")

	handle := startMoveTask(t, p, srcARN, dstARN)
	first := fake.registersCopy()[0]

	// Cancel timer failure rolls back the task to RUNNING and leaves the timer.
	fake.setCancelErr(errors.New("injected cancel failure"))
	if _, err := p.Routes()["Queue.CancelMessageMoveTask"](context.Background(), moveNR(map[string]any{"TaskHandle": handle})); err == nil {
		t.Fatal("CancelMessageMoveTask succeeded despite cancel failure")
	}
	if status, _ := moveListStatus(t, p, srcARN); status != "RUNNING" {
		t.Fatalf("status after failed cancel = %s, want RUNNING", status)
	}
	fake.setCancelErr(nil)
	if _, err := p.Routes()["Queue.CancelMessageMoveTask"](context.Background(), moveNR(map[string]any{"TaskHandle": handle})); err != nil {
		t.Fatalf("CancelMessageMoveTask: %v", err)
	}
	if status, _ := moveListStatus(t, p, srcARN); status != "CANCELLED" {
		t.Fatalf("status after cancel = %s, want CANCELLED", status)
	}
	if got := fake.cancelsCopy(); len(got) != 1 || got[0] != first.TimerID {
		t.Fatalf("canceled timers = %v, want [%s]", got, first.TimerID)
	}

	// Stale wake after cancel is fenced: no move, no timer, no message change.
	slot := first.DueTime.Time
	clock.SetGlobalClock(clock.FixedClock{T: slot})
	bt := newMoveBoundTracker(t, "S-cancel", slot)
	p.SetEffectBoundary(bt.boundary)
	res := bt.wake(t, p, virtualtime.WakeEvent{
		WakeID: "Wlate", SlotID: "S-cancel", TimerID: first.TimerID, LeaseToken: "lease-" + first.TimerID,
		DueTime: virtualtime.NewTimestamp(first.DueTime.Time), SlotTime: virtualtime.NewTimestamp(slot),
	})
	if res.Result != virtualtime.AckOK {
		t.Fatalf("stale wake = %+v, want ok no-op", res)
	}
	if len(messageBodies(t, ms, srcURL)) != 1 || len(messageBodies(t, ms, dstURL)) != 0 {
		t.Fatalf("cancelled wake moved message: src=%v dst=%v", messageBodies(t, ms, srcURL), messageBodies(t, ms, dstURL))
	}
	if len(fake.registersCopy()) != 1 {
		t.Fatalf("cancelled wake registered timer: %d", len(fake.registersCopy()))
	}
	bt.close()
	p.SetEffectBoundary(nil)
}

func TestVirtualMessageMoveNextTimerFailureIdempotentAndReconcile(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	p, fake, ms := moveSetup(t, base)
	srcURL := createMoveQueue(t, p, "src")
	dstURL := createMoveQueue(t, p, "dst")
	srcARN := "arn:aws:sqs:us-east-1:000000000000:src"
	dstARN := "arn:aws:sqs:us-east-1:000000000000:dst"
	sendMoveMessage(t, p, srcURL, "one")
	sendMoveMessage(t, p, srcURL, "two")

	handle := startMoveTask(t, p, srcARN, dstARN)
	first := fake.registersCopy()[0]
	fake.setRegisterErr(errors.New("injected next-timer failure"))

	slot := first.DueTime.Time
	clock.SetGlobalClock(clock.FixedClock{T: slot})
	bt := newMoveBoundTracker(t, "S1", slot)
	p.SetEffectBoundary(bt.boundary)
	wake := virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: first.TimerID, LeaseToken: "lease-" + first.TimerID,
		DueTime: virtualtime.NewTimestamp(first.DueTime.Time), SlotTime: virtualtime.NewTimestamp(slot),
	}
	res := bt.wake(t, p, wake)
	if res.Result != virtualtime.AckIncomplete || res.Error == nil {
		t.Fatalf("wake with next-timer failure = %+v, want incomplete", res)
	}
	if len(messageBodies(t, ms, srcURL)) != 1 || len(messageBodies(t, ms, dstURL)) != 1 {
		t.Fatalf("move did not settle once: src=%v dst=%v", messageBodies(t, ms, srcURL), messageBodies(t, ms, dstURL))
	}
	// Duplicate replay returns cached incomplete without another move/register.
	res2 := bt.wake(t, p, wake)
	if res2.Result != virtualtime.AckIncomplete {
		t.Fatalf("duplicate = %+v, want cached incomplete", res2)
	}
	if len(messageBodies(t, ms, dstURL)) != 1 {
		t.Fatal("duplicate after failure moved another message")
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("registers after failed next = %d, want 1", got)
	}
	bt.close()
	p.SetEffectBoundary(nil)

	// Reconcile registers the missing next pacing timer from the task state.
	fake.setRegisterErr(nil)
	if err := p.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("ReconcileVirtualTimers: %v", err)
	}
	regs := fake.registersCopy()
	if len(regs) != 2 {
		t.Fatalf("registers after reconcile = %d, want 2", len(regs))
	}
	next := regs[1]
	if next.OwnerID != "aws-sqs-move" || !next.DueTime.Time.Equal(slot.Add(100*time.Millisecond)) {
		t.Fatalf("reconciled timer = %+v, want owner move due +100ms", next)
	}
	// The reconciled next timer can drive the second message.
	slot2 := next.DueTime.Time
	clock.SetGlobalClock(clock.FixedClock{T: slot2})
	bt2 := newMoveBoundTracker(t, "S2", slot2)
	p.SetEffectBoundary(bt2.boundary)
	res3 := bt2.wake(t, p, virtualtime.WakeEvent{
		WakeID: "W2", SlotID: "S2", TimerID: next.TimerID, LeaseToken: "lease-" + next.TimerID,
		DueTime: virtualtime.NewTimestamp(next.DueTime.Time), SlotTime: virtualtime.NewTimestamp(slot2),
	})
	if res3.Result != virtualtime.AckOK {
		t.Fatalf("wake after reconcile = %+v", res3)
	}
	if len(messageBodies(t, ms, dstURL)) != 2 || len(messageBodies(t, ms, srcURL)) != 0 {
		t.Fatalf("second move after reconcile: src=%v dst=%v", messageBodies(t, ms, srcURL), messageBodies(t, ms, dstURL))
	}
	if handle == "" {
		t.Fatal("empty handle")
	}
	bt2.close()
	p.SetEffectBoundary(nil)
}

func TestVirtualMessageMoveUntrackedWakePoisons(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	p, fake, ms := moveSetup(t, base)
	srcURL := createMoveQueue(t, p, "src")
	dstURL := createMoveQueue(t, p, "dst")
	srcARN := "arn:aws:sqs:us-east-1:000000000000:src"
	dstARN := "arn:aws:sqs:us-east-1:000000000000:dst"
	sendMoveMessage(t, p, srcURL, "one")
	startMoveTask(t, p, srcARN, dstARN)
	first := fake.registersCopy()[0]

	slot := first.DueTime.Time
	clock.SetGlobalClock(clock.FixedClock{T: slot})
	tr := virtualtime.NewVirtualTaskTracker("S-untracked", slot)
	b := virtualtime.NewEffectBoundary()
	t.Cleanup(func() { b.ClearSlot(tr); tr.Close() })
	p.SetEffectBoundary(b)
	b.BindSlot(tr)
	res, err := p.HandleVirtualWake(context.Background(), virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S-untracked", TimerID: first.TimerID, LeaseToken: "lease-" + first.TimerID,
		DueTime: virtualtime.NewTimestamp(first.DueTime.Time), SlotTime: virtualtime.NewTimestamp(slot),
	})
	if err != nil {
		t.Fatalf("HandleVirtualWake: %v", err)
	}
	if res.Result != virtualtime.AckIncomplete {
		t.Fatalf("untracked wake = %+v, want incomplete", res)
	}
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("tracker = %+v, want poisoned", tr.Snapshot())
	}
	if len(messageBodies(t, ms, srcURL)) != 1 || len(messageBodies(t, ms, dstURL)) != 0 {
		t.Fatalf("untracked wake moved message: src=%v dst=%v", messageBodies(t, ms, srcURL), messageBodies(t, ms, dstURL))
	}
	b.ClearSlot(tr)
	tr.Close()
	p.SetEffectBoundary(nil)
}

type slowReceiveStore struct {
	sqsstore.SQSMessageStore
	delay time.Duration
}

func (s *slowReceiveStore) Receive(ctx context.Context, account, region, queueURL string, maxMessages int, now time.Time) ([]sqsstore.SQSMessage, error) {
	timer := time.NewTimer(s.delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
		return s.SQSMessageStore.Receive(ctx, account, region, queueURL, maxMessages, now)
	}
}

func TestVirtualMessageMoveSlowStoreBoundedBelowAckTimeout(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	p, fake, ms := moveSetup(t, base)
	fake.mu.Lock()
	fake.limits = virtualtime.Limits{AckTimeoutMS: 60}
	fake.mu.Unlock()
	srcURL := createMoveQueue(t, p, "src")
	dstURL := createMoveQueue(t, p, "dst")
	srcARN := "arn:aws:sqs:us-east-1:000000000000:src"
	dstARN := "arn:aws:sqs:us-east-1:000000000000:dst"
	sendMoveMessage(t, p, srcURL, "one")
	startMoveTask(t, p, srcARN, dstARN)
	first := fake.registersCopy()[0]
	p.messages = &slowReceiveStore{SQSMessageStore: p.messages, delay: 5 * time.Second}

	slot := first.DueTime.Time
	clock.SetGlobalClock(clock.FixedClock{T: slot})
	bt := newMoveBoundTracker(t, "S-slow", slot)
	p.SetEffectBoundary(bt.boundary)
	start := time.Now()
	res := bt.wake(t, p, virtualtime.WakeEvent{
		WakeID: "W-slow", SlotID: "S-slow", TimerID: first.TimerID, LeaseToken: "lease-" + first.TimerID,
		DueTime: virtualtime.NewTimestamp(first.DueTime.Time), SlotTime: virtualtime.NewTimestamp(slot),
	})
	elapsed := time.Since(start)
	if res.Result != virtualtime.AckIncomplete || res.Error == nil {
		t.Fatalf("slow wake = %+v, want incomplete", res)
	}
	if elapsed > time.Second {
		t.Fatalf("slow wake elapsed = %v, want bounded below ack timeout", elapsed)
	}
	if len(messageBodies(t, ms, srcURL)) != 1 || len(messageBodies(t, ms, dstURL)) != 0 {
		t.Fatalf("slow wake mutated messages: src=%v dst=%v", messageBodies(t, ms, srcURL), messageBodies(t, ms, dstURL))
	}
	bt.close()
	p.SetEffectBoundary(nil)
}

type failingRetentionStore struct {
	sqsstore.SQSMessageStore
	fail bool
}

func (s *failingRetentionStore) SetQueueRetention(ctx context.Context, account, region, queueURL string, retentionSecs int) error {
	if s.fail {
		return errors.New("injected retention timer reconcile failure")
	}
	return s.SQSMessageStore.SetQueueRetention(ctx, account, region, queueURL, retentionSecs)
}

func TestSetQueueAttributesRetentionFailureRollsBackQueueResource(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	moveFixedClock(t, base)
	rs := store.NewMemoryResourceStore()
	ms := sqsstore.NewMemoryMessageStore()
	t.Cleanup(func() { ms.Reset(context.Background()) })
	fs := &failingRetentionStore{SQSMessageStore: ms}
	p := New(rs, fs, events.NewEventBus())
	url := createMoveQueue(t, p, "retention-rollback")
	if _, err := p.Routes()["Queue.SetQueueAttributes"](context.Background(), moveNR(map[string]any{
		"QueueUrl":   url,
		"Attributes": map[string]string{"MessageRetentionPeriod": "60"},
	})); err != nil {
		t.Fatalf("set initial retention: %v", err)
	}
	fs.fail = true
	if _, err := p.Routes()["Queue.SetQueueAttributes"](context.Background(), moveNR(map[string]any{
		"QueueUrl":   url,
		"Attributes": map[string]string{"MessageRetentionPeriod": "120"},
	})); err == nil {
		t.Fatal("SetQueueAttributes succeeded despite retention timer failure")
	}
	entry, err := p.resolveQueue(context.Background(), moveNR(nil), url)
	if err != nil {
		t.Fatalf("queue missing after rollback: %v", err)
	}
	var state map[string]any
	if err := json.Unmarshal(entry.Data, &state); err != nil {
		t.Fatalf("decode queue state: %v", err)
	}
	if got := fmt.Sprint(state["MessageRetentionPeriod"]); got != "60" {
		t.Fatalf("rolled-back MessageRetentionPeriod = %q, want 60", got)
	}
	attrs, _ := state["Attributes"].(map[string]any)
	if got := fmt.Sprint(attrs["MessageRetentionPeriod"]); got != "60" {
		t.Fatalf("rolled-back Attributes.MessageRetentionPeriod = %q, want 60", got)
	}
}

func TestVirtualQueueResetVirtualStateClearsAndSurfacesFailure(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	p, fake, _ := moveSetup(t, base)
	srcURL := createMoveQueue(t, p, "reset-src")
	dstURL := createMoveQueue(t, p, "reset-dst")
	srcARN := "arn:aws:sqs:us-east-1:000000000000:reset-src"
	dstARN := "arn:aws:sqs:us-east-1:000000000000:reset-dst"
	sendMoveMessage(t, p, srcURL, "one")
	_ = dstURL
	startMoveTask(t, p, srcARN, dstARN)
	old := fake.PendingTimers()
	if len(old) != 1 {
		t.Fatalf("pending before reset = %+v, want 1", old)
	}
	fake.setCancelErr(errors.New("injected cancel failure"))
	if err := p.ResetVirtualState(context.Background()); err == nil {
		t.Fatal("ResetVirtualState succeeded despite cancel failure")
	}
	if len(fake.PendingTimers()) != 1 {
		t.Fatalf("pending after failed reset = %d, want 1", len(fake.PendingTimers()))
	}
	p.vtMu.Lock()
	localTimers := len(p.timers)
	p.vtMu.Unlock()
	if localTimers != 1 {
		t.Fatalf("local timers after failed reset = %d, want 1", localTimers)
	}
	fake.setCancelErr(nil)
	if err := p.ResetVirtualState(context.Background()); err != nil {
		t.Fatalf("ResetVirtualState retry: %v", err)
	}
	if len(fake.PendingTimers()) != 0 {
		t.Fatalf("pending after reset = %d, want 0", len(fake.PendingTimers()))
	}
	// Recreate move work after reset; fresh timer idempotency key must differ.
	sendMoveMessage(t, p, srcURL, "two")
	startMoveTask(t, p, srcARN, dstARN)
	pending := fake.PendingTimers()
	if len(pending) != 1 {
		t.Fatalf("pending after recreate = %+v, want 1", pending)
	}
	if pending[0].IdempotencyKey == old[0].IdempotencyKey {
		t.Fatalf("post-reset move timer reused canceled idempotency key %q", pending[0].IdempotencyKey)
	}
}
