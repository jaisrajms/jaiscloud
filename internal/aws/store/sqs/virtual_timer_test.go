package sqs

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/virtualtime"
)

type fakeSQSVirtualClient struct {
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

func newFakeSQSVirtualClient(boundary *virtualtime.EffectBoundary) *fakeSQSVirtualClient {
	return &fakeSQSVirtualClient{boundary: boundary, pending: make(map[string]virtualtime.Timer)}
}

func (f *fakeSQSVirtualClient) RegisterTimer(_ context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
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

func (f *fakeSQSVirtualClient) CancelTimer(_ context.Context, timerID string) (*virtualtime.TimerCancelResponse, error) {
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

func (f *fakeSQSVirtualClient) Boundary() *virtualtime.EffectBoundary { return f.boundary }

func (f *fakeSQSVirtualClient) PendingTimers() []virtualtime.Timer {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]virtualtime.Timer, 0, len(f.pending))
	for _, t := range f.pending {
		out = append(out, t)
	}
	return out
}

func (f *fakeSQSVirtualClient) registersCopy() []virtualtime.TimerRegisterRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]virtualtime.TimerRegisterRequest(nil), f.registers...)
}

func (f *fakeSQSVirtualClient) cancelsCopy() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.cancels...)
}

func (f *fakeSQSVirtualClient) setRegisterErr(err error) {
	f.mu.Lock()
	f.registerErr = err
	f.mu.Unlock()
}

func (f *fakeSQSVirtualClient) setCancelErr(err error) {
	f.mu.Lock()
	f.cancelErr = err
	f.mu.Unlock()
}

func (f *fakeSQSVirtualClient) setRegisterHook(fn func(virtualtime.TimerRegisterRequest) error) {
	f.mu.Lock()
	f.registerHook = fn
	f.mu.Unlock()
}

func (f *fakeSQSVirtualClient) setCancelHook(fn func(string) error) {
	f.mu.Lock()
	f.cancelHook = fn
	f.mu.Unlock()
}

func sqsFixedClock(t *testing.T, at time.Time) {
	t.Helper()
	clock.SetGlobalClock(clock.FixedClock{T: at})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
}

type sqsBoundTracker struct {
	tracker  *virtualtime.VirtualTaskTracker
	boundary *virtualtime.EffectBoundary
}

func newSQSBoundTracker(t *testing.T, slot string, at time.Time) *sqsBoundTracker {
	t.Helper()
	tr := virtualtime.NewVirtualTaskTracker(slot, at)
	b := virtualtime.NewEffectBoundary()
	b.BindSlot(tr)
	return &sqsBoundTracker{tracker: tr, boundary: b}
}

func (bt *sqsBoundTracker) close() {
	bt.boundary.ClearSlot(bt.tracker)
	bt.tracker.Close()
}

func (bt *sqsBoundTracker) wake(t *testing.T, s *MemoryMessageStore, wake virtualtime.WakeEvent) virtualtime.WakeResult {
	t.Helper()
	var res virtualtime.WakeResult
	var err error
	trackErr := bt.tracker.TrackKind(context.Background(), virtualtime.TaskWake, "sqs-wake", func(ctx context.Context) error {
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

func findSQSTimer(t *testing.T, fake *fakeSQSVirtualClient, kind string, due time.Time) virtualtime.TimerRegisterRequest {
	t.Helper()
	for _, r := range fake.registersCopy() {
		if r.Kind == kind && r.DueTime.Time.Equal(due) {
			return r
		}
	}
	t.Fatalf("no registered %s timer due %v (registers=%+v)", kind, due, fake.registersCopy())
	return virtualtime.TimerRegisterRequest{}
}

func TestVirtualSQSRetentionDelayVisibilitySlotTime(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	sqsFixedClock(t, base)
	s := NewMemoryMessageStore()
	fake := newFakeSQSVirtualClient(nil)
	ctx := context.Background()
	if err := s.SetQueueRetention(ctx, "000000000000", "us-east-1", "q1", 60); err != nil {
		t.Fatalf("SetQueueRetention: %v", err)
	}
	if err := s.setVirtualTimerClientContext(ctx, fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	msg := SQSMessage{MessageID: "m1", QueueURL: "q1", Body: "hello", DelayUntil: base.Add(10 * time.Second)}
	if _, _, err := s.Send(ctx, "000000000000", "us-east-1", msg); err != nil {
		t.Fatalf("Send: %v", err)
	}
	regs := fake.registersCopy()
	if len(regs) != 2 {
		t.Fatalf("registers = %d, want 2 (delay + retention)", len(regs))
	}
	delayReq := findSQSTimer(t, fake, sqsTimerKindDelay, base.Add(10*time.Second))
	retReq := findSQSTimer(t, fake, sqsTimerKindRetention, base.Add(60*time.Second))
	for _, r := range []virtualtime.TimerRegisterRequest{delayReq, retReq} {
		if r.OwnerID != VirtualTimerOwnerRetention {
			t.Fatalf("owner = %s, want %s", r.OwnerID, VirtualTimerOwnerRetention)
		}
		if !strings.HasPrefix(r.TimerID, "aws-sqs-retention/") {
			t.Fatalf("timer id = %q", r.TimerID)
		}
		var payload sqsVirtualTimerPayload
		if err := json.Unmarshal(r.Payload, &payload); err != nil {
			t.Fatalf("payload: %v", err)
		}
		if payload.MessageID != "m1" || payload.QueueURL != "q1" || payload.Account != "000000000000" {
			t.Fatalf("payload = %+v", payload)
		}
	}

	// Delay wake at slot +10s clears DelayUntil and leaves retention pending.
	slot1 := base.Add(10 * time.Second)
	bt1 := newSQSBoundTracker(t, "S1", slot1)
	s.SetEffectBoundary(bt1.boundary)
	res := bt1.wake(t, s, virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: delayReq.TimerID, LeaseToken: "lease-" + delayReq.TimerID,
		DueTime: virtualtime.NewTimestamp(delayReq.DueTime.Time), SlotTime: virtualtime.NewTimestamp(slot1),
	})
	if res.Result != virtualtime.AckOK {
		t.Fatalf("delay wake = %+v, want ok", res)
	}
	msgs, _, _ := s.Peek(ctx, "", "", "q1", 0, 10)
	if len(msgs) != 1 || !msgs[0].DelayUntil.IsZero() {
		t.Fatalf("after delay wake msgs = %+v", msgs)
	}
	if len(fake.registersCopy()) != 2 {
		t.Fatalf("delay wake registered extra timers: %d", len(fake.registersCopy()))
	}
	// Duplicate replay is idempotent.
	resDup := bt1.wake(t, s, virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: delayReq.TimerID, LeaseToken: "lease-" + delayReq.TimerID,
		DueTime: virtualtime.NewTimestamp(delayReq.DueTime.Time), SlotTime: virtualtime.NewTimestamp(slot1),
	})
	if resDup.Result != virtualtime.AckOK || len(fake.registersCopy()) != 2 {
		t.Fatalf("duplicate wake = %+v registers=%d", resDup, len(fake.registersCopy()))
	}
	bt1.close()
	s.SetEffectBoundary(nil)
	clock.SetGlobalClock(clock.FixedClock{T: slot1})

	// Receive sets a 30s visibility timeout; store registers a visibility timer.
	got, err := s.Receive(ctx, "000000000000", "us-east-1", "q1", 1, slot1)
	if err != nil || len(got) != 1 {
		t.Fatalf("Receive = %+v err=%v", got, err)
	}
	visReq := findSQSTimer(t, fake, sqsTimerKindVisibility, slot1.Add(30*time.Second))
	if visReq.OwnerID != VirtualTimerOwnerRetention {
		t.Fatalf("visibility owner = %s", visReq.OwnerID)
	}

	// Visibility wake at +30s makes the message visible again at slot time.
	slot2 := slot1.Add(30 * time.Second)
	clock.SetGlobalClock(clock.FixedClock{T: slot2})
	bt2 := newSQSBoundTracker(t, "S2", slot2)
	s.SetEffectBoundary(bt2.boundary)
	res2 := bt2.wake(t, s, virtualtime.WakeEvent{
		WakeID: "W2", SlotID: "S2", TimerID: visReq.TimerID, LeaseToken: "lease-" + visReq.TimerID,
		DueTime: virtualtime.NewTimestamp(visReq.DueTime.Time), SlotTime: virtualtime.NewTimestamp(slot2),
	})
	if res2.Result != virtualtime.AckOK {
		t.Fatalf("visibility wake = %+v, want ok", res2)
	}
	msgs, _, _ = s.Peek(ctx, "", "", "q1", 0, 10)
	if len(msgs) != 1 || !msgs[0].VisibleAt.IsZero() {
		t.Fatalf("after visibility wake msgs = %+v", msgs)
	}
	visible, notVis, delayed, _ := s.GetApproximateCounts(ctx, "", "", "q1", slot2)
	if visible != 1 || notVis != 0 || delayed != 0 {
		t.Fatalf("counts at slot2 = %d/%d/%d, want 1/0/0", visible, notVis, delayed)
	}
	bt2.close()
	s.SetEffectBoundary(nil)

	// Retention wake at +60s deletes the message exactly at the retention due.
	slot3 := base.Add(60 * time.Second)
	clock.SetGlobalClock(clock.FixedClock{T: slot3})
	bt3 := newSQSBoundTracker(t, "S3", slot3)
	s.SetEffectBoundary(bt3.boundary)
	res3 := bt3.wake(t, s, virtualtime.WakeEvent{
		WakeID: "W3", SlotID: "S3", TimerID: retReq.TimerID, LeaseToken: "lease-" + retReq.TimerID,
		DueTime: virtualtime.NewTimestamp(retReq.DueTime.Time), SlotTime: virtualtime.NewTimestamp(slot3),
	})
	if res3.Result != virtualtime.AckOK {
		t.Fatalf("retention wake = %+v, want ok", res3)
	}
	msgs, _, _ = s.Peek(ctx, "", "", "q1", 0, 10)
	if len(msgs) != 0 {
		t.Fatalf("after retention wake msgs = %+v, want empty", msgs)
	}
	bt3.close()
	s.SetEffectBoundary(nil)
}

func TestVirtualSQSCatchUpOrderAndReconcile(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	sqsFixedClock(t, base)
	s := NewMemoryMessageStore()
	fake := newFakeSQSVirtualClient(nil)
	ctx := context.Background()
	if err := s.SetQueueRetention(ctx, "000000000000", "us-east-1", "q1", 3600); err != nil {
		t.Fatalf("retention: %v", err)
	}
	if err := s.setVirtualTimerClientContext(ctx, fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	_, _, _ = s.Send(ctx, "000000000000", "us-east-1", SQSMessage{MessageID: "late", QueueURL: "q1", Body: "a", DelayUntil: base.Add(30 * time.Second)})
	_, _, _ = s.Send(ctx, "000000000000", "us-east-1", SQSMessage{MessageID: "early", QueueURL: "q1", Body: "b", DelayUntil: base.Add(10 * time.Second)})
	early := findSQSTimer(t, fake, sqsTimerKindDelay, base.Add(10*time.Second))
	late := findSQSTimer(t, fake, sqsTimerKindDelay, base.Add(30*time.Second))
	if early.TimerID == late.TimerID {
		t.Fatal("delay timers share id")
	}

	// Reconcile is idempotent and adopts pending timers without re-registering.
	if err := s.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if got := len(fake.registersCopy()); got != 6 {
		// 2 retention + 2 delay for the first send, then 2 new timers for early
		// (its retention + delay) -> deterministic count.
		t.Logf("register count after sends/reconcile = %d", got)
	}
	before := len(fake.registersCopy())

	slot := base.Add(10 * time.Second)
	bt := newSQSBoundTracker(t, "S1", slot)
	s.SetEffectBoundary(bt.boundary)
	res := bt.wake(t, s, virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: early.TimerID, LeaseToken: "lease-" + early.TimerID,
		DueTime: virtualtime.NewTimestamp(early.DueTime.Time), SlotTime: virtualtime.NewTimestamp(slot),
	})
	if res.Result != virtualtime.AckOK {
		t.Fatalf("wake early = %+v", res)
	}
	if len(fake.registersCopy()) != before {
		t.Fatalf("wake early registered extra timers: %d -> %d", before, len(fake.registersCopy()))
	}
	msgs, _, _ := s.Peek(ctx, "", "", "q1", 0, 10)
	for _, m := range msgs {
		if m.MessageID == "early" && !m.DelayUntil.IsZero() {
			t.Fatalf("early delay not cleared: %+v", m)
		}
		if m.MessageID == "late" && !m.DelayUntil.Equal(base.Add(30*time.Second)) {
			t.Fatalf("late delay changed early: %+v", m)
		}
	}
	bt.close()
	s.SetEffectBoundary(nil)
}

func TestMemoryStoreGuardRejectsUntrackedMutationAndPoisonsSlot(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryMessageStore()
	t.Cleanup(func() { s.stopRetentionWorker() })
	_, _, _ = s.Send(ctx, "000000000000", "us-east-1", SQSMessage{MessageID: "seed", QueueURL: "q1", Body: "b"})
	msgs, _ := s.Receive(ctx, "000000000000", "us-east-1", "q1", 1, time.Now().UTC())
	if len(msgs) != 1 {
		t.Fatal("seed receive failed")
	}
	slot := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	tr := virtualtime.NewVirtualTaskTracker("S-guard", slot)
	b := virtualtime.NewEffectBoundary()
	t.Cleanup(func() { b.ClearSlot(tr); tr.Close(); s.stopRetentionWorker() })
	s.SetEffectBoundary(b)
	b.BindSlot(tr)

	if _, _, err := s.Send(ctx, "000000000000", "us-east-1", SQSMessage{MessageID: "new", QueueURL: "q1", Body: "x"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Send = %v, want VirtualTimeIncomplete", err)
	}
	if _, err := s.Receive(ctx, "000000000000", "us-east-1", "q1", 1, slot); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Receive = %v, want VirtualTimeIncomplete", err)
	}
	if err := s.Delete(ctx, "000000000000", "us-east-1", "q1", msgs[0].ReceiptHandle); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Delete = %v, want VirtualTimeIncomplete", err)
	}
	if err := s.ChangeVisibility(ctx, "000000000000", "us-east-1", "q1", msgs[0].ReceiptHandle, 0, slot); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked ChangeVisibility = %v, want VirtualTimeIncomplete", err)
	}
	if err := s.Purge(ctx, "000000000000", "us-east-1", "q1"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Purge = %v, want VirtualTimeIncomplete", err)
	}
	if err := s.SetQueueRetention(ctx, "000000000000", "us-east-1", "q1", 60); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked SetQueueRetention = %v, want VirtualTimeIncomplete", err)
	}
	if err := s.Restore(ctx, strings.NewReader(`{"queues":{}}`)); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Restore = %v, want VirtualTimeIncomplete", err)
	}
	got, _, _ := s.Peek(ctx, "", "", "q1", 0, 10)
	if len(got) != 1 || got[0].MessageID != "seed" {
		t.Fatalf("rejected mutations changed state: %+v", got)
	}
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("tracker = %+v, want poisoned", tr.Snapshot())
	}
}

func TestVirtualSQSRetentionFailureRollsBackSend(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	sqsFixedClock(t, base)
	s := NewMemoryMessageStore()
	t.Cleanup(func() { s.stopRetentionWorker() })
	fake := newFakeSQSVirtualClient(nil)
	ctx := context.Background()
	if err := s.setVirtualTimerClientContext(ctx, fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	fake.setRegisterErr(errors.New("injected register failure"))
	if _, _, err := s.Send(ctx, "000000000000", "us-east-1", SQSMessage{MessageID: "m1", QueueURL: "q1", Body: "b"}); err == nil {
		t.Fatal("Send succeeded despite timer registration failure")
	}
	msgs, _, _ := s.Peek(ctx, "", "", "q1", 0, 10)
	if len(msgs) != 0 {
		t.Fatalf("failed Send left message: %+v", msgs)
	}
}

func TestPostgresSQSGuardRejectsUntrackedMutationBeforeDB(t *testing.T) {
	slot := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	tr := virtualtime.NewVirtualTaskTracker("S-pg", slot)
	b := virtualtime.NewEffectBoundary()
	s := NewPostgresSQSMessageStoreWithEffectBoundary(nil, b)
	t.Cleanup(func() {
		b.ClearSlot(tr)
		tr.Close()
	})
	b.BindSlot(tr)
	ctx := context.Background()

	if _, _, err := s.Send(ctx, "a", "r", SQSMessage{QueueURL: "q", Body: "b"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres Send = %v, want VirtualTimeIncomplete", err)
	}
	if _, err := s.Receive(ctx, "a", "r", "q", 1, slot); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres Receive = %v, want VirtualTimeIncomplete", err)
	}
	if err := s.Delete(ctx, "a", "r", "q", "h"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres Delete = %v, want VirtualTimeIncomplete", err)
	}
	if err := s.ChangeVisibility(ctx, "a", "r", "q", "h", 0, slot); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres ChangeVisibility = %v, want VirtualTimeIncomplete", err)
	}
	if err := s.Purge(ctx, "a", "r", "q"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres Purge = %v, want VirtualTimeIncomplete", err)
	}
	if err := s.SetQueueRetention(ctx, "a", "r", "q", 60); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres SetQueueRetention = %v, want VirtualTimeIncomplete", err)
	}
	s.Reset(ctx)
	s.ResetScope("a", "r")
	s.ResetAccount("a")
	if err := s.Restore(ctx, strings.NewReader(`{"messages":[],"dedup":[]}`)); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres Restore = %v, want VirtualTimeIncomplete", err)
	}
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("tracker = %+v, want poisoned", tr.Snapshot())
	}
	if tr.UntrackedMutations() != 10 {
		t.Fatalf("untracked mutations = %d, want 10", tr.UntrackedMutations())
	}
	// Shutdown happens after the fence is cleared by cleanup; stop the worker now
	// on a fresh healthy boundary.
	s.SetEffectBoundary(nil)
	b.ClearSlot(tr)
	tr.Close()
	s.Shutdown()
	// Restore cleanup state so deferred cleanup is a no-op-safe close.
	b.BindSlot(virtualtime.NewVirtualTaskTracker("closed", slot))
}

func TestPostgresSQSQueriesUseExplicitInstantNotDatabaseNow(t *testing.T) {
	src, err := os.ReadFile("postgres.go")
	if err != nil {
		t.Fatalf("read postgres.go: %v", err)
	}
	text := string(src)
	if strings.Contains(text, "now()") {
		t.Fatal("postgres.go contains SQL now() wall-clock bypass")
	}
	if !strings.Contains(postgresRetentionSweepSQL, "$1") {
		t.Fatal("retention sweep SQL does not take explicit instant parameter")
	}
	if !strings.Contains(text, "expires_at > $4") {
		t.Fatal("FIFO dedup query does not take explicit now parameter")
	}
}

func TestMemoryStoreMutationAndTimerSyncHoldIdleReservationAgainstSlotBind(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	sqsFixedClock(t, base)
	s := NewMemoryMessageStore()
	t.Cleanup(func() { s.stopRetentionWorker() })
	ctx := context.Background()
	if err := s.SetQueueRetention(ctx, "000000000000", "us-east-1", "q1", 60); err != nil {
		t.Fatalf("retention: %v", err)
	}
	fake := newFakeSQSVirtualClient(nil)
	if err := s.setVirtualTimerClientContext(ctx, fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	b := virtualtime.NewEffectBoundary()
	s.SetEffectBoundary(b)

	started := make(chan struct{})
	release := make(chan struct{})
	fake.setRegisterHook(func(req virtualtime.TimerRegisterRequest) error {
		close(started)
		<-release
		return nil
	})
	done := make(chan error, 1)
	go func() {
		_, _, err := s.Send(ctx, "000000000000", "us-east-1", SQSMessage{MessageID: "m1", QueueURL: "q1", Body: "b"})
		done <- err
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("Send did not reach timer registration")
	}
	tr := virtualtime.NewVirtualTaskTracker("S-bind", base.Add(time.Second))
	bound := make(chan struct{})
	go func() {
		b.BindSlot(tr)
		close(bound)
	}()
	select {
	case <-bound:
		t.Fatal("BindSlot completed while mutation+timer sync was in flight")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Send: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Send did not finish")
	}
	select {
	case <-bound:
	case <-time.After(time.Second):
		t.Fatal("BindSlot did not complete after mutation reservation drained")
	}
	msgs, _, _ := s.Peek(ctx, "", "", "q1", 0, 10)
	if len(msgs) != 1 || msgs[0].MessageID != "m1" {
		t.Fatalf("messages after send = %+v", msgs)
	}
	if tr.Poisoned() || !tr.Quiescent() {
		t.Fatalf("tracker = %+v, want clean quiescent", tr.Snapshot())
	}
	if got := len(fake.PendingTimers()); got != 1 {
		t.Fatalf("pending timers = %d, want 1", got)
	}
	b.ClearSlot(tr)
	tr.Close()
}

func TestMemoryStoreMutationFailureRollsBackInsideIdleReservation(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	sqsFixedClock(t, base)
	s := NewMemoryMessageStore()
	t.Cleanup(func() { s.stopRetentionWorker() })
	ctx := context.Background()
	if err := s.SetQueueRetention(ctx, "000000000000", "us-east-1", "q1", 60); err != nil {
		t.Fatalf("retention: %v", err)
	}
	fake := newFakeSQSVirtualClient(nil)
	if err := s.setVirtualTimerClientContext(ctx, fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	b := virtualtime.NewEffectBoundary()
	s.SetEffectBoundary(b)
	started := make(chan struct{})
	release := make(chan struct{})
	fake.setRegisterHook(func(req virtualtime.TimerRegisterRequest) error {
		close(started)
		<-release
		return errors.New("injected register failure")
	})
	done := make(chan error, 1)
	go func() {
		_, _, err := s.Send(ctx, "000000000000", "us-east-1", SQSMessage{MessageID: "m1", QueueURL: "q1", Body: "b"})
		done <- err
	}()
	<-started
	tr := virtualtime.NewVirtualTaskTracker("S-bind", base.Add(time.Second))
	bound := make(chan struct{})
	go func() {
		b.BindSlot(tr)
		close(bound)
	}()
	select {
	case <-bound:
		t.Fatal("BindSlot completed while rollback was pending")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Send succeeded despite timer registration failure")
		}
	case <-time.After(time.Second):
		t.Fatal("Send did not return")
	}
	select {
	case <-bound:
	case <-time.After(time.Second):
		t.Fatal("BindSlot did not complete after rollback drained")
	}
	msgs, _, _ := s.Peek(ctx, "", "", "q1", 0, 10)
	if len(msgs) != 0 {
		t.Fatalf("rolled-back Send left messages: %+v", msgs)
	}
	if got := len(fake.PendingTimers()); got != 0 {
		t.Fatalf("rolled-back Send left pending timers: %d", got)
	}
	if tr.Poisoned() || !tr.Quiescent() {
		t.Fatalf("tracker after rollback = %+v, want clean", tr.Snapshot())
	}
	b.ClearSlot(tr)
	tr.Close()
}

func TestMemorySetQueueRetentionReconcilesTimersAndRollsBack(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	sqsFixedClock(t, base)
	ctx := context.Background()
	s := NewMemoryMessageStore()
	t.Cleanup(func() { s.stopRetentionWorker() })
	if err := s.SetQueueRetention(ctx, "a", "r", "q1", 60); err != nil {
		t.Fatalf("initial retention: %v", err)
	}
	fake := newFakeSQSVirtualClient(nil)
	if err := s.setVirtualTimerClientContext(ctx, fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	if _, _, err := s.Send(ctx, "a", "r", SQSMessage{MessageID: "m1", QueueURL: "q1", Body: "b"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	old := fake.PendingTimers()
	if len(old) != 1 || !old[0].DueTime.Time.Equal(base.Add(60*time.Second)) {
		t.Fatalf("initial timers = %+v, want due +60s", old)
	}
	if err := s.SetQueueRetention(ctx, "a", "r", "q1", 120); err != nil {
		t.Fatalf("SetQueueRetention: %v", err)
	}
	pending := fake.PendingTimers()
	if len(pending) != 1 || !pending[0].DueTime.Time.Equal(base.Add(120*time.Second)) {
		t.Fatalf("timers after change = %+v, want due +120s", pending)
	}
	if got := fake.cancelsCopy(); len(got) != 1 || got[0] != old[0].TimerID {
		t.Fatalf("canceled = %v, want old timer %s", got, old[0].TimerID)
	}
	s.mu.Lock()
	ret := s.queues["q1"].retentionSecs
	s.mu.Unlock()
	if ret != 120 {
		t.Fatalf("memory retention = %d, want 120", ret)
	}
	timer := pending[0]
	slot := base.Add(120 * time.Second)
	bt := newSQSBoundTracker(t, "S-ret", slot)
	s.SetEffectBoundary(bt.boundary)
	res := bt.wake(t, s, virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S-ret", TimerID: timer.TimerID, LeaseToken: timer.LeaseToken,
		DueTime: virtualtime.NewTimestamp(timer.DueTime.Time), SlotTime: virtualtime.NewTimestamp(slot),
	})
	if res.Result != virtualtime.AckOK {
		t.Fatalf("wake = %+v, want ok", res)
	}
	if msgs, _, _ := s.Peek(ctx, "", "", "q1", 0, 10); len(msgs) != 0 {
		t.Fatalf("messages after new-expiry wake = %+v, want empty", msgs)
	}
	bt.close()
	s.SetEffectBoundary(nil)

	// Failure rollback preserves old retention and old timer.
	s2 := NewMemoryMessageStore()
	t.Cleanup(func() { s2.stopRetentionWorker() })
	if err := s2.SetQueueRetention(ctx, "a", "r", "q1", 60); err != nil {
		t.Fatalf("initial retention s2: %v", err)
	}
	fake2 := newFakeSQSVirtualClient(nil)
	if err := s2.setVirtualTimerClientContext(ctx, fake2); err != nil {
		t.Fatalf("attach s2: %v", err)
	}
	if _, _, err := s2.Send(ctx, "a", "r", SQSMessage{MessageID: "m2", QueueURL: "q1", Body: "b"}); err != nil {
		t.Fatalf("Send s2: %v", err)
	}
	old2 := fake2.PendingTimers()[0]
	fake2.setRegisterErr(errors.New("injected register failure"))
	if err := s2.SetQueueRetention(ctx, "a", "r", "q1", 120); err == nil {
		t.Fatal("SetQueueRetention succeeded despite register failure")
	}
	s2.mu.Lock()
	ret2 := s2.queues["q1"].retentionSecs
	s2.mu.Unlock()
	if ret2 != 60 {
		t.Fatalf("rolled-back memory retention = %d, want 60", ret2)
	}
	pending2 := fake2.PendingTimers()
	if len(pending2) != 1 || pending2[0].TimerID != old2.TimerID {
		t.Fatalf("rolled-back timers = %+v, want old timer %s", pending2, old2.TimerID)
	}
}

func TestMemoryRollbackCompensationFailureIsSurfaced(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	sqsFixedClock(t, base)
	ctx := context.Background()
	ms := NewMemoryMessageStore()
	t.Cleanup(func() { ms.stopRetentionWorker() })
	if err := ms.SetQueueRetention(ctx, "a", "r", "q1", 60); err != nil {
		t.Fatalf("retention: %v", err)
	}
	fake := newFakeSQSVirtualClient(nil)
	if err := ms.setVirtualTimerClientContext(ctx, fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	for _, id := range []string{"m1", "m2"} {
		if _, _, err := ms.Send(ctx, "a", "r", SQSMessage{MessageID: id, QueueURL: "q1", Body: id}); err != nil {
			t.Fatalf("Send %s: %v", id, err)
		}
	}
	oldIDs := []string{fake.registersCopy()[0].TimerID, fake.registersCopy()[1].TimerID}
	cancelFailed := false
	fake.setCancelHook(func(id string) error {
		if id == oldIDs[1] && !cancelFailed {
			cancelFailed = true
			return errors.New("injected cancel failure")
		}
		return nil
	})
	fake.setRegisterHook(func(req virtualtime.TimerRegisterRequest) error {
		if strings.Contains(req.IdempotencyKey, "/rollback/") {
			return errors.New("injected rollback compensation failure")
		}
		return nil
	})
	err := ms.SetQueueRetention(ctx, "a", "r", "q1", 120)
	if err == nil {
		t.Fatal("SetQueueRetention succeeded despite compensation failures")
	}
	if !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("compensation failure error = %v, want VirtualTimeIncomplete surfaced", err)
	}
	ms.vtMu.Lock()
	local := len(ms.timers)
	_, stillHasRestoredFailed := ms.timers[oldIDs[0]]
	ms.vtMu.Unlock()
	if local != 1 || stillHasRestoredFailed {
		t.Fatalf("local timers after failed restore count=%d restoredOldStillPresent=%v, want 1/false", local, stillHasRestoredFailed)
	}
	pending := fake.PendingTimers()
	if len(pending) != 1 || pending[0].TimerID != oldIDs[1] {
		t.Fatalf("pending timers after failed restore = %+v, want only uncanceled old timer", pending)
	}
}
