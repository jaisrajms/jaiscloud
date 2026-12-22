package sqs

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

var sqsRollbackBase = time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)

type sqsCancelFaults struct {
	mu   sync.Mutex
	fail map[string]int
}

func newSQSCancelFaults() *sqsCancelFaults {
	return &sqsCancelFaults{fail: make(map[string]int)}
}

func (f *sqsCancelFaults) failCancel(timerID string) {
	f.mu.Lock()
	f.fail[timerID]++
	f.mu.Unlock()
}

func (f *sqsCancelFaults) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/v1/timers/") && strings.HasSuffix(r.URL.Path, "/cancel") {
			raw := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/timers/"), "/cancel")
			id, _ := url.PathUnescape(raw)
			f.mu.Lock()
			fail := false
			for _, candidate := range []string{raw, id} {
				if f.fail[candidate] > 0 {
					f.fail[candidate]--
					fail = true
					break
				}
			}
			f.mu.Unlock()
			if fail {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`{"error":{"code":"TimerConflict","message":"injected cancel failure","retryable":false}}`))
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func newSQSVirtualAuthority(t *testing.T) (*authority.Authority, *virtualtime.Client, *sqsCancelFaults) {
	t.Helper()
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(clock.UninstallVirtualClockForTesting)
	a := authority.New(authority.Config{
		WorldID: "world-sqs", Epoch: "E1", StartTime: sqsRollbackBase,
		Bindings: map[string]authority.Binding{
			"tok": {WorldID: "world-sqs", ParticipantID: "p1"},
		},
		Limits: authority.Limits{AckTimeoutMs: 5000},
	})
	faults := newSQSCancelFaults()
	srv := httptest.NewServer(faults.wrap(authority.NewServer(a).Handler()))
	t.Cleanup(srv.Close)
	c, err := virtualtime.NewClient(virtualtime.Config{
		SourceURL: srv.URL, WorldID: "world-sqs", ParticipantID: "p1", Token: "tok", AllowInsecureLoopback: true,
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

func startSQSVirtualRun(t *testing.T, c *virtualtime.Client, handler virtualtime.WakeHandler) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, handler) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("virtual-time client Run did not stop")
		}
	})
}

func pendingTimerByID(t *testing.T, c *virtualtime.Client, timerID string) (virtualtime.Timer, bool) {
	t.Helper()
	for _, tm := range c.PendingTimers() {
		if tm.TimerID == timerID {
			return tm, true
		}
	}
	return virtualtime.Timer{}, false
}

func TestRealAuthorityPostgresSetQueueRetentionCommitFailureRestoresOldTimerAndWakeExpiry(t *testing.T) {
	a, c, _ := newSQSVirtualAuthority(t)
	db := newFakePGDB()
	key := sqsRetentionOverrideKey("a", "r", "q1")
	db.resources[key] = 60
	s := newTransactionalPGStore(t, db, c)
	ctx := context.Background()
	if _, _, err := s.Send(ctx, "a", "r", SQSMessage{MessageID: "m1", QueueURL: "q1", Body: "b"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	oldPending := c.PendingTimers()
	if len(oldPending) != 1 || !oldPending[0].DueTime.Time.Equal(sqsRollbackBase.Add(60*time.Second)) {
		t.Fatalf("initial pending timers = %+v, want one due +60s", oldPending)
	}
	oldTimer := oldPending[0]

	db.mu.Lock()
	db.failCommit = errors.New("injected SQL commit failure")
	db.mu.Unlock()
	if err := s.SetQueueRetention(ctx, "a", "r", "q1", 120); err == nil {
		t.Fatal("SetQueueRetention succeeded despite SQL commit failure")
	}
	db.mu.Lock()
	db.failCommit = nil
	gotRet := db.resources[key]
	rows := len(db.rows)
	db.mu.Unlock()
	if gotRet != 60 {
		t.Fatalf("SQL commit failure left retention = %d, want 60", gotRet)
	}
	if rows != 1 {
		t.Fatalf("SQL commit failure left rows = %d, want 1", rows)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || pending[0].TimerID != oldTimer.TimerID || !pending[0].DueTime.Time.Equal(sqsRollbackBase.Add(60*time.Second)) {
		t.Fatalf("pending timers after commit failure = %+v, want old timer due +60s", pending)
	}
	if pending[0].IdempotencyKey == oldTimer.IdempotencyKey {
		t.Fatal("restored old timer reused canceled idempotency key")
	}
	s.vtMu.Lock()
	local := s.timers[oldTimer.TimerID]
	s.vtMu.Unlock()
	if local.timerID != oldTimer.TimerID || local.idempotencyKey != pending[0].IdempotencyKey || local.leaseToken != pending[0].LeaseToken {
		t.Fatalf("local timer state = %+v, want restored authority timer key=%q lease=%q", local, pending[0].IdempotencyKey, pending[0].LeaseToken)
	}

	// Wake expiry at the restored old due time removes the message.
	startSQSVirtualRun(t, c, s.HandleVirtualWake)
	adv, aerr := a.ControlAdvance(sqsRollbackBase.Add(60 * time.Second))
	if aerr != nil {
		t.Fatalf("ControlAdvance: %v", aerr)
	}
	if adv.Incomplete || len(adv.Slots) == 0 || adv.Slots[0].Aborted {
		t.Fatalf("advance after rollback = %+v", adv)
	}
	db.mu.Lock()
	rows = len(db.rows)
	db.mu.Unlock()
	if rows != 0 {
		t.Fatalf("wake at restored old due left %d rows, want 0", rows)
	}
	if c.Boundary().Poisoned() || !c.Boundary().Quiescent() {
		t.Fatalf("boundary after wake poisoned=%v quiescent=%v", c.Boundary().Poisoned(), c.Boundary().Quiescent())
	}
}

func TestRealAuthorityCancelFailureRollbackRestoresMultipleCanceledTimersMemory(t *testing.T) {
	a, c, faults := newSQSVirtualAuthority(t)
	ctx := context.Background()
	ms := NewMemoryMessageStore()
	t.Cleanup(func() { ms.stopRetentionWorker() })
	if err := ms.SetQueueRetention(ctx, "a", "r", "q1", 60); err != nil {
		t.Fatalf("retention: %v", err)
	}
	ms.SetVirtualTimer(c)
	for _, id := range []string{"m1", "m2"} {
		if _, _, err := ms.Send(ctx, "a", "r", SQSMessage{MessageID: id, QueueURL: "q1", Body: id}); err != nil {
			t.Fatalf("Send %s: %v", id, err)
		}
	}
	oldTimers := c.PendingTimers()
	if len(oldTimers) != 2 {
		t.Fatalf("initial pending timers = %+v, want 2", oldTimers)
	}
	// Fail the second old-timer cancellation after the first has succeeded.
	faults.failCancel(oldTimers[1].TimerID)
	if err := ms.SetQueueRetention(ctx, "a", "r", "q1", 120); err == nil {
		t.Fatal("SetQueueRetention succeeded despite cancel failure")
	}
	ms.mu.Lock()
	ret := ms.queues["q1"].retentionSecs
	ms.mu.Unlock()
	if ret != 60 {
		t.Fatalf("memory retention after cancel failure = %d, want 60", ret)
	}
	pending := c.PendingTimers()
	if len(pending) != 2 {
		t.Fatalf("pending timers after cancel failure = %+v, want 2 old timers", pending)
	}
	p0, ok0 := pendingTimerByID(t, c, oldTimers[0].TimerID)
	p1, ok1 := pendingTimerByID(t, c, oldTimers[1].TimerID)
	if !ok0 || !ok1 {
		t.Fatalf("restored timers missing: %+v", pending)
	}
	if !p0.DueTime.Time.Equal(sqsRollbackBase.Add(60*time.Second)) || !p1.DueTime.Time.Equal(sqsRollbackBase.Add(60*time.Second)) {
		t.Fatalf("restored due times = %v/%v, want +60s", p0.DueTime.Time, p1.DueTime.Time)
	}
	if p0.IdempotencyKey == oldTimers[0].IdempotencyKey {
		t.Fatal("restored canceled timer reused old idempotency key")
	}
	if p1.IdempotencyKey != oldTimers[1].IdempotencyKey {
		t.Fatalf("uncanceled timer key changed: got %q want %q", p1.IdempotencyKey, oldTimers[1].IdempotencyKey)
	}
	// No new-rotation timers remain pending.
	for _, tm := range pending {
		if tm.DueTime.Time.Equal(sqsRollbackBase.Add(120 * time.Second)) {
			t.Fatalf("rollback left new retention timer pending: %+v", tm)
		}
	}
	ms.vtMu.Lock()
	local0, local1 := ms.timers[oldTimers[0].TimerID], ms.timers[oldTimers[1].TimerID]
	localCount := len(ms.timers)
	ms.vtMu.Unlock()
	if localCount != 2 || local0.idempotencyKey != p0.IdempotencyKey || local0.leaseToken != p0.LeaseToken || local1.idempotencyKey != p1.IdempotencyKey {
		t.Fatalf("local timers after rollback = count=%d t0=%+v t1=%+v", localCount, local0, local1)
	}

	// Wakes at the restored old due time expire both messages.
	startSQSVirtualRun(t, c, ms.HandleVirtualWake)
	adv, aerr := a.ControlAdvance(sqsRollbackBase.Add(60 * time.Second))
	if aerr != nil {
		t.Fatalf("ControlAdvance: %v", aerr)
	}
	if adv.Incomplete || len(adv.Slots) == 0 || adv.Slots[0].Aborted {
		t.Fatalf("advance after memory rollback = %+v", adv)
	}
	if msgs, _, _ := ms.Peek(ctx, "", "", "q1", 0, 10); len(msgs) != 0 {
		t.Fatalf("messages after restored-due wakes = %+v, want empty", msgs)
	}
}

func TestRealAuthorityCancelFailureRollbackRestoresMultipleCanceledTimersPostgres(t *testing.T) {
	_, c, faults := newSQSVirtualAuthority(t)
	db := newFakePGDB()
	key := sqsRetentionOverrideKey("a", "r", "q1")
	db.resources[key] = 60
	s := newTransactionalPGStore(t, db, c)
	ctx := context.Background()
	for _, id := range []string{"m1", "m2"} {
		if _, _, err := s.Send(ctx, "a", "r", SQSMessage{MessageID: id, QueueURL: "q1", Body: id}); err != nil {
			t.Fatalf("Send %s: %v", id, err)
		}
	}
	oldTimers := c.PendingTimers()
	if len(oldTimers) != 2 {
		t.Fatalf("initial pending timers = %+v, want 2", oldTimers)
	}
	faults.failCancel(oldTimers[1].TimerID)
	if err := s.SetQueueRetention(ctx, "a", "r", "q1", 120); err == nil {
		t.Fatal("SetQueueRetention succeeded despite cancel failure")
	}
	db.mu.Lock()
	gotRet := db.resources[key]
	rows := len(db.rows)
	db.mu.Unlock()
	if gotRet != 60 || rows != 2 {
		t.Fatalf("Postgres rollback state retention=%d rows=%d, want 60/2", gotRet, rows)
	}
	pending := c.PendingTimers()
	if len(pending) != 2 {
		t.Fatalf("pending timers after Postgres cancel rollback = %+v, want 2 old timers", pending)
	}
	p0, ok0 := pendingTimerByID(t, c, oldTimers[0].TimerID)
	p1, ok1 := pendingTimerByID(t, c, oldTimers[1].TimerID)
	if !ok0 || !ok1 || p0.IdempotencyKey == oldTimers[0].IdempotencyKey || p1.IdempotencyKey != oldTimers[1].IdempotencyKey {
		t.Fatalf("restored timers = %+v (ok0=%v ok1=%v)", pending, ok0, ok1)
	}
	s.vtMu.Lock()
	local0 := s.timers[oldTimers[0].TimerID]
	localCount := len(s.timers)
	s.vtMu.Unlock()
	if localCount != 2 || local0.idempotencyKey != p0.IdempotencyKey || local0.leaseToken != p0.LeaseToken {
		t.Fatalf("local timers after Postgres rollback count=%d t0=%+v", localCount, local0)
	}
}

func TestRealAuthorityRetentionRoundTripFreshRegistrationKeysMemory(t *testing.T) {
	_, c, _ := newSQSVirtualAuthority(t)
	ctx := context.Background()
	ms := NewMemoryMessageStore()
	t.Cleanup(func() { ms.stopRetentionWorker() })
	if err := ms.SetQueueRetention(ctx, "a", "r", "q1", 60); err != nil {
		t.Fatalf("retention: %v", err)
	}
	ms.SetVirtualTimer(c)
	if _, _, err := ms.Send(ctx, "a", "r", SQSMessage{MessageID: "m1", QueueURL: "q1", Body: "b"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	first := c.PendingTimers()
	if len(first) != 1 || !first[0].DueTime.Time.Equal(sqsRollbackBase.Add(60*time.Second)) {
		t.Fatalf("initial timers = %+v, want T60", first)
	}
	key60 := first[0].IdempotencyKey
	timerID60 := first[0].TimerID

	if err := ms.SetQueueRetention(ctx, "a", "r", "q1", 120); err != nil {
		t.Fatalf("retention 120: %v", err)
	}
	mid := c.PendingTimers()
	if len(mid) != 1 || !mid[0].DueTime.Time.Equal(sqsRollbackBase.Add(120*time.Second)) {
		t.Fatalf("mid timers = %+v, want T120", mid)
	}
	if err := ms.SetQueueRetention(ctx, "a", "r", "q1", 60); err != nil {
		t.Fatalf("retention back to 60: %v", err)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || pending[0].TimerID != timerID60 || !pending[0].DueTime.Time.Equal(sqsRollbackBase.Add(60*time.Second)) {
		t.Fatalf("round-trip timers = %+v, want T60 same id/due", pending)
	}
	if pending[0].IdempotencyKey == key60 {
		t.Fatalf("round-trip timer reused canceled idempotency key %q", key60)
	}
	ms.vtMu.Lock()
	local := ms.timers[timerID60]
	localCount := len(ms.timers)
	ms.vtMu.Unlock()
	if localCount != 1 || local.idempotencyKey != pending[0].IdempotencyKey || local.leaseToken != pending[0].LeaseToken {
		t.Fatalf("local round-trip state count=%d state=%+v, want authority key=%q lease=%q", localCount, local, pending[0].IdempotencyKey, pending[0].LeaseToken)
	}
}

func TestRealAuthorityRetentionRoundTripFreshRegistrationKeysPostgres(t *testing.T) {
	a, c, _ := newSQSVirtualAuthority(t)
	db := newFakePGDB()
	key := sqsRetentionOverrideKey("a", "r", "q1")
	db.resources[key] = 60
	s := newTransactionalPGStore(t, db, c)
	ctx := context.Background()
	if _, _, err := s.Send(ctx, "a", "r", SQSMessage{MessageID: "m1", QueueURL: "q1", Body: "b"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	first := c.PendingTimers()
	if len(first) != 1 || !first[0].DueTime.Time.Equal(sqsRollbackBase.Add(60*time.Second)) {
		t.Fatalf("initial timers = %+v, want T60", first)
	}
	key60 := first[0].IdempotencyKey
	timerID60 := first[0].TimerID
	if err := s.SetQueueRetention(ctx, "a", "r", "q1", 120); err != nil {
		t.Fatalf("retention 120: %v", err)
	}
	if err := s.SetQueueRetention(ctx, "a", "r", "q1", 60); err != nil {
		t.Fatalf("retention back to 60: %v", err)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || pending[0].TimerID != timerID60 || !pending[0].DueTime.Time.Equal(sqsRollbackBase.Add(60*time.Second)) {
		t.Fatalf("round-trip timers = %+v, want T60 same id/due", pending)
	}
	if pending[0].IdempotencyKey == key60 {
		t.Fatalf("round-trip timer reused canceled idempotency key %q", key60)
	}
	s.vtMu.Lock()
	local := s.timers[timerID60]
	localCount := len(s.timers)
	s.vtMu.Unlock()
	if localCount != 1 || local.idempotencyKey != pending[0].IdempotencyKey || local.leaseToken != pending[0].LeaseToken {
		t.Fatalf("local round-trip state count=%d state=%+v, want authority key=%q lease=%q", localCount, local, pending[0].IdempotencyKey, pending[0].LeaseToken)
	}
	// Wake at restored T60 expiry removes the DB row.
	db.mu.Lock()
	gotRet := db.resources[key]
	db.mu.Unlock()
	if gotRet != 60 {
		t.Fatalf("persisted retention = %d, want 60", gotRet)
	}
	startSQSVirtualRun(t, c, s.HandleVirtualWake)
	adv, aerr := a.ControlAdvance(sqsRollbackBase.Add(60 * time.Second))
	if aerr != nil {
		t.Fatalf("ControlAdvance: %v", aerr)
	}
	if adv.Incomplete || len(adv.Slots) == 0 || adv.Slots[0].Aborted {
		t.Fatalf("advance = %+v", adv)
	}
	db.mu.Lock()
	rows := len(db.rows)
	db.mu.Unlock()
	if rows != 0 {
		t.Fatalf("wake at T60 left %d rows, want 0", rows)
	}
}

func TestRealAuthorityRollbackNewTimerCancelFailureQuarantinesAndReconciles(t *testing.T) {
	a, c, faults := newSQSVirtualAuthority(t)
	ctx := context.Background()
	db := newFakePGDB()
	key := sqsRetentionOverrideKey("a", "r", "q1")
	db.resources[key] = 120
	s := newTransactionalPGStore(t, db, c)
	if _, _, err := s.Send(ctx, "a", "r", SQSMessage{MessageID: "m1", QueueURL: "q1", Body: "b"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	oldPending := c.PendingTimers()
	if len(oldPending) != 1 || !oldPending[0].DueTime.Time.Equal(sqsRollbackBase.Add(120*time.Second)) {
		t.Fatalf("initial timers = %+v, want old T120", oldPending)
	}
	oldTimer := oldPending[0]
	newDue := sqsRollbackBase.Add(60 * time.Second)
	newTimerID := sqsTimerIDFor(sqsTimerKindRetention, "a", "r", "q1", "m1", newDue)
	faults.failCancel(newTimerID)
	db.mu.Lock()
	db.failCommit = errors.New("injected SQL commit failure")
	db.mu.Unlock()

	err := s.SetQueueRetention(ctx, "a", "r", "q1", 60)
	if err == nil {
		t.Fatal("SetQueueRetention succeeded despite commit + rollback cancellation failure")
	}
	if !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("error = %v, want typed VirtualTimeIncomplete compensation failure", err)
	}
	db.mu.Lock()
	db.failCommit = nil
	gotRet := db.resources[key]
	rows := len(db.rows)
	db.mu.Unlock()
	if gotRet != 120 || rows != 1 {
		t.Fatalf("rolled-back DB state retention=%d rows=%d, want 120/1", gotRet, rows)
	}
	oldPendingAfter, okOld := pendingTimerByID(t, c, oldTimer.TimerID)
	newOrphan, okNew := pendingTimerByID(t, c, newTimerID)
	if !okOld || !okNew {
		t.Fatalf("expected restored old and orphan new pending timers, got %+v", c.PendingTimers())
	}
	if !oldPendingAfter.DueTime.Time.Equal(sqsRollbackBase.Add(120*time.Second)) || !newOrphan.DueTime.Time.Equal(newDue) {
		t.Fatalf("pending due times old=%v new=%v", oldPendingAfter.DueTime.Time, newOrphan.DueTime.Time)
	}
	if oldPendingAfter.IdempotencyKey == oldTimer.IdempotencyKey {
		t.Fatal("restored old timer reused canceled idempotency key")
	}
	s.vtMu.Lock()
	qNew := s.timers[newTimerID]
	qOld := s.timers[oldTimer.TimerID]
	localCount := len(s.timers)
	s.vtMu.Unlock()
	if localCount != 2 || !qNew.quarantined || qOld.quarantined {
		t.Fatalf("local quarantine state count=%d new=%+v old=%+v", localCount, qNew, qOld)
	}

	// Advance to the orphan timer due time: its wake must be a no-op.
	startSQSVirtualRun(t, c, s.HandleVirtualWake)
	adv, aerr := a.ControlAdvance(sqsRollbackBase.Add(60 * time.Second))
	if aerr != nil {
		t.Fatalf("ControlAdvance orphan: %v", aerr)
	}
	if adv.Incomplete || len(adv.Slots) == 0 || adv.Slots[0].Aborted {
		t.Fatalf("orphan advance = %+v", adv)
	}
	db.mu.Lock()
	rows = len(db.rows)
	retAfterWake := db.resources[key]
	db.mu.Unlock()
	if rows != 1 || retAfterWake != 120 {
		t.Fatalf("orphan wake mutated rolled-back state rows=%d retention=%d, want 1/120", rows, retAfterWake)
	}
	if c.Boundary().Poisoned() || !c.Boundary().Quiescent() {
		t.Fatalf("boundary after orphan wake poisoned=%v quiescent=%v", c.Boundary().Poisoned(), c.Boundary().Quiescent())
	}
	// Reconcile cleans the orphan quarantine local state.
	if err := s.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatalf("ReconcileVirtualTimers: %v", err)
	}
	s.vtMu.Lock()
	_, stillQuarantined := s.timers[newTimerID]
	localCount = len(s.timers)
	s.vtMu.Unlock()
	if stillQuarantined || localCount != 1 {
		t.Fatalf("reconcile left orphan local state count=%d present=%v", localCount, stillQuarantined)
	}
	pendingFinal := c.PendingTimers()
	if len(pendingFinal) != 1 || pendingFinal[0].TimerID != oldTimer.TimerID {
		t.Fatalf("pending timers after reconcile = %+v, want only old restored timer", pendingFinal)
	}
}

func TestRealAuthorityMemoryRollbackNewTimerCancelFailureQuarantinesAndReconciles(t *testing.T) {
	a, c, faults := newSQSVirtualAuthority(t)
	ctx := context.Background()
	ms := NewMemoryMessageStore()
	t.Cleanup(func() { ms.stopRetentionWorker() })
	if err := ms.SetQueueRetention(ctx, "a", "r", "q1", 120); err != nil {
		t.Fatalf("retention: %v", err)
	}
	ms.SetVirtualTimer(c)
	if _, _, err := ms.Send(ctx, "a", "r", SQSMessage{MessageID: "m1", QueueURL: "q1", Body: "b"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	oldTimer := c.PendingTimers()[0]
	if !oldTimer.DueTime.Time.Equal(sqsRollbackBase.Add(120 * time.Second)) {
		t.Fatalf("old timer due = %v, want +120s", oldTimer.DueTime.Time)
	}
	newDue := sqsRollbackBase.Add(60 * time.Second)
	newTimerID := sqsTimerIDFor(sqsTimerKindRetention, "a", "r", "q1", "m1", newDue)
	faults.failCancel(oldTimer.TimerID)
	faults.failCancel(newTimerID)
	err := ms.SetQueueRetention(ctx, "a", "r", "q1", 60)
	if err == nil || !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("SetQueueRetention error = %v, want typed incomplete compensation failure", err)
	}
	ms.mu.Lock()
	ret := ms.queues["q1"].retentionSecs
	ms.mu.Unlock()
	if ret != 120 {
		t.Fatalf("rolled-back retention = %d, want 120", ret)
	}
	if _, ok := pendingTimerByID(t, c, oldTimer.TimerID); !ok {
		t.Fatalf("old timer missing after rollback: %+v", c.PendingTimers())
	}
	if _, ok := pendingTimerByID(t, c, newTimerID); !ok {
		t.Fatalf("orphan new timer not pending: %+v", c.PendingTimers())
	}
	ms.vtMu.Lock()
	qNew := ms.timers[newTimerID]
	qOld := ms.timers[oldTimer.TimerID]
	ms.vtMu.Unlock()
	if !qNew.quarantined || qOld.quarantined {
		t.Fatalf("local quarantine state new=%+v old=%+v", qNew, qOld)
	}
	startSQSVirtualRun(t, c, ms.HandleVirtualWake)
	adv, aerr := a.ControlAdvance(newDue)
	if aerr != nil || adv.Incomplete || len(adv.Slots) == 0 || adv.Slots[0].Aborted {
		t.Fatalf("orphan advance adv=%+v err=%v", adv, aerr)
	}
	if msgs, _, _ := ms.Peek(ctx, "", "", "q1", 0, 10); len(msgs) != 1 {
		t.Fatalf("orphan wake mutated messages = %+v, want original message retained", msgs)
	}
	if err := ms.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatalf("ReconcileVirtualTimers: %v", err)
	}
	ms.vtMu.Lock()
	_, still := ms.timers[newTimerID]
	count := len(ms.timers)
	ms.vtMu.Unlock()
	if still || count != 1 {
		t.Fatalf("reconcile left orphan local state count=%d present=%v", count, still)
	}
	if pending := c.PendingTimers(); len(pending) != 1 || pending[0].TimerID != oldTimer.TimerID {
		t.Fatalf("pending timers after reconcile = %+v, want only old timer", pending)
	}
}

func TestVirtualSQSResetVirtualStateClearsAndSurfacesFailureMemory(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	ms := NewMemoryMessageStore()
	t.Cleanup(func() { ms.stopRetentionWorker() })
	fake := newFakeSQSVirtualClient(nil)
	if err := ms.setVirtualTimerClientContext(context.Background(), fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	if _, _, err := ms.Send(context.Background(), "a", "r", SQSMessage{MessageID: "m1", QueueURL: "q1", Body: "b"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	old := fake.PendingTimers()
	if len(old) != 1 {
		t.Fatalf("pending before reset = %+v, want 1", old)
	}
	fake.setCancelErr(errors.New("injected cancel failure"))
	if err := ms.ResetVirtualState(context.Background()); err == nil {
		t.Fatal("ResetVirtualState succeeded despite cancel failure")
	}
	if len(fake.PendingTimers()) != 1 {
		t.Fatalf("pending after failed reset = %d, want 1", len(fake.PendingTimers()))
	}
	ms.vtMu.Lock()
	localTimers := len(ms.timers)
	ms.vtMu.Unlock()
	if localTimers != 1 {
		t.Fatalf("local timers after failed reset = %d, want 1", localTimers)
	}
	fake.setCancelErr(nil)
	if err := ms.ResetVirtualState(context.Background()); err != nil {
		t.Fatalf("ResetVirtualState retry: %v", err)
	}
	if len(fake.PendingTimers()) != 0 {
		t.Fatalf("pending after reset = %d, want 0", len(fake.PendingTimers()))
	}
	if err := ms.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("reconcile after reset: %v", err)
	}
	pending := fake.PendingTimers()
	if len(pending) != 1 {
		t.Fatalf("pending after reconcile = %+v, want 1", pending)
	}
	if pending[0].IdempotencyKey == old[0].IdempotencyKey {
		t.Fatalf("post-reset store timer reused canceled idempotency key %q", pending[0].IdempotencyKey)
	}
}

func TestVirtualSQSResetVirtualStateClearsAndSurfacesFailurePostgres(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	db := newFakePGDB()
	key := sqsRetentionOverrideKey("a", "r", "q1")
	db.resources[key] = 60
	fake := newFakeSQSVirtualClient(nil)
	s := newTransactionalPGStore(t, db, fake)
	if _, _, err := s.Send(context.Background(), "a", "r", SQSMessage{MessageID: "m1", QueueURL: "q1", Body: "b"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	old := fake.PendingTimers()
	if len(old) != 1 {
		t.Fatalf("pending before reset = %+v, want 1", old)
	}
	fake.setCancelErr(errors.New("injected cancel failure"))
	if err := s.ResetVirtualState(context.Background()); err == nil {
		t.Fatal("ResetVirtualState succeeded despite cancel failure")
	}
	if len(fake.PendingTimers()) != 1 {
		t.Fatalf("pending after failed reset = %d, want 1", len(fake.PendingTimers()))
	}
	fake.setCancelErr(nil)
	if err := s.ResetVirtualState(context.Background()); err != nil {
		t.Fatalf("ResetVirtualState retry: %v", err)
	}
	if len(fake.PendingTimers()) != 0 {
		t.Fatalf("pending after reset = %d, want 0", len(fake.PendingTimers()))
	}
	if err := s.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("reconcile after reset: %v", err)
	}
	pending := fake.PendingTimers()
	if len(pending) != 1 {
		t.Fatalf("pending after reconcile = %+v, want 1", pending)
	}
	if pending[0].IdempotencyKey == old[0].IdempotencyKey {
		t.Fatalf("post-reset postgres store timer reused canceled idempotency key %q", pending[0].IdempotencyKey)
	}
}
