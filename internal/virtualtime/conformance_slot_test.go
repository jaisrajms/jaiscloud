package virtualtime

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"jaiscloud/internal/clock"
)

type testHooks struct {
	begin  func(context.Context, SlotBeginPayload) error
	cancel func(context.Context, SlotCancelPayload) error
	act    func(context.Context, SlotActivatePayload) error
	drain  func(context.Context, SlotDrainPayload) error
	commit func(context.Context, SlotCommitPayload) error
	abort  func(context.Context, SlotAbortPayload)
}

func (h *testHooks) SlotBegin(ctx context.Context, ev SlotBeginPayload) error {
	if h.begin != nil {
		return h.begin(ctx, ev)
	}
	return nil
}
func (h *testHooks) SlotCancel(ctx context.Context, ev SlotCancelPayload) error {
	if h.cancel != nil {
		return h.cancel(ctx, ev)
	}
	return nil
}
func (h *testHooks) SlotActivate(ctx context.Context, ev SlotActivatePayload) error {
	if h.act != nil {
		return h.act(ctx, ev)
	}
	return nil
}
func (h *testHooks) SlotDrain(ctx context.Context, ev SlotDrainPayload) error {
	if h.drain != nil {
		return h.drain(ctx, ev)
	}
	return nil
}
func (h *testHooks) SlotCommit(ctx context.Context, ev SlotCommitPayload) error {
	if h.commit != nil {
		return h.commit(ctx, ev)
	}
	return nil
}
func (h *testHooks) SlotAbort(ctx context.Context, ev SlotAbortPayload) {
	if h.abort != nil {
		h.abort(ctx, ev)
	}
}

const testParticipant = "jaiscloud-aws-1"

func beginSlotEvent(t *testing.T, m *mockAuthority, c *Client, id string, slotTime time.Time, drain string) {
	t.Helper()
	m.setSlot(&mockSlot{
		id: id, time: slotTime, target: slotTime, phase: "preparing",
		drainToken: drain, knownWakes: map[string]WakeEvent{},
	})
	ev := m.appendEvent(testParticipant, EventSlotBegin, SlotBeginPayload{
		SlotID: id, SlotTime: NewTimestamp(slotTime), TargetTime: NewTimestamp(slotTime), DrainToken: drain,
	})
	if err := c.HandleEvent(context.Background(), ev, nil); err != nil {
		t.Fatalf("handle slot_begin %s: %v", id, err)
	}
}

func activateSlotEvent(t *testing.T, m *mockAuthority, c *Client, id string, slotTime time.Time) {
	t.Helper()
	m.setSlotPhase("active")
	ev := m.appendEvent(testParticipant, EventSlotActivate, SlotActivatePayload{
		SlotID: id, SlotTime: NewTimestamp(slotTime),
	})
	if err := c.HandleEvent(context.Background(), ev, nil); err != nil {
		t.Fatalf("handle slot_activate %s: %v", id, err)
	}
}

func startActiveSlot(t *testing.T, m *mockAuthority, c *Client, id string, slotTime time.Time, drain string) {
	t.Helper()
	beginSlotEvent(t, m, c, id, slotTime, drain)
	activateSlotEvent(t, m, c, id, slotTime)
}

func TestSlotTwoPhaseIdleLifecycleAndBarrierS1T1(t *testing.T) {
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(clock.UninstallVirtualClockForTesting)
	m := newMockAuthority(t)
	defer m.close()
	c := m.client(t, testParticipant)
	if _, err := c.Owner().InstallVirtualClock(); err != nil {
		t.Fatalf("InstallVirtualClock: %v", err)
	}
	defer c.Owner().UninstallVirtualClockForTesting()
	mustConnect(t, c)
	t0 := m.committed
	if got := clock.Now(); !got.Equal(t0) {
		t.Fatalf("clock.Now after attach = %v, want %v", got, t0)
	}

	t1 := t0.Add(time.Hour)
	m.setSlot(&mockSlot{id: "S1", time: t1, target: t1, phase: "preparing", drainToken: "d1", knownWakes: map[string]WakeEvent{}})
	ev1 := m.appendEvent(testParticipant, EventSlotBegin, SlotBeginPayload{
		SlotID: "S1", SlotTime: NewTimestamp(t1), TargetTime: NewTimestamp(t1), DrainToken: "d1",
	})
	if err := c.HandleEvent(context.Background(), ev1, nil); err != nil {
		t.Fatalf("slot_begin: %v", err)
	}
	// No unacknowledged jump: visible/committed time stays T0 while preparing.
	if !c.CommittedTime().Equal(t0) || !c.VisibleTime().Equal(t0) || !c.Now().Equal(t0) {
		t.Fatalf("time jumped before activation: committed=%v visible=%v", c.CommittedTime(), c.VisibleTime())
	}
	if c.Owner().State() != StateHealthyActive {
		t.Fatalf("owner state = %s", c.Owner().State())
	}
	if m.slotPhase() != "preparing" || m.slotReadyStatus() != "" {
		// Ready was accepted; mock keeps phase preparing until authority activates.
	}
	if m.slotAckCount("ready") != 1 || m.slotReadyStatus() != "ready" {
		t.Fatalf("ready not posted: count=%d status=%q", m.slotAckCount("ready"), m.slotReadyStatus())
	}
	if !IsCode(c.Owner().CheckBusiness(), CodeAdvanceInProgress) {
		t.Fatalf("business not barred during slot: %v", c.Owner().CheckBusiness())
	}
	if !IsCode(c.Owner().CheckReady(), CodeAdvanceInProgress) {
		t.Fatalf("readiness not barred during slot: %v", c.Owner().CheckReady())
	}
	if !IsCode(c.Owner().CheckAdmin(), CodeBarrierActive) {
		t.Fatalf("admin mutation not barred during slot: %v", c.Owner().CheckAdmin())
	}
	if got := clock.Now(); !got.Equal(t0) {
		t.Fatalf("clock moved during preparation: %v", got)
	}

	activateSlotEvent(t, m, c, "S1", t1)
	if !c.VisibleTime().Equal(t1) || !c.Now().Equal(t1) {
		t.Fatalf("visible time after activate = %v, want %v", c.VisibleTime(), t1)
	}
	if !c.CommittedTime().Equal(t0) {
		t.Fatalf("committed time changed at activate: %v", c.CommittedTime())
	}
	if got := clock.Now(); !got.Equal(t1) {
		t.Fatalf("clock.Now during slot = %v, want %v", got, t1)
	}

	m.setSlotPhase("draining")
	ev3 := m.appendEvent(testParticipant, EventSlotDrain, SlotDrainPayload{SlotID: "S1"})
	if err := c.HandleEvent(context.Background(), ev3, nil); err != nil {
		t.Fatalf("slot_drain: %v", err)
	}
	if m.slotCompleteStatus() != "ok" || m.slotIncomplete() {
		t.Fatalf("complete status=%q incomplete=%v", m.slotCompleteStatus(), m.slotIncomplete())
	}

	m.setSlotPhase("committed")
	ev4 := m.appendEvent(testParticipant, EventSlotCommit, SlotCommitPayload{SlotID: "S1", SlotTime: NewTimestamp(t1)})
	if err := c.HandleEvent(context.Background(), ev4, nil); err != nil {
		t.Fatalf("slot_commit: %v", err)
	}
	if !c.CommittedTime().Equal(t1) || !c.Now().Equal(t1) {
		t.Fatalf("committed time after commit = %v, want %v", c.CommittedTime(), t1)
	}
	if c.Owner().State() != StateHealthyIdle {
		t.Fatalf("owner state after commit = %s", c.Owner().State())
	}
	if !m.slotCommitAcked() || m.slotAckCount("commit-ack") != 1 {
		t.Fatalf("commit-ack not accepted: acked=%v calls=%d", m.slotCommitAcked(), m.slotAckCount("commit-ack"))
	}
	if got := clock.Now(); !got.Equal(t1) {
		t.Fatalf("clock.Now after commit = %v, want %v", got, t1)
	}
	if c.Owner().CheckBusiness() != nil || c.Owner().CheckAdmin() != nil {
		t.Fatalf("barrier not released after commit: business=%v admin=%v", c.Owner().CheckBusiness(), c.Owner().CheckAdmin())
	}
	if c.LastAppliedSequence() != 4 {
		t.Fatalf("last applied = %d, want 4", c.LastAppliedSequence())
	}
	// No transition to real time after install.
	clock.SetGlobalClock(clock.RealClock{})
	if got := clock.Now(); !got.Equal(t1) {
		t.Fatalf("clock fell back to real time: %v", got)
	}
}

func TestSlotAbortTerminalNoAdvanceS2C2C3(t *testing.T) {
	codes := []Code{CodeQuiescenceIncomplete, CodeCascadeLimit, CodeCatchUpLimit, CodeBacklogLimit, CodeInconsistentTimer, CodeAckTimeout}
	for _, abortCode := range codes {
		t.Run(string(abortCode), func(t *testing.T) {
			m := newMockAuthority(t)
			defer m.close()
			c := m.client(t, testParticipant)
			mustConnect(t, c)
			t0 := m.committed
			t1 := t0.Add(time.Hour)
			startActiveSlot(t, m, c, "S1", t1, "d1")
			ev := m.appendEvent(testParticipant, EventSlotAbort, SlotAbortPayload{
				SlotID: "S1", Code: abortCode, Detail: "forced abort",
			})
			err := c.HandleEvent(context.Background(), ev, nil)
			if err == nil || !IsCode(err, abortCode) {
				t.Fatalf("slot_abort error = %v, want %s", err, abortCode)
			}
			if ClassifyErrorFor(err, OpSlot) != ClassSlotAbort {
				t.Fatalf("abort class = %s", ClassifyErrorFor(err, OpSlot))
			}
			if c.Owner().State() != StateIncomplete {
				t.Fatalf("owner state = %s, want incomplete", c.Owner().State())
			}
			if c.Owner().Status().Failure == nil || c.Owner().Status().Failure.Code != abortCode {
				t.Fatalf("failure = %+v", c.Owner().Status().Failure)
			}
			if !c.CommittedTime().Equal(t0) {
				t.Fatalf("committed time advanced after abort: %v -> %v", t0, c.CommittedTime())
			}
			if !c.Owner().HeldTime().Equal(t1) {
				t.Fatalf("held time after abort = %v, want slot time %v", c.Owner().HeldTime(), t1)
			}
			if !IsCode(c.Owner().CheckBusiness(), CodeUnavailable) && !IsCode(c.Owner().CheckBusiness(), CodeIncomplete) {
				// CheckBusiness on incomplete returns VirtualTimeIncomplete.
			}
			if !IsCode(c.Owner().CheckBusiness(), CodeIncomplete) {
				t.Fatalf("business in incomplete = %v", c.Owner().CheckBusiness())
			}
			if !IsCode(c.Owner().CheckAdmin(), CodeIncomplete) {
				t.Fatalf("admin in incomplete = %v", c.Owner().CheckAdmin())
			}
			// No further slot until operator recovery.
			m.setSlot(&mockSlot{id: "S2", time: t1, target: t1, phase: "preparing", drainToken: "d2", knownWakes: map[string]WakeEvent{}})
			ev2 := m.appendEvent(testParticipant, EventSlotBegin, SlotBeginPayload{
				SlotID: "S2", SlotTime: NewTimestamp(t1), DrainToken: "d2",
			})
			if err := c.HandleEvent(context.Background(), ev2, nil); err == nil {
				t.Fatal("incomplete client accepted a new slot")
			}
			if c.Owner().State() != StateIncomplete {
				t.Fatalf("terminal state changed: %s", c.Owner().State())
			}
		})
	}
}

func TestQ1UntrackedMutationPoisonsSlotAndIncomplete(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	c := m.client(t, testParticipant)
	mustConnect(t, c)
	t1 := m.committed.Add(time.Hour)
	startActiveSlot(t, m, c, "S1", t1, "d1")

	// Untracked mutation through the guarded boundary during the slot fence.
	err := c.Boundary().Mutate(context.Background(), "untracked-write", func() error { return nil })
	if !IsCode(err, CodeIncomplete) {
		t.Fatalf("untracked mutation error = %v", err)
	}
	if !c.Tracker().Poisoned() || c.Tracker().Quiescent() {
		t.Fatal("tracker not poisoned by untracked mutation")
	}
	m.setSlotPhase("draining")
	ev := m.appendEvent(testParticipant, EventSlotDrain, SlotDrainPayload{SlotID: "S1"})
	if err := c.HandleEvent(context.Background(), ev, nil); err != nil {
		t.Fatalf("slot_drain with poisoned slot: %v", err)
	}
	if !m.slotIncomplete() || !c.Tracker().Poisoned() {
		t.Fatalf("poisoned slot reported ok/incomplete=%v", m.slotIncomplete())
	}
	if m.slotCompleteStatus() != "incomplete" {
		t.Fatalf("complete status = %q, want incomplete", m.slotCompleteStatus())
	}
	// Authority aborts; never commit.
	abortEv := m.appendEvent(testParticipant, EventSlotAbort, SlotAbortPayload{
		SlotID: "S1", Code: CodeQuiescenceIncomplete, Detail: "untracked mutation",
	})
	if err := c.HandleEvent(context.Background(), abortEv, nil); !IsCode(err, CodeQuiescenceIncomplete) {
		t.Fatalf("abort after poison = %v", err)
	}
	if c.Owner().State() != StateIncomplete {
		t.Fatalf("owner state = %s", c.Owner().State())
	}
	if !c.CommittedTime().Equal(m.committed) {
		t.Fatal("poisoned slot advanced committed time")
	}
}

func TestQ1UntrackedMutationInWakeAckIncomplete(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	c := m.client(t, testParticipant)
	mustConnect(t, c)
	t1 := m.committed.Add(time.Hour)
	startActiveSlot(t, m, c, "S1", t1, "d1")
	wake := WakeEvent{
		WakeID: "W-untracked", SlotID: "S1", TimerID: "timer-u", LeaseToken: "lease-u",
		BatchIndex: 0, DueTime: NewTimestamp(t1), SlotTime: NewTimestamp(t1),
	}
	m.setActiveWake("S1", &wake)
	ev := m.appendEvent(testParticipant, EventWake, wake)
	err := c.HandleEvent(context.Background(), ev, func(ctx context.Context, w WakeEvent) (WakeResult, error) {
		mutErr := c.Boundary().Mutate(context.Background(), "untracked-in-wake", func() error { return nil })
		if mutErr == nil {
			t.Error("untracked mutation inside wake succeeded")
		}
		return WakeResult{Result: AckOK}, nil
	})
	if err != nil {
		t.Fatalf("HandleEvent wake: %v", err)
	}
	if !m.slotIncomplete() {
		t.Fatal("untracked mutation in wake did not force incomplete ack")
	}
	res, found := m.wakeAckResult("S1", "W-untracked", "lease-u")
	if !found || res != AckIncomplete {
		t.Fatalf("wake ack result = %q found=%v, want incomplete", res, found)
	}
	rec, found, err := c.Journal().Get(ExecutionKey{
		WorldID: m.worldID, Epoch: "E1", ParticipantID: testParticipant,
		Incarnation: "I1", SlotID: "S1", TimerID: "timer-u", LeaseToken: "lease-u",
	})
	if err != nil || !found || rec.Result != AckIncomplete {
		t.Fatalf("journal record = %+v found=%v err=%v", rec, found, err)
	}
}

func TestDrainPhaseTimerRegistrationD1(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	var c *Client
	var registered atomic.Bool
	hooks := &testHooks{
		begin: func(ctx context.Context, ev SlotBeginPayload) error {
			if DrainTokenFromContext(ctx) != "d1" {
				t.Fatalf("drain token in hook ctx = %q, want d1", DrainTokenFromContext(ctx))
			}
			_, err := c.RegisterTimer(ctx, TimerRegisterRequest{
				TimerID: "drain-timer", OwnerID: "drainer", DueTime: ev.SlotTime,
			})
			if err != nil {
				return err
			}
			registered.Store(true)
			return nil
		},
	}
	c = m.client(t, testParticipant, WithHooks(hooks))
	mustConnect(t, c)
	t1 := m.committed.Add(time.Hour)
	beginSlotEvent(t, m, c, "S1", t1, "d1")
	if !registered.Load() {
		t.Fatal("drain timer hook did not run")
	}
	if m.pendingTimerCount(testParticipant) != 1 {
		t.Fatal("drain timer not accepted by authority")
	}
	if len(c.PendingTimers()) != 1 || c.PendingTimers()[0].TimerID != "drain-timer" {
		t.Fatalf("local pending timers = %+v", c.PendingTimers())
	}
	if len(m.lastReadyRequest().PendingTimers) != 1 || m.lastReadyRequest().PendingTimers[0].TimerID != "drain-timer" {
		t.Fatalf("ready snapshot pending timers = %+v", m.lastReadyRequest().PendingTimers)
	}
	batches := m.pendingTimersByBatch(t1)
	if len(batches[0]) != 1 || batches[0][0] != "drain-timer" {
		t.Fatalf("drain timer batch assignment = %+v, want batch 0", batches)
	}
}

func TestDrainPhaseFutureTimerIncludedInReadyNotExecuted(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	var c *Client
	hooks := &testHooks{
		begin: func(ctx context.Context, ev SlotBeginPayload) error {
			if _, err := c.RegisterTimer(ctx, TimerRegisterRequest{
				TimerID: "due-drain", OwnerID: "drainer", DueTime: ev.SlotTime,
			}); err != nil {
				return err
			}
			if _, err := c.RegisterTimer(ctx, TimerRegisterRequest{
				TimerID: "future-drain", OwnerID: "drainer",
				DueTime: NewTimestamp(ev.SlotTime.Time.Add(30 * time.Minute)),
			}); err != nil {
				return err
			}
			return nil
		},
	}
	c = m.client(t, testParticipant, WithHooks(hooks))
	mustConnect(t, c)
	t1 := m.committed.Add(time.Hour)
	beginSlotEvent(t, m, c, "S1", t1, "d1")

	// Ready snapshot must include due-drain AND future-drain (drain-phase
	// accepted timer with due_time > slot_time), sorted deterministically.
	ready := m.lastReadyRequest()
	if len(ready.PendingTimers) != 2 || ready.PendingTimers[0].TimerID != "due-drain" ||
		ready.PendingTimers[1].TimerID != "future-drain" {
		t.Fatalf("ready snapshot pending timers = %+v, want [due-drain future-drain]", ready.PendingTimers)
	}
	// Current-slot execution/ordering remains limited to due <= slot_time.
	batches := m.pendingTimersByBatch(t1)
	if len(batches[0]) != 1 || batches[0][0] != "due-drain" {
		t.Fatalf("batch 0 = %+v, want only due-drain", batches)
	}
	if due := m.sortedPendingDue(t1); len(due) != 1 || due[0].TimerID != "due-drain" {
		t.Fatalf("current-slot due timers = %+v, want only due-drain", due)
	}
	localDue := c.pendingTimersDue(t1)
	if len(localDue) != 1 || localDue[0].TimerID != "due-drain" {
		t.Fatalf("local due query = %+v, want only due-drain", localDue)
	}
	// Normal pending timer queries still report both accepted timers.
	if got := c.PendingTimers(); len(got) != 2 {
		t.Fatalf("PendingTimers = %+v, want both", got)
	}

	activateSlotEvent(t, m, c, "S1", t1)
	wakeDue := WakeEvent{
		WakeID: "W-due", SlotID: "S1", TimerID: "due-drain", LeaseToken: "lease-due",
		BatchIndex: 0, DueTime: NewTimestamp(t1), SlotTime: NewTimestamp(t1),
	}
	m.setActiveWake("S1", &wakeDue)
	evWake := m.appendEvent(testParticipant, EventWake, wakeDue)
	if err := c.HandleEvent(context.Background(), evWake, func(context.Context, WakeEvent) (WakeResult, error) {
		return WakeResult{Result: AckOK}, nil
	}); err != nil {
		t.Fatalf("due wake: %v", err)
	}

	// Future-due drain timer does not block this slot's quiescence and remains
	// pending for a future slot.
	m.setSlotPhase("draining")
	evDrain := m.appendEvent(testParticipant, EventSlotDrain, SlotDrainPayload{SlotID: "S1"})
	if err := c.HandleEvent(context.Background(), evDrain, nil); err != nil {
		t.Fatalf("slot_drain with future drain timer: %v", err)
	}
	if m.slotCompleteStatus() != "ok" || m.slotIncomplete() {
		t.Fatalf("complete status=%q incomplete=%v, want ok", m.slotCompleteStatus(), m.slotIncomplete())
	}
	foundFuture := false
	for _, tm := range c.PendingTimers() {
		if tm.TimerID == "future-drain" {
			foundFuture = true
		}
		if tm.TimerID == "due-drain" {
			t.Fatal("due-drain timer still pending after terminal wake ack")
		}
	}
	if !foundFuture || m.pendingTimerCount(testParticipant) != 1 {
		t.Fatalf("future drain timer not left pending: local=%+v authority=%d", c.PendingTimers(), m.pendingTimerCount(testParticipant))
	}
	if !m.hasTimer(testParticipant, "future-drain") {
		t.Fatal("future drain timer missing from authority for later slot")
	}
	if len(m.pendingTimersByBatch(t1)) != 0 {
		t.Fatalf("future timer was scheduled into current slot: %+v", m.pendingTimersByBatch(t1))
	}
}

func TestDrainPhaseFutureTimerReadyWithBufferedWatermark(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	m.setTimerAsOfAhead(true)
	var c *Client
	hooks := &testHooks{
		begin: func(ctx context.Context, ev SlotBeginPayload) error {
			_, err := c.RegisterTimer(ctx, TimerRegisterRequest{
				TimerID: "future-buffered", OwnerID: "drainer",
				DueTime: NewTimestamp(ev.SlotTime.Time.Add(time.Hour)),
			})
			return err
		},
	}
	c = m.client(t, testParticipant, WithHooks(hooks))
	mustConnect(t, c)
	t1 := m.committed.Add(time.Hour)
	beginSlotEvent(t, m, c, "S1", t1, "d1")
	// The timer response's as_of_sequence is ahead of the stream (buffered in
	// the watermark gate), but the ready snapshot must still include it.
	ready := m.lastReadyRequest()
	if len(ready.PendingTimers) != 1 || ready.PendingTimers[0].TimerID != "future-buffered" {
		t.Fatalf("ready snapshot = %+v, want future-buffered from drain tracker", ready.PendingTimers)
	}
	if len(c.PendingTimers()) != 0 {
		t.Fatalf("watermark buffered state unexpectedly applied early: %+v", c.PendingTimers())
	}
	// Applying the next stream event flushes the watermark and installs the
	// timer in the normal pending-timer store.
	activateSlotEvent(t, m, c, "S1", t1)
	if len(c.PendingTimers()) != 1 || c.PendingTimers()[0].TimerID != "future-buffered" {
		t.Fatalf("pending timers after watermark flush = %+v", c.PendingTimers())
	}
	if due := c.pendingTimersDue(t1); len(due) != 0 {
		t.Fatalf("future timer appeared in due query: %+v", due)
	}
}

func TestReconnectMidDrainPreservesFutureReadyTimer(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	var c *Client
	hooks := &testHooks{
		begin: func(ctx context.Context, ev SlotBeginPayload) error {
			_, err := c.RegisterTimer(ctx, TimerRegisterRequest{
				TimerID: "future-reconnect", OwnerID: "drainer",
				DueTime: NewTimestamp(ev.SlotTime.Time.Add(time.Hour)),
			})
			return err
		},
	}
	c = m.client(t, testParticipant, WithHooks(hooks))
	mustConnect(t, c)
	t1 := m.committed.Add(time.Hour)
	beginSlotEvent(t, m, c, "S1", t1, "d1")
	if len(c.PendingTimers()) != 1 || c.PendingTimers()[0].TimerID != "future-reconnect" {
		t.Fatalf("setup pending timers = %+v", c.PendingTimers())
	}
	// Simulate reconnecting while the authority is still in drain/preparing
	// before ready: snapshot has drain token, empty ready status and the
	// future-due drain timer in pending_timers.
	m.mu.Lock()
	m.slot.readyStatus = ""
	m.slot.phase = "preparing"
	m.mu.Unlock()
	if _, err := c.Reconnect(context.Background()); err != nil {
		t.Fatalf("Reconnect mid-drain: %v", err)
	}
	if err := c.ReconcileActiveSlot(context.Background(), nil); err != nil {
		t.Fatalf("ReconcileActiveSlot mid-drain: %v", err)
	}
	ready := m.lastReadyRequest()
	if len(ready.PendingTimers) != 1 || ready.PendingTimers[0].TimerID != "future-reconnect" {
		t.Fatalf("reconciled ready snapshot = %+v, want future-reconnect", ready.PendingTimers)
	}
	if due := c.pendingTimersDue(t1); len(due) != 0 {
		t.Fatalf("future reconnect timer treated as due in current slot: %+v", due)
	}
}

func TestDrainLateTimerCancelReselectFlowD2D3(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	var c *Client
	var beginCalls int
	var lateErr error
	hooks := &testHooks{
		begin: func(ctx context.Context, ev SlotBeginPayload) error {
			beginCalls++
			if ev.SlotID == "S1" {
				_, lateErr = c.RegisterTimer(ctx, TimerRegisterRequest{
					TimerID: "late-timer", OwnerID: "late", DueTime: NewTimestamp(ev.SlotTime.Time.Add(-time.Millisecond)),
				})
			}
			return nil
		},
	}
	c = m.client(t, testParticipant, WithHooks(hooks))
	mustConnect(t, c)
	t0 := m.committed
	t1 := t0.Add(time.Hour)
	beginSlotEvent(t, m, c, "S1", t1, "d1")
	if !IsCode(lateErr, CodeTimerBeforeSlot) {
		t.Fatalf("late drain registration error = %v, want TimerBeforeSlot", lateErr)
	}
	if m.pendingTimerCount(testParticipant) != 0 || m.timerCount(testParticipant) != 0 {
		t.Fatal("rejected late drain registration stored a timer")
	}
	if m.slotCancelReason() != string(CodeLateTimerBeforeSlot) {
		t.Fatalf("cancel reason = %q", m.slotCancelReason())
	}
	if m.ackCount("ready") != 1 {
		t.Fatalf("ready call count = %d", m.ackCount("ready"))
	}
	// Authority sends slot_cancel before activation; no clock visibility change.
	m.setSlotPhase("preparing-reselect")
	cancelEv := m.appendEvent(testParticipant, EventSlotCancel, SlotCancelPayload{
		SlotID: "S1", SlotTime: NewTimestamp(t1), Reason: string(CodeLateTimerBeforeSlot),
	})
	if err := c.HandleEvent(context.Background(), cancelEv, nil); err != nil {
		t.Fatalf("slot_cancel: %v", err)
	}
	if c.Owner().SlotPhase() != SlotPhasePreparingReselect {
		t.Fatalf("slot phase = %s, want preparing-reselect", c.Owner().SlotPhase())
	}
	if m.ackCount("cancel-ack") != 1 {
		t.Fatalf("cancel-ack calls = %d", m.ackCount("cancel-ack"))
	}
	if !c.VisibleTime().Equal(t0) || !c.CommittedTime().Equal(t0) {
		t.Fatal("slot_cancel changed clock visibility")
	}
	// Still fenced in preparing-reselect.
	if !IsCode(c.Owner().CheckBusiness(), CodeAdvanceInProgress) {
		t.Fatalf("business allowed in preparing-reselect: %v", c.Owner().CheckBusiness())
	}
	// New slot_begin with a new slot id and time; old cancelled slot never
	// activated.
	t2 := t0.Add(2 * time.Hour)
	m.setSlot(&mockSlot{
		id: "S2", time: t2, target: t2, phase: "preparing", drainToken: "d2", knownWakes: map[string]WakeEvent{},
	})
	ev2 := m.appendEvent(testParticipant, EventSlotBegin, SlotBeginPayload{
		SlotID: "S2", SlotTime: NewTimestamp(t2), TargetTime: NewTimestamp(t2), DrainToken: "d2",
	})
	if err := c.HandleEvent(context.Background(), ev2, nil); err != nil {
		t.Fatalf("new slot_begin after cancel: %v", err)
	}
	if beginCalls != 2 {
		t.Fatalf("SlotBegin hook calls = %d", beginCalls)
	}
	if m.lastReadyRequest().SlotID != "S2" || m.ackCount("ready") != 2 {
		t.Fatalf("ready for reselected slot: lastReady=%q readyCalls=%d", m.lastReadyRequest().SlotID, m.ackCount("ready"))
	}
	if c.Owner().SlotPhase() != SlotPhaseReady || c.Owner().State() != StateHealthyActive {
		t.Fatalf("owner after reselect: state=%s phase=%s", c.Owner().State(), c.Owner().SlotPhase())
	}
	if !c.VisibleTime().Equal(t0) {
		t.Fatal("new preparing slot changed visible time")
	}
}

func TestCancelAckTimeoutEscalatesToAbort(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	c := m.client(t, testParticipant)
	mustConnect(t, c)
	t1 := m.committed.Add(time.Hour)
	beginSlotEvent(t, m, c, "S1", t1, "d1")
	m.setSlotPhase("preparing-reselect")
	ev := m.appendEvent(testParticipant, EventSlotAbort, SlotAbortPayload{
		SlotID: "S1", Code: CodeAckTimeout, Detail: "cancel-ack timeout",
	})
	err := c.HandleEvent(context.Background(), ev, nil)
	if !IsCode(err, CodeAckTimeout) {
		t.Fatalf("abort error = %v", err)
	}
	if c.Owner().State() != StateIncomplete || c.Owner().Status().Failure.Code != CodeAckTimeout {
		t.Fatalf("owner status = %+v", c.Owner().Status())
	}
	if !c.CommittedTime().Equal(m.committed) {
		t.Fatal("cancel-ack timeout advanced committed time")
	}
}

func TestWakeAckJournalingIdempotencyRetryFailedIncompleteA1A2A3A5(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	c := m.client(t, testParticipant)
	mustConnect(t, c)
	t1 := m.committed.Add(time.Hour)
	startActiveSlot(t, m, c, "S1", t1, "d1")

	// A1: execute wake once; replaying the same execution key returns stored ack.
	wake1 := WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: "t1", LeaseToken: "l1",
		BatchIndex: 0, DueTime: NewTimestamp(t1), SlotTime: NewTimestamp(t1),
	}
	var handled atomic.Int32
	handler1 := func(ctx context.Context, w WakeEvent) (WakeResult, error) {
		handled.Add(1)
		if WakeTokenFromContext(ctx) != "l1" {
			t.Errorf("wake token in handler = %q", WakeTokenFromContext(ctx))
		}
		return WakeResult{Result: AckOK}, nil
	}
	m.setActiveWake("S1", &wake1)
	ev := m.appendEvent(testParticipant, EventWake, wake1)
	if err := c.HandleEvent(context.Background(), ev, handler1); err != nil {
		t.Fatalf("wake 1: %v", err)
	}
	if handled.Load() != 1 {
		t.Fatalf("handler count = %d", handled.Load())
	}
	if rec, found, _ := c.Journal().Get(ExecutionKey{
		WorldID: m.worldID, Epoch: "E1", ParticipantID: testParticipant,
		Incarnation: "I1", SlotID: "S1", TimerID: "t1", LeaseToken: "l1",
	}); !found || rec.Result != AckOK {
		t.Fatalf("journal record = %+v found=%v", rec, found)
	}
	// Replay same wake (new stream sequence, same execution key/lease).
	m.setActiveWake("S1", &wake1)
	evReplay := m.appendEvent(testParticipant, EventWake, wake1)
	if err := c.HandleEvent(context.Background(), evReplay, handler1); err != nil {
		t.Fatalf("wake replay: %v", err)
	}
	if handled.Load() != 1 {
		t.Fatalf("replayed wake re-ran handler: count=%d", handled.Load())
	}
	if j, ok := c.Journal().(*MemoryJournal); ok && j.Len() != 1 {
		t.Fatalf("journal records = %d", j.Len())
	}

	// A2/A3: retry handler registers a future timer and acks retry. Lost ack
	// response is retried idempotently; conflicting retry is AckConflict.
	m.setDropNextAck("wake", 1)
	wake2 := WakeEvent{
		WakeID: "W2", SlotID: "S1", TimerID: "t2", LeaseToken: "l2",
		BatchIndex: 0, DueTime: NewTimestamp(t1), SlotTime: NewTimestamp(t1),
	}
	m.setActiveWake("S1", &wake2)
	handler2 := func(ctx context.Context, w WakeEvent) (WakeResult, error) {
		resp, err := c.RegisterTimer(ctx, TimerRegisterRequest{
			TimerID: "retry-timer", OwnerID: "engine",
			DueTime: NewTimestamp(t1.Add(5 * time.Minute)),
		})
		if err != nil {
			t.Errorf("retry timer register: %v", err)
		}
		if resp == nil || resp.State != "pending" {
			t.Errorf("retry timer resp = %+v", resp)
		}
		return WakeResult{Result: AckRetry}, nil
	}
	ev2 := m.appendEvent(testParticipant, EventWake, wake2)
	if err := c.HandleEvent(context.Background(), ev2, handler2); err != nil {
		t.Fatalf("wake 2: %v", err)
	}
	if res, ok := m.wakeAckResult("S1", "W2", "l2"); !ok || res != AckRetry {
		t.Fatalf("wake 2 ack = %q ok=%v", res, ok)
	}
	if m.slotIncomplete() {
		t.Fatal("retry ack aborted slot")
	}
	foundRetry := false
	for _, tm := range c.PendingTimers() {
		if tm.TimerID == "retry-timer" && tm.DueTime.Time.Equal(t1.Add(5*time.Minute)) {
			foundRetry = true
		}
	}
	if !foundRetry {
		t.Fatalf("retry timer not pending locally: %+v", c.PendingTimers())
	}
	// Client-side conflicting case for the same wake key.
	if _, err := c.AckWake(context.Background(), wake2, WakeResult{Result: AckFailed}); !IsCode(err, CodeAckConflict) {
		t.Fatalf("client conflicting wake ack = %v", err)
	}
	// Authority-side conflicting retry returns 409 AckConflict.
	rawReq := WakeAckRequest{
		ProtocolVersion: ProtocolVersion, WorldID: m.worldID, Epoch: "E1",
		ParticipantID: testParticipant, Incarnation: "I1", SlotID: "S1",
		WakeID: "W2", LeaseToken: "l2", Result: AckFailed, CascadedTimerIDs: []string{},
	}
	httpResp, body := m.rawRequest(t, http.MethodPost, "/v1/wakes/W2/ack",
		map[string]string{"Authorization": "Bearer test-token"}, rawReq)
	if httpResp.StatusCode != http.StatusConflict || !strings.Contains(string(body), string(CodeAckConflict)) {
		t.Fatalf("authority conflicting wake ack status=%d body=%s", httpResp.StatusCode, body)
	}
	if res, _ := m.wakeAckResult("S1", "W2", "l2"); res != AckRetry {
		t.Fatalf("conflicting ack mutated original result: %q", res)
	}

	// A5: business failed continues the slot.
	wake3 := WakeEvent{
		WakeID: "W3", SlotID: "S1", TimerID: "t3", LeaseToken: "l3",
		BatchIndex: 0, DueTime: NewTimestamp(t1), SlotTime: NewTimestamp(t1),
	}
	m.setActiveWake("S1", &wake3)
	ev3 := m.appendEvent(testParticipant, EventWake, wake3)
	if err := c.HandleEvent(context.Background(), ev3, func(context.Context, WakeEvent) (WakeResult, error) {
		return WakeResult{Result: AckFailed, Error: &AckError{Code: "BusinessFailure", Message: "terminal"}}, nil
	}); err != nil {
		t.Fatalf("failed wake: %v", err)
	}
	if m.slotIncomplete() {
		t.Fatal("business failed ack abandoned slot")
	}
	if res, _ := m.wakeAckResult("S1", "W3", "l3"); res != AckFailed {
		t.Fatalf("business failed ack = %q", res)
	}
	// Handler error cannot be proven settled: incomplete -> slot abort.
	wake4 := WakeEvent{
		WakeID: "W4", SlotID: "S1", TimerID: "t4", LeaseToken: "l4",
		BatchIndex: 0, DueTime: NewTimestamp(t1), SlotTime: NewTimestamp(t1),
	}
	m.setActiveWake("S1", &wake4)
	ev4 := m.appendEvent(testParticipant, EventWake, wake4)
	if err := c.HandleEvent(context.Background(), ev4, func(context.Context, WakeEvent) (WakeResult, error) {
		return WakeResult{}, errors.New("handler cannot prove quiescence")
	}); err != nil {
		t.Fatalf("handler error wake: %v", err)
	}
	if !m.slotIncomplete() {
		t.Fatal("handler error did not force incomplete ack/abort")
	}
	if res, _ := m.wakeAckResult("S1", "W4", "l4"); res != AckIncomplete {
		t.Fatalf("handler error ack = %q, want incomplete", res)
	}
}

func TestSlotAckWindowsRetryConflictAndCommitAckA4(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	c := m.client(t, testParticipant)
	mustConnect(t, c)
	t1 := m.committed.Add(time.Hour)
	beginSlotEvent(t, m, c, "S1", t1, "d1")
	if m.ackCount("ready") != 1 {
		t.Fatalf("ready calls = %d", m.ackCount("ready"))
	}
	// Identical ready retry returns stored result without duplicate state.
	if _, err := c.Ready(context.Background(), "S1", ReadyOptions{}); err != nil {
		t.Fatalf("identical ready retry: %v", err)
	}
	if m.ackCount("ready") != 1 {
		t.Fatalf("identical ready retry hit authority again: calls=%d", m.ackCount("ready"))
	}
	// Conflicting ready retry returns AckConflict.
	if _, err := c.Ready(context.Background(), "S1", ReadyOptions{Status: "incomplete", Reason: "conflict"}); !IsCode(err, CodeAckConflict) {
		t.Fatalf("conflicting ready retry = %v", err)
	}
	activateSlotEvent(t, m, c, "S1", t1)
	// After activation, ready is out of its acceptance window.
	if _, err := c.Ready(context.Background(), "S1", ReadyOptions{}); !IsCode(err, CodeSlotFenced) {
		t.Fatalf("ready after activate = %v, want SlotFenced", err)
	}

	// Complete with a lost HTTP response is retried identically and returns
	// the stored result (no duplicate state change or slot abort).
	m.setSlotPhase("draining")
	m.setDropNextAck("complete", 1)
	evDrain := m.appendEvent(testParticipant, EventSlotDrain, SlotDrainPayload{SlotID: "S1"})
	if err := c.HandleEvent(context.Background(), evDrain, nil); err != nil {
		t.Fatalf("slot_drain: %v", err)
	}
	if m.ackCount("complete") != 2 {
		t.Fatalf("complete retry calls = %d, want 2", m.ackCount("complete"))
	}
	if m.slotCompleteStatus() != "ok" || m.slotIncomplete() {
		t.Fatalf("complete state status=%q incomplete=%v", m.slotCompleteStatus(), m.slotIncomplete())
	}
	if _, err := c.Complete(context.Background(), "S1", CompleteOptions{}); err != nil {
		t.Fatalf("identical complete retry: %v", err)
	}
	if m.ackCount("complete") != 2 {
		t.Fatalf("identical complete retry hit authority: calls=%d", m.ackCount("complete"))
	}
	if _, err := c.Complete(context.Background(), "S1", CompleteOptions{Status: "incomplete", Reason: "x"}); !IsCode(err, CodeAckConflict) {
		t.Fatalf("conflicting complete retry = %v", err)
	}

	// Commit with lost commit-ack response; valid post-commit window.
	m.setSlotPhase("committed")
	m.setDropNextAck("commit-ack", 1)
	evCommit := m.appendEvent(testParticipant, EventSlotCommit, SlotCommitPayload{SlotID: "S1", SlotTime: NewTimestamp(t1)})
	if err := c.HandleEvent(context.Background(), evCommit, nil); err != nil {
		t.Fatalf("slot_commit: %v", err)
	}
	if !m.slotCommitAcked() || m.ackCount("commit-ack") != 2 {
		t.Fatalf("commit-ack retry: acked=%v calls=%d", m.slotCommitAcked(), m.ackCount("commit-ack"))
	}
	if _, err := c.CommitAck(context.Background(), "S1"); err != nil {
		t.Fatalf("valid post-commit commit-ack retry: %v", err)
	}
	if _, err := c.Complete(context.Background(), "S1", CompleteOptions{}); !IsCode(err, CodeSlotFenced) {
		t.Fatalf("complete after commit = %v, want SlotFenced", err)
	}

	// Next slot fences the old commit-ack.
	t2 := t1.Add(time.Hour)
	beginSlotEvent(t, m, c, "S2", t2, "d2")
	if _, err := c.CommitAck(context.Background(), "S1"); !IsCode(err, CodeSlotFenced) {
		t.Fatalf("old commit-ack after next slot_begin = %v, want SlotFenced", err)
	}
	// Cancel-ack window and retry/conflict.
	m.setSlotPhase("preparing-reselect")
	evCancel := m.appendEvent(testParticipant, EventSlotCancel, SlotCancelPayload{SlotID: "S2", Reason: string(CodeLateTimerBeforeSlot)})
	if err := c.HandleEvent(context.Background(), evCancel, nil); err != nil {
		t.Fatalf("slot_cancel: %v", err)
	}
	if m.ackCount("cancel-ack") != 1 {
		t.Fatalf("cancel-ack calls = %d", m.ackCount("cancel-ack"))
	}
	if _, err := c.CancelAck(context.Background(), "S2"); err != nil {
		t.Fatalf("identical cancel-ack retry: %v", err)
	}
	if m.ackCount("cancel-ack") != 1 {
		t.Fatalf("identical cancel-ack retry hit authority: calls=%d", m.ackCount("cancel-ack"))
	}
	if _, err := c.cancelAckWithStatus(context.Background(), "S2", "incomplete", "conflict"); !IsCode(err, CodeAckConflict) {
		t.Fatalf("conflicting cancel-ack retry = %v", err)
	}
	t3 := t2.Add(time.Hour)
	beginSlotEvent(t, m, c, "S3", t3, "d3")
	if _, err := c.CancelAck(context.Background(), "S2"); !IsCode(err, CodeSlotFenced) {
		t.Fatalf("old cancel-ack after next slot_begin = %v, want SlotFenced", err)
	}
}

func TestCancelTimerIdempotencyAndFenceA6(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	c := m.client(t, testParticipant)
	mustConnect(t, c)
	// Cancel idle timer, then retry cancel idempotently.
	due := m.committed.Add(2 * time.Hour)
	if _, err := c.RegisterTimer(context.Background(), TimerRegisterRequest{
		TimerID: "cancel-me", OwnerID: "test", DueTime: NewTimestamp(due),
	}); err != nil {
		t.Fatal(err)
	}
	resp1, err := c.CancelTimer(context.Background(), "cancel-me")
	if err != nil || resp1.State != "canceled" {
		t.Fatalf("cancel = %+v, %v", resp1, err)
	}
	if m.pendingTimerCount(testParticipant) != 0 {
		t.Fatal("canceled timer still pending")
	}
	resp2, err := c.CancelTimer(context.Background(), "cancel-me")
	if err != nil || resp2.State != "canceled" {
		t.Fatalf("idempotent cancel = %+v, %v", resp2, err)
	}
	if m.cancelCallsCount() != 2 {
		t.Fatalf("cancel calls = %d", m.cancelCallsCount())
	}

	// Register a timer due within a slot fence; cancel after slot_begin must be
	// rejected with TimerLocked and never silently drop the timer.
	dueFenced := m.committed.Add(30 * time.Minute)
	if _, err := c.RegisterTimer(context.Background(), TimerRegisterRequest{
		TimerID: "fenced-timer", OwnerID: "test", DueTime: NewTimestamp(dueFenced),
	}); err != nil {
		t.Fatal(err)
	}
	slotTime := m.committed.Add(time.Hour)
	beginSlotEvent(t, m, c, "S1", slotTime, "d1")
	_, err = c.CancelTimer(context.Background(), "fenced-timer")
	if !IsCode(err, CodeTimerLocked) {
		t.Fatalf("fenced cancel error = %v, want TimerLocked", err)
	}
	if ClassifyErrorFor(err, OpTimer) != ClassOperation {
		t.Fatalf("fenced cancel class = %s", ClassifyErrorFor(err, OpTimer))
	}
	if c.Owner().State().Terminal() {
		t.Fatal("operation-level TimerLocked changed terminal state")
	}
	if m.pendingTimerCount(testParticipant) != 1 {
		t.Fatal("fenced due timer was silently dropped")
	}
}

func TestWakeOrderingCascadeAndActivePastDueO2O3(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	c := m.client(t, testParticipant)
	mustConnect(t, c)
	t1 := m.committed.Add(time.Hour)
	// z is due at T, registered before the slot.
	if _, err := c.RegisterTimer(context.Background(), TimerRegisterRequest{
		TimerID: "z", OwnerID: "owner", DueTime: NewTimestamp(t1),
	}); err != nil {
		t.Fatal(err)
	}
	startActiveSlot(t, m, c, "S1", t1, "d1")

	wakeZ := WakeEvent{
		WakeID: "W-z", SlotID: "S1", TimerID: "z", LeaseToken: "lz",
		BatchIndex: 0, DueTime: NewTimestamp(t1), SlotTime: NewTimestamp(t1),
	}
	m.setActiveWake("S1", &wakeZ)
	var cascadeDue time.Time = t1
	var pastErr error
	var handlerCalls atomic.Int32
	ev := m.appendEvent(testParticipant, EventWake, wakeZ)
	err := c.HandleEvent(context.Background(), ev, func(ctx context.Context, w WakeEvent) (WakeResult, error) {
		handlerCalls.Add(1)
		// O2: register cascade a due T (same instant -> next batch).
		if _, err := c.RegisterTimer(ctx, TimerRegisterRequest{
			TimerID: "a", OwnerID: "owner", DueTime: NewTimestamp(cascadeDue),
		}); err != nil {
			t.Errorf("cascade register: %v", err)
		}
		// O3: active-slot past-due timer rejected with TimerInPast, no timer.
		_, pastErr = c.RegisterTimer(ctx, TimerRegisterRequest{
			TimerID: "past-active", OwnerID: "owner",
			DueTime: NewTimestamp(w.SlotTime.Time.Add(-time.Millisecond)),
		})
		return WakeResult{Result: AckOK}, nil
	})
	if err != nil {
		t.Fatalf("wake z: %v", err)
	}
	if handlerCalls.Load() != 1 {
		t.Fatalf("handler count = %d", handlerCalls.Load())
	}
	if !IsCode(pastErr, CodeTimerInPast) {
		t.Fatalf("active past-due error = %v, want TimerInPast", pastErr)
	}
	if m.hasTimer(testParticipant, "past-active") {
		t.Fatal("active past-due timer stored")
	}
	batches := m.pendingTimersByBatch(t1)
	if len(batches[1]) != 1 || batches[1][0] != "a" {
		t.Fatalf("cascade batch assignment = %+v, want batch 1 [a]", batches)
	}
	if len(batches[0]) != 0 {
		t.Fatalf("unexpected batch 0 timers: %+v (z should be terminal)", batches[0])
	}
}

func TestReconnectClassificationAndBackoffE1(t *testing.T) {
	// Fatal attach error (auth) -> lost immediately, no retry.
	{
		m := newMockAuthority(t)
		defer m.close()
		cfg := m.config(testParticipant)
		cfg.Token = "wrong-token"
		c, err := NewClient(cfg, WithSleep(func(context.Context, time.Duration) error {
			t.Error("fatal attach error must not sleep/retry")
			return nil
		}))
		if err != nil {
			t.Fatal(err)
		}
		err = c.Connect(context.Background())
		if !IsCode(err, CodeUnauthorized) {
			t.Fatalf("wrong token error = %v", err)
		}
		if c.Owner().State() != StateLost || c.Owner().Status().Failure.Code != CodeUnauthorized {
			t.Fatalf("owner after fatal = %+v", c.Owner().Status())
		}
		if m.attachCallsCount() != 1 {
			t.Fatalf("fatal attach retried: calls=%d", m.attachCallsCount())
		}
	}

	// Transport/5xx retries reuse the same attach_id with exponential backoff
	// until the attempt cap, then transition to lost/incomplete.
	{
		var calls atomic.Int32
		var mu = make(chan struct{}, 1)
		var attachIDs []string
		mu <- struct{}{}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req AttachRequest
			_ = jsonDecode(r, &req)
			<-mu
			calls.Add(1)
			attachIDs = append(attachIDs, req.AttachID)
			mu <- struct{}{}
			writeMockError(w, http.StatusServiceUnavailable, CodeUnavailable, "authority unavailable", true)
		}))
		defer server.Close()
		cfg := Config{
			SourceURL: server.URL, WorldID: "world-a", ParticipantID: testParticipant,
			Token: "test-token", AllowInsecureLoopback: true,
			Reconnect: ReconnectPolicy{Base: 10 * time.Millisecond, Multiplier: 2, Cap: time.Second, MaxAttempts: 3, Jitter: 0},
		}
		var sleeps []time.Duration
		c, err := NewClient(cfg,
			WithIDGenerator(func(string) string { return "fixed-attach-id" }),
			WithSleep(func(ctx context.Context, d time.Duration) error {
				sleeps = append(sleeps, d)
				return nil
			}),
			WithRNG(func() float64 { return 0 }),
		)
		if err != nil {
			t.Fatal(err)
		}
		err = c.Connect(context.Background())
		if !IsCode(err, CodeConnectFailed) {
			t.Fatalf("retry cap error = %v", err)
		}
		if c.Owner().State() != StateLost || c.Owner().Status().Failure.Code != CodeConnectFailed {
			t.Fatalf("owner after retry cap = %+v", c.Owner().Status())
		}
		if calls.Load() != 3 {
			t.Fatalf("attach attempts = %d, want 3", calls.Load())
		}
		if len(sleeps) != 2 || sleeps[0] != 10*time.Millisecond || sleeps[1] != 20*time.Millisecond {
			t.Fatalf("backoff sleeps = %v, want [10ms 20ms]", sleeps)
		}
		for _, id := range attachIDs {
			if id != "fixed-attach-id" {
				t.Fatalf("uncertain attach retry changed attach_id: %v", attachIDs)
			}
		}
	}

	// Resync action uses a fresh logical attach with a new attach_id.
	{
		m := newMockAuthority(t)
		defer m.close()
		c := m.client(t, testParticipant)
		mustConnect(t, c)
		m.setStreamResyncNext(true)
		if _, err := c.OpenStream(context.Background()); !IsCode(err, CodeResyncRequired) {
			t.Fatalf("stream resync error = %v", err)
		}
		before := len(m.attachIDsCopy())
		if _, err := c.Reconnect(context.Background()); err != nil {
			t.Fatalf("Reconnect after resync: %v", err)
		}
		if len(m.attachIDsCopy()) != before+1 || m.attachIDsCopy()[before] == m.attachIDsCopy()[before-1] {
			t.Fatalf("resync attach ids = %v", m.attachIDsCopy())
		}
		req := m.attachRequestsCopy()[len(m.attachRequestsCopy())-1]
		if req.ExpectedEpoch != "E1" || req.RequestedIncarnation != "I1" {
			t.Fatalf("resync attach request = %+v", req)
		}
		if _, inc := c.Identity(); inc != "I1" || m.incarnationCounter() != 1 {
			t.Fatalf("resync adopted different incarnation: %s counter=%d", inc, m.incarnationCounter())
		}
	}

	// Operation-level error leaves connection/clock state healthy and does not
	// auto-retry or change the held time.
	{
		m := newMockAuthority(t)
		defer m.close()
		c := m.client(t, testParticipant)
		mustConnect(t, c)
		beforeClock := c.Now()
		beforeApplied := c.LastAppliedSequence()
		_, err := c.RegisterTimer(context.Background(), TimerRegisterRequest{
			TimerID: "past-op", OwnerID: "test", DueTime: NewTimestamp(m.committed.Add(-time.Second)),
		})
		if !IsCode(err, CodeTimerInPast) || ClassifyErrorFor(err, OpTimer) != ClassOperation {
			t.Fatalf("operation error = %v class=%s", err, ClassifyErrorFor(err, OpTimer))
		}
		if c.Owner().State() != StateHealthyIdle {
			t.Fatalf("operation error changed state: %s", c.Owner().State())
		}
		if !c.Now().Equal(beforeClock) || c.LastAppliedSequence() != beforeApplied {
			t.Fatal("operation error changed clock/stream cursor")
		}
		// Connection still healthy: a subsequent operation succeeds.
		if _, err := c.RegisterTimer(context.Background(), TimerRegisterRequest{
			TimerID: "future-op", OwnerID: "test", DueTime: NewTimestamp(m.committed.Add(time.Hour)),
		}); err != nil {
			t.Fatalf("connection unusable after operation error: %v", err)
		}
	}
}

func jsonDecode(r *http.Request, v any) error {
	return json.NewDecoder(r.Body).Decode(v)
}
