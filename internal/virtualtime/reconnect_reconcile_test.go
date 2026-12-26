package virtualtime

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"
)

func waitFor(t *testing.T, desc string, cond func() bool) {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		if cond() {
			return
		}
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for %s", desc)
		case <-time.After(time.Millisecond):
		}
	}
}

func startRun(t *testing.T, c *Client, handler WakeHandler) (context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, handler) }()
	return cancel, done
}

func stopRun(t *testing.T, cancel context.CancelFunc, done <-chan error) {
	t.Helper()
	cancel()
	select {
	case err := <-done:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("Run after cancel returned %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop after context cancel")
	}
}

func TestRunReconnectMidSlotOutstandingWakeIdempotent(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	c := m.client(t, testParticipant)
	mustConnect(t, c)
	t1 := m.committed.Add(time.Hour)
	m.setSlot(&mockSlot{
		id: "S1", time: t1, target: t1, phase: "active",
		drainToken: "d1", knownWakes: map[string]WakeEvent{},
	})
	wake := WakeEvent{
		WakeID: "W-run-recover", SlotID: "S1", TimerID: "t-recover", LeaseToken: "l-recover",
		BatchIndex: 0, DueTime: NewTimestamp(t1), SlotTime: NewTimestamp(t1),
	}
	m.setActiveWake("S1", &wake)
	// Force the first stream open to resync so Run must re-attach and reconcile
	// the mid-slot attach snapshot with the outstanding wake.
	m.setStreamResyncNext(true)

	var handled atomic.Int32
	handler := func(ctx context.Context, w WakeEvent) (WakeResult, error) {
		handled.Add(1)
		if w.WakeID != wake.WakeID {
			t.Errorf("resumed wake id = %q", w.WakeID)
		}
		return WakeResult{Result: AckOK}, nil
	}
	cancel, done := startRun(t, c, handler)

	waitFor(t, "Run reconnect reconciliation ack", func() bool {
		since, _ := m.streamRequests()
		res, ok := m.wakeAckResult("S1", wake.WakeID, wake.LeaseToken)
		return handled.Load() == 1 && ok && res == AckOK &&
			m.attachCallsCount() >= 2 && len(since) >= 2
	})
	ids := m.attachIDsCopy()
	if len(ids) < 2 || ids[0] == ids[1] {
		t.Fatalf("reconnect attach ids = %v", ids)
	}
	req := m.attachRequestLast()
	if req.ExpectedEpoch != "E1" || req.RequestedIncarnation != "I1" {
		t.Fatalf("reconnect attach expected state = %+v", req)
	}
	if c.Owner().State() != StateHealthyActive {
		t.Fatalf("owner state after mid-slot reconnect = %s", c.Owner().State())
	}
	if !c.VisibleTime().Equal(t1) {
		t.Fatalf("visible time after active-slot reconnect = %v, want %v", c.VisibleTime(), t1)
	}

	// Replay the same wake event on the resumed stream: the execution journal
	// returns the stored ack and never runs the handler again.
	m.appendEvent(testParticipant, EventWake, wake)
	waitFor(t, "replayed wake processed", func() bool {
		return c.LastAppliedSequence() >= 1
	})
	if handled.Load() != 1 {
		t.Fatalf("duplicate wake execution after reconnect replay: handled=%d", handled.Load())
	}
	if j, ok := c.Journal().(*MemoryJournal); ok && j.Len() != 1 {
		t.Fatalf("journal length = %d, want 1", j.Len())
	}
	stopRun(t, cancel, done)
}

func TestRunStreamReconcilesSnapshotBeforeStream(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	c := m.client(t, testParticipant)
	mustConnect(t, c)
	t1 := m.committed.Add(time.Hour)
	m.setSlot(&mockSlot{
		id: "S1", time: t1, target: t1, phase: "active",
		drainToken: "d1", knownWakes: map[string]WakeEvent{},
	})
	wake := WakeEvent{
		WakeID: "W-stream-recover", SlotID: "S1", TimerID: "t-stream", LeaseToken: "l-stream",
		BatchIndex: 0, DueTime: NewTimestamp(t1), SlotTime: NewTimestamp(t1),
	}
	m.setActiveWake("S1", &wake)
	if _, err := c.Reconnect(context.Background()); err != nil {
		t.Fatalf("Reconnect: %v", err)
	}
	m.setStreamCloseAfterReplay(true)
	var handled atomic.Int32
	err := c.RunStream(context.Background(), func(ctx context.Context, w WakeEvent) (WakeResult, error) {
		handled.Add(1)
		return WakeResult{Result: AckOK}, nil
	})
	if err != io.EOF && err != nil {
		t.Fatalf("RunStream returned %v", err)
	}
	if handled.Load() != 1 {
		t.Fatalf("RunStream did not reconcile outstanding wake: handled=%d", handled.Load())
	}
	if res, ok := m.wakeAckResult("S1", wake.WakeID, wake.LeaseToken); !ok || res != AckOK {
		t.Fatalf("RunStream wake ack = %q ok=%v", res, ok)
	}
}

func TestRunReconnectReconcilesReadyCompleteCommitState(t *testing.T) {
	cases := []struct {
		name        string
		phase       string
		readyStatus string
		complete    string
		commitAcked bool
		verify      func(*testing.T, *mockAuthority, *Client)
	}{
		{
			name:  "preparing needs ready",
			phase: "preparing",
			verify: func(t *testing.T, m *mockAuthority, c *Client) {
				if m.ackCount("ready") != 1 || m.slotReadyStatus() != "ready" {
					t.Fatalf("ready reconciliation: calls=%d status=%q", m.ackCount("ready"), m.slotReadyStatus())
				}
				if c.Owner().SlotPhase() != SlotPhaseReady {
					t.Fatalf("local phase = %s, want ready", c.Owner().SlotPhase())
				}
			},
		},
		{
			name:        "preparing already ready",
			phase:       "preparing",
			readyStatus: "ready",
			verify: func(t *testing.T, m *mockAuthority, c *Client) {
				if m.ackCount("ready") != 0 {
					t.Fatalf("already-ready snapshot re-posted ready: calls=%d", m.ackCount("ready"))
				}
				if c.Owner().SlotPhase() != SlotPhaseReady {
					t.Fatalf("local phase = %s, want ready", c.Owner().SlotPhase())
				}
			},
		},
		{
			name:  "draining needs complete",
			phase: "draining",
			verify: func(t *testing.T, m *mockAuthority, c *Client) {
				if m.ackCount("complete") != 1 || m.slotCompleteStatus() != "ok" {
					t.Fatalf("complete reconciliation: calls=%d status=%q", m.ackCount("complete"), m.slotCompleteStatus())
				}
				if c.Owner().State() != StateHealthyActive {
					t.Fatalf("state = %s, want healthy active", c.Owner().State())
				}
			},
		},
		{
			name:     "draining already complete",
			phase:    "draining",
			complete: "ok",
			verify: func(t *testing.T, m *mockAuthority, c *Client) {
				if m.ackCount("complete") != 0 {
					t.Fatalf("already-complete snapshot re-posted complete: calls=%d", m.ackCount("complete"))
				}
			},
		},
		{
			name:  "committed needs commit-ack",
			phase: "committed",
			verify: func(t *testing.T, m *mockAuthority, c *Client) {
				if m.ackCount("commit-ack") != 1 || !m.slotCommitAcked() {
					t.Fatalf("commit reconciliation: calls=%d acked=%v", m.ackCount("commit-ack"), m.slotCommitAcked())
				}
				if c.Owner().State() != StateHealthyIdle {
					t.Fatalf("state = %s, want healthy idle", c.Owner().State())
				}
				if !c.CommittedTime().Equal(m.committed) {
					t.Fatalf("committed time = %v, want %v", c.CommittedTime(), m.committed)
				}
			},
		},
		{
			name:        "committed already acked",
			phase:       "committed",
			commitAcked: true,
			verify: func(t *testing.T, m *mockAuthority, c *Client) {
				if m.ackCount("commit-ack") != 0 {
					t.Fatalf("already-acked snapshot re-posted commit-ack: calls=%d", m.ackCount("commit-ack"))
				}
				if c.Owner().State() != StateHealthyIdle {
					t.Fatalf("state = %s, want healthy idle", c.Owner().State())
				}
			},
		},
		{
			name:  "preparing-reselect needs cancel-ack",
			phase: "preparing-reselect",
			verify: func(t *testing.T, m *mockAuthority, c *Client) {
				if m.ackCount("cancel-ack") != 1 {
					t.Fatalf("cancel-ack reconciliation calls = %d", m.ackCount("cancel-ack"))
				}
				if c.Owner().SlotPhase() != SlotPhasePreparingReselect {
					t.Fatalf("local phase = %s", c.Owner().SlotPhase())
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := newMockAuthority(t)
			defer m.close()
			c := m.client(t, testParticipant)
			mustConnect(t, c)
			slotTime := m.committed.Add(time.Hour)
			if tc.phase == "committed" {
				slotTime = m.committed
			}
			m.setSlot(&mockSlot{
				id: "S1", time: slotTime, target: slotTime, phase: tc.phase,
				drainToken: "d1", readyStatus: tc.readyStatus,
				completeStatus: tc.complete, commitAcked: tc.commitAcked,
				knownWakes: map[string]WakeEvent{},
			})
			m.setStreamResyncNext(true)
			cancel, done := startRun(t, c, nil)
			waitFor(t, "second stream open after reconciliation", func() bool {
				since, _ := m.streamRequests()
				return m.attachCallsCount() >= 2 && len(since) >= 2
			})
			// Give the live run a moment to settle on the reconciled state by
			// waiting for the expected acknowledgement/status condition first.
			waitFor(t, "reconciled state", func() bool {
				switch tc.name {
				case "preparing needs ready":
					return m.ackCount("ready") == 1 && c.Owner().SlotPhase() == SlotPhaseReady
				case "preparing already ready":
					return c.Owner().SlotPhase() == SlotPhaseReady
				case "draining needs complete":
					return m.ackCount("complete") == 1 && m.slotCompleteStatus() == "ok"
				case "draining already complete":
					return true
				case "committed needs commit-ack":
					return m.ackCount("commit-ack") == 1 && m.slotCommitAcked()
				case "committed already acked":
					return c.Owner().State() == StateHealthyIdle
				case "preparing-reselect needs cancel-ack":
					return m.ackCount("cancel-ack") == 1
				}
				return true
			})
			tc.verify(t, m, c)
			stopRun(t, cancel, done)
		})
	}
}

func TestRunReconnectAfterAckLossUsesJournalAndAckIdempotency(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	// One attempt so the dropped ack response surfaces to the Run loop and
	// forces reconnect reconciliation rather than an in-place retry.
	c := m.client(t, testParticipant, WithAckRetryAttempts(1))
	mustConnect(t, c)
	t1 := m.committed.Add(time.Hour)
	// Put the client into an active slot first so the live stream can dispatch
	// a wake event; the local slot/sequence state is real, not just a mock slot.
	startActiveSlot(t, m, c, "S1", t1, "d1")
	wake := WakeEvent{
		WakeID: "W-ack-loss", SlotID: "S1", TimerID: "t-ack-loss", LeaseToken: "l-ack-loss",
		BatchIndex: 0, DueTime: NewTimestamp(t1), SlotTime: NewTimestamp(t1),
	}
	m.setActiveWake("S1", &wake)
	m.setDropNextAck("wake", 1)

	var handled atomic.Int32
	handler := func(ctx context.Context, w WakeEvent) (WakeResult, error) {
		handled.Add(1)
		return WakeResult{Result: AckOK}, nil
	}
	cancel, done := startRun(t, c, handler)
	waitFor(t, "initial live stream open", func() bool {
		since, _ := m.streamRequests()
		return len(since) >= 1
	})
	// Deliver wake; client journals the ack, but the authority drops the HTTP
	// response. Run must reconnect, reconcile the snapshot's outstanding wake,
	// and replay the stored ack without re-running the handler.
	m.appendEvent(testParticipant, EventWake, wake)
	waitFor(t, "ack-loss reconnect reconciliation", func() bool {
		since, _ := m.streamRequests()
		res, ok := m.wakeAckResult("S1", wake.WakeID, wake.LeaseToken)
		return handled.Load() == 1 && ok && res == AckOK &&
			m.attachCallsCount() >= 2 && len(since) >= 2 &&
			m.ackCount("wake") >= 2
	})
	if j, ok := c.Journal().(*MemoryJournal); ok && j.Len() != 1 {
		t.Fatalf("journal length = %d, want 1", j.Len())
	}
	// Idempotent replay of the same wake event after reconnect.
	evReplay := m.appendEvent(testParticipant, EventWake, wake)
	deadline := time.After(2 * time.Second)
	for c.LastAppliedSequence() < 4 {
		select {
		case err := <-done:
			t.Fatalf("Run exited before replay processed: %v (event seq=%d lastApplied=%d)", err, evReplay.Sequence, c.LastAppliedSequence())
		case <-deadline:
			since, _ := m.streamRequests()
			t.Fatalf("replay timeout: event seq=%d lastApplied=%d since=%v attachCalls=%d handled=%d ackCalls=%d state=%s",
				evReplay.Sequence, c.LastAppliedSequence(), since, m.attachCallsCount(), handled.Load(), m.ackCount("wake"), c.Owner().State())
		case <-time.After(time.Millisecond):
		}
	}
	if handled.Load() != 1 {
		t.Fatalf("handler re-ran after ack-loss reconnect/replay: handled=%d", handled.Load())
	}
	stopRun(t, cancel, done)
}

func TestFetchAndApplyStatusWithHandlerReconciles(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	c := m.client(t, testParticipant)
	mustConnect(t, c)
	t1 := m.committed.Add(time.Hour)
	m.setSlot(&mockSlot{
		id: "S1", time: t1, target: t1, phase: "draining",
		drainToken: "d1", knownWakes: map[string]WakeEvent{},
	})
	if _, err := c.FetchAndApplyStatusWithHandler(context.Background(), nil); err != nil {
		t.Fatalf("FetchAndApplyStatusWithHandler: %v", err)
	}
	if m.ackCount("complete") != 1 || m.slotCompleteStatus() != "ok" {
		t.Fatalf("status snapshot complete reconciliation: calls=%d status=%q", m.ackCount("complete"), m.slotCompleteStatus())
	}
}
