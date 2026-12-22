package conformance_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

type testHooks struct {
	virtualtime.NopSlotHooks
	begin  func(context.Context, virtualtime.SlotBeginPayload) error
	cancel func(context.Context, virtualtime.SlotCancelPayload) error
	act    func(context.Context, virtualtime.SlotActivatePayload) error
	drain  func(context.Context, virtualtime.SlotDrainPayload) error
	commit func(context.Context, virtualtime.SlotCommitPayload) error
	abort  func(context.Context, virtualtime.SlotAbortPayload)
}

func (h *testHooks) SlotBegin(ctx context.Context, ev virtualtime.SlotBeginPayload) error {
	if h.begin != nil {
		return h.begin(ctx, ev)
	}
	return nil
}
func (h *testHooks) SlotCancel(ctx context.Context, ev virtualtime.SlotCancelPayload) error {
	if h.cancel != nil {
		return h.cancel(ctx, ev)
	}
	return nil
}
func (h *testHooks) SlotActivate(ctx context.Context, ev virtualtime.SlotActivatePayload) error {
	if h.act != nil {
		return h.act(ctx, ev)
	}
	return nil
}
func (h *testHooks) SlotDrain(ctx context.Context, ev virtualtime.SlotDrainPayload) error {
	if h.drain != nil {
		return h.drain(ctx, ev)
	}
	return nil
}
func (h *testHooks) SlotCommit(ctx context.Context, ev virtualtime.SlotCommitPayload) error {
	if h.commit != nil {
		return h.commit(ctx, ev)
	}
	return nil
}
func (h *testHooks) SlotAbort(ctx context.Context, ev virtualtime.SlotAbortPayload) {
	if h.abort != nil {
		h.abort(ctx, ev)
	}
}

func TestCrossIdleSlotAckWindowsAndResponseLossS1A4T1(t *testing.T) {
	f := newFixture(t, nil)
	c := f.client("p1")
	h := f.startRun(t, c, nil)
	defer h.stop()

	res, aerr := f.advance(time.Hour)
	if aerr != nil {
		t.Fatalf("advance: %v", aerr)
	}
	if res.Incomplete || len(res.Slots) != 1 || !res.Slots[0].Committed || !res.Slots[0].Idle {
		t.Fatalf("slot summary = %+v", res.Slots)
	}
	if !c.CommittedTime().Equal(baseTime.Add(time.Hour)) || !c.Now().Equal(baseTime.Add(time.Hour)) {
		t.Fatalf("client committed/now = %v/%v", c.CommittedTime(), c.Now())
	}
	if c.Owner().State() != virtualtime.StateHealthyIdle {
		t.Fatalf("state = %s", c.Owner().State())
	}
	slotID := res.Slots[0].SlotID
	// Post-commit commit-ack retry is valid within its window.
	if _, err := c.CommitAck(context.Background(), slotID); err != nil {
		t.Fatalf("post-commit commit-ack: %v", err)
	}
	// Out-of-window ready/complete acks are rejected locally as SlotFenced.
	if _, err := c.Ready(context.Background(), slotID, virtualtime.ReadyOptions{}); !hasCode(err, virtualtime.CodeSlotFenced) {
		t.Fatalf("ready out of window error = %v, want SlotFenced", err)
	}
	if _, err := c.Complete(context.Background(), slotID, virtualtime.CompleteOptions{}); !hasCode(err, virtualtime.CodeSlotFenced) {
		t.Fatalf("complete out of window error = %v, want SlotFenced", err)
	}
	// T1-style client barrier during an active slot is covered by checking
	// owner business/admin checks during a live slot via hooks.
	readyBarred := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var c2 *virtualtime.Client
	c2 = f.client("p2", virtualtime.WithHooks(&testHooks{
		act: func(ctx context.Context, ev virtualtime.SlotActivatePayload) error {
			var first error
			if err := c2.Owner().CheckBusiness(); !hasCode(err, virtualtime.CodeAdvanceInProgress) {
				first = err
			} else if err := c2.Owner().CheckReady(); !hasCode(err, virtualtime.CodeAdvanceInProgress) {
				first = err
			} else if err := c2.Owner().CheckAdmin(); !hasCode(err, virtualtime.CodeBarrierActive) {
				first = err
			} else if err := c2.Owner().CheckAdminExport(); !hasCode(err, virtualtime.CodeBarrierActive) {
				first = err
			}
			readyBarred <- first
			return nil
		},
	}))
	h2 := f.startRun(t, c2, nil)
	defer h2.stop()
	res2, aerr2 := f.advance(2 * time.Hour)
	if aerr2 != nil {
		t.Fatalf("advance p2: %v", aerr2)
	}
	select {
	case err := <-readyBarred:
		if err != nil {
			t.Fatalf("T1 barrier checks failed during active slot: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("slot_activate hook did not run")
	}
	_ = ctx
	// After new slot_begin the previous commit-ack window is fenced.
	if _, err := c.CommitAck(context.Background(), slotID); !hasCode(err, virtualtime.CodeSlotFenced) {
		t.Fatalf("old commit-ack after next slot fence = %v, want SlotFenced", err)
	}
	_ = res2
}

func TestCrossWakeOrderingCascadePastDueJournalRetryFailedO1O2O3C1A1A2A5(t *testing.T) {
	t.Run("O1-C1-ordering", func(t *testing.T) {
		f := newFixture(t, nil)
		var mu sync.Mutex
		var order []string
		handler := func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
			mu.Lock()
			order = append(order, w.TimerID)
			mu.Unlock()
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		c := f.client("p1")
		f.connect(t, c)
		// Register b then a (same owner), plus reverse-owner timers to assert
		// owner ordering; concurrent registrations must remain deterministic.
		for _, req := range []virtualtime.TimerRegisterRequest{
			{TimerID: "b", OwnerID: "owner-1", DueTime: protoTS(time.Hour)},
			{TimerID: "a", OwnerID: "owner-1", DueTime: protoTS(time.Hour)},
			{TimerID: "z", OwnerID: "owner-2", DueTime: protoTS(time.Hour)},
			{TimerID: "m", OwnerID: "owner-0", DueTime: protoTS(time.Hour)},
		} {
			if _, err := c.RegisterTimer(context.Background(), req); err != nil {
				t.Fatal(err)
			}
		}
		// C1 concurrent registrations on a second fixture-style batch.
		var wg sync.WaitGroup
		for _, req := range []virtualtime.TimerRegisterRequest{
			{TimerID: "c2", OwnerID: "owner-3", DueTime: protoTS(time.Hour)},
			{TimerID: "c1", OwnerID: "owner-3", DueTime: protoTS(time.Hour)},
		} {
			req := req
			wg.Add(1)
			go func() {
				defer wg.Done()
				if _, err := c.RegisterTimer(context.Background(), req); err != nil {
					t.Errorf("concurrent register %s: %v", req.TimerID, err)
				}
			}()
		}
		wg.Wait()
		h := f.startRun(t, c, handler)
		defer h.stop()
		res, aerr := f.advance(time.Hour)
		if aerr != nil {
			t.Fatalf("advance: %v", aerr)
		}
		want := []string{"m", "a", "b", "z", "c1", "c2"} // due, owner, timer_id bytewise
		got := wakeOrder(res.Slots[0])
		if len(got) != len(want) {
			t.Fatalf("wake order = %v, want %v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("wake order = %v, want %v", got, want)
			}
		}
		if len(order) != len(want) {
			t.Fatalf("handler order = %v", order)
		}
		for i := range want {
			if order[i] != want[i] {
				t.Fatalf("handler order = %v, want %v", order, want)
			}
		}
	})

	t.Run("O2-cascade-next-batch", func(t *testing.T) {
		f := newFixture(t, nil)
		var mu sync.Mutex
		var order []string
		var c *virtualtime.Client
		handler := func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
			mu.Lock()
			order = append(order, w.TimerID)
			mu.Unlock()
			if w.TimerID == "z" {
				_, err := c.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
					TimerID: "a", OwnerID: "owner-1", DueTime: w.SlotTime,
				})
				if err != nil {
					return virtualtime.WakeResult{Result: virtualtime.AckIncomplete}, err
				}
			}
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		c = f.client("p1")
		f.connect(t, c)
		if _, err := c.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
			TimerID: "z", OwnerID: "owner-1", DueTime: protoTS(time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
		h := f.startRun(t, c, handler)
		defer h.stop()
		res, aerr := f.advance(time.Hour)
		if aerr != nil {
			t.Fatalf("advance: %v", aerr)
		}
		ws := res.Slots[0].Wakes
		if len(ws) != 2 || ws[0].TimerID != "z" || ws[0].BatchIndex != 0 || ws[1].TimerID != "a" || ws[1].BatchIndex != 1 {
			t.Fatalf("wakes = %+v, want z(batch0), a(batch1)", ws)
		}
		if len(order) != 2 || order[0] != "z" || order[1] != "a" {
			t.Fatalf("handler order = %v", order)
		}
	})

	t.Run("O3-active-past-due-rejected", func(t *testing.T) {
		f := newFixture(t, nil)
		var c *virtualtime.Client
		var gotErr error
		handler := func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
			_, gotErr = c.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
				TimerID: "past", OwnerID: "owner", DueTime: virtualtime.NewTimestamp(w.SlotTime.Time.Add(-time.Millisecond)),
			})
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		c = f.client("p1")
		f.connect(t, c)
		if _, err := c.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
			TimerID: "z", OwnerID: "owner", DueTime: protoTS(time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
		h := f.startRun(t, c, handler)
		defer h.stop()
		res, aerr := f.advance(time.Hour)
		if aerr != nil {
			t.Fatalf("advance: %v", aerr)
		}
		if !hasCode(gotErr, virtualtime.CodeTimerInPast) {
			t.Fatalf("past-due registration error = %v, want TimerInPast", gotErr)
		}
		if f.a.ControlStatus().PendingTimers != 0 {
			t.Fatalf("rejected timer stored: %+v", f.a.ControlStatus())
		}
		if len(res.Slots[0].Wakes) != 1 || res.Slots[0].Wakes[0].TimerID != "z" {
			t.Fatalf("wakes = %+v", res.Slots[0].Wakes)
		}
	})

	t.Run("A1-duplicate-wake-single-effect", func(t *testing.T) {
		f := newFixture(t, nil)
		var count int
		c := f.client("p1")
		f.connect(t, c)
		if _, err := c.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
			TimerID: "job", OwnerID: "owner", DueTime: protoTS(time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
		if err := f.a.ControlInject(authority.Injection{DuplicateWakeNext: true}); err != nil {
			t.Fatal(err)
		}
		handler := func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
			count++
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		h := f.startRun(t, c, handler)
		defer h.stop()
		res, aerr := f.advance(time.Hour)
		if aerr != nil {
			t.Fatalf("advance: %v", aerr)
		}
		if count != 1 {
			t.Fatalf("handler executions = %d, want 1", count)
		}
		if m := f.a.ControlMetrics(); m.DuplicateWakeInjected != 1 {
			t.Fatalf("duplicate metrics = %+v", m)
		}
		if j, ok := c.Journal().(*virtualtime.MemoryJournal); !ok || j.Len() != 1 {
			t.Fatalf("journal = %v ok=%v, want 1 record", c.Journal(), ok)
		}
		if len(res.Slots) != 1 || !res.Slots[0].Committed {
			t.Fatalf("slot = %+v", res.Slots)
		}
	})

	t.Run("A2-retry-registers-future-timer", func(t *testing.T) {
		f := newFixture(t, nil)
		var c *virtualtime.Client
		var retryDue time.Time
		handler := func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
			if w.TimerID == "job" {
				retryDue = w.SlotTime.Time.Add(5 * time.Minute)
				_, err := c.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
					TimerID: "job/retry-1", OwnerID: "owner", DueTime: virtualtime.NewTimestamp(retryDue),
				})
				if err != nil {
					return virtualtime.WakeResult{Result: virtualtime.AckIncomplete}, err
				}
				return virtualtime.WakeResult{Result: virtualtime.AckRetry, CascadedTimerIDs: []string{"job/retry-1"}}, nil
			}
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		c = f.client("p1")
		f.connect(t, c)
		if _, err := c.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
			TimerID: "job", OwnerID: "owner", DueTime: protoTS(time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
		h := f.startRun(t, c, handler)
		defer h.stop()
		res, aerr := f.advance(time.Hour)
		if aerr != nil {
			t.Fatalf("advance: %v", aerr)
		}
		if res.Slots[0].Wakes[0].Result != "retry" || !res.Slots[0].Committed {
			t.Fatalf("slot/wake = %+v", res.Slots[0])
		}
		if st := f.a.ControlStatus(); st.PendingTimers != 1 {
			t.Fatalf("pending timers = %d, want retry timer", st.PendingTimers)
		}
		if got := c.PendingTimers(); len(got) != 1 || got[0].TimerID != "job/retry-1" {
			t.Fatalf("client pending timers = %+v", got)
		}
		res2, aerr2 := f.advanceTo(time.Duration(time.Hour/time.Minute+5) * time.Minute)
		if aerr2 != nil {
			t.Fatalf("advance retry: %v", aerr2)
		}
		if len(res2.Slots) != 1 || len(res2.Slots[0].Wakes) != 1 || res2.Slots[0].Wakes[0].TimerID != "job/retry-1" {
			t.Fatalf("retry slot = %+v", res2.Slots)
		}
		if !retryDue.Equal(baseTime.Add(time.Hour + 5*time.Minute)) {
			t.Fatalf("retry due = %v", retryDue)
		}
	})

	t.Run("A5-business-failed-continues", func(t *testing.T) {
		f := newFixture(t, nil)
		c := f.client("p1")
		f.connect(t, c)
		if _, err := c.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
			TimerID: "j", OwnerID: "owner", DueTime: protoTS(time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
		h := f.startRun(t, c, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
			return virtualtime.WakeResult{Result: virtualtime.AckFailed, Error: &virtualtime.AckError{Code: "BusinessFailed", Message: "terminal"}}, nil
		})
		defer h.stop()
		res, aerr := f.advance(time.Hour)
		if aerr != nil {
			t.Fatalf("business failed must not abort slot: %v finished=%v runErr=%v metrics=%+v trace=%+v", aerr, h.finished(), h.result(), f.a.ControlMetrics(), f.a.TraceSince(0))
		}
		if res.Slots[0].Wakes[0].Result != "failed" || !res.Slots[0].Committed {
			t.Fatalf("slot = %+v", res.Slots[0])
		}
	})

	t.Run("A5-injected-ack-timeout-aborts", func(t *testing.T) {
		f := newFixture(t, func(c *authority.Config) { c.Limits.AckTimeoutMs = 300 })
		c := f.client("p1")
		f.connect(t, c)
		if _, err := c.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
			TimerID: "j", OwnerID: "owner", DueTime: protoTS(time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
		if err := f.a.ControlInject(authority.Injection{FailNextAck: true}); err != nil {
			t.Fatal(err)
		}
		h := f.startRun(t, c, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		})
		defer h.stop()
		res, aerr := f.advance(time.Hour)
		if aerr == nil || aerr.Code != "AckTimeout" {
			t.Fatalf("advance error = %v res=%+v, want AckTimeout", aerr, res)
		}
		if !c.CommittedTime().Equal(baseTime) {
			t.Fatalf("abort advanced client committed time: %v", c.CommittedTime())
		}
		if !f.waitFor(time.Second, func() bool { return h.finished() }) {
			t.Fatal("client Run did not terminate on injected ack timeout")
		}
		// The injected immediate abort races the participant's in-flight wake
		// ack; the client may observe SlotFenced (operation-level) before
		// processing slot_abort AckTimeout, but either way it must fail closed
		// into incomplete with no advance.
		if !hasCode(h.result(), virtualtime.CodeAckTimeout) && !hasCode(h.result(), virtualtime.CodeSlotFenced) {
			t.Fatalf("Run error = %v, want AckTimeout or SlotFenced", h.result())
		}
		if c.Owner().State() != virtualtime.StateIncomplete {
			t.Fatalf("client owner state = %s, want incomplete", c.Owner().State())
		}
	})
}

func TestCrossDrainPhaseCancelReselectAndCancelFenceD1D2D3A6(t *testing.T) {
	t.Run("D1-drain-phase-registration", func(t *testing.T) {
		f := newFixture(t, nil)
		var c *virtualtime.Client
		hooks := &testHooks{
			begin: func(ctx context.Context, ev virtualtime.SlotBeginPayload) error {
				if virtualtime.DrainTokenFromContext(ctx) == "" {
					return fmt.Errorf("slot_begin hook context missing drain token")
				}
				_, err := c.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
					TimerID: "drain-timer", OwnerID: "owner-z", DueTime: ev.SlotTime,
				})
				return err
			},
		}
		c = f.client("p1", virtualtime.WithHooks(hooks))
		f.connect(t, c)
		if _, err := c.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
			TimerID: "orig", OwnerID: "owner-a", DueTime: protoTS(time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
		var mu sync.Mutex
		var order []string
		handler := func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
			mu.Lock()
			order = append(order, w.TimerID)
			mu.Unlock()
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		run := f.startRun(t, c, handler)
		defer run.stop()
		res, aerr := f.advance(time.Hour)
		if aerr != nil {
			t.Fatalf("advance: %v", aerr)
		}
		got := wakeOrder(res.Slots[0])
		if len(got) != 2 || got[0] != "orig" || got[1] != "drain-timer" {
			t.Fatalf("wake order = %v, want [orig drain-timer]", got)
		}
		if len(order) != 2 || order[0] != "orig" || order[1] != "drain-timer" {
			t.Fatalf("handler order = %v", order)
		}
		if len(c.PendingTimers()) != 0 {
			t.Fatalf("client pending timers = %+v", c.PendingTimers())
		}
	})

	t.Run("D2-D3-cancel-reselect", func(t *testing.T) {
		f := newFixture(t, nil)
		var c *virtualtime.Client
		var lateErr error
		begins := 0
		hooks := &testHooks{
			begin: func(ctx context.Context, ev virtualtime.SlotBeginPayload) error {
				begins++
				if begins == 1 {
					_, lateErr = c.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
						TimerID: "late", OwnerID: "owner", DueTime: virtualtime.NewTimestamp(ev.SlotTime.Time.Add(-time.Millisecond)),
					})
				}
				return nil
			},
		}
		c = f.client("p1", virtualtime.WithHooks(hooks))
		f.connect(t, c)
		if _, err := c.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
			TimerID: "orig", OwnerID: "owner", DueTime: protoTS(time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
		run := f.startRun(t, c, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		})
		defer run.stop()
		res, aerr := f.advance(time.Hour)
		if aerr != nil {
			t.Fatalf("advance: %v", aerr)
		}
		if !hasCode(lateErr, virtualtime.CodeTimerBeforeSlot) {
			t.Fatalf("late drain error = %v, want TimerBeforeSlot", lateErr)
		}
		if begins != 2 {
			t.Fatalf("slot_begin hook count = %d, want 2", begins)
		}
		if len(res.Slots) != 2 {
			t.Fatalf("slots = %+v, want cancelled + committed", res.Slots)
		}
		if res.Slots[0].Phase != "cancelled" || res.Slots[0].CancelReason != "LateTimerBeforeSlot" {
			t.Fatalf("first slot = %+v", res.Slots[0])
		}
		if res.Slots[1].SlotID == res.Slots[0].SlotID || !res.Slots[1].Committed {
			t.Fatalf("second slot = %+v", res.Slots[1])
		}
		if len(res.Slots[1].Wakes) != 1 || res.Slots[1].Wakes[0].TimerID != "orig" {
			t.Fatalf("second slot wakes = %+v", res.Slots[1].Wakes)
		}
		cancelledID := res.Slots[0].SlotID
		for _, e := range f.a.TraceSince(0) {
			if e.SlotID == cancelledID && e.Type == "slot.activate" {
				t.Fatalf("cancelled slot was activated: %+v", e)
			}
		}
		if f.a.ControlStatus().PendingTimers != 0 {
			t.Fatalf("rejected late timer left pending: %+v", f.a.ControlStatus())
		}
		if !c.CommittedTime().Equal(baseTime.Add(time.Hour)) {
			t.Fatalf("client committed = %v", c.CommittedTime())
		}
		if c.Owner().State() != virtualtime.StateHealthyIdle {
			t.Fatalf("client state = %s", c.Owner().State())
		}
	})

	t.Run("A6-cancel-idempotent-and-due-fence", func(t *testing.T) {
		f := newFixture(t, nil)
		var c *virtualtime.Client
		var cancelErr error
		hooks := &testHooks{
			begin: func(ctx context.Context, ev virtualtime.SlotBeginPayload) error {
				_, cancelErr = c.CancelTimer(ctx, "locked")
				return nil
			},
		}
		c = f.client("p1", virtualtime.WithHooks(hooks))
		f.connect(t, c)
		if _, err := c.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
			TimerID: "cancelme", OwnerID: "owner", DueTime: protoTS(time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
		r1, err := c.CancelTimer(context.Background(), "cancelme")
		if err != nil || r1.State != "canceled" {
			t.Fatalf("cancel = %+v err=%v", r1, err)
		}
		r2, err := c.CancelTimer(context.Background(), "cancelme")
		if err != nil || r2.State != "canceled" {
			t.Fatalf("idempotent cancel = %+v err=%v", r2, err)
		}
		if _, err := c.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
			TimerID: "locked", OwnerID: "owner", DueTime: protoTS(time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
		run := f.startRun(t, c, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		})
		defer run.stop()
		res, aerr := f.advance(time.Hour)
		if aerr != nil {
			t.Fatalf("advance: %v", aerr)
		}
		if !hasCode(cancelErr, virtualtime.CodeTimerLocked) {
			t.Fatalf("due-fence cancel error = %v, want TimerLocked", cancelErr)
		}
		if len(res.Slots[0].Wakes) != 1 || res.Slots[0].Wakes[0].TimerID != "locked" {
			t.Fatalf("locked timer not executed: %+v", res.Slots[0])
		}
	})
}

func TestCrossSlotAbortTerminalNoAdvanceS2(t *testing.T) {
	f := newFixture(t, nil)
	c := f.client("p1", virtualtime.WithHooks(&testHooks{
		drain: func(ctx context.Context, ev virtualtime.SlotDrainPayload) error {
			return context.DeadlineExceeded
		},
	}))
	f.connect(t, c)
	run := f.startRun(t, c, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	})
	defer run.stop()
	// SlotDrain hook error makes the client report complete=incomplete; the
	// authority aborts the slot as QuiescenceIncomplete and does not commit.
	res, aerr := f.advance(time.Hour)
	if aerr == nil || aerr.Code != "QuiescenceIncomplete" {
		t.Fatalf("advance error = %v res=%+v, want QuiescenceIncomplete", aerr, res)
	}
	if res.CommittedTime != "2026-12-21T00:00:00.000000000Z" {
		t.Fatalf("committed time advanced on abort: %s", res.CommittedTime)
	}
	if !f.waitFor(time.Second, func() bool { return run.finished() }) {
		t.Fatal("client Run did not terminate on slot_abort")
	}
	if !hasCode(run.result(), virtualtime.CodeQuiescenceIncomplete) {
		t.Fatalf("Run error = %v, want QuiescenceIncomplete", run.result())
	}
	if c.Owner().State() != virtualtime.StateIncomplete {
		t.Fatalf("state = %s, want incomplete", c.Owner().State())
	}
	if !c.CommittedTime().Equal(baseTime) {
		t.Fatalf("client committed = %v", c.CommittedTime())
	}
}

func TestCrossDuplicateAckConflictAndLocalCacheA3(t *testing.T) {
	f := newFixture(t, nil)
	c := f.client("p1")
	f.connect(t, c)
	ctx := context.Background()
	if _, err := c.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
		TimerID: "job", OwnerID: "owner", DueTime: protoTS(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	stream, err := c.OpenStream(ctx)
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	defer stream.Close()
	advCh := make(chan struct {
		res *authority.AdvanceResult
		err *authority.Error
	}, 1)
	go func() {
		res, aerr := f.advance(time.Hour)
		advCh <- struct {
			res *authority.AdvanceResult
			err *authority.Error
		}{res, aerr}
	}()
	begin, err := stream.Next()
	if err != nil || begin.Type != virtualtime.EventSlotBegin {
		t.Fatalf("slot_begin: %v %+v", err, begin)
	}
	if err := c.HandleEvent(ctx, *begin, nil); err != nil {
		t.Fatalf("HandleEvent begin: %v", err)
	}
	act, err := stream.Next()
	if err != nil || act.Type != virtualtime.EventSlotActivate {
		t.Fatalf("slot_activate: %v %+v", err, act)
	}
	if err := c.HandleEvent(ctx, *act, nil); err != nil {
		t.Fatalf("HandleEvent activate: %v", err)
	}
	wakeEv, err := stream.Next()
	if err != nil || wakeEv.Type != virtualtime.EventWake {
		t.Fatalf("wake: %v %+v", err, wakeEv)
	}
	if err := c.HandleEvent(ctx, *wakeEv, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}); err != nil {
		t.Fatalf("HandleEvent wake: %v", err)
	}
	var wake virtualtime.WakeEvent
	if err := wakeEv.DecodePayload(&wake); err != nil {
		t.Fatal(err)
	}
	// Local cached ack: identical retry is served locally; conflicting retry
	// is rejected as AckConflict without mutating the authority's stored ack.
	if _, err := c.AckWake(ctx, wake, virtualtime.WakeResult{Result: virtualtime.AckOK}); err != nil {
		t.Fatalf("identical local ack retry: %v", err)
	}
	if _, err := c.AckWake(ctx, wake, virtualtime.WakeResult{Result: virtualtime.AckFailed}); !hasCode(err, virtualtime.CodeAckConflict) {
		t.Fatalf("conflicting local ack error = %v, want AckConflict", err)
	}
	epoch, inc := c.Identity()
	ackBody := func(result string) map[string]interface{} {
		return map[string]interface{}{
			"protocol_version":   virtualtime.ProtocolVersion,
			"world_id":           "world-a",
			"epoch":              epoch,
			"participant_id":     "p1",
			"incarnation":        inc,
			"slot_id":            wake.SlotID,
			"wake_id":            wake.WakeID,
			"lease_token":        wake.LeaseToken,
			"result":             result,
			"cascaded_timer_ids": []string{},
			"error":              nil,
		}
	}
	ackURL := f.srv.URL + "/v1/wakes/" + wake.WakeID + "/ack"
	code, body := rawJSONRequest(t, "POST", ackURL, "tok1", nil, ackBody("ok"))
	if code != 200 || body["result"] != "ok" {
		t.Fatalf("identical duplicate ack HTTP %d %+v", code, body)
	}
	code, body = rawJSONRequest(t, "POST", ackURL, "tok1", nil, ackBody("failed"))
	if code != 409 || errorCode(body) != "AckConflict" {
		t.Fatalf("conflicting duplicate ack HTTP %d %+v", code, body)
	}
	drain, err := stream.Next()
	if err != nil || drain.Type != virtualtime.EventSlotDrain {
		t.Fatalf("slot_drain: %v %+v", err, drain)
	}
	if err := c.HandleEvent(ctx, *drain, nil); err != nil {
		t.Fatalf("HandleEvent drain: %v", err)
	}
	commit, err := stream.Next()
	if err != nil || commit.Type != virtualtime.EventSlotCommit {
		t.Fatalf("slot_commit: %v %+v", err, commit)
	}
	if err := c.HandleEvent(ctx, *commit, nil); err != nil {
		t.Fatalf("HandleEvent commit: %v", err)
	}
	r := <-advCh
	if r.err != nil {
		t.Fatalf("advance: %v", r.err)
	}
	if r.res.Slots[0].Wakes[0].Result != "ok" {
		t.Fatalf("stored wake ack result changed: %+v", r.res.Slots[0].Wakes[0])
	}
}

func TestCrossUntrackedBoundaryMutationPoisonsSlotQ1(t *testing.T) {
	f := newFixture(t, nil)
	var c *virtualtime.Client
	var mutErr error
	hooks := &testHooks{
		begin: func(ctx context.Context, ev virtualtime.SlotBeginPayload) error {
			mutErr = c.Boundary().Mutate(context.Background(), "untracked-write", func() error { return nil })
			return nil
		},
	}
	c = f.client("p1", virtualtime.WithHooks(hooks))
	f.connect(t, c)
	run := f.startRun(t, c, nil)
	defer run.stop()
	res, aerr := f.advance(time.Hour)
	if aerr == nil || aerr.Code != "QuiescenceIncomplete" {
		t.Fatalf("advance error = %v res=%+v, want QuiescenceIncomplete", aerr, res)
	}
	if !hasCode(mutErr, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked boundary mutation error = %v, want Incomplete", mutErr)
	}
	if res.CommittedTime != "2026-12-21T00:00:00.000000000Z" {
		t.Fatalf("poisoned slot advanced committed time: %s", res.CommittedTime)
	}
	if !f.waitFor(time.Second, func() bool { return run.finished() }) {
		t.Fatal("client Run did not terminate on poisoned slot abort")
	}
	if !hasCode(run.result(), virtualtime.CodeQuiescenceIncomplete) {
		t.Fatalf("Run error = %v, want QuiescenceIncomplete", run.result())
	}
	if c.Owner().State() != virtualtime.StateIncomplete {
		t.Fatalf("state = %s, want incomplete", c.Owner().State())
	}
	if tr := c.Tracker(); tr == nil || !tr.Poisoned() {
		t.Fatalf("slot tracker not poisoned: %+v", tr)
	}
}

func TestCrossDrainPhaseFutureTimerReadyNotExecutedD1Future(t *testing.T) {
	f := newFixture(t, nil)
	var c *virtualtime.Client
	var drainTokenSeen string
	var futureRegErr error
	var futureTimerID string
	registeredFuture := false
	hook := func(ctx context.Context, ev virtualtime.SlotBeginPayload) error {
		if registeredFuture {
			return nil
		}
		registeredFuture = true
		drainTokenSeen = virtualtime.DrainTokenFromContext(ctx)
		if drainTokenSeen == "" {
			futureRegErr = fmt.Errorf("future-due drain registration has no drain_token in context")
			return futureRegErr
		}
		if drainTokenSeen != ev.DrainToken {
			futureRegErr = fmt.Errorf("drain token in context = %q, event token = %q", drainTokenSeen, ev.DrainToken)
			return futureRegErr
		}
		// Future-due drain-phase timer: due after slot_time, accepted with the
		// slot's drain token (§3.4/§3.6).
		futureTimerID = "future-drain"
		_, futureRegErr = c.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
			TimerID: futureTimerID,
			OwnerID: "owner-z",
			DueTime: virtualtime.NewTimestamp(ev.SlotTime.Time.Add(30 * time.Minute)),
		})
		return futureRegErr
	}
	c = f.client("p1", virtualtime.WithHooks(&testHooks{begin: hook}))
	f.connect(t, c)
	if _, err := c.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
		TimerID: "orig", OwnerID: "owner-a", DueTime: protoTS(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var order []string
	handler := func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
		mu.Lock()
		order = append(order, w.TimerID)
		mu.Unlock()
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	run := f.startRun(t, c, handler)
	defer run.stop()

	res, aerr := f.advance(time.Hour)
	if aerr != nil {
		t.Fatalf("advance to slot_time: %v", aerr)
	}
	if futureRegErr != nil {
		t.Fatalf("future-due drain registration failed: %v", futureRegErr)
	}
	if len(res.Slots) != 1 || !res.Slots[0].Committed || len(res.Slots[0].Wakes) != 1 || res.Slots[0].Wakes[0].TimerID != "orig" {
		t.Fatalf("current slot = %+v, want one committed wake for orig only", res.Slots)
	}
	if len(order) != 1 || order[0] != "orig" {
		t.Fatalf("handler order in current slot = %v, want [orig]", order)
	}
	// Ready snapshot must contain both the due timer and the future-due
	// drain-phase timer (accepted with drain_token, due > slot_time).
	snaps := f.readySnapshotsFor(res.Slots[0].SlotID)
	if len(snaps) == 0 {
		t.Fatalf("no ready snapshot captured for slot %s", res.Slots[0].SlotID)
	}
	last := snaps[len(snaps)-1]
	foundOrig, foundFuture := false, false
	for _, tm := range last.PendingTimers {
		if tm.TimerID == "orig" {
			foundOrig = true
		}
		if tm.TimerID == futureTimerID {
			foundFuture = true
			if tm.DueTime != "2026-12-21T01:30:00.000000000Z" {
				t.Fatalf("future drain timer due_time in ready = %q", tm.DueTime)
			}
		}
	}
	if !foundOrig || !foundFuture {
		t.Fatalf("ready snapshot pending_timers = %+v, want orig and %s", last.PendingTimers, futureTimerID)
	}
	// Future-due drain timer is not ordered/executed in the current slot and
	// does not block quiescence/complete (slot committed and complete=ok).
	if len(res.Slots[0].Wakes) != 1 {
		t.Fatalf("future drain timer was executed/ordered in current slot: %+v", res.Slots[0].Wakes)
	}
	completeOK := false
	for _, e := range f.a.TraceSince(0) {
		if e.SlotID == res.Slots[0].SlotID && e.Type == "slot.complete" && strings.HasPrefix(e.Detail, "status=ok") {
			completeOK = true
		}
	}
	if !completeOK {
		t.Fatalf("slot complete=ok missing from trace: %+v", f.a.TraceSince(0))
	}
	if res.Incomplete || f.a.ControlStatus().Incomplete {
		t.Fatalf("slot incomplete with future drain timer: %+v", res)
	}
	// Future-due drain timer remains pending for a later slot (authority and
	// client), and the committed due timer is gone.
	if got := f.a.ControlStatus().PendingTimers; got != 1 {
		t.Fatalf("authority pending timers after current slot = %d, want 1", got)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || pending[0].TimerID != futureTimerID {
		t.Fatalf("client pending timers after current slot = %+v, want [%s]", pending, futureTimerID)
	}

	// A later slot at the future timer's due time executes it.
	res2, aerr2 := f.advance(time.Hour + 30*time.Minute)
	if aerr2 != nil {
		t.Fatalf("advance to future drain timer: %v", aerr2)
	}
	if len(res2.Slots) != 1 || res2.Slots[0].SlotTime != "2026-12-21T01:30:00.000000000Z" ||
		len(res2.Slots[0].Wakes) != 1 || res2.Slots[0].Wakes[0].TimerID != futureTimerID {
		t.Fatalf("later slot = %+v, want future drain timer executed", res2.Slots)
	}
	if len(order) != 2 || order[1] != futureTimerID {
		t.Fatalf("handler order after later slot = %v, want [orig %s]", order, futureTimerID)
	}
	if f.a.ControlStatus().PendingTimers != 0 || len(c.PendingTimers()) != 0 {
		t.Fatalf("timers still pending after later slot: authority=%d client=%d",
			f.a.ControlStatus().PendingTimers, len(c.PendingTimers()))
	}
}
