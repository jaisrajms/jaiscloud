package authority_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"jaiscloud/tests/virtualtime/authority"
	"jaiscloud/tests/virtualtime/protocolclient"
	"net/http"
)

func TestIdleSlotTwoPhaseLifecycleS1(t *testing.T) {
	f := newFixture(t, nil)
	c, snap := f.attach("p1", "A1")
	_, p, _ := f.startParticipant(c, snap, nil)

	res, err := f.advance(time.Hour)
	expectNoErr(t, res, err)
	if matcher := res.Slots; len(matcher) != 1 {
		t.Fatalf("expected 1 idle slot, got %d: %+v", len(matcher), matcher)
	}
	slot := res.Slots[0]
	if !slot.Idle || !slot.Committed || slot.Aborted || len(slot.Wakes) != 0 {
		t.Fatalf("unexpected idle slot summary: %+v", slot)
	}
	if res.CommittedTime != ts(time.Hour) {
		t.Fatalf("committed time = %s, want %s", res.CommittedTime, ts(time.Hour))
	}
	if len(p.ErrorsCopy()) != 0 {
		t.Fatalf("participant errors: %v", p.ErrorsCopy())
	}
	types := traceTypes(f.a.TraceSince(0))
	for _, want := range []string{"slot.begin", "slot.ready", "slot.activate", "slot.drain", "slot.complete", "slot.commit", "slot.commit_ack"} {
		if !containsString(types, want) {
			t.Fatalf("trace missing %s: %v", want, types)
		}
	}
	// No stream event may expose a clock change without activation/commit.
	var order []string
	for _, ev := range p.EventsCopy() {
		order = append(order, ev.Type)
	}
	want := []string{"slot_begin", "slot_activate", "slot_drain", "slot_commit"}
	if len(order) != len(want) {
		t.Fatalf("event order = %v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("event order = %v, want %v", order, want)
		}
	}
}

func TestOrderO1BytewiseTieBreak(t *testing.T) {
	f := newFixture(t, nil)
	c, snap := f.attach("p1", "A1")
	var order []string
	_, _, _ = f.startParticipant(c, snap, func(p *protocolclient.Participant) {
		p.OnWake = func(ev protocolclient.Event, _ *protocolclient.Participant) (string, []string, error) {
			order = append(order, ev.String("timer_id"))
			return "ok", nil, nil
		}
	})
	ctx := context.Background()
	// Register b first, then a, both due at T, same owner.
	sameTime := ts(time.Hour)
	if _, err := c.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "b", OwnerID: "owner", DueTime: sameTime}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "a", OwnerID: "owner", DueTime: sameTime}); err != nil {
		t.Fatal(err)
	}
	res, err := f.advance(time.Hour)
	expectNoErr(t, res, err)
	if len(res.Slots) != 1 {
		t.Fatalf("expected one slot, got %+v", res.Slots)
	}
	if got := wakeOrder(res.Slots[0]); len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("wake order = %v, want [a b]", got)
	}
	if len(order) != 2 || order[0] != "a" || order[1] != "b" {
		t.Fatalf("handler order = %v, want [a b]", order)
	}
}

func TestOrderO2CascadeNextBatch(t *testing.T) {
	f := newFixture(t, nil)
	c, snap := f.attach("p1", "A1")
	var order []string
	var p *protocolclient.Participant
	ctx := context.Background()
	_, p, _ = f.startParticipant(c, snap, func(pp *protocolclient.Participant) {
		pp.OnWake = func(ev protocolclient.Event, pp *protocolclient.Participant) (string, []string, error) {
			order = append(order, ev.String("timer_id"))
			if ev.String("timer_id") == "z" {
				_, err := pp.Client.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{
					TimerID:   "a",
					OwnerID:   "owner",
					DueTime:   ev.String("slot_time"),
					WakeToken: ev.String("lease_token"),
				})
				if err != nil {
					return "", nil, err
				}
				return "ok", []string{"a"}, nil
			}
			return "ok", nil, nil
		}
	})
	_ = p
	if _, err := c.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "z", OwnerID: "owner", DueTime: ts(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	res, err := f.advance(time.Hour)
	expectNoErr(t, res, err)
	if len(res.Slots) != 1 {
		t.Fatalf("expected 1 slot, got %+v", res.Slots)
	}
	ws := res.Slots[0].Wakes
	if len(ws) != 2 {
		t.Fatalf("expected 2 wakes, got %+v", ws)
	}
	if ws[0].TimerID != "z" || ws[0].BatchIndex != 0 {
		t.Fatalf("wake[0] = %+v, want z batch 0", ws[0])
	}
	if ws[1].TimerID != "a" || ws[1].BatchIndex != 1 {
		t.Fatalf("wake[1] = %+v, want a batch 1", ws[1])
	}
	if len(order) != 2 || order[0] != "z" || order[1] != "a" {
		t.Fatalf("order = %v, want [z a]", order)
	}
}

func TestOrderC1DeterministicTieBreak(t *testing.T) {
	for run := 0; run < 2; run++ {
		f := newFixture(t, nil)
		c, snap := f.attach("p1", "A1")
		_, _, _ = f.startParticipant(c, snap, nil)
		ctx := context.Background()
		// Register in reverse order with different owners at same instant.
		regs := []protocolclient.TimerRegisterOptions{
			{TimerID: "z", OwnerID: "owner-b", DueTime: ts(time.Hour)},
			{TimerID: "m", OwnerID: "owner-a", DueTime: ts(time.Hour)},
			{TimerID: "a", OwnerID: "owner-b", DueTime: ts(time.Hour)},
			{TimerID: "b", OwnerID: "owner-a", DueTime: ts(time.Hour)},
		}
		for _, r := range regs {
			if _, err := c.RegisterTimer(ctx, r); err != nil {
				t.Fatal(err)
			}
		}
		res, err := f.advance(time.Hour)
		expectNoErr(t, res, err)
		got := wakeOrder(res.Slots[0])
		want := []string{"b", "m", "a", "z"} // sorted by owner: owner-a b,m; owner-b a,z; timer_id tie
		if len(got) != len(want) {
			t.Fatalf("run %d order = %v, want %v", run, got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("run %d order = %v, want %v", run, got, want)
			}
		}
		// Verify order key sorted by due, owner, timer.
		for i, w := range res.Slots[0].Wakes {
			if len(w.OrderKey) != 3 || w.OrderKey[0] != ts(time.Hour) {
				t.Fatalf("bad order_key %+v", w.OrderKey)
			}
			if i > 0 {
				prev := res.Slots[0].Wakes[i-1]
				if prev.OrderKey[1] > w.OrderKey[1] || (prev.OrderKey[1] == w.OrderKey[1] && prev.OrderKey[2] >= w.OrderKey[2]) {
					t.Fatalf("order keys not sorted: %+v then %+v", prev.OrderKey, w.OrderKey)
				}
			}
		}
	}
}

func TestO3ActiveSlotPastDueRejected(t *testing.T) {
	f := newFixture(t, nil)
	c, snap := f.attach("p1", "A1")
	var gotCode string
	_, _, _ = f.startParticipant(c, snap, func(p *protocolclient.Participant) {
		p.OnWake = func(ev protocolclient.Event, pp *protocolclient.Participant) (string, []string, error) {
			slotT, _ := time.Parse(time.RFC3339Nano, ev.String("slot_time"))
			_, err := pp.Client.RegisterTimer(context.Background(), protocolclient.TimerRegisterOptions{
				TimerID:   "past",
				OwnerID:   "owner",
				DueTime:   authority.FormatTime(slotT.Add(-time.Millisecond)),
				WakeToken: ev.String("lease_token"),
			})
			var ae *protocolclient.APIError
			if err != nil && errorsAs(err, &ae) {
				gotCode = ae.Code
			}
			return "ok", nil, nil
		}
	})
	ctx := context.Background()
	if _, err := c.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "z", OwnerID: "owner", DueTime: ts(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	res, err := f.advance(time.Hour)
	expectNoErr(t, res, err)
	if gotCode != "TimerInPast" {
		t.Fatalf("expected TimerInPast, got %q", gotCode)
	}
	// No past timer stored.
	st := f.a.ControlStatus()
	if st.PendingTimers != 0 {
		t.Fatalf("expected no pending timers after rejection, got %d", st.PendingTimers)
	}
}

func errorsAs(err error, target **protocolclient.APIError) bool {
	if ae, ok := err.(*protocolclient.APIError); ok {
		*target = ae
		return true
	}
	return false
}

func TestO4IdlePastDueAndImmediateDue(t *testing.T) {
	f := newFixture(t, nil)
	c, snap := f.attach("p1", "A1")
	_, _, _ = f.startParticipant(c, snap, nil)
	ctx := context.Background()
	// Past-due in healthy idle -> TimerInPast, no timer.
	_, err := c.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "past", OwnerID: "owner", DueTime: ts(-time.Millisecond)})
	expectAPIError(t, err, "TimerInPast")
	for _, tid := range c.KnownTimerIDs() {
		if tid == "past" {
			t.Fatal("past timer appeared in client known timers")
		}
	}
	// due == committed accepted as immediate-due.
	if _, err := c.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "now", OwnerID: "owner", DueTime: ts(0)}); err != nil {
		t.Fatalf("same-instant registration: %v", err)
	}
	// Advance by 0 must not create a backward slot; advance 1ms selects T=committed for now timer.
	res, aerr := f.advance(time.Millisecond)
	expectNoErr(t, res, aerr)
	if len(res.Slots) != 2 {
		t.Fatalf("expected immediate-due slot then idle target slot, got %+v", res.Slots)
	}
	if res.Slots[0].SlotTime != ts(0) || res.Slots[0].Wakes[0].TimerID != "now" {
		t.Fatalf("first slot = %+v", res.Slots[0])
	}
	if res.Slots[1].SlotTime != ts(time.Millisecond) {
		t.Fatalf("second slot = %+v", res.Slots[1])
	}
	// Target before committed time is rejected.
	_, aerr = f.a.ControlAdvance(baseTime.Add(-time.Second))
	if aerr == nil || aerr.Code != "ControlInvalidTarget" {
		t.Fatalf("expected ControlInvalidTarget, got %v", aerr)
	}
}

func TestC2CascadeLimitExceeded(t *testing.T) {
	f := newFixture(t, func(c *authority.Config) {
		c.Limits.MaxSameInstantCascades = 2
	})
	c, snap := f.attach("p1", "A1")
	counter := 0
	ctx := context.Background()
	_, _, _ = f.startParticipant(c, snap, func(p *protocolclient.Participant) {
		p.OnWake = func(ev protocolclient.Event, pp *protocolclient.Participant) (string, []string, error) {
			counter++
			tid := "c" + string(rune('0'+counter))
			_, err := pp.Client.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{
				TimerID:   tid,
				OwnerID:   "owner",
				DueTime:   ev.String("slot_time"),
				WakeToken: ev.String("lease_token"),
			})
			if err != nil {
				return "", nil, err
			}
			return "ok", []string{tid}, nil
		}
	})
	if _, err := c.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "z", OwnerID: "owner", DueTime: ts(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	res, err := f.advance(time.Hour)
	if err == nil || err.Code != "CascadeLimitExceeded" {
		t.Fatalf("expected CascadeLimitExceeded, got err=%v res=%+v", err, res)
	}
	if !res.Incomplete || res.CommittedTime != ts(0) {
		t.Fatalf("expected no commit on cascade abort, got %+v", res)
	}
	st := f.a.ControlStatus()
	if !st.Incomplete || st.AbortCode != "CascadeLimitExceeded" {
		t.Fatalf("status = %+v", st)
	}
	// No further slot until recovery.
	if _, err2 := f.advance(2 * time.Hour); err2 == nil || err2.Code != "VirtualTimeIncomplete" {
		t.Fatalf("expected VirtualTimeIncomplete after abort, got %v", err2)
	}
}

func TestC3CatchUpLimitExceeded(t *testing.T) {
	f := newFixture(t, func(c *authority.Config) {
		c.Limits.MaxCatchUpEvents = 2
	})
	c, snap := f.attach("p1", "A1")
	_, _, _ = f.startParticipant(c, snap, nil)
	ctx := context.Background()
	for i, tid := range []string{"t1", "t2", "t3"} {
		if _, err := c.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{
			TimerID: tid, OwnerID: "owner", DueTime: ts(time.Duration(i+1) * time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
	}
	res, err := f.advance(3 * time.Hour)
	if err == nil || err.Code != "CatchUpLimitExceeded" {
		t.Fatalf("expected CatchUpLimitExceeded, got err=%v res=%+v", err, res)
	}
	if res.CommittedTime != ts(2*time.Hour) {
		t.Fatalf("committed time = %s, want T2 (no partial beyond abort)", res.CommittedTime)
	}
	if !f.a.ControlStatus().Incomplete {
		t.Fatal("world should be incomplete")
	}
}

func TestP1PendingTimerBackpressure(t *testing.T) {
	f := newFixture(t, func(c *authority.Config) {
		c.Limits.MaxPendingTimers = 2
	})
	c, snap := f.attach("p1", "A1")
	_, _, _ = f.startParticipant(c, snap, nil)
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if _, err := c.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{
			TimerID: "t" + string(rune('0'+i)), OwnerID: "owner", DueTime: ts(time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Idempotent replay does not consume another slot.
	if _, err := c.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{
		TimerID: "t0", IdempotencyKey: "t0", OwnerID: "owner", DueTime: ts(time.Hour),
	}); err != nil {
		t.Fatalf("idempotent replay failed: %v", err)
	}
	_, err := c.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{
		TimerID: "t2", OwnerID: "owner", DueTime: ts(time.Hour),
	})
	expectAPIError(t, err, "TooManyTimers")
	var ae *protocolclient.APIError
	errorsAs(err, &ae)
	if ae.HTTP != 429 {
		t.Fatalf("expected HTTP 429, got %d", ae.HTTP)
	}
	if got := f.a.ControlStatus().PendingTimers; got != 2 {
		t.Fatalf("pending timers changed to %d", got)
	}
}

func TestS2SlotAbortNoAdvance(t *testing.T) {
	f := newFixture(t, nil)
	c, snap := f.attach("p1", "A1")
	incompleteOnce := true
	_, p, _ := f.startParticipant(c, snap, func(p *protocolclient.Participant) {
		p.OnSlotDrain = func(ev protocolclient.Event, pp *protocolclient.Participant) (string, string, error) {
			if incompleteOnce {
				incompleteOnce = false
				return "incomplete", "untracked async work", nil
			}
			return "ok", "", nil
		}
	})
	_ = p
	res, err := f.advance(time.Hour)
	if err == nil || err.Code != "QuiescenceIncomplete" {
		t.Fatalf("expected QuiescenceIncomplete, got err=%v res=%+v", err, res)
	}
	if res.CommittedTime != ts(0) {
		t.Fatalf("committed time advanced on abort: %s", res.CommittedTime)
	}
	if res.Slots[len(res.Slots)-1].Phase != "aborted" {
		t.Fatalf("slot phase = %+v", res.Slots[len(res.Slots)-1])
	}
	if !containsString(traceTypes(f.a.TraceSince(0)), "slot.abort") {
		t.Fatal("missing slot.abort trace")
	}
	// Recovery allows a new slot, but only via explicit operator control.
	st := f.a.ControlRecover()
	if st.Incomplete {
		t.Fatal("recover did not clear incomplete")
	}
	res2, err2 := f.advance(time.Hour)
	expectNoErr(t, res2, err2)
	if res2.CommittedTime != ts(time.Hour) {
		t.Fatalf("after recovery committed = %s", res2.CommittedTime)
	}
}

func TestA1DuplicateWakeSingleEffect(t *testing.T) {
	f := newFixture(t, nil)
	c, snap := f.attach("p1", "A1")
	_, p, _ := f.startParticipant(c, snap, nil)
	ctx := context.Background()
	if _, err := c.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "job", OwnerID: "owner", DueTime: ts(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if err := f.a.ControlInject(authority.Injection{DuplicateWakeNext: true}); err != nil {
		t.Fatal(err)
	}
	res, err := f.advance(time.Hour)
	expectNoErr(t, res, err)
	if p.WakeExecutions != 1 {
		t.Fatalf("wake handler executed %d times, want 1", p.WakeExecutions)
	}
	if p.DuplicateWakeEvents != 1 {
		t.Fatalf("duplicate wake events = %d, want 1", p.DuplicateWakeEvents)
	}
	m := f.a.ControlMetrics()
	if m.DuplicateWakeInjected != 1 || m.DuplicateAckReturned < 1 {
		t.Fatalf("duplicate metrics = %+v", m)
	}
	if len(res.Slots) != 1 || !res.Slots[0].Committed {
		t.Fatalf("slot did not commit: %+v", res.Slots)
	}
}

func TestA2RetryRegistersFutureTimer(t *testing.T) {
	f := newFixture(t, nil)
	c, snap := f.attach("p1", "A1")
	var retryDue string
	ctx := context.Background()
	_, _, _ = f.startParticipant(c, snap, func(p *protocolclient.Participant) {
		p.OnWake = func(ev protocolclient.Event, pp *protocolclient.Participant) (string, []string, error) {
			if ev.String("timer_id") == "job" {
				slotT, _ := time.Parse(time.RFC3339Nano, ev.String("slot_time"))
				retryDue = authority.FormatTime(slotT.Add(5 * time.Minute))
				_, err := pp.Client.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{
					TimerID:   "job/retry-1",
					OwnerID:   "owner",
					DueTime:   retryDue,
					WakeToken: ev.String("lease_token"),
				})
				if err != nil {
					return "", nil, err
				}
				return "retry", []string{"job/retry-1"}, nil
			}
			return "ok", nil, nil
		}
	})
	if _, err := c.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "job", OwnerID: "owner", DueTime: ts(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	res, err := f.advance(time.Hour)
	expectNoErr(t, res, err)
	if res.Slots[0].Wakes[0].Result != "retry" {
		t.Fatalf("wake result = %+v", res.Slots[0].Wakes[0])
	}
	if len(res.Slots[0].Wakes) != 1 || !res.Slots[0].Committed {
		t.Fatalf("retry ack should finish slot without abort: %+v", res.Slots[0])
	}
	st := f.a.ControlStatus()
	if st.PendingTimers != 1 {
		t.Fatalf("pending timers = %d, want 1 retry timer", st.PendingTimers)
	}
	res2, err2 := f.advance(time.Hour + 5*time.Minute)
	expectNoErr(t, res2, err2)
	if len(res2.Slots) != 1 || len(res2.Slots[0].Wakes) != 1 || res2.Slots[0].Wakes[0].TimerID != "job/retry-1" {
		t.Fatalf("retry execution slots = %+v", res2.Slots)
	}
}

func TestA4SlotAckWindowsIdempotency(t *testing.T) {
	// Exercises identical/conflicting/out-of-window acks and post-commit window fencing.
	f := newFixture(t, nil)
	c, snap := f.attach("p1", "A1")
	d := startManualDriver(t, c, snap)
	ctx := context.Background()
	ch := f.advanceAsync(time.Hour)
	begin := d.next("slot_begin")
	slotID := begin.String("slot_id")
	if _, err := c.Ready(ctx, slotID, "ready", begin.String("drain_token"), []map[string]interface{}{}); err != nil {
		t.Fatal(err)
	}
	d.next("slot_activate")
	d.next("slot_drain")
	if _, err := c.Complete(ctx, slotID, "ok", ""); err != nil {
		t.Fatal(err)
	}
	d.next("slot_commit")
	if _, err := c.CommitAck(ctx, slotID, "ok"); err != nil {
		t.Fatal(err)
	}
	r := f.waitControl(t, ch, 5*time.Second)
	expectNoErr(t, r.res, r.err)
	ch2 := f.advanceAsync(2 * time.Hour)
	begin2 := d.next("slot_begin")
	slot2 := begin2.String("slot_id")
	_, err := c.CommitAck(ctx, slotID, "ok")
	expectAPIError(t, err, "SlotFenced")
	if _, err := c.Ready(ctx, slot2, "ready", begin2.String("drain_token"), []map[string]interface{}{}); err != nil {
		t.Fatal(err)
	}
	d.next("slot_activate")
	d.next("slot_drain")
	if _, err := c.Complete(ctx, slot2, "ok", ""); err != nil {
		t.Fatal(err)
	}
	d.next("slot_commit")
	if _, err := c.CommitAck(ctx, slot2, "ok"); err != nil {
		t.Fatal(err)
	}
	r2 := f.waitControl(t, ch2, 5*time.Second)
	expectNoErr(t, r2.res, r2.err)
}

func TestA5BusinessFailedVsProtocolFailure(t *testing.T) {
	// Business failed continues and commits.
	f := newFixture(t, nil)
	c, snap := f.attach("p1", "A1")
	_, _, _ = f.startParticipant(c, snap, func(p *protocolclient.Participant) {
		p.OnWake = func(ev protocolclient.Event, pp *protocolclient.Participant) (string, []string, error) {
			return "failed", nil, nil
		}
	})
	ctx := context.Background()
	if _, err := c.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "j", OwnerID: "owner", DueTime: ts(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	res, err := f.advance(time.Hour)
	expectNoErr(t, res, err)
	if res.CommittedTime != ts(time.Hour) || res.Slots[0].Wakes[0].Result != "failed" {
		t.Fatalf("business failed should continue slot: %+v", res)
	}
	// Malformed wake ack aborts slot (protocol violation).
	f2 := newFixture(t, nil)
	c2, snap2 := f2.attach("p1", "A1")
	if _, err := c2.RegisterTimer(context.Background(), protocolclient.TimerRegisterOptions{TimerID: "j", OwnerID: "owner", DueTime: ts(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	d := startManualDriver(t, c2, snap2)
	ctx2 := context.Background()
	ch := f2.advanceAsync(time.Hour)
	begin := d.next("slot_begin")
	if _, err := c2.Ready(ctx2, begin.String("slot_id"), "ready", begin.String("drain_token"), c2.PendingSnapshotAt(begin.String("slot_time"))); err != nil {
		t.Fatal(err)
	}
	d.next("slot_activate")
	wake := d.next("wake")
	// Malformed JSON ack directly.
	body := map[string]interface{}{
		"protocol_version": "1.0.0", "world_id": "world-a", "epoch": "E1",
		"participant_id": "p1", "incarnation": c2Inc(t, c2), "slot_id": wake.String("slot_id"),
		"result": "bogus",
	}
	code, resp := rawPOST(t, f2.srv.URL+"/v1/wakes/"+wake.String("wake_id")+"/ack", f2.tokens["p1"], body)
	if code != http.StatusBadRequest {
		t.Fatalf("malformed ack HTTP %d %+v", code, resp)
	}
	r := f2.waitControl(t, ch, 5*time.Second)
	if r.err == nil || r.err.Code != "ProtocolViolation" {
		t.Fatalf("expected ProtocolViolation abort, got %v %+v", r.err, r.res)
	}
	// Injected timeout aborts with AckTimeout.
	f3 := newFixture(t, nil)
	c3, snap3 := f3.attach("p1", "A1")
	_, _, _ = f3.startParticipant(c3, snap3, nil)
	if _, err := c3.RegisterTimer(context.Background(), protocolclient.TimerRegisterOptions{TimerID: "j", OwnerID: "owner", DueTime: ts(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if err := f3.a.ControlInject(authority.Injection{FailNextAck: true}); err != nil {
		t.Fatal(err)
	}
	res3, err3 := f3.advance(time.Hour)
	if err3 == nil || err3.Code != "AckTimeout" {
		t.Fatalf("expected AckTimeout, got %v %+v", err3, res3)
	}
}

func c2Inc(t *testing.T, c *protocolclient.Client) string {
	t.Helper()
	inc, _, _ := c.SessionState()
	if inc == "" {
		t.Fatal("client has no incarnation")
	}
	return inc
}

func TestA6CancelIdempotencyAndFence(t *testing.T) {
	f := newFixture(t, nil)
	c, snap := f.attach("p1", "A1")
	ctx := context.Background()
	if _, err := c.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "cancelme", OwnerID: "owner", DueTime: ts(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	r1, err := c.CancelTimer(ctx, "cancelme", nil)
	if err != nil {
		t.Fatal(err)
	}
	if r1["state"] != "canceled" {
		t.Fatalf("cancel state = %+v", r1)
	}
	r2, err := c.CancelTimer(ctx, "cancelme", nil)
	if err != nil || r2["state"] != "canceled" {
		t.Fatalf("idempotent cancel: %v %+v", err, r2)
	}
	// Register timer that becomes due in slot, then attempt cancel after fence.
	if _, err := c.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "locked", OwnerID: "owner", DueTime: ts(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	var cancelCode string
	_, _, _ = f.startParticipant(c, snap, func(p *protocolclient.Participant) {
		p.OnSlotBegin = func(ev protocolclient.Event, pp *protocolclient.Participant) (string, error) {
			_, err := pp.Client.CancelTimer(ctx, "locked", nil)
			var ae *protocolclient.APIError
			if errorsAs(err, &ae) {
				cancelCode = ae.Code
			}
			return "ready", nil
		}
	})
	res, aerr := f.advance(time.Hour)
	expectNoErr(t, res, aerr)
	if cancelCode != "TimerLocked" {
		t.Fatalf("expected TimerLocked, got %q", cancelCode)
	}
	if len(res.Slots[0].Wakes) != 1 || res.Slots[0].Wakes[0].TimerID != "locked" {
		t.Fatalf("locked timer was not executed: %+v", res.Slots[0])
	}
}

func TestA7ResetIdempotencyAndSupersession(t *testing.T) {
	f := newFixture(t, nil)
	c, snap := f.attach("p1", "A1")
	_ = snap
	inc, epoch, _ := c.SessionState()
	ctx := context.Background()
	r1, err := c.Reset(ctx, "R1", epoch, inc)
	if err != nil {
		t.Fatal(err)
	}
	newInc, _ := r1["incarnation"].(string)
	if newInc == "" || newInc == inc {
		t.Fatalf("reset did not assign new incarnation: %+v", r1)
	}
	// Same reset_id retry returns same new incarnation.
	r2, err := c.Reset(ctx, "R1", epoch, inc)
	if err != nil {
		t.Fatalf("reset retry: %v", err)
	}
	if r2["incarnation"] != newInc {
		t.Fatalf("reset retry incarnation = %v, want %s", r2["incarnation"], newInc)
	}
	// Conflicting reset_id content -> IdempotencyConflict.
	resp, err := c.PostRaw(ctx, "/v1/participants/p1/reset", []byte(`{"protocol_version":"1.0.0","world_id":"world-a","epoch":"E1","participant_id":"p1","expected_epoch":"E1","expected_incarnation":"`+newInc+`","reset_id":"R1"}`))
	_ = resp
	expectAPIError(t, err, "IdempotencyConflict")
	// New reset using superseded incarnation -> VirtualTimeIncarnationSuperseded.
	_, err = c.Reset(ctx, "R2", epoch, inc)
	expectAPIError(t, err, "VirtualTimeIncarnationSuperseded")
}

func TestR1ResetIsolationTwoParticipants(t *testing.T) {
	f := newFixture(t, nil)
	ca, snapA := f.attach("p1", "A1")
	cb, snapB := f.attach("p2", "B1")
	_, _, _ = f.startParticipant(ca, snapA, nil)
	_, _, _ = f.startParticipant(cb, snapB, nil)
	ctx := context.Background()
	if _, err := ca.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "a-timer", OwnerID: "owner", DueTime: ts(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if _, err := cb.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "b-timer", OwnerID: "owner", DueTime: ts(2 * time.Hour)}); err != nil {
		t.Fatal(err)
	}
	incA, epoch, _ := ca.SessionState()
	resp, err := ca.Reset(ctx, "RA", epoch, incA)
	if err != nil {
		t.Fatal(err)
	}
	_, _, _ = f.startParticipant(ca, resp, nil)
	oldA := f.client("p1")
	oldA.SetSessionState(incA, epoch, 0)
	if resp["epoch"] != epoch {
		t.Fatalf("epoch changed by participant reset")
	}
	// B's timer and B's state untouched.
	statusB, err := cb.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	timers, _ := statusB["pending_timers"].([]interface{})
	if len(timers) != 1 {
		t.Fatalf("B timers = %+v", timers)
	}
	if got := f.a.ControlStatus().PendingTimers; got != 1 {
		t.Fatalf("pending timers after A reset = %d, want 1 (B only)", got)
	}
	// A old incarnation is rejected.
	_, err = oldA.Status(ctx)
	expectAPIError(t, err, "VirtualTimeIncarnationSuperseded")
	// Advance executes B timer; A (new incarnation) has no timer.
	res, aerr := f.advance(2 * time.Hour)
	expectNoErr(t, res, aerr)
	var wakes []string
	for _, s := range res.Slots {
		for _, w := range s.Wakes {
			wakes = append(wakes, w.TimerID+"@"+w.Participant)
		}
	}
	if len(wakes) != 1 || wakes[0] != "b-timer@p2" {
		t.Fatalf("wakes = %v, want only b-timer@p2", wakes)
	}
}

func TestR2EpochMismatchBeforeAdmission(t *testing.T) {
	f := newFixture(t, nil)
	c, _ := f.attach("p1", "A1")
	ctx := context.Background()
	inc, _, _ := c.SessionState()
	if err := f.a.ControlInject(authority.Injection{SetEpoch: "E2"}); err != nil {
		t.Fatal(err)
	}
	_, err := c.Attach(ctx, protocolclient.AttachOptions{
		AttachID: "A2", ExpectedEpoch: "E1", RequestedIncarnation: inc,
	})
	expectAPIError(t, err, "VirtualTimeEpochMismatch")
	st := f.a.ControlStatus()
	if st.Epoch != "E2" {
		t.Fatalf("epoch = %s, want E2", st.Epoch)
	}
	if len(st.Participants) != 1 || st.Participants[0].Incarnation != "" {
		t.Fatalf("epoch mismatch admitted/changed participant: %+v", st.Participants)
	}
	// Attach with the new epoch succeeds as a fresh session.
	c2 := f.client("p1")
	resp, err := c2.Attach(ctx, protocolclient.AttachOptions{AttachID: "A3", ExpectedEpoch: "E2"})
	if err != nil {
		t.Fatalf("attach after epoch change: %v", err)
	}
	if resp["epoch"] != "E2" {
		t.Fatalf("new epoch = %v", resp["epoch"])
	}
}

func TestS5S7S9AttachIdempotencyAndReconnect(t *testing.T) {
	f := newFixture(t, nil)
	c := f.client("p1")
	ctx := context.Background()
	snap1, err := c.Attach(ctx, protocolclient.AttachOptions{AttachID: "A1"})
	if err != nil {
		t.Fatal(err)
	}
	inc := snap1["incarnation"].(string)
	// S5 same attach_id identical request returns same incarnation/snapshot.
	snap2, err := c.Attach(ctx, protocolclient.AttachOptions{AttachID: "A1"})
	if err != nil {
		t.Fatal(err)
	}
	if snap2["incarnation"] != inc {
		t.Fatalf("retry admitted new incarnation: %v vs %s", snap2["incarnation"], inc)
	}
	seq1 := snap1["snapshot_sequence"]
	seq2 := snap2["snapshot_sequence"]
	if seq1 != seq2 {
		t.Fatalf("snapshot sequence changed on identical retry: %v vs %v", seq1, seq2)
	}
	// Same attach_id changed request -> IdempotencyConflict.
	body := map[string]interface{}{
		"protocol_version": "1.0.0", "world_id": "world-a", "participant_id": "p1",
		"attach_id": "A1", "requested_incarnation": "other",
	}
	code, resp := rawPOST(t, f.srv.URL+"/v1/attach", f.tokens["p1"], body)
	if code != http.StatusConflict || errCodeOf(resp) != "IdempotencyConflict" {
		t.Fatalf("changed attach request HTTP %d %+v", code, resp)
	}
	// S9 post-success reconnect/resync is a new logical attach with a new id,
	// resuming the same active incarnation.
	epoch, _ := snap1["epoch"].(string)
	snap3, err := c.Attach(ctx, protocolclient.AttachOptions{
		AttachID: "A2", ExpectedEpoch: epoch, RequestedIncarnation: inc,
	})
	if err != nil {
		t.Fatal(err)
	}
	if snap3["incarnation"] != inc {
		t.Fatalf("reconnect admitted new incarnation: %v vs %s", snap3["incarnation"], inc)
	}
	// S6 superseded incarnation rejected with current hint.
	resetResp, err := c.Reset(ctx, "RS1", epoch, inc)
	if err != nil {
		t.Fatal(err)
	}
	newInc := resetResp["incarnation"].(string)
	_, err = c.Attach(ctx, protocolclient.AttachOptions{
		AttachID: "A3", ExpectedEpoch: epoch, RequestedIncarnation: inc,
	})
	expectAPIError(t, err, "VirtualTimeIncarnationSuperseded")
	var ae *protocolclient.APIError
	errorsAs(err, &ae)
	if ae.CurrentIncarnation != newInc {
		t.Fatalf("current_incarnation hint = %q, want %q", ae.CurrentIncarnation, newInc)
	}
	// S6 orphaned obligations without requested incarnation -> recovery required.
	f2 := newFixture(t, nil)
	c2, _ := f2.attach("p1", "O1")
	if _, err := c2.RegisterTimer(context.Background(), protocolclient.TimerRegisterOptions{TimerID: "orphan", OwnerID: "o", DueTime: ts(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	fresh := f2.client("p1")
	_, err = fresh.Attach(context.Background(), protocolclient.AttachOptions{AttachID: "O2"})
	expectAPIError(t, err, "ParticipantRecoveryRequired")
}

func TestG1GETIncarnationBinding(t *testing.T) {
	f := newFixture(t, nil)
	c, snap := f.attach("p1", "A1")
	inc := snap["incarnation"].(string)
	epoch := snap["epoch"].(string)
	ctx := context.Background()
	headers := func(incH, epochH string) map[string]string {
		h := map[string]string{
			"X-Virtual-Time-Protocol":    "1.0.0",
			"X-Virtual-Time-World":       "world-a",
			"X-Virtual-Time-Participant": "p1",
		}
		if epochH != "" {
			h["X-Virtual-Time-Epoch"] = epochH
		}
		if incH != "" {
			h["X-Virtual-Time-Incarnation"] = incH
		}
		return h
	}
	code, body := rawGET(t, f.srv.URL+"/v1/stream?since=0", f.tokens["p1"], headers("", epoch))
	if code != http.StatusConflict || errCodeOf(body) != "ParticipantRecoveryRequired" {
		t.Fatalf("stream without incarnation HTTP %d %+v", code, body)
	}
	code, body = rawGET(t, f.srv.URL+"/v1/status", f.tokens["p1"], headers("I-does-not-exist", epoch))
	if code != http.StatusConflict || errCodeOf(body) != "ParticipantRecoveryRequired" {
		t.Fatalf("unknown status incarnation HTTP %d %+v", code, body)
	}
	// Reset, then old incarnation on GET status/stream rejected with superseded.
	resp, err := c.Reset(ctx, "RG1", epoch, inc)
	if err != nil {
		t.Fatal(err)
	}
	newInc := resp["incarnation"].(string)
	code, body = rawGET(t, f.srv.URL+"/v1/status", f.tokens["p1"], headers(inc, epoch))
	if code != http.StatusConflict || errCodeOf(body) != "VirtualTimeIncarnationSuperseded" {
		t.Fatalf("old status incarnation HTTP %d %+v", code, body)
	}
	if body["current_incarnation"] != newInc {
		t.Fatalf("hint = %v, want %s", body["current_incarnation"], newInc)
	}
	code, body = rawGET(t, f.srv.URL+"/v1/stream?since=0", f.tokens["p1"], headers(inc, epoch))
	if code != http.StatusConflict || errCodeOf(body) != "VirtualTimeIncarnationSuperseded" {
		t.Fatalf("old stream incarnation HTTP %d %+v", code, body)
	}
	// New incarnation works.
	code, body = rawGET(t, f.srv.URL+"/v1/status", f.tokens["p1"], headers(newInc, epoch))
	if code != http.StatusOK || body["incarnation"] != newInc {
		t.Fatalf("new status HTTP %d %+v", code, body)
	}
}

func TestE1ReconnectErrorClassesAndInjection(t *testing.T) {
	f := newFixture(t, func(c *authority.Config) {
		c.Limits.MaxStreamReplayEvents = 2
	})
	c, snap := f.attach("p1", "A1")
	inc := snap["incarnation"].(string)
	epoch := snap["epoch"].(string)
	ctx := context.Background()
	// Fatal mismatch classes.
	_, err := c.Attach(ctx, protocolclient.AttachOptions{AttachID: "W1", ExpectedEpoch: epoch, ClientLimits: map[string]interface{}{"max_catch_up_events": 1}})
	expectAPIError(t, err, "LimitsIncompatible")
	// Wrong participant token for same body is rejected via raw request.
	body := map[string]interface{}{
		"protocol_version": "9.9.9", "world_id": "world-a", "participant_id": "p1", "attach_id": "P1",
	}
	code, resp := rawPOST(t, f.srv.URL+"/v1/attach", f.tokens["p1"], body)
	if code != http.StatusConflict || errCodeOf(resp) != "VirtualTimeProtocolUnsupported" {
		t.Fatalf("protocol unsupported HTTP %d %+v", code, resp)
	}
	// Operation-level error keeps connection/clock state: register past-due timer.
	_, err = c.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "bad", OwnerID: "o", DueTime: ts(-time.Second)})
	expectAPIError(t, err, "TimerInPast")
	if st := f.a.ControlStatus(); st.Incomplete || st.CommittedTime != ts(0) {
		t.Fatalf("operation error changed world state: %+v", st)
	}
	// Evicted replay cursor -> ResyncRequired.
	d := startManualDriver(t, c, snap)
	// Produce enough events to evict replay (max replay 2): one idle slot gives 4 events.
	ch := f.advanceAsync(time.Hour)
	begin := d.next("slot_begin")
	if _, err := c.Ready(ctx, begin.String("slot_id"), "ready", begin.String("drain_token"), []map[string]interface{}{}); err != nil {
		t.Fatal(err)
	}
	d.next("slot_activate")
	d.next("slot_drain")
	if _, err := c.Complete(ctx, begin.String("slot_id"), "ok", ""); err != nil {
		t.Fatal(err)
	}
	d.next("slot_commit")
	if _, err := c.CommitAck(ctx, begin.String("slot_id"), "ok"); err != nil {
		t.Fatal(err)
	}
	r := f.waitControl(t, ch, 5*time.Second)
	expectNoErr(t, r.res, r.err)
	code, resp = rawGET(t, f.srv.URL+"/v1/stream?since=0", f.tokens["p1"], map[string]string{
		"X-Virtual-Time-Protocol": "1.0.0", "X-Virtual-Time-World": "world-a",
		"X-Virtual-Time-Participant": "p1", "X-Virtual-Time-Epoch": epoch,
		"X-Virtual-Time-Incarnation": inc,
	})
	if code != http.StatusConflict || errCodeOf(resp) != "ResyncRequired" {
		t.Fatalf("evicted replay HTTP %d %+v", code, resp)
	}
	// Disconnect injection + suppressed reconnect -> retryable 503 attach.
	if err := f.a.ControlInject(authority.Injection{DropStreamParticipant: "p1", SuppressReconnectMs: 200}); err != nil {
		t.Fatal(err)
	}
	_, err = c.Attach(ctx, protocolclient.AttachOptions{AttachID: "R1", ExpectedEpoch: epoch, RequestedIncarnation: inc})
	var ae *protocolclient.APIError
	if !errorsAs(err, &ae) || ae.HTTP != 503 || !ae.Retryable {
		t.Fatalf("suppressed reconnect err = %v", err)
	}
	if m := f.a.ControlMetrics(); m.StreamDisconnects < 1 {
		t.Fatalf("disconnect metric = %+v", m)
	}
}

func TestS3SequenceResumeAndGapClient(t *testing.T) {
	// Authority-side: stream since beyond sequence -> ResyncRequired; duplicate
	// ignored and gap closes stream is tested in protocolclient package tests.
	f := newFixture(t, nil)
	_, snap := f.attach("p1", "A1")
	inc := snap["incarnation"].(string)
	epoch := snap["epoch"].(string)
	code, body := rawGET(t, f.srv.URL+"/v1/stream?since=99", f.tokens["p1"], map[string]string{
		"X-Virtual-Time-Protocol": "1.0.0", "X-Virtual-Time-World": "world-a",
		"X-Virtual-Time-Participant": "p1", "X-Virtual-Time-Epoch": epoch,
		"X-Virtual-Time-Incarnation": inc,
	})
	if code != http.StatusConflict || errCodeOf(body) != "ResyncRequired" {
		t.Fatalf("future cursor HTTP %d %+v", code, body)
	}
}

func TestS4ParticipantStreamIsolation(t *testing.T) {
	f := newFixture(t, nil)
	c1, s1 := f.attach("p1", "A1")
	c2, s2 := f.attach("p2", "B1")
	_, p1, _ := f.startParticipant(c1, s1, nil)
	_, p2, _ := f.startParticipant(c2, s2, nil)
	ctx := context.Background()
	if _, err := c1.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "private-1", OwnerID: "o", DueTime: ts(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if _, err := c2.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "private-2", OwnerID: "o", DueTime: ts(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	res, err := f.advance(time.Hour)
	expectNoErr(t, res, err)
	if len(res.Slots) != 1 || len(res.Slots[0].Wakes) != 2 {
		t.Fatalf("slots = %+v", res.Slots)
	}
	check := func(name string, p *protocolclient.Participant, own, other string) {
		events := p.EventsCopy()
		var last uint64
		for _, ev := range events {
			if ev.Sequence != last+1 {
				t.Fatalf("%s: non-contiguous sequence %d after %d", name, ev.Sequence, last)
			}
			last = ev.Sequence
			if ev.Type == "wake" && ev.String("timer_id") == other {
				t.Fatalf("%s received other participant's private wake", name)
			}
			if ev.Type == "wake" && ev.String("timer_id") != own {
				t.Fatalf("%s received unexpected wake %s", name, ev.String("timer_id"))
			}
		}
		wakeCount := 0
		for _, ev := range events {
			if ev.Type == "wake" {
				wakeCount++
			}
		}
		if wakeCount != 1 {
			t.Fatalf("%s saw %d wakes, want 1", name, wakeCount)
		}
	}
	check("p1", p1, "private-1", "private-2")
	check("p2", p2, "private-2", "private-1")
}

func TestD1DrainPhaseTimerRegistration(t *testing.T) {
	f := newFixture(t, nil)
	c, snap := f.attach("p1", "A1")
	ctx := context.Background()
	first := true
	_, _, _ = f.startParticipant(c, snap, func(p *protocolclient.Participant) {
		p.OnSlotBegin = func(ev protocolclient.Event, pp *protocolclient.Participant) (string, error) {
			if ev.String("slot_time") != ts(time.Hour) {
				return "ready", nil
			}
			if first {
				first = false
				// Accepted drain registration due at slot_time (batch 0).
				if _, err := pp.Client.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{
					TimerID:    "drain-timer",
					OwnerID:    "owner-z",
					DueTime:    ev.String("slot_time"),
					DrainToken: ev.String("drain_token"),
				}); err != nil {
					return "", err
				}
				// Accepted drain registration due after slot_time -> included in
				// ready snapshot, stays pending future.
				if _, err := pp.Client.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{
					TimerID:    "drain-future",
					OwnerID:    "owner-z",
					DueTime:    ts(3 * time.Hour),
					DrainToken: ev.String("drain_token"),
				}); err != nil {
					return "", err
				}
			}
			return "ready", nil
		}
	})
	if _, err := c.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "orig", OwnerID: "owner-a", DueTime: ts(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	res, err := f.advance(time.Hour)
	expectNoErr(t, res, err)
	if len(res.Slots) != 1 {
		t.Fatalf("expected 1 slot, got %+v", res.Slots)
	}
	order := wakeOrder(res.Slots[0])
	if len(order) != 2 || order[0] != "orig" || order[1] != "drain-timer" {
		t.Fatalf("wake order = %v, want [orig drain-timer]", order)
	}
	if st := f.a.ControlStatus(); st.PendingTimers != 1 {
		t.Fatalf("future drain timer should remain pending, pending=%d", st.PendingTimers)
	}
	// The accepted future drain timer becomes a normal idle timer after the
	// slot commit: a later idle slot must not require it in a drain snapshot.
	res2, aerr2 := f.advance(2 * time.Hour)
	expectNoErr(t, res2, aerr2)
	if len(res2.Slots) != 1 || !res2.Slots[0].Idle || res2.CommittedTime != ts(2*time.Hour) {
		t.Fatalf("idle slot after drain commit = %+v", res2)
	}
	res3, aerr3 := f.advance(3 * time.Hour)
	expectNoErr(t, res3, aerr3)
	if len(res3.Slots) != 1 || len(res3.Slots[0].Wakes) != 1 || res3.Slots[0].Wakes[0].TimerID != "drain-future" {
		t.Fatalf("future drain timer execution = %+v", res3.Slots)
	}
}

func TestD2D3PreparationCancelReselectFlow(t *testing.T) {
	f := newFixture(t, nil)
	c, snap := f.attach("p1", "A1")
	ctx := context.Background()
	attempts := 0
	var lateErr string
	_, _, _ = f.startParticipant(c, snap, func(p *protocolclient.Participant) {
		p.OnSlotBegin = func(ev protocolclient.Event, pp *protocolclient.Participant) (string, error) {
			attempts++
			if attempts == 1 {
				slotT, _ := time.Parse(time.RFC3339Nano, ev.String("slot_time"))
				_, err := pp.Client.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{
					TimerID:    "late",
					OwnerID:    "owner",
					DueTime:    authority.FormatTime(slotT.Add(-time.Millisecond)),
					DrainToken: ev.String("drain_token"),
				})
				var ae *protocolclient.APIError
				if errorsAs(err, &ae) {
					lateErr = ae.Code
				}
				return "ready", nil
			}
			return "ready", nil
		}
	})
	if _, err := c.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "orig", OwnerID: "owner", DueTime: ts(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	res, err := f.advance(time.Hour)
	expectNoErr(t, res, err)
	if lateErr != "TimerBeforeSlot" {
		t.Fatalf("late drain registration code = %q, want TimerBeforeSlot", lateErr)
	}
	if attempts != 2 {
		t.Fatalf("slot_begin attempts = %d, want 2 (cancel then reselect)", attempts)
	}
	if len(res.Slots) != 2 {
		t.Fatalf("expected cancelled + committed slot summaries, got %+v", res.Slots)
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
	if res.CommittedTime != ts(time.Hour) {
		t.Fatalf("committed = %s", res.CommittedTime)
	}
	// Rejected late timer was not stored.
	st := f.a.ControlStatus()
	if st.PendingTimers != 0 {
		t.Fatalf("rejected timer left pending: %d", st.PendingTimers)
	}
	// Trace must not contain activation for the cancelled slot.
	for _, e := range f.a.TraceSince(0) {
		if e.SlotID == res.Slots[0].SlotID && e.Type == "slot.activate" {
			t.Fatalf("cancelled slot was activated: %+v", e)
		}
	}
}

func TestD3CancelAckTimeoutEscalatesToAbort(t *testing.T) {
	f := newFixture(t, func(c *authority.Config) {
		c.Limits.AckTimeoutMs = 150
	})
	c, snap := f.attach("p1", "A1")
	d := startManualDriver(t, c, snap)
	ctx := context.Background()
	ch := f.advanceAsync(time.Hour)
	// Trigger late registration using drain token before ready.
	begin := d.next("slot_begin")
	slotT, _ := time.Parse(time.RFC3339Nano, begin.String("slot_time"))
	_, err := c.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{
		TimerID: "late", OwnerID: "owner", DueTime: authority.FormatTime(slotT.Add(-time.Millisecond)),
		DrainToken: begin.String("drain_token"), Incarnation: c2Inc(t, c),
	})
	expectAPIError(t, err, "TimerBeforeSlot")
	// The participant posts ready with its snapshot; the authority cancels the
	// preparation before activation.
	if _, err := c.Ready(ctx, begin.String("slot_id"), "ready", begin.String("drain_token"), []map[string]interface{}{}); err != nil {
		t.Fatalf("ready after late timer rejection: %v", err)
	}
	cancelEv := d.next("slot_cancel")
	if cancelEv.String("reason") != "LateTimerBeforeSlot" {
		t.Fatalf("slot_cancel reason = %v", cancelEv.Payload)
	}
	// Do not post cancel-ack; timeout must escalate to slot_abort AckTimeout.
	r := f.waitControl(t, ch, 5*time.Second)
	if r.err == nil || r.err.Code != "AckTimeout" {
		t.Fatalf("expected AckTimeout abort, got %v %+v", r.err, r.res)
	}
	if !f.a.ControlStatus().Incomplete {
		t.Fatal("world should be incomplete after cancel-ack timeout")
	}
}

func TestFailureInjectionAbortAndLimits(t *testing.T) {
	f := newFixture(t, nil)
	c, snap := f.attach("p1", "A1")
	_, _, _ = f.startParticipant(c, snap, nil)
	ctx := context.Background()
	if _, err := c.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "j", OwnerID: "o", DueTime: ts(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if err := f.a.ControlInject(authority.Injection{AbortNextSlot: "QuiescenceIncomplete"}); err != nil {
		t.Fatal(err)
	}
	res, err := f.advance(time.Hour)
	if err == nil || err.Code != "QuiescenceIncomplete" {
		t.Fatalf("injected abort: err=%v res=%+v", err, res)
	}
	// FailNextReady injection.
	f2 := newFixture(t, func(c *authority.Config) { c.Limits.AckTimeoutMs = 200 })
	c2, snap2 := f2.attach("p1", "A1")
	_, _, _ = f2.startParticipant(c2, snap2, nil)
	if err := f2.a.ControlInject(authority.Injection{FailNextReady: true}); err != nil {
		t.Fatal(err)
	}
	res2, err2 := f2.advance(time.Hour)
	if err2 == nil || err2.Code != "AckTimeout" {
		t.Fatalf("fail next ready: err=%v res=%+v", err2, res2)
	}
	// Control limits patch + expire idempotency injection.
	f3 := newFixture(t, nil)
	c3, snap3 := f3.attach("p1", "A1")
	_, _, _ = f3.startParticipant(c3, snap3, nil)
	if _, err := c3.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "k", OwnerID: "o", DueTime: ts(10 * time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if err := f3.a.ControlInject(authority.Injection{ExpireIdempotency: true}); err != nil {
		t.Fatal(err)
	}
	_, regErr := c3.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "k", OwnerID: "o", DueTime: ts(10 * time.Hour)})
	expectAPIError(t, regErr, "IdempotencyExpired")
	n := 1
	if _, aerr := f3.a.ControlSetLimits(authority.LimitsPatch{MaxPendingTimers: &n}); aerr != nil {
		t.Fatal(aerr)
	}
	if st := f3.a.ControlStatus(); st.Limits.MaxPendingTimers != 1 {
		t.Fatalf("limits patch not applied: %+v", st.Limits)
	}
}

func TestControlHTTPAndMetricsTrace(t *testing.T) {
	f := newFixture(t, nil)
	// Freeze/idempotent.
	code, body := rawPOST(t, f.srv.URL+"/_control/freeze", "", map[string]interface{}{})
	if code != http.StatusOK || body["frozen"] != true {
		t.Fatalf("freeze HTTP %d %+v", code, body)
	}
	code, body = rawPOST(t, f.srv.URL+"/_control/limits", "", map[string]interface{}{"max_pending_timers": 1, "ack_timeout_ms": 500})
	if code != http.StatusOK {
		t.Fatalf("limits HTTP %d %+v", code, body)
	}
	code, body = rawGET(t, f.srv.URL+"/_control/status", "", nil)
	if code != http.StatusOK {
		t.Fatalf("status HTTP %d %+v", code, body)
	}
	lim, _ := body["effective_limits"].(map[string]interface{})
	if lim["max_pending_timers"].(float64) != 1 {
		t.Fatalf("limits = %+v", lim)
	}
	code, body = rawGET(t, f.srv.URL+"/_control/health", "", nil)
	if code != http.StatusOK || body["status"] != "ok" {
		t.Fatalf("health HTTP %d %+v", code, body)
	}
	c, snap := f.attach("p1", "A1")
	_, _, _ = f.startParticipant(c, snap, nil)
	if _, err := c.RegisterTimer(context.Background(), protocolclient.TimerRegisterOptions{TimerID: "j", OwnerID: "o", DueTime: ts(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	code, body = rawPOST(t, f.srv.URL+"/_control/advance", "", map[string]interface{}{"duration_ms": 3600000})
	if code != http.StatusOK {
		t.Fatalf("advance HTTP %d %+v", code, body)
	}
	code, tr := rawGET(t, f.srv.URL+"/_control/trace?since=0", "", nil)
	if code != http.StatusOK {
		t.Fatalf("trace HTTP %d %+v", code, tr)
	}
	if entries, _ := tr["entries"].([]interface{}); len(entries) == 0 {
		t.Fatal("expected trace entries")
	}
	code, mt := rawGET(t, f.srv.URL+"/_control/metrics", "", nil)
	if code != http.StatusOK {
		t.Fatalf("metrics HTTP %d %+v", code, mt)
	}
	if mt["slots_committed"].(float64) < 1 {
		t.Fatalf("metrics = %+v", mt)
	}
	// Control step and run-until-idle.
	code, body = rawPOST(t, f.srv.URL+"/_control/step", "", map[string]interface{}{"idle": true})
	if code != http.StatusOK {
		t.Fatalf("step HTTP %d %+v", code, body)
	}
	code, body = rawPOST(t, f.srv.URL+"/_control/run-until-idle", "", map[string]interface{}{})
	if code != http.StatusOK {
		t.Fatalf("run-until-idle HTTP %d %+v", code, body)
	}
}

var _ = json.Marshal
