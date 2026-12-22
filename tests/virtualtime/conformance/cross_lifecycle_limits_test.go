package conformance_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

func TestCrossResetIdempotencyIsolationSupersessionR1R3A7(t *testing.T) {
	t.Run("A7-lost-reset-response-idempotent-retry", func(t *testing.T) {
		f := newFixture(t, nil)
		c := f.client("p1", virtualtime.WithIDGenerator(func(prefix string) string {
			if prefix == "reset" {
				return "R-fixed"
			}
			return f.idGen(prefix)
		}))
		f.connect(t, c)
		epoch, oldInc := c.Identity()
		f.dropOnceKey("reset", 1)
		resp, err := c.ResetParticipant(context.Background())
		if err != nil {
			t.Fatalf("ResetParticipant: %v", err)
		}
		if resp.Incarnation == "" || resp.Incarnation == oldInc {
			t.Fatalf("reset incarnation = %q, old %q", resp.Incarnation, oldInc)
		}
		if f.requestCount("reset") < 2 {
			t.Fatalf("reset HTTP requests = %d, want retry after loss", f.requestCount("reset"))
		}
		st := f.a.ControlStatus()
		if st.Metrics.Resets != 1 {
			t.Fatalf("authority reset count = %d, want 1 idempotent reset", st.Metrics.Resets)
		}
		if len(st.Participants) != 1 || st.Participants[0].Incarnation != resp.Incarnation {
			t.Fatalf("participants = %+v", st.Participants)
		}
		// Conflicting reuse of the same reset_id must be rejected.
		code, body := rawJSONRequest(t, "POST", f.srv.URL+"/v1/participants/p1/reset", "tok1", nil, map[string]interface{}{
			"protocol_version": "1.0.0", "world_id": "world-a", "epoch": epoch,
			"participant_id": "p1", "expected_epoch": epoch,
			"expected_incarnation": resp.Incarnation, "reset_id": "R-fixed",
		})
		if code != 409 || errorCode(body) != "IdempotencyConflict" {
			t.Fatalf("conflicting reset HTTP %d %+v", code, body)
		}
	})

	t.Run("A7-superseded-expected-incarnation", func(t *testing.T) {
		f := newFixture(t, nil)
		c := f.client("p1")
		f.connect(t, c)
		epoch, oldInc := c.Identity()
		if _, err := c.ResetParticipant(context.Background()); err != nil {
			t.Fatal(err)
		}
		_, newInc := c.Identity()
		code, body := rawJSONRequest(t, "POST", f.srv.URL+"/v1/participants/p1/reset", "tok1", nil, map[string]interface{}{
			"protocol_version": "1.0.0", "world_id": "world-a", "epoch": epoch,
			"participant_id": "p1", "expected_epoch": epoch,
			"expected_incarnation": oldInc, "reset_id": "R-new",
		})
		if code != 409 || errorCode(body) != "VirtualTimeIncarnationSuperseded" {
			t.Fatalf("superseded reset HTTP %d %+v", code, body)
		}
		if body["current_incarnation"] != newInc {
			t.Fatalf("current incarnation hint = %v, want %s", body["current_incarnation"], newInc)
		}
	})

	t.Run("R1-participant-scoped-reset-isolation", func(t *testing.T) {
		f := newFixture(t, nil)
		c1 := f.client("p1")
		c2 := f.client("p2")
		f.connect(t, c1)
		f.connect(t, c2)
		ctx := context.Background()
		if _, err := c1.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
			TimerID: "a-timer", OwnerID: "owner", DueTime: protoTS(time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := c2.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
			TimerID: "b-timer", OwnerID: "owner", DueTime: protoTS(2 * time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
		epoch, _ := c1.Identity()
		oldInc, _ := c1.Identity()
		if _, err := c1.ResetParticipant(ctx); err != nil {
			t.Fatal(err)
		}
		_, newInc := c1.Identity()
		if newInc == oldInc {
			t.Fatal("reset did not change p1 incarnation")
		}
		st := f.a.ControlStatus()
		if st.Epoch != epoch || st.CommittedTime != "2026-12-21T00:00:00.000000000Z" {
			t.Fatalf("reset changed world epoch/time: %+v", st)
		}
		if st.PendingTimers != 1 {
			t.Fatalf("pending timers after p1 reset = %d, want p2 timer only", st.PendingTimers)
		}
		if len(c1.PendingTimers()) != 0 {
			t.Fatalf("p1 local timers after reset = %+v", c1.PendingTimers())
		}
		var mu sync.Mutex
		var w1, w2 []string
		h1 := f.startRun(t, c1, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
			mu.Lock()
			w1 = append(w1, w.TimerID)
			mu.Unlock()
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		})
		defer h1.stop()
		h2 := f.startRun(t, c2, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
			mu.Lock()
			w2 = append(w2, w.TimerID)
			mu.Unlock()
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		})
		defer h2.stop()
		res, aerr := f.advance(2 * time.Hour)
		if aerr != nil {
			t.Fatalf("advance: %v", aerr)
		}
		var wakes []string
		for _, s := range res.Slots {
			for _, w := range s.Wakes {
				wakes = append(wakes, w.TimerID+"@"+w.Participant)
			}
		}
		if len(wakes) != 1 || wakes[0] != "b-timer@p2" {
			t.Fatalf("wakes = %v, want only b-timer@p2", wakes)
		}
		if len(w1) != 0 || len(w2) != 1 || w2[0] != "b-timer" {
			t.Fatalf("handler wakes p1=%v p2=%v", w1, w2)
		}
	})

	t.Run("R3-orphan-obligations-block-world-advancement", func(t *testing.T) {
		f := newFixture(t, func(c *authority.Config) { c.Limits.AckTimeoutMs = 150 })
		p1 := f.client("p1")
		f.connect(t, p1)
		if _, err := p1.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
			TimerID: "orphan", OwnerID: "owner", DueTime: protoTS(time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
		p3 := f.client("p3")
		snap, err := p3.Attach(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if len(snap.PendingTimers) != 0 {
			t.Fatalf("fresh participant inherited orphan timer: %+v", snap.PendingTimers)
		}
		run := f.startRun(t, p3, nil)
		defer run.stop()
		res, aerr := f.advance(time.Hour)
		if aerr == nil || aerr.Code != "AckTimeout" {
			t.Fatalf("advance error = %v res=%+v, want orphan ready AckTimeout", aerr, res)
		}
		if res.CommittedTime != "2026-12-21T00:00:00.000000000Z" {
			t.Fatalf("committed advanced despite orphan: %s", res.CommittedTime)
		}
		if !f.a.ControlStatus().Incomplete {
			t.Fatal("world should be incomplete")
		}
		if !f.waitFor(time.Second, func() bool { return run.finished() }) {
			t.Fatal("p3 Run did not terminate on orphan slot abort")
		}
		if !hasCode(run.result(), virtualtime.CodeAckTimeout) {
			t.Fatalf("p3 Run error = %v, want AckTimeout", run.result())
		}
	})
}

func TestCrossReconnectErrorClassesE1(t *testing.T) {
	t.Run("fatal-epoch-mismatch", func(t *testing.T) {
		f := newFixture(t, nil)
		c := f.client("p1")
		f.connect(t, c)
		if err := f.a.ControlInject(authority.Injection{SetEpoch: "E2"}); err != nil {
			t.Fatal(err)
		}
		_, err := c.Reconnect(context.Background())
		if !hasCode(err, virtualtime.CodeEpochMismatch) {
			t.Fatalf("Reconnect error = %v, want EpochMismatch", err)
		}
		if c.Owner().State() != virtualtime.StateLost {
			t.Fatalf("owner state = %s, want lost", c.Owner().State())
		}
		if !c.CommittedTime().Equal(baseTime) {
			t.Fatalf("fatal reconnect changed committed time: %v", c.CommittedTime())
		}
	})

	t.Run("retryable-transport-until-cap", func(t *testing.T) {
		f := newFixture(t, nil)
		c := f.clientWith("p1", func(cfg *virtualtime.Config) {
			cfg.Reconnect = virtualtime.ReconnectPolicy{Base: time.Millisecond, Multiplier: 2, Cap: 5 * time.Millisecond, MaxAttempts: 3, Jitter: 0}
		})
		f.connect(t, c)
		idsBefore := len(f.attachIDsCopy())
		f.setAlwaysDrop("attach")
		_, err := c.Reconnect(context.Background())
		if !hasCode(err, virtualtime.CodeConnectFailed) {
			t.Fatalf("Reconnect error = %v, want ConnectFailed after cap", err)
		}
		if c.Owner().State() != virtualtime.StateLost {
			t.Fatalf("owner state = %s, want lost", c.Owner().State())
		}
		ids := f.attachIDsCopy()
		if len(ids) < idsBefore+2 {
			t.Fatalf("expected retries after disconnect, ids=%v", ids)
		}
		newIDs := ids[idsBefore:]
		for _, id := range newIDs {
			if id != newIDs[0] {
				t.Fatalf("retryable reconnect changed attach_id: %v", newIDs)
			}
		}
	})

	t.Run("operation-level-error-keeps-clock-and-connection", func(t *testing.T) {
		f := newFixture(t, nil)
		c := f.client("p1")
		f.connect(t, c)
		_, err := c.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
			TimerID: "past", OwnerID: "owner", DueTime: protoTS(-time.Millisecond),
		})
		if !hasCode(err, virtualtime.CodeTimerInPast) {
			t.Fatalf("past-due error = %v, want TimerInPast", err)
		}
		if c.Owner().State() != virtualtime.StateHealthyIdle {
			t.Fatalf("state = %s, want healthy idle", c.Owner().State())
		}
		if !c.CommittedTime().Equal(baseTime) {
			t.Fatalf("operation error changed committed time: %v", c.CommittedTime())
		}
		if _, err := c.FetchStatus(context.Background()); err != nil {
			t.Fatalf("connection unhealthy after operation-level error: %v", err)
		}
	})
}

func TestCrossLimitsPastDueBackpressureCascadeCatchUpBacklogO4P1C2C3(t *testing.T) {
	t.Run("O4-past-due-rejected-same-instant-accepted-monotonic", func(t *testing.T) {
		f := newFixture(t, nil)
		c := f.client("p1")
		f.connect(t, c)
		ctx := context.Background()
		_, err := c.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
			TimerID: "past", OwnerID: "owner", DueTime: protoTS(-time.Millisecond),
		})
		if !hasCode(err, virtualtime.CodeTimerInPast) {
			t.Fatalf("past-due error = %v, want TimerInPast", err)
		}
		if len(c.PendingTimers()) != 0 {
			t.Fatalf("past timer stored locally: %+v", c.PendingTimers())
		}
		if _, err := c.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
			TimerID: "now", OwnerID: "owner", DueTime: protoTS(0),
		}); err != nil {
			t.Fatalf("same-instant registration: %v", err)
		}
		run := f.startRun(t, c, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		})
		defer run.stop()
		res, aerr := f.advance(1 * time.Millisecond)
		if aerr != nil {
			t.Fatalf("advance: %v", aerr)
		}
		if len(res.Slots) != 2 || res.Slots[0].SlotTime != "2026-12-21T00:00:00.000000000Z" || res.Slots[0].Wakes[0].TimerID != "now" {
			t.Fatalf("slots = %+v", res.Slots)
		}
		if res.Slots[1].SlotTime != "2026-12-21T00:00:00.001000000Z" {
			t.Fatalf("second slot = %+v", res.Slots[1])
		}
		_, aerr = f.a.ControlAdvance(baseTime.Add(-time.Second))
		if aerr == nil || aerr.Code != "ControlInvalidTarget" {
			t.Fatalf("backward target = %v, want ControlInvalidTarget", aerr)
		}
	})

	t.Run("P1-pending-timer-backpressure", func(t *testing.T) {
		f := newFixture(t, func(c *authority.Config) { c.Limits.MaxPendingTimers = 2 })
		c := f.client("p1")
		f.connect(t, c)
		run := f.startRun(t, c, nil)
		defer run.stop()
		for _, tid := range []string{"t0", "t1"} {
			if _, err := c.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
				TimerID: tid, OwnerID: "owner", DueTime: protoTS(time.Hour),
			}); err != nil {
				t.Fatal(err)
			}
		}
		_, err := c.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
			TimerID: "t2", OwnerID: "owner", DueTime: protoTS(time.Hour),
		})
		if !hasCode(err, virtualtime.CodeTooManyTimers) {
			t.Fatalf("third timer error = %v, want TooManyTimers", err)
		}
		if got := f.a.ControlStatus().PendingTimers; got != 2 {
			t.Fatalf("authority pending = %d, want 2", got)
		}
		if got := len(c.PendingTimers()); got != 2 {
			t.Fatalf("client pending = %d, want 2", got)
		}
		if c.Owner().State() != virtualtime.StateHealthyIdle {
			t.Fatalf("state = %s", c.Owner().State())
		}
	})

	t.Run("C2-cascade-limit-exceeded", func(t *testing.T) {
		f := newFixture(t, func(c *authority.Config) {
			c.Limits.MaxSameInstantCascades = 2
			c.Limits.AckTimeoutMs = 500
		})
		var mu sync.Mutex
		count := 0
		var c *virtualtime.Client
		handler := func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
			mu.Lock()
			count++
			n := count
			mu.Unlock()
			tid := "c" + fmtUint(uint64(n))
			_, err := c.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
				TimerID: tid, OwnerID: "owner", DueTime: w.SlotTime,
			})
			if err != nil {
				return virtualtime.WakeResult{Result: virtualtime.AckIncomplete}, err
			}
			return virtualtime.WakeResult{Result: virtualtime.AckOK, CascadedTimerIDs: []string{tid}}, nil
		}
		c = f.client("p1")
		f.connect(t, c)
		if _, err := c.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
			TimerID: "z", OwnerID: "owner", DueTime: protoTS(time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
		run := f.startRun(t, c, handler)
		defer run.stop()
		res, aerr := f.advance(time.Hour)
		if aerr == nil || aerr.Code != "CascadeLimitExceeded" {
			t.Fatalf("advance error = %v res=%+v, want CascadeLimitExceeded", aerr, res)
		}
		if res.CommittedTime != "2026-12-21T00:00:00.000000000Z" {
			t.Fatalf("cascade abort committed time = %s", res.CommittedTime)
		}
		if !f.waitFor(time.Second, func() bool { return run.finished() }) {
			t.Fatal("client Run did not terminate on cascade abort")
		}
		if !hasCode(run.result(), virtualtime.CodeCascadeLimit) {
			t.Fatalf("Run error = %v, want CascadeLimitExceeded", run.result())
		}
		if count != 3 {
			t.Fatalf("handler executions = %d, want z+c1+c2 = 3", count)
		}
		if c.Owner().State() != virtualtime.StateIncomplete {
			t.Fatalf("state = %s, want incomplete", c.Owner().State())
		}
	})

	t.Run("C3-catch-up-limit-exceeded", func(t *testing.T) {
		f := newFixture(t, func(c *authority.Config) {
			c.Limits.MaxCatchUpEvents = 2
			c.Limits.AckTimeoutMs = 500
		})
		c := f.client("p1")
		f.connect(t, c)
		for i, tid := range []string{"t1", "t2", "t3"} {
			if _, err := c.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
				TimerID: tid, OwnerID: "owner", DueTime: protoTS(time.Duration(i+1) * time.Hour),
			}); err != nil {
				t.Fatal(err)
			}
		}
		run := f.startRun(t, c, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		})
		defer run.stop()
		res, aerr := f.advance(3 * time.Hour)
		if aerr == nil || aerr.Code != "CatchUpLimitExceeded" {
			t.Fatalf("advance error = %v res=%+v, want CatchUpLimitExceeded", aerr, res)
		}
		if res.CommittedTime != "2026-12-21T02:00:00.000000000Z" {
			t.Fatalf("committed = %s, want T2", res.CommittedTime)
		}
		if !f.waitFor(time.Second, func() bool { return run.finished() }) {
			t.Fatal("client Run did not terminate on catch-up abort")
		}
		if !hasCode(run.result(), virtualtime.CodeCatchUpLimit) {
			t.Fatalf("Run error = %v, want CatchUpLimitExceeded", run.result())
		}
		if !c.CommittedTime().Equal(baseTime.Add(2 * time.Hour)) {
			t.Fatalf("client committed = %v, want T2", c.CommittedTime())
		}
		if c.Owner().State() != virtualtime.StateIncomplete {
			t.Fatalf("state = %s, want incomplete", c.Owner().State())
		}
	})

	t.Run("backlog-max-slot-wakes-limit", func(t *testing.T) {
		f := newFixture(t, func(c *authority.Config) {
			c.Limits.MaxSlotWakes = 1
			c.Limits.AckTimeoutMs = 500
		})
		c := f.client("p1")
		f.connect(t, c)
		for _, tid := range []string{"x", "y"} {
			if _, err := c.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
				TimerID: tid, OwnerID: "owner", DueTime: protoTS(time.Hour),
			}); err != nil {
				t.Fatal(err)
			}
		}
		run := f.startRun(t, c, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		})
		defer run.stop()
		res, aerr := f.advance(time.Hour)
		if aerr == nil || aerr.Code != "BacklogLimitExceeded" {
			t.Fatalf("advance error = %v res=%+v, want BacklogLimitExceeded", aerr, res)
		}
		if res.CommittedTime != "2026-12-21T00:00:00.000000000Z" {
			t.Fatalf("backlog abort committed = %s", res.CommittedTime)
		}
		if !f.waitFor(time.Second, func() bool { return run.finished() }) {
			t.Fatal("client Run did not terminate on backlog abort")
		}
		if !hasCode(run.result(), virtualtime.CodeBacklogLimit) {
			t.Fatalf("Run error = %v, want BacklogLimitExceeded", run.result())
		}
	})
}
