package conformance_test

import (
	"context"
	"testing"
	"time"

	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

func TestCrossAttachRetryIdempotencyEpochIncarnationLimitsS5S6S7S9R2(t *testing.T) {
	t.Run("S7-lost-attach-response-retry-same-id", func(t *testing.T) {
		f := newFixture(t, nil)
		f.dropOnceKey("attach", 1)
		c := f.client("p1")
		ctx := context.Background()
		if _, err := c.Attach(ctx); err == nil {
			t.Fatal("expected first attach response loss error")
		}
		resp, err := c.Attach(ctx)
		if err != nil {
			t.Fatalf("retry attach: %v", err)
		}
		if resp.Incarnation != "I1" || resp.Epoch != "E1" {
			t.Fatalf("incarnation/epoch = %s/%s", resp.Incarnation, resp.Epoch)
		}
		ids := f.attachIDsCopy()
		if len(ids) != 2 || ids[0] != ids[1] {
			t.Fatalf("uncertain retry attach ids = %v, want same id twice", ids)
		}
		st := f.a.ControlStatus()
		if len(st.Participants) != 1 || st.Participants[0].Incarnation != "I1" {
			t.Fatalf("authority participants = %+v", st.Participants)
		}
		// S9: post-success logical attach uses a new attach_id and resumes I1.
		resp2, err := c.Attach(ctx)
		if err != nil {
			t.Fatalf("post-success logical attach: %v", err)
		}
		ids = f.attachIDsCopy()
		if len(ids) != 3 || ids[2] == ids[1] {
			t.Fatalf("post-success attach ids = %v, want new id", ids)
		}
		if resp2.Incarnation != "I1" {
			t.Fatalf("logical attach changed incarnation: %s", resp2.Incarnation)
		}
	})

	t.Run("S5-same-attach-id-changed-request-conflict", func(t *testing.T) {
		f := newFixture(t, nil)
		fixed := func(prefix string) string {
			if prefix == "attach" {
				return "A1"
			}
			return prefix + "-1"
		}
		c1 := f.client("p1", virtualtime.WithIDGenerator(fixed))
		if _, err := c1.Attach(context.Background()); err != nil {
			t.Fatal(err)
		}
		c2 := f.clientWith("p1", func(cfg *virtualtime.Config) {
			lim := virtualtime.DefaultClientLimits()
			lim.MaxCatchUpEvents = 20000 // valid but changes attach request content
			cfg.ClientLimits = lim
		}, virtualtime.WithIDGenerator(fixed))
		if _, err := c2.Attach(context.Background()); !hasCode(err, virtualtime.CodeIdempotencyConflict) {
			t.Fatalf("changed attach request error = %v, want IdempotencyConflict", err)
		}
		st := f.a.ControlStatus()
		if st.Participants[0].Incarnation != "I1" {
			t.Fatalf("second incarnation admitted: %+v", st.Participants)
		}
	})

	t.Run("S6-epoch-mismatch-before-admission-R2", func(t *testing.T) {
		f := newFixture(t, nil)
		c := f.client("p1")
		if _, err := c.Attach(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := f.a.ControlInject(authority.Injection{SetEpoch: "E2"}); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Attach(context.Background()); !hasCode(err, virtualtime.CodeEpochMismatch) {
			t.Fatalf("stale expected_epoch error = %v, want EpochMismatch", err)
		}
		st := f.a.ControlStatus()
		if st.Epoch != "E2" {
			t.Fatalf("epoch = %s", st.Epoch)
		}
		if len(st.Participants) != 1 || st.Participants[0].Incarnation != "" {
			t.Fatalf("epoch mismatch admitted/changed participant: %+v", st.Participants)
		}
	})

	t.Run("S6-orphan-recovery-required", func(t *testing.T) {
		f := newFixture(t, nil)
		c := f.client("p1")
		f.connect(t, c)
		if _, err := c.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
			TimerID: "orphan", OwnerID: "owner", DueTime: protoTS(time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
		fresh := f.client("p1")
		if _, err := fresh.Attach(context.Background()); !hasCode(err, virtualtime.CodeParticipantRecovery) {
			t.Fatalf("fresh attach with orphan obligations error = %v, want ParticipantRecoveryRequired", err)
		}
	})

	t.Run("S6-superseded-incarnation-generated-by-reset", func(t *testing.T) {
		f := newFixture(t, nil)
		c := f.client("p1")
		f.connect(t, c)
		epoch, oldInc := c.Identity()
		if _, err := c.ResetParticipant(context.Background()); err != nil {
			t.Fatalf("reset: %v", err)
		}
		_, newInc := c.Identity()
		if newInc == oldInc || newInc == "" {
			t.Fatalf("reset did not change incarnation: %s -> %s", oldInc, newInc)
		}
		stale := f.client("p1", virtualtime.WithResumeState(epoch, oldInc))
		if _, err := stale.Attach(context.Background()); !hasCode(err, virtualtime.CodeIncarnationSuperseded) {
			t.Fatalf("stale incarnation attach error = %v, want IncarnationSuperseded", err)
		}
		// Fresh participant id does not inherit p1 state (R3).
		fresh := f.client("p3")
		resp, err := fresh.Attach(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if len(resp.PendingTimers) != 0 {
			t.Fatalf("fresh participant inherited timers: %+v", resp.PendingTimers)
		}
	})

	t.Run("limits-incompatible-attach", func(t *testing.T) {
		f := newFixture(t, nil)
		c := f.clientWith("p1", func(cfg *virtualtime.Config) {
			lim := virtualtime.DefaultClientLimits()
			lim.MaxCatchUpEvents = 1
			cfg.ClientLimits = lim
		})
		if _, err := c.Attach(context.Background()); !hasCode(err, virtualtime.CodeLimitsIncompatible) {
			t.Fatalf("limit mismatch error = %v, want LimitsIncompatible", err)
		}
	})

	t.Run("connect-retry-same-attach-id-until-cap", func(t *testing.T) {
		f := newFixture(t, nil)
		f.setAlwaysDrop("attach")
		c := f.clientWith("p1", func(cfg *virtualtime.Config) {
			cfg.Reconnect = virtualtime.ReconnectPolicy{Base: time.Millisecond, Multiplier: 2, Cap: 5 * time.Millisecond, MaxAttempts: 3, Jitter: 0}
		})
		err := c.Connect(context.Background())
		if !hasCode(err, virtualtime.CodeConnectFailed) {
			t.Fatalf("Connect error = %v, want ConnectFailed", err)
		}
		ids := f.attachIDsCopy()
		if len(ids) < 2 {
			t.Fatalf("expected multiple attach attempts, got %v", ids)
		}
		for _, id := range ids {
			if id != ids[0] {
				t.Fatalf("uncertain connect retry changed attach_id: %v", ids)
			}
		}
		// Helper executed the authority handler on each dropped response; the
		// idempotent attach must still have admitted only one incarnation.
		st := f.a.ControlStatus()
		if len(st.Participants) != 1 || st.Participants[0].Incarnation != "I1" {
			t.Fatalf("participants after retry = %+v", st.Participants)
		}
		if c.Owner().State() != virtualtime.StateLost {
			t.Fatalf("state after connect cap = %s, want lost", c.Owner().State())
		}
		// Attempt exhaustion is terminal (explicit restart/operator recovery).
		// Remove fault and simulate a restarted client with a fresh logical
		// attach; the authority has no timers/obligations, so it may admit.
		f.setAlwaysDrop("")
		c2 := f.client("p1")
		if err := c2.Connect(context.Background()); err != nil {
			t.Fatalf("fresh Connect after fault removed: %v", err)
		}
		if !c2.Attached() {
			t.Fatal("fresh client not attached after retry")
		}
	})
}
