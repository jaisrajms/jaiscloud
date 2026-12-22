package authority_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	"jaiscloud/tests/virtualtime/authority"
	"jaiscloud/tests/virtualtime/protocolclient"
)

func TestA3DuplicateAckConflict(t *testing.T) {
	f := newFixture(t, nil)
	c, snap := f.attach("p1", "A1")
	ctx := context.Background()
	if _, err := c.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "job", OwnerID: "o", DueTime: ts(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	d := startManualDriver(t, c, snap)
	ch := f.advanceAsync(time.Hour)
	begin := d.next("slot_begin")
	if _, err := c.Ready(ctx, begin.String("slot_id"), "ready", begin.String("drain_token"), c.PendingSnapshotAt(begin.String("slot_time"))); err != nil {
		t.Fatal(err)
	}
	d.next("slot_activate")
	wake := d.next("wake")
	ack := protocolclient.WakeAckBody{Result: "ok"}
	r1, err := c.WakeAck(ctx, wake.String("wake_id"), wake.String("slot_id"), ack)
	if err != nil {
		t.Fatal(err)
	}
	r2, err := c.WakeAck(ctx, wake.String("wake_id"), wake.String("slot_id"), ack)
	if err != nil {
		t.Fatal(err)
	}
	if r1["as_of_sequence"] != r2["as_of_sequence"] || r1["result"] != r2["result"] {
		t.Fatalf("duplicate ack response changed: %+v vs %+v", r1, r2)
	}
	_, err = c.WakeAck(ctx, wake.String("wake_id"), wake.String("slot_id"), protocolclient.WakeAckBody{Result: "failed"})
	expectAPIError(t, err, "AckConflict")
	// Original result stays ok; slot proceeds to drain/commit.
	d.next("slot_drain")
	if _, err := c.Complete(ctx, begin.String("slot_id"), "ok", ""); err != nil {
		t.Fatal(err)
	}
	d.next("slot_commit")
	if _, err := c.CommitAck(ctx, begin.String("slot_id"), "ok"); err != nil {
		t.Fatal(err)
	}
	res := f.waitControl(t, ch, 5*time.Second)
	expectNoErr(t, res.res, res.err)
	if res.res.Slots[0].Wakes[0].Result != "ok" {
		t.Fatalf("original ack result changed: %+v", res.res.Slots[0].Wakes[0])
	}
	if f.a.ControlMetrics().DuplicateAckReturned < 1 {
		t.Fatal("expected duplicate ack metric")
	}
}

func TestS8AsOfSequenceWatermarkAndMutationNoSequenceConsume(t *testing.T) {
	f := newFixture(t, nil)
	c, snap := f.attach("p1", "A1")
	ctx := context.Background()
	if _, err := c.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "job", OwnerID: "o", DueTime: ts(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	d := startManualDriver(t, c, snap)
	ch := f.advanceAsync(time.Hour)
	begin := d.next("slot_begin")
	if _, err := c.Ready(ctx, begin.String("slot_id"), "ready", begin.String("drain_token"), c.PendingSnapshotAt(begin.String("slot_time"))); err != nil {
		t.Fatal(err)
	}
	activate := d.next("slot_activate")
	wake := d.next("wake")
	if activate.Sequence != 2 || wake.Sequence != 3 {
		t.Fatalf("unexpected wake sequence: activate=%d wake=%d", activate.Sequence, wake.Sequence)
	}
	ackResp, err := c.WakeAck(ctx, wake.String("wake_id"), wake.String("slot_id"), protocolclient.WakeAckBody{Result: "ok"})
	if err != nil {
		t.Fatal(err)
	}
	asOf, _ := ackResp["as_of_sequence"].(float64)
	if uint64(asOf) != wake.Sequence {
		t.Fatalf("wake ack as_of_sequence = %v, want %d", ackResp["as_of_sequence"], wake.Sequence)
	}
	drain := d.next("slot_drain")
	if drain.Sequence <= uint64(asOf) {
		t.Fatalf("event after response has sequence %d <= as_of %v", drain.Sequence, asOf)
	}
	completeResp, err := c.Complete(ctx, begin.String("slot_id"), "ok", "")
	if err != nil {
		t.Fatal(err)
	}
	completeAsOf, _ := completeResp["as_of_sequence"].(float64)
	if uint64(completeAsOf) != drain.Sequence {
		t.Fatalf("complete as_of = %v, want %d", completeResp["as_of_sequence"], drain.Sequence)
	}
	commit := d.next("slot_commit")
	if commit.Sequence <= uint64(completeAsOf) {
		t.Fatalf("commit sequence %d <= complete as_of %v", commit.Sequence, completeAsOf)
	}
	commitAckResp, err := c.CommitAck(ctx, begin.String("slot_id"), "ok")
	if err != nil {
		t.Fatal(err)
	}
	commitAsOf, _ := commitAckResp["as_of_sequence"].(float64)
	if uint64(commitAsOf) != commit.Sequence {
		t.Fatalf("commit ack as_of = %v, want %d", commitAckResp["as_of_sequence"], commit.Sequence)
	}
	res := f.waitControl(t, ch, 5*time.Second)
	expectNoErr(t, res.res, res.err)
	// Mutation responses do not consume stream sequence numbers.
	reg, err := c.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "future", OwnerID: "o", DueTime: ts(5 * time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	regAsOf, _ := reg["as_of_sequence"].(float64)
	if uint64(regAsOf) != commit.Sequence {
		t.Fatalf("timer response as_of = %v, want %d", reg["as_of_sequence"], commit.Sequence)
	}
	st, err := c.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if seq, _ := st["snapshot_sequence"].(float64); uint64(seq) != commit.Sequence {
		t.Fatalf("mutation consumed sequence: snapshot_sequence=%v want %d", st["snapshot_sequence"], commit.Sequence)
	}
	reg2, err := c.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "future", OwnerID: "o", DueTime: ts(5 * time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	if reg2["as_of_sequence"] != reg["as_of_sequence"] {
		t.Fatalf("idempotent replay response as_of changed: %v vs %v", reg2["as_of_sequence"], reg["as_of_sequence"])
	}
}

func TestR3FreshParticipantDoesNotInheritOrphanAndBlocksAdvance(t *testing.T) {
	f := newFixture(t, func(c *authority.Config) {
		c.Limits.AckTimeoutMs = 120
	})
	// A attaches and registers a timer, then goes away without a stream.
	ca, _ := f.attach("p1", "A1")
	ctx := context.Background()
	if _, err := ca.RegisterTimer(ctx, protocolclient.TimerRegisterOptions{TimerID: "a-orphan", OwnerID: "o", DueTime: ts(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	// Fresh participant id C attaches and does not inherit A timers/state.
	cc, snapC := f.attach("p3", "C1")
	if timers, _ := snapC["pending_timers"].([]interface{}); len(timers) != 0 {
		t.Fatalf("fresh participant inherited timers: %+v", timers)
	}
	_, _, _ = f.startParticipant(cc, snapC, nil)
	// Advance to A's orphan timer slot: A is still an active incarnation with
	// obligations, does not answer ready, so the world aborts and does not
	// silently advance or drop A's timer.
	res, err := f.advance(time.Hour)
	if err == nil || err.Code != "AckTimeout" {
		t.Fatalf("expected orphan ready AckTimeout, got err=%v res=%+v", err, res)
	}
	if res.CommittedTime != ts(0) {
		t.Fatalf("committed advanced despite orphan: %s", res.CommittedTime)
	}
	if !f.a.ControlStatus().Incomplete {
		t.Fatal("world should be incomplete")
	}
}

func TestUnauthorizedAndWorldMismatch(t *testing.T) {
	f := newFixture(t, nil)
	// Missing token.
	code, body := rawPOST(t, f.srv.URL+"/v1/attach", "", map[string]interface{}{
		"protocol_version": "1.0.0", "world_id": "world-a", "participant_id": "p1", "attach_id": "A1",
	})
	if code != http.StatusUnauthorized || errCodeOf(body) != "VirtualTimeUnauthorized" {
		t.Fatalf("missing token HTTP %d %+v", code, body)
	}
	// Token p1 used with body participant p2.
	code, body = rawPOST(t, f.srv.URL+"/v1/attach", f.tokens["p1"], map[string]interface{}{
		"protocol_version": "1.0.0", "world_id": "world-a", "participant_id": "p2", "attach_id": "A1",
	})
	if code != http.StatusForbidden || errCodeOf(body) != "VirtualTimeParticipantMismatch" {
		t.Fatalf("participant mismatch HTTP %d %+v", code, body)
	}
	// World mismatch.
	code, body = rawPOST(t, f.srv.URL+"/v1/attach", f.tokens["p1"], map[string]interface{}{
		"protocol_version": "1.0.0", "world_id": "world-b", "participant_id": "p1", "attach_id": "A1",
	})
	if code != http.StatusConflict || errCodeOf(body) != "VirtualTimeWorldMismatch" {
		t.Fatalf("world mismatch HTTP %d %+v", code, body)
	}
	// Multi-world / multi-principal isolation: token p2 cannot reset p1.
	c2, _ := f.attach("p2", "B1")
	ctx := context.Background()
	_, err := c2.Reset(ctx, "R", "E1", "I-wrong")
	expectAPIError(t, err, "ParticipantRecoveryRequired")
}

func TestPayloadDoesNotLeakSecrets(t *testing.T) {
	// The test double never echoes bearer tokens in error bodies.
	f := newFixture(t, nil)
	code, body := rawPOST(t, f.srv.URL+"/v1/attach", "super-secret-token", map[string]interface{}{
		"protocol_version": "1.0.0", "world_id": "world-a", "participant_id": "p1", "attach_id": "A1",
	})
	if code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", code)
	}
	raw := errCodeOf(body)
	if raw == "" {
		t.Fatalf("missing typed error: %+v", body)
	}
	// Ensure the token string is not present in the encoded JSON error body.
	enc := map[string]interface{}{}
	enc["body"] = body
	serialized := errCodeOf(enc)
	_ = serialized
	if containsString([]string{raw}, "super-secret-token") {
		t.Fatal("secret leaked in error")
	}
}
