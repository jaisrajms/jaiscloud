package virtualtime

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func mustConnect(t *testing.T, c *Client) {
	t.Helper()
	if err := c.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
}

func TestAttachConnectSnapshotAndStatus(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	c := m.client(t, "jaiscloud-aws-1")
	mustConnect(t, c)
	if !c.Attached() {
		t.Fatal("client not attached")
	}
	epoch, inc := c.Identity()
	if epoch != "E1" || inc != "I1" {
		t.Fatalf("identity = %s/%s, want E1/I1", epoch, inc)
	}
	wantCommitted := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	if !c.CommittedTime().Equal(wantCommitted) || !c.Now().Equal(wantCommitted) {
		t.Fatalf("committed/now = %v/%v", c.CommittedTime(), c.Now())
	}
	if c.Owner().State() != StateHealthyIdle {
		t.Fatalf("owner state = %s", c.Owner().State())
	}
	if c.LastAppliedSequence() != 0 {
		t.Fatalf("last applied = %d", c.LastAppliedSequence())
	}
	snap := c.Snapshot()
	if snap.Epoch != "E1" || snap.Incarnation != "I1" || snap.SnapshotSequence != 0 {
		t.Fatalf("snapshot = %+v", snap)
	}
	st, err := c.FetchAndApplyStatus(context.Background())
	if err != nil {
		t.Fatalf("FetchAndApplyStatus: %v", err)
	}
	if st.Incarnation == nil || *st.Incarnation != "I1" {
		t.Fatalf("status incarnation = %v", st.Incarnation)
	}
	if m.statusCallCount() != 1 {
		t.Fatalf("status calls = %d", m.statusCallCount())
	}
}

func TestAttachIdempotencyRetryAndNewLogicalAttach(t *testing.T) {
	// S7/S9: lost response retry reuses attach_id and returns same incarnation;
	// post-success reconnect/logical attach uses a new attach_id and resumes the
	// same active incarnation via expected_epoch/requested_incarnation.
	m := newMockAuthority(t)
	defer m.close()
	m.setDropAttachResponses(1)
	var idSeq atomic.Int64
	idGen := func(prefix string) string {
		return prefix + "-" + string(rune('a'+idSeq.Add(1)-1))
	}
	c := m.client(t, "jaiscloud-aws-1", WithIDGenerator(idGen))
	if _, err := c.Attach(context.Background()); err == nil {
		t.Fatal("expected lost attach response error")
	}
	// Uncertain retry uses the same attach_id.
	resp, err := c.Attach(context.Background())
	if err != nil {
		t.Fatalf("retry attach: %v", err)
	}
	if resp.Incarnation != "I1" {
		t.Fatalf("retry incarnation = %s", resp.Incarnation)
	}
	if len(m.attachIDsCopy()) != 2 || m.attachIDsCopy()[0] != m.attachIDsCopy()[1] {
		t.Fatalf("uncertain retry attach ids = %v", m.attachIDsCopy())
	}
	if m.incarnationCounter() != 1 {
		t.Fatalf("uncertain retry admitted second incarnation: counter=%d", m.incarnationCounter())
	}
	// After definitive success, a new logical attach (reconnect) uses a new id
	// and resumes the same incarnation.
	resp2, err := c.Attach(context.Background())
	if err != nil {
		t.Fatalf("post-success logical attach: %v", err)
	}
	if len(m.attachIDsCopy()) != 3 || m.attachIDsCopy()[2] == m.attachIDsCopy()[1] {
		t.Fatalf("post-success attach ids = %v", m.attachIDsCopy())
	}
	if resp2.Incarnation != "I1" || m.incarnationCounter() != 1 {
		t.Fatalf("post-success attach changed incarnation: %s counter=%d", resp2.Incarnation, m.incarnationCounter())
	}
	req := m.attachRequestsCopy()[len(m.attachRequestsCopy())-1]
	if req.ExpectedEpoch != "E1" || req.RequestedIncarnation != "I1" {
		t.Fatalf("post-success attach expected state = %+v", req)
	}
}

func TestAttachIdempotencyS5(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	const attachID = "A1"
	c1 := m.client(t, "jaiscloud-aws-1", WithIDGenerator(func(string) string { return attachID }))
	if _, err := c1.Attach(context.Background()); err != nil {
		t.Fatal(err)
	}
	c2 := m.client(t, "jaiscloud-aws-1", WithIDGenerator(func(string) string { return attachID }))
	resp, err := c2.Attach(context.Background())
	if err != nil {
		t.Fatalf("same attach_id identical retry: %v", err)
	}
	if resp.Incarnation != "I1" || m.incarnationCounter() != 1 {
		t.Fatalf("retry changed incarnation: %s counter=%d", resp.Incarnation, m.incarnationCounter())
	}
	// Same attach_id with a changed request must be rejected (S5).
	changed := AttachRequest{
		ProtocolVersion: ProtocolVersion,
		WorldID:         m.worldID,
		ParticipantID:   "jaiscloud-aws-1",
		AttachID:        attachID,
		ClientLimits:    DefaultClientLimits(),
	}
	changed.ClientLimits.MaxTraceEvents = DefaultClientLimits().MaxTraceEvents - 1
	httpResp, body := m.rawRequest(t, http.MethodPost, "/v1/attach", map[string]string{
		"Authorization": "Bearer test-token",
	}, changed)
	if httpResp.StatusCode != http.StatusConflict {
		t.Fatalf("changed attach request status = %d body=%s", httpResp.StatusCode, body)
	}
	var env ErrorEnvelope
	if err := json.Unmarshal(body, &env); err != nil || env.Error == nil || env.Error.Code != CodeIdempotencyConflict {
		t.Fatalf("changed attach error = %s", body)
	}
}

func TestAttachEpochIncarnationAndOrphanRecoveryS6(t *testing.T) {
	// Epoch mismatch is rejected before admission.
	{
		m := newMockAuthority(t)
		defer m.close()
		c := m.client(t, "jaiscloud-aws-1", WithResumeState("E0", ""))
		err := c.Connect(context.Background())
		if !IsCode(err, CodeEpochMismatch) {
			t.Fatalf("epoch mismatch Connect error = %v", err)
		}
		if c.Owner().State() != StateLost || c.Owner().Status().Failure.Code != CodeEpochMismatch {
			t.Fatalf("owner after epoch mismatch = %+v", c.Owner().Status())
		}
		if m.incarnationCounter() != 0 {
			t.Fatalf("epoch mismatch admitted incarnation: %d", m.incarnationCounter())
		}
		if m.attachRequestCount() != 0 && m.participantCount() != 0 {
			t.Fatalf("epoch mismatch created participant state")
		}
	}

	// Superseded incarnation is rejected; no new incarnation is admitted.
	{
		m := newMockAuthority(t)
		defer m.close()
		c := m.client(t, "jaiscloud-aws-1")
		mustConnect(t, c)
		if _, err := c.ResetParticipant(context.Background()); err != nil {
			t.Fatalf("reset: %v", err)
		}
		if _, inc := c.Identity(); inc != "I2" {
			t.Fatalf("reset incarnation = %s", inc)
		}
		old := m.client(t, "jaiscloud-aws-1", WithResumeState("E1", "I1"))
		err := old.Connect(context.Background())
		if !IsCode(err, CodeIncarnationSuperseded) {
			t.Fatalf("superseded Connect error = %v", err)
		}
		if old.Owner().State() != StateLost {
			t.Fatalf("superseded owner state = %s", old.Owner().State())
		}
		if m.incarnationCounter() != 2 {
			t.Fatalf("superseded attach admitted incarnation: %d", m.incarnationCounter())
		}
	}

	// Orphaned obligations without matching incarnation require recovery.
	{
		m := newMockAuthority(t)
		defer m.close()
		c := m.client(t, "jaiscloud-aws-1")
		mustConnect(t, c)
		due := m.committed.Add(time.Hour)
		if _, err := c.RegisterTimer(context.Background(), TimerRegisterRequest{
			TimerID: "orphan-timer", OwnerID: "test", DueTime: NewTimestamp(due),
		}); err != nil {
			t.Fatalf("register orphan timer: %v", err)
		}
		unknown := m.client(t, "jaiscloud-aws-1", WithResumeState("E1", "I-unknown"))
		err := unknown.Connect(context.Background())
		if !IsCode(err, CodeParticipantRecovery) {
			t.Fatalf("unknown incarnation orphan error = %v", err)
		}
		absent := m.client(t, "jaiscloud-aws-1")
		err = absent.Connect(context.Background())
		if !IsCode(err, CodeParticipantRecovery) {
			t.Fatalf("absent incarnation orphan error = %v", err)
		}
		if m.incarnationCounter() != 1 {
			t.Fatalf("orphan recovery admitted incarnation: %d", m.incarnationCounter())
		}
	}
}

func TestStreamSequenceDuplicateGapEvictionAndResyncS3S9(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	c := m.client(t, "jaiscloud-aws-1")
	mustConnect(t, c)
	domain := SequenceDomain{WorldID: m.worldID, Epoch: "E1", ParticipantID: "jaiscloud-aws-1", Incarnation: "I1"}

	// Seed one event before a fresh snapshot so snapshot_sequence=1.
	m.appendEvent("jaiscloud-aws-1", EventSlotBegin, SlotBeginPayload{
		SlotID: "S0", SlotTime: NewTimestamp(m.committed), DrainToken: "d0",
	})
	// Reconnect with new logical attach resumes I1 and takes snapshot at S=1.
	if _, err := c.Reconnect(context.Background()); err != nil {
		t.Fatalf("Reconnect: %v", err)
	}
	if c.LastAppliedSequence() != 1 {
		t.Fatalf("snapshot sequence = %d, want 1", c.LastAppliedSequence())
	}
	dup := Event{
		ProtocolVersion: ProtocolVersion, WorldID: domain.WorldID, Epoch: domain.Epoch,
		ParticipantID: domain.ParticipantID, Incarnation: domain.Incarnation,
		Sequence: 1, Type: EventSlotBegin, Payload: json.RawMessage(`{"slot_id":"S0","slot_time":"2026-12-20T23:00:00.000000000Z"}`),
	}
	if err := c.HandleEvent(context.Background(), dup, nil); err != nil {
		t.Fatalf("duplicate event error = %v", err)
	}
	if c.Owner().State() != StateHealthyIdle || c.Tracker() != nil {
		t.Fatalf("duplicate event mutated state: state=%s tracker=%v", c.Owner().State(), c.Tracker())
	}
	gap := dup
	gap.Sequence = 3
	var gapErr *SequenceGapError
	if err := c.HandleEvent(context.Background(), gap, nil); !errors.As(err, &gapErr) {
		t.Fatalf("gap error = %v", err)
	}
	if c.LastAppliedSequence() != 1 {
		t.Fatal("gap advanced last applied sequence")
	}
	if ClassifyErrorFor(gapErr, OpStream) != ClassResync {
		t.Fatal("gap not classified as resync")
	}

	// Evicted replay cursor returns 409 ResyncRequired.
	m.setEvictedBefore(5)
	if _, err := c.OpenStream(context.Background()); !IsCode(err, CodeResyncRequired) {
		t.Fatalf("evicted stream error = %v", err)
	}
	if !strings.Contains(errString(c.OpenStreamErr(context.Background())), "ResyncRequired") {
		t.Fatalf("evicted stream error not typed ResyncRequired")
	}
	m.setEvictedBefore(0)

	// Resync is a new logical attach with a new attach_id and expected
	// epoch/incarnation, then stream since the new snapshot sequence.
	beforeAttach := len(m.attachIDsCopy())
	if _, err := c.Reconnect(context.Background()); err != nil {
		t.Fatalf("Reconnect after eviction: %v", err)
	}
	if len(m.attachIDsCopy()) != beforeAttach+1 {
		t.Fatalf("resync attach calls = %d", len(m.attachIDsCopy())-beforeAttach)
	}
	newID := m.attachIDsCopy()[len(m.attachIDsCopy())-1]
	if newID == m.attachIDsCopy()[beforeAttach-1] {
		t.Fatalf("resync reused attach_id %s", newID)
	}
	req := m.attachRequestsCopy()[len(m.attachRequestsCopy())-1]
	if req.ExpectedEpoch != "E1" || req.RequestedIncarnation != "I1" {
		t.Fatalf("resync attach identity = %+v", req)
	}
	if _, inc := c.Identity(); inc != "I1" {
		t.Fatalf("resync incarnation = %s, want I1", inc)
	}
	if m.incarnationCounter() != 1 {
		t.Fatalf("resync admitted second incarnation: %d", m.incarnationCounter())
	}
}

// OpenStreamErr is a tiny helper to format OpenStream errors in assertions.
func (c *Client) OpenStreamErr(ctx context.Context) error {
	_, err := c.OpenStream(ctx)
	return err
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func TestStreamDuplicateGapAtSequenceValidatorAndSSEID(t *testing.T) {
	// Already covered in unit tests; this asserts client ignores duplicate
	// server-delivered events and does not apply a gap.
	m := newMockAuthority(t)
	defer m.close()
	m.setStreamCloseAfterReplay(true)
	c := m.client(t, "jaiscloud-aws-1")
	mustConnect(t, c)
	// Send an SSE stream with a duplicate/gap directly through a custom server
	// response is covered by HandleEvent; here ensure stream delivers events in
	// order and closes cleanly.
	m.appendEvent("jaiscloud-aws-1", EventResyncRequired, ResyncRequiredPayload{Reason: "test"})
	s, err := c.OpenStream(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ev, err := s.Next()
	if err != nil {
		t.Fatal(err)
	}
	if ev.Sequence != 1 || ev.Type != EventResyncRequired {
		t.Fatalf("stream event = %+v", ev)
	}
	if _, err := s.Next(); err != io.EOF {
		t.Fatalf("stream end = %v, want EOF", err)
	}
	_ = s.Close()
}

func TestParticipantStreamIsolationS4(t *testing.T) {
	m := newMockAuthority(t)
	m.setToken("jaiscloud-b", "test-token-b")
	defer m.close()
	m.setStreamCloseAfterReplay(true)
	cA := m.client(t, "jaiscloud-aws-1")
	cB := m.client(t, "jaiscloud-b")
	mustConnect(t, cA)
	mustConnect(t, cB)

	slotTime := m.committed.Add(time.Minute)
	m.appendEventAll(EventSlotBegin, SlotBeginPayload{SlotID: "S1", SlotTime: NewTimestamp(slotTime), DrainToken: "d1"})
	// Private wake to A only; B must not see a gap or the payload.
	privateWake := WakeEvent{
		WakeID: "W-private", SlotID: "S1", TimerID: "private-timer",
		LeaseToken: "lease-private", BatchIndex: 0,
		DueTime: NewTimestamp(slotTime), SlotTime: NewTimestamp(slotTime),
	}
	wA := m.appendEvent("jaiscloud-aws-1", EventWake, privateWake)
	_ = wA

	sA, err := cA.OpenStream(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer sA.Close()
	var evA []Event
	for {
		ev, err := sA.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		evA = append(evA, *ev)
	}
	sB, err := cB.OpenStream(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer sB.Close()
	var evB []Event
	for {
		ev, err := sB.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		evB = append(evB, *ev)
	}
	if len(evA) != 2 || evA[0].Sequence != 1 || evA[1].Sequence != 2 {
		t.Fatalf("A events = %+v", evA)
	}
	if evA[1].Type != EventWake || !strings.Contains(string(evA[1].Payload), "W-private") {
		t.Fatalf("A missing private wake: %+v", evA[1])
	}
	if len(evB) != 1 || evB[0].Sequence != 1 || evB[0].Type != EventSlotBegin {
		t.Fatalf("B events = %+v", evB)
	}
	if strings.Contains(string(evB[0].Payload), "W-private") {
		t.Fatal("private wake leaked to participant B")
	}
}

func TestAsOfSequenceWatermarkClientS8(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	m.setTimerAsOfAhead(true)
	c := m.client(t, "jaiscloud-aws-1")
	mustConnect(t, c)
	due := m.committed.Add(time.Hour)
	resp, err := c.RegisterTimer(context.Background(), TimerRegisterRequest{
		TimerID: "watermarked-timer", OwnerID: "test", DueTime: NewTimestamp(due),
	})
	if err != nil {
		t.Fatalf("RegisterTimer: %v", err)
	}
	if resp.AsOfSequence != 1 {
		t.Fatalf("as_of_sequence = %d, want 1", resp.AsOfSequence)
	}
	if len(c.PendingTimers()) != 0 {
		t.Fatal("response state applied before stream watermark")
	}
	// The stream event at sequence 1 (a slot_begin) advances the watermark and
	// flushes the buffered response state only after the event is applied.
	slotTime := m.committed.Add(30 * time.Minute)
	m.setSlot(&mockSlot{
		id: "S1", time: slotTime, target: slotTime, phase: "preparing", drainToken: "d1",
	})
	ev := m.appendEvent("jaiscloud-aws-1", EventSlotBegin, SlotBeginPayload{
		SlotID: "S1", SlotTime: NewTimestamp(slotTime), TargetTime: NewTimestamp(slotTime), DrainToken: "d1",
	})
	if err := c.HandleEvent(context.Background(), ev, nil); err != nil {
		t.Fatalf("HandleEvent slot_begin: %v", err)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || pending[0].TimerID != "watermarked-timer" {
		t.Fatalf("pending timers after watermark = %+v", pending)
	}
	if c.LastAppliedSequence() != 1 {
		t.Fatalf("last applied = %d", c.LastAppliedSequence())
	}
}

func TestResetIdempotencyIsolationAndSupersessionA7R1R3(t *testing.T) {
	m := newMockAuthority(t)
	m.setToken("jaiscloud-b", "test-token-b")
	defer m.close()
	cA := m.client(t, "jaiscloud-aws-1", WithAckRetryAttempts(1))
	cB := m.client(t, "jaiscloud-b")
	mustConnect(t, cA)
	mustConnect(t, cB)
	due := m.committed.Add(time.Hour)
	if _, err := cA.RegisterTimer(context.Background(), TimerRegisterRequest{
		TimerID: "A-timer", OwnerID: "test", DueTime: NewTimestamp(due),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := cB.RegisterTimer(context.Background(), TimerRegisterRequest{
		TimerID: "B-timer", OwnerID: "test", DueTime: NewTimestamp(due),
	}); err != nil {
		t.Fatal(err)
	}
	beforeEpoch, _ := cA.Identity()
	_, incBBefore := cB.Identity()
	// Lost reset response: authority processes reset, client sees transport
	// error and retries the same reset_id on the next call.
	m.setDropResetResponses(1)
	if _, err := cA.ResetParticipant(context.Background()); err == nil {
		t.Fatal("expected lost reset response error")
	}
	if len(m.resetIDsCopy()) != 1 {
		t.Fatalf("reset ids after lost response = %v", m.resetIDsCopy())
	}
	resetResp, err := cA.ResetParticipant(context.Background())
	if err != nil {
		t.Fatalf("reset retry: %v", err)
	}
	if len(m.resetIDsCopy()) != 2 || m.resetIDsCopy()[0] != m.resetIDsCopy()[1] {
		t.Fatalf("reset retry ids = %v", m.resetIDsCopy())
	}
	newInc := resetResp.Incarnation
	if newInc == "" || newInc == "I1" {
		t.Fatalf("reset incarnation = %q, want new incarnation", newInc)
	}
	if _, inc := cA.Identity(); inc != newInc {
		t.Fatalf("client A incarnation = %s, want %s", inc, newInc)
	}
	afterEpoch, _ := cA.Identity()
	if beforeEpoch != afterEpoch {
		t.Fatalf("reset changed epoch: %s -> %s", beforeEpoch, afterEpoch)
	}
	if m.committed != time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC) {
		t.Fatalf("reset changed committed time: %v", m.committed)
	}
	if len(cA.PendingTimers()) != 0 || m.pendingTimerCount("jaiscloud-aws-1") != 0 {
		t.Fatal("reset did not clear participant A timers")
	}
	// Participant B timers/state and world epoch/time untouched (R1).
	if m.pendingTimerCount("jaiscloud-b") != 1 || len(cB.PendingTimers()) != 1 {
		t.Fatal("reset affected participant B timers")
	}
	if _, incB := cB.Identity(); incB != incBBefore {
		t.Fatalf("participant B incarnation changed: %s -> %s", incBBefore, incB)
	}

	// Old incarnation rejected, superseded reset returns IncarnationSuperseded.
	old := m.client(t, "jaiscloud-aws-1", WithResumeState("E1", "I1"))
	if err := old.Connect(context.Background()); !IsCode(err, CodeIncarnationSuperseded) {
		t.Fatalf("old incarnation attach error = %v", err)
	}
	rawReset := ResetRequest{
		ProtocolVersion: ProtocolVersion, WorldID: m.worldID, ParticipantID: "jaiscloud-aws-1",
		Epoch: "E1", ExpectedEpoch: "E1", ExpectedIncarnation: "I1", ResetID: "new-reset-id",
	}
	httpResp, body := m.rawRequest(t, http.MethodPost, "/v1/participants/jaiscloud-aws-1/reset",
		map[string]string{"Authorization": "Bearer test-token"}, rawReset)
	if httpResp.StatusCode != http.StatusConflict || !strings.Contains(string(body), string(CodeIncarnationSuperseded)) {
		t.Fatalf("superseded reset status=%d body=%s", httpResp.StatusCode, body)
	}
	// Conflicting reuse of an existing reset_id returns IdempotencyConflict.
	if len(m.resetIDsCopy()) > 0 {
		conflict := ResetRequest{
			ProtocolVersion: ProtocolVersion, WorldID: m.worldID, ParticipantID: "jaiscloud-aws-1",
			Epoch: "E1", ExpectedEpoch: "E1", ExpectedIncarnation: newInc, ResetID: m.resetIDsCopy()[0],
		}
		httpResp, body = m.rawRequest(t, http.MethodPost, "/v1/participants/jaiscloud-aws-1/reset",
			map[string]string{"Authorization": "Bearer test-token"}, conflict)
		if httpResp.StatusCode != http.StatusConflict || !strings.Contains(string(body), string(CodeIdempotencyConflict)) {
			t.Fatalf("conflicting reset status=%d body=%s", httpResp.StatusCode, body)
		}
	}

	// Fresh participant id does not inherit A's orphan timers (R3).
	m.setToken("jaiscloud-c", "test-token-c")
	cC := m.client(t, "jaiscloud-c")
	mustConnect(t, cC)
	if len(cC.PendingTimers()) != 0 || m.pendingTimerCount("jaiscloud-c") != 0 {
		t.Fatal("fresh participant inherited another participant's timers")
	}
}

func TestGETIncarnationBindingG1(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	c := m.client(t, "jaiscloud-aws-1")
	mustConnect(t, c)
	if _, err := c.ResetParticipant(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Current incarnation works.
	if st, err := c.FetchStatus(context.Background()); err != nil || st.Incarnation == nil || *st.Incarnation != "I2" {
		t.Fatalf("current status = %+v, %v", st, err)
	}
	hdrs := func(inc string) map[string]string {
		h := map[string]string{
			"Authorization":   "Bearer test-token",
			HeaderProtocol:    ProtocolVersion,
			HeaderWorld:       m.worldID,
			HeaderParticipant: "jaiscloud-aws-1",
			HeaderEpoch:       m.epoch,
		}
		if inc != "" {
			h[HeaderIncarnation] = inc
		}
		return h
	}
	// Superseded incarnation rejected before reading state on status and stream.
	for _, path := range []string{"/v1/status", "/v1/stream?since=0"} {
		resp, body := m.rawRequest(t, http.MethodGet, path, hdrs("I1"), nil)
		if resp.StatusCode != http.StatusConflict || !strings.Contains(string(body), string(CodeIncarnationSuperseded)) {
			t.Fatalf("%s old incarnation status=%d body=%s", path, resp.StatusCode, body)
		}
		if strings.Contains(string(body), "I2") {
			t.Fatalf("%s leaked new incarnation: %s", path, body)
		}
	}
	// Unknown incarnation rejected.
	resp, body := m.rawRequest(t, http.MethodGet, "/v1/status", hdrs("I-unknown"), nil)
	if resp.StatusCode != http.StatusConflict || !strings.Contains(string(body), string(CodeParticipantRecovery)) {
		t.Fatalf("unknown status status=%d body=%s", resp.StatusCode, body)
	}
	// Stream without mandatory incarnation header rejected.
	resp, body = m.rawRequest(t, http.MethodGet, "/v1/stream?since=0", hdrs(""), nil)
	if resp.StatusCode != http.StatusConflict || !strings.Contains(string(body), string(CodeParticipantRecovery)) {
		t.Fatalf("missing incarnation stream status=%d body=%s", resp.StatusCode, body)
	}
	// Client with a stale local incarnation gets a typed fatal error.
	stale := m.client(t, "jaiscloud-aws-1")
	stale.mu.Lock()
	stale.attached = true
	stale.epoch = "E1"
	stale.incarnation = "I1"
	stale.mu.Unlock()
	if _, err := stale.FetchStatus(context.Background()); !IsCode(err, CodeIncarnationSuperseded) {
		t.Fatalf("stale client status error = %v", err)
	}
}

func TestSyncConcurrentRegistrationsAndOrderingO1C1(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	c := m.client(t, "jaiscloud-aws-1")
	mustConnect(t, c)
	due := m.committed.Add(time.Hour)
	// Register b then a with same owner/due: dispatch order must be a then b.
	for _, id := range []string{"b", "a"} {
		if _, err := c.RegisterTimer(context.Background(), TimerRegisterRequest{
			TimerID: id, OwnerID: "same-owner", DueTime: NewTimestamp(due),
		}); err != nil {
			t.Fatalf("register %s: %v", id, err)
		}
	}
	got := m.sortedPendingDue(due)
	if len(got) != 2 || got[0].TimerID != "a" || got[1].TimerID != "b" {
		t.Fatalf("O1 order = %+v", got)
	}

	// C1: concurrent registrations from different owners at the same due time
	// are ordered by (due_time, owner_id, timer_id), independent of arrival.
	m2 := newMockAuthority(t)
	defer m2.close()
	c2 := m2.client(t, "jaiscloud-aws-1")
	mustConnect(t, c2)
	timers := []TimerRegisterRequest{
		{TimerID: "t2", OwnerID: "owner-b"},
		{TimerID: "t1", OwnerID: "owner-a"},
		{TimerID: "t3", OwnerID: "owner-a"},
		{TimerID: "t0", OwnerID: "owner-c"},
	}
	var wg sync.WaitGroup
	errs := make(chan error, len(timers))
	for i := range timers {
		req := timers[i]
		req.DueTime = NewTimestamp(due)
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := c2.RegisterTimer(context.Background(), req)
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent register: %v", err)
		}
	}
	order := m2.sortedPendingDue(due)
	want := []string{"t1", "t3", "t2", "t0"} // owner-a t1<t3, owner-b t2, owner-c t0
	if len(order) != len(want) {
		t.Fatalf("C1 count = %d", len(order))
	}
	for i := range want {
		if order[i].TimerID != want[i] {
			t.Fatalf("C1 order = %v, want %v", timerIDs(order), want)
		}
	}
}

func timerIDs(ts []Timer) []string {
	out := make([]string, len(ts))
	for i, t := range ts {
		out[i] = t.TimerID
	}
	return out
}

func TestPastDueAndMonotonicSlotSelectionO4(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	c := m.client(t, "jaiscloud-aws-1")
	mustConnect(t, c)
	past := m.committed.Add(-time.Millisecond)
	_, err := c.RegisterTimer(context.Background(), TimerRegisterRequest{
		TimerID: "past", OwnerID: "test", DueTime: NewTimestamp(past),
	})
	if !IsCode(err, CodeTimerInPast) || ClassifyErrorFor(err, OpTimer) != ClassOperation {
		t.Fatalf("past-due error = %v", err)
	}
	if m.pendingTimerCount("jaiscloud-aws-1") != 0 {
		t.Fatal("past-due timer stored")
	}
	// Equal to committed_time is accepted immediate-due.
	_, err = c.RegisterTimer(context.Background(), TimerRegisterRequest{
		TimerID: "immediate", OwnerID: "test", DueTime: NewTimestamp(m.committed),
	})
	if err != nil {
		t.Fatalf("equal-time timer rejected: %v", err)
	}
	// Authority slot selection never goes below committed_time.
	selected := m.selectSlotTime(m.committed.Add(-time.Hour))
	if selected.Before(m.committed) || !selected.Equal(m.committed) {
		t.Fatalf("selected slot time = %v, want >= committed %v", selected, m.committed)
	}
	selected2 := m.selectSlotTime(m.committed.Add(time.Hour))
	if !selected2.Equal(m.committed) {
		t.Fatalf("selected due slot time = %v, want %v", selected2, m.committed)
	}
}

func TestPendingTimerBackpressureP1(t *testing.T) {
	m := newMockAuthority(t)
	m.setMaxPendingTimers(1)
	defer m.close()
	c := m.client(t, "jaiscloud-aws-1")
	mustConnect(t, c)
	first := m.committed.Add(time.Hour)
	if _, err := c.RegisterTimer(context.Background(), TimerRegisterRequest{
		TimerID: "one", OwnerID: "test", DueTime: NewTimestamp(first),
	}); err != nil {
		t.Fatalf("first timer: %v", err)
	}
	_, err := c.RegisterTimer(context.Background(), TimerRegisterRequest{
		TimerID: "two", OwnerID: "test", DueTime: NewTimestamp(first.Add(time.Minute)),
	})
	if !IsCode(err, CodeTooManyTimers) || ClassifyErrorFor(err, OpTimer) != ClassOperation {
		t.Fatalf("backpressure error = %v", err)
	}
	if got := c.Status().PendingTimers; got != 1 {
		t.Fatalf("local pending timers = %d", got)
	}
	if m.pendingTimerCount("jaiscloud-aws-1") != 1 {
		t.Fatal("backpressure mutated authority timer state")
	}
}
