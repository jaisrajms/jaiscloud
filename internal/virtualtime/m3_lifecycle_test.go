package virtualtime

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestExportMetadataSecretFreeAndPreflightImport(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	c := m.client(t, testParticipant)
	mustConnect(t, c)
	due1 := m.committed.Add(time.Hour)
	due2 := m.committed.Add(2 * time.Hour)
	if _, err := c.RegisterTimer(context.Background(), TimerRegisterRequest{
		TimerID: "manifest-b", OwnerID: "owner", Kind: "k",
		DueTime: NewTimestamp(due1), Payload: json.RawMessage(`{"v":1}`),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.RegisterTimer(context.Background(), TimerRegisterRequest{
		TimerID: "manifest-a", OwnerID: "owner", DueTime: NewTimestamp(due2),
	}); err != nil {
		t.Fatal(err)
	}

	meta, err := c.ExportMetadata()
	if err != nil {
		t.Fatalf("ExportMetadata: %v", err)
	}
	if meta.Schema != MetadataSchema || meta.ProtocolVersion != ProtocolVersion {
		t.Fatalf("metadata schema/protocol = %s/%s", meta.Schema, meta.ProtocolVersion)
	}
	if meta.WorldID != m.worldID || meta.ParticipantID != testParticipant || meta.Epoch != "E1" || meta.Incarnation != "I1" {
		t.Fatalf("metadata identity = %+v", meta)
	}
	if !meta.CommittedTime.Time.Equal(m.committed) || len(meta.Timers) != 2 {
		t.Fatalf("metadata committed/timers = %v/%+v", meta.CommittedTime, meta.Timers)
	}
	if meta.Timers[0].TimerID != "manifest-a" || meta.Timers[1].TimerID != "manifest-b" {
		t.Fatalf("metadata timers not sorted: %+v", meta.Timers)
	}
	if meta.Timers[1].Payload == nil || string(meta.Timers[1].Payload) != `{"v":1}` {
		t.Fatalf("manifest payload lost: %+v", meta.Timers[1])
	}

	raw, _ := json.Marshal(meta)
	secret := c.cfg.Token
	if secret != "" && strings.Contains(string(raw), secret) {
		t.Fatal("exported metadata leaked auth token")
	}
	for _, forbidden := range []string{"test-token", "Authorization", "TokenFile", "ClientKeyFile"} {
		if strings.Contains(string(raw), forbidden) {
			t.Fatalf("exported metadata contains forbidden secret field %q: %s", forbidden, raw)
		}
	}

	// Deep-copy isolation: mutating returned metadata does not mutate client state.
	meta.Timers[1].Payload[2] = 'X'
	if got := c.PendingTimers(); len(got) != 2 || string(got[1].Payload) != `{"v":1}` {
		t.Fatalf("metadata export aliased local timer payload: %+v", got)
	}

	// Attached preflight succeeds and validates timer due consistency.
	pre, err := c.PreflightImport(context.Background(), meta)
	if err != nil {
		t.Fatalf("PreflightImport attached: %v", err)
	}
	if pre.TimerCount != 2 || !pre.AuthoritativeTime.Time.Equal(m.committed) {
		t.Fatalf("preflight result = %+v", pre)
	}

	badPast := meta.clone()
	badPast.Timers[0].DueTime = NewTimestamp(m.committed.Add(-time.Second))
	if _, err := c.PreflightImport(context.Background(), badPast); !IsCode(err, CodeTimerInPast) {
		t.Fatalf("past-timer preflight = %v, want TimerInPast", err)
	}
	badWorld := meta.clone()
	badWorld.WorldID = "world-other"
	if err := c.ValidateMetadata(badWorld); !IsCode(err, CodeWorldMismatch) {
		t.Fatalf("world mismatch validation = %v", err)
	}
	badParticipant := meta.clone()
	badParticipant.ParticipantID = "participant-other"
	if err := c.ValidateMetadata(badParticipant); !IsCode(err, CodeParticipantMismatch) {
		t.Fatalf("participant mismatch validation = %v", err)
	}
	badEpoch := meta.clone()
	badEpoch.Epoch = "E-other"
	if err := c.ValidateMetadata(badEpoch); !IsCode(err, CodeEpochMismatch) {
		t.Fatalf("epoch mismatch validation = %v", err)
	}
	badSchema := meta.clone()
	badSchema.Schema = "other"
	if err := c.ValidateMetadata(badSchema); !IsCode(err, CodeConfigInvalid) {
		t.Fatalf("schema validation = %v", err)
	}
	dup := meta.clone()
	dup.Timers = append(dup.Timers, dup.Timers[0])
	if err := c.ValidateMetadata(dup); !IsCode(err, CodeTimerConflict) {
		t.Fatalf("duplicate timer validation = %v", err)
	}
	badDue := meta.clone()
	badDue.Timers[0].DueTime = Timestamp{}
	if err := c.ValidateMetadata(badDue); !IsCode(err, CodeConfigInvalid) {
		t.Fatalf("missing due validation = %v", err)
	}

	// Restart preflight without an in-process attach fetches authority status
	// using the expected resume state and validates epoch/incarnation/time.
	restart := m.client(t, testParticipant, WithResumeState("E1", "I1"))
	pre2, err := restart.PreflightImport(context.Background(), meta)
	if err != nil {
		t.Fatalf("restart PreflightImport: %v", err)
	}
	if pre2.TimerCount != 2 {
		t.Fatalf("restart preflight timer count = %d", pre2.TimerCount)
	}
	oldInc := meta.clone()
	oldInc.Incarnation = "I-old"
	if _, err := restart.PreflightImport(context.Background(), oldInc); !IsCode(err, CodeIncarnationSuperseded) {
		t.Fatalf("superseded incarnation preflight = %v", err)
	}
	restartBadEpoch := m.client(t, testParticipant, WithResumeState("E0", "I1"))
	if _, err := restartBadEpoch.PreflightImport(context.Background(), meta); !IsCode(err, CodeEpochMismatch) {
		t.Fatalf("restart epoch mismatch preflight = %v", err)
	}
}

func TestExportMetadataRejectedDuringActiveSlot(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	c := m.client(t, testParticipant)
	mustConnect(t, c)
	t1 := m.committed.Add(time.Hour)
	startActiveSlot(t, m, c, "S1", t1, "d1")
	if _, err := c.ExportMetadata(); !IsCode(err, CodeBarrierActive) {
		t.Fatalf("active export error = %v, want VirtualTimeBarrierActive", err)
	}
	pre, err := c.PreflightImport(context.Background(), VirtualTimeMetadata{
		Schema: MetadataSchema, ProtocolVersion: ProtocolVersion,
		WorldID: m.worldID, ParticipantID: testParticipant, Epoch: "E1",
		Timers: []TimerManifest{},
	})
	if pre != nil || !IsCode(err, CodeBarrierActive) {
		t.Fatalf("active import preflight = %+v, %v", pre, err)
	}
}

type testResetHooks struct {
	before func(context.Context) error
	after  func(context.Context, *ResetResponse) error
}

func (h *testResetHooks) BeforeReset(ctx context.Context) error {
	if h.before != nil {
		return h.before(ctx)
	}
	return nil
}
func (h *testResetHooks) AfterReset(ctx context.Context, resp *ResetResponse) error {
	if h.after != nil {
		return h.after(ctx, resp)
	}
	return nil
}

func TestParticipantResetBarrierHooksAndIdempotency(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	var c *Client
	var order []string
	var beforeSawAttached atomic.Int32
	hooks := &testResetHooks{
		before: func(ctx context.Context) error {
			order = append(order, "before")
			if c.Attached() {
				beforeSawAttached.Store(1)
			}
			// Guarded work in the reset barrier uses the reservation context and
			// must not deadlock/poison.
			return c.Boundary().Mutate(ctx, "reset-drain", func() error {
				order = append(order, "drain")
				return nil
			})
		},
		after: func(ctx context.Context, resp *ResetResponse) error {
			order = append(order, "after")
			if _, inc := c.Identity(); inc != resp.Incarnation {
				return errors.New("incarnation not applied before AfterReset")
			}
			return c.Boundary().Effect(ctx, "reset-reconcile", func() error {
				order = append(order, "reconcile")
				return nil
			})
		},
	}
	c = m.client(t, testParticipant, WithResetHooks(hooks))
	mustConnect(t, c)
	if _, err := c.RegisterTimer(context.Background(), TimerRegisterRequest{
		TimerID: "reset-timer", OwnerID: "test", DueTime: NewTimestamp(m.committed.Add(time.Hour)),
	}); err != nil {
		t.Fatal(err)
	}
	resp, err := c.ResetParticipant(context.Background())
	if err != nil {
		t.Fatalf("ResetParticipant with hooks: %v", err)
	}
	wantOrder := "before,drain,after,reconcile"
	if got := strings.Join(order, ","); got != wantOrder {
		t.Fatalf("reset hook order = %s, want %s", got, wantOrder)
	}
	if resp.Incarnation == "" || len(c.PendingTimers()) != 0 {
		t.Fatalf("reset result = %+v pending=%+v", resp, c.PendingTimers())
	}

	// BeforeReset failure aborts before the authority reset call.
	resetCallsBefore := len(m.resetIDsCopy())
	failHooks := &testResetHooks{
		before: func(context.Context) error { return NewError(CodeUnavailable, "drain failed") },
	}
	c2 := m.client(t, testParticipant, WithResumeState("E1", resp.Incarnation), WithResetHooks(failHooks))
	if err := c2.Connect(context.Background()); err != nil {
		t.Fatalf("c2 connect: %v", err)
	}
	if _, err := c2.ResetParticipant(context.Background()); !IsCode(err, CodeUnavailable) {
		t.Fatalf("failing BeforeReset error = %v", err)
	}
	if got := len(m.resetIDsCopy()); got != resetCallsBefore {
		t.Fatalf("BeforeReset failure still called authority: %d -> %d", resetCallsBefore, got)
	}
	if c2.Owner().State() != StateHealthyIdle {
		t.Fatalf("state after failed BeforeReset = %s", c2.Owner().State())
	}
}

func TestJournalExpiredLookupFailsClosedWithoutReexecution(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	journal := NewMemoryJournalWithLimit(1)
	c := m.client(t, testParticipant, WithJournal(journal))
	mustConnect(t, c)
	t1 := m.committed.Add(time.Hour)
	startActiveSlot(t, m, c, "S1", t1, "d1")
	wake := WakeEvent{
		WakeID: "W-expired", SlotID: "S1", TimerID: "t-expired", LeaseToken: "l-expired",
		BatchIndex: 0, DueTime: NewTimestamp(t1), SlotTime: NewTimestamp(t1),
	}
	key := ExecutionKey{
		WorldID: m.worldID, Epoch: "E1", ParticipantID: testParticipant,
		Incarnation: "I1", SlotID: "S1", TimerID: wake.TimerID, LeaseToken: wake.LeaseToken,
	}
	if err := journal.Put(key, AckRecord{Result: AckOK}); err != nil {
		t.Fatal(err)
	}
	// Evict the wake key into the bounded expired tombstone ring.
	other := key
	other.TimerID = "other-timer"
	if err := journal.Put(other, AckRecord{Result: AckOK}); err != nil {
		t.Fatal(err)
	}
	if _, status, _ := journal.Lookup(key); status != JournalExpired {
		t.Fatalf("journal key status = %v, want expired", status)
	}
	var handled atomic.Int32
	ev := m.appendEvent(testParticipant, EventWake, wake)
	if err := c.HandleEvent(context.Background(), ev, func(context.Context, WakeEvent) (WakeResult, error) {
		handled.Add(1)
		return WakeResult{Result: AckOK}, nil
	}); err != nil {
		t.Fatalf("HandleEvent with expired journal: %v", err)
	}
	if handled.Load() != 0 {
		t.Fatal("expired journal entry re-executed handler")
	}
	if res, ok := m.wakeAckResult("S1", wake.WakeID, wake.LeaseToken); !ok || res != AckIncomplete {
		t.Fatalf("expired journal wake ack = %q ok=%v, want incomplete", res, ok)
	}
	if !m.slotIncomplete() {
		t.Fatal("expired journal incomplete ack did not abort slot")
	}
}

type flushFailJournal struct {
	*MemoryJournal
	flushes int
	fail    bool
}

func (j *flushFailJournal) Flush() error {
	j.flushes++
	if j.fail {
		return errors.New("flush failed")
	}
	return nil
}

func TestDurableJournalFlushFailureFailsClosed(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	j := &flushFailJournal{MemoryJournal: NewMemoryJournal(), fail: true}
	c := m.client(t, testParticipant, WithJournal(j))
	mustConnect(t, c)
	t1 := m.committed.Add(time.Hour)
	startActiveSlot(t, m, c, "S1", t1, "d1")
	wake := WakeEvent{
		WakeID: "W-flush", SlotID: "S1", TimerID: "t-flush", LeaseToken: "l-flush",
		BatchIndex: 0, DueTime: NewTimestamp(t1), SlotTime: NewTimestamp(t1),
	}
	m.setActiveWake("S1", &wake)
	ev := m.appendEvent(testParticipant, EventWake, wake)
	var handled atomic.Int32
	if err := c.HandleEvent(context.Background(), ev, func(context.Context, WakeEvent) (WakeResult, error) {
		handled.Add(1)
		return WakeResult{Result: AckOK}, nil
	}); err != nil {
		t.Fatalf("HandleEvent: %v", err)
	}
	if handled.Load() != 1 || j.flushes != 1 {
		t.Fatalf("handler/flush counts = %d/%d", handled.Load(), j.flushes)
	}
	if res, ok := m.wakeAckResult("S1", wake.WakeID, wake.LeaseToken); !ok || res != AckIncomplete {
		t.Fatalf("flush failure wake ack = %q ok=%v, want incomplete", res, ok)
	}
	if !m.slotIncomplete() {
		t.Fatal("journal flush failure did not fail closed/incomplete")
	}
}
