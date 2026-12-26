package virtualtime

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"jaiscloud/internal/clock"
)

func TestTraceRingBoundedAndClientTraceCapacity(t *testing.T) {
	ring := NewTraceRing(3)
	for i := 1; i <= 10; i++ {
		ring.Add(TraceEvent{Kind: "k", Sequence: uint64(i)})
	}
	if ring.Len() != 3 || ring.Capacity() != 3 {
		t.Fatalf("ring len/cap = %d/%d", ring.Len(), ring.Capacity())
	}
	got := ring.Last(0)
	if len(got) != 3 || got[0].Sequence != 8 || got[1].Sequence != 9 || got[2].Sequence != 10 {
		t.Fatalf("ring last = %+v", got)
	}
	ring.SetCapacity(2)
	got = ring.Last(0)
	if len(got) != 2 || got[0].Sequence != 9 || got[1].Sequence != 10 {
		t.Fatalf("ring after shrink = %+v", got)
	}
	ring.SetCapacity(5)
	if ring.Len() != 2 {
		t.Fatalf("ring grew unexpectedly: %d", ring.Len())
	}

	m := newMockAuthority(t)
	defer m.close()
	m.setLimits(func(l *Limits) { l.MaxTraceEvents = 3 })
	c := m.client(t, testParticipant)
	mustConnect(t, c)
	if c.TraceCapacity() != 3 {
		t.Fatalf("client trace capacity = %d, want negotiated 3", c.TraceCapacity())
	}
	due := m.committed.Add(time.Hour)
	for i := 0; i < 10; i++ {
		id := "trace-timer-" + string(rune('a'+i))
		if _, err := c.RegisterTimer(context.Background(), TimerRegisterRequest{
			TimerID: id, OwnerID: "trace", DueTime: NewTimestamp(due),
		}); err != nil {
			t.Fatalf("register %s: %v", id, err)
		}
	}
	if c.TraceCount() > 3 {
		t.Fatalf("client trace count exceeded bound: %d", c.TraceCount())
	}
	events := c.TraceEvents(0)
	if len(events) != c.TraceCount() || len(events) > 3 {
		t.Fatalf("trace events len=%d count=%d", len(events), c.TraceCount())
	}
	for i := 1; i < len(events); i++ {
		if events[i].Time.Before(events[i-1].Time) {
			t.Fatalf("trace events not chronological: %+v", events)
		}
	}
	raw, _ := json.Marshal(events)
	if strings.Contains(string(raw), "test-token") {
		t.Fatal("trace leaked auth token")
	}
}

func TestSSEReaderByteBound(t *testing.T) {
	big := "data: " + strings.Repeat("a", 128) + "\n\n"
	if _, err := NewSSEReaderWithLimit(strings.NewReader(big), 64).Next(); !IsCode(err, CodeIncomplete) {
		t.Fatalf("oversized SSE error = %v, want VirtualTimeIncomplete", err)
	}
	// A single line larger than the limit is also rejected without unbounded
	// allocation.
	hugeLine := ":" + strings.Repeat("x", 256) + "\n"
	if _, err := NewSSEReaderWithLimit(strings.NewReader(hugeLine), 32).Next(); !IsCode(err, CodeIncomplete) {
		t.Fatalf("oversized SSE line error = %v", err)
	}
	small := "id: 1\ndata: hello\n\n"
	ev, err := NewSSEReaderWithLimit(strings.NewReader(small), 64).Next()
	if err != nil || ev.ID != "1" || string(ev.Data) != "hello" {
		t.Fatalf("valid bounded SSE = %+v, %v", ev, err)
	}
}

func TestWatermarkGatePendingBound(t *testing.T) {
	g := NewWatermarkGateWithLimit(0, 2)
	if err := g.SubmitResponseState(5, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := g.SubmitResponseState(6, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := g.SubmitResponseState(7, func() error { return nil }); !IsCode(err, CodeBacklogLimit) {
		t.Fatalf("watermark backlog error = %v, want BacklogLimitExceeded", err)
	}
	if g.PendingCount() != 2 {
		t.Fatalf("watermark pending = %d", g.PendingCount())
	}
	applied := 0
	_ = g.SubmitResponseState(4, func() error { applied++; return nil })
	// The gate is at cap until the earlier entries flush; applying through 6
	// flushes entries 5 and 6 (and a later retry of 4 works).
	if err := g.ApplyThrough(6); err != nil {
		t.Fatal(err)
	}
	if g.PendingCount() != 0 {
		t.Fatalf("watermark pending after flush = %d", g.PendingCount())
	}
	_ = applied
}

func TestMemoryJournalRetentionAndDurability(t *testing.T) {
	j := NewMemoryJournalWithLimit(3)
	key := func(world, timer string) ExecutionKey {
		return ExecutionKey{
			WorldID: world, Epoch: "E1", ParticipantID: "p", Incarnation: "I1",
			SlotID: "S1", TimerID: timer, LeaseToken: "l-" + timer,
		}
	}
	for _, tmr := range []string{"t1", "t2", "t3", "t4", "t5"} {
		if err := j.Put(key("w", tmr), AckRecord{Result: AckOK, CascadedTimerIDs: []string{tmr + "-c"}}); err != nil {
			t.Fatal(err)
		}
	}
	if j.Len() > 3 || j.ExpiredLen() > 3 {
		t.Fatalf("journal unbounded: live=%d expired=%d", j.Len(), j.ExpiredLen())
	}
	if _, status, _ := j.Lookup(key("w", "t1")); status != JournalExpired {
		t.Fatalf("evicted key status = %v, want JournalExpired", status)
	}
	if _, _, err := j.Get(key("w", "t1")); !IsCode(err, CodeIdempotencyExpired) {
		t.Fatalf("evicted Get error = %v, want IdempotencyExpired", err)
	}
	if rec, status, _ := j.Lookup(key("w", "t5")); status != JournalFound || rec.Result != AckOK {
		t.Fatalf("retained key lookup = %+v status=%v", rec, status)
	}
	if _, status, _ := j.Lookup(key("w", "never")); status != JournalMiss {
		t.Fatalf("unknown key status = %v", status)
	}

	snap, err := j.ExportSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snap.SchemaVersion != JournalSchemaVersion || len(snap.Records) > 3 || len(snap.Expired) > 3 {
		t.Fatalf("snapshot bounds/schema = %+v", snap)
	}
	j2 := NewMemoryJournalWithLimit(3)
	if err := j2.ImportSnapshot(snap); err != nil {
		t.Fatalf("ImportSnapshot: %v", err)
	}
	if _, status, _ := j2.Lookup(key("w", "t5")); status != JournalFound {
		t.Fatal("imported journal lost retained record")
	}
	if _, status, _ := j2.Lookup(key("w", "t1")); status != JournalExpired {
		t.Fatal("imported journal lost expired tombstone")
	}
	if err := j2.Flush(); err != nil {
		t.Fatal(err)
	}
	bad := snap
	bad.SchemaVersion = 99
	if err := j2.ImportSnapshot(bad); !IsCode(err, CodeConfigInvalid) {
		t.Fatalf("bad schema import = %v", err)
	}

	// Stress bounded retention: 10k unique puts keep both maps bounded.
	stress := NewMemoryJournalWithLimit(16)
	for i := 0; i < 10000; i++ {
		k := key("stress", "timer-"+string(rune(i%1000))+"-"+string(rune(i%251)))
		_ = stress.Put(k, AckRecord{Result: AckOK})
	}
	if stress.Len() > 16 || stress.ExpiredLen() > 16 {
		t.Fatalf("stress journal unbounded: live=%d expired=%d", stress.Len(), stress.ExpiredLen())
	}
}

func TestReconnectPolicyStressBounded(t *testing.T) {
	p := DefaultReconnectPolicy()
	maxCap := time.Duration(float64(p.Cap) * (1 + p.Jitter))
	for attempt := 1; attempt <= 1000; attempt++ {
		d := p.Delay(attempt, func() float64 { return 1 })
		if d <= 0 || d > maxCap {
			t.Fatalf("attempt %d delay %v outside (0,%v]", attempt, d, maxCap)
		}
	}
	b := NewBackoff(p, func() float64 { return 0 })
	for i := 0; i < p.MaxAttempts; i++ {
		if _, ok := b.Next(); !ok {
			t.Fatalf("backoff ended early at %d", i)
		}
	}
	if _, ok := b.Next(); ok {
		t.Fatal("backoff exceeded attempt cap")
	}
}

func TestLocalPendingTimerBackpressureNoAuthorityCall(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	m.setLimits(func(l *Limits) { l.MaxPendingTimers = 1 })
	c := m.client(t, testParticipant)
	mustConnect(t, c)
	due := m.committed.Add(time.Hour)
	if _, err := c.RegisterTimer(context.Background(), TimerRegisterRequest{
		TimerID: "local-one", OwnerID: "test", DueTime: NewTimestamp(due),
	}); err != nil {
		t.Fatal(err)
	}
	before := m.timerRegisterCallCount()
	_, err := c.RegisterTimer(context.Background(), TimerRegisterRequest{
		TimerID: "local-two", OwnerID: "test", DueTime: NewTimestamp(due.Add(time.Minute)),
	})
	if !IsCode(err, CodeTooManyTimers) {
		t.Fatalf("local backpressure error = %v, want TooManyTimers", err)
	}
	if got := m.timerRegisterCallCount(); got != before {
		t.Fatalf("local backpressure called authority: before=%d after=%d", before, got)
	}
}

func TestClientAckTimeoutBounded(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	m.setLimits(func(l *Limits) { l.AckTimeoutMS = 20 })
	c := m.client(t, testParticipant)
	mustConnect(t, c)
	m.setAckDelay(200 * time.Millisecond)
	t0 := m.committed.Add(time.Hour)
	start := clock.RealNow()
	m.setSlot(&mockSlot{
		id: "S-timeout", time: t0, target: t0, phase: "preparing",
		drainToken: "d1", knownWakes: map[string]WakeEvent{},
	})
	ev := m.appendEvent(testParticipant, EventSlotBegin, SlotBeginPayload{
		SlotID: "S-timeout", SlotTime: NewTimestamp(t0), TargetTime: NewTimestamp(t0), DrainToken: "d1",
	})
	err := c.HandleEvent(context.Background(), ev, nil)
	if !IsCode(err, CodeAckTimeout) {
		t.Fatalf("ack timeout error = %v, want AckTimeout", err)
	}
	if elapsed := clock.RealNow().Sub(start); elapsed > 150*time.Millisecond {
		t.Fatalf("ack timeout took too long: %v", elapsed)
	}
	if ClassifyErrorFor(err, OpSlot) != ClassSlotAbort {
		t.Fatalf("AckTimeout class = %s", ClassifyErrorFor(err, OpSlot))
	}
}

func TestSlotWakeAndCascadeLimitsFailClosed(t *testing.T) {
	cases := []struct {
		name string
		edit func(*Limits)
		wake WakeEvent
	}{
		{
			name: "max same instant cascades",
			edit: func(l *Limits) { l.MaxSameInstantCascades = 1 },
			wake: WakeEvent{WakeID: "W-cascade-2", SlotID: "S1", TimerID: "t3", LeaseToken: "l3", BatchIndex: 1},
		},
		{
			name: "max slot wakes backlog",
			edit: func(l *Limits) { l.MaxSlotWakes = 1 },
			wake: WakeEvent{WakeID: "W-backlog-2", SlotID: "S1", TimerID: "t3", LeaseToken: "l3", BatchIndex: 0},
		},
		{
			name: "max catch up events",
			edit: func(l *Limits) { l.MaxCatchUpEvents = 1 },
			wake: WakeEvent{WakeID: "W-catchup-2", SlotID: "S1", TimerID: "t3", LeaseToken: "l3", BatchIndex: 0},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := newMockAuthority(t)
			defer m.close()
			m.setLimits(tc.edit)
			c := m.client(t, testParticipant)
			mustConnect(t, c)
			t1 := m.committed.Add(time.Hour)
			startActiveSlot(t, m, c, "S1", t1, "d1")
			var handled atomic.Int32
			handler := func(context.Context, WakeEvent) (WakeResult, error) {
				handled.Add(1)
				return WakeResult{Result: AckOK}, nil
			}
			// Cases need enough bootstrap wakes to hit the configured bound.
			bootstrap := 1
			if tc.name == "max same instant cascades" {
				bootstrap = 2
			}
			for i := 1; i <= bootstrap; i++ {
				batch := 0
				if tc.name == "max same instant cascades" {
					if i == 1 {
						batch = 0
					} else {
						batch = 1
					}
				}
				w := WakeEvent{
					WakeID: "W-boot-" + string(rune('0'+i)), SlotID: "S1",
					TimerID: "t" + string(rune('0'+i)), LeaseToken: "l" + string(rune('0'+i)),
					BatchIndex: batch, DueTime: NewTimestamp(t1), SlotTime: NewTimestamp(t1),
				}
				ev := m.appendEvent(testParticipant, EventWake, w)
				if err := c.HandleEvent(context.Background(), ev, handler); err != nil {
					t.Fatalf("bootstrap wake %d: %v", i, err)
				}
			}
			before := handled.Load()
			tc.wake.DueTime = NewTimestamp(t1)
			tc.wake.SlotTime = NewTimestamp(t1)
			ev := m.appendEvent(testParticipant, EventWake, tc.wake)
			err := c.HandleEvent(context.Background(), ev, handler)
			want := CodeCascadeLimit
			if tc.name == "max slot wakes backlog" {
				want = CodeBacklogLimit
			} else if tc.name == "max catch up events" {
				want = CodeCatchUpLimit
			}
			if !IsCode(err, want) {
				t.Fatalf("limit error = %v, want %s", err, want)
			}
			if handled.Load() != before {
				t.Fatalf("rejected wake ran handler: before=%d after=%d", before, handled.Load())
			}
			if ClassifyErrorFor(err, OpSlot) != ClassSlotAbort {
				t.Fatalf("limit error class = %s", ClassifyErrorFor(err, OpSlot))
			}
		})
	}
}

func BenchmarkTraceRingAdd(b *testing.B) {
	ring := NewTraceRing(DefaultLimits().MaxTraceEvents)
	for i := 0; i < b.N; i++ {
		ring.Add(TraceEvent{Kind: "bench", Sequence: uint64(i)})
	}
}

func BenchmarkMemoryJournalPutGet(b *testing.B) {
	j := NewMemoryJournalWithLimit(1024)
	key := ExecutionKey{WorldID: "w", Epoch: "E1", ParticipantID: "p", Incarnation: "I1", SlotID: "S1", TimerID: "t", LeaseToken: "l"}
	for i := 0; i < b.N; i++ {
		_ = j.Put(key, AckRecord{Result: AckOK})
		_, _, _ = j.Lookup(key)
	}
}

func TestLimitsNegotiationInvalidAndReplayFields(t *testing.T) {
	hard := DefaultClientLimits()
	eff := DefaultLimits()
	if err := NegotiateLimits(hard, eff); err != nil {
		t.Fatalf("default limits rejected: %v", err)
	}
	cases := []func(*Limits){
		func(l *Limits) { l.MaxSameInstantCascades = hard.MaxSameInstantCascades + 1 },
		func(l *Limits) { l.MaxPendingTimers = hard.MaxPendingTimers + 1 },
		func(l *Limits) { l.MaxTraceEvents = hard.MaxTraceEvents + 1 },
		func(l *Limits) { l.AckTimeoutMS = -1 },
		func(l *Limits) { l.MaxStreamReplayEvents = -1 },
		func(l *Limits) { l.MaxSlotWakes = -1 },
	}
	for i, mutate := range cases {
		e := DefaultLimits()
		mutate(&e)
		if err := NegotiateLimits(hard, e); !IsCode(err, CodeLimitsIncompatible) {
			t.Fatalf("case %d limits error = %v, want LimitsIncompatible", i, err)
		}
	}
	// Effective MaxStreamReplayEvents is surfaced through the negotiated limits.
	m := newMockAuthority(t)
	defer m.close()
	m.setLimits(func(l *Limits) { l.MaxStreamReplayEvents = 2 })
	c := m.client(t, testParticipant)
	mustConnect(t, c)
	if got := c.EffectiveLimits().MaxStreamReplayEvents; got != 2 {
		t.Fatalf("effective max_stream_replay_events = %d, want 2", got)
	}
	m.setEvictedBefore(5)
	if _, err := c.OpenStream(context.Background()); !IsCode(err, CodeResyncRequired) {
		t.Fatalf("evicted stream cursor error = %v, want ResyncRequired", err)
	}
}

func BenchmarkWatermarkGateSubmitApply(b *testing.B) {
	for i := 0; i < b.N; i++ {
		g := NewWatermarkGate(0)
		_ = g.SubmitResponseState(1, func() error { return nil })
		_ = g.ApplyThrough(1)
	}
}
