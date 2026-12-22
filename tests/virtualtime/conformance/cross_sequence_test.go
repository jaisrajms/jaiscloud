package conformance_test

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

func TestCrossSequenceDuplicateGapEvictionAsOfAndMappingS3S4S8G1(t *testing.T) {
	t.Run("S3-duplicate-ignored-gap-closes-locally", func(t *testing.T) {
		f := newFixture(t, nil)
		c := f.client("p1")
		f.connect(t, c)
		ctx := context.Background()
		stream, err := c.OpenStream(ctx)
		if err != nil {
			t.Fatalf("OpenStream: %v", err)
		}
		defer stream.Close()
		advCh := make(chan ctrlResult, 1)
		go func() {
			res, aerr := f.advance(time.Hour)
			advCh <- ctrlResult{res: res, err: aerr}
		}()
		var events []*virtualtime.Event
		for i := 0; i < 4; i++ {
			ev, err := stream.Next()
			if err != nil {
				t.Fatalf("stream Next %d: %v", i, err)
			}
			events = append(events, ev)
			if err := c.HandleEvent(ctx, *ev, nil); err != nil {
				t.Fatalf("HandleEvent %s seq %d: %v", ev.Type, ev.Sequence, err)
			}
		}
		r := <-advCh
		if r.err != nil {
			t.Fatalf("advance: %v", r.err)
		}
		if c.LastAppliedSequence() != 4 {
			t.Fatalf("last applied = %d, want 4", c.LastAppliedSequence())
		}
		// Duplicate event (seq <= last applied) is ignored without applying.
		dup := *events[3]
		if err := c.HandleEvent(ctx, dup, nil); err != nil {
			t.Fatalf("duplicate event should be ignored, got %v", err)
		}
		if c.LastAppliedSequence() != 4 {
			t.Fatalf("duplicate changed last applied: %d", c.LastAppliedSequence())
		}
		// Gap event is rejected and not applied.
		gap := *events[3]
		gap.Sequence = c.LastAppliedSequence() + 2
		gap.Type = virtualtime.EventSlotAbort
		err = c.HandleEvent(ctx, gap, nil)
		var gapErr *virtualtime.SequenceGapError
		if !errors.As(err, &gapErr) {
			t.Fatalf("gap error = %T %v, want SequenceGapError", err, err)
		}
		if c.LastAppliedSequence() != 4 {
			t.Fatalf("gap changed last applied: %d", c.LastAppliedSequence())
		}
	})

	t.Run("S3-evicted-replay-cursor-resync", func(t *testing.T) {
		f := newFixture(t, func(c *authority.Config) { c.Limits.MaxStreamReplayEvents = 2 })
		c := f.client("p1")
		f.connect(t, c)
		h := f.startRun(t, c, nil)
		defer h.stop()
		if _, aerr := f.advance(time.Hour); aerr != nil {
			t.Fatalf("advance1: %v", aerr)
		}
		if _, aerr := f.advance(2 * time.Hour); aerr != nil {
			t.Fatalf("advance2: %v", aerr)
		}
		epoch, inc := c.Identity()
		code, body := rawJSONRequest(t, http.MethodGet, f.srv.URL+"/v1/stream?since=0", "tok1", map[string]string{
			"X-Virtual-Time-Protocol":    virtualtime.ProtocolVersion,
			"X-Virtual-Time-World":       "world-a",
			"X-Virtual-Time-Participant": "p1",
			"X-Virtual-Time-Epoch":       epoch,
			"X-Virtual-Time-Incarnation": inc,
		}, nil)
		if code != http.StatusConflict || errorCode(body) != "ResyncRequired" {
			t.Fatalf("evicted cursor HTTP %d %+v, want 409 ResyncRequired", code, body)
		}
		// A cursor within the retained replay window is accepted (open and
		// immediately close without consuming live events).
		retainedSince := c.LastAppliedSequence() - 1
		req, _ := http.NewRequest(http.MethodGet, f.srv.URL+"/v1/stream?since="+fmtUint(retainedSince), nil)
		req.Header.Set("Authorization", "Bearer tok1")
		req.Header.Set("X-Virtual-Time-Protocol", virtualtime.ProtocolVersion)
		req.Header.Set("X-Virtual-Time-World", "world-a")
		req.Header.Set("X-Virtual-Time-Participant", "p1")
		req.Header.Set("X-Virtual-Time-Epoch", epoch)
		req.Header.Set("X-Virtual-Time-Incarnation", inc)
		ctx, cancel := context.WithCancel(context.Background())
		req = req.WithContext(ctx)
		resp, err := f.srv.Client().Do(req)
		if err != nil {
			t.Fatalf("retained stream open: %v", err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("retained cursor status = %d, want 200", resp.StatusCode)
		}
		cancel()
		resp.Body.Close()
	})

	t.Run("S9-reconnect-new-attach-id-resumes-incarnation", func(t *testing.T) {
		f := newFixture(t, nil)
		c := f.client("p1")
		h := f.startRun(t, c, nil)
		defer h.stop()
		if _, aerr := f.advance(time.Hour); aerr != nil {
			t.Fatalf("advance1: %v", aerr)
		}
		epoch, inc := c.Identity()
		idsBefore := f.attachIDsCopy()
		if err := f.a.ControlInject(authority.Injection{DropStreamParticipant: "p1"}); err != nil {
			t.Fatal(err)
		}
		if !f.waitFor(3*time.Second, func() bool {
			return len(f.attachIDsCopy()) > len(idsBefore)
		}) {
			t.Fatalf("client did not reconnect with a new attach id; ids=%v", f.attachIDsCopy())
		}
		idsAfter := f.attachIDsCopy()
		if idsAfter[len(idsAfter)-1] == idsAfter[len(idsAfter)-2] {
			t.Fatalf("reconnect reused attach id: %v", idsAfter)
		}
		if epoch2, inc2 := c.Identity(); epoch2 != epoch || inc2 != inc {
			t.Fatalf("reconnect identity changed: %s/%s -> %s/%s", epoch, inc, epoch2, inc2)
		}
		if !f.waitFor(3*time.Second, func() bool {
			for _, p := range f.a.ControlStatus().Participants {
				if p.ParticipantID == "p1" && p.StreamOpen && p.Incarnation == inc {
					return true
				}
			}
			return false
		}) {
			t.Fatal("reconnected stream did not open on same incarnation")
		}
		if _, aerr := f.advance(2 * time.Hour); aerr != nil {
			t.Fatalf("advance after reconnect: %v", aerr)
		}
		if !c.CommittedTime().Equal(baseTime.Add(2 * time.Hour)) {
			t.Fatalf("client committed = %v", c.CommittedTime())
		}
		if c.Owner().State() != virtualtime.StateHealthyIdle {
			t.Fatalf("state = %s", c.Owner().State())
		}
	})

	t.Run("S4-participant-stream-isolation", func(t *testing.T) {
		f := newFixture(t, nil)
		var mu sync.Mutex
		p1Wakes, p2Wakes := []string{}, []string{}
		c1 := f.client("p1")
		c2 := f.client("p2")
		f.connect(t, c1)
		f.connect(t, c2)
		for _, req := range []struct {
			c  *virtualtime.Client
			id string
		}{{c1, "private-1"}, {c2, "private-2"}} {
			if _, err := req.c.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
				TimerID: req.id, OwnerID: "owner", DueTime: protoTS(time.Hour),
			}); err != nil {
				t.Fatal(err)
			}
		}
		h1 := f.startRun(t, c1, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
			mu.Lock()
			p1Wakes = append(p1Wakes, w.TimerID)
			mu.Unlock()
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		})
		defer h1.stop()
		h2 := f.startRun(t, c2, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
			mu.Lock()
			p2Wakes = append(p2Wakes, w.TimerID)
			mu.Unlock()
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		})
		defer h2.stop()
		res, aerr := f.advance(time.Hour)
		if aerr != nil {
			t.Fatalf("advance: %v", aerr)
		}
		if len(res.Slots) != 1 || len(res.Slots[0].Wakes) != 2 {
			t.Fatalf("slots = %+v", res.Slots)
		}
		if len(p1Wakes) != 1 || p1Wakes[0] != "private-1" {
			t.Fatalf("p1 wakes = %v", p1Wakes)
		}
		if len(p2Wakes) != 1 || p2Wakes[0] != "private-2" {
			t.Fatalf("p2 wakes = %v", p2Wakes)
		}
		// Both streams stayed healthy and contiguous (client Run would have
		// failed on a sequence gap).
		if c1.Owner().State() != virtualtime.StateHealthyIdle || c2.Owner().State() != virtualtime.StateHealthyIdle {
			t.Fatalf("states = %s / %s", c1.Owner().State(), c2.Owner().State())
		}
	})

	t.Run("S8-as-of-sequence-watermark-and-non-consumption", func(t *testing.T) {
		f := newFixture(t, nil)
		c := f.client("p1")
		f.connect(t, c)
		ctx := context.Background()
		r1, err := c.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
			TimerID: "t1", IdempotencyKey: "k1", OwnerID: "owner", DueTime: protoTS(10 * time.Hour),
		})
		if err != nil {
			t.Fatal(err)
		}
		if r1.AsOfSequence != 0 || len(c.PendingTimers()) != 1 {
			t.Fatalf("initial register as_of=%d pending=%+v", r1.AsOfSequence, c.PendingTimers())
		}
		h := f.startRun(t, c, nil)
		defer h.stop()
		if _, aerr := f.advance(time.Hour); aerr != nil {
			t.Fatalf("advance: %v", aerr)
		}
		last := c.LastAppliedSequence()
		if last != 4 {
			t.Fatalf("last applied after idle slot = %d, want 4", last)
		}
		r2, err := c.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
			TimerID: "t2", IdempotencyKey: "k2", OwnerID: "owner", DueTime: protoTS(11 * time.Hour),
		})
		if err != nil {
			t.Fatal(err)
		}
		if r2.AsOfSequence != last {
			t.Fatalf("timer response as_of=%d, want stream watermark %d", r2.AsOfSequence, last)
		}
		if c.LastAppliedSequence() != last {
			t.Fatalf("mutation consumed stream sequence: %d -> %d", last, c.LastAppliedSequence())
		}
		if got := c.PendingTimers(); len(got) != 2 {
			t.Fatalf("pending timers = %+v", got)
		}
		// Idempotent replay returns the same watermark and does not consume
		// stream sequence.
		r3, err := c.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
			TimerID: "t2", IdempotencyKey: "k2", OwnerID: "owner", DueTime: protoTS(11 * time.Hour),
		})
		if err != nil {
			t.Fatal(err)
		}
		if r3.AsOfSequence != r2.AsOfSequence {
			t.Fatalf("idempotent replay as_of=%d, want %d", r3.AsOfSequence, r2.AsOfSequence)
		}
		for _, p := range f.a.ControlStatus().Participants {
			if p.ParticipantID == "p1" && p.Sequence != last {
				t.Fatalf("authority sequence consumed by mutation: %d, want %d", p.Sequence, last)
			}
		}
	})

	t.Run("G1-GET-incarnation-binding", func(t *testing.T) {
		f := newFixture(t, nil)
		// Pre-attach GET status without incarnation header is allowed for a
		// participant with no admitted incarnation and returns a null one.
		pre := f.client("p1")
		st, err := pre.FetchStatus(context.Background())
		if err != nil {
			t.Fatalf("pre-attach FetchStatus: %v", err)
		}
		if st.Incarnation != nil {
			t.Fatalf("pre-attach incarnation = %v, want nil", *st.Incarnation)
		}
		c := f.client("p1")
		f.connect(t, c)
		epoch, oldInc := c.Identity()
		if _, err := c.ResetParticipant(context.Background()); err != nil {
			t.Fatalf("reset: %v", err)
		}
		_, newInc := c.Identity()
		headers := func(inc string, withInc bool) map[string]string {
			h := map[string]string{
				"X-Virtual-Time-Protocol":    virtualtime.ProtocolVersion,
				"X-Virtual-Time-World":       "world-a",
				"X-Virtual-Time-Participant": "p1",
				"X-Virtual-Time-Epoch":       epoch,
			}
			if withInc {
				h["X-Virtual-Time-Incarnation"] = inc
			}
			return h
		}
		code, body := rawJSONRequest(t, http.MethodGet, f.srv.URL+"/v1/stream?since=0", "tok1", headers("", false), nil)
		if code != http.StatusConflict || errorCode(body) != string(virtualtime.CodeParticipantRecovery) {
			t.Fatalf("stream without incarnation header HTTP %d %+v", code, body)
		}
		code, body = rawJSONRequest(t, http.MethodGet, f.srv.URL+"/v1/status", "tok1", headers(oldInc, true), nil)
		if code != http.StatusConflict || errorCode(body) != string(virtualtime.CodeIncarnationSuperseded) {
			t.Fatalf("old status incarnation HTTP %d %+v", code, body)
		}
		code, body = rawJSONRequest(t, http.MethodGet, f.srv.URL+"/v1/stream?since=0", "tok1", headers(oldInc, true), nil)
		if code != http.StatusConflict || errorCode(body) != string(virtualtime.CodeIncarnationSuperseded) {
			t.Fatalf("old stream incarnation HTTP %d %+v", code, body)
		}
		code, body = rawJSONRequest(t, http.MethodGet, f.srv.URL+"/v1/status", "tok1", headers(newInc, true), nil)
		if code != http.StatusOK || body["incarnation"] != newInc {
			t.Fatalf("new status HTTP %d %+v", code, body)
		}
		status, err := c.FetchAndApplyStatus(context.Background())
		if err != nil || status.Incarnation == nil || *status.Incarnation != newInc {
			t.Fatalf("client FetchAndApplyStatus = %+v err=%v", status, err)
		}
	})
}

func fmtUint(v uint64) string {
	if v == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for v > 0 {
		i--
		b[i] = byte('0' + v%10)
		v /= 10
	}
	return string(b[i:])
}

type ctrlResult struct {
	res *authority.AdvanceResult
	err *authority.Error
}
