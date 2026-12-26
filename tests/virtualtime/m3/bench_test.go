package m3_test

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"jaiscloud/internal/virtualtime"
)

// BenchmarkM3MockAuthoritySlotAdvance measures one full timer-register + slot
// dispatch cycle (client + independent mock authority) per operation.
func BenchmarkM3MockAuthoritySlotAdvance(b *testing.B) {
	f := newFixture(b, "world-a", map[string]string{"p1": "tok1"}, nil)
	c := f.client("p1", nil)
	ctx := context.Background()
	run := f.startRun(b, c, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	})
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		due := m3Base.Add(time.Duration(i+1) * time.Hour)
		if _, err := c.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
			TimerID: fmt.Sprintf("bench-%d", i),
			OwnerID: "bench",
			DueTime: virtualtime.NewTimestamp(due),
		}); err != nil {
			b.Fatalf("register timer %d: %v", i, err)
		}
		res, aerr := f.a.ControlAdvance(due)
		if aerr != nil || res.Wakes != 1 || res.Incomplete {
			b.Fatalf("advance %d: err=%v res=%+v", i, aerr, res)
		}
	}
	b.StopTimer()
	run.stop()
	m := f.a.ControlMetrics()
	b.ReportMetric(float64(m.MessagesPerVirtualHr)/float64(b.N), "msgs/op")
}

// BenchmarkM3FileJournalPutGet measures fixture durable-journal persistence
// overhead used by the crash/restart restoration test.
func BenchmarkM3FileJournalPutGet(b *testing.B) {
	path := filepath.Join(b.TempDir(), "journal.json")
	j, err := newFileJournal(path)
	if err != nil {
		b.Fatal(err)
	}
	key := virtualtime.ExecutionKey{
		WorldID: "world-a", Epoch: "E1", ParticipantID: "p1", Incarnation: "I1",
		SlotID: "S1", TimerID: "bench-timer", LeaseToken: "lease-1",
	}
	rec := virtualtime.AckRecord{
		Result:           virtualtime.AckOK,
		CascadedTimerIDs: []string{"bench-cascade"},
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := j.Put(key, rec); err != nil {
			b.Fatal(err)
		}
		if _, ok, err := j.Get(key); err != nil || !ok {
			b.Fatalf("Get ok=%v err=%v", ok, err)
		}
	}
}
