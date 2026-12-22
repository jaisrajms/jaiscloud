package virtualtime

import (
	"context"
	"io"
	"testing"
)

func TestStreamSinceAndLastEventID(t *testing.T) {
	m := newMockAuthority(t)
	defer m.close()
	m.setStreamCloseAfterReplay(true)
	c := m.client(t, testParticipant)
	mustConnect(t, c)
	// Snapshot sequence 0: since=0 and no Last-Event-ID.
	s, err := c.OpenStream(context.Background())
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	_, _ = s.Next()
	_ = s.Close()

	// Put one event in the stream domain, reconnect to snapshot_sequence=1, and
	// open the stream again: since=1 and Last-Event-ID=1.
	m.appendEvent(testParticipant, EventSlotBegin, SlotBeginPayload{
		SlotID: "S1", SlotTime: NewTimestamp(m.committed), DrainToken: "d1",
	})
	if _, err := c.Reconnect(context.Background()); err != nil {
		t.Fatalf("Reconnect: %v", err)
	}
	if c.LastAppliedSequence() != 1 {
		t.Fatalf("snapshot sequence = %d, want 1", c.LastAppliedSequence())
	}
	s2, err := c.OpenStream(context.Background())
	if err != nil {
		t.Fatalf("OpenStream after reconnect: %v", err)
	}
	_, _ = s2.Next()
	_ = s2.Close()

	since, lastIDs := m.streamRequests()
	if len(since) != 2 || since[0] != "0" || since[1] != "1" {
		t.Fatalf("stream since values = %v", since)
	}
	if len(lastIDs) != 2 || lastIDs[0] != "" || lastIDs[1] != "1" {
		t.Fatalf("stream Last-Event-ID values = %v", lastIDs)
	}
	if _, err := s2.Next(); err != io.EOF && err != nil {
		// stream already closed
	}
}
