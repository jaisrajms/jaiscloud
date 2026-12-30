package logs

import (
	"context"
	"slices"
	"strings"
)

// eventStore holds the events of every log stream. Group and stream metadata
// stays in memStore; events are the part that grows without bound, so a
// database-backed provider keeps none of them in memory.
//
// Callers hold memStore.mu: for writing around the mutating methods, for reading
// around Scan.
type eventStore interface {
	// Append adds events to a stream, keeping its newest maxEventsPerStream.
	Append(ctx context.Context, group, stream string, events []LogEvent) error
	// Scan yields the events q selects until yield returns false.
	Scan(ctx context.Context, q eventQuery, yield func(stream string, e LogEvent) bool) error
	DeleteStream(ctx context.Context, group, stream string) error
	DeleteGroup(ctx context.Context, group string) error
	Clear(ctx context.Context) error
}

// eventQuery selects events of one group, ordered by timestamp and then stream
// name.
type eventQuery struct {
	group      string
	streams    []string
	start, end int64 // [start, end) in milliseconds; 0 means unbounded
	descending bool
	skip       int
	limit      int // 0 means no limit
}

// memoryEvents keeps events in memStore, where they are part of its snapshot.
type memoryEvents struct{ s *memStore }

func (m memoryEvents) Append(_ context.Context, group, stream string, events []LogEvent) error {
	streams := m.s.events[group]
	if streams == nil {
		streams = make(map[string]*eventRing)
		m.s.events[group] = streams
	}
	ring := streams[stream]
	if ring == nil {
		ring = newEventRing()
		streams[stream] = ring
	}
	ring.Append(events)
	return nil
}

func (m memoryEvents) Scan(_ context.Context, q eventQuery, yield func(string, LogEvent) bool) error {
	type found struct {
		stream string
		LogEvent
	}
	var all []found
	for _, name := range slices.Compact(slices.Sorted(slices.Values(q.streams))) {
		ring := m.s.events[q.group][name]
		if ring == nil {
			continue
		}
		for _, e := range ring.Slice() {
			if (q.start != 0 && e.Timestamp < q.start) || (q.end != 0 && e.Timestamp >= q.end) {
				continue
			}
			all = append(all, found{name, e})
		}
	}
	slices.SortStableFunc(all, func(a, b found) int {
		if a.Timestamp != b.Timestamp {
			if a.Timestamp < b.Timestamp {
				return -1
			}
			return 1
		}
		return strings.Compare(a.stream, b.stream)
	})
	if q.descending {
		slices.Reverse(all)
	}
	all = all[min(q.skip, len(all)):]
	if q.limit > 0 {
		all = all[:min(q.limit, len(all))]
	}
	for _, f := range all {
		if !yield(f.stream, f.LogEvent) {
			break
		}
	}
	return nil
}

func (m memoryEvents) DeleteStream(_ context.Context, group, stream string) error {
	delete(m.s.events[group], stream)
	return nil
}

func (m memoryEvents) DeleteGroup(_ context.Context, group string) error {
	delete(m.s.events, group)
	return nil
}

// Clear has nothing to do: resetting memStore already drops the events.
func (m memoryEvents) Clear(context.Context) error { return nil }

// A read returns at most this much, counting perEventOverhead bytes per event,
// as CloudWatch Logs does. It also bounds the memory one read needs.
const (
	maxReadBytes     = 1 << 20
	perEventOverhead = 26
)

// pageSize counts the events of one response against maxReadBytes.
type pageSize struct{ count, bytes int }

// add reports whether one more message fits. The first always does.
func (p *pageSize) add(message string, limit int) bool {
	size := len(message) + perEventOverhead
	if p.count >= limit || (p.count > 0 && p.bytes+size > maxReadBytes) {
		return false
	}
	p.count++
	p.bytes += size
	return true
}
