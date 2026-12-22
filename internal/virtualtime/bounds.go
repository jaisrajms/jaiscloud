package virtualtime

import (
	"sync"
	"time"
)

// TraceEvent is one bounded, secret-free diagnostic trace entry. Trace entries
// never include auth tokens, TLS material, request bodies, timer payloads, or
// raw authority/handler error text.
type TraceEvent struct {
	Time         time.Time `json:"time"`
	Kind         string    `json:"kind"`
	Direction    string    `json:"direction,omitempty"`
	Type         string    `json:"type,omitempty"`
	SlotID       string    `json:"slot_id,omitempty"`
	Sequence     uint64    `json:"sequence,omitempty"`
	AsOfSequence uint64    `json:"as_of_sequence,omitempty"`
	Result       string    `json:"result,omitempty"`
	Code         Code      `json:"code,omitempty"`
	Detail       string    `json:"detail,omitempty"`
}

// TraceRing is a bounded, concurrency-safe ring of the most recent trace
// events. Its capacity comes from the negotiated max_trace_events bound; older
// entries are discarded deterministically so memory never grows unbounded.
type TraceRing struct {
	mu       sync.Mutex
	capacity int
	buf      []TraceEvent
	start    int
	count    int
}

// NewTraceRing creates a ring with the given capacity (<=0 uses the default
// max_trace_events bound).
func NewTraceRing(capacity int) *TraceRing {
	if capacity <= 0 {
		capacity = DefaultLimits().MaxTraceEvents
	}
	return &TraceRing{capacity: capacity, buf: make([]TraceEvent, capacity)}
}

// Add appends ev, evicting the oldest entry when at capacity.
func (t *TraceRing) Add(ev TraceEvent) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.capacity <= 0 {
		return
	}
	if t.count < t.capacity {
		idx := (t.start + t.count) % t.capacity
		t.buf[idx] = ev
		t.count++
		return
	}
	t.buf[t.start] = ev
	t.start = (t.start + 1) % t.capacity
}

// SetCapacity changes the capacity while preserving the most recent events in
// chronological order.
func (t *TraceRing) SetCapacity(capacity int) {
	if t == nil {
		return
	}
	if capacity <= 0 {
		capacity = DefaultLimits().MaxTraceEvents
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if capacity == t.capacity {
		return
	}
	keep := t.count
	if keep > capacity {
		keep = capacity
	}
	events := t.lastLocked(keep)
	t.capacity = capacity
	t.buf = make([]TraceEvent, capacity)
	t.start = 0
	t.count = keep
	for i, ev := range events {
		t.buf[i] = ev
	}
}

// Len returns the number of retained trace events.
func (t *TraceRing) Len() int {
	if t == nil {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.count
}

// Capacity returns the configured trace capacity.
func (t *TraceRing) Capacity() int {
	if t == nil {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.capacity
}

func (t *TraceRing) lastLocked(n int) []TraceEvent {
	if n <= 0 || t.count == 0 {
		return []TraceEvent{}
	}
	if n > t.count {
		n = t.count
	}
	out := make([]TraceEvent, 0, n)
	first := t.count - n
	for i := first; i < t.count; i++ {
		out = append(out, t.buf[(t.start+i)%t.capacity])
	}
	return out
}

// Last returns up to the last n events in chronological order. n<=0 returns
// all retained events.
func (t *TraceRing) Last(n int) []TraceEvent {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if n <= 0 || n > t.count {
		n = t.count
	}
	return t.lastLocked(n)
}

// trace records a bounded diagnostic trace event using the injected
// infrastructure wall clock (never business time).
func (c *Client) trace(ev TraceEvent) {
	if c == nil || c.traces == nil {
		return
	}
	if ev.Time.IsZero() && c.now != nil {
		ev.Time = c.now().UTC()
	}
	c.traces.Add(ev)
}

// TraceEvents returns up to the most recent limit retained trace events in
// chronological order (limit <= 0 returns all retained events).
func (c *Client) TraceEvents(limit int) []TraceEvent {
	if c == nil || c.traces == nil {
		return nil
	}
	return c.traces.Last(limit)
}

// TraceCount returns the number of retained trace events.
func (c *Client) TraceCount() int {
	if c == nil || c.traces == nil {
		return 0
	}
	return c.traces.Len()
}

// TraceCapacity returns the configured max_trace_events bound.
func (c *Client) TraceCapacity() int {
	if c == nil || c.traces == nil {
		return 0
	}
	return c.traces.Capacity()
}
