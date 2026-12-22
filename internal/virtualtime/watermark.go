package virtualtime

import (
	"context"
	"sort"
	"sync"
)

type watermarkEntry struct {
	asOf  uint64
	order uint64
	apply func() error
}

type watermarkWaiter struct {
	seq uint64
	ch  chan error
}

// WatermarkGate implements the protocol's as_of_sequence response-watermark
// rule: a mutation/ack response's state is not applied until the stream has
// applied events through its as_of_sequence. Responses do not consume stream
// sequence numbers; as_of_sequence is never treated as a stream cursor.
type WatermarkGate struct {
	applyMu    sync.Mutex
	mu         sync.Mutex
	last       uint64
	nextOrd    uint64
	maxPending int
	pending    []watermarkEntry
	waiters    []watermarkWaiter
}

// NewWatermarkGate creates a gate whose last applied stream sequence is initial
// (the attach snapshot_sequence) with no client-local pending cap.
func NewWatermarkGate(initial uint64) *WatermarkGate {
	return &WatermarkGate{last: initial}
}

// NewWatermarkGateWithLimit creates a gate with an explicit pending response
// backlog cap (<=0 means uncapped for standalone use).
func NewWatermarkGateWithLimit(initial uint64, maxPending int) *WatermarkGate {
	if maxPending < 0 {
		maxPending = 0
	}
	return &WatermarkGate{last: initial, maxPending: maxPending}
}

// SetMaxPending updates the pending response-state backlog cap.
func (g *WatermarkGate) SetMaxPending(maxPending int) {
	if maxPending < 0 {
		maxPending = 0
	}
	g.mu.Lock()
	g.maxPending = maxPending
	g.mu.Unlock()
}

// MaxPending returns the configured pending response-state cap (0 = uncapped).
func (g *WatermarkGate) MaxPending() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.maxPending
}

// LastApplied returns the last stream sequence applied by the gate.
func (g *WatermarkGate) LastApplied() uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.last
}

// PendingCount returns the number of buffered response-state applications.
func (g *WatermarkGate) PendingCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.pending)
}

// SetLastApplied advances the stream-applied sequence without flushing (used
// before side-effecting event hooks when the event's own state was applied).
func (g *WatermarkGate) SetLastApplied(seq uint64) error {
	g.mu.Lock()
	if seq < g.last {
		g.mu.Unlock()
		return &SequenceGapError{Expected: g.last + 1, Got: seq}
	}
	g.last = seq
	g.mu.Unlock()
	return g.flush()
}

// SubmitResponseState schedules apply to run once the stream has applied
// through asOf. If the watermark is already satisfied the callback runs
// synchronously before SubmitResponseState returns. Callbacks are applied in
// watermark order, never ahead of required stream events.
func (g *WatermarkGate) SubmitResponseState(asOf uint64, apply func() error) error {
	if apply == nil {
		return nil
	}
	g.mu.Lock()
	if g.maxPending > 0 && len(g.pending) >= g.maxPending {
		g.mu.Unlock()
		return &Error{
			Code:    CodeBacklogLimit,
			Message: "response watermark backlog limit exceeded",
			Kind:    OpSlot,
		}
	}
	g.nextOrd++
	entry := watermarkEntry{asOf: asOf, order: g.nextOrd, apply: apply}
	g.pending = append(g.pending, entry)
	g.mu.Unlock()
	if asOf <= g.LastApplied() {
		if err := g.flush(); err != nil {
			g.notifyWaiters(err)
			return err
		}
		g.notifyWaiters(nil)
	}
	return nil
}

// ApplyThrough records that stream events through seq have been applied and
// flushes any response states whose watermark is now reached.
func (g *WatermarkGate) ApplyThrough(seq uint64) error {
	g.mu.Lock()
	if seq > g.last {
		g.last = seq
	}
	g.mu.Unlock()
	if err := g.flush(); err != nil {
		g.notifyWaiters(err)
		return err
	}
	g.notifyWaiters(nil)
	return nil
}

// ResetSnapshot resets the watermark to a fresh attach/status snapshot
// sequence. Buffered response states whose watermark is covered by the snapshot
// are applied; later ones remain pending for their stream events.
func (g *WatermarkGate) ResetSnapshot(seq uint64) error {
	g.mu.Lock()
	g.last = seq
	g.mu.Unlock()
	if err := g.flush(); err != nil {
		return err
	}
	g.notifyWaiters(nil)
	return nil
}

// DropPending discards buffered response states (used when an incarnation change
// or resync makes old response state inapplicable). Waiting callers receive
// err.
func (g *WatermarkGate) DropPending(err error) {
	if err == nil {
		err = NewError(CodeResyncRequired, "response state superseded by resync")
	}
	g.mu.Lock()
	g.pending = nil
	waiters := g.waiters
	g.waiters = nil
	g.mu.Unlock()
	for _, w := range waiters {
		select {
		case w.ch <- err:
		default:
		}
		close(w.ch)
	}
}

// flush applies all pending entries whose watermark is <= last, in
// (as_of_sequence, submission order) order.
func (g *WatermarkGate) flush() error {
	g.applyMu.Lock()
	defer g.applyMu.Unlock()
	for {
		g.mu.Lock()
		last := g.last
		idx := -1
		for i := range g.pending {
			if g.pending[i].asOf <= last {
				if idx == -1 ||
					g.pending[i].asOf < g.pending[idx].asOf ||
					(g.pending[i].asOf == g.pending[idx].asOf && g.pending[i].order < g.pending[idx].order) {
					idx = i
				}
			}
		}
		if idx == -1 {
			g.mu.Unlock()
			return nil
		}
		entry := g.pending[idx]
		g.pending = append(g.pending[:idx], g.pending[idx+1:]...)
		g.mu.Unlock()
		if err := entry.apply(); err != nil {
			return err
		}
	}
}

func (g *WatermarkGate) notifyWaiters(err error) {
	g.mu.Lock()
	last := g.last
	// Only notify once all ready entries have actually been applied.
	ready := true
	for _, e := range g.pending {
		if e.asOf <= last {
			ready = false
			break
		}
	}
	if !ready && err == nil {
		g.mu.Unlock()
		return
	}
	var keep []watermarkWaiter
	var fire []watermarkWaiter
	for _, w := range g.waiters {
		if err != nil || w.seq <= last {
			fire = append(fire, w)
		} else {
			keep = append(keep, w)
		}
	}
	g.waiters = keep
	g.mu.Unlock()
	for _, w := range fire {
		select {
		case w.ch <- err:
		default:
		}
		close(w.ch)
	}
}

// Wait blocks until the stream has applied through asOf and any buffered
// response state at or below that watermark has been applied.
func (g *WatermarkGate) Wait(ctx context.Context, asOf uint64) error {
	g.mu.Lock()
	last := g.last
	allReady := true
	for _, e := range g.pending {
		if e.asOf <= last {
			allReady = false
			break
		}
	}
	if asOf <= last && allReady {
		g.mu.Unlock()
		return nil
	}
	ch := make(chan error, 1)
	g.waiters = append(g.waiters, watermarkWaiter{seq: asOf, ch: ch})
	g.mu.Unlock()
	select {
	case err := <-ch:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// sortedPendingAsOf returns pending watermarks in sorted order (diagnostics).
func (g *WatermarkGate) sortedPendingAsOf() []uint64 {
	g.mu.Lock()
	out := make([]uint64, 0, len(g.pending))
	for _, e := range g.pending {
		out = append(out, e.asOf)
	}
	g.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}
