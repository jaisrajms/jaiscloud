package pubsub

import (
	"context"
	"sync"
	"time"

	"jaiscloud/internal/clock"
	pubsubcore "jaiscloud/internal/gcp/service/pubsub"
	pubsubstore "jaiscloud/internal/gcp/store/pubsub"
	"jaiscloud/internal/virtualtime"
)

// ackReconcileInterval is how often a subscription's ack state is reconciled
// against the message store. It is intentionally short: it is the upper bound on
// how long a message acked out of band (e.g. restored by Seek, or acked on a
// stream that has since gone away) can linger as a stale tombstone.
const ackReconcileInterval = 250 * time.Millisecond

// ackTombstoneTTL bounds how long an acknowledged message ID is remembered. A
// tombstone only has to outlive the window between a stream claiming a message
// and sending it, so a few seconds is plenty; the TTL exists purely to bound
// memory on a long-lived, high-throughput stream.
const ackTombstoneTTL = time.Minute

// RT-04 real-time exception: the ack-tombstone reconciler below is
// process-local bookkeeping (in-memory tombstones only, never persisted
// emulated resources). Its 250ms ticker and ackTombstoneTTL use real time in
// default mode. In virtual mode the ticker is suppressed/skipped and a slot
// fence suppresses reconciliation entirely (or serializes it as an idle
// transaction before BindSlot); reconciliation never performs persisted
// business mutations, only read-only store List plus local tombstone pruning.
//
// ackRegistry is the subscription-scoped authority for post-ack delivery state,
// shared by every StreamingPull stream on a subscription (and fed by the unary
// Acknowledge RPC). The message store deletes a message when it is acked, but a
// stream that already claimed the message into its send batch has a copy in
// memory. Without a shared, cross-stream view of "this message has been acked"
// two streams on the same subscription can both deliver it. The registry closes
// that window: any ack marks a tombstone by message ID, every stream drops
// tombstones from its next send batch, and a background reconciler keeps the
// tombstones honest against the store on a short poll interval (so a Seek that
// restores a message clears its tombstone) and bounds their lifetime.
//
// The registry is deliberately not per-stream — all streams on a subscription
// share one instance — while each stream keeps its own fast path (it still
// applies acks/modify-deadlines straight to the store and releases its local
// flow-control budget immediately).
//
// Scope and known limitations:
//   - The registry is fed by the gRPC service's ack paths (every StreamingPull
//     stream and the unary Acknowledge RPC). An ack that reaches the store via
//     another transport (REST) is not tombstoned synchronously; the stream's
//     claimed copy can therefore still be sent until the store's own
//     modify-deadline/ack-deadline state catches up. The task scope is ack
//     state across StreamingPull streams, which this covers.
//   - The ackId encodes the message's delivery version (base64url of
//     "subscription/messageID/deliveryVersion", advanced per claim and per
//     Seek). The unary Acknowledge and ModifyAckDeadline RPCs use it to reject a
//     superseded, expired, or Seek-invalidated ackId on an exactly-once
//     subscription (real GCP's contract: only the latest ackId is accepted, and
//     an expired one is INVALID_ARGUMENT). This registry's own
//     path — acks/modacks sent on a StreamingPull stream — validates the version
//     the same way and drops a superseded/expired id without mutating the live
//     delivery; it does not populate
//     StreamingPullResponse.acknowledge_confirmation.invalid_ack_ids (the
//     official clients resolve AckWithResult from the unary RPC's ErrorInfo
//     sidecar, so that confirmation surface is not exercised). Acking is still
//     guaranteed not to redeliver the message.
type ackRegistry struct {
	sub      string
	messages pubsubstore.Messages

	// guard routes tombstone map mutations through the virtual-time effect
	// boundary; nil-equivalent GuardSlot preserves default behavior.
	guard       *pubsubcore.GuardSlot
	virtualMode func() bool

	mu      sync.Mutex
	acked   map[string]time.Time // messageID -> wall time the tombstone was set
	refs    int                  // active StreamingPull streams
	running bool                 // reconcile loop goroutine active/stopping
	stop    chan struct{}
	stopped chan struct{}
}

func newAckRegistry(sub string, messages pubsubstore.Messages) *ackRegistry {
	return newAckRegistryWithHooks(sub, messages, nil)
}

func newAckRegistryWithHooks(sub string, messages pubsubstore.Messages, virtualMode func() bool) *ackRegistry {
	return &ackRegistry{
		sub:         sub,
		messages:    messages,
		guard:       pubsubcore.NewGuardSlot(),
		virtualMode: virtualMode,
		acked:       map[string]time.Time{},
	}
}

func (r *ackRegistry) isVirtualMode() bool {
	return r != nil && r.virtualMode != nil && r.virtualMode()
}

// acquire registers an active stream. The first stream starts the reconcile
// loop; the last one stops it. Start/stop are serialized so a rapid
// release/acquire cannot overlap two loops.
func (r *ackRegistry) acquire() {
	for {
		r.mu.Lock()
		if r.refs == 0 && r.running && r.stopped != nil {
			stopped := r.stopped
			r.mu.Unlock()
			<-stopped
			continue
		}
		r.refs++
		if r.refs == 1 && !r.isVirtualMode() {
			r.running = true
			r.stop = make(chan struct{})
			r.stopped = make(chan struct{})
			go r.loop(r.stop, r.stopped)
		}
		r.mu.Unlock()
		return
	}
}

// release deregisters an active stream and stops the reconcile loop only when
// the last stream leaves. The stop channel is closed under the lock (so only
// the final release can close it) and the loop is waited on outside the lock
// before another loop can start.
func (r *ackRegistry) release() {
	r.mu.Lock()
	if r.refs == 0 {
		r.mu.Unlock()
		return
	}
	r.refs--
	var stop, stopped chan struct{}
	if r.refs == 0 {
		stop = r.stop
		stopped = r.stopped
		r.stop = nil
		if stop != nil {
			close(stop)
		}
	}
	r.mu.Unlock()
	if stopped != nil {
		<-stopped
		r.mu.Lock()
		if r.stopped == stopped {
			r.running = false
		}
		r.mu.Unlock()
	}
}

// markAcked records that messageID has been acknowledged on this subscription
// (by any stream or the unary Acknowledge RPC). It is idempotent — ack IDs are
// deduplicated by the message they decode to, so a repeated ack is a no-op.
//
// Tombstones only matter while at least one stream can hold a claimed copy, so
// they are recorded only while a stream is active; with no active stream there
// is nothing to reconcile and the map would otherwise grow without bound on a
// unary Pull+Acknowledge workload (the reconcile loop is only running while
// streams are active, so it could not prune it either).
func (r *ackRegistry) markAcked(messageID string) {
	r.markAckedContext(context.Background(), messageID)
}

func (r *ackRegistry) markAckedContext(ctx context.Context, messageID string) {
	_ = r.guard.Mutate(ctx, "pubsub.ackRegistry.markAcked", func() error {
		r.mu.Lock()
		if r.refs > 0 {
			r.acked[messageID] = clock.RealNow()
		}
		r.mu.Unlock()
		return nil
	})
}

// isAcked reports whether messageID has already been acknowledged on this
// subscription and must therefore not be delivered again.
func (r *ackRegistry) isAcked(messageID string) bool {
	r.mu.Lock()
	_, ok := r.acked[messageID]
	r.mu.Unlock()
	return ok
}

// loop reconciles the ack state against the store until the last stream leaves.
// The ticker is the RT-04 process-local real-time exception and only exists in
// default (non-virtual) mode: acquire never starts it when virtual mode is
// active. In virtual mode deterministic poll-triggered guarded reconciliation in
// StreamingPull clears tombstones for Seek-restored messages.
func (r *ackRegistry) loop(stop, stopped chan struct{}) {
	defer close(stopped)
	t := time.NewTicker(ackReconcileInterval)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			if r.isVirtualMode() {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), longPollTimeout)
			_ = r.reconcileGuarded(ctx)
			cancel()
		}
	}
}

func (r *ackRegistry) reconcileGuarded(ctx context.Context) error {
	b := r.guard.Get()
	if b == nil {
		r.reconcile(ctx)
		return nil
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		r.reconcile(ctx)
		return nil
	}
	return b.Idle(ctx, "pubsub.ackRegistry.reconcile", func(idleCtx context.Context) error {
		r.reconcile(idleCtx)
		return nil
	})
}

// reconcile aligns the tombstone set with the authoritative store:
//
//   - a tombstoned message that is present in the store again (Seek restored it)
//     is deliverable, so its tombstone is cleared;
//   - tombstones older than ackTombstoneTTL are pruned to bound memory.
//
// It never resurrects a message that is merely absent from the store: absence is
// the normal state after an ack, and the stream fast path already applies the
// deletion to the store.
func (r *ackRegistry) reconcile(ctx context.Context) {
	if b := r.guard.Get(); b != nil && b.Fenced() {
		if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
			return
		}
	}
	live, err := r.messages.List(ctx, r.sub)
	if err != nil {
		return
	}
	present := make(map[string]pubsubstore.Message, len(live))
	for _, m := range live {
		present[m.MessageID] = m
	}
	now := clock.RealNow()
	_ = r.guard.Mutate(ctx, "pubsub.ackRegistry.reconcile", func() error {
		r.mu.Lock()
		defer r.mu.Unlock()
		for id, at := range r.acked {
			if m, ok := present[id]; ok {
				// A retained acked ordered message stays acked: keep its tombstone
				// so no stream redelivers it. Any other present message was restored
				// (Seek to a snapshot/time) and is deliverable again, so its stale
				// tombstone is dropped.
				if m.Acked {
					continue
				}
				delete(r.acked, id)
				continue
			}
			if now.Sub(at) > ackTombstoneTTL {
				delete(r.acked, id)
			}
		}
		return nil
	})
}

// ackCount returns the number of live tombstones (test/diagnostics helper).
func (r *ackRegistry) ackCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.acked)
}
