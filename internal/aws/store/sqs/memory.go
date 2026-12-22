package sqs

import (
	"context"
	"crypto/md5"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"sync"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/virtualtime"
)

const defaultRetentionSecs = 345600 // 4 days

// dedupEntry stores deduplication metadata for a FIFO message.
type dedupEntry struct {
	expiry    time.Time
	messageID string
}

// queueData holds per-queue messages and the configured retention period.
type queueData struct {
	messages      []*SQSMessage
	retentionSecs int
	account       string
	region        string
}

func (q *queueData) retention() int {
	if q.retentionSecs <= 0 {
		return defaultRetentionSecs
	}
	return q.retentionSecs
}

// MemoryMessageStore is an in-memory SQSMessageStore.
// Messages are stored in per-queue slices; FIFO ordering is preserved.
// A background goroutine removes expired messages every 10 seconds in default
// mode; in virtual mode it is stopped and retention/visibility/delay timers are
// driven by authority-dispatched wakes.
type MemoryMessageStore struct {
	mu     sync.Mutex
	queues map[string]*queueData // queueURL → queue state

	// FIFO deduplication: dedup key → entry (expiry + original messageID)
	dedup map[string]dedupEntry

	// FIFO sequence counter per queue
	seqCounter map[string]int64

	workerMu sync.Mutex
	cancel   context.CancelFunc
	wg       sync.WaitGroup

	guard *virtualtime.EffectBoundary

	defaultAccount string
	defaultRegion  string

	vtMu       sync.Mutex
	vt         sqsVirtualTimerClient
	timers     map[string]sqsVirtualTimerState
	handled    map[string]virtualtime.WakeResult
	handledSeq []string
	wakeMu     sync.Mutex
}

func NewMemoryMessageStore() *MemoryMessageStore {
	s := &MemoryMessageStore{
		queues:     make(map[string]*queueData),
		dedup:      make(map[string]dedupEntry),
		seqCounter: make(map[string]int64),
		timers:     make(map[string]sqsVirtualTimerState),
		handled:    make(map[string]virtualtime.WakeResult),
	}
	s.startRetentionWorker()
	return s
}

// NewMemoryMessageStoreWithEffectBoundary returns an empty store whose
// mutating paths run through guard. A nil guard preserves default behavior.
func NewMemoryMessageStoreWithEffectBoundary(guard *virtualtime.EffectBoundary) *MemoryMessageStore {
	s := NewMemoryMessageStore()
	s.SetEffectBoundary(guard)
	return s
}

// SetEffectBoundary attaches or clears the virtual-time guard. A nil guard
// preserves default behavior. Call before serving concurrent traffic.
func (s *MemoryMessageStore) SetEffectBoundary(boundary *virtualtime.EffectBoundary) {
	// Guard wiring setter: assigns only the boundary reference before serving
	// concurrent traffic (or when tests swap slot boundaries).
	s.guard = boundary
}

func (s *MemoryMessageStore) currentBoundary() *virtualtime.EffectBoundary {
	if s.guard != nil {
		return s.guard
	}
	s.vtMu.Lock()
	vt := s.vt
	s.vtMu.Unlock()
	if vt != nil {
		return vt.Boundary()
	}
	return nil
}

func (s *MemoryMessageStore) guardMutation(ctx context.Context, name string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.guard == nil {
		if b := s.currentBoundary(); b != nil {
			return b.Mutate(ctx, name, fn)
		}
		return fn()
	}
	return s.guard.Mutate(ctx, name, fn)
}

func (s *MemoryMessageStore) guardEffect(ctx context.Context, name string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.guard == nil {
		if b := s.currentBoundary(); b != nil {
			return b.Effect(ctx, name, fn)
		}
		return fn()
	}
	return s.guard.Effect(ctx, name, fn)
}

func (s *MemoryMessageStore) startRetentionWorker() {
	s.workerMu.Lock()
	defer s.workerMu.Unlock()
	if s.isVirtualMode() {
		return
	}
	if s.cancel != nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	if err := s.guardMutation(ctx, "sqs.MemoryMessageStore.startRetentionWorker", func() error {
		s.cancel = cancel
		return nil
	}); err != nil {
		cancel()
		return
	}
	s.wg.Add(1)
	go s.retentionWorker(ctx)
}

func (s *MemoryMessageStore) stopRetentionWorker() {
	s.workerMu.Lock()
	defer s.workerMu.Unlock()
	cancel := s.cancel
	if cancel == nil {
		return
	}
	cancel()
	s.wg.Wait()
	_ = s.guardMutation(context.Background(), "sqs.MemoryMessageStore.stopRetentionWorker", func() error {
		s.cancel = nil
		return nil
	})
}

func (s *MemoryMessageStore) retentionWorker(ctx context.Context) {
	defer s.wg.Done()
	// Real wall time: default-mode infrastructure cleanup ticker. In virtual
	// mode the worker is stopped and authority-dispatched wakes drive expiry.
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if s.isVirtualMode() {
				continue
			}
			_ = s.removeExpiredMessagesAt(context.Background(), clock.Now())
		}
	}
}

func (s *MemoryMessageStore) removeExpiredMessages() {
	_ = s.removeExpiredMessagesAt(context.Background(), clock.Now())
}

func (s *MemoryMessageStore) removeExpiredMessagesAt(ctx context.Context, now time.Time) error {
	now = now.UTC()
	return s.guardMutation(ctx, "sqs.MemoryMessageStore.removeExpiredMessages", func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, q := range s.queues {
			threshold := now.Add(-time.Duration(q.retention()) * time.Second)
			keep := q.messages[:0]
			for _, m := range q.messages {
				if m.SentAt.After(threshold) {
					keep = append(keep, m)
				}
			}
			q.messages = keep
		}
		for k, e := range s.dedup {
			if !e.expiry.After(now) {
				delete(s.dedup, k)
			}
		}
		return nil
	})
}

func getOrCreateQueue(s *MemoryMessageStore, queueURL string) *queueData {
	q, ok := s.queues[queueURL]
	if !ok {
		q = &queueData{}
		s.queues[queueURL] = q
	}
	return q
}

type memoryStateSnapshot struct {
	queues     map[string]*queueData
	dedup      map[string]dedupEntry
	seqCounter map[string]int64
}

func cloneMemoryState(s *MemoryMessageStore) memoryStateSnapshot {
	snap := memoryStateSnapshot{
		queues:     make(map[string]*queueData, len(s.queues)),
		dedup:      make(map[string]dedupEntry, len(s.dedup)),
		seqCounter: make(map[string]int64, len(s.seqCounter)),
	}
	for k, v := range s.dedup {
		snap.dedup[k] = v
	}
	for k, v := range s.seqCounter {
		snap.seqCounter[k] = v
	}
	for qurl, q := range s.queues {
		cp := &queueData{retentionSecs: q.retentionSecs, account: q.account, region: q.region, messages: make([]*SQSMessage, 0, len(q.messages))}
		for _, m := range q.messages {
			mc := *m
			if m.FirstReceivedAt != nil {
				t := *m.FirstReceivedAt
				mc.FirstReceivedAt = &t
			}
			cp.messages = append(cp.messages, &mc)
		}
		snap.queues[qurl] = cp
	}
	return snap
}

func restoreMemoryState(s *MemoryMessageStore, snap memoryStateSnapshot) {
	s.mu.Lock()
	s.queues = snap.queues
	s.dedup = snap.dedup
	s.seqCounter = snap.seqCounter
	s.mu.Unlock()
}

func (s *MemoryMessageStore) withMutationTx(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	b := s.currentBoundary()
	if b == nil {
		return fn(ctx)
	}
	// During an active slot fence keep the direct guard path so untracked
	// callers are rejected/poisoned by the guarded mutation itself and tracked
	// wake contexts remain accepted without entering Idle.
	if b.Fenced() {
		return fn(ctx)
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		return fn(ctx)
	}
	return b.Idle(ctx, name, fn)
}

func (s *MemoryMessageStore) syncAfterMutation(ctx context.Context, snap *memoryStateSnapshot, now time.Time) error {
	vt := s.virtualClient()
	if vt == nil || !sqsClientReady(vt) {
		return nil
	}
	if _, err := s.reconcileTimersWithClient(ctx, vt, now, nil); err != nil {
		if snap != nil {
			_ = s.guardMutation(ctx, "sqs.MemoryMessageStore.rollbackMutation", func() error {
				restoreMemoryState(s, *snap)
				return nil
			})
		}
		return err
	}
	return nil
}

func (s *MemoryMessageStore) Send(ctx context.Context, account, region string, msg SQSMessage) (dedupMessageID, sequenceNumber string, err error) {
	err = s.withMutationTx(ctx, "sqs.MemoryMessageStore.Send.tx", func(txCtx context.Context) error {
		var snap memoryStateSnapshot
		var localDedup, localSeq string
		if err := s.guardMutation(txCtx, "sqs.MemoryMessageStore.Send", func() error {
			s.mu.Lock()
			defer s.mu.Unlock()
			snap = cloneMemoryState(s)
			now := clock.Now().UTC()

			// FIFO deduplication: reject duplicates within 5-minute window.
			// Scope: "messageGroup" → key includes GroupID; default → queue-wide.
			if msg.DeduplicationID != "" {
				var dedupKey string
				if msg.DedupScope == "messageGroup" {
					dedupKey = msg.QueueURL + ":" + msg.GroupID + ":" + msg.DeduplicationID
				} else {
					dedupKey = msg.QueueURL + ":" + msg.DeduplicationID
				}
				if entry, ok := s.dedup[dedupKey]; ok && now.Before(entry.expiry) {
					localDedup = entry.messageID
					return nil
				}
				s.dedup[dedupKey] = dedupEntry{expiry: now.Add(5 * time.Minute), messageID: msg.MessageID}
			}

			// Assign FIFO sequence number
			if msg.GroupID != "" {
				s.seqCounter[msg.QueueURL]++
				msg.SequenceNumber = fmt.Sprintf("%020d", s.seqCounter[msg.QueueURL])
			}

			msg.MD5OfBody = fmt.Sprintf("%x", md5.Sum([]byte(msg.Body)))
			msg.ReceiptHandle = newHandle()

			// SQS stamps SentTimestamp on the broker side at accept time; the API
			// provides no way for callers to set it. Overwrite unconditionally so any
			// caller-supplied value is ignored, matching AWS semantics.
			msg.SentAt = now

			cp := msg // copy to avoid caller mutation
			q := getOrCreateQueue(s, msg.QueueURL)
			if q.account == "" {
				q.account = account
			}
			if q.region == "" {
				q.region = region
			}
			q.messages = append(q.messages, &cp)
			localSeq = msg.SequenceNumber
			return nil
		}); err != nil {
			return err
		}
		if localDedup == "" {
			if err := s.syncAfterMutation(txCtx, &snap, clock.Now().UTC()); err != nil {
				return err
			}
		}
		dedupMessageID, sequenceNumber = localDedup, localSeq
		return nil
	})
	return
}

func (s *MemoryMessageStore) Receive(ctx context.Context, account, region, queueURL string, maxMessages int, now time.Time) ([]SQSMessage, error) {
	now = now.UTC()
	var out []SQSMessage
	err := s.withMutationTx(ctx, "sqs.MemoryMessageStore.Receive.tx", func(txCtx context.Context) error {
		var result []SQSMessage
		var snap memoryStateSnapshot
		if err := s.guardMutation(txCtx, "sqs.MemoryMessageStore.Receive", func() error {
			s.mu.Lock()
			defer s.mu.Unlock()
			snap = cloneMemoryState(s)

			q := s.queues[queueURL]
			if q == nil {
				return nil
			}
			if q.account == "" {
				q.account = account
			}
			if q.region == "" {
				q.region = region
			}
			msgs := q.messages

			// FIFO: track in-flight groups to preserve ordering
			inFlightGroups := map[string]bool{}
			for _, m := range msgs {
				if m.GroupID != "" && !m.VisibleAt.IsZero() && now.Before(m.VisibleAt) {
					inFlightGroups[m.GroupID] = true
				}
			}

			for _, m := range msgs {
				if len(result) >= maxMessages {
					break
				}
				// Skip messages not yet visible (delayed or in-flight)
				if !m.DelayUntil.IsZero() && now.Before(m.DelayUntil) {
					continue
				}
				if !m.VisibleAt.IsZero() && now.Before(m.VisibleAt) {
					continue
				}
				// FIFO: skip if an earlier message in the same group is in-flight
				if m.GroupID != "" && inFlightGroups[m.GroupID] {
					continue
				}
				if !m.DelayUntil.IsZero() && !now.Before(m.DelayUntil) {
					m.DelayUntil = time.Time{}
				}

				// Assign a fresh receipt handle on each receive
				m.ReceiptHandle = newHandle()
				m.ReceiveCount++
				now2 := now
				if m.FirstReceivedAt == nil {
					m.FirstReceivedAt = &now2
				}
				// Temporarily mark as invisible (caller sets actual timeout via ChangeVisibility)
				m.VisibleAt = now.Add(30 * time.Second)

				if m.GroupID != "" {
					inFlightGroups[m.GroupID] = true
				}

				result = append(result, *m)
			}
			return nil
		}); err != nil {
			return err
		}
		if err := s.syncAfterMutation(txCtx, &snap, now); err != nil {
			return err
		}
		out = result
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *MemoryMessageStore) Delete(ctx context.Context, account, region, queueURL, receiptHandle string) error {
	return s.withMutationTx(ctx, "sqs.MemoryMessageStore.Delete.tx", func(txCtx context.Context) error {
		var snap memoryStateSnapshot
		found := false
		err := s.guardMutation(txCtx, "sqs.MemoryMessageStore.Delete", func() error {
			s.mu.Lock()
			defer s.mu.Unlock()
			snap = cloneMemoryState(s)
			q := s.queues[queueURL]
			if q == nil {
				return fmt.Errorf("receipt handle not found")
			}
			msgs := q.messages
			for i, m := range msgs {
				if m.ReceiptHandle == receiptHandle {
					q.messages = append(msgs[:i], msgs[i+1:]...)
					found = true
					return nil
				}
			}
			return fmt.Errorf("receipt handle not found")
		})
		if err != nil || !found {
			return err
		}
		return s.syncAfterMutation(txCtx, &snap, clock.Now().UTC())
	})
}

func (s *MemoryMessageStore) ChangeVisibility(ctx context.Context, account, region, queueURL, receiptHandle string, timeoutSec int, now time.Time) error {
	now = now.UTC()
	return s.withMutationTx(ctx, "sqs.MemoryMessageStore.ChangeVisibility.tx", func(txCtx context.Context) error {
		var snap memoryStateSnapshot
		found := false
		err := s.guardMutation(txCtx, "sqs.MemoryMessageStore.ChangeVisibility", func() error {
			s.mu.Lock()
			defer s.mu.Unlock()
			snap = cloneMemoryState(s)
			q := s.queues[queueURL]
			if q == nil {
				return fmt.Errorf("receipt handle not found")
			}
			for _, m := range q.messages {
				if m.ReceiptHandle == receiptHandle {
					if timeoutSec <= 0 {
						m.VisibleAt = time.Time{} // immediately visible
					} else {
						m.VisibleAt = now.Add(time.Duration(timeoutSec) * time.Second)
					}
					found = true
					return nil
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		if !found {
			return fmt.Errorf("receipt handle not found")
		}
		return s.syncAfterMutation(txCtx, &snap, now)
	})
}

func (s *MemoryMessageStore) Purge(ctx context.Context, account, region, queueURL string) error {
	return s.withMutationTx(ctx, "sqs.MemoryMessageStore.Purge.tx", func(txCtx context.Context) error {
		var snap memoryStateSnapshot
		if err := s.guardMutation(txCtx, "sqs.MemoryMessageStore.Purge", func() error {
			s.mu.Lock()
			defer s.mu.Unlock()
			snap = cloneMemoryState(s)
			if q := s.queues[queueURL]; q != nil {
				q.messages = nil
			}
			return nil
		}); err != nil {
			return err
		}
		return s.syncAfterMutation(txCtx, &snap, clock.Now().UTC())
	})
}

func (s *MemoryMessageStore) GetApproximateCounts(ctx context.Context, account, region, queueURL string, now time.Time) (visible, notVisible, delayed int, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	q := s.queues[queueURL]
	if q == nil {
		return
	}
	for _, m := range q.messages {
		if !m.DelayUntil.IsZero() && now.Before(m.DelayUntil) {
			delayed++
		} else if !m.VisibleAt.IsZero() && now.Before(m.VisibleAt) {
			notVisible++
		} else {
			visible++
		}
	}
	return
}

func (s *MemoryMessageStore) Peek(_ context.Context, _, _, queueURL string, offset, limit int) ([]SQSMessage, int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q := s.queues[queueURL]
	if q == nil {
		return nil, 0, nil
	}
	if limit <= 0 {
		limit = 100
	}
	msgs := q.messages
	total := len(msgs)
	if offset >= total {
		return nil, total, nil
	}
	end := offset + limit
	if end > total {
		end = total
	}
	result := make([]SQSMessage, end-offset)
	for i := range end - offset {
		result[i] = *msgs[offset+i]
	}
	return result, total, nil
}

func (s *MemoryMessageStore) SetQueueRetention(ctx context.Context, account, region, queueURL string, retentionSecs int) error {
	return s.withMutationTx(ctx, "sqs.MemoryMessageStore.SetQueueRetention.tx", func(txCtx context.Context) error {
		var snap memoryStateSnapshot
		if err := s.guardMutation(txCtx, "sqs.MemoryMessageStore.SetQueueRetention", func() error {
			s.mu.Lock()
			defer s.mu.Unlock()
			snap = cloneMemoryState(s)
			q := getOrCreateQueue(s, queueURL)
			q.retentionSecs = retentionSecs
			if q.account == "" {
				q.account = account
			}
			if q.region == "" {
				q.region = region
			}
			return nil
		}); err != nil {
			return err
		}
		return s.syncAfterMutation(txCtx, &snap, clock.Now().UTC())
	})
}

func (s *MemoryMessageStore) Reset(ctx context.Context) {
	_ = s.withMutationTx(ctx, "sqs.MemoryMessageStore.Reset.tx", func(txCtx context.Context) error {
		if err := s.guardMutation(txCtx, "sqs.MemoryMessageStore.Reset.preflight", func() error { return nil }); err != nil {
			return err
		}
		s.stopRetentionWorker()
		if err := s.resetVirtualTimers(txCtx); err != nil {
			return err
		}
		if err := s.guardMutation(txCtx, "sqs.MemoryMessageStore.Reset", func() error {
			s.mu.Lock()
			s.queues = make(map[string]*queueData)
			s.dedup = make(map[string]dedupEntry)
			s.seqCounter = make(map[string]int64)
			s.mu.Unlock()
			return nil
		}); err != nil {
			return err
		}
		if s.virtualClient() == nil {
			s.startRetentionWorker()
		}
		return nil
	})
}

func newHandle() string {
	return fmt.Sprintf("%x", rand.Int63())
}

// ─── Snapshotter ─────────────────────────────────────────────────────────────

type sqsDedupEntrySnap struct {
	Expiry    time.Time `json:"expiry"`
	MessageID string    `json:"message_id"`
}

type sqsQueueDataSnap struct {
	Messages      []*SQSMessage `json:"messages"`
	RetentionSecs int           `json:"retention_secs"`
}

type sqsMemSnap struct {
	Queues     map[string]*sqsQueueDataSnap `json:"queues"`
	Dedup      map[string]sqsDedupEntrySnap `json:"dedup"`
	SeqCounter map[string]int64             `json:"seq_counter"`
}

func (s *MemoryMessageStore) IsEmpty(_ context.Context) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, q := range s.queues {
		if len(q.messages) > 0 {
			return false, nil
		}
	}
	return true, nil
}

func (s *MemoryMessageStore) Snapshot(_ context.Context, w io.Writer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	dedup := make(map[string]sqsDedupEntrySnap, len(s.dedup))
	for k, v := range s.dedup {
		dedup[k] = sqsDedupEntrySnap{Expiry: v.expiry, MessageID: v.messageID}
	}
	queues := make(map[string]*sqsQueueDataSnap, len(s.queues))
	for k, v := range s.queues {
		queues[k] = &sqsQueueDataSnap{Messages: v.messages, RetentionSecs: v.retentionSecs}
	}
	return json.NewEncoder(w).Encode(sqsMemSnap{Queues: queues, Dedup: dedup, SeqCounter: s.seqCounter})
}

func (s *MemoryMessageStore) Restore(ctx context.Context, r io.Reader) error {
	var snap sqsMemSnap
	if err := json.NewDecoder(r).Decode(&snap); err != nil {
		return err
	}
	return s.withMutationTx(ctx, "sqs.MemoryMessageStore.Restore.tx", func(txCtx context.Context) error {
		var old memoryStateSnapshot
		err := s.guardMutation(txCtx, "sqs.MemoryMessageStore.Restore", func() error {
			s.mu.Lock()
			defer s.mu.Unlock()
			old = cloneMemoryState(s)
			queues := make(map[string]*queueData, len(snap.Queues))
			for k, v := range snap.Queues {
				if v == nil {
					continue
				}
				queues[k] = &queueData{messages: v.Messages, retentionSecs: v.RetentionSecs}
			}
			s.queues = queues
			dedup := make(map[string]dedupEntry, len(snap.Dedup))
			for k, v := range snap.Dedup {
				dedup[k] = dedupEntry{expiry: v.Expiry, messageID: v.MessageID}
			}
			s.dedup = dedup
			if snap.SeqCounter != nil {
				s.seqCounter = snap.SeqCounter
			} else {
				s.seqCounter = make(map[string]int64)
			}
			return nil
		})
		if err != nil {
			return err
		}
		if s.virtualClient() == nil {
			return nil
		}
		// Reconcile timers for restored messages; on failure restore prior state.
		return s.syncAfterMutation(txCtx, &old, clock.Now().UTC())
	})
}
