// Package scheduler implements the EventBridge cron/rate rule scheduler.
package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/robfig/cron/v3"
	"jaiscloud/internal/aws/provider/events/targets"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/virtualtime"
)

// EventBridge virtual-time timer identity. The timer id is deterministic for a
// rule (and, for subsequent occurrences registered during a wake, includes the
// due instant so the in-flight dispatched timer id remains unique until its ack
// makes it terminal).
const (
	virtualTimerOwnerID = "aws-eventbridge"
	virtualTimerKind    = "eventbridge-rule"
	virtualTimerPrefix  = "aws-eventbridge/"
	maxHandledWakes     = 1024
)

// HandlerCtx carries the identity context for background goroutines.
type HandlerCtx struct {
	Cloud     string
	Region    string
	AccountID string
}

type targetRef struct {
	Target targets.Target
}

type entry struct {
	ruleARN      string
	schedule     cron.Schedule
	scheduleExpr string
	hctx         HandlerCtx
	targets      []targetRef
	nextFire     time.Time
	index        int

	// Virtual-time timer registration state. Empty in default wall mode.
	timerID    string
	timerLease string
}

type minHeap []*entry

func heapLess(a, b *entry) bool { return a.nextFire.Before(b.nextFire) }

func heapSwap(h minHeap, i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

func heapUp(h minHeap, j int) {
	for {
		i := (j - 1) / 2
		if i == j || !heapLess(h[j], h[i]) {
			return
		}
		heapSwap(h, i, j)
		j = i
	}
}

func heapDown(h minHeap, i0, n int) bool {
	i := i0
	for {
		j1 := 2*i + 1
		if j1 >= n || j1 < 0 {
			break
		}
		j := j1
		if j2 := j1 + 1; j2 < n && heapLess(h[j2], h[j1]) {
			j = j2
		}
		if !heapLess(h[j], h[i]) {
			break
		}
		heapSwap(h, i, j)
		i = j
	}
	return i > i0
}

func heapPush(h *minHeap, e *entry) {
	e.index = len(*h)
	*h = append(*h, e)
	heapUp(*h, len(*h)-1)
}

func heapPop(h *minHeap) *entry {
	n := len(*h) - 1
	heapSwap(*h, 0, n)
	heapDown(*h, 0, n)
	e := (*h)[n]
	(*h)[n] = nil
	*h = (*h)[:n]
	e.index = -1
	return e
}

func heapRemove(h *minHeap, i int) *entry {
	if i < 0 || i >= len(*h) {
		return nil
	}
	n := len(*h) - 1
	if n != i {
		heapSwap(*h, i, n)
		if !heapDown(*h, i, n) {
			heapUp(*h, i)
		}
	}
	e := (*h)[n]
	(*h)[n] = nil
	*h = (*h)[:n]
	e.index = -1
	return e
}

func heapFix(h minHeap, i int) {
	if i < 0 || i >= len(h) {
		return
	}
	if !heapDown(h, i, len(h)) {
		heapUp(h, i)
	}
}

// Dispatcher is the interface used by the scheduler to deliver events.
type Dispatcher interface {
	Send(ctx context.Context, t targets.Target, envelope map[string]any) error
}

// Scheduler fires EventBridge rules on cron/rate schedules.
type Scheduler struct {
	mu         sync.Mutex
	wakeMu     sync.Mutex
	entries    map[string]*entry
	heap       minHeap
	timers     map[string]string // virtual timer id -> rule ARN
	handled    map[string]virtualtime.WakeResult
	handledSeq []string
	dispatcher Dispatcher
	changed    chan struct{}

	vtimer   *virtualtime.Client
	guard    *virtualtime.EffectBoundary
	timerSeq atomic.Uint64
}

// New constructs a Scheduler.
func New(dispatcher Dispatcher) *Scheduler {
	return &Scheduler{
		entries:    make(map[string]*entry),
		timers:     make(map[string]string),
		handled:    make(map[string]virtualtime.WakeResult),
		dispatcher: dispatcher,
		changed:    make(chan struct{}, 1),
	}
}

// SetVirtualTimer attaches or clears the virtual-time timer client. A nil
// client restores the default wall-clock scheduler behavior.
func (s *Scheduler) SetVirtualTimer(client *virtualtime.Client) {
	s.mu.Lock()
	old := s.vtimer
	if old == client {
		s.mu.Unlock()
		return
	}
	var oldTimerIDs []string
	if old != nil {
		for id := range s.timers {
			oldTimerIDs = append(oldTimerIDs, id)
		}
		for _, e := range s.entries {
			e.timerID = ""
			e.timerLease = ""
		}
		s.timers = make(map[string]string)
	}
	s.vtimer = client
	s.mu.Unlock()
	if old != nil {
		for _, id := range oldTimerIDs {
			_, _ = old.CancelTimer(context.Background(), id)
		}
	}
	s.notify()
}

// SetEffectBoundary attaches or clears the virtual-time guard for scheduler
// internal state. A nil boundary preserves default behavior.
func (s *Scheduler) SetEffectBoundary(boundary *virtualtime.EffectBoundary) {
	s.mu.Lock()
	s.guard = boundary
	s.mu.Unlock()
}

func (s *Scheduler) virtualClient() *virtualtime.Client {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.vtimer
}

func (s *Scheduler) guardMutation(ctx context.Context, name string, fn func() error) error {
	if s.guard == nil {
		return fn()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return s.guard.Mutate(ctx, name, fn)
}

func (s *Scheduler) guardEffect(ctx context.Context, name string, fn func() error) error {
	if s.guard == nil {
		return fn()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return s.guard.Effect(ctx, name, fn)
}

// Add registers or replaces a scheduled rule.
func (s *Scheduler) Add(ruleARN, expr string, hctx HandlerCtx, tgts []targets.Target) error {
	sched, err := parseSchedule(expr)
	if err != nil {
		return err
	}
	now := clock.Now()
	refs := make([]targetRef, len(tgts))
	for i, t := range tgts {
		refs[i] = targetRef{Target: t}
	}
	e := &entry{
		ruleARN:      ruleARN,
		schedule:     sched,
		scheduleExpr: expr,
		hctx:         hctx,
		targets:      refs,
		nextFire:     sched.Next(now),
	}

	// Preflight the guarded boundary so an untracked mutation during a virtual
	// slot is rejected before any authority-side timer is registered.
	if err := s.guardMutation(context.Background(), "scheduler.Scheduler.Add", func() error { return nil }); err != nil {
		return err
	}

	s.mu.Lock()
	old := s.entries[ruleARN]
	var oldEntry entry
	if old != nil {
		oldEntry = *old
	}
	vt := s.vtimer
	s.mu.Unlock()
	oldExists := old != nil

	if vt != nil {
		reuse := oldExists && oldEntry.timerID != "" &&
			oldEntry.scheduleExpr == expr && oldEntry.hctx == hctx && oldEntry.nextFire.Equal(e.nextFire)
		if reuse {
			e.timerID = oldEntry.timerID
			e.timerLease = oldEntry.timerLease
		} else {
			// Register the replacement under a fresh timer id while the old
			// timer is still active. The old timer is only canceled after the
			// new registration succeeds.
			timerID := chooseVirtualReplacementTimerID(ruleARN, e.nextFire, oldEntry.timerID)
			req, err := s.newVirtualTimerRequest(ruleARN, expr, hctx, e.nextFire, timerID)
			if err != nil {
				return err
			}
			resp, err := vt.RegisterTimer(context.Background(), req)
			if err != nil {
				return err
			}
			e.timerID = timerID
			if resp != nil {
				if resp.Timer.TimerID != "" {
					e.timerID = resp.Timer.TimerID
				}
				if resp.LeaseToken != "" {
					e.timerLease = resp.LeaseToken
				} else {
					e.timerLease = resp.Timer.LeaseToken
				}
			}
		}
	}

	if err := s.commitAddEntry(ruleARN, e); err != nil {
		if vt != nil && e.timerID != "" && (!oldExists || oldEntry.timerID != e.timerID) {
			_ = cancelVirtualTimerWithRetry(context.Background(), vt, e.timerID, 2)
		}
		return err
	}

	if vt != nil && oldExists && oldEntry.timerID != "" && oldEntry.timerID != e.timerID {
		if _, err := vt.CancelTimer(context.Background(), oldEntry.timerID); err != nil {
			// Compensation: cancel the newly registered timer and restore the
			// previous local entry so the old authority timer stays active and
			// consistent with scheduler state.
			if rerr := cancelVirtualTimerWithRetry(context.Background(), vt, e.timerID, 2); rerr != nil {
				return fmt.Errorf("scheduler: cancel superseded timer %q: %v (rollback of replacement timer %q failed: %v)", oldEntry.timerID, err, e.timerID, rerr)
			}
			if rerr := s.restoreEntrySnapshot(ruleARN, &oldEntry); rerr != nil {
				return fmt.Errorf("scheduler: cancel superseded timer %q: %v (restore local rule failed: %v)", oldEntry.timerID, err, rerr)
			}
			return fmt.Errorf("scheduler: cancel superseded timer %q: %w", oldEntry.timerID, err)
		}
	}
	s.notify()
	return nil
}

func (s *Scheduler) commitAddEntry(ruleARN string, e *entry) error {
	return s.guardMutation(context.Background(), "scheduler.Scheduler.Add", func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		if prev, ok := s.entries[ruleARN]; ok {
			heapRemove(&s.heap, prev.index)
			if prev.timerID != "" && prev.timerID != e.timerID && s.timers != nil {
				if owner, ok := s.timers[prev.timerID]; ok && owner == ruleARN {
					delete(s.timers, prev.timerID)
				}
			}
		}
		s.entries[ruleARN] = e
		heapPush(&s.heap, e)
		if e.timerID != "" {
			if s.timers == nil {
				s.timers = make(map[string]string)
			}
			s.timers[e.timerID] = ruleARN
		}
		return nil
	})
}

func (s *Scheduler) restoreEntrySnapshot(ruleARN string, old *entry) error {
	restored := *old
	restored.targets = append([]targetRef(nil), old.targets...)
	restored.index = 0
	return s.guardMutation(context.Background(), "scheduler.Scheduler.Add.rollback", func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		if cur, ok := s.entries[ruleARN]; ok {
			heapRemove(&s.heap, cur.index)
			if cur.timerID != "" && cur.timerID != restored.timerID && s.timers != nil {
				if owner, ok := s.timers[cur.timerID]; ok && owner == ruleARN {
					delete(s.timers, cur.timerID)
				}
			}
		}
		s.entries[ruleARN] = &restored
		heapPush(&s.heap, &restored)
		if restored.timerID != "" {
			if s.timers == nil {
				s.timers = make(map[string]string)
			}
			s.timers[restored.timerID] = ruleARN
		}
		return nil
	})
}

func cancelVirtualTimerWithRetry(ctx context.Context, vt *virtualtime.Client, timerID string, attempts int) error {
	if attempts < 1 {
		attempts = 1
	}
	var last error
	for i := 0; i < attempts; i++ {
		if _, err := vt.CancelTimer(ctx, timerID); err == nil {
			return nil
		} else {
			last = err
		}
	}
	if last == nil {
		last = fmt.Errorf("cancel timer %q failed", timerID)
	}
	return last
}

// TickNow synchronously evaluates all pending rules against clock.Now() and
// fires any that are overdue. Used by POST /_jaiscloud/eb-tick for deterministic testing.
// In virtual mode, due work is driven exclusively by authority wake dispatch.
func (s *Scheduler) TickNow(ctx context.Context) {
	if s.virtualClient() != nil {
		return
	}
	s.fire(ctx)
}

// Reset clears all scheduled entries, stopping any pending fires.
// In virtual mode, a rule is removed only after its timer cancellation
// succeeds; rules whose cancellation fails remain scheduled and registered
// (partial fail-closed reset) so local and authority timer state stay consistent.
func (s *Scheduler) Reset() {
	if err := s.guardMutation(context.Background(), "scheduler.Scheduler.Reset", func() error { return nil }); err != nil {
		return
	}
	type resetTarget struct {
		ruleARN string
		timerID string
	}
	s.mu.Lock()
	vt := s.vtimer
	var targets []resetTarget
	if vt != nil {
		seen := make(map[string]bool)
		for _, e := range s.entries {
			key := e.ruleARN + "\x00" + e.timerID
			if !seen[key] {
				seen[key] = true
				targets = append(targets, resetTarget{ruleARN: e.ruleARN, timerID: e.timerID})
			}
		}
		for id, ruleARN := range s.timers {
			key := ruleARN + "\x00" + id
			if !seen[key] {
				seen[key] = true
				targets = append(targets, resetTarget{ruleARN: ruleARN, timerID: id})
			}
		}
	}
	s.mu.Unlock()

	if vt == nil {
		_ = s.guardMutation(context.Background(), "scheduler.Scheduler.Reset", func() error {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.entries = make(map[string]*entry)
			s.heap = nil
			s.timers = make(map[string]string)
			s.handled = make(map[string]virtualtime.WakeResult)
			s.handledSeq = nil
			return nil
		})
		s.notify()
		return
	}

	sort.Slice(targets, func(i, j int) bool {
		if targets[i].ruleARN != targets[j].ruleARN {
			return targets[i].ruleARN < targets[j].ruleARN
		}
		return targets[i].timerID < targets[j].timerID
	})
	type canceledTarget struct {
		ruleARN string
		timerID string
	}
	var canceled []canceledTarget
	for _, t := range targets {
		if t.timerID == "" {
			canceled = append(canceled, canceledTarget{ruleARN: t.ruleARN})
			continue
		}
		if _, err := vt.CancelTimer(context.Background(), t.timerID); err != nil {
			// Fail-closed for this rule: keep its local entry and timer mapping
			// so the still-active authority timer remains scheduled.
			continue
		}
		canceled = append(canceled, canceledTarget{ruleARN: t.ruleARN, timerID: t.timerID})
	}

	_ = s.guardMutation(context.Background(), "scheduler.Scheduler.Reset", func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, ct := range canceled {
			if ct.timerID != "" && s.timers != nil {
				if owner, ok := s.timers[ct.timerID]; ok && owner == ct.ruleARN {
					delete(s.timers, ct.timerID)
				}
			}
			if cur, ok := s.entries[ct.ruleARN]; ok && (ct.timerID == "" || cur.timerID == ct.timerID) {
				heapRemove(&s.heap, cur.index)
				delete(s.entries, ct.ruleARN)
			}
		}
		if len(s.heap) == 0 {
			s.heap = nil
		}
		s.handled = make(map[string]virtualtime.WakeResult)
		s.handledSeq = nil
		return nil
	})
	s.notify()
}

// ResetVirtualState cancels every authority-dispatched virtual timer and
// clears scheduler entries, timers, handled-wake state, and the heap. It is
// transactional: a cancel failure restores already-canceled timers and leaves
// local state intact, returning the error. The default wall-clock Reset
// behavior is unchanged.
func (s *Scheduler) ResetVirtualState(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.wakeMu.Lock()
	defer s.wakeMu.Unlock()
	run := func(idleCtx context.Context) error {
		if err := s.guardMutation(idleCtx, "scheduler.Scheduler.ResetVirtualState", func() error { return nil }); err != nil {
			return err
		}
		type resetTarget struct {
			ruleARN  string
			timerID  string
			entry    entry
			hasEntry bool
		}
		s.mu.Lock()
		vt := s.vtimer
		seen := map[string]bool{}
		var targets []resetTarget
		for _, e := range s.entries {
			key := e.ruleARN + "\x00" + e.timerID
			if seen[key] {
				continue
			}
			seen[key] = true
			targets = append(targets, resetTarget{ruleARN: e.ruleARN, timerID: e.timerID, entry: *e, hasEntry: true})
		}
		for id, ruleARN := range s.timers {
			key := ruleARN + "\x00" + id
			if seen[key] {
				continue
			}
			seen[key] = true
			targets = append(targets, resetTarget{ruleARN: ruleARN, timerID: id})
		}
		s.mu.Unlock()
		sort.Slice(targets, func(i, j int) bool {
			if targets[i].timerID != targets[j].timerID {
				return targets[i].timerID < targets[j].timerID
			}
			return targets[i].ruleARN < targets[j].ruleARN
		})
		restoreCanceled := func(canceled []resetTarget) error {
			if vt == nil {
				return nil
			}
			var errs []error
			for i := len(canceled) - 1; i >= 0; i-- {
				t := canceled[i]
				if t.timerID == "" || !t.hasEntry {
					continue
				}
				e := t.entry
				req, err := s.newVirtualTimerRequest(e.ruleARN, e.scheduleExpr, e.hctx, e.nextFire, t.timerID)
				if err != nil {
					errs = append(errs, fmt.Errorf("scheduler: restore timer request %s: %w", t.timerID, err))
					continue
				}
				resp, err := vt.RegisterTimer(idleCtx, req)
				if err != nil {
					errs = append(errs, fmt.Errorf("scheduler: restore timer %s: %w", t.timerID, err))
					continue
				}
				timerID, lease := t.timerID, ""
				if resp != nil {
					if resp.Timer.TimerID != "" {
						timerID = resp.Timer.TimerID
					}
					if resp.LeaseToken != "" {
						lease = resp.LeaseToken
					} else {
						lease = resp.Timer.LeaseToken
					}
				}
				if err := s.guardMutation(idleCtx, "scheduler.Scheduler.ResetVirtualState.restore", func() error {
					s.mu.Lock()
					defer s.mu.Unlock()
					if cur, ok := s.entries[t.ruleARN]; ok {
						cur.timerID = timerID
						cur.timerLease = lease
						if s.timers == nil {
							s.timers = make(map[string]string)
						}
						s.timers[timerID] = t.ruleARN
					}
					return nil
				}); err != nil {
					errs = append(errs, err)
				}
			}
			return errors.Join(errs...)
		}
		var canceled []resetTarget
		if vt != nil {
			for _, t := range targets {
				if t.timerID == "" {
					continue
				}
				if _, err := vt.CancelTimer(idleCtx, t.timerID); err != nil {
					return errors.Join(fmt.Errorf("scheduler: reset cancel virtual timer %s: %w", t.timerID, err), restoreCanceled(canceled))
				}
				canceled = append(canceled, t)
			}
		}
		if err := s.guardMutation(idleCtx, "scheduler.Scheduler.ResetVirtualState", func() error {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.entries = make(map[string]*entry)
			s.heap = nil
			s.timers = make(map[string]string)
			s.handled = make(map[string]virtualtime.WakeResult)
			s.handledSeq = nil
			return nil
		}); err != nil {
			return errors.Join(err, restoreCanceled(canceled))
		}
		s.notify()
		return nil
	}
	if boundary := func() *virtualtime.EffectBoundary {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.guard != nil {
			return s.guard
		}
		if s.vtimer != nil {
			return s.vtimer.Boundary()
		}
		return nil
	}(); boundary != nil {
		if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok && !boundary.Fenced() {
			return boundary.Idle(ctx, "scheduler.Scheduler.ResetVirtualState", run)
		}
	}
	return run(ctx)
}

// Remove deregisters a scheduled rule.
// In virtual mode, cancellation happens before local removal and fails closed:
// if CancelTimer fails, the rule and its authority timer remain active together.
func (s *Scheduler) Remove(ruleARN string) {
	if err := s.guardMutation(context.Background(), "scheduler.Scheduler.Remove", func() error { return nil }); err != nil {
		return
	}
	s.mu.Lock()
	var timerID string
	if e, ok := s.entries[ruleARN]; ok {
		timerID = e.timerID
	}
	vt := s.vtimer
	s.mu.Unlock()

	if vt != nil && timerID != "" {
		if _, err := vt.CancelTimer(context.Background(), timerID); err != nil {
			// Fail-closed: keep the local rule and registered timer intact.
			return
		}
	}
	_ = s.guardMutation(context.Background(), "scheduler.Scheduler.Remove", func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		if e, ok := s.entries[ruleARN]; ok {
			if vt != nil && timerID != "" && e.timerID != timerID {
				// A concurrent update superseded this timer; leave the new rule.
				return nil
			}
			heapRemove(&s.heap, e.index)
			delete(s.entries, ruleARN)
			if e.timerID != "" && s.timers != nil {
				if owner, ok := s.timers[e.timerID]; ok && owner == ruleARN {
					delete(s.timers, e.timerID)
				}
			}
		}
		return nil
	})
	s.notify()
}

func (s *Scheduler) notify() {
	select {
	case s.changed <- struct{}{}:
	default:
	}
}

// Run implements workers.Worker — blocks until ctx is cancelled.
func (s *Scheduler) Run(ctx context.Context) {
	if s.virtualClient() != nil {
		return
	}
	for {
		if s.virtualClient() != nil {
			return
		}
		s.mu.Lock()
		var delay time.Duration
		if len(s.heap) == 0 {
			delay = time.Hour
		} else {
			delay = s.heap[0].nextFire.Sub(clock.Now())
		}
		s.mu.Unlock()

		if delay < 0 {
			delay = 0
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-s.changed:
			timer.Stop()
			continue
		case <-timer.C:
			if s.virtualClient() != nil {
				return
			}
			s.fire(ctx)
		}
	}
}

func (s *Scheduler) fire(ctx context.Context) {
	now := clock.Now()
	for {
		var (
			ruleARN    string
			hctx       HandlerCtx
			tgts       []targetRef
			dispatched bool
		)
		err := s.guardMutation(ctx, "scheduler.Scheduler.fire", func() error {
			s.mu.Lock()
			defer s.mu.Unlock()
			if len(s.heap) == 0 || s.heap[0].nextFire.After(now) {
				return nil
			}
			e := heapPop(&s.heap)
			e.nextFire = e.schedule.Next(now)
			heapPush(&s.heap, e)
			hctx = e.hctx
			tgts = e.targets
			ruleARN = e.ruleARN
			dispatched = true
			return nil
		})
		if err != nil || !dispatched {
			return
		}

		envelope := buildScheduledEventEnvelope(hctx, now)
		for _, ref := range tgts {
			go func(t targets.Target, ruleARN string) {
				t.SourceArn = ruleARN
				_ = s.dispatcher.Send(ctx, t, envelope)
			}(ref.Target, ruleARN)
		}
	}
}

type virtualTimerPayload struct {
	RuleARN   string `json:"ruleARN"`
	NextFire  string `json:"nextFire"`
	Schedule  string `json:"schedule"`
	Region    string `json:"region,omitempty"`
	AccountID string `json:"accountID,omitempty"`
}

func virtualBaseTimerID(ruleARN string) string {
	return virtualTimerPrefix + ruleARN
}

func virtualOccurrenceTimerID(ruleARN string, due time.Time) string {
	return virtualBaseTimerID(ruleARN) + "/" + strconv.FormatInt(due.UTC().UnixNano(), 10)
}

func chooseVirtualReplacementTimerID(ruleARN string, due time.Time, oldTimerID string) string {
	base := virtualBaseTimerID(ruleARN)
	if oldTimerID == "" || oldTimerID != base {
		return base
	}
	return virtualOccurrenceTimerID(ruleARN, due)
}

func (s *Scheduler) newVirtualTimerRequest(ruleARN, expr string, hctx HandlerCtx, due time.Time, timerID string) (virtualtime.TimerRegisterRequest, error) {
	payload, err := json.Marshal(virtualTimerPayload{
		RuleARN:   ruleARN,
		NextFire:  due.UTC().Format(time.RFC3339Nano),
		Schedule:  expr,
		Region:    hctx.Region,
		AccountID: hctx.AccountID,
	})
	if err != nil {
		return virtualtime.TimerRegisterRequest{}, err
	}
	seq := s.timerSeq.Add(1)
	return virtualtime.TimerRegisterRequest{
		TimerID:        timerID,
		IdempotencyKey: fmt.Sprintf("%s/%d/%d", timerID, due.UTC().UnixNano(), seq),
		OwnerID:        virtualTimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(due),
		Kind:           virtualTimerKind,
		Payload:        payload,
	}, nil
}

func virtualWakeKey(wake virtualtime.WakeEvent) string {
	if wake.WakeID != "" {
		return wake.SlotID + "|" + wake.WakeID + "|" + wake.TimerID + "|" + wake.LeaseToken
	}
	return wake.SlotID + "|" + wake.TimerID + "|" + wake.LeaseToken + "|" + wake.DueTime.UTC().Format(time.RFC3339Nano)
}

func recordHandledLocked(s *Scheduler, key string, res virtualtime.WakeResult) {
	if s.handled == nil {
		s.handled = make(map[string]virtualtime.WakeResult)
	}
	if _, ok := s.handled[key]; ok {
		return
	}
	s.handled[key] = res
	s.handledSeq = append(s.handledSeq, key)
	for len(s.handledSeq) > maxHandledWakes {
		oldest := s.handledSeq[0]
		s.handledSeq = s.handledSeq[1:]
		delete(s.handled, oldest)
	}
}

func incompleteWakeResult(message string, cause error) virtualtime.WakeResult {
	if cause != nil {
		if message == "" {
			message = cause.Error()
		} else {
			message += ": " + cause.Error()
		}
	}
	return virtualtime.WakeResult{
		Result: virtualtime.AckIncomplete,
		Error:  &virtualtime.AckError{Code: string(virtualtime.CodeIncomplete), Message: message},
	}
}

// HandleVirtualWake executes one authority-dispatched wake inside the tracked
// active-slot context. It delivers the scheduled event synchronously (so all
// effects settle before ack), advances the rule's nextFire from the slot time,
// and registers the next virtual timer before returning.
func (s *Scheduler) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	// The protocol requires a participant to serialize its own wakes even if a
	// duplicate delivery arrives concurrently.
	s.wakeMu.Lock()
	defer s.wakeMu.Unlock()

	key := virtualWakeKey(wake)

	s.mu.Lock()
	if rec, ok := s.handled[key]; ok {
		s.mu.Unlock()
		return rec, nil
	}
	ruleARN, ok := s.timers[wake.TimerID]
	var e *entry
	if ok {
		e = s.entries[ruleARN]
	}
	if !ok || e == nil {
		// Removed/unknown rule: idempotent no-op, no delivery.
		s.mu.Unlock()
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	timerID := e.timerID
	lease := e.timerLease
	nextFire := e.nextFire
	sched := e.schedule
	expr := e.scheduleExpr
	hctx := e.hctx
	tgts := append([]targetRef(nil), e.targets...)
	vt := s.vtimer
	s.mu.Unlock()

	if timerID != wake.TimerID {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	if lease != "" && wake.LeaseToken != "" && lease != wake.LeaseToken {
		// Stale lease from a replaced timer: no-op without duplicate delivery.
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	if !wake.DueTime.Time.IsZero() && !nextFire.IsZero() && !wake.DueTime.Time.Equal(nextFire) {
		// Already advanced (stale occurrence): idempotent no-op.
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}

	slotTime := wake.SlotTime.Time
	if slotTime.IsZero() {
		slotTime = clock.Now()
	}
	slotTime = slotTime.UTC()

	envelope := buildScheduledEventEnvelope(hctx, slotTime)
	var deliveryErr error
	effectErr := s.guardEffect(ctx, "scheduler.Scheduler.Deliver", func() error {
		if s.dispatcher == nil {
			return nil
		}
		for _, ref := range tgts {
			t := ref.Target
			t.SourceArn = ruleARN
			if err := s.dispatcher.Send(ctx, t, envelope); err != nil && deliveryErr == nil {
				deliveryErr = err
			}
		}
		return nil
	})
	if effectErr != nil {
		return incompleteWakeResult("scheduler: target delivery is not tracked", effectErr), nil
	}

	baseTime := slotTime
	if !wake.DueTime.Time.IsZero() && wake.DueTime.Time.After(baseTime) {
		baseTime = wake.DueTime.Time.UTC()
	}
	newNext := sched.Next(baseTime)

	var nextTimerID, nextLease string
	var regErr error
	if vt == nil {
		regErr = fmt.Errorf("virtual timer client is not configured")
	} else if newNext.IsZero() {
		regErr = fmt.Errorf("schedule produced no next fire time")
	} else if !newNext.After(slotTime) {
		regErr = fmt.Errorf("next fire %s is not after slot time %s", newNext.UTC().Format(time.RFC3339Nano), slotTime.Format(time.RFC3339Nano))
	} else {
		nextTimerID = virtualOccurrenceTimerID(ruleARN, newNext)
		req, err := s.newVirtualTimerRequest(ruleARN, expr, hctx, newNext, nextTimerID)
		if err != nil {
			regErr = err
		} else if resp, err := vt.RegisterTimer(ctx, req); err != nil {
			regErr = err
		} else if resp != nil {
			if resp.Timer.TimerID != "" {
				nextTimerID = resp.Timer.TimerID
			}
			if resp.LeaseToken != "" {
				nextLease = resp.LeaseToken
			} else {
				nextLease = resp.Timer.LeaseToken
			}
		}
	}

	if regErr != nil {
		res := incompleteWakeResult("scheduler: next timer registration failed", regErr)
		_ = s.guardMutation(ctx, "scheduler.Scheduler.recordWake", func() error {
			s.mu.Lock()
			defer s.mu.Unlock()
			recordHandledLocked(s, key, res)
			return nil
		})
		return res, nil
	}

	res := virtualtime.WakeResult{Result: virtualtime.AckOK, CascadedTimerIDs: []string{nextTimerID}}
	if deliveryErr != nil {
		res.Result = virtualtime.AckFailed
		res.Error = &virtualtime.AckError{Code: "TargetDeliveryFailed", Message: deliveryErr.Error(), Retryable: false}
	}

	commitErr := s.guardMutation(ctx, "scheduler.Scheduler.HandleVirtualWake", func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		cur, ok := s.entries[ruleARN]
		if !ok || cur.timerID != timerID {
			return fmt.Errorf("rule %s changed during wake", ruleARN)
		}
		if cur.timerID != nextTimerID && s.timers != nil {
			if owner, ok := s.timers[cur.timerID]; ok && owner == ruleARN {
				delete(s.timers, cur.timerID)
			}
		}
		cur.nextFire = newNext
		cur.timerID = nextTimerID
		cur.timerLease = nextLease
		if s.timers == nil {
			s.timers = make(map[string]string)
		}
		s.timers[nextTimerID] = ruleARN
		heapFix(s.heap, cur.index)
		recordHandledLocked(s, key, res)
		return nil
	})
	if commitErr != nil {
		return incompleteWakeResult("scheduler: wake state update is not tracked", commitErr), nil
	}
	return res, nil
}

func buildScheduledEventEnvelope(hctx HandlerCtx, now time.Time) map[string]any {
	return map[string]any{
		"version":     "0",
		"id":          fmt.Sprintf("sched-%d", now.UnixNano()),
		"source":      "aws.events",
		"detail-type": "Scheduled Event",
		"detail":      map[string]any{},
		"account":     hctx.AccountID,
		"region":      hctx.Region,
		"time":        now.UTC().Format(time.RFC3339),
		"resources":   []any{},
	}
}

var rateRE = regexp.MustCompile(`^rate\((\d+)\s+(minute|minutes|hour|hours|day|days)\)$`)

func parseSchedule(expr string) (cron.Schedule, error) {
	if m := rateRE.FindStringSubmatch(expr); m != nil {
		n, _ := strconv.Atoi(m[1])
		if n == 0 {
			return nil, fmt.Errorf("rate: value must be positive")
		}
		unit := m[2]
		// AWS requires singular form when n==1 and plural when n>1.
		if n == 1 && strings.HasSuffix(unit, "s") {
			return nil, fmt.Errorf("rate: use singular unit (e.g. '1 minute') when value is 1")
		}
		if n > 1 && !strings.HasSuffix(unit, "s") {
			return nil, fmt.Errorf("rate: use plural unit (e.g. '2 minutes') when value is > 1")
		}
		var d time.Duration
		switch strings.TrimSuffix(unit, "s") {
		case "minute":
			d = time.Duration(n) * time.Minute
		case "hour":
			d = time.Duration(n) * time.Hour
		case "day":
			d = time.Duration(n) * 24 * time.Hour
		}
		return &fixedInterval{d: d}, nil
	}
	if strings.HasPrefix(expr, "cron(") && strings.HasSuffix(expr, ")") {
		// AWS cron has 6 fields (including year); strip the year field.
		inner := expr[5 : len(expr)-1]
		fields := strings.Fields(inner)
		if len(fields) == 6 {
			// Drop the last (year) field to get standard 5-field POSIX cron.
			inner = strings.Join(fields[:5], " ")
		}
		return cron.ParseStandard(inner)
	}
	return nil, fmt.Errorf("scheduler: unsupported expression %q (expected rate(...) or cron(...))", expr)
}

type fixedInterval struct{ d time.Duration }

func (f *fixedInterval) Next(t time.Time) time.Time { return t.Add(f.d) }
