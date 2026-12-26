package lambda

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/virtualtime"
)

// Lambda async invocation virtual-time timer identity. Each occurrence carries
// the due instant in the timer id so a dispatched timer stays unique until its
// wake is acknowledged while the next attempt uses a fresh id.
const (
	asyncTimerOwnerID = "aws-lambda-async"
	asyncTimerKind    = "lambda-async-invoke"
	asyncTimerPrefix  = "aws-lambda-async/invoke/"
	maxAsyncHandled   = 1024
)

// asyncVirtualTimerClient is the subset of *virtualtime.Client the async queue
// uses. Tests can inject deterministic fault/response doubles while production
// wiring passes the real client through SetVirtualTimer/SetVirtualTimerContext.
type asyncVirtualTimerClient interface {
	RegisterTimer(ctx context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error)
	CancelTimer(ctx context.Context, timerID string) (*virtualtime.TimerCancelResponse, error)
	Boundary() *virtualtime.EffectBoundary
	PendingTimers() []virtualtime.Timer
}

type asyncTimerPayload struct {
	FuncARN      string    `json:"funcARN"`
	Payload      []byte    `json:"payload,omitempty"`
	Attempts     int       `json:"attempts"`
	MaxAttempts  int       `json:"maxAttempts"`
	DLQARN       string    `json:"dlqARN,omitempty"`
	CreatedAt    time.Time `json:"createdAt"`
	MaxAge       int64     `json:"maxAgeSeconds,omitempty"`
	SuccessARN   string    `json:"successARN,omitempty"`
	RequestID    string    `json:"requestID"`
	AttemptIndex int       `json:"attemptIndex"`
	DueTime      time.Time `json:"dueTime"`
}

type asyncTimerState struct {
	timerID        string
	idempotencyKey string
	due            time.Time
	leaseToken     string
	attemptIndex   int
	job            asyncInvokeJob
}

func asyncJobToPayload(job asyncInvokeJob, attemptIndex int, due time.Time) asyncTimerPayload {
	return asyncTimerPayload{
		FuncARN:      job.funcARN,
		Payload:      append([]byte(nil), job.payload...),
		Attempts:     job.attempts,
		MaxAttempts:  job.maxAttempts,
		DLQARN:       job.dlqARN,
		CreatedAt:    job.createdAt,
		MaxAge:       job.maxAgeSeconds,
		SuccessARN:   job.successARN,
		RequestID:    job.requestID,
		AttemptIndex: attemptIndex,
		DueTime:      due.UTC(),
	}
}

func asyncPayloadToJob(pl asyncTimerPayload) asyncInvokeJob {
	return asyncInvokeJob{
		funcARN:       pl.FuncARN,
		payload:       append([]byte(nil), pl.Payload...),
		attempts:      pl.Attempts,
		maxAttempts:   pl.MaxAttempts,
		dlqARN:        pl.DLQARN,
		createdAt:     pl.CreatedAt,
		maxAgeSeconds: pl.MaxAge,
		successARN:    pl.SuccessARN,
		requestID:     pl.RequestID,
	}
}

func (q *AsyncQueue) freshTimerIdempotencyKey(timerID string) string {
	nonce := q.idemNonce
	if nonce == "" {
		nonce = "nil"
	}
	return fmt.Sprintf("%s/g%s-%d", timerID, nonce, q.idemSeq.Add(1))
}

func asyncJoinCompensation(base error, comp ...error) error {
	var compErrs []error
	for _, err := range comp {
		if err != nil {
			compErrs = append(compErrs, err)
		}
	}
	if len(compErrs) == 0 {
		return base
	}
	return errors.Join(base, fmt.Errorf("compensation failed: %w", errors.Join(compErrs...)))
}

func asyncClientReady(vt asyncVirtualTimerClient) bool {
	if c, ok := vt.(*virtualtime.Client); ok {
		return c.Attached()
	}
	return true
}

func (q *AsyncQueue) virtualClient() asyncVirtualTimerClient {
	q.vtMu.Lock()
	defer q.vtMu.Unlock()
	return q.vt
}

func (q *AsyncQueue) isVirtualMode() bool {
	if q.virtualClient() != nil {
		return true
	}
	return clock.IsVirtualClockInstalled()
}

func (q *AsyncQueue) currentBoundary() *virtualtime.EffectBoundary {
	q.vtMu.Lock()
	guard := q.guard
	vt := q.vt
	q.vtMu.Unlock()
	if guard != nil {
		return guard
	}
	if vt != nil {
		return vt.Boundary()
	}
	return nil
}

// mutate routes internal queue/timer state mutations through the optional
// virtual-time effect boundary. A nil guard preserves default behavior.
func (q *AsyncQueue) mutate(ctx context.Context, name string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if q.guard == nil {
		if b := q.currentBoundary(); b != nil {
			return b.Mutate(ctx, name, fn)
		}
		return fn()
	}
	return q.guard.Mutate(ctx, name, fn)
}

// effect routes tracked side effects (invocation/destinations) through the
// optional virtual-time effect boundary. A nil guard preserves default.
func (q *AsyncQueue) effect(ctx context.Context, name string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if q.guard == nil {
		if b := q.currentBoundary(); b != nil {
			return b.Effect(ctx, name, fn)
		}
		return fn()
	}
	return q.guard.Effect(ctx, name, fn)
}

func (q *AsyncQueue) ensureGuard(ctx context.Context, name string) error {
	return q.mutate(ctx, name, func() error { return nil })
}

func (q *AsyncQueue) withIdle(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if b := q.currentBoundary(); b != nil {
		return b.Idle(ctx, name, fn)
	}
	return fn(ctx)
}

func (q *AsyncQueue) fenceContextAllowed(ctx context.Context, b *virtualtime.EffectBoundary, op string) error {
	if b == nil || !b.Fenced() {
		return nil
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"lambda async: "+op+" rejected while virtual-time slot fence is active without a tracked slot context")
	}
	if virtualtime.WakeTokenFromContext(ctx) == "" && virtualtime.DrainTokenFromContext(ctx) == "" {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"lambda async: "+op+" rejected while virtual-time slot fence is active without a wake or drain token")
	}
	return nil
}

func (q *AsyncQueue) ensureFenceContext(ctx context.Context, op string) error {
	return q.fenceContextAllowed(ctx, q.currentBoundary(), op)
}

// boundedEffectContext bounds a tracked external effect below the authority
// AckTimeout so a slow invocation/destination cannot block wake ack past its
// window. Outside a tracked slot context it returns ctx unchanged.
func (q *AsyncQueue) boundedEffectContext(ctx context.Context) (context.Context, context.CancelFunc) {
	noop := func() {}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return ctx, noop
	}
	vt := q.virtualClient()
	if vt == nil {
		return ctx, noop
	}
	lp, ok := vt.(interface{ EffectiveLimits() virtualtime.Limits })
	if !ok {
		return ctx, noop
	}
	lim := lp.EffectiveLimits().WithDefaults()
	ack := time.Duration(lim.AckTimeoutMS) * time.Millisecond
	if ack <= 0 {
		return ctx, noop
	}
	margin := ack / 5
	if margin > time.Second {
		margin = time.Second
	}
	if margin < time.Millisecond {
		margin = time.Millisecond
	}
	bound := ack - margin
	if bound <= 0 {
		bound = ack / 2
	}
	if bound <= 0 {
		return ctx, noop
	}
	// Intentional real-time wait: external invocation/destination I/O bounded
	// strictly below the authority AckTimeout.
	return context.WithTimeout(ctx, bound)
}

func sanitizeAsyncTimerSegment(s string) string {
	if s == "" {
		return "unknown"
	}
	var b strings.Builder
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_', r == '.':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return "unknown"
	}
	return out
}

func asyncTimerID(job asyncInvokeJob, attempt int, due time.Time) string {
	return fmt.Sprintf("%s%s/req-%s/attempt-%d/%d",
		asyncTimerPrefix, sanitizeAsyncTimerSegment(job.funcARN), sanitizeAsyncTimerSegment(job.requestID),
		attempt, due.UTC().UnixNano())
}

func asyncTimerReq(st asyncTimerState) (virtualtime.TimerRegisterRequest, error) {
	payload, err := json.Marshal(asyncJobToPayload(st.job, st.attemptIndex, st.due))
	if err != nil {
		return virtualtime.TimerRegisterRequest{}, err
	}
	idem := st.idempotencyKey
	if idem == "" {
		idem = st.timerID + "/r"
	}
	return virtualtime.TimerRegisterRequest{
		TimerID:        st.timerID,
		IdempotencyKey: idem,
		OwnerID:        asyncTimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(st.due.UTC()),
		Kind:           asyncTimerKind,
		Payload:        payload,
	}, nil
}

func validateAsyncTimerResponse(st asyncTimerState, resp *virtualtime.TimerRegisterResponse) (asyncTimerState, error) {
	if resp == nil {
		return st, errors.New("lambda async: virtual timer registration returned no response")
	}
	if resp.Timer.State != "" && resp.Timer.State != "pending" {
		return st, fmt.Errorf("lambda async: virtual timer %s registered in state %q", st.timerID, resp.Timer.State)
	}
	if resp.Timer.TimerID != "" {
		st.timerID = resp.Timer.TimerID
	}
	if resp.LeaseToken != "" {
		st.leaseToken = resp.LeaseToken
	} else if resp.Timer.LeaseToken != "" {
		st.leaseToken = resp.Timer.LeaseToken
	}
	if resp.Timer.IdempotencyKey != "" {
		st.idempotencyKey = resp.Timer.IdempotencyKey
	}
	return st, nil
}

func asyncStateFromTimer(t virtualtime.Timer) (asyncTimerState, bool) {
	if t.OwnerID != asyncTimerOwnerID {
		return asyncTimerState{}, false
	}
	if t.Kind != "" && t.Kind != asyncTimerKind {
		return asyncTimerState{}, false
	}
	if !strings.HasPrefix(t.TimerID, asyncTimerPrefix) {
		return asyncTimerState{}, false
	}
	if t.State != "" && t.State != "pending" && t.State != "dispatched" {
		return asyncTimerState{}, false
	}
	var pl asyncTimerPayload
	if len(t.Payload) > 0 {
		if err := json.Unmarshal(t.Payload, &pl); err != nil {
			return asyncTimerState{}, false
		}
		if pl.FuncARN == "" {
			return asyncTimerState{}, false
		}
	} else {
		return asyncTimerState{}, false
	}
	job := asyncPayloadToJob(pl)
	job = normalizeAsyncJob(job)
	due := pl.DueTime.UTC()
	if due.IsZero() {
		due = t.DueTime.Time.UTC()
	}
	if due.IsZero() {
		return asyncTimerState{}, false
	}
	return asyncTimerState{
		timerID:        t.TimerID,
		idempotencyKey: t.IdempotencyKey,
		due:            due,
		leaseToken:     t.LeaseToken,
		attemptIndex:   pl.AttemptIndex,
		job:            job,
	}, true
}

func cancelAsyncTimer(ctx context.Context, vt asyncVirtualTimerClient, timerID string, attempts int) (*virtualtime.TimerCancelResponse, error) {
	if vt == nil || timerID == "" {
		return nil, nil
	}
	if attempts < 1 {
		attempts = 1
	}
	var last error
	for i := 0; i < attempts; i++ {
		resp, err := vt.CancelTimer(ctx, timerID)
		if err == nil {
			return resp, nil
		}
		last = err
	}
	return nil, last
}

func (q *AsyncQueue) registerTimer(ctx context.Context, vt asyncVirtualTimerClient, st asyncTimerState) (asyncTimerState, error) {
	req, err := asyncTimerReq(st)
	if err != nil {
		return st, err
	}
	req.IdempotencyKey = q.freshTimerIdempotencyKey(req.TimerID)
	st.idempotencyKey = req.IdempotencyKey
	resp, err := vt.RegisterTimer(ctx, req)
	if err != nil {
		return st, err
	}
	st, err = validateAsyncTimerResponse(st, resp)
	if err != nil {
		return st, err
	}
	if err := q.mutate(ctx, "lambda.AsyncQueue.virtualTimers.record", func() error {
		q.vtMu.Lock()
		defer q.vtMu.Unlock()
		if q.timers == nil {
			q.timers = make(map[string]asyncTimerState)
		}
		q.timers[st.timerID] = st
		return nil
	}); err != nil {
		_, cerr := cancelAsyncTimer(ctx, vt, st.timerID, 2)
		return st, asyncJoinCompensation(err, cerr)
	}
	return st, nil
}

func (q *AsyncQueue) recordHandled(ctx context.Context, key string, res virtualtime.WakeResult) error {
	if key == "" {
		return nil
	}
	return q.mutate(ctx, "lambda.AsyncQueue.virtualWakes.record", func() error {
		q.vtMu.Lock()
		defer q.vtMu.Unlock()
		if q.handled == nil {
			q.handled = make(map[string]virtualtime.WakeResult)
		}
		if _, ok := q.handled[key]; ok {
			return nil
		}
		q.handled[key] = res
		q.handledSeq = append(q.handledSeq, key)
		for len(q.handledSeq) > maxAsyncHandled {
			oldest := q.handledSeq[0]
			q.handledSeq = q.handledSeq[1:]
			delete(q.handled, oldest)
		}
		return nil
	})
}

func asyncWakeKey(wake virtualtime.WakeEvent) string {
	if wake.TimerID != "" {
		return wake.TimerID
	}
	if wake.WakeID != "" {
		return wake.SlotID + "|" + wake.WakeID + "|" + wake.LeaseToken
	}
	return ""
}

func (q *AsyncQueue) cachedHandled(key string) (virtualtime.WakeResult, bool) {
	if key == "" {
		return virtualtime.WakeResult{}, false
	}
	q.vtMu.Lock()
	defer q.vtMu.Unlock()
	res, ok := q.handled[key]
	return res, ok
}

func asyncIncompleteWake(message string, cause error) virtualtime.WakeResult {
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

func (q *AsyncQueue) signalModeChangeLocked() {
	if q.modeCh != nil {
		close(q.modeCh)
	}
	q.modeCh = make(chan struct{})
}

func (q *AsyncQueue) snapshotLocalTimers() map[string]asyncTimerState {
	q.vtMu.Lock()
	defer q.vtMu.Unlock()
	out := make(map[string]asyncTimerState, len(q.timers))
	for id, st := range q.timers {
		out[id] = st
	}
	return out
}

func sortedAsyncTimerIDs(states map[string]asyncTimerState) []string {
	ids := make([]string, 0, len(states))
	for id := range states {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func (q *AsyncQueue) registerExistingState(ctx context.Context, vt asyncVirtualTimerClient, st asyncTimerState) (asyncTimerState, error) {
	req, err := asyncTimerReq(st)
	if err != nil {
		return st, err
	}
	if st.timerID != "" {
		req.TimerID = st.timerID
	}
	// Every fresh registration (swap, rollback restoration, reconcile) uses a
	// fresh idempotency key: a canceled timer's old idempotency record cannot be
	// reused to register a new occurrence/restoration of the same timer id.
	req.IdempotencyKey = q.freshTimerIdempotencyKey(req.TimerID)
	st.idempotencyKey = req.IdempotencyKey
	resp, err := vt.RegisterTimer(ctx, req)
	if err != nil {
		return st, err
	}
	return validateAsyncTimerResponse(st, resp)
}

func (q *AsyncQueue) updateLocalTimerState(ctx context.Context, state asyncTimerState) error {
	return q.mutate(ctx, "lambda.AsyncQueue.virtualTimers.restoreLocal", func() error {
		q.vtMu.Lock()
		defer q.vtMu.Unlock()
		if q.timers == nil {
			q.timers = make(map[string]asyncTimerState)
		}
		q.timers[state.timerID] = state
		return nil
	})
}

// SetEffectBoundary attaches or clears the virtual-time guard for the async
// queue's timer/wake state and tracked effects. A nil boundary preserves
// default behavior and falls back to the attached client's boundary, if any.
func (q *AsyncQueue) SetEffectBoundary(boundary *virtualtime.EffectBoundary) {
	q.vtMu.Lock()
	q.guard = boundary
	q.vtMu.Unlock()
}

// SetVirtualTimer attaches or clears the virtual-time timer client. Passing
// nil restores default wall-clock worker behavior.
func (q *AsyncQueue) SetVirtualTimer(client *virtualtime.Client) {
	if err := q.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("lambda async: configure virtual timer rejected", "err", err)
	}
}

// SetVirtualTimerContext is the context-aware attach/reattach API. Idle
// attach/swap/cancel runs in an EffectBoundary.Idle transaction and rolls back
// registered/canceled timers on failure. During an active slot fence without a
// tracked context it returns a typed error without poisoning the slot.
func (q *AsyncQueue) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	var vt asyncVirtualTimerClient
	if client != nil {
		vt = client
	}
	return q.setVirtualTimerClientContext(ctx, vt)
}

func (q *AsyncQueue) setVirtualTimerClientContext(ctx context.Context, client asyncVirtualTimerClient) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := q.ensureFenceContext(ctx, "virtual timer attach"); err != nil {
		return err
	}
	if client != nil {
		if err := q.fenceContextAllowed(ctx, client.Boundary(), "virtual timer attach"); err != nil {
			return err
		}
	}
	reserve := q.currentBoundary()
	if reserve == nil && client != nil {
		reserve = client.Boundary()
	}
	run := func(idleCtx context.Context) error {
		old := q.virtualClient()
		if old == client {
			if client == nil {
				return nil
			}
			return q.reconcileVirtualTimersTx(idleCtx)
		}

		if old != nil && client != nil {
			oldStates := q.snapshotLocalTimers()
			// Register replacement timers first so failure leaves old state intact.
			newStates := make(map[string]asyncTimerState)
			var newRegistered []string
			for _, id := range sortedAsyncTimerIDs(oldStates) {
				st := oldStates[id]
				built, err := q.registerExistingState(idleCtx, client, st)
				if err != nil {
					var comp []error
					for _, nid := range newRegistered {
						_, cerr := cancelAsyncTimer(idleCtx, client, nid, 2)
						comp = append(comp, cerr)
					}
					return asyncJoinCompensation(fmt.Errorf("lambda async: register replacement timer: %w", err), comp...)
				}
				newStates[built.timerID] = built
				newRegistered = append(newRegistered, built.timerID)
			}
			var canceled []string
			for _, id := range sortedAsyncTimerIDs(oldStates) {
				if _, err := old.CancelTimer(idleCtx, id); err != nil {
					var comp []error
					for _, nid := range newRegistered {
						_, cerr := cancelAsyncTimer(idleCtx, client, nid, 2)
						comp = append(comp, cerr)
					}
					for _, cid := range canceled {
						restored, rerr := q.registerExistingState(idleCtx, old, oldStates[cid])
						comp = append(comp, rerr)
						if rerr == nil {
							comp = append(comp, q.updateLocalTimerState(idleCtx, restored))
						}
					}
					return asyncJoinCompensation(fmt.Errorf("lambda async: cancel old virtual timer %s: %w", id, err), comp...)
				}
				canceled = append(canceled, id)
			}
			if err := q.mutate(idleCtx, "lambda.AsyncQueue.SetVirtualTimer", func() error {
				q.vtMu.Lock()
				defer q.vtMu.Unlock()
				q.vt = client
				q.timers = newStates
				q.handled = make(map[string]virtualtime.WakeResult)
				q.handledSeq = nil
				q.signalModeChangeLocked()
				return nil
			}); err != nil {
				var comp []error
				for _, nid := range newRegistered {
					_, cerr := cancelAsyncTimer(idleCtx, client, nid, 2)
					comp = append(comp, cerr)
				}
				for _, cid := range canceled {
					restored, rerr := q.registerExistingState(idleCtx, old, oldStates[cid])
					comp = append(comp, rerr)
					if rerr == nil {
						comp = append(comp, q.updateLocalTimerState(idleCtx, restored))
					}
				}
				return asyncJoinCompensation(err, comp...)
			}
			return nil
		}

		if old != nil && client == nil {
			oldStates := q.snapshotLocalTimers()
			var canceled []string
			for _, id := range sortedAsyncTimerIDs(oldStates) {
				if _, err := old.CancelTimer(idleCtx, id); err != nil {
					var comp []error
					for _, cid := range canceled {
						restored, rerr := q.registerExistingState(idleCtx, old, oldStates[cid])
						comp = append(comp, rerr)
						if rerr == nil {
							comp = append(comp, q.updateLocalTimerState(idleCtx, restored))
						}
					}
					return asyncJoinCompensation(fmt.Errorf("lambda async: cancel virtual timer %s: %w", id, err), comp...)
				}
				canceled = append(canceled, id)
			}
			if err := q.mutate(idleCtx, "lambda.AsyncQueue.SetVirtualTimer", func() error {
				q.vtMu.Lock()
				defer q.vtMu.Unlock()
				q.vt = nil
				q.timers = make(map[string]asyncTimerState)
				q.handled = make(map[string]virtualtime.WakeResult)
				q.handledSeq = nil
				q.signalModeChangeLocked()
				return nil
			}); err != nil {
				var comp []error
				for _, cid := range canceled {
					restored, rerr := q.registerExistingState(idleCtx, old, oldStates[cid])
					comp = append(comp, rerr)
					if rerr == nil {
						comp = append(comp, q.updateLocalTimerState(idleCtx, restored))
					}
				}
				return asyncJoinCompensation(err, comp...)
			}
			return nil
		}

		// Initial virtual attach.
		if err := q.mutate(idleCtx, "lambda.AsyncQueue.SetVirtualTimer", func() error {
			q.vtMu.Lock()
			defer q.vtMu.Unlock()
			q.vt = client
			q.timers = make(map[string]asyncTimerState)
			q.handled = make(map[string]virtualtime.WakeResult)
			q.handledSeq = nil
			if client != nil {
				q.signalModeChangeLocked()
			}
			return nil
		}); err != nil {
			return err
		}
		if client != nil {
			return q.reconcileVirtualTimersTx(idleCtx)
		}
		return nil
	}
	var err error
	if reserve != nil {
		err = reserve.Idle(ctx, "lambda.AsyncQueue.SetVirtualTimer", run)
	} else {
		err = run(ctx)
	}
	return err
}

// ReconcileVirtualTimers adopts pending async timers owned by this participant
// and is idempotent across reconnect/restore and repeated calls. It runs as an
// idle transaction unless invoked inside a tracked slot context.
func (q *AsyncQueue) ReconcileVirtualTimers(ctx context.Context) error {
	if q.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		return q.reconcileVirtualTimersTx(ctx)
	}
	if err := q.ensureFenceContext(ctx, "virtual timer reconcile"); err != nil {
		return err
	}
	reserve := q.currentBoundary()
	if reserve == nil {
		return q.reconcileVirtualTimersTx(ctx)
	}
	return reserve.Idle(ctx, "lambda.AsyncQueue.ReconcileVirtualTimers", func(idleCtx context.Context) error {
		return q.reconcileVirtualTimersTx(idleCtx)
	})
}

func (q *AsyncQueue) reconcileVirtualTimersTx(ctx context.Context) error {
	vt := q.virtualClient()
	if vt == nil {
		return nil
	}
	if err := q.ensureGuard(ctx, "lambda.AsyncQueue.ReconcileVirtualTimers"); err != nil {
		return err
	}
	if !asyncClientReady(vt) {
		return nil
	}
	desired := make(map[string]asyncTimerState)
	for _, t := range vt.PendingTimers() {
		st, ok := asyncStateFromTimer(t)
		if !ok {
			continue
		}
		if prev, exists := desired[st.timerID]; !exists || st.due.Before(prev.due) {
			desired[st.timerID] = st
		}
	}
	return q.mutate(ctx, "lambda.AsyncQueue.ReconcileVirtualTimers.commit", func() error {
		q.vtMu.Lock()
		defer q.vtMu.Unlock()
		q.timers = desired
		return nil
	})
}

func (q *AsyncQueue) adoptPendingTimer(ctx context.Context, vt asyncVirtualTimerClient, timerID string) (asyncTimerState, bool) {
	for _, t := range vt.PendingTimers() {
		if t.TimerID != timerID {
			continue
		}
		st, ok := asyncStateFromTimer(t)
		if !ok {
			return asyncTimerState{}, false
		}
		if err := q.mutate(ctx, "lambda.AsyncQueue.adoptPendingTimer", func() error {
			q.vtMu.Lock()
			defer q.vtMu.Unlock()
			if q.timers == nil {
				q.timers = make(map[string]asyncTimerState)
			}
			q.timers[st.timerID] = st
			return nil
		}); err != nil {
			return asyncTimerState{}, false
		}
		return st, true
	}
	return asyncTimerState{}, false
}

func (q *AsyncQueue) timerState(timerID string) (asyncTimerState, bool) {
	q.vtMu.Lock()
	defer q.vtMu.Unlock()
	st, ok := q.timers[timerID]
	return st, ok
}

func (q *AsyncQueue) hasNewerAttempt(local map[string]asyncTimerState, st asyncTimerState) bool {
	for _, other := range local {
		if other.timerID == st.timerID {
			continue
		}
		if other.job.requestID != "" && other.job.requestID == st.job.requestID {
			if other.attemptIndex > st.attemptIndex || (other.attemptIndex == st.attemptIndex && other.due.After(st.due)) {
				return true
			}
		}
	}
	return false
}

func (q *AsyncQueue) commitWakeLocal(ctx context.Context, oldID string, next *asyncTimerState, key string, res virtualtime.WakeResult) error {
	return q.mutate(ctx, "lambda.AsyncQueue.HandleVirtualWake.commit", func() error {
		q.vtMu.Lock()
		defer q.vtMu.Unlock()
		if oldID != "" {
			delete(q.timers, oldID)
		}
		if next != nil && next.timerID != "" {
			if q.timers == nil {
				q.timers = make(map[string]asyncTimerState)
			}
			q.timers[next.timerID] = *next
		}
		if q.handled == nil {
			q.handled = make(map[string]virtualtime.WakeResult)
		}
		if key != "" {
			if _, ok := q.handled[key]; !ok {
				q.handled[key] = res
				q.handledSeq = append(q.handledSeq, key)
				for len(q.handledSeq) > maxAsyncHandled {
					oldest := q.handledSeq[0]
					q.handledSeq = q.handledSeq[1:]
					delete(q.handled, oldest)
				}
			}
		}
		return nil
	})
}

func (q *AsyncQueue) virtualAckTimeout() time.Duration {
	if vt := q.virtualClient(); vt != nil {
		if lp, ok := vt.(interface{ EffectiveLimits() virtualtime.Limits }); ok {
			lim := lp.EffectiveLimits().WithDefaults()
			if lim.AckTimeoutMS > 0 {
				return time.Duration(lim.AckTimeoutMS) * time.Millisecond
			}
		}
	}
	return time.Duration((virtualtime.Limits{}).WithDefaults().AckTimeoutMS) * time.Millisecond
}

func asyncAckDeliveryBound(ackTimeout time.Duration) time.Duration {
	if ackTimeout <= 0 {
		return 0
	}
	margin := ackTimeout / 5
	if margin > time.Second {
		margin = time.Second
	}
	if margin < time.Millisecond {
		margin = time.Millisecond
	}
	bound := ackTimeout - margin
	if bound <= 0 {
		bound = ackTimeout / 2
	}
	if bound <= 0 {
		bound = ackTimeout
	}
	return bound
}

// runBoundedEffect runs an external effect in a goroutine and selects on a
// delivery deadline plus a bounded grace period strictly below AckTimeout. A
// callee that ignores ctx therefore cannot block wake acknowledgement; the
// tracked obligation remains pending/non-quiescent until the goroutine settles.
func (q *AsyncQueue) runBoundedEffect(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return nil
	}
	if err := q.ensureGuard(ctx, name); err != nil {
		return err
	}
	ack := q.virtualAckTimeout()
	bound := asyncAckDeliveryBound(ack)
	if bound <= 0 {
		return fn(ctx)
	}
	// Intentional real-time wait: external effect bounded strictly below the
	// authority AckTimeout so a slow handler cannot block wake acknowledgement.
	deliveryCtx, cancelDelivery := context.WithTimeout(ctx, bound)
	defer cancelDelivery()

	var tracked *virtualtime.TrackedTask
	if b := q.currentBoundary(); b != nil {
		if tr := b.CurrentTracker(); tr != nil {
			tt, err := tr.Begin(ctx, virtualtime.TaskEffect, name)
			if err != nil {
				return virtualtime.NewError(virtualtime.CodeIncomplete,
					"lambda async: track external effect: "+err.Error())
			}
			tracked = tt
		}
	}
	done := make(chan error, 1)
	go func() {
		defer func() {
			_ = recover()
			if tracked != nil {
				tracked.End()
			}
		}()
		done <- fn(deliveryCtx)
	}()
	select {
	case err := <-done:
		return q.boundedVirtualResult(deliveryCtx, name, err)
	case <-deliveryCtx.Done():
		grace := (ack - bound) / 2
		if grace > 25*time.Millisecond {
			grace = 25 * time.Millisecond
		}
		if grace <= 0 {
			grace = time.Millisecond
		}
		graceCtx, cancelGrace := context.WithTimeout(context.Background(), grace)
		defer cancelGrace()
		select {
		case err := <-done:
			return q.boundedVirtualResult(deliveryCtx, name, err)
		case <-graceCtx.Done():
			return virtualtime.NewError(virtualtime.CodeIncomplete,
				"lambda async: external effect "+name+" did not settle before ack timeout")
		}
	}
}

func (q *AsyncQueue) boundedVirtualResult(deliveryCtx context.Context, name string, err error) error {
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || deliveryCtx.Err() != nil {
			return virtualtime.NewError(virtualtime.CodeIncomplete,
				fmt.Sprintf("lambda async: external effect %s did not settle before deadline: %v", name, err))
		}
		return err
	}
	if ctxErr := deliveryCtx.Err(); ctxErr != nil {
		return virtualtime.NewError(virtualtime.CodeIncomplete,
			fmt.Sprintf("lambda async: external effect %s did not settle before deadline: %v", name, ctxErr))
	}
	return nil
}

// HandleVirtualWake executes one async invocation attempt at the authority slot
// time. Retries are cascaded as virtual timers due at slot T + attempt delay;
// max age is measured with clock.Now().Sub(createdAt) so a frozen or advanced
// business clock is coherent. Duplicate/stale wakes are idempotent no-ops.
func (q *AsyncQueue) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	q.wakeMu.Lock()
	defer q.wakeMu.Unlock()

	vt := q.virtualClient()
	if vt == nil {
		return asyncIncompleteWake("lambda async virtual timer client is not configured", nil), nil
	}
	if !asyncClientReady(vt) {
		return asyncIncompleteWake("lambda async virtual timer client is not attached", nil), nil
	}
	key := asyncWakeKey(wake)
	if rec, ok := q.cachedHandled(key); ok {
		return rec, nil
	}
	if err := q.ensureGuard(ctx, "lambda.AsyncQueue.HandleVirtualWake"); err != nil {
		return asyncIncompleteWake("lambda async wake is not tracked", err), nil
	}

	st, tracked := q.timerState(wake.TimerID)
	if !tracked {
		if adopted, ok := q.adoptPendingTimer(ctx, vt, wake.TimerID); ok {
			st = adopted
			tracked = true
		}
	}
	if !tracked {
		// A valid async timer id that is no longer tracked is a stale occurrence
		// (already advanced to the next attempt) and a no-op.
		if strings.HasPrefix(wake.TimerID, asyncTimerPrefix) {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		return asyncIncompleteWake("unknown lambda async timer id "+wake.TimerID, nil), nil
	}
	if wake.LeaseToken != "" && st.leaseToken != "" && wake.LeaseToken != st.leaseToken {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	if !wake.DueTime.Time.IsZero() && !st.due.IsZero() && !wake.DueTime.Time.Equal(st.due) {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	if q.hasNewerAttempt(q.snapshotLocalTimers(), st) {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}

	slotTime := wake.SlotTime.Time.UTC()
	if slotTime.IsZero() {
		slotTime = wake.DueTime.Time.UTC()
	}
	if slotTime.IsZero() {
		slotTime = st.due.UTC()
	}
	if slotTime.IsZero() {
		slotTime = clock.Now().UTC()
	}

	job := normalizeAsyncJob(st.job)
	if job.maxAgeSeconds > 0 && clock.Now().Sub(job.createdAt).Seconds() > float64(job.maxAgeSeconds) {
		q.logger.Warn("lambda: async invoke max age exceeded; sending to DLQ", "function", job.funcARN)
		if err := q.runBoundedEffect(ctx, "lambda.AsyncQueue.maxAgeDLQ", func(ectx context.Context) error {
			q.sendDLQ(ectx, job, errors.New("MaximumEventAgeInSeconds exceeded"))
			return nil
		}); err != nil {
			res := asyncIncompleteWake("lambda async max-age DLQ did not settle", err)
			_ = q.recordHandled(ctx, key, res)
			return res, nil
		}
		res := virtualtime.WakeResult{Result: virtualtime.AckOK}
		if err := q.commitWakeLocal(ctx, st.timerID, nil, key, res); err != nil {
			return asyncIncompleteWake("lambda async: commit max-age wake state", err), nil
		}
		return res, nil
	}

	var respPayload []byte
	var invokeErr error
	if gerr := q.runBoundedEffect(ctx, "lambda.AsyncQueue.invoke", func(ectx context.Context) error {
		respPayload, invokeErr = q.invoker.InvokeInternal(ectx, job.funcARN, job.payload)
		return nil
	}); gerr != nil {
		res := asyncIncompleteWake("lambda async invocation did not settle", gerr)
		_ = q.recordHandled(ctx, key, res)
		return res, nil
	}
	if invokeErr != nil && (errors.Is(invokeErr, context.DeadlineExceeded) || errors.Is(invokeErr, context.Canceled)) {
		res := asyncIncompleteWake("lambda async invocation did not settle before ack timeout", invokeErr)
		_ = q.recordHandled(ctx, key, res)
		return res, nil
	}

	if invokeErr == nil {
		if job.successARN != "" {
			if err := q.runBoundedEffect(ctx, "lambda.AsyncQueue.sendSuccess", func(ectx context.Context) error {
				q.sendSuccess(ectx, job, respPayload)
				return nil
			}); err != nil {
				res := asyncIncompleteWake("lambda async success destination did not settle", err)
				_ = q.recordHandled(ctx, key, res)
				return res, nil
			}
		}
		res := virtualtime.WakeResult{Result: virtualtime.AckOK}
		if err := q.commitWakeLocal(ctx, st.timerID, nil, key, res); err != nil {
			return asyncIncompleteWake("lambda async: commit success wake state", err), nil
		}
		return res, nil
	}

	job.attempts++
	q.logFailure(ctx, "lambda: async invoke failed", job, invokeErr, true)

	if job.attempts < job.maxAttempts {
		delay := time.Duration(job.attempts) * time.Second
		nextDue := slotTime.Add(delay)
		nextID := asyncTimerID(job, job.attempts, nextDue)
		nextSt := asyncTimerState{
			timerID:        nextID,
			idempotencyKey: nextID + "/r",
			due:            nextDue,
			attemptIndex:   job.attempts,
			job:            job,
		}
		req, rerr := asyncTimerReq(nextSt)
		if rerr == nil {
			req.IdempotencyKey = q.freshTimerIdempotencyKey(nextSt.timerID)
			nextSt.idempotencyKey = req.IdempotencyKey
			resp, regErr := vt.RegisterTimer(ctx, req)
			if regErr != nil {
				rerr = regErr
			} else {
				nextSt, rerr = validateAsyncTimerResponse(nextSt, resp)
			}
		}
		if rerr != nil {
			res := asyncIncompleteWake("lambda async: retry timer registration failed", rerr)
			_ = q.recordHandled(ctx, key, res)
			return res, nil
		}
		res := virtualtime.WakeResult{Result: virtualtime.AckOK, CascadedTimerIDs: []string{nextSt.timerID}}
		if err := q.commitWakeLocal(ctx, st.timerID, &nextSt, key, res); err != nil {
			_, cerr := cancelAsyncTimer(ctx, vt, nextSt.timerID, 2)
			return asyncIncompleteWake("lambda async: commit retry wake state", asyncJoinCompensation(err, cerr)), nil
		}
		return res, nil
	}

	// Retries exhausted: dead-letter through a bounded tracked effect.
	if job.dlqARN != "" && q.sqsSend != nil {
		if err := q.runBoundedEffect(ctx, "lambda.AsyncQueue.sendDLQ", func(ectx context.Context) error {
			q.sendDLQ(ectx, job, invokeErr)
			return nil
		}); err != nil {
			res := asyncIncompleteWake("lambda async DLQ destination did not settle", err)
			_ = q.recordHandled(ctx, key, res)
			return res, nil
		}
	} else if invokeErr != nil {
		q.logFailure(ctx, "lambda: async invoke failed, no DLQ configured", job, invokeErr, false)
	}
	res := virtualtime.WakeResult{Result: virtualtime.AckOK}
	if err := q.commitWakeLocal(ctx, st.timerID, nil, key, res); err != nil {
		return asyncIncompleteWake("lambda async: commit exhausted wake state", err), nil
	}
	return res, nil
}

// SetEffectBoundary attaches or clears the virtual-time guard for the
// provider's async invocation queue.
func (p *FunctionProvider) SetEffectBoundary(boundary *virtualtime.EffectBoundary) {
	p.asyncQueue.SetEffectBoundary(boundary)
}

// SetAsyncEffectBoundary is an explicit alias for SetEffectBoundary.
func (p *FunctionProvider) SetAsyncEffectBoundary(boundary *virtualtime.EffectBoundary) {
	p.asyncQueue.SetEffectBoundary(boundary)
}

// SetVirtualTimer attaches or clears the virtual-time timer client on the
// provider's async invocation queue.
func (p *FunctionProvider) SetVirtualTimer(client *virtualtime.Client) {
	p.asyncQueue.SetVirtualTimer(client)
}

// SetVirtualTimerContext is the context-aware attach/reattach API for the
// provider's async invocation queue.
func (p *FunctionProvider) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	return p.asyncQueue.SetVirtualTimerContext(ctx, client)
}

// ReconcileVirtualTimers reconciles the provider's async invocation queue.
func (p *FunctionProvider) ReconcileVirtualTimers(ctx context.Context) error {
	return p.asyncQueue.ReconcileVirtualTimers(ctx)
}

// HandleVirtualWake handles async invocation timer wakes for the provider.
func (p *FunctionProvider) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	return p.asyncQueue.HandleVirtualWake(ctx, wake)
}

func (q *AsyncQueue) enqueueVirtual(ctx context.Context, job asyncInvokeJob) error {
	vt := q.virtualClient()
	if vt == nil {
		return errors.New("lambda async: virtual timer client is not configured")
	}
	if !asyncClientReady(vt) {
		return errors.New("lambda async: virtual timer client is not attached")
	}
	if err := q.ensureGuard(ctx, "lambda.AsyncQueue.Enqueue"); err != nil {
		return err
	}
	// Assign a deterministic request id and due instant under the guard.
	var seq uint64
	if err := q.mutate(ctx, "lambda.AsyncQueue.Enqueue.seq", func() error {
		q.vtMu.Lock()
		defer q.vtMu.Unlock()
		q.nextSeq++
		seq = q.nextSeq
		return nil
	}); err != nil {
		return err
	}
	if job.requestID == "" {
		job.requestID = fmt.Sprintf("%d", seq)
	}
	due := clock.Now().UTC()
	timerID := asyncTimerID(job, 0, due)
	st := asyncTimerState{
		timerID:        timerID,
		idempotencyKey: timerID + "/r",
		due:            due,
		attemptIndex:   0,
		job:            job,
	}
	_, err := q.registerTimer(ctx, vt, st)
	return err
}

// ResetVirtualState cancels all authority-dispatched async invocation timers
// and clears local timer, handled-wake, retry/sequence state, and fresh
// idempotency generation state. Cancellation is transactional: failures restore
// already-canceled timers and leave local state intact, returning the error.
func (q *AsyncQueue) ResetVirtualState(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	q.wakeMu.Lock()
	defer q.wakeMu.Unlock()
	return q.withIdle(ctx, "lambda.AsyncQueue.ResetVirtualState", func(idleCtx context.Context) error {
		if err := q.ensureGuard(idleCtx, "lambda.AsyncQueue.ResetVirtualState"); err != nil {
			return err
		}
		vt := q.virtualClient()
		oldStates := q.snapshotLocalTimers()
		ids := sortedAsyncTimerIDs(oldStates)
		restoreCanceled := func(canceled []asyncTimerState) error {
			if vt == nil {
				return nil
			}
			var errs []error
			for i := len(canceled) - 1; i >= 0; i-- {
				st := canceled[i]
				restored, rerr := q.registerExistingState(idleCtx, vt, st)
				if rerr != nil {
					errs = append(errs, fmt.Errorf("lambda async: restore timer %s: %w", st.timerID, rerr))
					continue
				}
				if lerr := q.updateLocalTimerState(idleCtx, restored); lerr != nil {
					errs = append(errs, fmt.Errorf("lambda async: restore local timer %s: %w", st.timerID, lerr))
				}
			}
			return errors.Join(errs...)
		}
		var canceled []asyncTimerState
		for _, id := range ids {
			if vt == nil {
				continue
			}
			if _, err := cancelAsyncTimer(idleCtx, vt, id, 2); err != nil {
				return errors.Join(fmt.Errorf("lambda async: reset cancel virtual timer %s: %w", id, err), restoreCanceled(canceled))
			}
			canceled = append(canceled, oldStates[id])
		}
		if err := q.mutate(idleCtx, "lambda.AsyncQueue.ResetVirtualState", func() error {
			q.vtMu.Lock()
			defer q.vtMu.Unlock()
			q.timers = make(map[string]asyncTimerState)
			q.handled = make(map[string]virtualtime.WakeResult)
			q.handledSeq = nil
			// Keep sequence and idempotency generations monotonic so post-reset
			// work registers fresh timer/idempotency identities without collision.
			q.nextSeq++
			return nil
		}); err != nil {
			return errors.Join(err, restoreCanceled(canceled))
		}
		return nil
	})
}

// ResetVirtualState resets the provider async queue's virtual timer state.
func (p *FunctionProvider) ResetVirtualState(ctx context.Context) error {
	if p == nil || p.asyncQueue == nil {
		return nil
	}
	return p.asyncQueue.ResetVirtualState(ctx)
}
