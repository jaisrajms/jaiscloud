package cloudwatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/virtualtime"
)

// CloudWatch alarm evaluator virtual-time timer identity. The timer id is
// deterministic for an evaluation occurrence (the due instant is part of the
// id because the authority keeps a dispatched timer active until its wake is
// acknowledged; the next occurrence must therefore use a fresh id).
const (
	virtualTimerOwnerID = "aws-cloudwatch"
	virtualTimerKind    = "cloudwatch-alarm-evaluation"
	virtualTimerPrefix  = "aws-cloudwatch/alarm-evaluator/"
	maxHandledWakes     = 1024
)

// virtualTimerClient is the subset of *virtualtime.Client the alarm evaluator
// uses. Keeping it small lets unit tests inject deterministic fault/response
// doubles while production wiring passes the real client through
// SetVirtualTimer/SetVirtualTimerContext.
type virtualTimerClient interface {
	RegisterTimer(ctx context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error)
	CancelTimer(ctx context.Context, timerID string) (*virtualtime.TimerCancelResponse, error)
	Boundary() *virtualtime.EffectBoundary
	PendingTimers() []virtualtime.Timer
}

// virtualTimerPayload describes one scheduled alarm-evaluation pass. It carries
// the cadence/window metadata so a recovered participant can reconcile a wake
// without parsing the timer id.
type virtualTimerPayload struct {
	DueTime        time.Time `json:"dueTime"`
	CadenceSeconds int64     `json:"cadenceSeconds"`
	WindowStart    time.Time `json:"windowStart"`
	WindowEnd      time.Time `json:"windowEnd"`
}

type virtualTimerState struct {
	timerID        string
	idempotencyKey string
	due            time.Time
	leaseToken     string
}

func (e *alarmEvaluator) effectiveTick() time.Duration {
	if e.tick <= 0 {
		return 30 * time.Second
	}
	return e.tick
}

func (e *alarmEvaluator) virtualClient() virtualTimerClient {
	e.stateMu.Lock()
	defer e.stateMu.Unlock()
	return e.vt
}

func (e *alarmEvaluator) clientBoundary() *virtualtime.EffectBoundary {
	vt := e.virtualClient()
	if vt == nil {
		return nil
	}
	return vt.Boundary()
}

func (e *alarmEvaluator) currentBoundary() *virtualtime.EffectBoundary {
	e.stateMu.Lock()
	g := e.guard
	vt := e.vt
	e.stateMu.Unlock()
	if g != nil {
		return g
	}
	if vt != nil {
		return vt.Boundary()
	}
	return nil
}

// mutate runs fn through the configured virtual-time effect boundary. It is
// the validated guard wrapper required for every evaluator state mutation; nil
// guard/boundary preserves default wall-clock behavior.
func (e *alarmEvaluator) mutate(ctx context.Context, name string, fn func() error) error {
	if e.guard == nil {
		if b := e.clientBoundary(); b != nil {
			if ctx == nil {
				ctx = context.Background()
			}
			return b.Mutate(ctx, name, fn)
		}
		return fn()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return e.guard.Mutate(ctx, name, fn)
}

// effect runs a guarded side effect (alarm action/notification dispatch).
func (e *alarmEvaluator) effect(ctx context.Context, name string, fn func() error) error {
	if e.guard == nil {
		if b := e.clientBoundary(); b != nil {
			if ctx == nil {
				ctx = context.Background()
			}
			return b.Effect(ctx, name, fn)
		}
		return fn()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return e.guard.Effect(ctx, name, fn)
}

// ensureGuard preflights the guard boundary so an untracked mutation during an
// active slot fails and poisons before any authority side effect occurs.
func (e *alarmEvaluator) ensureGuard(ctx context.Context, name string) error {
	return e.mutate(ctx, name, func() error { return nil })
}

type virtualLimitsProvider interface {
	EffectiveLimits() virtualtime.Limits
}

func (e *alarmEvaluator) virtualAckTimeout() time.Duration {
	if vt := e.virtualClient(); vt != nil {
		if lp, ok := vt.(virtualLimitsProvider); ok {
			lim := lp.EffectiveLimits().WithDefaults()
			if lim.AckTimeoutMS > 0 {
				return time.Duration(lim.AckTimeoutMS) * time.Millisecond
			}
		}
	}
	return time.Duration((virtualtime.Limits{}).WithDefaults().AckTimeoutMS) * time.Millisecond
}

// ackTimeoutDeliveryBound returns the per-attempt action delivery deadline used
// in virtual mode: strictly below the authority-negotiated ack_timeout with a
// safety margin so a slow external action cannot block the wake past the
// authority's acknowledgement window.
func ackTimeoutDeliveryBound(ackTimeout time.Duration) time.Duration {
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

func boundedActionResult(deliveryCtx context.Context, name string, err error) error {
	if err != nil {
		wrapped := fmt.Errorf("cloudwatch: alarm action %s: %w", name, err)
		// A timeout/cancellation error from a sync publisher/invoker is not
		// proof that downstream settlement did not happen after cancellation
		// raced the return. Fail closed with typed incomplete rather than
		// acknowledging a settled business failure.
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || deliveryCtx.Err() != nil {
			return virtualtime.NewError(virtualtime.CodeIncomplete, wrapped.Error())
		}
		return wrapped
	}
	if ctxErr := deliveryCtx.Err(); ctxErr != nil {
		return virtualtime.NewError(virtualtime.CodeIncomplete,
			fmt.Sprintf("cloudwatch: alarm action %s did not settle before deadline: %v", name, ctxErr))
	}
	return nil
}

// runBoundedActions runs a synchronous tracked action fan-out inside a context
// bounded below the authority AckTimeout. The synchronous call is executed in a
// tracked task; if a publisher ignores cancellation and remains blocked past
// the safety margin, the wake reports incomplete and the task stays pending
// (so quiescence fails) instead of leaving untracked work or returning ok.
func (e *alarmEvaluator) runBoundedActions(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return nil
	}
	ackTimeout := e.virtualAckTimeout()
	bound := ackTimeoutDeliveryBound(ackTimeout)
	if bound <= 0 {
		return fn(ctx)
	}
	// Intentional real-time wait: external action/notification I/O bound below
	// the authority AckTimeout so the wake can still acknowledge in time.
	deliveryCtx, cancelDelivery := context.WithTimeout(ctx, bound)
	defer cancelDelivery()

	var tracked *virtualtime.TrackedTask
	if b := e.currentBoundary(); b != nil {
		if tr := b.CurrentTracker(); tr != nil {
			tt, err := tr.Begin(ctx, virtualtime.TaskEffect, "cloudwatch.action:"+name)
			if err != nil {
				return virtualtime.NewError(virtualtime.CodeIncomplete,
					"cloudwatch: track alarm action effect: "+err.Error())
			}
			tracked = tt
		}
	}

	done := make(chan error, 1)
	go func() {
		err := fn(deliveryCtx)
		if tracked != nil {
			tracked.End()
		}
		done <- err
	}()

	select {
	case err := <-done:
		return boundedActionResult(deliveryCtx, name, err)
	case <-deliveryCtx.Done():
		// Give a publisher that honors ctx cancellation a small slice of the
		// safety margin to report its settled error.
		grace := (ackTimeout - bound) / 2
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
			return boundedActionResult(deliveryCtx, name, err)
		case <-graceCtx.Done():
			return virtualtime.NewError(virtualtime.CodeIncomplete,
				"cloudwatch: alarm action "+name+" did not settle before ack timeout")
		}
	}
}

// SetEffectBoundary attaches or clears the virtual-time guard for evaluator
// internal state. A nil boundary preserves default behavior (and falls back to
// the attached client's boundary, if any). Call before serving concurrent
// traffic.
func (e *alarmEvaluator) SetEffectBoundary(boundary *virtualtime.EffectBoundary) {
	e.stateMu.Lock()
	e.guard = boundary
	e.guardDerived = false
	e.stateMu.Unlock()
}

// SetVirtualTimer attaches or clears the virtual-time timer client. Passing nil
// switches the evaluator back to wall-clock behavior (the default). In virtual
// mode Run does not create a wall ticker; evaluation passes execute only when
// the authority dispatches a wake to HandleVirtualWake.
func (e *alarmEvaluator) SetVirtualTimer(client *virtualtime.Client) {
	var vt virtualTimerClient
	if client != nil {
		vt = client
	}
	if err := e.setVirtualTimerClientContext(context.Background(), vt); err != nil {
		slog.Warn("cloudwatch: configure alarm evaluator virtual timer rejected", "err", err)
	}
}

// SetVirtualTimerContext is the context-aware attach/reattach API. Passing nil
// switches back to wall-clock behavior. During an active slot fence it returns
// a typed error without mutating evaluator state or poisoning the slot when ctx
// lacks a tracked slot/wake/drain context.
func (e *alarmEvaluator) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	var vt virtualTimerClient
	if client != nil {
		vt = client
	}
	return e.setVirtualTimerClientContext(ctx, vt)
}

func (e *alarmEvaluator) setVirtualTimerClient(ctx context.Context, client virtualTimerClient) error {
	return e.setVirtualTimerClientContext(ctx, client)
}

func (e *alarmEvaluator) setVirtualTimerClientContext(ctx context.Context, client virtualTimerClient) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := e.ensureFenceContext(ctx, "virtual timer attach"); err != nil {
		return err
	}
	if client != nil {
		if err := fenceContextAllowed(ctx, client.Boundary(), "virtual timer attach"); err != nil {
			return err
		}
	}
	reserve := e.currentBoundary()
	if reserve == nil && client != nil {
		reserve = client.Boundary()
	}
	run := func(idleCtx context.Context) error {
		return e.setVirtualTimerTx(idleCtx, client)
	}
	if reserve != nil {
		return reserve.Idle(ctx, "cloudwatch.AlarmEvaluator.SetVirtualTimer", run)
	}
	return run(ctx)
}

func (e *alarmEvaluator) setVirtualTimerTx(ctx context.Context, client virtualTimerClient) error {
	if err := e.ensureGuard(ctx, "cloudwatch.AlarmEvaluator.setVirtualTimer"); err != nil {
		return err
	}
	e.stateMu.Lock()
	old := e.vt
	oldGuardDerived := e.guardDerived
	oldID := e.currentTimerID
	oldState, oldHas := e.timers[oldID]
	gen := e.timerGen
	e.stateMu.Unlock()

	if old == client {
		if client == nil {
			return nil
		}
		return e.reconcileVirtualTimersTx(ctx)
	}

	// Switch between two virtual clients. Register the replacement occurrence
	// first so a registration failure leaves the old client/timer untouched;
	// then cancel the old timer, compensating the new timer if that fails.
	if old != nil && client != nil {
		var newState virtualTimerState
		hasNew := false
		if clientReady(client) {
			due := clock.Now().UTC().Add(e.effectiveTick())
			req, st, err := e.buildRegisterRequest(due, gen)
			if err != nil {
				return err
			}
			resp, err := client.RegisterTimer(ctx, req)
			if err != nil {
				return fmt.Errorf("cloudwatch: register initial virtual timer: %w", err)
			}
			st, err = validateRegisterResponse(st, resp)
			if err != nil {
				return err
			}
			newState, hasNew = st, true
		}
		if oldID != "" && oldHas {
			if _, err := old.CancelTimer(ctx, oldID); err != nil {
				if hasNew {
					_, _ = client.CancelTimer(ctx, newState.timerID)
				}
				return fmt.Errorf("cloudwatch: cancel old virtual timer %s: %w", oldID, err)
			}
		}
		err := e.mutate(ctx, "cloudwatch.AlarmEvaluator.setVirtualTimer", func() error {
			e.stateMu.Lock()
			defer e.stateMu.Unlock()
			e.vt = client
			if e.guardDerived {
				e.guard = client.Boundary()
				if e.guard == nil {
					e.guardDerived = false
				}
			} else if e.guard == nil {
				if b := client.Boundary(); b != nil {
					e.guard = b
					e.guardDerived = true
				}
			}
			e.timers = make(map[string]virtualTimerState)
			e.currentTimerID = ""
			e.nextDue = time.Time{}
			e.handled = make(map[string]virtualtime.WakeResult)
			e.handledSeq = nil
			e.timerGen = 0
			if hasNew {
				e.timers[newState.timerID] = newState
				e.currentTimerID = newState.timerID
				e.nextDue = newState.due
				e.timerGen = 1
			}
			return nil
		})
		if err != nil {
			if hasNew {
				_, _ = client.CancelTimer(ctx, newState.timerID)
			}
			if oldID != "" && oldHas {
				_ = e.restoreOldTimer(ctx, old, oldState)
			}
			return err
		}
		e.notify()
		if hasNew {
			return nil
		}
		return e.reconcileVirtualTimersTx(ctx)
	}

	// Detach to wall-clock mode. Canceling the tracked timer is transactional:
	// a cancel failure leaves the old client and timer tracking intact.
	if old != nil && client == nil {
		if oldID != "" && oldHas {
			if _, err := old.CancelTimer(ctx, oldID); err != nil {
				return fmt.Errorf("cloudwatch: cancel virtual timer %s: %w", oldID, err)
			}
		}
		err := e.mutate(ctx, "cloudwatch.AlarmEvaluator.SetVirtualTimer", func() error {
			e.stateMu.Lock()
			defer e.stateMu.Unlock()
			e.vt = nil
			if e.guardDerived || (e.guard != nil && oldGuardDerived) {
				e.guard = nil
				e.guardDerived = false
			}
			e.timers = make(map[string]virtualTimerState)
			e.currentTimerID = ""
			e.nextDue = time.Time{}
			e.handled = make(map[string]virtualtime.WakeResult)
			e.handledSeq = nil
			e.timerGen = 0
			return nil
		})
		if err != nil {
			if oldID != "" && oldHas {
				_ = e.restoreOldTimer(ctx, old, oldState)
			}
			return err
		}
		e.notify()
		return nil
	}

	// First virtual attach. Install the client first, then reconcile the initial
	// evaluation timer. If reconciliation fails the client remains installed
	// (virtual mode stays fail-closed) with no phantom local timer state, and a
	// later ReconcileVirtualTimers can retry.
	err := e.mutate(ctx, "cloudwatch.AlarmEvaluator.SetVirtualTimer", func() error {
		e.stateMu.Lock()
		defer e.stateMu.Unlock()
		e.vt = client
		if e.guard == nil {
			if b := client.Boundary(); b != nil {
				e.guard = b
				e.guardDerived = true
			}
		}
		e.timers = make(map[string]virtualTimerState)
		e.currentTimerID = ""
		e.nextDue = time.Time{}
		e.handled = make(map[string]virtualtime.WakeResult)
		e.handledSeq = nil
		e.timerGen = 0
		return nil
	})
	if err != nil {
		return err
	}
	e.notify()
	if client != nil {
		return e.reconcileVirtualTimersTx(ctx)
	}
	return nil
}

func (e *alarmEvaluator) restoreOldTimer(ctx context.Context, vt virtualTimerClient, st virtualTimerState) error {
	if vt == nil || st.timerID == "" || st.due.IsZero() {
		return nil
	}
	if !clientReady(vt) {
		return nil
	}
	req, restored, err := e.buildRegisterRequestAt(st.due, st.timerID, e.currentGen())
	if err != nil {
		return err
	}
	resp, err := vt.RegisterTimer(ctx, req)
	if err != nil {
		return err
	}
	restored, err = validateRegisterResponse(restored, resp)
	if err != nil {
		return err
	}
	return e.mutate(ctx, "cloudwatch.AlarmEvaluator.restoreVirtualTimer", func() error {
		e.stateMu.Lock()
		defer e.stateMu.Unlock()
		if e.timers == nil {
			e.timers = make(map[string]virtualTimerState)
		}
		e.timers[restored.timerID] = restored
		e.currentTimerID = restored.timerID
		e.nextDue = restored.due
		e.timerGen++
		return nil
	})
}

func (e *alarmEvaluator) currentGen() uint64 {
	e.stateMu.Lock()
	defer e.stateMu.Unlock()
	return e.timerGen
}

func clientReady(vt virtualTimerClient) bool {
	if c, ok := vt.(*virtualtime.Client); ok {
		return c.Attached()
	}
	return true
}

// ensureFenceContext refuses lifecycle/attach/reconcile mutations during an
// active slot fence unless ctx carries a tracked slot context plus a wake or
// drain token, returning a typed error without poisoning the tracker.
func (e *alarmEvaluator) ensureFenceContext(ctx context.Context, op string) error {
	return fenceContextAllowed(ctx, e.currentBoundary(), op)
}

func fenceContextAllowed(ctx context.Context, b *virtualtime.EffectBoundary, op string) error {
	if b == nil || !b.Fenced() {
		return nil
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"cloudwatch: "+op+" rejected while virtual-time slot fence is active without a tracked slot context")
	}
	if virtualtime.WakeTokenFromContext(ctx) == "" && virtualtime.DrainTokenFromContext(ctx) == "" {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"cloudwatch: "+op+" rejected while virtual-time slot fence is active without a wake or drain token")
	}
	return nil
}

func inTrackedSlotContext(ctx context.Context) bool {
	_, ok := virtualtime.SlotTokenFromContext(ctx)
	return ok
}

// ReconcileVirtualTimers ensures one evaluation-cadence timer is registered for
// the attached virtual client. It is idempotent when the timer is already
// tracked and adopts an existing pending owner timer after reconnect. During
// an active slot fence it requires a tracked slot/wake/drain context and
// otherwise returns a typed error without poisoning.
func (e *alarmEvaluator) ReconcileVirtualTimers(ctx context.Context) error {
	if e.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if inTrackedSlotContext(ctx) {
		return e.reconcileVirtualTimersTx(ctx)
	}
	if err := e.ensureFenceContext(ctx, "virtual timer reconcile"); err != nil {
		return err
	}
	reserve := e.currentBoundary()
	if reserve == nil {
		return e.reconcileVirtualTimersTx(ctx)
	}
	return reserve.Idle(ctx, "cloudwatch.AlarmEvaluator.ReconcileVirtualTimers", func(idleCtx context.Context) error {
		return e.reconcileVirtualTimersTx(idleCtx)
	})
}

func (e *alarmEvaluator) reconcileVirtualTimersTx(ctx context.Context) error {
	vt := e.virtualClient()
	if vt == nil {
		return nil
	}
	if err := e.ensureGuard(ctx, "cloudwatch.AlarmEvaluator.ReconcileVirtualTimers"); err != nil {
		return err
	}
	e.stateMu.Lock()
	hasTimer := e.currentTimerID != "" && e.timers[e.currentTimerID].timerID != ""
	gen := e.timerGen
	e.stateMu.Unlock()
	if hasTimer {
		return nil
	}
	if !clientReady(vt) {
		return nil
	}
	if cand, ok := e.findPendingManagedTimer(vt); ok {
		return e.recordTimerLocal(ctx, cand, "", false)
	}
	due := clock.Now().UTC().Add(e.effectiveTick())
	req, st, err := e.buildRegisterRequest(due, gen)
	if err != nil {
		return err
	}
	resp, err := vt.RegisterTimer(ctx, req)
	if err != nil {
		return fmt.Errorf("cloudwatch: register virtual evaluation timer: %w", err)
	}
	st, err = validateRegisterResponse(st, resp)
	if err != nil {
		return err
	}
	return e.recordTimerLocal(ctx, st, "", true)
}

func (e *alarmEvaluator) findPendingManagedTimer(vt virtualTimerClient) (virtualTimerState, bool) {
	var best virtualTimerState
	found := false
	for _, t := range vt.PendingTimers() {
		if t.OwnerID != virtualTimerOwnerID {
			continue
		}
		if t.Kind != "" && t.Kind != virtualTimerKind {
			continue
		}
		if !strings.HasPrefix(t.TimerID, virtualTimerPrefix) {
			continue
		}
		if t.State != "" && t.State != "pending" {
			continue
		}
		due := t.DueTime.Time.UTC()
		if due.IsZero() {
			if parsed, ok := parseVirtualTimerID(t.TimerID); ok {
				due = parsed
			}
		}
		lease := t.LeaseToken
		st := virtualTimerState{
			timerID:        t.TimerID,
			idempotencyKey: t.IdempotencyKey,
			due:            due,
			leaseToken:     lease,
		}
		if !found || due.Before(best.due) {
			best = st
			found = true
		}
	}
	return best, found
}

func virtualTimerIDFor(due time.Time) string {
	return virtualTimerPrefix + strconv.FormatInt(due.UTC().UnixNano(), 10)
}

func parseVirtualTimerID(timerID string) (time.Time, bool) {
	if !strings.HasPrefix(timerID, virtualTimerPrefix) {
		return time.Time{}, false
	}
	rest := strings.TrimPrefix(timerID, virtualTimerPrefix)
	if rest == "" || strings.Contains(rest, "/") {
		return time.Time{}, false
	}
	nanos, err := strconv.ParseInt(rest, 10, 64)
	if err != nil || nanos <= 0 {
		return time.Time{}, false
	}
	return time.Unix(0, nanos).UTC(), true
}

func (e *alarmEvaluator) buildRegisterRequest(due time.Time, gen uint64) (virtualtime.TimerRegisterRequest, virtualTimerState, error) {
	return e.buildRegisterRequestAt(due, virtualTimerIDFor(due), gen)
}

func (e *alarmEvaluator) buildRegisterRequestAt(due time.Time, timerID string, gen uint64) (virtualtime.TimerRegisterRequest, virtualTimerState, error) {
	due = due.UTC()
	tick := e.effectiveTick()
	payload, err := json.Marshal(virtualTimerPayload{
		DueTime:        due,
		CadenceSeconds: int64(tick / time.Second),
		WindowStart:    due.Add(-tick),
		WindowEnd:      due,
	})
	if err != nil {
		return virtualtime.TimerRegisterRequest{}, virtualTimerState{}, err
	}
	idemKey := fmt.Sprintf("%s/g%d", timerID, gen)
	req := virtualtime.TimerRegisterRequest{
		TimerID:        timerID,
		IdempotencyKey: idemKey,
		OwnerID:        virtualTimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(due),
		Kind:           virtualTimerKind,
		Payload:        payload,
	}
	st := virtualTimerState{
		timerID:        timerID,
		idempotencyKey: idemKey,
		due:            due,
	}
	return req, st, nil
}

func validateRegisterResponse(st virtualTimerState, resp *virtualtime.TimerRegisterResponse) (virtualTimerState, error) {
	if resp == nil {
		return st, errors.New("cloudwatch: virtual timer registration returned no response")
	}
	if resp.Timer.State != "" && resp.Timer.State != "pending" {
		return st, fmt.Errorf("cloudwatch: virtual timer %s registered in state %q", st.timerID, resp.Timer.State)
	}
	if resp.Timer.TimerID != "" {
		st.timerID = resp.Timer.TimerID
	}
	if resp.LeaseToken != "" {
		st.leaseToken = resp.LeaseToken
	} else if resp.Timer.LeaseToken != "" {
		st.leaseToken = resp.Timer.LeaseToken
	}
	return st, nil
}

func (e *alarmEvaluator) recordTimerLocal(ctx context.Context, st virtualTimerState, replaceOldID string, bumpGen bool) error {
	return e.mutate(ctx, "cloudwatch.AlarmEvaluator.virtualTimers.record", func() error {
		e.stateMu.Lock()
		defer e.stateMu.Unlock()
		if e.timers == nil {
			e.timers = make(map[string]virtualTimerState)
		}
		if replaceOldID != "" {
			delete(e.timers, replaceOldID)
		}
		e.timers[st.timerID] = st
		e.currentTimerID = st.timerID
		e.nextDue = st.due
		if bumpGen {
			e.timerGen++
		}
		return nil
	})
}

func (e *alarmEvaluator) commitWakeLocal(ctx context.Context, oldTimerID string, next virtualTimerState, wakeKey string, res virtualtime.WakeResult) error {
	return e.mutate(ctx, "cloudwatch.AlarmEvaluator.HandleVirtualWake", func() error {
		e.stateMu.Lock()
		defer e.stateMu.Unlock()
		if oldTimerID != "" {
			delete(e.timers, oldTimerID)
		}
		if next.timerID != "" {
			if e.timers == nil {
				e.timers = make(map[string]virtualTimerState)
			}
			e.timers[next.timerID] = next
			e.currentTimerID = next.timerID
			e.nextDue = next.due
			e.timerGen++
		} else if e.currentTimerID == oldTimerID {
			e.currentTimerID = ""
			e.nextDue = time.Time{}
		}
		recordHandledLocked(e, wakeKey, res)
		return nil
	})
}

func (e *alarmEvaluator) recordHandled(ctx context.Context, wakeKey string, res virtualtime.WakeResult) error {
	return e.mutate(ctx, "cloudwatch.AlarmEvaluator.virtualWakes.record", func() error {
		e.stateMu.Lock()
		defer e.stateMu.Unlock()
		recordHandledLocked(e, wakeKey, res)
		return nil
	})
}

func recordHandledLocked(e *alarmEvaluator, key string, res virtualtime.WakeResult) {
	if key == "" {
		return
	}
	if e.handled == nil {
		e.handled = make(map[string]virtualtime.WakeResult)
	}
	if _, ok := e.handled[key]; ok {
		return
	}
	e.handled[key] = res
	e.handledSeq = append(e.handledSeq, key)
	for len(e.handledSeq) > maxHandledWakes {
		oldest := e.handledSeq[0]
		e.handledSeq = e.handledSeq[1:]
		delete(e.handled, oldest)
	}
}

func (e *alarmEvaluator) notify() {
	if e.changed == nil {
		return
	}
	select {
	case e.changed <- struct{}{}:
	default:
	}
}

func virtualWakeKey(wake virtualtime.WakeEvent) string {
	if wake.TimerID != "" {
		return wake.TimerID + "|" + wake.LeaseToken + "|" + wake.DueTime.UTC().Format(time.RFC3339Nano)
	}
	if wake.WakeID != "" {
		return wake.SlotID + "|" + wake.WakeID + "|" + wake.LeaseToken
	}
	return ""
}

func wakeIncompleteResult(message string) virtualtime.WakeResult {
	return virtualtime.WakeResult{
		Result: virtualtime.AckIncomplete,
		Error: &virtualtime.AckError{
			Code:    string(virtualtime.CodeIncomplete),
			Message: message,
		},
	}
}

// HandleVirtualWake executes one alarm-evaluation pass inside the tracked
// active-slot context supplied by the virtual-time client. Alarm state/history
// writes and action/notification fan-out are guarded effects that settle
// synchronously before the result is returned. A new evaluation-cadence timer
// is registered before the wake is committed; duplicate/stale wakes are
// idempotent no-ops and never repeat alarm actions.
func (e *alarmEvaluator) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	// The protocol requires a participant to serialize its own wakes even if a
	// duplicate delivery arrives concurrently.
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()

	vt := e.virtualClient()
	if vt == nil {
		return wakeIncompleteResult("cloudwatch alarm evaluator virtual timer client is not configured"), nil
	}

	// Duplicate/replayed wakes return the cached result before any guard
	// preflight or mutation, so an at-least-once redelivery can never repeat
	// alarm actions or poison a slot.
	key := virtualWakeKey(wake)
	e.stateMu.Lock()
	if rec, ok := e.handled[key]; ok {
		e.stateMu.Unlock()
		return rec, nil
	}
	currentID := e.currentTimerID
	st, tracked := e.timers[wake.TimerID]
	gen := e.timerGen
	e.stateMu.Unlock()

	if err := e.ensureGuard(ctx, "cloudwatch.AlarmEvaluator.HandleVirtualWake"); err != nil {
		return wakeIncompleteResult("cloudwatch alarm evaluator wake is not tracked: " + err.Error()), nil
	}

	if !tracked {
		if currentID != "" {
			// Stale occurrence of our own timer after it was already advanced.
			if strings.HasPrefix(wake.TimerID, virtualTimerPrefix) {
				return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
			}
			return wakeIncompleteResult("unknown cloudwatch alarm evaluator timer id " + wake.TimerID), nil
		}
		// Empty local tracking (for example after a restart before reconcile):
		// recover the occurrence from a well-formed timer id.
		due, ok := parseVirtualTimerID(wake.TimerID)
		if !ok {
			if strings.HasPrefix(wake.TimerID, virtualTimerPrefix) {
				return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
			}
			return wakeIncompleteResult("unknown cloudwatch alarm evaluator timer id " + wake.TimerID), nil
		}
		if !wake.DueTime.Time.IsZero() && !wake.DueTime.Time.Equal(due) {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		st = virtualTimerState{timerID: wake.TimerID, due: due, leaseToken: wake.LeaseToken}
		tracked = true
	}
	if tracked {
		if wake.LeaseToken != "" && st.leaseToken != "" && wake.LeaseToken != st.leaseToken {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		if !wake.DueTime.Time.IsZero() && !st.due.IsZero() && !wake.DueTime.Time.Equal(st.due) {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
	}

	slotTime := wake.SlotTime.Time.UTC()
	if slotTime.IsZero() {
		slotTime = st.due.UTC()
	}
	if slotTime.IsZero() {
		slotTime = clock.Now().UTC()
	}

	evalErr := e.evaluateAllAt(ctx, slotTime)
	if evalErr != nil && virtualtime.IsCode(evalErr, virtualtime.CodeIncomplete) {
		res := wakeIncompleteResult("cloudwatch alarm evaluation is not tracked: " + evalErr.Error())
		_ = e.recordHandled(ctx, key, res)
		return res, nil
	}

	base := slotTime
	if !wake.DueTime.Time.IsZero() && wake.DueTime.Time.After(base) {
		base = wake.DueTime.Time.UTC()
	}
	if !st.due.IsZero() && st.due.After(base) {
		base = st.due.UTC()
	}
	nextDue := base.Add(e.effectiveTick())
	req, nextState, err := e.buildRegisterRequest(nextDue, gen)
	if err != nil {
		res := wakeIncompleteResult("cloudwatch: build next evaluation timer: " + err.Error())
		_ = e.recordHandled(ctx, key, res)
		return res, nil
	}
	resp, err := vt.RegisterTimer(ctx, req)
	if err != nil {
		res := wakeIncompleteResult("cloudwatch: register next evaluation timer: " + err.Error())
		_ = e.recordHandled(ctx, key, res)
		return res, nil
	}
	nextState, err = validateRegisterResponse(nextState, resp)
	if err != nil {
		res := wakeIncompleteResult("cloudwatch: validate next evaluation timer: " + err.Error())
		_ = e.recordHandled(ctx, key, res)
		return res, nil
	}

	res := virtualtime.WakeResult{
		Result:           virtualtime.AckOK,
		CascadedTimerIDs: []string{nextState.timerID},
	}
	if evalErr != nil {
		res.Result = virtualtime.AckFailed
		res.Error = &virtualtime.AckError{Code: "AlarmEvaluationFailed", Message: evalErr.Error(), Retryable: false}
	}
	if err := e.commitWakeLocal(ctx, st.timerID, nextState, key, res); err != nil {
		// Compensate the newly registered occurrence; the wake is incomplete.
		_, _ = vt.CancelTimer(ctx, nextState.timerID)
		return wakeIncompleteResult("cloudwatch: commit evaluation wake state: " + err.Error()), nil
	}
	return res, nil
}

// ResetVirtualState cancels all authority-dispatched alarm-evaluation timers
// and clears local timer, handled-wake, and generation state. Cancellation is
// transactional: a failure restores already-canceled timers and leaves local
// state intact, returning the error.
func (e *alarmEvaluator) ResetVirtualState(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()
	run := func(idleCtx context.Context) error {
		if err := e.mutate(idleCtx, "cloudwatch.AlarmEvaluator.ResetVirtualState", func() error { return nil }); err != nil {
			return err
		}
		vt := e.virtualClient()
		e.stateMu.Lock()
		ids := make([]string, 0, len(e.timers))
		for id := range e.timers {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		states := make([]virtualTimerState, 0, len(ids))
		for _, id := range ids {
			states = append(states, e.timers[id])
		}
		e.stateMu.Unlock()
		var canceled []virtualTimerState
		for _, st := range states {
			if vt == nil || st.timerID == "" {
				continue
			}
			if _, err := vt.CancelTimer(idleCtx, st.timerID); err != nil {
				restore := e.restoreResetCanceled(idleCtx, vt, canceled)
				return errors.Join(fmt.Errorf("cloudwatch: reset cancel virtual timer %s: %w", st.timerID, err), restore)
			}
			canceled = append(canceled, st)
		}
		if err := e.mutate(idleCtx, "cloudwatch.AlarmEvaluator.ResetVirtualState", func() error {
			e.stateMu.Lock()
			defer e.stateMu.Unlock()
			e.timers = make(map[string]virtualTimerState)
			e.currentTimerID = ""
			e.nextDue = time.Time{}
			e.handled = make(map[string]virtualtime.WakeResult)
			e.handledSeq = nil
			e.timerGen++
			return nil
		}); err != nil {
			return errors.Join(err, e.restoreResetCanceled(idleCtx, vt, canceled))
		}
		e.notify()
		return nil
	}
	if boundary := e.currentBoundary(); boundary != nil {
		if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok && !boundary.Fenced() {
			return boundary.Idle(ctx, "cloudwatch.AlarmEvaluator.ResetVirtualState", run)
		}
	}
	return run(ctx)
}

func (e *alarmEvaluator) restoreResetCanceled(ctx context.Context, vt virtualTimerClient, canceled []virtualTimerState) error {
	if vt == nil || len(canceled) == 0 {
		return nil
	}
	_ = e.mutate(ctx, "cloudwatch.AlarmEvaluator.ResetVirtualState.restoreGen", func() error {
		e.stateMu.Lock()
		e.timerGen++
		e.stateMu.Unlock()
		return nil
	})
	var errs []error
	for i := len(canceled) - 1; i >= 0; i-- {
		if err := e.restoreOldTimer(ctx, vt, canceled[i]); err != nil {
			errs = append(errs, fmt.Errorf("cloudwatch: restore virtual timer %s: %w", canceled[i].timerID, err))
		}
	}
	return errors.Join(errs...)
}
