package monitoring

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/virtualtime"
)

const (
	// monitoringTimerOwnerID is the virtual-time timer owner for the Cloud
	// Monitoring alert-policy evaluator. It is stable so authority ordering
	// (due_time, owner_id, timer_id) is deterministic across restarts.
	monitoringTimerOwnerID = "gcp-cloud-monitoring"
	// monitoringTimerKind is the timer kind carried by evaluator timers.
	monitoringTimerKind = "monitoring-evaluation"
	// monitoringTimerPrefix prefixes every deterministic evaluator timer id.
	monitoringTimerPrefix = "gcp-monitoring/evaluation/"
	// evaluationTriggerCadence marks a fixed-cadence evaluation timer.
	evaluationTriggerCadence = "cadence"
	// evaluationTriggerWindowBoundary is reserved for condition-window boundary
	// timers. The evaluator currently drives all condition windows from the
	// cadence timer and records this trigger in the timer payload so future
	// boundary timers share the same payload schema.
	evaluationTriggerWindowBoundary = "window-boundary"
)

// virtualTimerClient is the subset of *virtualtime.Client the evaluator uses.
// Keeping it small lets unit tests inject a deterministic stub while production
// wiring passes the real client through SetVirtualTimer.
type virtualTimerClient interface {
	RegisterTimer(ctx context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error)
	CancelTimer(ctx context.Context, timerID string) (*virtualtime.TimerCancelResponse, error)
	Boundary() *virtualtime.EffectBoundary
}

// evaluationTimerPayload is the opaque payload of an evaluator timer. It records
// the trigger class (evaluation cadence or a condition-window boundary), the
// due instant, and the cadence so a reconciled wake can be interpreted without
// parsing the timer id.
type evaluationTimerPayload struct {
	Trigger    string    `json:"trigger"`
	DueTime    time.Time `json:"dueTime"`
	IntervalMS int64     `json:"intervalMs,omitempty"`
}

type virtualTimerState struct {
	timerID        string
	idempotencyKey string
	due            time.Time
	trigger        string
	intervalMS     int64
}

type evaluatorTimerSnapshot struct {
	timers               map[string]virtualTimerState
	activeTimerID        string
	timerGen             uint64
	lastEvaluatedDue     time.Time
	lastEvaluatedTimerID string
}

// SetVirtualTimer installs the virtual-time client used to drive alert-policy
// evaluation. Passing nil switches the evaluator back to wall-clock behavior
// (the default) and cancels any tracked authority timer. The client's effect
// boundary is derived as the evaluator guard when no explicit guard is set, and
// pre-existing/evaluation cadence is reconciled immediately.
//
// SetVirtualTimer uses context.Background and therefore rejects safely when
// called inside an active virtual-time slot fence. Callers attaching during a
// lifecycle flow should use SetVirtualTimerContext and then
// ReconcileVirtualTimers(ctx) with a valid context.
func (e *Evaluator) SetVirtualTimer(client *virtualtime.Client) {
	if err := e.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("monitoring: configure virtual timer rejected", "err", err)
	}
}

// SetVirtualTimerContext is the context-aware attach/reattach API. Passing nil
// switches back to wall-clock behavior. During an active slot fence it returns
// a typed error without mutating evaluator state or poisoning the slot when ctx
// lacks a tracked slot/wake/drain context.
func (e *Evaluator) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	var vt virtualTimerClient
	if client != nil {
		vt = client
	}
	return e.setVirtualTimerClientContext(ctx, vt)
}

// setVirtualTimerClient is the test seam used by package tests to install a
// fake virtual timer client. Production callers use SetVirtualTimerContext.
func (e *Evaluator) setVirtualTimerClient(client virtualTimerClient) {
	if err := e.setVirtualTimerClientContext(context.Background(), client); err != nil {
		slog.Warn("monitoring: configure virtual timer failed", "err", err)
	}
}

func (e *Evaluator) setVirtualTimerClientContext(ctx context.Context, client virtualTimerClient) error {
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
	return e.withIdleBoundary(ctx, reserve, "monitoring.Evaluator.SetVirtualTimer", func(idleCtx context.Context) error {
		oldClient := e.virtualClient()
		if oldClient == client && client == nil {
			return nil
		}
		if oldClient == client && client != nil {
			if err := e.ensureGuardDerived(idleCtx, client); err != nil {
				return err
			}
			return e.reconcileVirtualTimersTx(idleCtx)
		}

		snap := e.snapshotTimerState()
		oldGuard := e.currentGuard()

		if client != nil {
			if err := e.ensureGuardDerived(idleCtx, client); err != nil {
				return err
			}
		}

		if client == nil {
			// Disabling virtual mode cancels tracked authority timers before the
			// local state is cleared. A cancellation failure leaves the old
			// client and timer tracking intact.
			if oldClient != nil && len(snap.timers) > 0 {
				if err := e.cancelTrackedTimers(idleCtx, oldClient, snap.timers); err != nil {
					return err
				}
			}
			if err := e.replaceVirtualState(idleCtx, nil, evaluatorTimerSnapshot{
				timers: make(map[string]virtualTimerState),
			}); err != nil {
				if oldClient != nil && len(snap.timers) > 0 {
					if rerr := e.restoreAuthorityTimers(idleCtx, oldClient, snap.timers); rerr != nil {
						return errors.Join(err, fmt.Errorf("monitoring: restore timers after local clear failure: %w", rerr))
					}
				}
				return err
			}
			if oldGuard != nil && oldGuard != e.currentGuard() {
				if err := e.setGuardLocal(idleCtx, oldGuard); err != nil {
					return err
				}
			}
			return nil
		}

		// Attach/switch to a virtual client: clear local tracking and reconcile
		// the first evaluation cadence timer. Any registration failure rolls the
		// client, guard and timer tracking back to their previous state.
		if err := e.replaceVirtualState(idleCtx, client, evaluatorTimerSnapshot{
			timers: make(map[string]virtualTimerState),
		}); err != nil {
			return err
		}
		if err := e.reconcileVirtualTimersTx(idleCtx); err != nil {
			newSnap := e.snapshotTimerState()
			compErrs := e.compensateNewTimers(idleCtx, client, newSnap, snap)
			if rerr := e.replaceVirtualState(idleCtx, oldClient, snap); rerr != nil {
				compErrs = append(compErrs, fmt.Errorf("monitoring: rollback virtual timer state: %w", rerr))
			}
			if oldGuard != e.currentGuard() {
				if gerr := e.setGuardLocal(idleCtx, oldGuard); gerr != nil {
					compErrs = append(compErrs, fmt.Errorf("monitoring: rollback effect boundary: %w", gerr))
				}
			}
			return errors.Join(append([]error{err}, compErrs...)...)
		}

		// A successful switch away from an older client cancels that client's
		// obsolete timer occurrences (a reconnect that reuses the same
		// deterministic timer id is left untouched). Cancellation failure rolls
		// the attach back to the previous client and timer tracking.
		newSnap := e.snapshotTimerState()
		if oldClient != nil && len(snap.timers) > 0 {
			obsolete := make(map[string]virtualTimerState)
			for id, st := range snap.timers {
				if _, reused := newSnap.timers[id]; !reused {
					obsolete[id] = st
				}
			}
			if len(obsolete) > 0 {
				if cerr := e.cancelTrackedTimers(idleCtx, oldClient, obsolete); cerr != nil {
					compErrs := e.compensateNewTimers(idleCtx, client, newSnap, snap)
					if rerr := e.replaceVirtualState(idleCtx, oldClient, snap); rerr != nil {
						compErrs = append(compErrs, fmt.Errorf("monitoring: rollback virtual timer state: %w", rerr))
					}
					if oldGuard != e.currentGuard() {
						if gerr := e.setGuardLocal(idleCtx, oldGuard); gerr != nil {
							compErrs = append(compErrs, fmt.Errorf("monitoring: rollback effect boundary: %w", gerr))
						}
					}
					return errors.Join(append([]error{cerr}, compErrs...)...)
				}
			}
		}
		return nil
	})
}

// compensateNewTimers cancels timers registered for a failed attach/switch,
// skipping ids that were already active on the previous client so a reconnect
// reusing a deterministic id never cancels the original authority timer.
func (e *Evaluator) compensateNewTimers(ctx context.Context, client virtualTimerClient, newSnap, oldSnap evaluatorTimerSnapshot) []error {
	var compErrs []error
	for id, st := range newSnap.timers {
		if _, reused := oldSnap.timers[id]; reused {
			continue
		}
		if _, cerr := client.CancelTimer(ctx, st.timerID); cerr != nil {
			compErrs = append(compErrs, fmt.Errorf("monitoring: compensate cancel timer %s: %w", st.timerID, cerr))
		}
	}
	return compErrs
}

// ensureFenceContext refuses lifecycle/attach/reconcile mutations during an
// active slot fence unless ctx carries a tracked slot context plus a wake/drain
// token, returning a typed error without poisoning the tracker.
func (e *Evaluator) ensureFenceContext(ctx context.Context, op string) error {
	return fenceContextAllowed(ctx, e.currentBoundary(), op)
}

func fenceContextAllowed(ctx context.Context, b *virtualtime.EffectBoundary, op string) error {
	if b == nil || !b.Fenced() {
		return nil
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"monitoring: "+op+" rejected while virtual-time slot fence is active without a tracked slot context")
	}
	if virtualtime.WakeTokenFromContext(ctx) == "" && virtualtime.DrainTokenFromContext(ctx) == "" {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"monitoring: "+op+" rejected while virtual-time slot fence is active without a wake or drain token")
	}
	return nil
}

// ReconcileVirtualTimers registers the evaluation cadence timer when no timer is
// tracked. It is safe to call at startup/attach or after a store restore and is
// idempotent when a cadence timer is already tracked. During an active slot
// fence it requires a tracked slot/wake/drain context and otherwise returns a
// typed error without poisoning.
func (e *Evaluator) ReconcileVirtualTimers(ctx context.Context) error {
	if e.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		return e.reconcileVirtualTimersTx(ctx)
	}
	if err := e.ensureFenceContext(ctx, "virtual timer reconcile"); err != nil {
		return err
	}
	return e.withIdle(ctx, "monitoring.Evaluator.ReconcileVirtualTimers", func(idleCtx context.Context) error {
		return e.reconcileVirtualTimersTx(idleCtx)
	})
}

// reconcileVirtualTimersTx performs cadence-timer reconciliation inside an
// already-held idle reservation (or tracked slot context). The cadence timer is
// installed unconditionally so alert policies created or updated after attach
// are evaluated at the next cadence without needing a CRUD-time timer hook.
func (e *Evaluator) reconcileVirtualTimersTx(ctx context.Context) error {
	if e.virtualClient() == nil {
		return nil
	}
	if err := e.ensureGuard(ctx, "monitoring.Evaluator.ReconcileVirtualTimers"); err != nil {
		return err
	}
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	if e.vt == nil {
		return nil
	}
	if e.activeTimerID != "" {
		if _, ok := e.timers[e.activeTimerID]; ok {
			return nil
		}
	}
	now := e.reconcileNow()
	due := now.Add(e.tick)
	_, err := e.registerTimerTxLocked(ctx, due, evaluationTriggerCadence)
	return err
}

// reconcileNow returns the virtual instant used to anchor a new cadence timer.
// In virtual mode the installed VirtualClock reports the cached committed time;
// in fixed-clock tests it reports the test instant.
func (e *Evaluator) reconcileNow() time.Time {
	return clock.Now().UTC()
}

// SetEffectBoundary attaches or clears the virtual-time guard. Call it before
// serving concurrent traffic; SetVirtualTimer derives the client boundary
// automatically when no explicit guard is installed.
func (e *Evaluator) SetEffectBoundary(guard *virtualtime.EffectBoundary) {
	if err := e.mutate(context.Background(), "monitoring.Evaluator.SetEffectBoundary", func() error {
		e.guard = guard
		return nil
	}); err != nil {
		// Guard wiring is a pre-serving setter; a rejection means it was called
		// untracked inside an active slot fence and poisoned the slot.
		return
	}
}

func (e *Evaluator) currentGuard() *virtualtime.EffectBoundary {
	return e.guard
}

func (e *Evaluator) setGuardLocal(ctx context.Context, guard *virtualtime.EffectBoundary) error {
	return e.mutate(ctx, "monitoring.Evaluator.setGuard", func() error {
		e.guard = guard
		return nil
	})
}

func (e *Evaluator) ensureGuardDerived(ctx context.Context, client virtualTimerClient) error {
	if client == nil {
		return nil
	}
	b := client.Boundary()
	if b == nil || e.currentGuard() != nil {
		return nil
	}
	return e.setGuardLocal(ctx, b)
}

// mutate runs fn through the configured virtual-time effect boundary. It is the
// validated guard wrapper required for every evaluator state mutation; with a
// nil guard fn runs directly so default wall-clock behavior is unchanged.
func (e *Evaluator) mutate(ctx context.Context, name string, fn func() error) error {
	if fn == nil {
		return nil
	}
	if e.guard == nil {
		return fn()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return e.guard.Mutate(ctx, name, fn)
}

// effect runs a tracked side effect (incident/notification mutation or a full
// evaluation pass) through the configured boundary. With a nil guard it is a
// direct call.
func (e *Evaluator) effect(ctx context.Context, name string, fn func() error) error {
	if fn == nil {
		return nil
	}
	if e.guard == nil {
		return fn()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return e.guard.Effect(ctx, name, fn)
}

func (e *Evaluator) ensureGuard(ctx context.Context, name string) error {
	return e.mutate(ctx, name, func() error { return nil })
}

// withIdle reserves the current effect boundary for an idle transaction so a
// slot_begin/BindSlot waits for the whole authority+local sync to finish (or
// fails with typed AdvanceInProgress before any mutation if already fenced).
func (e *Evaluator) withIdle(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return e.withIdleBoundary(ctx, e.currentBoundary(), name, fn)
}

func (e *Evaluator) withIdleBoundary(ctx context.Context, b *virtualtime.EffectBoundary, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return nil
	}
	if b == nil {
		return fn(ctx)
	}
	return b.Idle(ctx, name, fn)
}

func (e *Evaluator) currentBoundary() *virtualtime.EffectBoundary {
	if e.guard != nil {
		return e.guard
	}
	if vt := e.virtualClient(); vt != nil {
		return vt.Boundary()
	}
	return nil
}

func (e *Evaluator) isVirtualMode() bool {
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	return e.vt != nil
}

func (e *Evaluator) virtualClient() virtualTimerClient {
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	return e.vt
}

func cloneTimerMap(src map[string]virtualTimerState) map[string]virtualTimerState {
	out := make(map[string]virtualTimerState, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

func (e *Evaluator) snapshotTimerState() evaluatorTimerSnapshot {
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	return evaluatorTimerSnapshot{
		timers:               cloneTimerMap(e.timers),
		activeTimerID:        e.activeTimerID,
		timerGen:             e.timerGen,
		lastEvaluatedDue:     e.lastEvaluatedDue,
		lastEvaluatedTimerID: e.lastEvaluatedTimerID,
	}
}

func (e *Evaluator) replaceVirtualState(ctx context.Context, client virtualTimerClient, snap evaluatorTimerSnapshot) error {
	timers := cloneTimerMap(snap.timers)
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	return e.mutate(ctx, "monitoring.Evaluator.virtualTimerState", func() error {
		e.vt = client
		e.timers = timers
		e.activeTimerID = snap.activeTimerID
		e.timerGen = snap.timerGen
		e.lastEvaluatedDue = snap.lastEvaluatedDue
		e.lastEvaluatedTimerID = snap.lastEvaluatedTimerID
		return nil
	})
}

func evaluationTimerIDFor(due time.Time) string {
	return monitoringTimerPrefix + strconv.FormatInt(due.UTC().UnixNano(), 10)
}

// parseEvaluationTimerID recovers the due instant from a deterministic
// evaluator timer id. It backs wake reconciliation when the in-memory timer map
// is empty after reconnect/restart.
func parseEvaluationTimerID(timerID string) (time.Time, bool) {
	if !strings.HasPrefix(timerID, monitoringTimerPrefix) {
		return time.Time{}, false
	}
	rest := strings.TrimPrefix(timerID, monitoringTimerPrefix)
	if rest == "" || strings.Contains(rest, "/") {
		return time.Time{}, false
	}
	nanos, err := strconv.ParseInt(rest, 10, 64)
	if err != nil || nanos <= 0 {
		return time.Time{}, false
	}
	return time.Unix(0, nanos).UTC(), true
}

func (e *Evaluator) timerPayloadFor(due time.Time, trigger string, interval time.Duration) (json.RawMessage, error) {
	p := evaluationTimerPayload{
		Trigger:    trigger,
		DueTime:    due.UTC(),
		IntervalMS: interval.Milliseconds(),
	}
	b, err := json.Marshal(p)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(b), nil
}

func (e *Evaluator) idempotencyKeyLocked(timerID string) string {
	return timerID + "/g" + strconv.FormatUint(e.timerGen, 10)
}

// registerAuthorityTimerLocked creates the authority timer registration for one
// evaluator occurrence. The caller holds e.timerMu (or is the sole attach path).
func (e *Evaluator) registerAuthorityTimerLocked(ctx context.Context, due time.Time, trigger string) (virtualTimerState, error) {
	if e.vt == nil {
		return virtualTimerState{}, errors.New("monitoring: virtual timer client is not configured")
	}
	timerID := evaluationTimerIDFor(due)
	idemKey := e.idempotencyKeyLocked(timerID)
	payload, err := e.timerPayloadFor(due, trigger, e.tick)
	if err != nil {
		return virtualTimerState{}, fmt.Errorf("monitoring: encode timer payload for %s: %w", timerID, err)
	}
	resp, err := e.vt.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
		TimerID:        timerID,
		IdempotencyKey: idemKey,
		OwnerID:        monitoringTimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(due),
		Kind:           monitoringTimerKind,
		Payload:        payload,
	})
	if err != nil {
		return virtualTimerState{}, err
	}
	if resp == nil {
		return virtualTimerState{}, errors.New("monitoring: virtual timer registration returned no response")
	}
	if resp.Timer.State != "" && resp.Timer.State != "pending" {
		return virtualTimerState{}, fmt.Errorf("monitoring: virtual timer %s registered in state %q", timerID, resp.Timer.State)
	}
	return virtualTimerState{
		timerID:        timerID,
		idempotencyKey: idemKey,
		due:            due.UTC(),
		trigger:        trigger,
		intervalMS:     e.tick.Milliseconds(),
	}, nil
}

// registerAuthorityTimerState re-registers an existing tracked timer state on
// the same client (used to roll back a partially completed cancellation).
func (e *Evaluator) registerAuthorityTimerState(ctx context.Context, client virtualTimerClient, st virtualTimerState) error {
	if client == nil {
		return errors.New("monitoring: no virtual timer client for restore")
	}
	interval := time.Duration(st.intervalMS) * time.Millisecond
	if st.intervalMS == 0 {
		interval = e.tick
	}
	payload, err := e.timerPayloadFor(st.due, st.trigger, interval)
	if err != nil {
		return err
	}
	resp, err := client.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
		TimerID:        st.timerID,
		IdempotencyKey: st.idempotencyKey,
		OwnerID:        monitoringTimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(st.due),
		Kind:           monitoringTimerKind,
		Payload:        payload,
	})
	if err != nil {
		return err
	}
	if resp != nil && resp.Timer.State != "" && resp.Timer.State != "pending" {
		return fmt.Errorf("monitoring: restored virtual timer %s in state %q", st.timerID, resp.Timer.State)
	}
	return nil
}

// registerTimerTxLocked registers and locally records one new cadence timer,
// compensating the authority registration if the local guarded commit fails.
func (e *Evaluator) registerTimerTxLocked(ctx context.Context, due time.Time, trigger string) (virtualTimerState, error) {
	state, err := e.registerAuthorityTimerLocked(ctx, due, trigger)
	if err != nil {
		return virtualTimerState{}, err
	}
	if err := e.recordTimerLocal(ctx, state, "", false); err != nil {
		if _, cerr := e.vt.CancelTimer(ctx, state.timerID); cerr != nil {
			return virtualTimerState{}, errors.Join(err,
				fmt.Errorf("monitoring: compensate cancel timer %s: %w", state.timerID, cerr))
		}
		return virtualTimerState{}, err
	}
	return state, nil
}

// cancelTrackedTimers cancels the supplied authority timers. If a cancellation
// fails after earlier timers were canceled, those earlier timers are restored
// on the same client so the operation is transactional.
func (e *Evaluator) cancelTrackedTimers(ctx context.Context, client virtualTimerClient, timers map[string]virtualTimerState) error {
	canceled := make([]virtualTimerState, 0, len(timers))
	for _, st := range timers {
		if _, err := client.CancelTimer(ctx, st.timerID); err != nil {
			var errs []error
			errs = append(errs, fmt.Errorf("monitoring: cancel timer %s: %w", st.timerID, err))
			for _, prev := range canceled {
				if rerr := e.registerAuthorityTimerState(ctx, client, prev); rerr != nil {
					errs = append(errs, fmt.Errorf("monitoring: restore canceled timer %s: %w", prev.timerID, rerr))
				}
			}
			return errors.Join(errs...)
		}
		canceled = append(canceled, st)
	}
	return nil
}

func (e *Evaluator) restoreAuthorityTimers(ctx context.Context, client virtualTimerClient, timers map[string]virtualTimerState) error {
	var errs []error
	for _, st := range timers {
		if err := e.registerAuthorityTimerState(ctx, client, st); err != nil {
			errs = append(errs, fmt.Errorf("monitoring: restore timer %s: %w", st.timerID, err))
		}
	}
	return errors.Join(errs...)
}

// recordTimerLocal records a newly registered timer in evaluator tracking. It
// is a guarded mutation; an untracked call during an active slot fence is
// rejected with VirtualTimeIncomplete and automatically poisons the slot.
func (e *Evaluator) recordTimerLocal(ctx context.Context, state virtualTimerState, replaceOldID string, bumpGen bool) error {
	return e.mutate(ctx, "monitoring.Evaluator.virtualTimers.record", func() error {
		if replaceOldID != "" {
			if _, ok := e.timers[replaceOldID]; ok {
				delete(e.timers, replaceOldID)
			}
			if e.activeTimerID == replaceOldID {
				e.activeTimerID = ""
			}
		}
		e.timers[state.timerID] = state
		e.activeTimerID = state.timerID
		if bumpGen {
			e.timerGen++
		}
		return nil
	})
}

// removeTimerLocal forgets a tracked timer in evaluator state. It is a guarded
// mutation and is also a direct test seam for automatic slot poisoning.
func (e *Evaluator) removeTimerLocal(ctx context.Context, timerID string) error {
	return e.mutate(ctx, "monitoring.Evaluator.virtualTimers.remove", func() error {
		if _, ok := e.timers[timerID]; ok {
			delete(e.timers, timerID)
			e.timerGen++
		}
		if e.activeTimerID == timerID {
			e.activeTimerID = ""
		}
		return nil
	})
}

// recordEvaluationTransitionLocal atomically removes the fired timer, installs
// the next cadence timer (when non-nil), and records the evaluated due instant.
func (e *Evaluator) recordEvaluationTransitionLocal(ctx context.Context, firedID string, next *virtualTimerState, due time.Time) error {
	return e.mutate(ctx, "monitoring.Evaluator.virtualTimers.evaluateTransition", func() error {
		if firedID != "" {
			if _, ok := e.timers[firedID]; ok {
				delete(e.timers, firedID)
			}
			if e.activeTimerID == firedID {
				e.activeTimerID = ""
			}
		}
		if next != nil {
			e.timers[next.timerID] = *next
			e.activeTimerID = next.timerID
		}
		e.lastEvaluatedDue = due.UTC()
		e.lastEvaluatedTimerID = firedID
		return nil
	})
}

func wakeIncomplete(msg string) virtualtime.WakeResult {
	return virtualtime.WakeResult{
		Result: virtualtime.AckIncomplete,
		Error: &virtualtime.AckError{
			Code:    string(virtualtime.CodeIncomplete),
			Message: msg,
		},
	}
}

// HandleVirtualWake executes one evaluator cadence wake inside the tracked
// active-slot context supplied by the virtual-time client. Evaluation,
// incident/notification effects and registration of the next cadence timer all
// settle synchronously before the result is acknowledged. Duplicate or stale
// wakes are idempotent no-ops.
func (e *Evaluator) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()
	if ctx == nil {
		ctx = context.Background()
	}

	if e.virtualClient() == nil {
		return wakeIncomplete("monitoring virtual timer client is not configured"), nil
	}

	e.timerMu.Lock()
	tracked, trackedOK := e.timers[wake.TimerID]
	lastDue := e.lastEvaluatedDue
	activeID := e.activeTimerID
	var active virtualTimerState
	if activeID != "" {
		active, _ = e.timers[activeID]
	}
	e.timerMu.Unlock()

	var expectedDue time.Time
	if trackedOK {
		expectedDue = tracked.due
	} else {
		parsedDue, ok := parseEvaluationTimerID(wake.TimerID)
		if !ok {
			return wakeIncomplete("unknown monitoring timer id " + wake.TimerID), nil
		}
		expectedDue = parsedDue
	}
	if !wake.DueTime.IsZero() {
		expectedDue = wake.DueTime.Time.UTC()
	}
	if expectedDue.IsZero() {
		return wakeIncomplete("monitoring timer wake has no due time"), nil
	}

	// Idempotency/duplicate guard: an older or already-evaluated slot instant
	// is a stale replay. Return ok without re-evaluating, notifying, or
	// registering another timer.
	if !lastDue.IsZero() && !expectedDue.After(lastDue) {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	if !trackedOK && active.timerID != "" && expectedDue.Before(active.due) {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}

	slotTime := expectedDue
	if !wake.SlotTime.IsZero() {
		slotTime = wake.SlotTime.Time.UTC()
	}
	evalCtx := withEvaluationTime(ctx, slotTime)
	if err := e.evaluateAllTracked(evalCtx); err != nil {
		return wakeIncomplete("monitoring evaluation failed: " + err.Error()), nil
	}

	nextDue := slotTime.Add(e.tick)
	var cascaded []string
	e.timerMu.Lock()
	if e.vt == nil {
		e.timerMu.Unlock()
		return wakeIncomplete("monitoring virtual timer client was detached during wake"), nil
	}
	nextState, regErr := e.registerAuthorityTimerLocked(ctx, nextDue, evaluationTriggerCadence)
	if regErr != nil {
		e.timerMu.Unlock()
		return wakeIncomplete("register next monitoring timer: " + regErr.Error()), nil
	}
	if err := e.recordEvaluationTransitionLocal(ctx, wake.TimerID, &nextState, expectedDue); err != nil {
		compErr := error(nil)
		if _, cerr := e.vt.CancelTimer(ctx, nextState.timerID); cerr != nil {
			compErr = fmt.Errorf("compensate cancel timer %s: %w", nextState.timerID, cerr)
		}
		e.timerMu.Unlock()
		return wakeIncomplete("persist monitoring timer transition: " + errors.Join(err, compErr).Error()), nil
	}
	e.timerMu.Unlock()
	cascaded = append(cascaded, nextState.timerID)
	return virtualtime.WakeResult{
		Result:           virtualtime.AckOK,
		CascadedTimerIDs: cascaded,
	}, nil
}

// ResetVirtualState cancels the tracked authority cadence timer and clears all
// in-memory virtual timer/generation/evaluation state so subsequent evaluation
// schedules fresh timers. Cancellation is transactional and errors are
// surfaced; local state is left untouched on failure.
func (e *Evaluator) ResetVirtualState(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()
	if err := e.ensureFenceContext(ctx, "virtual timer reset"); err != nil {
		return err
	}
	run := func(rctx context.Context) error {
		if err := e.ensureGuard(rctx, "monitoring.Evaluator.ResetVirtualState"); err != nil {
			return err
		}
		snap := e.snapshotTimerState()
		client := e.virtualClient()
		if client != nil && len(snap.timers) > 0 {
			if err := e.cancelTrackedTimers(rctx, client, snap.timers); err != nil {
				return err
			}
		}
		return e.mutate(rctx, "monitoring.Evaluator.ResetVirtualState.state", func() error {
			e.timerMu.Lock()
			defer e.timerMu.Unlock()
			e.timers = make(map[string]virtualTimerState)
			e.activeTimerID = ""
			e.timerGen++
			e.lastEvaluatedDue = time.Time{}
			e.lastEvaluatedTimerID = ""
			return nil
		})
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		return run(ctx)
	}
	if reserve := e.currentBoundary(); reserve != nil {
		return reserve.Idle(ctx, "monitoring.Evaluator.ResetVirtualState", run)
	}
	return run(ctx)
}
