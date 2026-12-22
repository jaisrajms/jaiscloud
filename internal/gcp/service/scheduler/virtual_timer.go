package scheduler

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
	schedstore "jaiscloud/internal/gcp/store/scheduler"
	"jaiscloud/internal/virtualtime"
)

const (
	// schedulerTimerOwnerID is the virtual-time timer owner for Cloud
	// Scheduler. It is stable so authority ordering (due_time, owner_id,
	// timer_id) is deterministic across restarts.
	schedulerTimerOwnerID = "gcp-cloud-scheduler"
	// schedulerTimerKind is the timer kind carried on every scheduler timer.
	schedulerTimerKind = "scheduler-job"
	// schedulerTimerPrefix prefixes every deterministic scheduler timer id.
	schedulerTimerPrefix = "gcp-scheduler/"
)

// virtualTimerClient is the subset of *virtualtime.Client the scheduler
// engine uses. Keeping it small lets unit tests inject a deterministic stub
// while production wiring passes the real client through SetVirtualTimer.
type virtualTimerClient interface {
	RegisterTimer(ctx context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error)
	CancelTimer(ctx context.Context, timerID string) (*virtualtime.TimerCancelResponse, error)
	Boundary() *virtualtime.EffectBoundary
	EffectiveLimits() virtualtime.Limits
}

// virtualTimerPayload is the opaque timer payload. It carries enough identity
// to reconcile a wake after reconnect/restart without parsing the timer id.
type virtualTimerPayload struct {
	ProjectID    string    `json:"project"`
	Location     string    `json:"location"`
	Name         string    `json:"name"`
	ScheduleTime time.Time `json:"scheduleTime"`
}

type virtualTimerState struct {
	timerID        string
	idempotencyKey string
	due            time.Time
	projectID      string
	location       string
	name           string
}

// SetVirtualTimer installs the virtual-time client used to drive scheduled
// jobs. Passing nil switches the engine back to wall-clock behavior (the
// default). In virtual mode Run and TickNow do not tick; jobs fire only when
// the authority dispatches a wake to HandleVirtualWake. The client's effect
// boundary is derived as the engine guard when no explicit guard is set, and
// pre-existing enabled jobs in the store are reconciled by registering their
// missing timers.
//
// SetVirtualTimer uses context.Background and therefore rejects/defers safely
// when called inside an active virtual-time slot fence. Callers attaching or
// reattaching during a lifecycle flow should use SetVirtualTimerContext and
// then ReconcileVirtualTimers(ctx) with a valid context.
func (e *Engine) SetVirtualTimer(client *virtualtime.Client) {
	if err := e.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("scheduler: configure virtual timer rejected", "err", err)
	}
}

// SetVirtualTimerContext is the context-aware attach/reattach API. Passing nil
// switches back to wall-clock behavior. During an active slot fence it returns
// a typed error without mutating engine maps or poisoning the slot when ctx
// lacks a tracked slot/wake/drain context.
func (e *Engine) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	var vt virtualTimerClient
	if client != nil {
		vt = client
	}
	return e.setVirtualTimerClientContext(ctx, vt)
}

func (e *Engine) setVirtualTimerClient(client virtualTimerClient) {
	if err := e.setVirtualTimerClientContext(context.Background(), client); err != nil {
		slog.Warn("scheduler: configure virtual timer failed", "err", err)
	}
}

func (e *Engine) setVirtualTimerClientContext(ctx context.Context, client virtualTimerClient) error {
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
	return e.withIdleBoundary(ctx, reserve, "scheduler.Engine.SetVirtualTimer", func(idleCtx context.Context) error {
		if client != nil && e.guard == nil {
			if b := client.Boundary(); b != nil {
				if err := e.mutate(idleCtx, "scheduler.Engine.SetVirtualTimer.guard", func() error {
					if e.guard == nil {
						e.guard = b
					}
					return nil
				}); err != nil {
					return err
				}
			}
		}
		if err := e.mutate(idleCtx, "scheduler.Engine.setVirtualTimerClient", func() error {
			e.timerMu.Lock()
			defer e.timerMu.Unlock()
			if e.vt == client {
				return nil
			}
			e.vt = client
			e.timers = make(map[string]virtualTimerState)
			e.jobTimers = make(map[string]string)
			e.timerGen = make(map[string]uint64)
			return nil
		}); err != nil {
			return err
		}
		if client != nil {
			return e.reconcileVirtualTimersTx(idleCtx)
		}
		return nil
	})
}

// ensureFenceContext refuses lifecycle/attach/reconcile mutations during an
// active slot fence unless ctx carries a tracked slot context plus a wake/drain
// token, returning a typed error without poisoning the tracker.
func (e *Engine) ensureFenceContext(ctx context.Context, op string) error {
	return fenceContextAllowed(ctx, e.currentBoundary(), op)
}

func fenceContextAllowed(ctx context.Context, b *virtualtime.EffectBoundary, op string) error {
	if b == nil || !b.Fenced() {
		return nil
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"scheduler: "+op+" rejected while virtual-time slot fence is active without a tracked slot context")
	}
	if virtualtime.WakeTokenFromContext(ctx) == "" && virtualtime.DrainTokenFromContext(ctx) == "" {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"scheduler: "+op+" rejected while virtual-time slot fence is active without a wake or drain token")
	}
	return nil
}

// ReconcileVirtualTimers registers timers for every pre-existing enabled job
// in the store that has no matching tracked timer. It is safe to call at
// startup/attach or after a store restore and is idempotent when the job's
// timer is already tracked. During an active slot fence it requires a tracked
// slot/wake/drain context and otherwise returns a typed error without poisoning.
func (e *Engine) ReconcileVirtualTimers(ctx context.Context) error {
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
	return e.withIdle(ctx, "scheduler.Engine.ReconcileVirtualTimers", func(idleCtx context.Context) error {
		return e.reconcileVirtualTimersTx(idleCtx)
	})
}

// reconcileVirtualTimersTx performs reconciliation inside an already-held idle
// reservation (or tracked context). All authority and local mutations use ctx,
// so the reservation covers the whole multi-job transaction or none of it.
func (e *Engine) reconcileVirtualTimersTx(ctx context.Context) error {
	jobs, err := e.store.ListAllJobs(ctx)
	if err != nil {
		return fmt.Errorf("scheduler: list jobs for virtual timer reconcile: %w", err)
	}
	var errs []error
	for _, j := range jobs {
		if j.State != schedstore.StateEnabled || j.ScheduleTime.IsZero() {
			continue
		}
		if err := e.registerVirtualTimerTx(ctx, j); err != nil {
			errs = append(errs, fmt.Errorf("scheduler: reconcile timer for %s: %w", jobTimerKeyOf(j), err))
		}
	}
	return errors.Join(errs...)
}

func (e *Engine) isVirtualMode() bool {
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	return e.vt != nil
}

func (e *Engine) virtualClient() virtualTimerClient {
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	return e.vt
}

// ensureGuard runs an empty guarded mutation so an untracked call during an
// active slot fence fails and poisons before any authority side effect occurs.
func (e *Engine) ensureGuard(ctx context.Context, name string) error {
	return e.mutate(ctx, name, func() error { return nil })
}

func inTrackedSlotContext(ctx context.Context) bool {
	_, ok := virtualtime.SlotTokenFromContext(ctx)
	return ok
}

func jobTimerKey(project, location, name string) string {
	return project + "/" + location + "/" + name
}

func jobTimerKeyOf(j schedstore.Job) string {
	return jobTimerKey(j.ProjectID, j.Location, j.Name)
}

func baseTimerID(project, location, name string) string {
	return schedulerTimerPrefix + project + "/" + location + "/" + name
}

// timerIDFor returns the deterministic timer id for one scheduled occurrence
// of a job. The due instant is part of the id because the authority keeps a
// wake's timer active (and rejects a conflicting re-registration under the
// same id) until the wake acknowledgement marks it terminal; a wake that
// schedules the next occurrence must therefore use a fresh deterministic id.
func timerIDFor(project, location, name string, due time.Time) string {
	return baseTimerID(project, location, name) + "/" + strconv.FormatInt(due.UTC().UnixNano(), 10)
}

// parseSchedulerTimerID recovers the job identity and due instant from a
// deterministic scheduler timer id. It backs wake reconciliation when the
// in-memory timer map is empty after reconnect/restart.
func parseSchedulerTimerID(timerID string) (project, location, name string, due time.Time, ok bool) {
	if !strings.HasPrefix(timerID, schedulerTimerPrefix) {
		return "", "", "", time.Time{}, false
	}
	rest := strings.TrimPrefix(timerID, schedulerTimerPrefix)
	parts := strings.Split(rest, "/")
	if len(parts) != 4 {
		return "", "", "", time.Time{}, false
	}
	if parts[0] == "" || parts[1] == "" || parts[2] == "" || parts[3] == "" {
		return "", "", "", time.Time{}, false
	}
	nanos, err := strconv.ParseInt(parts[3], 10, 64)
	if err != nil || nanos <= 0 {
		return "", "", "", time.Time{}, false
	}
	return parts[0], parts[1], parts[2], time.Unix(0, nanos).UTC(), true
}

func timerPayloadFor(j schedstore.Job) (json.RawMessage, error) {
	payload := virtualTimerPayload{
		ProjectID:    j.ProjectID,
		Location:     j.Location,
		Name:         j.Name,
		ScheduleTime: j.ScheduleTime.UTC(),
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(data), nil
}

func (e *Engine) idempotencyKeyLocked(jobKey, timerID string) string {
	return timerID + "/g" + strconv.FormatUint(e.timerGen[jobKey], 10)
}

// registerVirtualTimer synchronizes the authority timer for a job with its
// current persisted state. It is a no-op in wall-clock mode.
func (e *Engine) registerVirtualTimer(ctx context.Context, j schedstore.Job) error {
	if e.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if inTrackedSlotContext(ctx) {
		return e.registerVirtualTimerTx(ctx, j)
	}
	return e.withIdle(ctx, "scheduler.Engine.registerVirtualTimer", func(idleCtx context.Context) error {
		return e.registerVirtualTimerTx(idleCtx, j)
	})
}

// registerVirtualTimerTx is the inner timer-sync transaction. Callers hold an
// idle reservation (with idleCtx) or a tracked slot/wake context.
func (e *Engine) registerVirtualTimerTx(ctx context.Context, j schedstore.Job) error {
	if e.virtualClient() == nil {
		return nil
	}
	if err := e.ensureGuard(ctx, "scheduler.Engine.registerVirtualTimer"); err != nil {
		return err
	}
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	if e.vt == nil {
		return nil
	}
	return e.syncVirtualTimerLocked(ctx, j)
}

// cancelVirtualTimer removes the authority timer for a job. It is a no-op in
// wall-clock mode or when no timer is tracked for the job.
func (e *Engine) cancelVirtualTimer(ctx context.Context, project, location, name string) error {
	if e.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if inTrackedSlotContext(ctx) {
		return e.cancelVirtualTimerTx(ctx, project, location, name)
	}
	return e.withIdle(ctx, "scheduler.Engine.cancelVirtualTimer", func(idleCtx context.Context) error {
		return e.cancelVirtualTimerTx(idleCtx, project, location, name)
	})
}

func (e *Engine) cancelVirtualTimerTx(ctx context.Context, project, location, name string) error {
	if e.virtualClient() == nil {
		return nil
	}
	if err := e.ensureGuard(ctx, "scheduler.Engine.cancelVirtualTimer"); err != nil {
		return err
	}
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	if e.vt == nil {
		return nil
	}
	return e.cancelVirtualTimerByKeyLocked(ctx, jobTimerKey(project, location, name))
}

func (e *Engine) cancelAllVirtualTimers(ctx context.Context) error {
	if e.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if inTrackedSlotContext(ctx) {
		return e.cancelAllVirtualTimersTx(ctx)
	}
	return e.withIdle(ctx, "scheduler.Engine.cancelAllVirtualTimers", func(idleCtx context.Context) error {
		return e.cancelAllVirtualTimersTx(idleCtx)
	})
}

func (e *Engine) cancelAllVirtualTimersTx(ctx context.Context) error {
	if e.virtualClient() == nil {
		return nil
	}
	if err := e.ensureGuard(ctx, "scheduler.Engine.cancelAllVirtualTimers"); err != nil {
		return err
	}
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	type canceledTimer struct {
		key   string
		state virtualTimerState
		had   bool
	}
	var canceled []canceledTimer
	var errs []error
	for key := range e.jobTimers {
		timerID := e.jobTimers[key]
		state, had := e.timers[timerID]
		if err := e.cancelVirtualTimerByKeyLocked(ctx, key); err != nil {
			errs = append(errs, fmt.Errorf("cancel timer %s for %s: %w", timerID, key, err))
			continue
		}
		canceled = append(canceled, canceledTimer{key: key, state: state, had: had})
	}
	if len(errs) == 0 {
		return nil
	}
	// Reset failed: restore timers that were already canceled so the store and
	// authority timer set remain consistent with the un-reset jobs.
	for _, c := range canceled {
		if !c.had || c.state.projectID == "" {
			continue
		}
		if err := e.restoreTimerStateLocked(ctx, c.key, c.state); err != nil {
			errs = append(errs, fmt.Errorf("restore canceled timer for %s: %w", c.key, err))
		}
	}
	return errors.Join(errs...)
}

// restoreTimerStateLocked re-registers a previously canceled timer occurrence
// under a fresh idempotency-key generation and records it in local tracking.
func (e *Engine) restoreTimerStateLocked(ctx context.Context, key string, state virtualTimerState) error {
	job := schedstore.Job{
		ProjectID:    state.projectID,
		Location:     state.location,
		Name:         state.name,
		ScheduleTime: state.due,
		State:        schedstore.StateEnabled,
	}
	newState, err := e.registerTimerAuthorityLocked(ctx, job)
	if err != nil {
		return err
	}
	if err := e.recordTimerLocalLocked(ctx, newState, "", false); err != nil {
		e.compensateCancelNewTimerLocked(ctx, key, newState.timerID, "restore-local-record-failure")
		return err
	}
	return nil
}

// syncVirtualTimerLocked makes the authority/local timer state match j. If the
// desired deterministic timer id (and therefore its authority-visible content:
// owner, kind, due, payload) is already tracked, it is a no-op regardless of
// the local idempotency generation. Replacement of a different id registers the
// new timer before canceling the old one so registration failures leave the old
// active timer intact; a cancellation failure compensates by canceling the new
// timer. A same-id content replacement cancels first and restores the old timer
// on registration failure.
func (e *Engine) syncVirtualTimerLocked(ctx context.Context, j schedstore.Job) error {
	if e.vt == nil {
		return nil
	}
	key := jobTimerKeyOf(j)
	if j.State != schedstore.StateEnabled || j.ScheduleTime.IsZero() {
		return e.cancelVirtualTimerByKeyLocked(ctx, key)
	}
	desiredID := timerIDFor(j.ProjectID, j.Location, j.Name, j.ScheduleTime)
	curID, hasCur := e.jobTimers[key]
	if hasCur {
		if cur, exists := e.timers[curID]; exists && curID == desiredID && cur.due.Equal(j.ScheduleTime) {
			// Same deterministic occurrence and authority-visible content:
			// already synced, even if the local idempotency generation moved.
			return nil
		}
	}

	// Same active timer id with different content cannot coexist on the
	// authority; cancel it first, then register the replacement. If the
	// replacement registration fails, restore the old occurrence.
	if hasCur && curID == desiredID {
		oldState, oldExists := e.timers[curID]
		if err := e.cancelTimerAuthorityLocked(ctx, curID); err != nil {
			return err
		}
		if err := e.recordCancelLocalLocked(ctx, key, curID); err != nil {
			return err
		}
		hasCur = false
		newState, err := e.registerTimerAuthorityLocked(ctx, j)
		if err != nil {
			if oldExists && oldState.projectID != "" {
				if rerr := e.restoreTimerStateLocked(ctx, key, oldState); rerr != nil {
					slog.Error("scheduler: restore old virtual timer after same-id register failure failed",
						"job", key, "timer_id", curID, "err", rerr)
					return errors.Join(err, rerr)
				}
			}
			return err
		}
		if err := e.recordTimerLocalLocked(ctx, newState, "", false); err != nil {
			e.compensateCancelNewTimerLocked(ctx, key, newState.timerID, "same-id-local-record-failure")
			return err
		}
		return nil
	}

	newState, err := e.registerTimerAuthorityLocked(ctx, j)
	if err != nil {
		// The old timer (if any) was never canceled and remains active.
		return err
	}
	if hasCur {
		if err := e.cancelTimerAuthorityLocked(ctx, curID); err != nil {
			e.compensateCancelNewTimerLocked(ctx, key, newState.timerID, "cancel-old-failure")
			return err
		}
		return e.recordTimerLocalLocked(ctx, newState, curID, true)
	}
	if err := e.recordTimerLocalLocked(ctx, newState, "", false); err != nil {
		e.compensateCancelNewTimerLocked(ctx, key, newState.timerID, "local-record-failure")
		return err
	}
	return nil
}

// compensateCancelNewTimerLocked cancels a newly registered timer after the
// operation it belonged to failed. A successful compensation also bumps the
// job's idempotency generation so a later retry cannot replay the canceled
// timer's idempotency record.
func (e *Engine) compensateCancelNewTimerLocked(ctx context.Context, key, timerID, reason string) {
	if err := e.cancelTimerAuthorityLocked(ctx, timerID); err != nil {
		slog.Error("scheduler: compensate new virtual timer failed",
			"reason", reason, "job", key, "timer_id", timerID, "err", err)
		return
	}
	if err := e.mutate(ctx, "scheduler.Engine.virtualTimers.bumpGen", func() error {
		e.timerGen[key]++
		return nil
	}); err != nil {
		slog.Warn("scheduler: bump virtual timer generation after compensation failed",
			"job", key, "err", err)
	}
}

func (e *Engine) registerTimerAuthorityLocked(ctx context.Context, j schedstore.Job) (virtualTimerState, error) {
	key := jobTimerKeyOf(j)
	timerID := timerIDFor(j.ProjectID, j.Location, j.Name, j.ScheduleTime)
	idemKey := e.idempotencyKeyLocked(key, timerID)
	payload, err := timerPayloadFor(j)
	if err != nil {
		return virtualTimerState{}, fmt.Errorf("scheduler: encode timer payload for %s: %w", key, err)
	}
	resp, err := e.vt.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
		TimerID:        timerID,
		IdempotencyKey: idemKey,
		OwnerID:        schedulerTimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(j.ScheduleTime),
		Kind:           schedulerTimerKind,
		Payload:        payload,
	})
	if err != nil {
		return virtualTimerState{}, err
	}
	if resp == nil {
		return virtualTimerState{}, errors.New("scheduler: virtual timer registration returned no response")
	}
	if resp.Timer.State != "" && resp.Timer.State != "pending" {
		return virtualTimerState{}, fmt.Errorf("scheduler: virtual timer %s registered in state %q", timerID, resp.Timer.State)
	}
	return virtualTimerState{
		timerID:        timerID,
		idempotencyKey: idemKey,
		due:            j.ScheduleTime.UTC(),
		projectID:      j.ProjectID,
		location:       j.Location,
		name:           j.Name,
	}, nil
}

func (e *Engine) cancelTimerAuthorityLocked(ctx context.Context, timerID string) error {
	_, err := e.vt.CancelTimer(ctx, timerID)
	return err
}

func (e *Engine) recordTimerLocalLocked(ctx context.Context, state virtualTimerState, replaceOldID string, bumpGen bool) error {
	key := jobTimerKey(state.projectID, state.location, state.name)
	return e.mutate(ctx, "scheduler.Engine.virtualTimers.record", func() error {
		if replaceOldID != "" {
			if old, ok := e.timers[replaceOldID]; ok {
				delete(e.timers, replaceOldID)
				oldKey := jobTimerKey(old.projectID, old.location, old.name)
				if e.jobTimers[oldKey] == replaceOldID {
					delete(e.jobTimers, oldKey)
				}
			} else if e.jobTimers[key] == replaceOldID {
				delete(e.jobTimers, key)
			}
		}
		e.timers[state.timerID] = state
		e.jobTimers[key] = state.timerID
		if bumpGen {
			e.timerGen[key]++
		}
		return nil
	})
}

func (e *Engine) cancelVirtualTimerByKeyLocked(ctx context.Context, key string) error {
	timerID, ok := e.jobTimers[key]
	if !ok {
		return nil
	}
	if err := e.cancelTimerAuthorityLocked(ctx, timerID); err != nil {
		return err
	}
	return e.recordCancelLocalLocked(ctx, key, timerID)
}

func (e *Engine) recordCancelLocalLocked(ctx context.Context, key, timerID string) error {
	return e.mutate(ctx, "scheduler.Engine.virtualTimers.cancel", func() error {
		if state, ok := e.timers[timerID]; ok {
			delete(e.timers, timerID)
			stateKey := jobTimerKey(state.projectID, state.location, state.name)
			if e.jobTimers[stateKey] == timerID {
				delete(e.jobTimers, stateKey)
			}
		} else if e.jobTimers[key] == timerID {
			delete(e.jobTimers, key)
		}
		e.timerGen[key]++
		return nil
	})
}

func (e *Engine) removeFiredTimerLocalLocked(ctx context.Context, timerID string) error {
	return e.mutate(ctx, "scheduler.Engine.virtualTimers.removeFired", func() error {
		state, ok := e.timers[timerID]
		if !ok {
			return nil
		}
		delete(e.timers, timerID)
		key := jobTimerKey(state.projectID, state.location, state.name)
		if e.jobTimers[key] == timerID {
			delete(e.jobTimers, key)
		}
		return nil
	})
}

// registerAfterWakeLocked registers the timer for the job's newly computed
// ScheduleTime from inside a wake context. The fired timer is still active on
// the authority until the wake is acked, so it is removed from local tracking
// without being canceled; the new occurrence uses a distinct timer id.
func (e *Engine) registerAfterWakeLocked(ctx context.Context, j schedstore.Job, firedTimerID string) (string, error) {
	if e.vt == nil {
		return "", nil
	}
	if j.State != schedstore.StateEnabled || j.ScheduleTime.IsZero() {
		if err := e.removeFiredTimerLocalLocked(ctx, firedTimerID); err != nil {
			return "", err
		}
		return "", nil
	}
	newState, err := e.registerTimerAuthorityLocked(ctx, j)
	if err != nil {
		return "", err
	}
	if err := e.recordTimerLocalLocked(ctx, newState, firedTimerID, false); err != nil {
		e.compensateCancelNewTimerLocked(ctx, jobTimerKeyOf(j), newState.timerID, "wake-local-record-failure")
		return "", err
	}
	return newState.timerID, nil
}

func (e *Engine) currentBoundary() *virtualtime.EffectBoundary {
	if e.guard != nil {
		return e.guard
	}
	if vt := e.virtualClient(); vt != nil {
		return vt.Boundary()
	}
	return nil
}

func (e *Engine) runTrackedEffect(ctx context.Context, name string, fn func() error) error {
	if b := e.currentBoundary(); b != nil {
		return b.Effect(ctx, name, fn)
	}
	return fn()
}

// ackTimeoutDeliveryBound returns the per-attempt delivery deadline used in
// virtual mode: strictly below the authority-negotiated ack_timeout with a
// safety margin so a slow target cannot block the wake past the authority's
// acknowledgement window.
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

// virtualDeliveryContext bounds an external delivery in virtual mode. This is
// an intentional real-time wait (external HTTP/Pub/Sub I/O) that must stay
// bounded and must settle with an explicit failed/retry/incomplete wake result
// before the authority's ack_timeout expires.
func (e *Engine) virtualDeliveryContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if e == nil {
		return ctx, func() {}
	}
	vt := e.virtualClient()
	if vt == nil {
		return ctx, func() {}
	}
	ackTimeout := time.Duration(vt.EffectiveLimits().WithDefaults().AckTimeoutMS) * time.Millisecond
	bound := ackTimeoutDeliveryBound(ackTimeout)
	if bound <= 0 {
		return ctx, func() {}
	}
	// Intentional real-time wait: external delivery bound below AckTimeout.
	return context.WithTimeout(ctx, bound)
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

// HandleVirtualWake executes one scheduler job wake inside the tracked active
// slot context supplied by the virtual-time client. Delivery, store update and
// registration of the next timer all settle synchronously before the result is
// returned and acknowledged. Duplicate or stale wakes are idempotent no-ops.
func (e *Engine) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()

	if e.virtualClient() == nil {
		return wakeIncomplete("scheduler virtual timer client is not configured"), nil
	}
	if e.disp == nil {
		return wakeIncomplete("scheduler dispatcher is not configured"), nil
	}

	var (
		project, location, name string
		expectedDue             time.Time
	)
	e.timerMu.Lock()
	tracked, trackedOK := e.timers[wake.TimerID]
	e.timerMu.Unlock()
	if trackedOK {
		project, location, name = tracked.projectID, tracked.location, tracked.name
		expectedDue = tracked.due
	} else {
		var parsedDue time.Time
		var ok bool
		project, location, name, parsedDue, ok = parseSchedulerTimerID(wake.TimerID)
		if !ok {
			// Unknown or foreign timer ids are not valid no-ops under the
			// scheduler handler; report incomplete so the authority aborts
			// rather than silently terminalizing unowned work.
			return wakeIncomplete("unknown scheduler timer id " + wake.TimerID), nil
		}
		expectedDue = parsedDue
	}
	if !wake.DueTime.IsZero() {
		expectedDue = wake.DueTime.Time.UTC()
	}

	job, err := e.store.GetJob(ctx, project, location, name)
	if err != nil {
		if errors.Is(err, schedstore.ErrNoSuchJob) {
			if ferr := e.forgetTimer(ctx, wake.TimerID); ferr != nil {
				return wakeIncomplete("forget stale scheduler timer: " + ferr.Error()), nil
			}
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		return wakeIncomplete("get scheduler job: " + err.Error()), nil
	}

	// Idempotency/duplicate guard: a missing, paused/disabled, rescheduled, or
	// already-advanced job no longer owns this timer occurrence. Return a
	// no-op ok so the authority terminalizes the stale timer without a second
	// delivery.
	if job.State != schedstore.StateEnabled || job.ScheduleTime.IsZero() ||
		!job.ScheduleTime.Equal(expectedDue) {
		if ferr := e.forgetTimer(ctx, wake.TimerID); ferr != nil {
			return wakeIncomplete("forget stale scheduler timer: " + ferr.Error()), nil
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}

	now := clock.Now()
	if job.ScheduleTime.After(now) {
		if ferr := e.forgetTimer(ctx, wake.TimerID); ferr != nil {
			return wakeIncomplete("forget not-yet-due scheduler timer: " + ferr.Error()), nil
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}

	deliveryCtx, cancelDelivery := e.virtualDeliveryContext(ctx)
	var status schedstore.Status
	effectErr := e.runTrackedEffect(ctx, "scheduler.deliver", func() error {
		status = e.disp.Deliver(deliveryCtx, job, e.scheduledFor(job))
		return nil
	})
	cancelDelivery()
	if effectErr != nil {
		return wakeIncomplete("scheduler delivery effect failed: " + effectErr.Error()), nil
	}

	next, retried, retryErr := e.nextScheduleTime(ctx, job, now, status)
	if retryErr != nil {
		return wakeIncomplete("update scheduler retry state: " + retryErr.Error()), nil
	}
	updated, err := e.store.UpdateJobAtomic(ctx, project, location, name, func(cur schedstore.Job) (schedstore.Job, error) {
		cur.LastAttemptTime = now
		if status.Code == 0 {
			cur.Status = nil
		} else {
			s := status
			cur.Status = &s
		}
		cur.ScheduleTime = next
		return cur, nil
	})
	if err != nil {
		return wakeIncomplete("persist scheduler wake result: " + err.Error()), nil
	}

	e.timerMu.Lock()
	nextTimerID, regErr := e.registerAfterWakeLocked(ctx, updated, wake.TimerID)
	e.timerMu.Unlock()
	if regErr != nil {
		return wakeIncomplete("register next scheduler timer: " + regErr.Error()), nil
	}

	cascaded := []string{}
	if nextTimerID != "" {
		cascaded = append(cascaded, nextTimerID)
	}
	if status.Code == 0 {
		return virtualtime.WakeResult{
			Result:           virtualtime.AckOK,
			CascadedTimerIDs: cascaded,
		}, nil
	}
	if retried {
		if nextTimerID == "" {
			return wakeIncomplete("scheduler retry was scheduled without a retry timer"), nil
		}
		return virtualtime.WakeResult{
			Result:           virtualtime.AckRetry,
			CascadedTimerIDs: cascaded,
		}, nil
	}
	return virtualtime.WakeResult{
		Result:           virtualtime.AckFailed,
		CascadedTimerIDs: cascaded,
	}, nil
}

func (e *Engine) forgetTimer(ctx context.Context, timerID string) error {
	if err := e.ensureGuard(ctx, "scheduler.Engine.forgetTimer"); err != nil {
		return err
	}
	return e.removeFiredTimerLocalLocked(ctx, timerID)
}

// ResetVirtualState cancels all tracked authority timers and clears every
// in-memory virtual timer/retry state so subsequent work registers fresh
// timers with no stale local collisions. Cancellations are transactional:
// already-canceled timers are restored and local state is left untouched on
// failure.
func (e *Engine) ResetVirtualState(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if inTrackedSlotContext(ctx) {
		return e.resetVirtualStateTx(ctx)
	}
	if e.isVirtualMode() {
		return e.withIdle(ctx, "scheduler.Engine.ResetVirtualState", func(idleCtx context.Context) error {
			return e.resetVirtualStateTx(idleCtx)
		})
	}
	return e.resetVirtualStateTx(ctx)
}

func (e *Engine) resetVirtualStateTx(ctx context.Context) error {
	if err := e.ensureGuard(ctx, "scheduler.Engine.ResetVirtualState"); err != nil {
		return err
	}
	if e.virtualClient() != nil {
		if err := e.cancelAllVirtualTimersTx(ctx); err != nil {
			return err
		}
	}
	return e.mutate(ctx, "scheduler.Engine.ResetVirtualState.state", func() error {
		e.timerMu.Lock()
		e.timers = make(map[string]virtualTimerState)
		e.jobTimers = make(map[string]string)
		if e.timerGen == nil {
			e.timerGen = make(map[string]uint64)
		}
		e.timerMu.Unlock()
		e.mu.Lock()
		e.retry = make(map[string]retryState)
		e.mu.Unlock()
		return nil
	})
}
