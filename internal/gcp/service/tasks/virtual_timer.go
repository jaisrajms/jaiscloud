package tasks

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
	tasksstore "jaiscloud/internal/gcp/store/tasks"
	"jaiscloud/internal/virtualtime"
)

const (
	// tasksTimerOwnerID is the virtual-time timer owner for Cloud Tasks. It is
	// stable so authority ordering (due_time, owner_id, timer_id) is
	// deterministic across restarts.
	tasksTimerOwnerID = "gcp-cloud-tasks"
	// taskTimerKindDispatch is the timer kind for a task's scheduled dispatch
	// (including rate-limited next-token retry and retry backoff).
	taskTimerKindDispatch = "task-dispatch"
	// taskTimerKindRetention is the timer kind for a task's 31-day retention
	// expiry.
	taskTimerKindRetention = "task-retention"
	// tasksTimerPrefix prefixes every deterministic Cloud Tasks timer id.
	tasksTimerPrefix = "gcp-tasks/"
)

// virtualTimerClient is the subset of *virtualtime.Client the tasks engine
// uses. Keeping it small lets unit tests inject a deterministic stub while
// production wiring passes the real client through SetVirtualTimer.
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
	Queue        string    `json:"queue"`
	Name         string    `json:"name"`
	Kind         string    `json:"kind"`
	ScheduleTime time.Time `json:"scheduleTime"`
}

type virtualTimerState struct {
	timerID        string
	idempotencyKey string
	due            time.Time
	kind           string
	projectID      string
	location       string
	queue          string
	name           string
	scheduleTime   time.Time
}

type desiredTaskTimer struct {
	kind         string
	due          time.Time
	scheduleTime time.Time
}

// SetVirtualTimer installs the virtual-time client used to drive task
// dispatch, retry, and retention timers. Passing nil switches the engine back
// to wall-clock behavior (the default). In virtual mode Run and TickNow do not
// tick; work fires only when the authority dispatches a wake to
// HandleVirtualWake. The client's effect boundary is derived as the engine
// guard when no explicit guard is set, and pre-existing queue tasks in the
// store are reconciled by registering their missing timers.
func (e *Engine) SetVirtualTimer(client *virtualtime.Client) {
	if err := e.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("tasks: configure virtual timer rejected", "err", err)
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
		slog.Warn("tasks: configure virtual timer failed", "err", err)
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
	return e.withIdleBoundary(ctx, reserve, "tasks.Engine.SetVirtualTimer", func(idleCtx context.Context) error {
		if client != nil && e.guard == nil {
			if b := client.Boundary(); b != nil {
				if err := e.mutate(idleCtx, "tasks.Engine.SetVirtualTimer.guard", func() error {
					if e.guard == nil {
						e.guard = b
					}
					return nil
				}); err != nil {
					return err
				}
			}
		}
		if err := e.mutate(idleCtx, "tasks.Engine.setVirtualTimerClient", func() error {
			e.timerMu.Lock()
			defer e.timerMu.Unlock()
			if e.vt == client {
				return nil
			}
			e.vt = client
			e.timers = make(map[string]virtualTimerState)
			e.taskTimers = make(map[string]map[string]string)
			e.timerGen = make(map[string]uint64)
			e.mu.Lock()
			e.queues = make(map[string]*queueState)
			e.mu.Unlock()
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
			"tasks: "+op+" rejected while virtual-time slot fence is active without a tracked slot context")
	}
	if virtualtime.WakeTokenFromContext(ctx) == "" && virtualtime.DrainTokenFromContext(ctx) == "" {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"tasks: "+op+" rejected while virtual-time slot fence is active without a wake or drain token")
	}
	return nil
}

// ReconcileVirtualTimers registers timers for every task in a RUNNING queue
// that has no matching tracked timer. It is safe to call at startup/attach or
// after a store restore and is idempotent when the task's timers are already
// tracked. During an active slot fence it requires a tracked slot/wake/drain
// context and otherwise returns a typed error without poisoning.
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
	return e.withIdle(ctx, "tasks.Engine.ReconcileVirtualTimers", func(idleCtx context.Context) error {
		return e.reconcileVirtualTimersTx(idleCtx)
	})
}

func (e *Engine) reconcileVirtualTimersTx(ctx context.Context) error {
	queues, err := e.store.ListAllQueues(ctx)
	if err != nil {
		return fmt.Errorf("tasks: list queues for virtual timer reconcile: %w", err)
	}
	now := clock.Now()
	var errs []error
	for _, q := range queues {
		if q.State != tasksstore.StateRunning {
			continue
		}
		tasks, err := e.store.ListTasks(ctx, q.ProjectID, q.Location, q.Name)
		if err != nil {
			errs = append(errs, fmt.Errorf("tasks: list tasks for queue %s/%s/%s: %w", q.ProjectID, q.Location, q.Name, err))
			continue
		}
		if _, err := e.syncTasksTimersSnapshotsTx(ctx, q, tasks, now); err != nil {
			errs = append(errs, fmt.Errorf("tasks: reconcile timers for queue %s/%s/%s: %w", q.ProjectID, q.Location, q.Name, err))
		}
	}
	return errors.Join(errs...)
}

// --- guarded engine helpers ---

func (e *Engine) mutate(ctx context.Context, name string, fn func() error) error {
	if e.guard == nil {
		return fn()
	}
	return e.guard.Mutate(ctx, name, fn)
}

func (e *Engine) withIdle(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return e.withIdleBoundary(ctx, e.currentBoundary(), name, fn)
}

func (e *Engine) withIdleBoundary(ctx context.Context, b *virtualtime.EffectBoundary, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return nil
	}
	if b == nil {
		return fn(ctx)
	}
	if ig, ok := any(b).(idleBoundary); ok {
		return ig.Idle(ctx, name, fn)
	}
	return b.Mutate(ctx, name, func() error { return fn(ctx) })
}

type idleBoundary interface {
	Idle(ctx context.Context, name string, fn func(context.Context) error) error
}

// SetEffectBoundary attaches or clears the virtual-time guard. Call it before
// serving concurrent traffic; SetVirtualTimer derives the client boundary
// automatically when no explicit guard is installed.
func (e *Engine) SetEffectBoundary(guard *virtualtime.EffectBoundary) {
	if err := e.mutate(context.Background(), "tasks.Engine.SetEffectBoundary", func() error {
		e.guard = guard
		e.timerMu.Lock()
		defer e.timerMu.Unlock()
		e.mu.Lock()
		e.queues = make(map[string]*queueState)
		e.mu.Unlock()
		return nil
	}); err != nil {
		return
	}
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

func (e *Engine) isVirtualMode() bool {
	return e.virtualClient() != nil
}

func (e *Engine) virtualClient() virtualTimerClient {
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	return e.vt
}

func (e *Engine) ensureGuard(ctx context.Context, name string) error {
	return e.mutate(ctx, name, func() error { return nil })
}

func inTrackedSlotContext(ctx context.Context) bool {
	_, ok := virtualtime.SlotTokenFromContext(ctx)
	return ok
}

// --- deterministic identity ---

func taskKey(project, location, queue, name string) string {
	return project + "/" + location + "/" + queue + "/" + name
}

func taskKeyOf(t tasksstore.Task) string {
	return taskKey(t.ProjectID, t.Location, t.Queue, t.Name)
}

func taskKeyOfState(s virtualTimerState) string {
	return taskKey(s.projectID, s.location, s.queue, s.name)
}

func taskKindSlot(key, kind string) string {
	return key + "|" + kind
}

func timerIDForTask(project, location, queue, name, kind string, due time.Time) string {
	return tasksTimerPrefix + kind + "/" + project + "/" + location + "/" + queue + "/" + name + "/" +
		strconv.FormatInt(due.UTC().UnixNano(), 10)
}

func parseTaskTimerID(timerID string) (project, location, queue, name, kind string, due time.Time, ok bool) {
	if !strings.HasPrefix(timerID, tasksTimerPrefix) {
		return "", "", "", "", "", time.Time{}, false
	}
	rest := strings.TrimPrefix(timerID, tasksTimerPrefix)
	parts := strings.Split(rest, "/")
	if len(parts) != 6 {
		return "", "", "", "", "", time.Time{}, false
	}
	kind = parts[0]
	if kind != taskTimerKindDispatch && kind != taskTimerKindRetention {
		return "", "", "", "", "", time.Time{}, false
	}
	project, location, queue, name = parts[1], parts[2], parts[3], parts[4]
	if project == "" || location == "" || queue == "" || name == "" {
		return "", "", "", "", "", time.Time{}, false
	}
	nanos, err := strconv.ParseInt(parts[5], 10, 64)
	if err != nil || nanos <= 0 {
		return "", "", "", "", "", time.Time{}, false
	}
	return project, location, queue, name, kind, time.Unix(0, nanos).UTC(), true
}

func timerPayloadForTask(t tasksstore.Task, kind string, schedule time.Time) (json.RawMessage, error) {
	payload := virtualTimerPayload{
		ProjectID:    t.ProjectID,
		Location:     t.Location,
		Queue:        t.Queue,
		Name:         t.Name,
		Kind:         kind,
		ScheduleTime: schedule.UTC(),
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(data), nil
}

func effectiveVirtualDue(scheduled, now time.Time) time.Time {
	d := scheduled.UTC()
	if d.Before(now) {
		return now.UTC()
	}
	return d
}

func desiredTaskTimers(t tasksstore.Task, q tasksstore.Queue, now time.Time) map[string]desiredTaskTimer {
	if q.State != tasksstore.StateRunning || t.ScheduleTime.IsZero() {
		return nil
	}
	dispatchDue := effectiveVirtualDue(t.ScheduleTime, now)
	expiry := t.ScheduleTime.Add(maxTaskRetention)
	retentionDue := effectiveVirtualDue(expiry, now)
	return map[string]desiredTaskTimer{
		taskTimerKindDispatch:  {kind: taskTimerKindDispatch, due: dispatchDue, scheduleTime: t.ScheduleTime.UTC()},
		taskTimerKindRetention: {kind: taskTimerKindRetention, due: retentionDue, scheduleTime: t.ScheduleTime.UTC()},
	}
}

func sameTimerOccurrence(old virtualTimerState, des desiredTaskTimer, t tasksstore.Task) bool {
	return old.scheduleTime.Equal(des.scheduleTime) &&
		old.projectID == t.ProjectID && old.location == t.Location &&
		old.queue == t.Queue && old.name == t.Name
}

// --- local timer tracking (callers hold e.timerMu) ---

func (e *Engine) idempotencyKeyLocked(slotKey, timerID string) string {
	return timerID + "/g" + strconv.FormatUint(e.timerGen[slotKey], 10)
}

func (e *Engine) taskStatesSnapshotLocked(key string) map[string]virtualTimerState {
	out := make(map[string]virtualTimerState)
	byKind := e.taskTimers[key]
	if byKind == nil {
		return out
	}
	for kind, timerID := range byKind {
		if st, ok := e.timers[timerID]; ok {
			out[kind] = st
		}
	}
	return out
}

func (e *Engine) recordTimerLocalLocked(ctx context.Context, state virtualTimerState, replaceOldID string, bumpGen bool) error {
	key := taskKeyOfState(state)
	slot := taskKindSlot(key, state.kind)
	return e.mutate(ctx, "tasks.Engine.virtualTimers.record", func() error {
		if replaceOldID != "" {
			if old, ok := e.timers[replaceOldID]; ok {
				delete(e.timers, replaceOldID)
				oldKey := taskKeyOfState(old)
				if byKind := e.taskTimers[oldKey]; byKind != nil {
					if byKind[old.kind] == replaceOldID {
						delete(byKind, old.kind)
					}
					if len(byKind) == 0 {
						delete(e.taskTimers, oldKey)
					}
				}
			} else if byKind := e.taskTimers[key]; byKind != nil && byKind[state.kind] == replaceOldID {
				delete(byKind, state.kind)
			}
		}
		e.timers[state.timerID] = state
		byKind := e.taskTimers[key]
		if byKind == nil {
			byKind = make(map[string]string)
			e.taskTimers[key] = byKind
		}
		byKind[state.kind] = state.timerID
		if bumpGen {
			e.timerGen[slot]++
		}
		return nil
	})
}

func (e *Engine) recordCancelLocalLocked(ctx context.Context, state virtualTimerState) error {
	key := taskKeyOfState(state)
	slot := taskKindSlot(key, state.kind)
	return e.mutate(ctx, "tasks.Engine.virtualTimers.cancel", func() error {
		delete(e.timers, state.timerID)
		if byKind := e.taskTimers[key]; byKind != nil {
			if byKind[state.kind] == state.timerID {
				delete(byKind, state.kind)
			}
			if len(byKind) == 0 {
				delete(e.taskTimers, key)
			}
		}
		e.timerGen[slot]++
		return nil
	})
}

func (e *Engine) removeFiredTimerLocalLocked(ctx context.Context, timerID string) error {
	return e.mutate(ctx, "tasks.Engine.virtualTimers.removeFired", func() error {
		state, ok := e.timers[timerID]
		if !ok {
			return nil
		}
		delete(e.timers, timerID)
		key := taskKeyOfState(state)
		if byKind := e.taskTimers[key]; byKind != nil {
			if byKind[state.kind] == timerID {
				delete(byKind, state.kind)
			}
			if len(byKind) == 0 {
				delete(e.taskTimers, key)
			}
		}
		e.timerGen[taskKindSlot(key, state.kind)]++
		return nil
	})
}

func (e *Engine) forgetTimer(ctx context.Context, timerID string) error {
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	return e.removeFiredTimerLocalLocked(ctx, timerID)
}

func (e *Engine) bumpTimerGenLocked(ctx context.Context, slot string) error {
	return e.mutate(ctx, "tasks.Engine.virtualTimers.bumpGen", func() error {
		e.timerGen[slot]++
		return nil
	})
}

// --- authority timer operations ---

func (e *Engine) registerTimerAuthorityTaskLocked(ctx context.Context, t tasksstore.Task, kind string, due, schedule time.Time) (virtualTimerState, error) {
	if e.vt == nil {
		return virtualTimerState{}, errors.New("tasks: virtual timer client is not configured")
	}
	key := taskKeyOf(t)
	slot := taskKindSlot(key, kind)
	timerID := timerIDForTask(t.ProjectID, t.Location, t.Queue, t.Name, kind, due)
	idemKey := e.idempotencyKeyLocked(slot, timerID)
	payload, err := timerPayloadForTask(t, kind, schedule)
	if err != nil {
		return virtualTimerState{}, fmt.Errorf("tasks: encode timer payload for %s: %w", key, err)
	}
	resp, err := e.vt.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
		TimerID:        timerID,
		IdempotencyKey: idemKey,
		OwnerID:        tasksTimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(due),
		Kind:           kind,
		Payload:        payload,
	})
	if err != nil {
		return virtualTimerState{}, err
	}
	if resp == nil {
		return virtualTimerState{}, errors.New("tasks: virtual timer registration returned no response")
	}
	if resp.Timer.State != "" && resp.Timer.State != "pending" {
		return virtualTimerState{}, fmt.Errorf("tasks: virtual timer %s registered in state %q", timerID, resp.Timer.State)
	}
	return virtualTimerState{
		timerID:        timerID,
		idempotencyKey: idemKey,
		due:            due.UTC(),
		kind:           kind,
		projectID:      t.ProjectID,
		location:       t.Location,
		queue:          t.Queue,
		name:           t.Name,
		scheduleTime:   schedule.UTC(),
	}, nil
}

func (e *Engine) registerTimerAuthorityStateLocked(ctx context.Context, state virtualTimerState) (virtualTimerState, error) {
	t := tasksstore.Task{
		ProjectID: state.projectID,
		Location:  state.location,
		Queue:     state.queue,
		Name:      state.name,
	}
	return e.registerTimerAuthorityTaskLocked(ctx, t, state.kind, state.due, state.scheduleTime)
}

func (e *Engine) cancelTimerAuthorityLocked(ctx context.Context, timerID string) error {
	if e.vt == nil {
		return errors.New("tasks: virtual timer client is not configured")
	}
	_, err := e.vt.CancelTimer(ctx, timerID)
	return err
}

func (e *Engine) compensateCancelTimerLocked(ctx context.Context, slotKey, timerID, reason string) {
	if err := e.cancelTimerAuthorityLocked(ctx, timerID); err != nil {
		slog.Error("tasks: compensate new virtual timer failed",
			"reason", reason, "timer_id", timerID, "err", err)
		return
	}
	if err := e.bumpTimerGenLocked(ctx, slotKey); err != nil {
		slog.Warn("tasks: bump virtual timer generation after compensation failed",
			"timer_id", timerID, "err", err)
	}
}

// --- timer synchronization ---

// syncTasksTimersSnapshotsTx reconciles the authority/local timer set for each
// task to the desired set for q. It returns the pre-sync per-task snapshots so
// a caller can restore timers if a later store mutation fails. On failure the
// timer set is rolled back to the returned snapshot before the error is
// returned (a nil snapshot means a failure was fully rolled back).
func (e *Engine) syncTasksTimersSnapshotsTx(ctx context.Context, q tasksstore.Queue, tasks []tasksstore.Task, now time.Time) (map[string]map[string]virtualTimerState, error) {
	if len(tasks) == 0 || e.virtualClient() == nil {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := e.ensureGuard(ctx, "tasks.Engine.syncTaskTimers"); err != nil {
		return nil, err
	}
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	if e.vt == nil {
		return nil, nil
	}
	snaps := make(map[string]map[string]virtualTimerState)
	for _, t := range tasks {
		key := taskKeyOf(t)
		if _, ok := snaps[key]; !ok {
			snaps[key] = e.taskStatesSnapshotLocked(key)
		}
	}
	for _, t := range tasks {
		if err := e.applyTaskTimerDiffLocked(ctx, t, q, now); err != nil {
			if rerr := e.restoreSnapshotsLocked(ctx, snaps); rerr != nil {
				return nil, errors.Join(err, fmt.Errorf("tasks: rollback timer sync: %w", rerr))
			}
			return nil, err
		}
	}
	return snaps, nil
}

func (e *Engine) applyTaskTimerDiffLocked(ctx context.Context, t tasksstore.Task, q tasksstore.Queue, now time.Time) error {
	key := taskKeyOf(t)
	old := e.taskStatesSnapshotLocked(key)
	desired := desiredTaskTimers(t, q, now)
	kindSet := make(map[string]bool)
	for k := range old {
		kindSet[k] = true
	}
	for k := range desired {
		kindSet[k] = true
	}
	kinds := make([]string, 0, len(kindSet))
	for k := range kindSet {
		kinds = append(kinds, k)
	}
	sort.Strings(kinds)
	for _, kind := range kinds {
		oldState, hasOld := old[kind]
		des, hasDes := desired[kind]
		slot := taskKindSlot(key, kind)
		if hasDes {
			if hasOld && sameTimerOccurrence(oldState, des, t) {
				continue
			}
			wantID := timerIDForTask(t.ProjectID, t.Location, t.Queue, t.Name, kind, des.due)
			if hasOld && oldState.timerID == wantID {
				if err := e.cancelTimerAuthorityLocked(ctx, oldState.timerID); err != nil {
					return err
				}
				if err := e.recordCancelLocalLocked(ctx, oldState); err != nil {
					return err
				}
				hasOld = false
			}
			newState, err := e.registerTimerAuthorityTaskLocked(ctx, t, kind, des.due, des.scheduleTime)
			if err != nil {
				return err
			}
			if hasOld {
				if err := e.cancelTimerAuthorityLocked(ctx, oldState.timerID); err != nil {
					e.compensateCancelTimerLocked(ctx, slot, newState.timerID, "cancel-old-failure")
					return err
				}
				if err := e.recordTimerLocalLocked(ctx, newState, oldState.timerID, true); err != nil {
					e.compensateCancelTimerLocked(ctx, slot, newState.timerID, "local-record-failure")
					return err
				}
			} else {
				if err := e.recordTimerLocalLocked(ctx, newState, "", false); err != nil {
					e.compensateCancelTimerLocked(ctx, slot, newState.timerID, "local-record-failure")
					return err
				}
			}
			continue
		}
		if hasOld {
			if err := e.cancelTimerAuthorityLocked(ctx, oldState.timerID); err != nil {
				return err
			}
			if err := e.recordCancelLocalLocked(ctx, oldState); err != nil {
				return err
			}
		}
	}
	return nil
}

func (e *Engine) restoreTimerStateLocked(ctx context.Context, old virtualTimerState) error {
	newState, err := e.registerTimerAuthorityStateLocked(ctx, old)
	if err != nil {
		return err
	}
	if err := e.recordTimerLocalLocked(ctx, newState, "", false); err != nil {
		_ = e.cancelTimerAuthorityLocked(ctx, newState.timerID)
		return err
	}
	return nil
}

func (e *Engine) restoreTaskSnapshotLocked(ctx context.Context, key string, old map[string]virtualTimerState) error {
	current := e.taskStatesSnapshotLocked(key)
	kindSet := make(map[string]bool)
	for k := range old {
		kindSet[k] = true
	}
	for k := range current {
		kindSet[k] = true
	}
	kinds := make([]string, 0, len(kindSet))
	for k := range kindSet {
		kinds = append(kinds, k)
	}
	sort.Strings(kinds)
	for _, kind := range kinds {
		cur, hasCur := current[kind]
		oldSt, hasOld := old[kind]
		if hasOld && hasCur && cur.timerID == oldSt.timerID && cur.due.Equal(oldSt.due) && cur.scheduleTime.Equal(oldSt.scheduleTime) {
			continue
		}
		if hasCur {
			if err := e.cancelTimerAuthorityLocked(ctx, cur.timerID); err != nil {
				return err
			}
			if err := e.recordCancelLocalLocked(ctx, cur); err != nil {
				return err
			}
		}
		if hasOld {
			if err := e.restoreTimerStateLocked(ctx, oldSt); err != nil {
				return err
			}
		}
	}
	return nil
}

func (e *Engine) restoreSnapshotsLocked(ctx context.Context, snaps map[string]map[string]virtualTimerState) error {
	if len(snaps) == 0 {
		return nil
	}
	keys := make([]string, 0, len(snaps))
	for k := range snaps {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var errs []error
	for _, k := range keys {
		if err := e.restoreTaskSnapshotLocked(ctx, k, snaps[k]); err != nil {
			errs = append(errs, fmt.Errorf("restore timers for %s: %w", k, err))
		}
	}
	return errors.Join(errs...)
}

// restoreTimerSnapshotsTx restores timers to previously captured snapshots.
func (e *Engine) restoreTimerSnapshotsTx(ctx context.Context, snaps map[string]map[string]virtualTimerState) error {
	if len(snaps) == 0 || e.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := e.ensureGuard(ctx, "tasks.Engine.restoreTaskTimers"); err != nil {
		return err
	}
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	if e.vt == nil {
		return nil
	}
	return e.restoreSnapshotsLocked(ctx, snaps)
}

// cancelTasksTimersWithSnapshotsTx cancels every timer for tasks and returns
// the pre-cancel snapshots. On failure the canceled timers are restored before
// returning the error.
func (e *Engine) cancelTasksTimersWithSnapshotsTx(ctx context.Context, tasks []tasksstore.Task) (map[string]map[string]virtualTimerState, error) {
	if len(tasks) == 0 || e.virtualClient() == nil {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := e.ensureGuard(ctx, "tasks.Engine.cancelTaskTimers"); err != nil {
		return nil, err
	}
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	if e.vt == nil {
		return nil, nil
	}
	snaps := make(map[string]map[string]virtualTimerState)
	for _, t := range tasks {
		key := taskKeyOf(t)
		if _, ok := snaps[key]; !ok {
			snaps[key] = e.taskStatesSnapshotLocked(key)
		}
	}
	paused := tasksstore.Queue{State: tasksstore.StatePaused}
	now := clock.Now()
	for _, t := range tasks {
		if err := e.applyTaskTimerDiffLocked(ctx, t, paused, now); err != nil {
			if rerr := e.restoreSnapshotsLocked(ctx, snaps); rerr != nil {
				return nil, errors.Join(err, fmt.Errorf("tasks: rollback timer cancel: %w", rerr))
			}
			return nil, err
		}
	}
	return snaps, nil
}

func (e *Engine) cancelTaskTimersWithSnapshotTx(ctx context.Context, t tasksstore.Task) (map[string]map[string]virtualTimerState, error) {
	return e.cancelTasksTimersWithSnapshotsTx(ctx, []tasksstore.Task{t})
}

// cancelAllVirtualTimersTx cancels every tracked timer (used by Reset). On
// failure, already-canceled timers are restored so store and authority stay
// consistent.
func (e *Engine) cancelAllVirtualTimersTx(ctx context.Context) error {
	if e.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := e.ensureGuard(ctx, "tasks.Engine.cancelAllVirtualTimers"); err != nil {
		return err
	}
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	if e.vt == nil {
		return nil
	}
	ids := make([]string, 0, len(e.timers))
	for id := range e.timers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var canceled []virtualTimerState
	for _, id := range ids {
		st := e.timers[id]
		if err := e.cancelTimerAuthorityLocked(ctx, st.timerID); err != nil {
			var errs []error
			errs = append(errs, err)
			for _, c := range canceled {
				if rerr := e.restoreTimerStateLocked(ctx, c); rerr != nil {
					errs = append(errs, fmt.Errorf("restore canceled timer %s: %w", c.timerID, rerr))
				}
			}
			return errors.Join(errs...)
		}
		if err := e.recordCancelLocalLocked(ctx, st); err != nil {
			return err
		}
		canceled = append(canceled, st)
	}
	return nil
}

// --- delivery bounds ---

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
// an intentional real-time wait (external HTTP I/O) that must stay bounded and
// settle with an explicit failed/retry/incomplete wake result before the
// authority's ack_timeout expires.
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

// --- virtual wake handling ---

func (e *Engine) replaceFiredWithDispatchTimer(ctx context.Context, t tasksstore.Task, due time.Time, firedTimerID string) (string, error) {
	if err := e.ensureGuard(ctx, "tasks.Engine.virtualWake.replaceTimer"); err != nil {
		return "", err
	}
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	if e.vt == nil {
		return "", errors.New("tasks: virtual timer client is not configured")
	}
	newState, err := e.registerTimerAuthorityTaskLocked(ctx, t, taskTimerKindDispatch, due, t.ScheduleTime)
	if err != nil {
		return "", err
	}
	if err := e.recordTimerLocalLocked(ctx, newState, firedTimerID, false); err != nil {
		e.compensateCancelTimerLocked(ctx, taskKindSlot(taskKeyOf(t), taskTimerKindDispatch), newState.timerID, "wake-replace-local-record")
		return "", err
	}
	return newState.timerID, nil
}

// HandleVirtualWake executes one task dispatch/retry/retention wake inside the
// tracked active slot context supplied by the virtual-time client. Delivery,
// store update, rate-limit accounting, and registration of the next timer all
// settle synchronously before the result is returned and acknowledged.
// Duplicate or stale wakes are idempotent no-ops. No goroutines are spawned.
func (e *Engine) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()

	if e.virtualClient() == nil {
		return wakeIncomplete("tasks virtual timer client is not configured"), nil
	}

	var (
		tracked     virtualTimerState
		trackedOK   bool
		project     string
		location    string
		queue       string
		name        string
		kind        string
		parsedDue   time.Time
		expectedDue time.Time
	)
	e.timerMu.Lock()
	tracked, trackedOK = e.timers[wake.TimerID]
	currentID := ""
	e.timerMu.Unlock()
	if trackedOK {
		project, location, queue, name = tracked.projectID, tracked.location, tracked.queue, tracked.name
		kind = tracked.kind
		expectedDue = tracked.due
	} else {
		var ok bool
		project, location, queue, name, kind, parsedDue, ok = parseTaskTimerID(wake.TimerID)
		if !ok {
			return wakeIncomplete("unknown tasks timer id " + wake.TimerID), nil
		}
		expectedDue = parsedDue
	}
	if !wake.DueTime.IsZero() {
		expectedDue = wake.DueTime.Time.UTC()
	}
	key := taskKey(project, location, queue, name)
	e.timerMu.Lock()
	if byKind := e.taskTimers[key]; byKind != nil {
		currentID = byKind[kind]
	}
	e.timerMu.Unlock()
	if currentID != "" && currentID != wake.TimerID {
		// A newer timer of this kind already owns the task occurrence: this is
		// a duplicate/stale wake and must not deliver again.
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}

	task, err := e.store.GetTask(ctx, project, location, queue, name)
	if err != nil {
		if errors.Is(err, tasksstore.ErrNoSuchTask) {
			if ferr := e.forgetTimer(ctx, wake.TimerID); ferr != nil {
				return wakeIncomplete("forget stale tasks timer: " + ferr.Error()), nil
			}
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		return wakeIncomplete("get tasks task: " + err.Error()), nil
	}
	q, err := e.store.GetQueue(ctx, project, location, queue)
	if err != nil {
		if errors.Is(err, tasksstore.ErrNoSuchQueue) {
			if ferr := e.forgetTimer(ctx, wake.TimerID); ferr != nil {
				return wakeIncomplete("forget stale tasks timer: " + ferr.Error()), nil
			}
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		return wakeIncomplete("get tasks queue: " + err.Error()), nil
	}
	if q.State != tasksstore.StateRunning {
		if ferr := e.forgetTimer(ctx, wake.TimerID); ferr != nil {
			return wakeIncomplete("forget stale tasks timer: " + ferr.Error()), nil
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}

	now := clock.Now()

	if kind == taskTimerKindRetention {
		return e.handleRetentionWake(ctx, wake, task, q, trackedOK, tracked, parsedDue, expectedDue, now)
	}
	return e.handleDispatchWake(ctx, wake, task, q, trackedOK, tracked, parsedDue, expectedDue, now)
}

func (e *Engine) staleDispatchWake(ctx context.Context, timerID string) (virtualtime.WakeResult, error) {
	if err := e.forgetTimer(ctx, timerID); err != nil {
		return wakeIncomplete("forget stale tasks timer: " + err.Error()), nil
	}
	return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
}

func (e *Engine) handleRetentionWake(ctx context.Context, wake virtualtime.WakeEvent, task tasksstore.Task, q tasksstore.Queue, trackedOK bool, tracked virtualTimerState, parsedDue, expectedDue, now time.Time) (virtualtime.WakeResult, error) {
	if task.ScheduleTime.IsZero() {
		return e.staleDispatchWake(ctx, wake.TimerID)
	}
	expiry := task.ScheduleTime.Add(maxTaskRetention)
	if trackedOK {
		if !tracked.scheduleTime.Equal(task.ScheduleTime) {
			return e.staleDispatchWake(ctx, wake.TimerID)
		}
	} else if expectedDue.Before(expiry) {
		return e.staleDispatchWake(ctx, wake.TimerID)
	}
	if now.Before(expiry) {
		return e.staleDispatchWake(ctx, wake.TimerID)
	}
	if err := e.forgetTimer(ctx, wake.TimerID); err != nil {
		return wakeIncomplete("forget tasks retention timer: " + err.Error()), nil
	}
	snaps, err := e.cancelTaskTimersWithSnapshotTx(ctx, task)
	if err != nil {
		return wakeIncomplete("cancel task timers on retention: " + err.Error()), nil
	}
	if err := e.store.DeleteTask(ctx, task.ProjectID, task.Location, task.Queue, task.Name); err != nil && !errors.Is(err, tasksstore.ErrNoSuchTask) {
		_ = e.restoreTimerSnapshotsTx(ctx, snaps)
		return wakeIncomplete("delete expired tasks task: " + err.Error()), nil
	}
	return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
}

func (e *Engine) handleDispatchWake(ctx context.Context, wake virtualtime.WakeEvent, task tasksstore.Task, q tasksstore.Queue, trackedOK bool, tracked virtualTimerState, parsedDue, expectedDue, now time.Time) (virtualtime.WakeResult, error) {
	if task.ScheduleTime.IsZero() {
		return e.staleDispatchWake(ctx, wake.TimerID)
	}
	if trackedOK {
		if !tracked.scheduleTime.Equal(task.ScheduleTime) {
			return e.staleDispatchWake(ctx, wake.TimerID)
		}
	} else if parsedDue.Before(task.ScheduleTime) {
		return e.staleDispatchWake(ctx, wake.TimerID)
	}
	if now.Before(task.ScheduleTime) {
		return e.staleDispatchWake(ctx, wake.TimerID)
	}

	// Maximum task retention runs before delivery: an expired task is deleted
	// and never dispatched.
	expiry := task.ScheduleTime.Add(maxTaskRetention)
	if !now.Before(expiry) {
		if err := e.forgetTimer(ctx, wake.TimerID); err != nil {
			return wakeIncomplete("forget tasks dispatch timer: " + err.Error()), nil
		}
		snaps, err := e.cancelTaskTimersWithSnapshotTx(ctx, task)
		if err != nil {
			return wakeIncomplete("cancel task timers on expiry: " + err.Error()), nil
		}
		if err := e.store.DeleteTask(ctx, task.ProjectID, task.Location, task.Queue, task.Name); err != nil && !errors.Is(err, tasksstore.ErrNoSuchTask) {
			_ = e.restoreTimerSnapshotsTx(ctx, snaps)
			return wakeIncomplete("delete expired tasks task: " + err.Error()), nil
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}

	if e.disp == nil {
		return wakeIncomplete("tasks dispatcher is not configured"), nil
	}

	st, err := e.stateForAt(ctx, q, now)
	if err != nil || st == nil {
		if err == nil {
			err = errors.New("queue state unavailable")
		}
		return wakeIncomplete("tasks queue state: " + err.Error()), nil
	}
	started, err := st.tryBeginContext(ctx, task.Name)
	if err != nil {
		return wakeIncomplete("tasks queue concurrency claim: " + err.Error()), nil
	}
	if !started {
		// Serial wake dispatch cannot normally hit the concurrency cap, but if
		// it does, retry deterministically at a future slot instead of dropping
		// the task.
		nextID, rerr := e.replaceFiredWithDispatchTimer(ctx, task, now.Add(time.Second), wake.TimerID)
		if rerr != nil {
			return wakeIncomplete("reschedule blocked tasks task: " + rerr.Error()), nil
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK, CascadedTimerIDs: []string{nextID}}, nil
	}
	allowed, wait, err := st.bucket.tryAllow(ctx, now)
	if err != nil {
		_ = st.endContext(ctx, task.Name)
		return wakeIncomplete("tasks queue rate limiter: " + err.Error()), nil
	}
	if !allowed {
		_ = st.endContext(ctx, task.Name)
		if wait <= 0 {
			wait = time.Second
		}
		nextID, rerr := e.replaceFiredWithDispatchTimer(ctx, task, now.Add(wait), wake.TimerID)
		if rerr != nil {
			return wakeIncomplete("reschedule rate-limited tasks task: " + rerr.Error()), nil
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK, CascadedTimerIDs: []string{nextID}}, nil
	}

	deliveryCtx, cancelDelivery := e.virtualDeliveryContext(ctx)
	var status tasksstore.Status
	effectErr := e.runTrackedEffect(ctx, "tasks.deliver", func() error {
		status = e.disp.Deliver(deliveryCtx, task)
		return nil
	})
	cancelDelivery()
	if effectErr != nil {
		_ = st.endContext(ctx, task.Name)
		return wakeIncomplete("tasks delivery effect failed: " + effectErr.Error()), nil
	}
	if err := st.endContext(ctx, task.Name); err != nil {
		return wakeIncomplete("tasks queue concurrency release: " + err.Error()), nil
	}

	if status.Code == 0 {
		if err := e.store.DeleteTask(ctx, task.ProjectID, task.Location, task.Queue, task.Name); err != nil && !errors.Is(err, tasksstore.ErrNoSuchTask) {
			return wakeIncomplete("delete delivered tasks task: " + err.Error()), nil
		}
		if err := e.forgetTimer(ctx, wake.TimerID); err != nil {
			return wakeIncomplete("forget delivered tasks timer: " + err.Error()), nil
		}
		if _, err := e.cancelTaskTimersWithSnapshotTx(ctx, task); err != nil {
			return wakeIncomplete("cancel delivered tasks timers: " + err.Error()), nil
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}

	attempt := newAttempt(task.ScheduleTime, now, status)
	if permanentTargetFailure(status) {
		if _, err := e.store.UpdateTaskAtomic(ctx, task.ProjectID, task.Location, task.Queue, task.Name, func(cur tasksstore.Task) (tasksstore.Task, error) {
			recordAttempt(&cur, attempt, status)
			cur.DispatchCount++
			return cur, nil
		}); err != nil && !errors.Is(err, tasksstore.ErrNoSuchTask) {
			return wakeIncomplete("record permanent tasks failure: " + err.Error()), nil
		}
		if err := e.store.DeleteTask(ctx, task.ProjectID, task.Location, task.Queue, task.Name); err != nil && !errors.Is(err, tasksstore.ErrNoSuchTask) {
			return wakeIncomplete("delete permanently failed tasks task: " + err.Error()), nil
		}
		if err := e.forgetTimer(ctx, wake.TimerID); err != nil {
			return wakeIncomplete("forget permanently failed tasks timer: " + err.Error()), nil
		}
		if _, err := e.cancelTaskTimersWithSnapshotTx(ctx, task); err != nil {
			return wakeIncomplete("cancel permanently failed tasks timers: " + err.Error()), nil
		}
		return virtualtime.WakeResult{Result: virtualtime.AckFailed}, nil
	}

	dispatches := task.DispatchCount + 1
	rc := effectiveRetryConfig(q, task)
	next, drop := failureSchedule(rc, task, now, dispatches)
	if drop {
		if err := e.store.DeleteTask(ctx, task.ProjectID, task.Location, task.Queue, task.Name); err != nil && !errors.Is(err, tasksstore.ErrNoSuchTask) {
			return wakeIncomplete("delete dropped tasks task: " + err.Error()), nil
		}
		if err := e.forgetTimer(ctx, wake.TimerID); err != nil {
			return wakeIncomplete("forget dropped tasks timer: " + err.Error()), nil
		}
		if _, err := e.cancelTaskTimersWithSnapshotTx(ctx, task); err != nil {
			return wakeIncomplete("cancel dropped tasks timers: " + err.Error()), nil
		}
		return virtualtime.WakeResult{Result: virtualtime.AckFailed}, nil
	}
	updated, err := e.store.UpdateTaskAtomic(ctx, task.ProjectID, task.Location, task.Queue, task.Name, func(cur tasksstore.Task) (tasksstore.Task, error) {
		recordAttempt(&cur, attempt, status)
		cur.DispatchCount++
		cur.ScheduleTime = next
		return cur, nil
	})
	if err != nil {
		return wakeIncomplete("persist tasks wake result: " + err.Error()), nil
	}
	if err := e.forgetTimer(ctx, wake.TimerID); err != nil {
		return wakeIncomplete("forget tasks dispatch timer: " + err.Error()), nil
	}
	if _, err := e.syncTasksTimersSnapshotsTx(ctx, q, []tasksstore.Task{updated}, now); err != nil {
		return wakeIncomplete("register next tasks timer: " + err.Error()), nil
	}
	var nextID string
	e.timerMu.Lock()
	if byKind := e.taskTimers[taskKeyOf(updated)]; byKind != nil {
		nextID = byKind[taskTimerKindDispatch]
	}
	e.timerMu.Unlock()
	var cascaded []string
	if nextID != "" {
		cascaded = []string{nextID}
	}
	return virtualtime.WakeResult{Result: virtualtime.AckRetry, CascadedTimerIDs: cascaded}, nil
}

// --- RunTask virtual path ---

func (e *Engine) runNowVirtual(ctx context.Context, t tasksstore.Task) (tasksstore.Task, error) {
	if e.disp == nil {
		return t, nil
	}
	q, err := e.store.GetQueue(ctx, t.ProjectID, t.Location, t.Queue)
	if err != nil {
		return tasksstore.Task{}, mapStoreErr(err)
	}
	now := clock.Now()
	var preSnapshots map[string]map[string]virtualTimerState
	if e.isVirtualMode() && q.State == tasksstore.StateRunning {
		preSnapshots, err = e.syncTasksTimersSnapshotsTx(ctx, q, []tasksstore.Task{t}, now)
		if err != nil {
			return tasksstore.Task{}, err
		}
	}
	restorePre := func() {
		if preSnapshots != nil {
			if rerr := e.restoreTimerSnapshotsTx(ctx, preSnapshots); rerr != nil {
				slog.Warn("tasks: restore timers after RunTask failure", "err", rerr)
			}
		}
	}
	deliveryCtx, cancelDelivery := e.virtualDeliveryContext(ctx)
	var status tasksstore.Status
	effectErr := e.runTrackedEffect(ctx, "tasks.deliver", func() error {
		status = e.disp.Deliver(deliveryCtx, t)
		return nil
	})
	cancelDelivery()
	if effectErr != nil {
		restorePre()
		return tasksstore.Task{}, effectErr
	}
	attempt := newAttempt(t.ScheduleTime, now, status)
	rc := effectiveRetryConfig(q, t)

	if status.Code == 0 || permanentTargetFailure(status) {
		if e.isVirtualMode() {
			if _, cerr := e.cancelTaskTimersWithSnapshotTx(ctx, t); cerr != nil {
				return tasksstore.Task{}, cerr
			}
		}
		updated, uerr := e.store.UpdateTaskAtomic(ctx, t.ProjectID, t.Location, t.Queue, t.Name, func(cur tasksstore.Task) (tasksstore.Task, error) {
			if status.Code == 0 {
				if cur.FirstAttempt == nil {
					cur.FirstAttempt = &tasksstore.Attempt{DispatchTime: attempt.DispatchTime}
				}
				cur.LastAttempt = attempt
				cur.DispatchCount++
				cur.ResponseCount++
				return cur, nil
			}
			recordAttempt(&cur, attempt, status)
			cur.DispatchCount++
			return cur, nil
		})
		if uerr != nil {
			restorePre()
			return tasksstore.Task{}, mapStoreErr(uerr)
		}
		if derr := e.store.DeleteTask(ctx, t.ProjectID, t.Location, t.Queue, t.Name); derr != nil && !errors.Is(derr, tasksstore.ErrNoSuchTask) {
			restorePre()
			return tasksstore.Task{}, derr
		}
		return updated, nil
	}

	next := now.Add(retryBackoff(rc, t.DispatchCount+1))
	nextTask := t
	nextTask.ScheduleTime = next
	var syncSnapshots map[string]map[string]virtualTimerState
	if e.isVirtualMode() && q.State == tasksstore.StateRunning {
		syncSnapshots, err = e.syncTasksTimersSnapshotsTx(ctx, q, []tasksstore.Task{nextTask}, now)
		if err != nil {
			return tasksstore.Task{}, err
		}
	}
	updated, uerr := e.store.UpdateTaskAtomic(ctx, t.ProjectID, t.Location, t.Queue, t.Name, func(cur tasksstore.Task) (tasksstore.Task, error) {
		recordAttempt(&cur, attempt, status)
		cur.DispatchCount++
		cur.ScheduleTime = next
		return cur, nil
	})
	if uerr != nil {
		if syncSnapshots != nil {
			if rerr := e.restoreTimerSnapshotsTx(ctx, syncSnapshots); rerr != nil {
				slog.Warn("tasks: restore timers after RunTask update failure", "err", rerr)
			}
		}
		return tasksstore.Task{}, mapStoreErr(uerr)
	}
	return updated, nil
}

// ResetVirtualState cancels all tracked authority timers and clears every
// in-memory virtual timer/queue state so subsequent work registers fresh
// timers with no stale local collisions. Cancellations roll back on failure.
func (e *Engine) ResetVirtualState(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if inTrackedSlotContext(ctx) {
		return e.resetVirtualStateTx(ctx)
	}
	if e.isVirtualMode() {
		return e.withIdle(ctx, "tasks.Engine.ResetVirtualState", func(idleCtx context.Context) error {
			return e.resetVirtualStateTx(idleCtx)
		})
	}
	return e.resetVirtualStateTx(ctx)
}

func (e *Engine) resetVirtualStateTx(ctx context.Context) error {
	if err := e.ensureGuard(ctx, "tasks.Engine.ResetVirtualState"); err != nil {
		return err
	}
	if e.virtualClient() != nil {
		if err := e.cancelAllVirtualTimersTx(ctx); err != nil {
			return err
		}
	}
	return e.mutate(ctx, "tasks.Engine.ResetVirtualState.state", func() error {
		e.timerMu.Lock()
		e.timers = make(map[string]virtualTimerState)
		e.taskTimers = make(map[string]map[string]string)
		if e.timerGen == nil {
			e.timerGen = make(map[string]uint64)
		}
		e.timerMu.Unlock()
		e.mu.Lock()
		e.queues = make(map[string]*queueState)
		e.mu.Unlock()
		return nil
	})
}
