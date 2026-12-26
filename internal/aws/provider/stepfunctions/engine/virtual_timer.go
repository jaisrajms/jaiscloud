package engine

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"time"

	"jaiscloud/internal/aws/provider/stepfunctions/asl"
	sfnstore "jaiscloud/internal/aws/store/stepfunctions"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/virtualtime"
)

// Virtual-time timer identity for AWS Step Functions. The owner id is stable
// across restarts so authority ordering (due_time, owner_id, timer_id) and
// reconciliation are deterministic.
const (
	VirtualTimerOwnerID = "aws-stepfunctions"

	sfnTimerPrefix               = "aws-stepfunctions/"
	sfnTimerKindWait             = "stepfunctions-wait"
	sfnTimerKindRetry            = "stepfunctions-retry"
	sfnTimerKindTaskTimeout      = "stepfunctions-task-timeout"
	sfnTimerKindCallbackTimeout  = "stepfunctions-callback-timeout"
	sfnTimerKindExecutionTimeout = "stepfunctions-execution-timeout"

	sfnMaxHandledWakes = 1024
)

// virtualTimerClient is the subset of *virtualtime.Client used by the engine.
// Keeping it small lets tests exercise deterministic timer failures directly.
type virtualTimerClient interface {
	RegisterTimer(ctx context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error)
	CancelTimer(ctx context.Context, timerID string) (*virtualtime.TimerCancelResponse, error)
	Boundary() *virtualtime.EffectBoundary
	EffectiveLimits() virtualtime.Limits
	PendingTimers() []virtualtime.Timer
}

type virtualTimerPayload struct {
	ExecARN  string    `json:"execArn"`
	State    string    `json:"state,omitempty"`
	Kind     string    `json:"kind"`
	DueTime  time.Time `json:"dueTime"`
	Attempt  int       `json:"attempt,omitempty"`
	Attempts []int     `json:"attempts,omitempty"`
	Token    string    `json:"token,omitempty"`
}

type virtualTimerState struct {
	timerID        string
	idempotencyKey string
	due            time.Time
	leaseToken     string
	execARN        string
	stateName      string
	kind           string
	attempt        int
	attempts       []int
	token          string
}

type virtualTimerSpec struct {
	execARN  string
	state    string
	kind     string
	due      time.Time
	attempt  int
	attempts []int
	token    string
	fresh    bool
}

type virtualPauseKind string

const (
	pauseNone     virtualPauseKind = ""
	pauseWait     virtualPauseKind = "wait"
	pauseRetry    virtualPauseKind = "retry"
	pauseTask     virtualPauseKind = "task"
	pauseCallback virtualPauseKind = "callback"
)

type virtualExecution struct {
	execARN   string
	def       *asl.StateMachineDefinition
	input     string
	stateName string
	doc       any

	pause          virtualPauseKind
	attempts       []int
	pendingTimerID string
	pendingKind    string
	callbackToken  string
	timeoutTimerID string
	pendingDue     time.Time
	terminalErr    error
}

type virtualTokenState struct {
	token     string
	execARN   string
	stateName string
}

// ─── Guard / boundary helpers ────────────────────────────────────────────────

func (e *ExecutionEngine) virtualClient() virtualTimerClient {
	e.stateMu.Lock()
	defer e.stateMu.Unlock()
	return e.vt
}

func (e *ExecutionEngine) clientBoundary() *virtualtime.EffectBoundary {
	vt := e.virtualClient()
	if vt == nil {
		return nil
	}
	return vt.Boundary()
}

func (e *ExecutionEngine) currentBoundary() *virtualtime.EffectBoundary {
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

// mutate runs fn through the optional virtual-time guard. A nil guard preserves
// default wall-clock behavior; during a fenced slot it requires a tracked slot
// token and otherwise poisons the tracker (VirtualTimeIncomplete).
func (e *ExecutionEngine) mutate(ctx context.Context, name string, fn func() error) error {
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

// effect runs a guarded side effect (task/Lambda/external invocation).
func (e *ExecutionEngine) effect(ctx context.Context, name string, fn func() error) error {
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

func (e *ExecutionEngine) ensureGuard(ctx context.Context, name string) error {
	return e.mutate(ctx, name, func() error { return nil })
}

func (e *ExecutionEngine) withIdle(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if inTrackedSlotContext(ctx) {
		return fn(ctx)
	}
	b := e.currentBoundary()
	if b == nil {
		return fn(ctx)
	}
	return b.Idle(ctx, name, fn)
}

func (e *ExecutionEngine) withIdleOrGuard(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		if b := e.currentBoundary(); b != nil && !b.Fenced() {
			return b.Idle(ctx, name, fn)
		}
	}
	return fn(ctx)
}

func (e *ExecutionEngine) withIdleBoundary(ctx context.Context, reserve *virtualtime.EffectBoundary, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if inTrackedSlotContext(ctx) {
		return fn(ctx)
	}
	if reserve == nil {
		reserve = e.currentBoundary()
	}
	if reserve == nil {
		return fn(ctx)
	}
	return reserve.Idle(ctx, name, fn)
}

func inTrackedSlotContext(ctx context.Context) bool {
	_, ok := virtualtime.SlotTokenFromContext(ctx)
	return ok
}

func sfnFenceContextAllowed(ctx context.Context, b *virtualtime.EffectBoundary, op string) error {
	if b == nil || !b.Fenced() {
		return nil
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"stepfunctions: "+op+" rejected while virtual-time slot fence is active without a tracked slot context")
	}
	if virtualtime.WakeTokenFromContext(ctx) == "" && virtualtime.DrainTokenFromContext(ctx) == "" {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"stepfunctions: "+op+" rejected while virtual-time slot fence is active without a wake or drain token")
	}
	return nil
}

func sfnClientReady(vt virtualTimerClient) bool {
	if c, ok := vt.(*virtualtime.Client); ok {
		return c.Attached()
	}
	return true
}

// SetEffectBoundary attaches or clears the virtual-time guard for engine
// internal execution/timer state. A nil boundary preserves default behavior.
func (e *ExecutionEngine) SetEffectBoundary(boundary *virtualtime.EffectBoundary) {
	e.stateMu.Lock()
	e.guard = boundary
	e.stateMu.Unlock()
}

// SetPersistenceFlush installs the provider-owned durable snapshot flush hook.
// It is called by the provider when persistence wiring is attached.
func (e *ExecutionEngine) SetPersistenceFlush(fn func(context.Context) error) {
	_ = e.mutate(context.Background(), "stepfunctions.Engine.SetPersistenceFlush", func() error {
		e.stateMu.Lock()
		e.persistFlush = fn
		e.stateMu.Unlock()
		return nil
	})
}

// SetJitterSource installs a deterministic [0,1) jitter source used by virtual
// retry backoff (FULL jitter). It is ignored in default wall-clock mode, which
// keeps its historical math/rand behavior.
func (e *ExecutionEngine) SetJitterSource(fn func() float64) {
	e.stateMu.Lock()
	e.jitter = fn
	e.stateMu.Unlock()
}

// SetVirtualJitter is an alias for SetJitterSource used by integration wiring.
func (e *ExecutionEngine) SetVirtualJitter(fn func() float64) { e.SetJitterSource(fn) }

// IsVirtual reports whether the engine is attached to a virtual-time client.
func (e *ExecutionEngine) IsVirtual() bool { return e.virtualClient() != nil }

// EffectBoundary returns the configured/derived virtual-time guard boundary.
func (e *ExecutionEngine) EffectBoundary() *virtualtime.EffectBoundary { return e.currentBoundary() }

func (e *ExecutionEngine) isVirtualMode() bool { return e.virtualClient() != nil }

// ─── Timer identity / build / CRUD ───────────────────────────────────────────

func sfnTimerID(kind, execARN, stateName string, attempt int, due time.Time) string {
	encExec := base64.RawURLEncoding.EncodeToString([]byte(execARN))
	encState := base64.RawURLEncoding.EncodeToString([]byte(stateName))
	return fmt.Sprintf("%s%s/%s/%s/%d/%d", sfnTimerPrefix, kind, encExec, encState, attempt, due.UTC().UnixNano())
}

func parseSFNTimerID(id string) (kind, execARN, stateName string, attempt int, due time.Time, ok bool) {
	if !strings.HasPrefix(id, sfnTimerPrefix) {
		return "", "", "", 0, time.Time{}, false
	}
	rest := strings.TrimPrefix(id, sfnTimerPrefix)
	parts := strings.Split(rest, "/")
	if len(parts) != 5 {
		return "", "", "", 0, time.Time{}, false
	}
	kind = parts[0]
	switch kind {
	case sfnTimerKindWait, sfnTimerKindRetry, sfnTimerKindTaskTimeout,
		sfnTimerKindCallbackTimeout, sfnTimerKindExecutionTimeout:
	default:
		return "", "", "", 0, time.Time{}, false
	}
	execBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil || len(execBytes) == 0 {
		return "", "", "", 0, time.Time{}, false
	}
	stateBytes, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return "", "", "", 0, time.Time{}, false
	}
	att, err := strconv.Atoi(parts[3])
	if err != nil || att < 0 {
		return "", "", "", 0, time.Time{}, false
	}
	nanos, err := strconv.ParseInt(parts[4], 10, 64)
	if err != nil || nanos <= 0 {
		return "", "", "", 0, time.Time{}, false
	}
	return kind, string(execBytes), string(stateBytes), att, time.Unix(0, nanos).UTC(), true
}

func (e *ExecutionEngine) nextFreshTimerKey(ctx context.Context, timerID string) (string, error) {
	var gen uint64
	if err := e.mutate(ctx, "stepfunctions.Engine.virtualTimer.gen", func() error {
		e.timerGen++
		gen = e.timerGen
		return nil
	}); err != nil {
		return "", err
	}
	return fmt.Sprintf("%s/g%d", timerID, gen), nil
}

func (e *ExecutionEngine) buildVirtualTimerRequest(ctx context.Context, spec virtualTimerSpec) (virtualtime.TimerRegisterRequest, virtualTimerState, error) {
	due := spec.due.UTC()
	timerID := sfnTimerID(spec.kind, spec.execARN, spec.state, spec.attempt, due)
	payload, err := json.Marshal(virtualTimerPayload{
		ExecARN:  spec.execARN,
		State:    spec.state,
		Kind:     spec.kind,
		DueTime:  due,
		Attempt:  spec.attempt,
		Attempts: append([]int(nil), spec.attempts...),
		Token:    spec.token,
	})
	if err != nil {
		return virtualtime.TimerRegisterRequest{}, virtualTimerState{}, err
	}
	// Every registration uses a fresh generation idempotency key so canceled
	// timer views (for example after reset) are never reused.
	idem, err := e.nextFreshTimerKey(ctx, timerID)
	if err != nil {
		return virtualtime.TimerRegisterRequest{}, virtualTimerState{}, err
	}
	st := virtualTimerState{
		timerID:        timerID,
		idempotencyKey: idem,
		due:            due,
		execARN:        spec.execARN,
		stateName:      spec.state,
		kind:           spec.kind,
		attempt:        spec.attempt,
		attempts:       append([]int(nil), spec.attempts...),
		token:          spec.token,
	}
	req := virtualtime.TimerRegisterRequest{
		TimerID:        timerID,
		IdempotencyKey: idem,
		OwnerID:        VirtualTimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(due),
		Kind:           spec.kind,
		Payload:        payload,
	}
	return req, st, nil
}

func validateSFNTimerResponse(st virtualTimerState, resp *virtualtime.TimerRegisterResponse) (virtualTimerState, error) {
	if resp == nil {
		return st, errors.New("stepfunctions: virtual timer registration returned no response")
	}
	if resp.Timer.State != "" && resp.Timer.State != "pending" {
		return st, fmt.Errorf("stepfunctions: virtual timer %s registered in state %q", st.timerID, resp.Timer.State)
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

func (e *ExecutionEngine) recordVirtualTimer(ctx context.Context, st virtualTimerState) error {
	return e.mutate(ctx, "stepfunctions.Engine.virtualTimer.record", func() error {
		e.stateMu.Lock()
		defer e.stateMu.Unlock()
		if e.vtimers == nil {
			e.vtimers = make(map[string]virtualTimerState)
		}
		st.attempts = append([]int(nil), st.attempts...)
		e.vtimers[st.timerID] = st
		return nil
	})
}

func (e *ExecutionEngine) forgetVirtualTimerLocal(ctx context.Context, timerID string) error {
	if timerID == "" {
		return nil
	}
	return e.mutate(ctx, "stepfunctions.Engine.virtualTimer.forget", func() error {
		e.stateMu.Lock()
		delete(e.vtimers, timerID)
		e.stateMu.Unlock()
		return nil
	})
}

func (e *ExecutionEngine) timerByID(timerID string) (virtualTimerState, bool) {
	e.stateMu.Lock()
	defer e.stateMu.Unlock()
	st, ok := e.vtimers[timerID]
	if ok {
		st.attempts = append([]int(nil), st.attempts...)
	}
	return st, ok
}

func (e *ExecutionEngine) timersByExecution(execARN string) []virtualTimerState {
	e.stateMu.Lock()
	defer e.stateMu.Unlock()
	var out []virtualTimerState
	for _, st := range e.vtimers {
		if st.execARN == execARN {
			st.attempts = append([]int(nil), st.attempts...)
			out = append(out, st)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].due.Equal(out[j].due) {
			return out[i].due.Before(out[j].due)
		}
		return out[i].timerID < out[j].timerID
	})
	return out
}

func (e *ExecutionEngine) registerVirtualTimer(ctx context.Context, spec virtualTimerSpec) (virtualTimerState, error) {
	vt := e.virtualClient()
	if vt == nil {
		return virtualTimerState{}, errors.New("stepfunctions: virtual timer client is not configured")
	}
	if !sfnClientReady(vt) {
		return virtualTimerState{}, virtualtime.NewError(virtualtime.CodeUnavailable, "stepfunctions: virtual timer client is not attached")
	}
	if err := e.ensureGuard(ctx, "stepfunctions.Engine.registerVirtualTimer"); err != nil {
		return virtualTimerState{}, err
	}
	req, st, err := e.buildVirtualTimerRequest(ctx, spec)
	if err != nil {
		return virtualTimerState{}, err
	}
	resp, err := vt.RegisterTimer(ctx, req)
	if err != nil {
		return virtualTimerState{}, err
	}
	st, err = validateSFNTimerResponse(st, resp)
	if err != nil {
		return virtualTimerState{}, err
	}
	if err := e.recordVirtualTimer(ctx, st); err != nil {
		_, _ = vt.CancelTimer(ctx, st.timerID)
		return virtualTimerState{}, err
	}
	return st, nil
}

func cancelSFNTimerWithRetry(ctx context.Context, vt virtualTimerClient, timerID string, attempts int) (*virtualtime.TimerCancelResponse, error) {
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

func (e *ExecutionEngine) cancelAndForgetTimer(ctx context.Context, timerID string, attempts int) error {
	if timerID == "" {
		return nil
	}
	vt := e.virtualClient()
	if vt != nil {
		if _, err := cancelSFNTimerWithRetry(ctx, vt, timerID, attempts); err != nil {
			return err
		}
	}
	return e.forgetVirtualTimerLocal(ctx, timerID)
}

// ─── Attach / detach virtual timer client ────────────────────────────────────

// SetVirtualTimer attaches or clears the virtual-time client. Passing nil
// restores default wall-clock behavior. In virtual mode executions advance only
// through authority-dispatched wakes.
func (e *ExecutionEngine) SetVirtualTimer(client *virtualtime.Client) {
	if err := e.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("stepfunctions: configure virtual timer rejected", "err", err)
	}
}

// SetVirtualTimerContext is the context-aware attach/reattach API. During an
// active slot fence it returns a typed error without mutating engine state or
// poisoning the slot when ctx lacks a tracked slot/wake/drain context.
func (e *ExecutionEngine) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var vt virtualTimerClient
	if client != nil {
		vt = client
	}
	return e.setVirtualTimerClientContext(ctx, vt)
}

func (e *ExecutionEngine) setVirtualTimerClientContext(ctx context.Context, client virtualTimerClient) error {
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()
	if err := sfnFenceContextAllowed(ctx, e.currentBoundary(), "virtual timer attach"); err != nil {
		return err
	}
	if client != nil {
		if err := sfnFenceContextAllowed(ctx, client.Boundary(), "virtual timer attach"); err != nil {
			return err
		}
	}
	reserve := e.currentBoundary()
	if reserve == nil && client != nil {
		reserve = client.Boundary()
	}
	return e.withIdleBoundary(ctx, reserve, "stepfunctions.Engine.SetVirtualTimer", func(idleCtx context.Context) error {
		return e.setVirtualTimerClientTx(idleCtx, client)
	})
}

func (e *ExecutionEngine) setVirtualTimerClientTx(ctx context.Context, client virtualTimerClient) error {
	if err := e.ensureGuard(ctx, "stepfunctions.Engine.SetVirtualTimer"); err != nil {
		return err
	}
	e.stateMu.Lock()
	old := e.vt
	oldTimers := make(map[string]virtualTimerState, len(e.vtimers))
	for id, st := range e.vtimers {
		st.attempts = append([]int(nil), st.attempts...)
		oldTimers[id] = st
	}
	e.stateMu.Unlock()
	if old == client {
		if client == nil {
			return nil
		}
		return e.reconcileVirtualTimersTx(ctx)
	}

	// Detach to wall-clock mode: cancelling every tracked timer is
	// transactional, so a cancel failure leaves the old client/timers intact.
	if old != nil && client == nil {
		ids := sortedTimerIDs(oldTimers)
		var canceled []virtualTimerState
		for _, id := range ids {
			if _, err := cancelSFNTimerWithRetry(ctx, old, id, 2); err != nil {
				// Restore timers canceled before the failure.
				e.restoreCanceledTimers(ctx, old, canceled, oldTimers)
				return fmt.Errorf("stepfunctions: cancel virtual timer %s: %w", id, err)
			}
			canceled = append(canceled, oldTimers[id])
		}
		if err := e.mutate(ctx, "stepfunctions.Engine.SetVirtualTimer", func() error {
			e.stateMu.Lock()
			defer e.stateMu.Unlock()
			e.vt = nil
			e.vexecs = make(map[string]*virtualExecution)
			e.vtimers = make(map[string]virtualTimerState)
			e.vhandled = make(map[string]virtualtime.WakeResult)
			e.vhandledSeq = nil
			e.vtokens = make(map[string]*virtualTokenState)
			e.timerGen = 0
			return nil
		}); err != nil {
			e.restoreCanceledTimers(ctx, old, canceled, oldTimers)
			return err
		}
		return nil
	}

	// Switch between two virtual clients: reconcile against the replacement and
	// cancel old-owned timers transactionally, compensating on failure.
	if old != nil && client != nil {
		if !sfnClientReady(client) {
			return virtualtime.NewError(virtualtime.CodeUnavailable, "stepfunctions: replacement virtual timer client is not attached")
		}
		if err := e.mutate(ctx, "stepfunctions.Engine.SetVirtualTimer", func() error {
			e.stateMu.Lock()
			defer e.stateMu.Unlock()
			e.vt = client
			e.vexecs = make(map[string]*virtualExecution)
			e.vtimers = make(map[string]virtualTimerState)
			e.vhandled = make(map[string]virtualtime.WakeResult)
			e.vhandledSeq = nil
			e.vtokens = make(map[string]*virtualTokenState)
			e.timerGen = 0
			return nil
		}); err != nil {
			return err
		}
		if err := e.reconcileVirtualTimersTx(ctx); err != nil {
			// Revert to the old client; best-effort restore old timers.
			_ = e.mutate(ctx, "stepfunctions.Engine.SetVirtualTimer.rollback", func() error {
				e.stateMu.Lock()
				e.vt = old
				e.vtimers = oldTimers
				e.vexecs = make(map[string]*virtualExecution)
				return nil
			})
			return err
		}
		for _, id := range sortedTimerIDs(oldTimers) {
			if _, err := cancelSFNTimerWithRetry(ctx, old, id, 2); err != nil {
				return fmt.Errorf("stepfunctions: cancel old virtual timer %s: %w", id, err)
			}
		}
		return nil
	}

	// First virtual attach. Install the client first (virtual mode stays
	// fail-closed), then reconcile existing executions. A reconcile failure
	// leaves the client installed with no phantom local timer state so a later
	// ReconcileVirtualTimers can retry.
	if err := e.mutate(ctx, "stepfunctions.Engine.SetVirtualTimer", func() error {
		e.stateMu.Lock()
		defer e.stateMu.Unlock()
		if e.guard == nil && client != nil {
			if b := client.Boundary(); b != nil {
				e.guard = b
			}
		}
		e.vt = client
		e.vexecs = make(map[string]*virtualExecution)
		e.vtimers = make(map[string]virtualTimerState)
		e.vhandled = make(map[string]virtualtime.WakeResult)
		e.vhandledSeq = nil
		e.vtokens = make(map[string]*virtualTokenState)
		e.timerGen = 0
		return nil
	}); err != nil {
		return err
	}
	if client != nil {
		return e.reconcileVirtualTimersTx(ctx)
	}
	return nil
}

func sortedTimerIDs(m map[string]virtualTimerState) []string {
	ids := make([]string, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func (e *ExecutionEngine) restoreCanceledTimers(ctx context.Context, vt virtualTimerClient, canceled []virtualTimerState, old map[string]virtualTimerState) {
	for _, st := range canceled {
		if _, ok := old[st.timerID]; !ok {
			continue
		}
		spec := virtualTimerSpec{
			execARN:  st.execARN,
			state:    st.stateName,
			kind:     st.kind,
			due:      st.due,
			attempt:  st.attempt,
			attempts: st.attempts,
			token:    st.token,
			fresh:    true,
		}
		_, _ = e.registerVirtualTimer(ctx, spec)
	}
}

// ─── Reconcile ───────────────────────────────────────────────────────────────

// ReconcileVirtualTimers ensures every running execution has its required
// virtual timer registered and adopts pending owner timers after reconnect or
// restore. It is idempotent and runs as one guarded idle transaction.
func (e *ExecutionEngine) ReconcileVirtualTimers(ctx context.Context) error {
	if e.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()
	if inTrackedSlotContext(ctx) {
		return e.reconcileVirtualTimersTx(ctx)
	}
	if err := sfnFenceContextAllowed(ctx, e.currentBoundary(), "virtual timer reconcile"); err != nil {
		return err
	}
	return e.withIdle(ctx, "stepfunctions.Engine.ReconcileVirtualTimers", func(idleCtx context.Context) error {
		return e.reconcileVirtualTimersTx(idleCtx)
	})
}

func (e *ExecutionEngine) reconcileVirtualTimersTx(ctx context.Context) error {
	vt := e.virtualClient()
	if vt == nil {
		return nil
	}
	if err := e.ensureGuard(ctx, "stepfunctions.Engine.ReconcileVirtualTimers"); err != nil {
		return err
	}
	if !sfnClientReady(vt) {
		return nil
	}
	// Collect running executions from the durable store.
	var running []*sfnstore.Execution
	if e.store != nil {
		for _, sm := range e.store.ListStateMachines("") {
			for _, exec := range e.store.ListExecutions(sm.ARN, sfnstore.ExecutionStatusRunning) {
				if exec.Status == sfnstore.ExecutionStatusRunning {
					running = append(running, exec)
				}
			}
		}
	}
	sort.Slice(running, func(i, j int) bool { return running[i].ARN < running[j].ARN })

	e.stateMu.Lock()
	localIDs := make(map[string]bool, len(e.vtimers))
	for id := range e.vtimers {
		localIDs[id] = true
	}
	knownExecs := make(map[string]*virtualExecution, len(e.vexecs))
	for arn, ve := range e.vexecs {
		knownExecs[arn] = ve
	}
	e.stateMu.Unlock()

	pending := vt.PendingTimers()
	// Cancel orphaned pending timers owned by us whose execution is no longer
	// running (terminal/deleted), transactionally.
	runningSet := make(map[string]bool, len(running))
	for _, exec := range running {
		runningSet[exec.ARN] = true
	}
	var toCancel []virtualtime.Timer
	for _, pt := range pending {
		if pt.OwnerID != VirtualTimerOwnerID {
			continue
		}
		if pt.Kind != "" {
			switch pt.Kind {
			case sfnTimerKindWait, sfnTimerKindRetry, sfnTimerKindTaskTimeout,
				sfnTimerKindCallbackTimeout, sfnTimerKindExecutionTimeout:
			default:
				continue
			}
		}
		if pt.State != "" && pt.State != "pending" {
			continue
		}
		execARN := sfnPendingTimerExecARN(pt)
		if execARN == "" || !runningSet[execARN] {
			toCancel = append(toCancel, pt)
		}
	}
	sort.Slice(toCancel, func(i, j int) bool { return toCancel[i].TimerID < toCancel[j].TimerID })
	var canceledPending []virtualtime.Timer
	for _, pt := range toCancel {
		if _, err := cancelSFNTimerWithRetry(ctx, vt, pt.TimerID, 2); err != nil {
			// Restore canceled timers best-effort.
			e.restoreCanceledPendingTimers(ctx, vt, canceledPending)
			return fmt.Errorf("stepfunctions: reconcile cancel orphan timer %s: %w", pt.TimerID, err)
		}
		canceledPending = append(canceledPending, pt)
		_ = e.forgetVirtualTimerLocal(ctx, pt.TimerID)
	}

	for _, exec := range running {
		existing := knownExecs[exec.ARN]
		var ve *virtualExecution
		if existing != nil {
			cp := *existing
			cp.attempts = append([]int(nil), existing.attempts...)
			ve = &cp
		} else {
			recon, err := e.reconstructVirtualExecution(ctx, exec)
			if err != nil {
				e.restoreCanceledPendingTimers(ctx, vt, canceledPending)
				return err
			}
			if recon == nil {
				continue
			}
			ve = recon
		}
		beforeTimers := e.timersByExecution(exec.ARN)
		beforeIDs := make(map[string]bool, len(beforeTimers))
		for _, st := range beforeTimers {
			beforeIDs[st.timerID] = true
		}
		// Adopt an existing pending timer matching this execution/kind where
		// possible, then ensure the required timer(s) exist.
		if err := e.reconcileExecutionTimersTx(ctx, vt, ve, pending); err != nil {
			// Roll back newly registered timers and restore local continuation
			// state so a failed reconcile leaves no phantom timer/execution.
			for _, st := range e.timersByExecution(exec.ARN) {
				if beforeIDs[st.timerID] {
					continue
				}
				_, _ = cancelSFNTimerWithRetry(ctx, vt, st.timerID, 2)
				_ = e.forgetVirtualTimerLocal(ctx, st.timerID)
			}
			if existing != nil {
				_ = e.recordVirtualExecutionFields(ctx, existing)
			} else {
				_ = e.forgetVirtualExecution(ctx, exec.ARN)
			}
			e.restoreCanceledPendingTimers(ctx, vt, canceledPending)
			return err
		}
		if err := e.recordVirtualExecutionFields(ctx, ve); err != nil {
			e.restoreCanceledPendingTimers(ctx, vt, canceledPending)
			return err
		}
	}
	_ = localIDs
	return nil
}

func sfnPendingTimerExecARN(t virtualtime.Timer) string {
	if len(t.Payload) > 0 {
		var pl virtualTimerPayload
		if json.Unmarshal(t.Payload, &pl) == nil && pl.ExecARN != "" {
			return pl.ExecARN
		}
	}
	if _, execARN, _, _, _, ok := parseSFNTimerID(t.TimerID); ok {
		return execARN
	}
	return ""
}

func (e *ExecutionEngine) restoreCanceledPendingTimers(ctx context.Context, vt virtualTimerClient, canceled []virtualtime.Timer) {
	for _, pt := range canceled {
		var pl virtualTimerPayload
		_ = json.Unmarshal(pt.Payload, &pl)
		spec := virtualTimerSpec{
			execARN:  pl.ExecARN,
			state:    pl.State,
			kind:     pl.Kind,
			due:      pt.DueTime.Time.UTC(),
			attempt:  pl.Attempt,
			attempts: pl.Attempts,
			token:    pl.Token,
			fresh:    true,
		}
		if spec.kind == "" {
			kind, execARN, state, attempt, _, ok := parseSFNTimerID(pt.TimerID)
			if !ok {
				continue
			}
			spec.kind, spec.execARN, spec.state, spec.attempt = kind, execARN, state, attempt
		}
		_, _ = e.registerVirtualTimer(ctx, spec)
	}
}

func (e *ExecutionEngine) reconcileExecutionTimersTx(ctx context.Context, vt virtualTimerClient, ve *virtualExecution, pending []virtualtime.Timer) error {
	// Execution-level timeout timer (independent of paused state timer).
	if timeout := ve.def.TimeoutSeconds; timeout > 0 {
		if ve.timeoutTimerID != "" {
			if _, ok := e.timerByID(ve.timeoutTimerID); !ok {
				if cand, ok := findPendingSFNTimer(pending, ve.execARN, sfnTimerKindExecutionTimeout, "", 0, ""); ok {
					st, err := e.adoptPendingTimer(ctx, cand)
					if err != nil {
						return err
					}
					ve.timeoutTimerID = st.timerID
				} else {
					due, err := e.executionTimeoutDue(ctx, ve)
					if err != nil {
						return err
					}
					due = e.clampDueToNow(due)
					st, err := e.registerVirtualTimer(ctx, virtualTimerSpec{
						execARN: ve.execARN, kind: sfnTimerKindExecutionTimeout, due: due,
					})
					if err != nil {
						return err
					}
					ve.timeoutTimerID = st.timerID
				}
			}
		} else {
			if cand, ok := findPendingSFNTimer(pending, ve.execARN, sfnTimerKindExecutionTimeout, "", 0, ""); ok {
				st, err := e.adoptPendingTimer(ctx, cand)
				if err != nil {
					return err
				}
				ve.timeoutTimerID = st.timerID
			} else {
				due, err := e.executionTimeoutDue(ctx, ve)
				if err != nil {
					return err
				}
				due = e.clampDueToNow(due)
				st, err := e.registerVirtualTimer(ctx, virtualTimerSpec{
					execARN: ve.execARN, kind: sfnTimerKindExecutionTimeout, due: due,
				})
				if err != nil {
					return err
				}
				ve.timeoutTimerID = st.timerID
			}
		}
	}
	if ve.pause == pauseNone || ve.pause == pauseCallback && ve.pendingTimerID == "" {
		return nil
	}
	// Paused state timer.
	if ve.pendingTimerID != "" {
		if st, ok := e.timerByID(ve.pendingTimerID); ok && st.execARN == ve.execARN {
			if findPendingByID(pending, st.timerID) {
				return nil
			}
		}
	}
	if cand, ok := findPendingSFNTimer(pending, ve.execARN, ve.pendingKind, ve.stateName, maxAttemptCount(ve.attempts), ve.callbackToken); ok {
		st, err := e.adoptPendingTimer(ctx, cand)
		if err != nil {
			return err
		}
		ve.pendingTimerID = st.timerID
		ve.pendingKind = st.kind
		ve.callbackToken = st.token
		return e.recordVirtualExecutionFields(ctx, ve)
	}
	due, kind, stateName, attempt, attempts, token, err := e.desiredStateTimer(ve)
	if err != nil {
		return err
	}
	if kind == "" {
		return nil
	}
	if ve.timeoutTimerID != "" {
		if tst, ok := e.timerByID(ve.timeoutTimerID); ok && !tst.due.IsZero() && !due.Before(tst.due) {
			ve.pendingTimerID = ""
			ve.pendingKind = ""
			return e.recordVirtualExecutionFields(ctx, ve)
		}
	}
	due = e.clampDueToNow(due)
	st, err := e.registerVirtualTimer(ctx, virtualTimerSpec{
		execARN:  ve.execARN,
		state:    stateName,
		kind:     kind,
		due:      due,
		attempt:  attempt,
		attempts: attempts,
		token:    token,
	})
	if err != nil {
		return err
	}
	ve.pendingTimerID = st.timerID
	ve.pendingKind = st.kind
	ve.callbackToken = st.token
	return e.recordVirtualExecutionFields(ctx, ve)
}

func (e *ExecutionEngine) desiredStateTimer(ve *virtualExecution) (due time.Time, kind, stateName string, attempt int, attempts []int, token string, err error) {
	state, ok := ve.def.States[ve.stateName]
	if !ok {
		return time.Time{}, "", "", 0, nil, "", fmt.Errorf("stepfunctions: state %q not found while reconciling", ve.stateName)
	}
	now := clock.Now().UTC()
	switch ve.pause {
	case pauseWait:
		ws, ok := state.(*asl.WaitState)
		if !ok {
			return time.Time{}, "", "", 0, nil, "", fmt.Errorf("stepfunctions: state %q is not Wait", ve.stateName)
		}
		if !ve.pendingDue.IsZero() {
			return ve.pendingDue.UTC(), sfnTimerKindWait, ve.stateName, 0, nil, "", nil
		}
		due, err = waitDueTime(ws, ve.doc, now)
		if err != nil {
			return time.Time{}, "", "", 0, nil, "", err
		}
		return due, sfnTimerKindWait, ve.stateName, 0, nil, "", nil
	case pauseRetry:
		if !ve.pendingDue.IsZero() {
			due = ve.pendingDue.UTC()
		} else {
			due, err = e.retryDueTime(state, ve.attempts, now)
			if err != nil {
				return time.Time{}, "", "", 0, nil, "", err
			}
		}
		attempt := maxAttemptCount(ve.attempts)
		return due, sfnTimerKindRetry, ve.stateName, attempt, ve.attempts, "", nil
	case pauseTask:
		ts, ok := state.(*asl.TaskState)
		if !ok {
			return time.Time{}, "", "", 0, nil, "", nil
		}
		timeoutSec, err := effectiveTaskTimeout(ts, ve.doc)
		if err != nil {
			return time.Time{}, "", "", 0, nil, "", err
		}
		if timeoutSec <= 0 {
			return time.Time{}, "", "", 0, nil, "", nil
		}
		if !ve.pendingDue.IsZero() {
			due = ve.pendingDue.UTC()
		} else {
			due = now.Add(time.Duration(timeoutSec) * time.Second)
		}
		return due, sfnTimerKindTaskTimeout, ve.stateName, maxAttemptCount(ve.attempts), ve.attempts, "", nil
	case pauseCallback:
		ts, ok := state.(*asl.TaskState)
		if !ok {
			return time.Time{}, "", "", 0, nil, "", nil
		}
		timeoutSec, err := effectiveTaskTimeout(ts, ve.doc)
		if err != nil {
			return time.Time{}, "", "", 0, nil, "", err
		}
		if timeoutSec <= 0 {
			return time.Time{}, "", "", 0, nil, "", nil
		}
		if !ve.pendingDue.IsZero() {
			due = ve.pendingDue.UTC()
		} else {
			due = now.Add(time.Duration(timeoutSec) * time.Second)
		}
		return due, sfnTimerKindCallbackTimeout, ve.stateName, 0, ve.attempts, ve.callbackToken, nil
	}
	return time.Time{}, "", "", 0, nil, "", nil
}

func (e *ExecutionEngine) executionTimeoutDue(ctx context.Context, ve *virtualExecution) (time.Time, error) {
	if e.store == nil {
		return clock.Now().UTC().Add(time.Duration(ve.def.TimeoutSeconds) * time.Second), nil
	}
	exec, err := e.store.GetExecution(ve.execARN)
	if err != nil || exec.StartDate.IsZero() {
		return clock.Now().UTC().Add(time.Duration(ve.def.TimeoutSeconds) * time.Second), nil
	}
	return exec.StartDate.Add(time.Duration(ve.def.TimeoutSeconds) * time.Second).UTC(), nil
}

func (e *ExecutionEngine) clampDueToNow(due time.Time) time.Time {
	now := clock.Now().UTC()
	if due.Before(now) {
		return now
	}
	return due.UTC()
}

func findPendingByID(pending []virtualtime.Timer, id string) bool {
	for _, t := range pending {
		if t.TimerID == id && (t.State == "" || t.State == "pending") {
			return true
		}
	}
	return false
}

func findPendingSFNTimer(pending []virtualtime.Timer, execARN, kind, stateName string, attempt int, token string) (virtualtime.Timer, bool) {
	for _, t := range pending {
		if t.OwnerID != VirtualTimerOwnerID {
			continue
		}
		if t.State != "" && t.State != "pending" {
			continue
		}
		pl := virtualTimerPayload{}
		if len(t.Payload) > 0 {
			_ = json.Unmarshal(t.Payload, &pl)
		}
		if pl.ExecARN == "" {
			k, ex, st, att, _, ok := parseSFNTimerID(t.TimerID)
			if !ok {
				continue
			}
			if pl.Kind == "" {
				pl.Kind = k
			}
			if pl.ExecARN == "" {
				pl.ExecARN = ex
			}
			if pl.State == "" {
				pl.State = st
			}
			if pl.Attempt == 0 {
				pl.Attempt = att
			}
		}
		if pl.ExecARN != execARN || pl.Kind != kind {
			continue
		}
		if stateName != "" && pl.State != stateName {
			continue
		}
		if attempt > 0 && pl.Attempt != attempt {
			continue
		}
		if token != "" && pl.Token != "" && pl.Token != token {
			continue
		}
		return t, true
	}
	return virtualtime.Timer{}, false
}

func (e *ExecutionEngine) adoptPendingTimer(ctx context.Context, t virtualtime.Timer) (virtualTimerState, error) {
	pl := virtualTimerPayload{}
	if len(t.Payload) > 0 {
		_ = json.Unmarshal(t.Payload, &pl)
	}
	kind, execARN, state, attempt, due, ok := parseSFNTimerID(t.TimerID)
	if !ok {
		kind, execARN, state, attempt, due = pl.Kind, pl.ExecARN, pl.State, pl.Attempt, t.DueTime.Time.UTC()
	}
	if !t.DueTime.Time.IsZero() {
		due = t.DueTime.Time.UTC()
	}
	if pl.Kind != "" {
		kind = pl.Kind
	}
	if pl.ExecARN != "" {
		execARN = pl.ExecARN
	}
	if pl.State != "" {
		state = pl.State
	}
	if pl.Attempt != 0 {
		attempt = pl.Attempt
	}
	st := virtualTimerState{
		timerID:        t.TimerID,
		idempotencyKey: t.IdempotencyKey,
		due:            due,
		leaseToken:     t.LeaseToken,
		execARN:        execARN,
		stateName:      state,
		kind:           kind,
		attempt:        attempt,
		attempts:       append([]int(nil), pl.Attempts...),
		token:          pl.Token,
	}
	return st, e.recordVirtualTimer(ctx, st)
}

func (e *ExecutionEngine) recordVirtualExecutionFields(ctx context.Context, ve *virtualExecution) error {
	return e.mutate(ctx, "stepfunctions.Engine.virtualExecution.record", func() error {
		e.stateMu.Lock()
		if e.vexecs == nil {
			e.vexecs = make(map[string]*virtualExecution)
		}
		e.vexecs[ve.execARN] = ve
		e.stateMu.Unlock()
		return nil
	})
}

func (e *ExecutionEngine) storeVirtualExecution(ctx context.Context, ve *virtualExecution) error {
	return e.recordVirtualExecutionFields(ctx, ve)
}

func (e *ExecutionEngine) getVirtualExecution(execARN string) *virtualExecution {
	e.stateMu.Lock()
	defer e.stateMu.Unlock()
	return e.vexecs[execARN]
}
