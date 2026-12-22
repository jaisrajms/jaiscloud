package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"jaiscloud/internal/clock"
	workflowsstore "jaiscloud/internal/gcp/store/workflows"
	"jaiscloud/internal/virtualtime"
)

// VirtualExecutionStateLabel is the reserved execution label carrying the
// continuation journal of an ACTIVE virtual-mode workflow execution. The
// workflowexecutions service strips it from every returned execution.
const VirtualExecutionStateLabel = "jaiscloud.internal/virtual-execution"

// VirtualTimerOwnerID is the stable authority timer owner for Cloud Workflows.
const VirtualTimerOwnerID = "gcp-workflows"

const (
	wfTimerPrefix    = "gcp-workflows/"
	wfTimerKindSleep = "workflow-sleep"
	wfTimerKindRetry = "workflow-retry"
	wfMaxHandled     = 1024
)

var wfFreshKeySeq atomic.Uint64

func freshWFIdemKey(timerID string) string {
	return timerID + "/f" + strconv.FormatUint(wfFreshKeySeq.Add(1), 10)
}

type wfAttachTracker struct {
	mu     sync.Mutex
	timers []wfTimerState
}

type wfAttachTrackerKey struct{}

func wfAttachTrackerFrom(ctx context.Context) *wfAttachTracker {
	if ctx == nil {
		return nil
	}
	tr, _ := ctx.Value(wfAttachTrackerKey{}).(*wfAttachTracker)
	return tr
}

func trackWFAttachTimer(ctx context.Context, st wfTimerState) {
	tr := wfAttachTrackerFrom(ctx)
	if tr == nil {
		return
	}
	tr.mu.Lock()
	tr.timers = append(tr.timers, st)
	tr.mu.Unlock()
}

func (t *wfAttachTracker) list() []wfTimerState {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]wfTimerState(nil), t.timers...)
}

type virtualTimerClient interface {
	RegisterTimer(ctx context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error)
	CancelTimer(ctx context.Context, timerID string) (*virtualtime.TimerCancelResponse, error)
	Boundary() *virtualtime.EffectBoundary
	EffectiveLimits() virtualtime.Limits
}

type wfTimerClientPending interface {
	PendingTimers() []virtualtime.Timer
}

type vJournalEvent struct {
	Kind       string         `json:"kind"` // "wait", "http", "log"
	DurationNS int64          `json:"durationNs,omitempty"`
	Due        time.Time      `json:"due,omitempty"`
	SlotTime   time.Time      `json:"slotTime,omitempty"`
	Method     string         `json:"method,omitempty"`
	URL        string         `json:"url,omitempty"`
	Result     map[string]any `json:"result,omitempty"`
	Err        string         `json:"err,omitempty"`
	Text       string         `json:"text,omitempty"`
}

type virtualExecution struct {
	Key               string            `json:"key"`
	ProjectID         string            `json:"projectId,omitempty"`
	Location          string            `json:"location,omitempty"`
	WorkflowID        string            `json:"workflowId,omitempty"`
	ExecutionID       string            `json:"executionId"`
	Source            string            `json:"source"`
	ArgumentJSON      string            `json:"argumentJson,omitempty"`
	WC                WorkflowContext   `json:"wc"`
	RevisionID        string            `json:"revisionId,omitempty"`
	CallLogLevel      string            `json:"callLogLevel,omitempty"`
	Labels            map[string]string `json:"labels,omitempty"`
	StartTime         time.Time         `json:"startTime"`
	LogicalNow        time.Time         `json:"logicalNow"`
	Journal           []vJournalEvent   `json:"journal,omitempty"`
	NextWaitSeq       int               `json:"nextWaitSeq,omitempty"`
	PendingTimerID    string            `json:"pendingTimerId,omitempty"`
	PendingKind       string            `json:"pendingKind,omitempty"`
	PendingDurationNS int64             `json:"pendingDurationNs,omitempty"`
	PendingSeq        int               `json:"pendingSeq,omitempty"`
	PendingDue        time.Time         `json:"pendingDue,omitempty"`
	LastStep          string            `json:"lastStep,omitempty"`
	Persist           bool              `json:"persist,omitempty"`
	Canceled          bool              `json:"canceled,omitempty"`
}

func (ve *virtualExecution) clone() *virtualExecution {
	if ve == nil {
		return nil
	}
	cp := *ve
	cp.Journal = make([]vJournalEvent, len(ve.Journal))
	for i, ev := range ve.Journal {
		n := ev
		if ev.Result != nil {
			n.Result = cloneAnyMap(ev.Result)
		}
		cp.Journal[i] = n
	}
	if ve.Labels != nil {
		cp.Labels = make(map[string]string, len(ve.Labels))
		for k, v := range ve.Labels {
			cp.Labels[k] = v
		}
	}
	return &cp
}

func cloneAnyMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	b, _ := json.Marshal(m)
	var out map[string]any
	if json.Unmarshal(b, &out) != nil {
		out = make(map[string]any, len(m))
		for k, v := range m {
			out[k] = v
		}
	}
	return normalizeHTTPJournalValue(out).(map[string]any)
}

func normalizeHTTPJournalValue(v any) any {
	v = normalize(v)
	if m, ok := v.(map[string]any); ok {
		if code, ok := m["code"].(float64); ok {
			m["code"] = int64(code)
		}
		return m
	}
	return v
}

func (ve *virtualExecution) stateJSON() ([]byte, error) {
	return json.Marshal(ve)
}

func decodeVirtualExecution(raw []byte) (*virtualExecution, error) {
	var ve virtualExecution
	if err := json.Unmarshal(raw, &ve); err != nil {
		return nil, err
	}
	return &ve, nil
}

type wfTimerPayload struct {
	ExecKey     string          `json:"execKey"`
	ProjectID   string          `json:"projectId,omitempty"`
	Location    string          `json:"location,omitempty"`
	WorkflowID  string          `json:"workflowId,omitempty"`
	ExecutionID string          `json:"executionId"`
	Kind        string          `json:"kind"`
	Seq         int             `json:"seq"`
	DurationNS  int64           `json:"durationNs"`
	DueTime     time.Time       `json:"dueTime"`
	State       json.RawMessage `json:"state,omitempty"`
}

type wfTimerState struct {
	timerID        string
	idempotencyKey string
	due            time.Time
	leaseToken     string
	execKey        string
	kind           string
	seq            int
	durationNS     int64
	stateJSON      []byte
}

func sanitizeWFSegment(s string) string {
	if s == "" {
		return "default"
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
		return "default"
	}
	return out
}

func wfExecutionKey(project, location, workflowID, executionID string) string {
	return sanitizeWFSegment(project) + "/" + sanitizeWFSegment(location) + "/" + sanitizeWFSegment(workflowID) + "/" + sanitizeWFSegment(executionID)
}

func wfTimerKind(kind string) string {
	if kind == "retry" {
		return wfTimerKindRetry
	}
	return wfTimerKindSleep
}

func wfTimerIDFor(ve *virtualExecution, kind string, seq int, due time.Time) string {
	return wfTimerPrefix + wfTimerKind(kind) + "/" +
		sanitizeWFSegment(ve.ProjectID) + "/" +
		sanitizeWFSegment(ve.Location) + "/" +
		sanitizeWFSegment(ve.WorkflowID) + "/" +
		sanitizeWFSegment(ve.ExecutionID) + "/" +
		strconv.Itoa(seq) + "/" +
		strconv.FormatInt(due.UTC().UnixNano(), 10)
}

func (e *Engine) virtualClient() virtualTimerClient {
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	return e.vt
}

// IsVirtualMode reports whether the engine is driven by a virtual-time client.
func (e *Engine) IsVirtualMode() bool { return e.virtualClient() != nil }

func (e *Engine) currentBoundary() *virtualtime.EffectBoundary {
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	if e.guard != nil {
		return e.guard
	}
	if e.vt != nil {
		return e.vt.Boundary()
	}
	return nil
}

func (e *Engine) mutate(ctx context.Context, name string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if e.guard == nil {
		return fn()
	}
	return e.guard.Mutate(ctx, name, fn)
}

func (e *Engine) effect(ctx context.Context, name string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if e.guard == nil {
		return fn()
	}
	return e.guard.Effect(ctx, name, fn)
}

func (e *Engine) ensureGuard(ctx context.Context, name string) error {
	return e.mutate(ctx, name, func() error { return nil })
}

func (e *Engine) withIdleOrGuard(ctx context.Context, name string, fn func(context.Context) error) error {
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

func (e *Engine) fenceContextAllowed(ctx context.Context, b *virtualtime.EffectBoundary, op string) error {
	if b == nil || !b.Fenced() {
		return nil
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"workflows: "+op+" rejected while virtual-time slot fence is active without a tracked slot context")
	}
	if virtualtime.WakeTokenFromContext(ctx) == "" && virtualtime.DrainTokenFromContext(ctx) == "" {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"workflows: "+op+" rejected while virtual-time slot fence is active without a wake or drain token")
	}
	return nil
}

func (e *Engine) withIdleBoundary(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		return fn(ctx)
	}
	if b := e.currentBoundary(); b != nil {
		return b.Idle(ctx, name, fn)
	}
	return fn(ctx)
}

// SetExecutionStore wires the shared Cloud Workflows store used to persist
// ACTIVE virtual-mode executions and reconcile them after restore. It is wired
// automatically by workflowexecutions.NewService.
func (e *Engine) SetExecutionStore(store workflowsstore.Store) {
	_ = e.mutate(context.Background(), "workflows.Engine.SetExecutionStore", func() error {
		e.timerMu.Lock()
		e.execStore = store
		e.timerMu.Unlock()
		return nil
	})
}

func (e *Engine) executionStore() workflowsstore.Store {
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	return e.execStore
}

// SetEffectBoundary attaches or clears the virtual-time guard for engine
// execution/timer state. A nil boundary preserves default behavior.
func (e *Engine) SetEffectBoundary(boundary *virtualtime.EffectBoundary) {
	if err := e.mutate(context.Background(), "workflows.Engine.SetEffectBoundary", func() error {
		e.timerMu.Lock()
		e.guard = boundary
		e.timerMu.Unlock()
		return nil
	}); err != nil {
		return
	}
}

// SetVirtualTimer attaches or clears the virtual-time client. Passing nil
// restores default synchronous wall behavior.
func (e *Engine) SetVirtualTimer(client *virtualtime.Client) {
	if err := e.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("workflows: configure virtual timer rejected", "err", err)
	}
}

// SetVirtualTimerContext is the context-aware attach/reattach API.
func (e *Engine) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	var vt virtualTimerClient
	if client != nil {
		vt = client
	}
	return e.setVirtualTimerClientContext(ctx, vt)
}

func (e *Engine) setVirtualTimerClient(vt virtualTimerClient) {
	if err := e.setVirtualTimerClientContext(context.Background(), vt); err != nil {
		slog.Warn("workflows: configure virtual timer failed", "err", err)
	}
}

func (e *Engine) setVirtualTimerClientContext(ctx context.Context, client virtualTimerClient) error {
	if ctx == nil {
		ctx = context.Background()
	}
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()
	if err := e.fenceContextAllowed(ctx, e.currentBoundary(), "virtual timer attach"); err != nil {
		return err
	}
	if client != nil {
		if err := e.fenceContextAllowed(ctx, client.Boundary(), "virtual timer attach"); err != nil {
			return err
		}
	}
	reserve := e.currentBoundary()
	if reserve == nil && client != nil {
		reserve = client.Boundary()
	}
	run := func(idleCtx context.Context) error {
		return e.setVirtualTimerClientTx(idleCtx, client)
	}
	if reserve != nil {
		return reserve.Idle(ctx, "workflows.Engine.SetVirtualTimer", run)
	}
	return run(ctx)
}

type wfClientSnapshot struct {
	vt         virtualTimerClient
	guard      *virtualtime.EffectBoundary
	timers     map[string]wfTimerState
	execTimers map[string]string
	timerGen   map[string]uint64
	handled    map[string]virtualtime.WakeResult
	handledSeq []string
	retired    map[string]struct{}
	retiredSeq []string
	executions map[string]*virtualExecution
}

func (e *Engine) captureWFSnapshotLocked() wfClientSnapshot {
	return wfClientSnapshot{
		vt:         e.vt,
		guard:      e.guard,
		timers:     copyWFTimerMap(e.timers),
		execTimers: copyStringMap(e.execTimers),
		timerGen:   copyUint64Map(e.timerGen),
		handled:    copyHandledMap(e.handled),
		handledSeq: append([]string(nil), e.handledSeq...),
		retired:    copyStringSet(e.retired),
		retiredSeq: append([]string(nil), e.retiredSeq...),
		executions: copyVirtualExecMap(e.executions),
	}
}

func (e *Engine) installWFSnapshotTx(ctx context.Context, snap wfClientSnapshot, timersOverride map[string]wfTimerState) error {
	return e.mutate(ctx, "workflows.Engine.SetVirtualTimer.restore", func() error {
		e.timerMu.Lock()
		defer e.timerMu.Unlock()
		e.vt = snap.vt
		e.guard = snap.guard
		if timersOverride != nil {
			e.timers = timersOverride
		} else {
			e.timers = copyWFTimerMap(snap.timers)
		}
		e.execTimers = copyStringMap(snap.execTimers)
		e.timerGen = copyUint64Map(snap.timerGen)
		e.handled = copyHandledMap(snap.handled)
		e.handledSeq = append([]string(nil), snap.handledSeq...)
		e.retired = copyStringSet(snap.retired)
		e.retiredSeq = append([]string(nil), snap.retiredSeq...)
		e.executions = copyVirtualExecMap(snap.executions)
		return nil
	})
}

func (e *Engine) registerWFStateOnClient(ctx context.Context, client virtualTimerClient, st wfTimerState, fresh bool) (wfTimerState, error) {
	if client == nil {
		return wfTimerState{}, errors.New("workflows: virtual timer client is nil")
	}
	payload, err := json.Marshal(wfTimerPayload{
		ExecKey:    st.execKey,
		Kind:       st.kind,
		Seq:        st.seq,
		DurationNS: st.durationNS,
		DueTime:    st.due.UTC(),
		State:      json.RawMessage(st.stateJSON),
	})
	if err != nil {
		return wfTimerState{}, err
	}
	idem := st.idempotencyKey
	if fresh || idem == "" {
		idem = freshWFIdemKey(st.timerID)
	}
	resp, err := client.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
		TimerID:        st.timerID,
		IdempotencyKey: idem,
		OwnerID:        VirtualTimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(st.due.UTC()),
		Kind:           wfTimerKind(st.kind),
		Payload:        payload,
	})
	if err != nil {
		return wfTimerState{}, err
	}
	if resp == nil {
		return wfTimerState{}, errors.New("workflows: virtual timer registration returned no response")
	}
	if resp.Timer.State != "" && resp.Timer.State != "pending" {
		return wfTimerState{}, fmt.Errorf("workflows: virtual timer %s registered in state %q", st.timerID, resp.Timer.State)
	}
	st.idempotencyKey = idem
	if resp.LeaseToken != "" {
		st.leaseToken = resp.LeaseToken
	} else if resp.Timer.LeaseToken != "" {
		st.leaseToken = resp.Timer.LeaseToken
	}
	return st, nil
}

func (e *Engine) wfTimersForTransfer(ctx context.Context, client virtualTimerClient, local map[string]wfTimerState) []wfTimerState {
	byID := map[string]wfTimerState{}
	for id, st := range local {
		byID[id] = st
	}
	if pc, ok := client.(wfTimerClientPending); ok {
		for _, t := range pc.PendingTimers() {
			if t.OwnerID != VirtualTimerOwnerID {
				continue
			}
			if _, exists := byID[t.TimerID]; exists || e.isRetiredTimer(t.TimerID) {
				continue
			}
			if st, ok, err := parseWFTimerFromAuthority(t); err == nil && ok {
				byID[st.timerID] = st
			}
		}
	}
	ids := make([]string, 0, len(byID))
	for id := range byID {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	out := make([]wfTimerState, 0, len(ids))
	for _, id := range ids {
		out = append(out, byID[id])
	}
	return out
}

func cancelWFClientTimers(ctx context.Context, client virtualTimerClient, states []wfTimerState) ([]wfTimerState, error) {
	if client == nil {
		return nil, nil
	}
	var canceled []wfTimerState
	for _, st := range states {
		if _, err := client.CancelTimer(ctx, st.timerID); err != nil {
			return canceled, err
		}
		canceled = append(canceled, st)
	}
	return canceled, nil
}

func restoreWFCanceledTimers(ctx context.Context, client virtualTimerClient, canceled []wfTimerState, base map[string]wfTimerState) (map[string]wfTimerState, error) {
	out := copyWFTimerMap(base)
	if client == nil {
		return out, nil
	}
	var errs []error
	for _, st := range canceled {
		restored, err := (&Engine{}).registerWFStateOnClient(ctx, client, st, true)
		if err != nil {
			errs = append(errs, fmt.Errorf("restore timer %s: %w", st.timerID, err))
			continue
		}
		out[restored.timerID] = restored
	}
	return out, errors.Join(errs...)
}

func cancelWFTrackedTimers(ctx context.Context, client virtualTimerClient, states []wfTimerState) error {
	if client == nil || len(states) == 0 {
		return nil
	}
	var errs []error
	for _, st := range states {
		if _, err := client.CancelTimer(ctx, st.timerID); err != nil {
			errs = append(errs, fmt.Errorf("cancel timer %s: %w", st.timerID, err))
		}
	}
	return errors.Join(errs...)
}

func (e *Engine) recordWFTimerLocal(ctx context.Context, st wfTimerState) error {
	return e.mutate(ctx, "workflows.Engine.virtualTimers.record", func() error {
		e.timerMu.Lock()
		defer e.timerMu.Unlock()
		if e.timers == nil {
			e.timers = make(map[string]wfTimerState)
		}
		if e.execTimers == nil {
			e.execTimers = make(map[string]string)
		}
		e.timers[st.timerID] = st
		e.execTimers[st.execKey] = st.timerID
		return nil
	})
}

func (e *Engine) reconcileWFWithTrackerTx(ctx context.Context, client virtualTimerClient) error {
	tr := &wfAttachTracker{}
	tctx := context.WithValue(ctx, wfAttachTrackerKey{}, tr)
	if err := e.reconcileVirtualTimersTx(tctx); err != nil {
		return e.withCanceledTimersError(ctx, client, tr, err)
	}
	return nil
}

func (e *Engine) withCanceledTimersError(ctx context.Context, client virtualTimerClient, tr *wfAttachTracker, base error) error {
	cerr := cancelWFTrackedTimers(ctx, client, tr.list())
	if cerr != nil {
		return errors.Join(base, fmt.Errorf("workflows: rollback replacement timers: %w", cerr))
	}
	return base
}

func (e *Engine) setVirtualTimerClientTx(ctx context.Context, client virtualTimerClient) error {
	if err := e.ensureGuard(ctx, "workflows.Engine.SetVirtualTimer"); err != nil {
		return err
	}
	e.timerMu.Lock()
	snap := e.captureWFSnapshotLocked()
	old := snap.vt
	e.timerMu.Unlock()
	if old == client {
		if client == nil {
			return nil
		}
		if err := e.reconcileWFWithTrackerTx(ctx, client); err != nil {
			// Roll back local state added by the failed reconcile.
			if rerr := e.installWFSnapshotTx(ctx, snap, nil); rerr != nil {
				return errors.Join(err, rerr)
			}
			return err
		}
		return nil
	}
	if client != nil && e.guard == nil {
		if b := client.Boundary(); b != nil {
			if err := e.mutate(ctx, "workflows.Engine.SetVirtualTimer.guard", func() error {
				if e.guard == nil {
					e.guard = b
				}
				return nil
			}); err != nil {
				return err
			}
		}
	}
	// Detach: transactionally cancel all pending old-client timers; restore
	// already-canceled timers with fresh keys on failure.
	if client == nil {
		if old == nil {
			return nil
		}
		toCancel := e.wfTimersForTransfer(ctx, old, snap.timers)
		canceled, cerr := cancelWFClientTimers(ctx, old, toCancel)
		if cerr != nil {
			restored, rerr := restoreWFCanceledTimers(ctx, old, canceled, snap.timers)
			if rerr == nil {
				if ierr := e.installWFSnapshotTx(ctx, snap, restored); ierr != nil {
					rerr = ierr
				}
			}
			return errors.Join(cerr, rerr)
		}
		return e.mutate(ctx, "workflows.Engine.SetVirtualTimer.detach", func() error {
			e.timerMu.Lock()
			defer e.timerMu.Unlock()
			e.vt = nil
			e.guard = snap.guard
			e.timers = make(map[string]wfTimerState)
			e.execTimers = make(map[string]string)
			e.timerGen = copyUint64Map(snap.timerGen)
			e.handled = make(map[string]virtualtime.WakeResult)
			e.handledSeq = nil
			e.retired = make(map[string]struct{})
			e.retiredSeq = nil
			return nil
		})
	}
	// Attach or swap: register transfer timers on the replacement client first,
	// reconcile it, then cancel the old client's timers. Any failure cancels
	// newly registered timers and restores the old client/state.
	toTransfer := e.wfTimersForTransfer(ctx, old, snap.timers)
	newPending := map[string]virtualtime.Timer{}
	if pc, ok := client.(wfTimerClientPending); ok {
		for _, t := range pc.PendingTimers() {
			if t.OwnerID == VirtualTimerOwnerID {
				newPending[t.TimerID] = t
			}
		}
	}
	if err := e.mutate(ctx, "workflows.Engine.SetVirtualTimer.reset", func() error {
		e.timerMu.Lock()
		defer e.timerMu.Unlock()
		e.vt = client
		e.timers = make(map[string]wfTimerState)
		e.execTimers = make(map[string]string)
		e.timerGen = copyUint64Map(snap.timerGen)
		e.handled = copyHandledMap(snap.handled)
		e.handledSeq = append([]string(nil), snap.handledSeq...)
		e.retired = copyStringSet(snap.retired)
		e.retiredSeq = append([]string(nil), snap.retiredSeq...)
		e.executions = copyVirtualExecMap(snap.executions)
		return nil
	}); err != nil {
		return err
	}
	tr := &wfAttachTracker{}
	tctx := context.WithValue(ctx, wfAttachTrackerKey{}, tr)
	for _, st := range toTransfer {
		if pt, ok := newPending[st.timerID]; ok {
			if adopted, ok2, perr := parseWFTimerFromAuthority(pt); perr == nil && ok2 {
				if len(adopted.stateJSON) == 0 {
					adopted.stateJSON = st.stateJSON
				}
				if adopted.kind == "" {
					adopted.kind = st.kind
				}
				if adopted.execKey == "" {
					adopted.execKey = st.execKey
				}
				if err := e.recordWFTimerLocal(ctx, adopted); err != nil {
					cerr := cancelWFTrackedTimers(ctx, client, tr.list())
					rerr := e.installWFSnapshotTx(ctx, snap, nil)
					return errors.Join(err, cerr, rerr)
				}
				continue
			}
		}
		updated, err := e.registerWFStateOnClient(tctx, client, st, true)
		if err != nil {
			cerr := cancelWFTrackedTimers(ctx, client, tr.list())
			rerr := e.installWFSnapshotTx(ctx, snap, nil)
			return errors.Join(err, cerr, rerr)
		}
		if err := e.recordWFTimerLocal(ctx, updated); err != nil {
			// The fresh timer was recorded in tracker only after local record in
			// registerWFStateOnClient, so cancel it explicitly.
			_ = cancelWFTrackedTimers(ctx, client, []wfTimerState{updated})
			rerr := e.installWFSnapshotTx(ctx, snap, nil)
			return errors.Join(err, rerr)
		}
		tr.mu.Lock()
		tr.timers = append(tr.timers, updated)
		tr.mu.Unlock()
	}
	if err := e.reconcileVirtualTimersTx(tctx); err != nil {
		cerr := cancelWFTrackedTimers(ctx, client, tr.list())
		rerr := e.installWFSnapshotTx(ctx, snap, nil)
		return errors.Join(err, cerr, rerr)
	}
	if old != nil && len(toTransfer) > 0 {
		canceledOld, cerr := cancelWFClientTimers(ctx, old, toTransfer)
		if cerr != nil {
			cerrNew := cancelWFTrackedTimers(ctx, client, tr.list())
			restored, rerr := restoreWFCanceledTimers(ctx, old, canceledOld, snap.timers)
			if rerr == nil {
				if ierr := e.installWFSnapshotTx(ctx, snap, restored); ierr != nil {
					rerr = ierr
				}
			}
			return errors.Join(cerr, cerrNew, rerr)
		}
	}
	return nil
}

func copyWFTimerMap(in map[string]wfTimerState) map[string]wfTimerState {
	out := make(map[string]wfTimerState, len(in))
	for k, v := range in {
		v.stateJSON = append([]byte(nil), v.stateJSON...)
		out[k] = v
	}
	return out
}

func copyStringMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func copyUint64Map(in map[string]uint64) map[string]uint64 {
	out := make(map[string]uint64, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func copyHandledMap(in map[string]virtualtime.WakeResult) map[string]virtualtime.WakeResult {
	out := make(map[string]virtualtime.WakeResult, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func copyStringSet(in map[string]struct{}) map[string]struct{} {
	out := make(map[string]struct{}, len(in))
	for k := range in {
		out[k] = struct{}{}
	}
	return out
}

func copyVirtualExecMap(in map[string]*virtualExecution) map[string]*virtualExecution {
	out := make(map[string]*virtualExecution, len(in))
	for k, v := range in {
		out[k] = v.clone()
	}
	return out
}

// ReconcileVirtualTimers restores/reconciles active virtual-mode executions,
// adopting authority pending timers and re-registering missing timers. Overdue
// waits are applied at the committed instant before arming future timers.
func (e *Engine) ReconcileVirtualTimers(ctx context.Context) error {
	if e.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()
	run := func(rctx context.Context) error {
		e.timerMu.Lock()
		snap := e.captureWFSnapshotLocked()
		e.timerMu.Unlock()
		tr := &wfAttachTracker{}
		tctx := context.WithValue(rctx, wfAttachTrackerKey{}, tr)
		if err := e.reconcileVirtualTimersTx(tctx); err != nil {
			cerr := cancelWFTrackedTimers(rctx, e.virtualClient(), tr.list())
			rerr := e.installWFSnapshotTx(rctx, snap, nil)
			return errors.Join(err, cerr, rerr)
		}
		return nil
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		return run(ctx)
	}
	if err := e.fenceContextAllowed(ctx, e.currentBoundary(), "virtual timer reconcile"); err != nil {
		return err
	}
	return e.withIdleBoundary(ctx, "workflows.Engine.ReconcileVirtualTimers", func(idleCtx context.Context) error {
		return run(idleCtx)
	})
}

func (e *Engine) reconcileVirtualTimersTx(ctx context.Context) error {
	if err := e.ensureGuard(ctx, "workflows.Engine.reconcileVirtualTimers"); err != nil {
		return err
	}
	vt := e.virtualClient()
	if vt == nil {
		return nil
	}
	// Pending authority timers (if the client exposes its snapshot).
	pendingByID := map[string]virtualtime.Timer{}
	_, canList := vt.(wfTimerClientPending)
	if pc, ok := vt.(wfTimerClientPending); ok {
		for _, t := range pc.PendingTimers() {
			if t.OwnerID != VirtualTimerOwnerID {
				continue
			}
			pendingByID[t.TimerID] = t
		}
	}
	// Load active executions from local memory and the shared store.
	byKey := map[string]*virtualExecution{}
	e.timerMu.Lock()
	for k, ve := range e.executions {
		if ve != nil && ve.PendingTimerID != "" && !ve.Canceled {
			byKey[k] = ve.clone()
		}
	}
	e.timerMu.Unlock()
	for _, ref := range e.scanStoredActiveExecutions(ctx) {
		if _, exists := byKey[ref.ve.Key]; exists {
			continue
		}
		ref.ve.Persist = true
		byKey[ref.ve.Key] = ref.ve.clone()
		// Remember the stored identity project id even if the state omitted it.
		if byKey[ref.ve.Key].ProjectID == "" {
			byKey[ref.ve.Key].ProjectID = ref.projectID
		}
	}
	// Adopt pending timers whose execution state is not yet known.
	for _, t := range pendingByID {
		st, ok, err := parseWFTimerFromAuthority(t)
		if err != nil {
			return fmt.Errorf("workflows: decode pending timer %s: %w", t.TimerID, err)
		}
		if !ok {
			continue
		}
		if _, exists := byKey[st.execKey]; exists {
			continue
		}
		if len(st.stateJSON) == 0 {
			continue
		}
		ve, err := decodeVirtualExecution(st.stateJSON)
		if err != nil {
			return fmt.Errorf("workflows: decode pending execution state %s: %w", t.TimerID, err)
		}
		ve.Persist = e.executionStore() != nil
		byKey[ve.Key] = ve
	}
	keys := make([]string, 0, len(byKey))
	for k := range byKey {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	now := clock.Now().UTC()
	var errs []error
	for _, k := range keys {
		ve := byKey[k]
		if err := e.reconcileExecutionTx(ctx, ve, pendingByID, canList, now); err != nil {
			errs = append(errs, fmt.Errorf("workflows: reconcile %s: %w", k, err))
		}
	}
	return errors.Join(errs...)
}

func (e *Engine) reconcileExecutionTx(ctx context.Context, ve *virtualExecution, pendingByID map[string]virtualtime.Timer, canList bool, now time.Time) error {
	vt := e.virtualClient()
	if vt == nil || ve == nil || ve.PendingTimerID == "" {
		return nil
	}
	pendingAuth, hasPendingAuth := pendingByID[ve.PendingTimerID]
	due := ve.PendingDue
	if due.IsZero() {
		due = pendingAuth.DueTime.Time.UTC()
	}
	// Overdue wait: apply the elided wait at the committed instant and advance.
	if !due.IsZero() && !due.After(now) {
		return e.applyOverdueExecution(ctx, ve, hasPendingAuth, now)
	}
	// Future wait: adopt the authority timer if present, otherwise make sure a
	// timer exists for the persisted continuation.
	e.timerMu.Lock()
	_, localOK := e.timers[ve.PendingTimerID]
	e.timerMu.Unlock()
	if hasPendingAuth {
		if !localOK || true {
			st, _, err := parseWFTimerFromAuthority(pendingAuth)
			if err == nil && st.timerID != "" {
				if len(st.stateJSON) == 0 {
					if raw, merr := json.Marshal(ve); merr == nil {
						st.stateJSON = raw
					}
				}
				if err := e.recordAdoptedTimer(ctx, st); err != nil {
					return err
				}
				if err := e.recordActiveExecution(ctx, ve); err != nil {
					return err
				}
				return nil
			}
		}
	}
	if localOK && !canList {
		return nil
	}
	// Timer missing from authority: register it with a fresh idempotency key.
	if err := e.ensureActiveExecutionState(ctx, ve); err != nil {
		return err
	}
	if localOK {
		_ = e.mutate(ctx, "workflows.Engine.virtualTimers.freshGen", func() error {
			e.timerMu.Lock()
			defer e.timerMu.Unlock()
			if e.timerGen == nil {
				e.timerGen = make(map[string]uint64)
			}
			e.timerGen[ve.PendingTimerID]++
			return nil
		})
	}
	_, err := e.registerTimerForExecution(ctx, ve, ve.PendingKind, ve.PendingSeq, time.Duration(ve.PendingDurationNS), due, ve.PendingTimerID)
	if err != nil {
		return err
	}
	return nil
}

func (e *Engine) recordActiveExecution(ctx context.Context, ve *virtualExecution) error {
	return e.mutate(ctx, "workflows.Engine.virtualExecution.record", func() error {
		e.timerMu.Lock()
		defer e.timerMu.Unlock()
		if e.executions == nil {
			e.executions = make(map[string]*virtualExecution)
		}
		e.executions[ve.Key] = ve.clone()
		return nil
	})
}

func (e *Engine) recordAdoptedTimer(ctx context.Context, st wfTimerState) error {
	return e.mutate(ctx, "workflows.Engine.virtualTimers.adopt", func() error {
		e.timerMu.Lock()
		defer e.timerMu.Unlock()
		if e.timers == nil {
			e.timers = make(map[string]wfTimerState)
		}
		if e.execTimers == nil {
			e.execTimers = make(map[string]string)
		}
		if _, exists := e.timers[st.timerID]; !exists {
			e.timers[st.timerID] = st
		}
		e.execTimers[st.execKey] = st.timerID
		return nil
	})
}

func (e *Engine) ensureActiveExecutionState(ctx context.Context, ve *virtualExecution) error {
	return e.recordActiveExecution(ctx, ve)
}

func parseWFTimerFromAuthority(t virtualtime.Timer) (wfTimerState, bool, error) {
	if t.OwnerID != VirtualTimerOwnerID {
		return wfTimerState{}, false, nil
	}
	if t.Kind != wfTimerKindSleep && t.Kind != wfTimerKindRetry && t.Kind != "" {
		return wfTimerState{}, false, nil
	}
	var payload wfTimerPayload
	if len(t.Payload) > 0 {
		if err := json.Unmarshal(t.Payload, &payload); err != nil {
			return wfTimerState{}, false, err
		}
	}
	st := wfTimerState{
		timerID:        t.TimerID,
		idempotencyKey: t.IdempotencyKey,
		due:            t.DueTime.Time.UTC(),
		leaseToken:     t.LeaseToken,
		execKey:        payload.ExecKey,
		kind:           payload.Kind,
		seq:            payload.Seq,
		durationNS:     payload.DurationNS,
		stateJSON:      append([]byte(nil), payload.State...),
	}
	if st.execKey == "" && len(payload.State) > 0 {
		if ve, err := decodeVirtualExecution(payload.State); err == nil {
			st.execKey = ve.Key
		}
	}
	if st.execKey == "" {
		return wfTimerState{}, false, nil
	}
	return st, true, nil
}

type storedExecutionRef struct {
	projectID string
	ve        *virtualExecution
}

// scanStoredActiveExecutions reads ACTIVE executions carrying a virtual
// continuation label from the shared store. Both memory and Postgres stores
// implement the snapshot reader; stores without it simply contribute nothing
// (pending authority timers still reconcile from their payload state).
func (e *Engine) scanStoredActiveExecutions(ctx context.Context) []storedExecutionRef {
	store := e.executionStore()
	if store == nil {
		return nil
	}
	snapshotter, ok := any(store).(interface {
		Snapshot(context.Context, io.Writer) error
	})
	if !ok {
		return nil
	}
	var buf bytes.Buffer
	if err := snapshotter.Snapshot(ctx, &buf); err != nil {
		return nil
	}
	var top struct {
		Executions json.RawMessage `json:"executions"`
	}
	if err := json.Unmarshal(buf.Bytes(), &top); err != nil || len(top.Executions) == 0 {
		return nil
	}
	var refs []storedExecutionRef
	trimmed := bytes.TrimSpace(top.Executions)
	if len(trimmed) == 0 {
		return nil
	}
	switch trimmed[0] {
	case '[':
		var rows []struct {
			ProjectID string                   `json:"projectId"`
			Execution workflowsstore.Execution `json:"execution"`
		}
		if err := json.Unmarshal(trimmed, &rows); err != nil {
			return nil
		}
		for _, row := range rows {
			if ve := activeExecutionFromRecord(row.ProjectID, row.Execution); ve != nil {
				refs = append(refs, storedExecutionRef{projectID: row.ProjectID, ve: ve})
			}
		}
	case '{':
		var byWF map[string]map[string]workflowsstore.Execution
		if err := json.Unmarshal(trimmed, &byWF); err != nil {
			return nil
		}
		for wfKey, execs := range byWF {
			parts := strings.SplitN(wfKey, "/", 3)
			projectID := ""
			if len(parts) > 0 {
				projectID = parts[0]
			}
			for _, rec := range execs {
				if ve := activeExecutionFromRecord(projectID, rec); ve != nil {
					refs = append(refs, storedExecutionRef{projectID: projectID, ve: ve})
				}
			}
		}
	}
	sort.Slice(refs, func(i, j int) bool { return refs[i].ve.Key < refs[j].ve.Key })
	return refs
}

func activeExecutionFromRecord(projectID string, rec workflowsstore.Execution) *virtualExecution {
	if rec.State != "ACTIVE" || rec.Labels == nil {
		return nil
	}
	raw := rec.Labels[VirtualExecutionStateLabel]
	if raw == "" {
		return nil
	}
	ve, err := decodeVirtualExecution([]byte(raw))
	if err != nil {
		return nil
	}
	if ve.ProjectID == "" {
		ve.ProjectID = projectID
	}
	if ve.Location == "" {
		ve.Location = rec.Location
	}
	if ve.WorkflowID == "" {
		ve.WorkflowID = rec.WorkflowID
	}
	if ve.ExecutionID == "" {
		ve.ExecutionID = rec.ID
	}
	if ve.ArgumentJSON == "" {
		ve.ArgumentJSON = rec.Argument
	}
	if ve.StartTime.IsZero() {
		ve.StartTime = rec.StartTime
	}
	if ve.RevisionID == "" {
		ve.RevisionID = rec.WorkflowRevisionID
	}
	if ve.CallLogLevel == "" {
		ve.CallLogLevel = rec.CallLogLevel
	}
	if ve.Key == "" {
		ve.Key = wfExecutionKey(ve.ProjectID, ve.Location, ve.WorkflowID, ve.ExecutionID)
	}
	ve.Persist = true
	return ve
}

func (e *Engine) applyOverdueExecution(ctx context.Context, ve *virtualExecution, hasPendingAuth bool, now time.Time) error {
	vt := e.virtualClient()
	if vt == nil {
		return nil
	}
	// Snapshot old state/local timer for rollback.
	old := ve.clone()
	oldTimerID := ve.PendingTimerID
	e.timerMu.Lock()
	oldLocalTimer, hadLocal := e.timers[oldTimerID]
	e.timerMu.Unlock()
	if !hadLocal && oldTimerID != "" {
		stateBytes, _ := old.stateJSON()
		oldLocalTimer = wfTimerState{
			timerID:    oldTimerID,
			due:        old.PendingDue,
			execKey:    old.Key,
			kind:       old.PendingKind,
			seq:        old.PendingSeq,
			durationNS: old.PendingDurationNS,
			stateJSON:  stateBytes,
		}
	}

	// Cancel the stale authority occurrence first (if present) so it cannot
	// fire later; restore with a fresh key if the overdue advancement fails.
	if hasPendingAuth && oldTimerID != "" {
		if _, err := vt.CancelTimer(ctx, oldTimerID); err != nil {
			return fmt.Errorf("cancel overdue timer %s: %w", oldTimerID, err)
		}
	}
	work := old.clone()
	work.Journal = append(work.Journal, vJournalEvent{
		Kind:       "wait",
		DurationNS: work.PendingDurationNS,
		Due:        work.PendingDue,
		SlotTime:   now.UTC(),
	})
	if !work.StartTime.IsZero() {
		work.LogicalNow = work.StartTime.UTC()
	} else {
		work.LogicalNow = now.UTC()
	}
	work.PendingTimerID = ""
	work.PendingKind = ""
	work.PendingDurationNS = 0
	work.PendingSeq = 0
	work.PendingDue = time.Time{}
	run := &virtualRun{e: e, exec: work}
	runCtx := context.WithValue(ctx, virtualRunKey{}, run)
	res, runErr := runVirtualWorkflow(run, runCtx)
	rollback := func(base error) error {
		if run.newTimer != nil {
			e.rollbackRegisteredTimer(ctx, run.newTimer, oldTimerID)
		}
		if hasPendingAuth && oldTimerID != "" {
			if rerr := e.restoreWFListedTimer(ctx, oldLocalTimer, oldTimerID, old.PendingKind, old.PendingDue, true); rerr != nil {
				return errors.Join(base, fmt.Errorf("restore overdue timer %s: %w", oldTimerID, rerr))
			}
		}
		if rerr := e.recordActiveExecution(ctx, old); rerr != nil {
			return errors.Join(base, fmt.Errorf("restore overdue execution: %w", rerr))
		}
		return base
	}
	if runErr != nil {
		if errors.Is(runErr, errVirtualPause) {
			// New wait registered; persist and commit active state.
			if work.Persist && e.executionStore() != nil {
				existing := e.loadStoredExecution(ctx, work)
				rec := e.buildExecutionRecord(work, &res, existing, false, now)
				if err := e.updateStoredExecution(ctx, work.ProjectID, rec); err != nil {
					return rollback(err)
				}
			}
			if run.newTimer != nil {
				_ = run.newTimer
			}
			work.Persist = old.Persist
			if err := e.recordActiveExecution(ctx, work); err != nil {
				return rollback(err)
			}
			if err := e.mutate(ctx, "workflows.Engine.overdue.cleanupOldTimer", func() error {
				e.timerMu.Lock()
				defer e.timerMu.Unlock()
				if e.timers == nil {
					e.timers = make(map[string]wfTimerState)
				}
				if hadLocal {
					if _, ok := e.timers[oldTimerID]; ok {
						delete(e.timers, oldTimerID)
						markWFRetiredLocked(e, oldTimerID)
					}
				}
				return nil
			}); err != nil {
				return err
			}
			return nil
		}
		return rollback(runErr)
	}
	// Terminal execution.
	if work.Persist && e.executionStore() != nil {
		existing := e.loadStoredExecution(ctx, work)
		rec := e.buildExecutionRecord(work, &res, existing, true, now)
		if err := e.updateStoredExecution(ctx, work.ProjectID, rec); err != nil {
			return rollback(err)
		}
	}
	if err := e.mutate(ctx, "workflows.Engine.virtualExecution.completeOverdue", func() error {
		e.timerMu.Lock()
		defer e.timerMu.Unlock()
		delete(e.executions, work.Key)
		delete(e.timers, oldTimerID)
		markWFRetiredLocked(e, oldTimerID)
		if e.execTimers[work.Key] == oldTimerID {
			delete(e.execTimers, work.Key)
		}
		return nil
	}); err != nil {
		return rollback(err)
	}
	return nil
}

func (e *Engine) restoreWFListedTimer(ctx context.Context, old wfTimerState, timerID, kind string, due time.Time, hadLocal bool) error {
	vt := e.virtualClient()
	if vt == nil || timerID == "" {
		return nil
	}
	payload, err := json.Marshal(wfTimerPayload{
		ExecKey:    old.execKey,
		Kind:       kind,
		Seq:        old.seq,
		DurationNS: old.durationNS,
		DueTime:    due.UTC(),
		State:      json.RawMessage(old.stateJSON),
	})
	if err != nil {
		return err
	}
	idem := freshWFIdemKey(timerID)
	resp, err := vt.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
		TimerID:        timerID,
		IdempotencyKey: idem,
		OwnerID:        VirtualTimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(due.UTC()),
		Kind:           wfTimerKind(kind),
		Payload:        payload,
	})
	if err != nil {
		return err
	}
	lease := old.leaseToken
	if resp != nil {
		if resp.LeaseToken != "" {
			lease = resp.LeaseToken
		} else if resp.Timer.LeaseToken != "" {
			lease = resp.Timer.LeaseToken
		}
	}
	st := old
	st.timerID = timerID
	st.idempotencyKey = idem
	st.leaseToken = lease
	if hadLocal {
		return e.recordAdoptedTimer(ctx, st)
	}
	return nil
}

// --- execution start/run ---

type VirtualExecutionRequest struct {
	ProjectID       string
	Location        string
	WorkflowID      string
	ExecutionID     string
	Source          string
	Argument        any
	ArgumentJSON    string
	WorkflowContext WorkflowContext
	RevisionID      string
	CallLogLevel    string
	Labels          map[string]string
	StartTime       time.Time
}

var errVirtualPause = errors.New("workflows: virtual wait registered")

func isVirtualControlError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errVirtualPause) {
		return true
	}
	return virtualtime.ErrorCode(err) != ""
}

func virtualRunFromContext(ctx context.Context) *virtualRun {
	if ctx == nil {
		return nil
	}
	r, _ := ctx.Value(virtualRunKey{}).(*virtualRun)
	return r
}

type virtualRunKey struct{}

type virtualRun struct {
	e        *Engine
	exec     *virtualExecution
	cursor   int
	paused   bool
	newTimer *wfTimerState
	lastStep string
}

func (r *virtualRun) now() time.Time {
	if r.exec.LogicalNow.IsZero() {
		return r.exec.StartTime.UTC()
	}
	return r.exec.LogicalNow.UTC()
}

func (e *Engine) executeVirtualDirect(ctx context.Context, source string, argument any, wc WorkflowContext) Result {
	argJSON := ""
	if argument != nil {
		if b, err := json.Marshal(argument); err == nil {
			argJSON = string(b)
		}
	}
	req := VirtualExecutionRequest{
		Source:          source,
		Argument:        argument,
		ArgumentJSON:    argJSON,
		WorkflowContext: wc,
		RevisionID:      "",
		StartTime:       clock.Now().UTC(),
	}
	_, res, err := e.startVirtual(ctx, req, false)
	if err != nil {
		return Result{Err: err}
	}
	return res
}

// StartVirtualExecution creates/starts a virtual-mode execution using the
// shared workflows store (when wired by workflowexecutions.NewService). It
// returns the persisted Execution (ACTIVE when paused on a timer, terminal when
// the workflow settled synchronously). A *ValidationError is returned as error.
func (e *Engine) StartVirtualExecution(ctx context.Context, req VirtualExecutionRequest) (workflowsstore.Execution, error) {
	exec, res, err := e.startVirtual(ctx, req, true)
	if err != nil {
		return workflowsstore.Execution{}, err
	}
	if res.Err != nil {
		var ve *ValidationError
		if errors.As(res.Err, &ve) {
			return workflowsstore.Execution{}, ve
		}
	}
	return exec, nil
}

func (e *Engine) startVirtual(ctx context.Context, req VirtualExecutionRequest, persist bool) (workflowsstore.Execution, Result, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()

	if strings.TrimSpace(req.ExecutionID) == "" {
		var seq uint64
		if err := e.mutate(ctx, "workflows.Engine.nextExecSeq", func() error {
			e.timerMu.Lock()
			e.nextExecSeq++
			seq = e.nextExecSeq
			e.timerMu.Unlock()
			return nil
		}); err != nil {
			return workflowsstore.Execution{}, Result{}, err
		}
		req.ExecutionID = "exec-" + strconv.FormatUint(seq, 10)
	}
	if req.WorkflowContext.ExecutionID == "" {
		req.WorkflowContext.ExecutionID = req.ExecutionID
	}
	if req.ProjectID == "" {
		req.ProjectID = req.WorkflowContext.ProjectID
	}
	if req.Location == "" {
		req.Location = req.WorkflowContext.Location
	}
	if req.WorkflowID == "" {
		req.WorkflowID = req.WorkflowContext.WorkflowID
	}
	if req.StartTime.IsZero() {
		req.StartTime = clock.Now().UTC()
	}
	argJSON := req.ArgumentJSON
	if argJSON == "" && req.Argument != nil {
		if b, err := json.Marshal(req.Argument); err == nil {
			argJSON = string(b)
		}
	}
	ve := &virtualExecution{
		Key:          wfExecutionKey(req.ProjectID, req.Location, req.WorkflowID, req.ExecutionID),
		ProjectID:    req.ProjectID,
		Location:     req.Location,
		WorkflowID:   req.WorkflowID,
		ExecutionID:  req.ExecutionID,
		Source:       req.Source,
		ArgumentJSON: argJSON,
		WC:           req.WorkflowContext,
		RevisionID:   req.RevisionID,
		CallLogLevel: req.CallLogLevel,
		Labels:       cloneStringMap(req.Labels),
		StartTime:    req.StartTime.UTC(),
		LogicalNow:   req.StartTime.UTC(),
		NextWaitSeq:  1,
		Persist:      persist,
	}
	var (
		rec workflowsstore.Execution
		res Result
		err error
	)
	err = e.withIdleOrGuard(ctx, "workflows.Engine.StartVirtualExecution", func(runCtx context.Context) error {
		if err := e.ensureGuard(runCtx, "workflows.Engine.StartVirtualExecution"); err != nil {
			return err
		}
		run := &virtualRun{e: e, exec: ve}
		var runErr error
		res, runErr = runVirtualWorkflow(run, context.WithValue(runCtx, virtualRunKey{}, run))
		if runErr != nil {
			if errors.Is(runErr, errVirtualPause) {
				work := run.exec
				work.Persist = persist
				if persist && e.executionStore() != nil {
					existing := workflowsstore.Execution{}
					r := e.buildExecutionRecord(work, &res, existing, false, work.LogicalNow)
					if serr := e.createStoredExecution(runCtx, work.ProjectID, r); serr != nil {
						if run.newTimer != nil {
							e.compensateCancelTimer(runCtx, run.newTimer.timerID, "start-persist-failure")
						}
						return serr
					}
					rec = r
				} else {
					rec = e.buildExecutionRecord(work, &res, workflowsstore.Execution{}, false, work.LogicalNow)
				}
				if err := e.recordActiveExecution(runCtx, work); err != nil {
					if run.newTimer != nil {
						e.compensateCancelTimer(runCtx, run.newTimer.timerID, "start-record-failure")
					}
					return err
				}
				res.Paused = true
				res.TimerID = work.PendingTimerID
				res.ExecutionID = work.ExecutionID
				res.Step = work.LastStep
				_ = e.mutate(runCtx, "workflows.Engine.virtualResults.record", func() error {
					e.timerMu.Lock()
					defer e.timerMu.Unlock()
					recordWFVirtualResultLocked(e, work.ExecutionID, res)
					return nil
				})
				return nil
			}
			if run.newTimer != nil {
				e.compensateCancelTimer(runCtx, run.newTimer.timerID, "start-error")
			}
			return runErr
		}
		work := run.exec
		work.Persist = persist
		// A validation error is returned without persisting an execution.
		if res.Err != nil {
			var val *ValidationError
			if errors.As(res.Err, &val) {
				rec = workflowsstore.Execution{}
				res.ExecutionID = work.ExecutionID
				return nil
			}
		}
		at := work.LogicalNow
		if at.IsZero() {
			at = clock.Now().UTC()
		}
		rec = e.buildExecutionRecord(work, &res, workflowsstore.Execution{}, true, at)
		if persist && e.executionStore() != nil {
			if serr := e.createStoredExecution(runCtx, work.ProjectID, rec); serr != nil {
				return serr
			}
		}
		res.ExecutionID = work.ExecutionID
		var valErr *ValidationError
		if res.Err == nil || !errors.As(res.Err, &valErr) {
			_ = e.mutate(runCtx, "workflows.Engine.virtualResults.record", func() error {
				e.timerMu.Lock()
				defer e.timerMu.Unlock()
				recordWFVirtualResultLocked(e, work.ExecutionID, res)
				return nil
			})
		}
		return nil
	})
	if err != nil {
		return workflowsstore.Execution{}, Result{}, err
	}
	return rec, res, nil
}

func cloneStringMap(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func runVirtualWorkflow(r *virtualRun, ctx context.Context) (Result, error) {
	r.exec.LastStep = r.lastStep
	if r.exec.LogicalNow.IsZero() {
		r.exec.LogicalNow = r.exec.StartTime.UTC()
	}
	wf, err := parseWorkflow(r.exec.Source)
	if err != nil {
		return Result{Err: err}, nil
	}
	var arg any
	if strings.TrimSpace(r.exec.ArgumentJSON) != "" {
		if uerr := json.Unmarshal([]byte(r.exec.ArgumentJSON), &arg); uerr != nil {
			return Result{Err: &ValidationError{Message: "argument must be valid JSON"}}, nil
		}
	}
	vars, err := bindArgs(normalize(arg), wf.params)
	if err != nil {
		return Result{Err: err}, nil
	}
	env := r.e.env
	env.Builtins = r.exec.WC.builtins()
	exec := r.exec
	env.Now = func() time.Time { return exec.LogicalNow }
	last := r.lastStep
	runCtx := context.WithValue(ctx, virtualRunKey{}, r)
	c, err := r.e.runSteps(runCtx, wf.steps, vars, env, &last)
	r.exec.LastStep = last
	r.lastStep = last
	if err != nil {
		if isVirtualControlError(err) {
			return Result{Step: last, ExecutionID: r.exec.ExecutionID}, err
		}
		return Result{Step: last, Err: err, ExecutionID: r.exec.ExecutionID}, nil
	}
	if c.kind == "return" {
		return Result{Value: c.value, Step: last, ExecutionID: r.exec.ExecutionID}, nil
	}
	if c.kind == "break" || c.kind == "continue" {
		return Result{Step: last, Err: &Error{Message: "step \"" + last + "\": " + c.kind + " used outside a loop", Step: last}, ExecutionID: r.exec.ExecutionID}, nil
	}
	return Result{Value: nil, Step: last, ExecutionID: r.exec.ExecutionID}, nil
}

// sleepFor routes sleep/retry backoff through virtual wait timers when a
// virtual run is active and preserves the WithSleep seam in default mode.
func (e *Engine) sleepFor(ctx context.Context, kind string, d time.Duration) error {
	if r := virtualRunFromContext(ctx); r != nil {
		return virtualRunWait(r, ctx, kind, d)
	}
	return e.sleep(ctx, d)
}

func virtualRunWait(r *virtualRun, ctx context.Context, kind string, d time.Duration) error {
	if r.cursor < len(r.exec.Journal) {
		ev := r.exec.Journal[r.cursor]
		if ev.Kind != "wait" {
			return virtualtime.NewError(virtualtime.CodeIncomplete,
				fmt.Sprintf("workflows: virtual journal mismatch: expected wait, got %s", ev.Kind))
		}
		r.cursor++
		if !ev.SlotTime.IsZero() {
			r.exec.LogicalNow = ev.SlotTime.UTC()
		} else if !ev.Due.IsZero() {
			r.exec.LogicalNow = ev.Due.UTC()
		}
		return nil
	}
	if r.cursor > len(r.exec.Journal) {
		return virtualtime.NewError(virtualtime.CodeIncomplete, "workflows: virtual journal cursor overflow")
	}
	if d <= 0 {
		return nil
	}
	if r.exec.LogicalNow.IsZero() {
		r.exec.LogicalNow = clock.Now().UTC()
	}
	seq := r.exec.NextWaitSeq
	if seq <= 0 {
		seq = 1
	}
	r.exec.NextWaitSeq = seq + 1
	due := r.exec.LogicalNow.UTC().Add(d)
	timerID := wfTimerIDFor(r.exec, kind, seq, due)
	r.exec.PendingTimerID = timerID
	r.exec.PendingKind = kind
	r.exec.PendingDurationNS = int64(d)
	r.exec.PendingSeq = seq
	r.exec.PendingDue = due
	st, err := r.e.registerTimerForExecution(ctx, r.exec, kind, seq, d, due, timerID)
	if err != nil {
		// Undo pending wait fields in the local working copy.
		r.exec.PendingTimerID = ""
		r.exec.PendingKind = ""
		r.exec.PendingDurationNS = 0
		r.exec.PendingSeq = 0
		r.exec.PendingDue = time.Time{}
		r.exec.NextWaitSeq = seq
		return err
	}
	r.newTimer = &st
	r.paused = true
	return errVirtualPause
}

func virtualRunHTTP(r *virtualRun, ctx context.Context, fn string, args map[string]any) (map[string]any, error) {
	if r.cursor < len(r.exec.Journal) {
		ev := r.exec.Journal[r.cursor]
		if ev.Kind != "http" {
			return nil, virtualtime.NewError(virtualtime.CodeIncomplete,
				fmt.Sprintf("workflows: virtual journal mismatch: expected http, got %s", ev.Kind))
		}
		r.cursor++
		if ev.Err != "" {
			return nil, errors.New(ev.Err)
		}
		if ev.Result == nil {
			return map[string]any{}, nil
		}
		v := normalizeHTTPJournalValue(cloneAnyMap(ev.Result))
		if m, ok := v.(map[string]any); ok {
			return m, nil
		}
		return ev.Result, nil
	}
	if r.cursor > len(r.exec.Journal) {
		return nil, virtualtime.NewError(virtualtime.CodeIncomplete, "workflows: virtual journal cursor overflow")
	}
	var (
		res        map[string]any
		attemptErr error
	)
	err := r.e.runBoundedHTTPEffect(ctx, "workflows.http", func(effectCtx context.Context) error {
		res, attemptErr = r.e.doHTTPWall(effectCtx, fn, args)
		return nil
	})
	if err != nil {
		return nil, err
	}
	ev := vJournalEvent{
		Kind:   "http",
		Method: stringify(args["method"]),
		URL:    stringify(args["url"]),
		Result: cloneAnyMap(res),
	}
	if attemptErr != nil {
		ev.Err = attemptErr.Error()
	}
	r.exec.Journal = append(r.exec.Journal, ev)
	r.cursor++
	if attemptErr != nil {
		return nil, attemptErr
	}
	return res, nil
}

func (e *Engine) logFor(ctx context.Context, args map[string]any) {
	if r := virtualRunFromContext(ctx); r != nil {
		if r.cursor < len(r.exec.Journal) {
			if ev := r.exec.Journal[r.cursor]; ev.Kind == "log" {
				r.cursor++
			}
			return
		}
		if r.cursor > len(r.exec.Journal) {
			return
		}
		e.log(args)
		r.exec.Journal = append(r.exec.Journal, vJournalEvent{Kind: "log", Text: stringify(args["text"])})
		r.cursor++
		return
	}
	e.log(args)
}

// --- bounded external HTTP effect ---

func (e *Engine) virtualAckTimeout() time.Duration {
	defaultMS := (virtualtime.Limits{}).WithDefaults().AckTimeoutMS
	ms := defaultMS
	if vt := e.virtualClient(); vt != nil {
		if lim := vt.EffectiveLimits().WithDefaults(); lim.AckTimeoutMS > 0 {
			ms = lim.AckTimeoutMS
		}
	}
	if ms <= 0 {
		ms = 30000
	}
	return time.Duration(ms) * time.Millisecond
}

func wfAckDeliveryBound(ackTimeout time.Duration) time.Duration {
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

func boundedHTTPResult(deliveryCtx context.Context, name string, err error) error {
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || deliveryCtx.Err() != nil {
			return virtualtime.NewError(virtualtime.CodeIncomplete,
				fmt.Sprintf("workflows: http %s did not settle before deadline: %v", name, err))
		}
		return err
	}
	if ctxErr := deliveryCtx.Err(); ctxErr != nil {
		return virtualtime.NewError(virtualtime.CodeIncomplete,
			fmt.Sprintf("workflows: http %s did not settle before deadline: %v", name, ctxErr))
	}
	return nil
}

func (e *Engine) runBoundedHTTPEffect(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return nil
	}
	if err := e.ensureGuard(ctx, "workflows."+name); err != nil {
		return err
	}
	ack := e.virtualAckTimeout()
	bound := wfAckDeliveryBound(ack)
	if bound <= 0 {
		return fn(ctx)
	}
	deliveryCtx, cancelDelivery := context.WithTimeout(ctx, bound)
	defer cancelDelivery()
	var tracked *virtualtime.TrackedTask
	if b := e.currentBoundary(); b != nil {
		if tr := b.CurrentTracker(); tr != nil {
			tt, err := tr.Begin(ctx, virtualtime.TaskEffect, name)
			if err != nil {
				return virtualtime.NewError(virtualtime.CodeIncomplete,
					"workflows: track http effect: "+err.Error())
			}
			tracked = tt
		}
	}
	done := make(chan error, 1)
	go func() {
		var err error
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("workflows: http effect panic: %v", r)
			}
			if tracked != nil {
				tracked.End()
			}
			done <- err
		}()
		err = fn(deliveryCtx)
	}()
	select {
	case err := <-done:
		return boundedHTTPResult(deliveryCtx, name, err)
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
			return boundedHTTPResult(deliveryCtx, name, err)
		case <-graceCtx.Done():
			return virtualtime.NewError(virtualtime.CodeIncomplete,
				"workflows: http "+name+" did not settle before ack timeout")
		}
	}
}

// --- timer registration/local tracking ---

func (e *Engine) registerTimerForExecution(ctx context.Context, ve *virtualExecution, kind string, seq int, d time.Duration, due time.Time, timerID string) (wfTimerState, error) {
	vt := e.virtualClient()
	if vt == nil {
		return wfTimerState{}, errors.New("workflows: virtual timer client is not configured")
	}
	if err := e.ensureGuard(ctx, "workflows.Engine.registerTimer"); err != nil {
		return wfTimerState{}, err
	}
	stateBytes, err := ve.stateJSON()
	if err != nil {
		return wfTimerState{}, err
	}
	payload, err := json.Marshal(wfTimerPayload{
		ExecKey:     ve.Key,
		ProjectID:   ve.ProjectID,
		Location:    ve.Location,
		WorkflowID:  ve.WorkflowID,
		ExecutionID: ve.ExecutionID,
		Kind:        kind,
		Seq:         seq,
		DurationNS:  int64(d),
		DueTime:     due.UTC(),
		State:       stateBytes,
	})
	if err != nil {
		return wfTimerState{}, err
	}
	var idem string
	if wfAttachTrackerFrom(ctx) != nil {
		idem = freshWFIdemKey(timerID)
	} else {
		e.timerMu.Lock()
		var gen uint64
		if e.timerGen != nil {
			gen = e.timerGen[timerID]
		}
		e.timerMu.Unlock()
		idem = timerID + "/g" + strconv.FormatUint(gen, 10)
	}
	resp, err := vt.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
		TimerID:        timerID,
		IdempotencyKey: idem,
		OwnerID:        VirtualTimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(due.UTC()),
		Kind:           wfTimerKind(kind),
		Payload:        payload,
	})
	if err != nil {
		return wfTimerState{}, virtualtime.NewError(virtualtime.CodeIncomplete,
			"workflows: register virtual timer: "+err.Error())
	}
	if resp == nil {
		return wfTimerState{}, virtualtime.NewError(virtualtime.CodeIncomplete,
			"workflows: virtual timer registration returned no response")
	}
	if resp.Timer.State != "" && resp.Timer.State != "pending" {
		return wfTimerState{}, virtualtime.NewError(virtualtime.CodeIncomplete,
			fmt.Sprintf("workflows: virtual timer %s registered in state %q", timerID, resp.Timer.State))
	}
	lease := resp.LeaseToken
	if lease == "" {
		lease = resp.Timer.LeaseToken
	}
	st := wfTimerState{
		timerID:        timerID,
		idempotencyKey: idem,
		due:            due.UTC(),
		leaseToken:     lease,
		execKey:        ve.Key,
		kind:           kind,
		seq:            seq,
		durationNS:     int64(d),
		stateJSON:      stateBytes,
	}
	if err := e.mutate(ctx, "workflows.Engine.virtualTimers.record", func() error {
		e.timerMu.Lock()
		defer e.timerMu.Unlock()
		if e.timers == nil {
			e.timers = make(map[string]wfTimerState)
		}
		if e.execTimers == nil {
			e.execTimers = make(map[string]string)
		}
		e.timers[timerID] = st
		e.execTimers[ve.Key] = timerID
		return nil
	}); err != nil {
		e.compensateCancelTimer(ctx, timerID, "local-record-failure")
		return wfTimerState{}, err
	}
	trackWFAttachTimer(ctx, st)
	return st, nil
}

func (e *Engine) compensateCancelTimer(ctx context.Context, timerID, reason string) {
	vt := e.virtualClient()
	if vt == nil || timerID == "" {
		return
	}
	if _, err := vt.CancelTimer(ctx, timerID); err != nil {
		slog.Error("workflows: compensate virtual timer cancel failed",
			"reason", reason, "timer_id", timerID, "err", err)
	}
	_ = e.mutate(ctx, "workflows.Engine.virtualTimers.compensate", func() error {
		e.timerMu.Lock()
		defer e.timerMu.Unlock()
		if e.timerGen == nil {
			e.timerGen = make(map[string]uint64)
		}
		e.timerGen[timerID]++
		delete(e.timers, timerID)
		for k, id := range e.execTimers {
			if id == timerID {
				delete(e.execTimers, k)
			}
		}
		return nil
	})
}

func (e *Engine) rollbackRegisteredTimer(ctx context.Context, st *wfTimerState, previousID string) {
	if st == nil {
		return
	}
	e.compensateCancelTimer(ctx, st.timerID, "rollback")
	_ = e.mutate(ctx, "workflows.Engine.virtualTimers.rollbackTimer", func() error {
		e.timerMu.Lock()
		defer e.timerMu.Unlock()
		if previousID != "" {
			if _, ok := e.timers[previousID]; ok {
				e.execTimers[st.execKey] = previousID
				return nil
			}
		}
		if e.execTimers[st.execKey] == st.timerID {
			delete(e.execTimers, st.execKey)
		}
		return nil
	})
}

func markWFRetiredLocked(e *Engine, timerID string) {
	if timerID == "" {
		return
	}
	if e.retired == nil {
		e.retired = make(map[string]struct{})
	}
	if _, ok := e.retired[timerID]; ok {
		return
	}
	e.retired[timerID] = struct{}{}
	e.retiredSeq = append(e.retiredSeq, timerID)
	for len(e.retiredSeq) > wfMaxHandled {
		oldest := e.retiredSeq[0]
		e.retiredSeq = e.retiredSeq[1:]
		delete(e.retired, oldest)
	}
}

func (e *Engine) isRetiredTimer(timerID string) bool {
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	_, ok := e.retired[timerID]
	return ok
}

// --- wake handling ---

func wfWakeKey(wake virtualtime.WakeEvent) string {
	if wake.WakeID != "" {
		return wake.SlotID + "|" + wake.WakeID + "|" + wake.TimerID + "|" + wake.LeaseToken
	}
	return wake.SlotID + "|" + wake.TimerID + "|" + wake.LeaseToken + "|" + wake.DueTime.UTC().Format(time.RFC3339Nano)
}

func wfIncompleteWake(msg string) virtualtime.WakeResult {
	return virtualtime.WakeResult{
		Result: virtualtime.AckIncomplete,
		Error: &virtualtime.AckError{
			Code:    string(virtualtime.CodeIncomplete),
			Message: msg,
		},
	}
}

func (e *Engine) cachedHandledWake(key string) (virtualtime.WakeResult, bool) {
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	res, ok := e.handled[key]
	return res, ok
}

func (e *Engine) resolveWakeTimer(vt virtualTimerClient, timerID string) (wfTimerState, bool, error) {
	e.timerMu.Lock()
	st, ok := e.timers[timerID]
	e.timerMu.Unlock()
	if ok {
		return st, true, nil
	}
	if pc, ok := vt.(wfTimerClientPending); ok {
		for _, t := range pc.PendingTimers() {
			if t.TimerID != timerID {
				continue
			}
			parsed, ok, err := parseWFTimerFromAuthority(t)
			if err != nil {
				return wfTimerState{}, false, err
			}
			if ok {
				return parsed, true, nil
			}
		}
	}
	return wfTimerState{}, false, nil
}

func (e *Engine) loadExecutionForTimer(ctx context.Context, st wfTimerState) (*virtualExecution, bool, error) {
	e.timerMu.Lock()
	if ve, ok := e.executions[st.execKey]; ok {
		e.timerMu.Unlock()
		return ve.clone(), true, nil
	}
	e.timerMu.Unlock()
	if len(st.stateJSON) > 0 {
		if ve, err := decodeVirtualExecution(st.stateJSON); err == nil && ve != nil {
			return ve, true, nil
		}
	}
	// Fall back to the shared store using the execution key.
	parts := strings.SplitN(st.execKey, "/", 4)
	if len(parts) == 4 {
		store := e.executionStore()
		if store != nil {
			rec, err := store.GetExecution(ctx, parts[0], parts[1], parts[2], parts[3])
			if err == nil {
				ve := activeExecutionFromRecord(parts[0], rec)
				if ve == nil {
					return nil, false, nil
				}
				return ve, true, nil
			}
		}
	}
	return nil, false, nil
}

// HandleVirtualWake resumes a paused workflow execution at the slot time of an
// authority-dispatched timer wake. Duplicate/stale wakes are idempotent no-ops.
func (e *Engine) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()

	vt := e.virtualClient()
	if vt == nil {
		return wfIncompleteWake("workflows virtual timer client is not configured"), nil
	}
	if err := e.ensureGuard(ctx, "workflows.Engine.HandleVirtualWake"); err != nil {
		return wfIncompleteWake("workflows wake is not tracked: " + err.Error()), nil
	}
	key := wfWakeKey(wake)
	if rec, ok := e.cachedHandledWake(key); ok {
		return rec, nil
	}
	st, tracked, err := e.resolveWakeTimer(vt, wake.TimerID)
	if err != nil {
		return wfIncompleteWake("workflows: resolve timer: " + err.Error()), nil
	}
	if !tracked {
		if e.isRetiredTimer(wake.TimerID) {
			return e.staleWake(ctx, key, wake.TimerID), nil
		}
		return wfIncompleteWake("unknown workflows timer id " + wake.TimerID), nil
	}
	if wake.LeaseToken != "" && st.leaseToken != "" && wake.LeaseToken != st.leaseToken {
		return e.staleWake(ctx, key, wake.TimerID), nil
	}
	if !wake.DueTime.Time.IsZero() && !st.due.IsZero() && !wake.DueTime.Time.Equal(st.due) {
		return e.staleWake(ctx, key, wake.TimerID), nil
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
	if !st.due.IsZero() && slotTime.Before(st.due) {
		return e.staleWake(ctx, key, wake.TimerID), nil
	}
	ve, found, err := e.loadExecutionForTimer(ctx, st)
	if err != nil {
		return wfIncompleteWake("workflows: load execution: " + err.Error()), nil
	}
	if !found {
		return e.staleWake(ctx, key, wake.TimerID), nil
	}
	if ve.PendingTimerID == "" {
		return e.staleWake(ctx, key, wake.TimerID), nil
	}
	if ve.PendingTimerID != wake.TimerID {
		return e.staleWake(ctx, key, wake.TimerID), nil
	}
	if st.kind != "" && ve.PendingKind != "" && wfTimerKind(ve.PendingKind) != wfTimerKind(st.kind) {
		return e.staleWake(ctx, key, wake.TimerID), nil
	}

	work := ve.clone()
	work.Persist = ve.Persist
	completed := vJournalEvent{
		Kind:       "wait",
		DurationNS: work.PendingDurationNS,
		Due:        work.PendingDue,
		SlotTime:   slotTime,
	}
	work.Journal = append(work.Journal, completed)
	if !work.StartTime.IsZero() {
		work.LogicalNow = work.StartTime.UTC()
	} else {
		work.LogicalNow = slotTime
	}
	work.PendingTimerID = ""
	work.PendingKind = ""
	work.PendingDurationNS = 0
	work.PendingSeq = 0
	work.PendingDue = time.Time{}

	run := &virtualRun{e: e, exec: work}
	res, runErr := runVirtualWorkflow(run, context.WithValue(ctx, virtualRunKey{}, run))
	if runErr != nil {
		if errors.Is(runErr, errVirtualPause) {
			// Persist active continuation before committing local state.
			if work.Persist && e.executionStore() != nil {
				existing := e.loadStoredExecution(ctx, work)
				rec := e.buildExecutionRecord(work, &res, existing, false, slotTime)
				if err := e.updateStoredExecution(ctx, work.ProjectID, rec); err != nil {
					if run.newTimer != nil {
						e.rollbackRegisteredTimer(ctx, run.newTimer, wake.TimerID)
					}
					return wfIncompleteWake("workflows: persist active wake state: " + err.Error()), nil
				}
			}
			if err := e.recordActiveExecution(ctx, work); err != nil {
				if run.newTimer != nil {
					e.rollbackRegisteredTimer(ctx, run.newTimer, wake.TimerID)
				}
				return wfIncompleteWake("workflows: commit active wake state: " + err.Error()), nil
			}
			ack := virtualtime.WakeResult{Result: virtualtime.AckOK}
			if run.newTimer != nil {
				ack.CascadedTimerIDs = []string{run.newTimer.timerID}
			}
			if err := e.finishWakePause(ctx, key, wake.TimerID, ack); err != nil {
				return wfIncompleteWake("workflows: commit paused wake: " + err.Error()), nil
			}
			_ = e.mutate(ctx, "workflows.Engine.virtualResults.recordPaused", func() error {
				e.timerMu.Lock()
				defer e.timerMu.Unlock()
				res.Paused = true
				res.TimerID = work.PendingTimerID
				res.ExecutionID = work.ExecutionID
				recordWFVirtualResultLocked(e, work.ExecutionID, res)
				return nil
			})
			return ack, nil
		}
		if run.newTimer != nil {
			e.rollbackRegisteredTimer(ctx, run.newTimer, wake.TimerID)
		}
		return wfIncompleteWake("workflows: wake resume incomplete: " + runErr.Error()), nil
	}
	// Terminal execution.
	if work.Persist && e.executionStore() != nil {
		existing := e.loadStoredExecution(ctx, work)
		rec := e.buildExecutionRecord(work, &res, existing, true, slotTime)
		if err := e.updateStoredExecution(ctx, work.ProjectID, rec); err != nil {
			return wfIncompleteWake("workflows: persist terminal wake state: " + err.Error()), nil
		}
	}
	ack := virtualtime.WakeResult{Result: virtualtime.AckOK}
	if res.Err != nil {
		code := "WorkflowFailed"
		if we, ok := res.Err.(*Error); ok && we.Step != "" {
			code = "WorkflowFailed"
		}
		ack = virtualtime.WakeResult{
			Result: virtualtime.AckFailed,
			Error:  &virtualtime.AckError{Code: code, Message: res.Err.Error(), Retryable: false},
		}
	}
	if err := e.commitTerminalWake(ctx, key, wake.TimerID, work.Key, ack); err != nil {
		return wfIncompleteWake("workflows: commit terminal wake: " + err.Error()), nil
	}
	_ = e.mutate(ctx, "workflows.Engine.virtualResults.recordTerminal", func() error {
		e.timerMu.Lock()
		defer e.timerMu.Unlock()
		res.Paused = false
		res.TimerID = ""
		res.ExecutionID = work.ExecutionID
		recordWFVirtualResultLocked(e, work.ExecutionID, res)
		return nil
	})
	return ack, nil
}

func (e *Engine) staleWake(ctx context.Context, key, timerID string) virtualtime.WakeResult {
	res := virtualtime.WakeResult{Result: virtualtime.AckOK}
	if err := e.mutate(ctx, "workflows.Engine.virtualWakes.stale", func() error {
		e.timerMu.Lock()
		defer e.timerMu.Unlock()
		delete(e.timers, timerID)
		markWFRetiredLocked(e, timerID)
		recordWFHandledLocked(e, key, res)
		return nil
	}); err != nil {
		return wfIncompleteWake("workflows: record stale wake: " + err.Error())
	}
	return res
}

func recordWFHandledLocked(e *Engine, key string, res virtualtime.WakeResult) {
	if e.handled == nil {
		e.handled = make(map[string]virtualtime.WakeResult)
	}
	if _, ok := e.handled[key]; ok {
		return
	}
	e.handled[key] = res
	e.handledSeq = append(e.handledSeq, key)
	for len(e.handledSeq) > wfMaxHandled {
		oldest := e.handledSeq[0]
		e.handledSeq = e.handledSeq[1:]
		delete(e.handled, oldest)
	}
}

func (e *Engine) finishWakePause(ctx context.Context, key, firedTimerID string, res virtualtime.WakeResult) error {
	return e.mutate(ctx, "workflows.Engine.virtualWakes.finishPause", func() error {
		e.timerMu.Lock()
		defer e.timerMu.Unlock()
		delete(e.timers, firedTimerID)
		markWFRetiredLocked(e, firedTimerID)
		recordWFHandledLocked(e, key, res)
		return nil
	})
}

func (e *Engine) commitTerminalWake(ctx context.Context, key, firedTimerID, execKey string, res virtualtime.WakeResult) error {
	return e.mutate(ctx, "workflows.Engine.virtualWakes.terminal", func() error {
		e.timerMu.Lock()
		defer e.timerMu.Unlock()
		delete(e.timers, firedTimerID)
		markWFRetiredLocked(e, firedTimerID)
		if e.execTimers[execKey] == firedTimerID {
			delete(e.execTimers, execKey)
		}
		delete(e.executions, execKey)
		recordWFHandledLocked(e, key, res)
		return nil
	})
}

func recordWFVirtualResultLocked(e *Engine, executionID string, res Result) {
	if executionID == "" {
		return
	}
	if e.results == nil {
		e.results = make(map[string]Result)
	}
	if _, exists := e.results[executionID]; !exists {
		e.resultSeq = append(e.resultSeq, executionID)
		for len(e.resultSeq) > wfMaxHandled {
			oldest := e.resultSeq[0]
			e.resultSeq = e.resultSeq[1:]
			delete(e.results, oldest)
		}
	}
	e.results[executionID] = res
}

// VirtualExecutionResult returns the most recent result recorded for a direct
// in-memory virtual execution (persisted executions are read from the store).
func (e *Engine) VirtualExecutionResult(executionID string) (Result, bool) {
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	if e.results == nil {
		return Result{}, false
	}
	res, ok := e.results[executionID]
	return res, ok
}

// --- store persistence ---

func (e *Engine) loadStoredExecution(ctx context.Context, ve *virtualExecution) workflowsstore.Execution {
	store := e.executionStore()
	if store == nil {
		return workflowsstore.Execution{}
	}
	rec, err := store.GetExecution(ctx, ve.ProjectID, ve.Location, ve.WorkflowID, ve.ExecutionID)
	if err != nil {
		return workflowsstore.Execution{}
	}
	return rec
}

func (e *Engine) createStoredExecution(ctx context.Context, projectID string, rec workflowsstore.Execution) error {
	store := e.executionStore()
	if store == nil {
		return nil
	}
	return e.mutate(ctx, "workflows.Engine.virtualExecution.create", func() error {
		return store.CreateExecution(ctx, projectID, rec.Location, rec.WorkflowID, rec.ID, rec)
	})
}

func (e *Engine) updateStoredExecution(ctx context.Context, projectID string, rec workflowsstore.Execution) error {
	store := e.executionStore()
	if store == nil {
		return nil
	}
	return e.mutate(ctx, "workflows.Engine.virtualExecution.update", func() error {
		return store.UpdateExecution(ctx, projectID, rec.Location, rec.WorkflowID, rec.ID, rec)
	})
}

func (e *Engine) buildExecutionRecord(work *virtualExecution, res *Result, existing workflowsstore.Execution, terminal bool, at time.Time) workflowsstore.Execution {
	rec := existing
	if rec.ID == "" {
		rec = workflowsstore.Execution{
			ID:                 work.ExecutionID,
			WorkflowID:         work.WorkflowID,
			Location:           work.Location,
			Argument:           work.ArgumentJSON,
			StartTime:          work.StartTime,
			WorkflowRevisionID: work.RevisionID,
			CallLogLevel:       work.CallLogLevel,
		}
	}
	if rec.StartTime.IsZero() {
		rec.StartTime = work.StartTime
	}
	if rec.WorkflowRevisionID == "" {
		rec.WorkflowRevisionID = work.RevisionID
	}
	if rec.CallLogLevel == "" {
		rec.CallLogLevel = work.CallLogLevel
	}
	if work.ArgumentJSON != "" {
		rec.Argument = work.ArgumentJSON
	}
	rec.Labels = cloneStringMap(work.Labels)
	step := work.LastStep
	if res != nil && res.Step != "" {
		step = res.Step
	}
	if step != "" {
		rec.CurrentSteps = []workflowsstore.Step{{Routine: "main", Step: step}}
	} else {
		rec.CurrentSteps = nil
	}
	if terminal {
		if rec.Labels != nil {
			delete(rec.Labels, VirtualExecutionStateLabel)
			if len(rec.Labels) == 0 {
				rec.Labels = nil
			}
		}
		rec.EndTime = at.UTC()
		if !rec.StartTime.IsZero() {
			rec.Duration = durationJSON(rec.EndTime.Sub(rec.StartTime))
		}
		if work.Canceled {
			rec.State = "CANCELLED"
			rec.Error = &workflowsstore.ExecutionError{Payload: workflowErrorPayload(errors.New("execution cancelled"), step)}
		} else if res != nil && res.Err != nil {
			rec.State = "FAILED"
			rec.Error = &workflowsstore.ExecutionError{
				Payload: workflowErrorPayload(res.Err, step),
				Context: res.Err.Error(),
			}
		} else {
			rec.State = "SUCCEEDED"
			rec.Error = nil
			var val any
			if res != nil {
				val = res.Value
			}
			payload, _ := json.Marshal(val)
			rec.Result = string(payload)
		}
	} else {
		rec.State = "ACTIVE"
		rec.EndTime = time.Time{}
		rec.Duration = ""
		rec.Result = ""
		rec.Error = nil
		if rec.Labels == nil {
			rec.Labels = make(map[string]string)
		}
		if state, err := work.stateJSON(); err == nil {
			rec.Labels[VirtualExecutionStateLabel] = string(state)
		}
	}
	return rec
}

func durationJSON(d time.Duration) string {
	return strconv.FormatFloat(d.Seconds(), 'f', -1, 64) + "s"
}

func workflowErrorPayload(err error, step string) string {
	tags := []any{}
	if step != "" {
		tags = append(tags, step)
	}
	msg := ""
	if err != nil {
		msg = err.Error()
	}
	payload, _ := json.Marshal(map[string]any{"message": msg, "tags": tags})
	return string(payload)
}

// StripVirtualExecutionLabel removes the reserved continuation label from an
// execution before it is exposed on the API. Get/List/Create in the
// workflowexecutions service call this helper.
func StripVirtualExecutionLabel(e workflowsstore.Execution) workflowsstore.Execution {
	if e.Labels == nil {
		return e
	}
	if _, ok := e.Labels[VirtualExecutionStateLabel]; !ok {
		return e
	}
	labels := cloneStringMap(e.Labels)
	delete(labels, VirtualExecutionStateLabel)
	if len(labels) == 0 {
		e.Labels = nil
	} else {
		e.Labels = labels
	}
	return e
}

// --- cancellation ---

func (e *Engine) CancelVirtualExecution(ctx context.Context, project, location, workflowID, executionID string) (workflowsstore.Execution, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()
	var out workflowsstore.Execution
	err := e.withIdleOrGuard(ctx, "workflows.Engine.CancelVirtualExecution", func(idleCtx context.Context) error {
		if err := e.ensureGuard(idleCtx, "workflows.Engine.CancelVirtualExecution"); err != nil {
			return err
		}
		store := e.executionStore()
		if store == nil {
			return errors.New("workflows: execution store is not configured")
		}
		existing, err := store.GetExecution(idleCtx, project, location, workflowID, executionID)
		if err != nil {
			return err
		}
		if existing.State != "ACTIVE" {
			out = existing
			return nil
		}
		ve := activeExecutionFromRecord(project, existing)
		if ve == nil {
			key := wfExecutionKey(project, location, workflowID, executionID)
			e.timerMu.Lock()
			if local := e.executions[key]; local != nil {
				ve = local.clone()
			}
			e.timerMu.Unlock()
		}
		if ve != nil && ve.PendingTimerID != "" {
			vt := e.virtualClient()
			if vt != nil {
				if _, err := vt.CancelTimer(idleCtx, ve.PendingTimerID); err != nil {
					return err
				}
			}
		}
		now := clock.Now().UTC()
		oldKind := ""
		if ve != nil {
			oldKind = ve.PendingKind
		}
		var oldTimer *wfTimerState
		if ve != nil {
			e.timerMu.Lock()
			if st, ok := e.timers[ve.PendingTimerID]; ok {
				cp := st
				oldTimer = &cp
			}
			e.timerMu.Unlock()
		}
		ve.Canceled = true
		ve.PendingTimerID = ""
		ve.PendingKind = ""
		ve.PendingDurationNS = 0
		ve.PendingSeq = 0
		ve.PendingDue = time.Time{}
		ve.Persist = true
		rec := e.buildExecutionRecord(ve, nil, existing, true, now)
		if err := e.updateStoredExecution(idleCtx, project, rec); err != nil {
			if oldTimer != nil {
				if rerr := e.restoreCanceledTimer(idleCtx, *oldTimer, oldKind); rerr != nil {
					return errors.Join(err, fmt.Errorf("restore canceled timer: %w", rerr))
				}
			}
			return err
		}
		_ = e.mutate(idleCtx, "workflows.Engine.virtualExecution.cancel", func() error {
			e.timerMu.Lock()
			defer e.timerMu.Unlock()
			if ve.PendingTimerID != "" {
				delete(e.timers, ve.PendingTimerID)
			}
			if e.execTimers[ve.Key] != "" {
				delete(e.timers, e.execTimers[ve.Key])
				markWFRetiredLocked(e, e.execTimers[ve.Key])
				delete(e.execTimers, ve.Key)
			}
			delete(e.executions, ve.Key)
			return nil
		})
		out = StripVirtualExecutionLabel(rec)
		return nil
	})
	if err != nil {
		return workflowsstore.Execution{}, err
	}
	return out, nil
}

func (e *Engine) restoreCanceledTimer(ctx context.Context, old wfTimerState, kind string) error {
	vt := e.virtualClient()
	if vt == nil || old.timerID == "" {
		return nil
	}
	payload, err := json.Marshal(wfTimerPayload{
		ExecKey:    old.execKey,
		Kind:       kind,
		Seq:        old.seq,
		DurationNS: old.durationNS,
		DueTime:    old.due.UTC(),
		State:      json.RawMessage(old.stateJSON),
	})
	if err != nil {
		return err
	}
	idem := freshWFIdemKey(old.timerID)
	resp, err := vt.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
		TimerID:        old.timerID,
		IdempotencyKey: idem,
		OwnerID:        VirtualTimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(old.due.UTC()),
		Kind:           wfTimerKind(kind),
		Payload:        payload,
	})
	if err != nil {
		return err
	}
	if resp != nil && (resp.LeaseToken != "" || resp.Timer.LeaseToken != "") {
		if resp.LeaseToken != "" {
			old.leaseToken = resp.LeaseToken
		} else {
			old.leaseToken = resp.Timer.LeaseToken
		}
	}
	old.idempotencyKey = idem
	return e.recordAdoptedTimer(ctx, old)
}

// ResetVirtualState cancels every tracked/pending Cloud Workflows authority
// timer and clears all in-memory virtual execution/timer/handled/result state so
// recreated executions register fresh timers with no stale collisions.
// Cancellation failures restore already-canceled timers and return the error
// without clearing local state.
func (e *Engine) ResetVirtualState(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()
	if err := e.fenceContextAllowed(ctx, e.currentBoundary(), "virtual timer reset"); err != nil {
		return err
	}
	run := func(rctx context.Context) error {
		if err := e.ensureGuard(rctx, "workflows.Engine.ResetVirtualState"); err != nil {
			return err
		}
		e.timerMu.Lock()
		snap := e.captureWFSnapshotLocked()
		e.timerMu.Unlock()
		vt := snap.vt
		if vt != nil {
			toCancel := e.wfTimersForTransfer(rctx, vt, snap.timers)
			canceled, cerr := cancelWFClientTimers(rctx, vt, toCancel)
			if cerr != nil {
				restored, rerr := restoreWFCanceledTimers(rctx, vt, canceled, snap.timers)
				if ierr := e.installWFSnapshotTx(rctx, snap, restored); ierr != nil && rerr == nil {
					rerr = ierr
				}
				return errors.Join(cerr, rerr)
			}
		}
		return e.mutate(rctx, "workflows.Engine.ResetVirtualState.state", func() error {
			e.timerMu.Lock()
			defer e.timerMu.Unlock()
			if e.timerGen == nil {
				e.timerGen = make(map[string]uint64)
			}
			for k := range e.timerGen {
				e.timerGen[k]++
			}
			for id := range snap.timers {
				if e.timerGen[id] == 0 {
					e.timerGen[id] = 1
				}
			}
			e.timers = make(map[string]wfTimerState)
			e.execTimers = make(map[string]string)
			e.handled = make(map[string]virtualtime.WakeResult)
			e.handledSeq = nil
			e.retired = make(map[string]struct{})
			e.retiredSeq = nil
			e.executions = make(map[string]*virtualExecution)
			e.results = make(map[string]Result)
			e.resultSeq = nil
			e.nextExecSeq++
			return nil
		})
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		return run(ctx)
	}
	return e.withIdleBoundary(ctx, "workflows.Engine.ResetVirtualState", run)
}
