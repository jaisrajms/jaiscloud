package queue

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
	"sync/atomic"
	"time"

	sqsstore "jaiscloud/internal/aws/store/sqs"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/virtualtime"
)

const (
	queueMoveTimerOwnerID = "aws-sqs-move"
	queueMoveTimerKind    = "sqs-message-move"
	queueMoveTimerPrefix  = "aws-sqs-move/"
	queueMoveMaxHandled   = 1024
)

type queueVirtualTimerClient interface {
	RegisterTimer(ctx context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error)
	CancelTimer(ctx context.Context, timerID string) (*virtualtime.TimerCancelResponse, error)
	Boundary() *virtualtime.EffectBoundary
	PendingTimers() []virtualtime.Timer
}

type queueMoveTimerPayload struct {
	TaskHandle     string    `json:"taskHandle"`
	DueTime        time.Time `json:"dueTime"`
	SourceArn      string    `json:"sourceArn"`
	DestinationArn string    `json:"destinationArn,omitempty"`
	MaxPerSecond   int       `json:"maxNumberPerSecond"`
}

type queueMoveTimerState struct {
	timerID        string
	idempotencyKey string
	due            time.Time
	taskHandle     string
	leaseToken     string
	quarantined    bool
}

type queueMoveTimerSpec struct {
	taskHandle string
	due        time.Time
}

type storeVirtualTimerEngine interface {
	SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error
	SetEffectBoundary(boundary *virtualtime.EffectBoundary)
	ReconcileVirtualTimers(ctx context.Context) error
	HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error)
}

func queueMoveClientReady(vt queueVirtualTimerClient) bool {
	if c, ok := vt.(*virtualtime.Client); ok {
		return c.Attached()
	}
	return true
}

func queueMoveEncode(s string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(s))
}

func queueMoveDecode(s string) (string, bool) {
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return "", false
	}
	return string(b), true
}

func queueMoveTimerIDFor(handle string, due time.Time) string {
	return queueMoveTimerPrefix + queueMoveEncode(handle) + "/" + strconv.FormatInt(due.UTC().UnixNano(), 10)
}

func queueMoveParseTimerID(timerID string) (handle string, due time.Time, ok bool) {
	if !strings.HasPrefix(timerID, queueMoveTimerPrefix) {
		return "", time.Time{}, false
	}
	rest := strings.TrimPrefix(timerID, queueMoveTimerPrefix)
	parts := strings.Split(rest, "/")
	if len(parts) != 2 {
		return "", time.Time{}, false
	}
	handle, ok = queueMoveDecode(parts[0])
	if !ok || handle == "" {
		return "", time.Time{}, false
	}
	nanos, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil || nanos <= 0 {
		return "", time.Time{}, false
	}
	return handle, time.Unix(0, nanos).UTC(), true
}

func queueMoveInterval(maxPerSec int) time.Duration {
	if maxPerSec <= 0 {
		maxPerSec = 300
	}
	interval := time.Second / time.Duration(maxPerSec)
	if interval < time.Millisecond {
		interval = time.Millisecond
	}
	return interval
}

func queueMoveBuildRequest(task *messageMoveTask, due time.Time, gen uint64) (virtualtime.TimerRegisterRequest, queueMoveTimerState, error) {
	due = due.UTC()
	timerID := queueMoveTimerIDFor(task.taskHandle, due)
	payload, err := json.Marshal(queueMoveTimerPayload{
		TaskHandle:     task.taskHandle,
		DueTime:        due,
		SourceArn:      task.sourceArn,
		DestinationArn: task.destinationArn,
		MaxPerSecond:   task.maxNumberPerSecond,
	})
	if err != nil {
		return virtualtime.TimerRegisterRequest{}, queueMoveTimerState{}, err
	}
	idem := fmt.Sprintf("%s/g%d", timerID, gen)
	req := virtualtime.TimerRegisterRequest{
		TimerID:        timerID,
		IdempotencyKey: idem,
		OwnerID:        queueMoveTimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(due),
		Kind:           queueMoveTimerKind,
		Payload:        json.RawMessage(payload),
	}
	return req, queueMoveTimerState{
		timerID:        timerID,
		idempotencyKey: idem,
		due:            due,
		taskHandle:     task.taskHandle,
	}, nil
}

func queueMoveValidateRegister(st queueMoveTimerState, resp *virtualtime.TimerRegisterResponse) (queueMoveTimerState, error) {
	if resp == nil {
		return st, errors.New("sqs move: virtual timer registration returned no response")
	}
	if resp.Timer.State != "" && resp.Timer.State != "pending" {
		return st, fmt.Errorf("sqs move: virtual timer %s registered in state %q", st.timerID, resp.Timer.State)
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

func queueMoveFindPending(vt queueVirtualTimerClient, timerID string) (queueMoveTimerState, bool) {
	for _, t := range vt.PendingTimers() {
		if t.TimerID != timerID {
			continue
		}
		if t.OwnerID != "" && t.OwnerID != queueMoveTimerOwnerID {
			continue
		}
		if t.State != "" && t.State != "pending" {
			continue
		}
		handle, due, ok := queueMoveParseTimerID(t.TimerID)
		if !ok {
			continue
		}
		if !t.DueTime.Time.IsZero() {
			due = t.DueTime.Time.UTC()
		}
		return queueMoveTimerState{
			timerID:        t.TimerID,
			idempotencyKey: t.IdempotencyKey,
			due:            due,
			taskHandle:     handle,
			leaseToken:     t.LeaseToken,
		}, true
	}
	return queueMoveTimerState{}, false
}

func queueMoveRegisterState(ctx context.Context, vt queueVirtualTimerClient, task *messageMoveTask, due time.Time) (queueMoveTimerState, bool, error) {
	req, st, err := queueMoveBuildRequest(task, due, 0)
	if err != nil {
		return queueMoveTimerState{}, false, err
	}
	if pending, ok := queueMoveFindPending(vt, req.TimerID); ok {
		return pending, false, nil
	}
	req.IdempotencyKey = queueMoveFreshRegistrationIdempotencyKey(req.TimerID, req.IdempotencyKey)
	st.idempotencyKey = req.IdempotencyKey
	resp, err := vt.RegisterTimer(ctx, req)
	if err != nil {
		return queueMoveTimerState{}, false, err
	}
	st, err = queueMoveValidateRegister(st, resp)
	if err != nil {
		return queueMoveTimerState{}, false, err
	}
	return st, true, nil
}

var (
	queueMoveRollbackKeyGen     atomic.Uint64
	queueMoveRegistrationKeyGen atomic.Uint64
)

func queueMoveFreshRegistrationIdempotencyKey(timerID, oldKey string) string {
	base := timerID
	if base == "" {
		base = oldKey
	}
	return fmt.Sprintf("%s/reg/%d", base, queueMoveRegistrationKeyGen.Add(1))
}

func queueMoveFreshRollbackIdempotencyKey(timerID, oldKey string) string {
	base := timerID
	if base == "" {
		base = oldKey
	}
	return fmt.Sprintf("%s/rollback/%d", base, queueMoveRollbackKeyGen.Add(1))
}

func queueMoveRegisterExisting(ctx context.Context, vt queueVirtualTimerClient, task *messageMoveTask, st queueMoveTimerState) (queueMoveTimerState, error) {
	req, built, err := queueMoveBuildRequest(task, st.due, 0)
	if err != nil {
		return queueMoveTimerState{}, err
	}
	if st.timerID != "" {
		req.TimerID = st.timerID
		built.timerID = st.timerID
	}
	req.IdempotencyKey = queueMoveFreshRollbackIdempotencyKey(req.TimerID, st.idempotencyKey)
	built.idempotencyKey = req.IdempotencyKey
	resp, err := vt.RegisterTimer(ctx, req)
	if err != nil {
		return queueMoveTimerState{}, err
	}
	restored, err := queueMoveValidateRegister(built, resp)
	if err != nil {
		return queueMoveTimerState{}, err
	}
	restored.quarantined = st.quarantined
	return restored, nil
}

func queueMoveWakeKey(wake virtualtime.WakeEvent) string {
	if wake.TimerID != "" {
		return wake.TimerID + "|" + wake.LeaseToken + "|" + wake.DueTime.UTC().Format(time.RFC3339Nano)
	}
	if wake.WakeID != "" {
		return wake.SlotID + "|" + wake.WakeID + "|" + wake.LeaseToken
	}
	return ""
}

func queueMoveWakeIncomplete(message string) virtualtime.WakeResult {
	return virtualtime.WakeResult{
		Result: virtualtime.AckIncomplete,
		Error: &virtualtime.AckError{
			Code:    string(virtualtime.CodeIncomplete),
			Message: message,
		},
	}
}

func queueMoveDeliveryBound(ackTimeout time.Duration) time.Duration {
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

// virtualAckTimeout returns the authority-negotiated AckTimeout, falling back
// to the protocol default (30s).
func (p *QueueProvider) virtualAckTimeout() time.Duration {
	defaultMS := (virtualtime.Limits{}).WithDefaults().AckTimeoutMS
	ms := defaultMS
	if vt := p.virtualClient(); vt != nil {
		if lp, ok := vt.(interface{ EffectiveLimits() virtualtime.Limits }); ok {
			if lim := lp.EffectiveLimits().WithDefaults(); lim.AckTimeoutMS > 0 {
				ms = lim.AckTimeoutMS
			}
		}
	}
	if ms <= 0 {
		ms = 30000
	}
	return time.Duration(ms) * time.Millisecond
}

// runBoundedMoveEffect bounds store work performed inside a virtual wake below
// the authority AckTimeout. The call runs as a tracked effect so a slow or
// non-cancellable store leaves a pending task (forcing incomplete/quiescence
// failure) instead of blocking the wake or creating untracked async work.
func (p *QueueProvider) runBoundedMoveEffect(ctx context.Context, name string, fn func(context.Context) error) error {
	if fn == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	bound := queueMoveDeliveryBound(p.virtualAckTimeout())
	if bound <= 0 {
		return fn(ctx)
	}
	deliveryCtx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()

	var tracked *virtualtime.TrackedTask
	if b := p.currentBoundary(); b != nil {
		if tr := b.CurrentTracker(); tr != nil {
			tt, err := tr.Begin(ctx, virtualtime.TaskEffect, name)
			if err != nil {
				return virtualtime.NewError(virtualtime.CodeIncomplete, "sqs move: track effect: "+err.Error())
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
		if deliveryCtx.Err() != nil {
			msg := "sqs move: effect did not settle before deadline"
			if err != nil {
				msg += ": " + err.Error()
			}
			return virtualtime.NewError(virtualtime.CodeIncomplete, msg)
		}
		return err
	case <-deliveryCtx.Done():
		grace := (p.virtualAckTimeout() - bound) / 2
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
			if err != nil {
				return virtualtime.NewError(virtualtime.CodeIncomplete, "sqs move: effect did not settle: "+err.Error())
			}
			return virtualtime.NewError(virtualtime.CodeIncomplete, "sqs move: effect did not settle before ack timeout")
		case <-graceCtx.Done():
			return virtualtime.NewError(virtualtime.CodeIncomplete, "sqs move: effect did not settle before ack timeout")
		}
	}
}

// ─── guarded provider helpers ────────────────────────────────────────────────

func (p *QueueProvider) withMutationTx(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	b := p.currentBoundary()
	if b == nil {
		return fn(ctx)
	}
	if b.Fenced() {
		if err := p.ensureGuard(ctx, name+".preflight"); err != nil {
			return err
		}
		return fn(ctx)
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		if err := p.ensureGuard(ctx, name+".preflight"); err != nil {
			return err
		}
		return fn(ctx)
	}
	return b.Idle(ctx, name, func(idleCtx context.Context) error {
		if err := p.ensureGuard(idleCtx, name+".preflight"); err != nil {
			return err
		}
		return fn(idleCtx)
	})
}

func (p *QueueProvider) withHandlerTx(ctx context.Context, name string, fn func(context.Context) (*model.ProviderResponse, error)) (*model.ProviderResponse, error) {
	var resp *model.ProviderResponse
	var ferr error
	txErr := p.withMutationTx(ctx, name, func(txCtx context.Context) error {
		resp, ferr = fn(txCtx)
		return ferr
	})
	if ferr != nil {
		return resp, ferr
	}
	if txErr != nil {
		return resp, txErr
	}
	return resp, nil
}

func (p *QueueProvider) guardMutation(ctx context.Context, name string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if p.guard == nil {
		return fn()
	}
	return p.guard.Mutate(ctx, name, fn)
}

func (p *QueueProvider) guardEffect(ctx context.Context, name string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if p.guard == nil {
		return fn()
	}
	return p.guard.Effect(ctx, name, fn)
}

func (p *QueueProvider) currentBoundary() *virtualtime.EffectBoundary {
	if p.guard != nil {
		return p.guard
	}
	p.vtMu.Lock()
	vt := p.vt
	p.vtMu.Unlock()
	if vt != nil {
		return vt.Boundary()
	}
	return nil
}

func (p *QueueProvider) virtualClient() queueVirtualTimerClient {
	p.vtMu.Lock()
	defer p.vtMu.Unlock()
	return p.vt
}

func (p *QueueProvider) ensureGuard(ctx context.Context, name string) error {
	return p.guardMutation(ctx, name, func() error { return nil })
}

func queueFenceContextAllowed(ctx context.Context, b *virtualtime.EffectBoundary, op string) error {
	if b == nil || !b.Fenced() {
		return nil
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"sqs: "+op+" rejected while virtual-time slot fence is active without a tracked slot context")
	}
	if virtualtime.WakeTokenFromContext(ctx) == "" && virtualtime.DrainTokenFromContext(ctx) == "" {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"sqs: "+op+" rejected while virtual-time slot fence is active without a wake or drain token")
	}
	return nil
}

func queueInTrackedSlotContext(ctx context.Context) bool {
	_, ok := virtualtime.SlotTokenFromContext(ctx)
	return ok
}

// SetEffectBoundary attaches or clears the virtual-time guard for queue
// provider state and propagates it to the SQS message store.
func (p *QueueProvider) SetEffectBoundary(boundary *virtualtime.EffectBoundary) {
	// Guard wiring setter: assigns only the boundary reference before serving
	// concurrent traffic (or when tests swap slot boundaries).
	p.guard = boundary
	if st, ok := p.messages.(storeVirtualTimerEngine); ok {
		st.SetEffectBoundary(boundary)
	} else if st, ok := p.messages.(interface {
		SetEffectBoundary(*virtualtime.EffectBoundary)
	}); ok {
		st.SetEffectBoundary(boundary)
	}
}

// SetVirtualTimer attaches or clears the virtual-time timer client for message
// move tasks and propagates it to the message store for retention/visibility/
// delay timers.
func (p *QueueProvider) SetVirtualTimer(client *virtualtime.Client) {
	if err := p.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("sqs: configure queue virtual timer rejected", "err", err)
	}
}

func (p *QueueProvider) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	var vt queueVirtualTimerClient
	if client != nil {
		vt = client
	}
	if err := p.setMoveVirtualTimerClientContext(ctx, vt); err != nil {
		return err
	}
	if st, ok := p.messages.(interface {
		SetVirtualTimerContext(context.Context, *virtualtime.Client) error
	}); ok {
		if err := st.SetVirtualTimerContext(ctx, client); err != nil {
			return err
		}
	}
	return nil
}

func (p *QueueProvider) setMoveVirtualTimerClientContext(ctx context.Context, client queueVirtualTimerClient) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := queueFenceContextAllowed(ctx, p.currentBoundary(), "virtual timer attach"); err != nil {
		return err
	}
	if client != nil {
		if err := queueFenceContextAllowed(ctx, client.Boundary(), "virtual timer attach"); err != nil {
			return err
		}
	}
	boundary := p.currentBoundary()
	if client != nil && client.Boundary() != nil {
		boundary = client.Boundary()
	}
	old := p.virtualClient()
	detached := false
	run := func(idleCtx context.Context) error {
		if err := p.ensureGuard(idleCtx, "sqs.QueueProvider.SetVirtualTimer.preflight"); err != nil {
			return err
		}
		if old == client {
			if client == nil {
				return nil
			}
			if !queueMoveClientReady(client) {
				return nil
			}
			_, err := p.reconcileMoveTimersTx(idleCtx, client, clock.Now().UTC(), nil)
			return err
		}
		now := clock.Now().UTC()
		if old != nil && client != nil {
			desired := p.desiredMoveTimers(now)
			newStates := make(map[string]queueMoveTimerState)
			var newRegistered []string
			p.vtMu.Lock()
			oldStates := make(map[string]queueMoveTimerState, len(p.timers))
			for id, st := range p.timers {
				oldStates[id] = st
			}
			p.vtMu.Unlock()
			for _, spec := range desired {
				task := p.getMoveTask(spec.taskHandle)
				if task == nil {
					continue
				}
				st, registered, err := queueMoveRegisterState(idleCtx, client, task, spec.due)
				if err != nil {
					compErr := p.rollbackMoveTimers(idleCtx, old, oldStates, nil, client, newRegistered, newStates)
					return queueMoveJoinCompensation(fmt.Errorf("sqs move: register replacement timer: %w", err), compErr)
				}
				if registered {
					newRegistered = append(newRegistered, st.timerID)
				}
				newStates[st.timerID] = st
			}
			ids := make([]string, 0, len(oldStates))
			for id := range oldStates {
				ids = append(ids, id)
			}
			sort.Strings(ids)
			var canceled []queueMoveTimerState
			for _, id := range ids {
				if _, err := old.CancelTimer(idleCtx, id); err != nil {
					compErr := p.rollbackMoveTimers(idleCtx, old, oldStates, canceled, client, newRegistered, newStates)
					return queueMoveJoinCompensation(fmt.Errorf("sqs move: cancel old virtual timer %s: %w", id, err), compErr)
				}
				canceled = append(canceled, oldStates[id])
			}
			if err := p.guardMutation(idleCtx, "sqs.QueueProvider.SetVirtualTimer", func() error {
				p.vtMu.Lock()
				defer p.vtMu.Unlock()
				p.vt = client
				p.timers = newStates
				p.handled = make(map[string]virtualtime.WakeResult)
				p.handledSeq = nil
				return nil
			}); err != nil {
				compErr := p.rollbackMoveTimers(idleCtx, old, oldStates, canceled, client, newRegistered, newStates)
				return queueMoveJoinCompensation(err, compErr)
			}
			return nil
		}
		if old != nil && client == nil {
			p.vtMu.Lock()
			oldStates := make(map[string]queueMoveTimerState, len(p.timers))
			for id, st := range p.timers {
				oldStates[id] = st
			}
			p.vtMu.Unlock()
			ids := make([]string, 0, len(oldStates))
			for id := range oldStates {
				ids = append(ids, id)
			}
			sort.Strings(ids)
			var canceled []queueMoveTimerState
			for _, id := range ids {
				if _, err := old.CancelTimer(idleCtx, id); err != nil {
					compErr := p.rollbackMoveTimers(idleCtx, old, oldStates, canceled, nil, nil, nil)
					return queueMoveJoinCompensation(fmt.Errorf("sqs move: cancel virtual timer %s: %w", id, err), compErr)
				}
				canceled = append(canceled, oldStates[id])
			}
			if err := p.guardMutation(idleCtx, "sqs.QueueProvider.SetVirtualTimer", func() error {
				p.vtMu.Lock()
				defer p.vtMu.Unlock()
				p.vt = nil
				p.timers = make(map[string]queueMoveTimerState)
				p.handled = make(map[string]virtualtime.WakeResult)
				p.handledSeq = nil
				return nil
			}); err != nil {
				compErr := p.rollbackMoveTimers(idleCtx, old, oldStates, canceled, nil, nil, nil)
				return queueMoveJoinCompensation(err, compErr)
			}
			detached = true
			return nil
		}
		// First virtual attach. Stop any default wall move goroutines and mark
		// running tasks virtual so they are driven only by virtual timers.
		if err := p.prepareTasksForVirtual(idleCtx); err != nil {
			return err
		}
		if err := p.guardMutation(idleCtx, "sqs.QueueProvider.SetVirtualTimer", func() error {
			p.vtMu.Lock()
			defer p.vtMu.Unlock()
			p.vt = client
			p.timers = make(map[string]queueMoveTimerState)
			p.handled = make(map[string]virtualtime.WakeResult)
			p.handledSeq = nil
			return nil
		}); err != nil {
			return err
		}
		if client != nil {
			if !queueMoveClientReady(client) {
				return nil
			}
			_, err := p.reconcileMoveTimersTx(idleCtx, client, now, nil)
			return err
		}
		return nil
	}
	var err error
	if boundary != nil {
		err = boundary.Idle(ctx, "sqs.QueueProvider.SetVirtualTimer", run)
	} else {
		err = run(ctx)
	}
	if err == nil && detached {
		p.restartWallMoveTasks()
	}
	return err
}

func (p *QueueProvider) prepareTasksForVirtual(ctx context.Context) error {
	now := clock.Now().UTC()
	var cancels []context.CancelFunc
	globalMoveTasks.mu.Lock()
	for _, task := range globalMoveTasks.tasks {
		if task.status != "RUNNING" {
			continue
		}
		if task.provider == nil {
			task.provider = p
		}
		if task.interval <= 0 {
			task.interval = queueMoveInterval(task.maxNumberPerSecond)
		}
		if task.nextDue.IsZero() {
			task.nextDue = now.Add(task.interval)
		}
		task.virtual = true
		if task.cancelFn != nil {
			cancels = append(cancels, task.cancelFn)
			task.cancelFn = nil
		}
	}
	globalMoveTasks.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	return nil
}

func (p *QueueProvider) restartWallMoveTasks() {
	taskCtxByID := make(map[string]context.Context)
	globalMoveTasks.mu.Lock()
	var start []*messageMoveTask
	for _, task := range globalMoveTasks.tasks {
		if task.status != "RUNNING" || task.cancelFn != nil {
			continue
		}
		task.virtual = false
		taskCtx, cancel := context.WithCancel(context.Background())
		task.cancelFn = cancel
		if task.provider == nil {
			task.provider = p
		}
		start = append(start, task)
		taskCtxByID[task.taskHandle] = taskCtx
	}
	globalMoveTasks.mu.Unlock()
	for _, task := range start {
		go p.runMoveTask(taskCtxByID[task.taskHandle], task, task.sourceURL, task.sourceAccount, task.sourceRegion, task.destURL, task.destAccount, task.destRegion)
	}
}

func (p *QueueProvider) getMoveTask(handle string) *messageMoveTask {
	globalMoveTasks.mu.Lock()
	defer globalMoveTasks.mu.Unlock()
	return globalMoveTasks.tasks[handle]
}

func (p *QueueProvider) desiredMoveTimers(now time.Time) []queueMoveTimerSpec {
	now = now.UTC()
	globalMoveTasks.mu.Lock()
	tasks := make([]*messageMoveTask, 0, len(globalMoveTasks.tasks))
	for _, t := range globalMoveTasks.tasks {
		if t.status != "RUNNING" {
			continue
		}
		cp := *t
		tasks = append(tasks, &cp)
	}
	globalMoveTasks.mu.Unlock()
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].taskHandle < tasks[j].taskHandle })
	var specs []queueMoveTimerSpec
	for _, t := range tasks {
		interval := t.interval
		if interval <= 0 {
			interval = queueMoveInterval(t.maxNumberPerSecond)
		}
		due := t.nextDue
		if due.IsZero() {
			if t.startedAt.IsZero() {
				due = now
			} else {
				due = t.startedAt.Add(interval)
			}
		}
		if due.Before(now) {
			due = now
		}
		specs = append(specs, queueMoveTimerSpec{taskHandle: t.taskHandle, due: due.UTC()})
	}
	sort.Slice(specs, func(i, j int) bool {
		if !specs[i].due.Equal(specs[j].due) {
			return specs[i].due.Before(specs[j].due)
		}
		ti := queueMoveTimerIDFor(specs[i].taskHandle, specs[i].due)
		tj := queueMoveTimerIDFor(specs[j].taskHandle, specs[j].due)
		return ti < tj
	})
	return specs
}

func (p *QueueProvider) cancelMoveTimersDetailed(ctx context.Context, vt queueVirtualTimerClient, ids []string) (map[string]bool, error) {
	if vt == nil {
		return nil, nil
	}
	failed := make(map[string]bool)
	var errs []error
	for _, id := range ids {
		if _, err := vt.CancelTimer(ctx, id); err != nil {
			failed[id] = true
			errs = append(errs, fmt.Errorf("cancel move timer %s: %w", id, err))
		}
	}
	return failed, errors.Join(errs...)
}

func (p *QueueProvider) cancelMoveTimers(ctx context.Context, vt queueVirtualTimerClient, ids []string) error {
	_, err := p.cancelMoveTimersDetailed(ctx, vt, ids)
	return err
}

func queueMoveJoinCompensation(original, compensation error) error {
	if compensation == nil {
		return original
	}
	wrapped := virtualtime.NewError(virtualtime.CodeIncomplete,
		"sqs move: timer rollback compensation failed: "+compensation.Error())
	if original == nil {
		return wrapped
	}
	return errors.Join(wrapped, original)
}

func (p *QueueProvider) rollbackMoveTimers(ctx context.Context, restoreVT queueVirtualTimerClient, oldStates map[string]queueMoveTimerState, canceled []queueMoveTimerState, cancelVT queueVirtualTimerClient, newlyRegistered []string, newStates map[string]queueMoveTimerState) error {
	var errs []error
	failedNew, cancelErr := p.cancelMoveTimersDetailed(ctx, cancelVT, newlyRegistered)
	if cancelErr != nil {
		errs = append(errs, cancelErr)
	}
	restored := make(map[string]queueMoveTimerState, len(canceled))
	for _, st := range canceled {
		task := p.getMoveTask(st.taskHandle)
		if task == nil {
			continue
		}
		newSt, err := queueMoveRegisterExisting(ctx, restoreVT, task, st)
		if err != nil {
			errs = append(errs, fmt.Errorf("restore canceled move timer %s: %w", st.timerID, err))
			continue
		}
		restored[newSt.timerID] = newSt
	}
	merged := make(map[string]queueMoveTimerState, len(oldStates))
	for id, st := range oldStates {
		merged[id] = st
	}
	for _, st := range canceled {
		if newSt, ok := restored[st.timerID]; ok {
			merged[newSt.timerID] = newSt
		} else {
			delete(merged, st.timerID)
		}
	}
	for id := range failedNew {
		if _, exists := merged[id]; exists {
			continue
		}
		if st, ok := newStates[id]; ok {
			st.quarantined = true
			merged[id] = st
		}
	}
	if err := p.guardMutation(ctx, "sqs.QueueProvider.virtualMoveTimers.rollback", func() error {
		p.vtMu.Lock()
		p.timers = merged
		p.vtMu.Unlock()
		globalMoveTasks.mu.Lock()
		for id, st := range merged {
			if task := globalMoveTasks.tasks[st.taskHandle]; task != nil && task.timerID == id {
				task.timerLease = st.leaseToken
			}
		}
		globalMoveTasks.mu.Unlock()
		return nil
	}); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (p *QueueProvider) cachedMoveHandled(key string) (virtualtime.WakeResult, bool) {
	if key == "" {
		return virtualtime.WakeResult{}, false
	}
	p.vtMu.Lock()
	defer p.vtMu.Unlock()
	res, ok := p.handled[key]
	return res, ok
}

func (p *QueueProvider) recordMoveHandledLocal(ctx context.Context, key string, res virtualtime.WakeResult) error {
	if key == "" {
		return nil
	}
	return p.guardMutation(ctx, "sqs.QueueProvider.virtualWakes.record", func() error {
		p.vtMu.Lock()
		defer p.vtMu.Unlock()
		if p.handled == nil {
			p.handled = make(map[string]virtualtime.WakeResult)
		}
		if _, ok := p.handled[key]; ok {
			return nil
		}
		p.handled[key] = res
		p.handledSeq = append(p.handledSeq, key)
		for len(p.handledSeq) > queueMoveMaxHandled {
			oldest := p.handledSeq[0]
			p.handledSeq = p.handledSeq[1:]
			delete(p.handled, oldest)
		}
		return nil
	})
}

func (p *QueueProvider) reconcileMoveTimersTx(ctx context.Context, vt queueVirtualTimerClient, now time.Time, skipCancel map[string]bool) ([]string, error) {
	if vt == nil {
		return nil, nil
	}
	if err := p.ensureGuard(ctx, "sqs.QueueProvider.reconcileMoveTimers"); err != nil {
		return nil, err
	}
	desired := p.desiredMoveTimers(now)
	p.vtMu.Lock()
	oldStates := make(map[string]queueMoveTimerState, len(p.timers))
	for id, st := range p.timers {
		oldStates[id] = st
	}
	p.vtMu.Unlock()

	newStates := make(map[string]queueMoveTimerState, len(desired))
	desiredSet := make(map[string]bool, len(desired))
	var newlyRegistered []string
	for _, spec := range desired {
		timerID := queueMoveTimerIDFor(spec.taskHandle, spec.due)
		desiredSet[timerID] = true
		if old, ok := oldStates[timerID]; ok {
			if !old.quarantined {
				newStates[timerID] = old
				continue
			}
			if pending, ok := queueMoveFindPending(vt, timerID); ok && !pending.quarantined {
				pending.quarantined = false
				newStates[timerID] = pending
				continue
			}
		}
		task := p.getMoveTask(spec.taskHandle)
		if task == nil {
			continue
		}
		st, registered, err := queueMoveRegisterState(ctx, vt, task, spec.due)
		if err != nil {
			compErr := p.rollbackMoveTimers(ctx, vt, oldStates, nil, vt, newlyRegistered, newStates)
			return nil, queueMoveJoinCompensation(fmt.Errorf("sqs move: reconcile register timer: %w", err), compErr)
		}
		if registered {
			newlyRegistered = append(newlyRegistered, st.timerID)
		}
		newStates[st.timerID] = st
	}
	var toCancel []string
	for id := range oldStates {
		if desiredSet[id] {
			continue
		}
		if skipCancel != nil && skipCancel[id] {
			continue
		}
		toCancel = append(toCancel, id)
	}
	sort.Strings(toCancel)
	var canceled []queueMoveTimerState
	for _, id := range toCancel {
		if _, err := vt.CancelTimer(ctx, id); err != nil {
			if _, tracked := virtualtime.SlotTokenFromContext(ctx); tracked &&
				(virtualtime.IsCode(err, virtualtime.CodeSlotFenced) || virtualtime.IsCode(err, virtualtime.CodeTimerLocked)) {
				continue
			}
			compErr := p.rollbackMoveTimers(ctx, vt, oldStates, canceled, vt, newlyRegistered, newStates)
			return nil, queueMoveJoinCompensation(fmt.Errorf("sqs move: reconcile cancel timer %s: %w", id, err), compErr)
		}
		canceled = append(canceled, oldStates[id])
	}
	err := p.guardMutation(ctx, "sqs.QueueProvider.virtualMoveTimers.commit", func() error {
		p.vtMu.Lock()
		p.timers = newStates
		p.vtMu.Unlock()
		globalMoveTasks.mu.Lock()
		defer globalMoveTasks.mu.Unlock()
		for id, st := range newStates {
			if task := globalMoveTasks.tasks[st.taskHandle]; task != nil {
				task.timerID = id
				task.timerLease = st.leaseToken
				task.nextDue = st.due
			}
		}
		return nil
	})
	if err != nil {
		compErr := p.rollbackMoveTimers(ctx, vt, oldStates, canceled, vt, newlyRegistered, newStates)
		return nil, queueMoveJoinCompensation(err, compErr)
	}
	return newlyRegistered, nil
}

// ReconcileVirtualTimers registers pacing timers for running virtual move
// tasks and reconciles the message store's retention/visibility/delay timers.
func (p *QueueProvider) ReconcileVirtualTimers(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var errs []error
	vt := p.virtualClient()
	if vt != nil {
		if queueInTrackedSlotContext(ctx) {
			if _, err := p.reconcileMoveTimersTx(ctx, vt, clock.Now().UTC(), nil); err != nil {
				errs = append(errs, err)
			}
		} else {
			boundary := p.currentBoundary()
			if err := queueFenceContextAllowed(ctx, boundary, "virtual timer reconcile"); err != nil {
				return err
			}
			run := func(idleCtx context.Context) error {
				if err := p.ensureGuard(idleCtx, "sqs.QueueProvider.ReconcileVirtualTimers.preflight"); err != nil {
					return err
				}
				if !queueMoveClientReady(vt) {
					return nil
				}
				_, err := p.reconcileMoveTimersTx(idleCtx, vt, clock.Now().UTC(), nil)
				return err
			}
			if boundary != nil {
				if err := boundary.Idle(ctx, "sqs.QueueProvider.ReconcileVirtualTimers", run); err != nil {
					errs = append(errs, err)
				}
			} else if err := run(ctx); err != nil {
				errs = append(errs, err)
			}
		}
	}
	if st, ok := p.messages.(interface{ ReconcileVirtualTimers(context.Context) error }); ok {
		if err := st.ReconcileVirtualTimers(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// HandleVirtualWake executes one message move pacing step or forwards a store
// retention/visibility/delay wake to the SQS message store.
func (p *QueueProvider) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if wake.TimerID != "" && !strings.HasPrefix(wake.TimerID, queueMoveTimerPrefix) {
		if st, ok := p.messages.(interface {
			HandleVirtualWake(context.Context, virtualtime.WakeEvent) (virtualtime.WakeResult, error)
		}); ok {
			return st.HandleVirtualWake(ctx, wake)
		}
		return queueMoveWakeIncomplete("unknown sqs virtual timer id " + wake.TimerID), nil
	}
	p.moveWakeMu.Lock()
	defer p.moveWakeMu.Unlock()

	vt := p.virtualClient()
	if vt == nil {
		return queueMoveWakeIncomplete("sqs move virtual timer client is not configured"), nil
	}
	key := queueMoveWakeKey(wake)
	if rec, ok := p.cachedMoveHandled(key); ok {
		return rec, nil
	}
	if err := p.ensureGuard(ctx, "sqs.QueueProvider.HandleVirtualWake.preflight"); err != nil {
		return queueMoveWakeIncomplete("sqs move wake is not tracked: " + err.Error()), nil
	}

	p.vtMu.Lock()
	st, tracked := p.timers[wake.TimerID]
	quarantined := st.quarantined
	p.vtMu.Unlock()
	if tracked && quarantined {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	var handle string
	due := time.Time{}
	if tracked {
		if wake.LeaseToken != "" && st.leaseToken != "" && wake.LeaseToken != st.leaseToken {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		if !wake.DueTime.Time.IsZero() && !st.due.IsZero() && !wake.DueTime.Time.Equal(st.due) {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		handle = st.taskHandle
		due = st.due
	} else {
		parsedHandle, parsedDue, ok := queueMoveParseTimerID(wake.TimerID)
		if !ok {
			if strings.HasPrefix(wake.TimerID, "aws-sqs-move/") {
				return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
			}
			return queueMoveWakeIncomplete("unknown sqs move timer id " + wake.TimerID), nil
		}
		handle = parsedHandle
		due = parsedDue
	}
	task := p.getMoveTask(handle)
	if task == nil {
		res := virtualtime.WakeResult{Result: virtualtime.AckOK}
		_ = p.commitMoveWakeLocal(ctx, wake.TimerID, nil, key, res, nil)
		return res, nil
	}
	if task.status != "RUNNING" {
		res := virtualtime.WakeResult{Result: virtualtime.AckOK}
		if err := p.commitMoveWakeLocal(ctx, wake.TimerID, nil, key, res, task); err != nil {
			return queueMoveWakeIncomplete("sqs move commit cancelled wake: " + err.Error()), nil
		}
		return res, nil
	}
	if task.timerID != "" && task.timerID != wake.TimerID {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	slotTime := wake.SlotTime.Time.UTC()
	if slotTime.IsZero() {
		slotTime = wake.DueTime.Time.UTC()
	}
	if slotTime.IsZero() {
		slotTime = due
	}
	if slotTime.IsZero() {
		slotTime = clock.Now().UTC()
	}
	if !due.IsZero() && slotTime.Before(due) {
		slotTime = due
	}

	completed := false
	effectErr := p.runBoundedMoveEffect(ctx, "sqs.QueueProvider.messageMove", func(effectCtx context.Context) error {
		return p.guardEffect(effectCtx, "sqs.QueueProvider.messageMove", func() error {
			msgs, err := p.messages.Receive(effectCtx, task.sourceAccount, task.sourceRegion, task.sourceURL, 1, slotTime)
			if err != nil || len(msgs) == 0 {
				completed = true
				return nil
			}
			msg := msgs[0]
			dstURL := task.destURL
			dstAccount := task.destAccount
			dstRegion := task.destRegion
			if dstURL == "" {
				dstURL = task.sourceURL
				dstAccount = task.sourceAccount
				dstRegion = task.sourceRegion
			}
			moved := sqsstore.SQSMessage{
				MessageID:         msg.MessageID,
				QueueURL:          dstURL,
				Body:              msg.Body,
				Attributes:        msg.Attributes,
				MessageAttributes: msg.MessageAttributes,
				ReceiptHandle:     "",
				VisibleAt:         time.Time{},
				DelayUntil:        time.Time{},
			}
			_, _, _ = p.messages.Send(effectCtx, dstAccount, dstRegion, moved)
			_ = p.messages.Delete(effectCtx, task.sourceAccount, task.sourceRegion, task.sourceURL, msg.ReceiptHandle)
			return nil
		})
	})
	if effectErr != nil {
		res := queueMoveWakeIncomplete("sqs move effect is not tracked: " + effectErr.Error())
		_ = p.recordMoveHandledLocal(ctx, key, res)
		return res, nil
	}

	if completed {
		res := virtualtime.WakeResult{Result: virtualtime.AckOK}
		if err := p.commitMoveWakeLocal(ctx, wake.TimerID, nil, key, res, task); err != nil {
			return queueMoveWakeIncomplete("sqs move commit completed wake: " + err.Error()), nil
		}
		return res, nil
	}

	interval := task.interval
	if interval <= 0 {
		interval = queueMoveInterval(task.maxNumberPerSecond)
	}
	base := slotTime
	if !wake.DueTime.Time.IsZero() && wake.DueTime.Time.After(base) {
		base = wake.DueTime.Time.UTC()
	}
	nextDue := base.Add(interval)
	if err := p.guardMutation(ctx, "sqs.QueueProvider.messageMoved", func() error {
		globalMoveTasks.mu.Lock()
		defer globalMoveTasks.mu.Unlock()
		if cur := globalMoveTasks.tasks[task.taskHandle]; cur != nil {
			cur.messagesMoved++
			cur.nextDue = nextDue
		}
		return nil
	}); err != nil {
		return queueMoveWakeIncomplete("sqs move state update is not tracked: " + err.Error()), nil
	}

	req, nextSt, err := queueMoveBuildRequest(task, nextDue, 0)
	if err != nil {
		res := queueMoveWakeIncomplete("sqs move build next timer: " + err.Error())
		_ = p.recordMoveHandledLocal(ctx, key, res)
		return res, nil
	}
	if pending, ok := queueMoveFindPending(vt, req.TimerID); ok {
		nextSt = pending
	} else {
		req.IdempotencyKey = queueMoveFreshRegistrationIdempotencyKey(req.TimerID, req.IdempotencyKey)
		nextSt.idempotencyKey = req.IdempotencyKey
		resp, err := vt.RegisterTimer(ctx, req)
		if err != nil {
			res := queueMoveWakeIncomplete("sqs move register next timer: " + err.Error())
			_ = p.recordMoveHandledLocal(ctx, key, res)
			return res, nil
		}
		nextSt, err = queueMoveValidateRegister(nextSt, resp)
		if err != nil {
			res := queueMoveWakeIncomplete("sqs move validate next timer: " + err.Error())
			_ = p.recordMoveHandledLocal(ctx, key, res)
			return res, nil
		}
	}
	res := virtualtime.WakeResult{Result: virtualtime.AckOK, CascadedTimerIDs: []string{nextSt.timerID}}
	if err := p.commitMoveWakeLocal(ctx, wake.TimerID, &nextSt, key, res, task); err != nil {
		_, _ = vt.CancelTimer(ctx, nextSt.timerID)
		return queueMoveWakeIncomplete("sqs move commit wake state: " + err.Error()), nil
	}
	return res, nil
}

func (p *QueueProvider) commitMoveWakeLocal(ctx context.Context, firedTimerID string, next *queueMoveTimerState, wakeKey string, res virtualtime.WakeResult, task *messageMoveTask) error {
	return p.guardMutation(ctx, "sqs.QueueProvider.HandleVirtualWake.commit", func() error {
		p.vtMu.Lock()
		if p.timers == nil {
			p.timers = make(map[string]queueMoveTimerState)
		}
		delete(p.timers, firedTimerID)
		if next != nil {
			p.timers[next.timerID] = *next
		}
		if wakeKey != "" {
			if p.handled == nil {
				p.handled = make(map[string]virtualtime.WakeResult)
			}
			p.handled[wakeKey] = res
			p.handledSeq = append(p.handledSeq, wakeKey)
			for len(p.handledSeq) > queueMoveMaxHandled {
				oldest := p.handledSeq[0]
				p.handledSeq = p.handledSeq[1:]
				delete(p.handled, oldest)
			}
		}
		p.vtMu.Unlock()

		globalMoveTasks.mu.Lock()
		defer globalMoveTasks.mu.Unlock()
		if task != nil {
			if cur := globalMoveTasks.tasks[task.taskHandle]; cur != nil {
				switch {
				case next != nil:
					cur.timerID = next.timerID
					cur.timerLease = next.leaseToken
					cur.nextDue = next.due
				case res.Result == virtualtime.AckOK && cur.status == "RUNNING" && firedTimerID != "" && cur.timerID == firedTimerID:
					cur.status = "COMPLETED"
					cur.timerID = ""
					cur.timerLease = ""
				}
			}
		}
		return nil
	})
}

func (p *QueueProvider) resetMoveTimersAndTasks(ctx context.Context) {
	if err := p.ensureGuard(ctx, "sqs.QueueProvider.resetMoveTasks.preflight"); err != nil {
		return
	}
	vt := p.virtualClient()
	if vt != nil {
		p.vtMu.Lock()
		ids := make([]string, 0, len(p.timers))
		for id := range p.timers {
			ids = append(ids, id)
		}
		p.vtMu.Unlock()
		sort.Strings(ids)
		_ = p.cancelMoveTimers(ctx, vt, ids)
	}
	if err := p.guardMutation(ctx, "sqs.QueueProvider.resetMoveTasks", func() error {
		p.vtMu.Lock()
		p.timers = make(map[string]queueMoveTimerState)
		p.handled = make(map[string]virtualtime.WakeResult)
		p.handledSeq = nil
		p.vtMu.Unlock()
		globalMoveTasksMu.Lock()
		for _, t := range globalMoveTasks.tasks {
			if t.cancelFn != nil {
				t.cancelFn()
			}
		}
		globalMoveTasks = newMoveTasks()
		globalMoveTasksMu.Unlock()
		return nil
	}); err != nil {
		return
	}
}

// ─── Transactional handler wrappers (B-C4) ──────────────────────────────────

func (p *QueueProvider) CreateQueue(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "sqs.QueueProvider.CreateQueue.tx", func(txCtx context.Context) (*model.ProviderResponse, error) {
		return p.createQueueImpl(txCtx, nr)
	})
}

func (p *QueueProvider) DeleteQueue(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "sqs.QueueProvider.DeleteQueue.tx", func(txCtx context.Context) (*model.ProviderResponse, error) {
		return p.deleteQueueImpl(txCtx, nr)
	})
}

func (p *QueueProvider) SetQueueAttributes(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "sqs.QueueProvider.SetQueueAttributes.tx", func(txCtx context.Context) (*model.ProviderResponse, error) {
		return p.setQueueAttributesImpl(txCtx, nr)
	})
}

func (p *QueueProvider) SendMessage(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "sqs.QueueProvider.SendMessage.tx", func(txCtx context.Context) (*model.ProviderResponse, error) {
		return p.sendMessageImpl(txCtx, nr)
	})
}

func (p *QueueProvider) ReceiveMessage(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "sqs.QueueProvider.ReceiveMessage.tx", func(txCtx context.Context) (*model.ProviderResponse, error) {
		return p.receiveMessageImpl(txCtx, nr)
	})
}

func (p *QueueProvider) DeleteMessage(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "sqs.QueueProvider.DeleteMessage.tx", func(txCtx context.Context) (*model.ProviderResponse, error) {
		return p.deleteMessageImpl(txCtx, nr)
	})
}

func (p *QueueProvider) ChangeMessageVisibility(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "sqs.QueueProvider.ChangeMessageVisibility.tx", func(txCtx context.Context) (*model.ProviderResponse, error) {
		return p.changeMessageVisibilityImpl(txCtx, nr)
	})
}

func (p *QueueProvider) PurgeQueue(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "sqs.QueueProvider.PurgeQueue.tx", func(txCtx context.Context) (*model.ProviderResponse, error) {
		return p.purgeQueueImpl(txCtx, nr)
	})
}

func (p *QueueProvider) SendMessageBatch(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "sqs.QueueProvider.SendMessageBatch.tx", func(txCtx context.Context) (*model.ProviderResponse, error) {
		return p.sendMessageBatchImpl(txCtx, nr)
	})
}

func (p *QueueProvider) DeleteMessageBatch(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "sqs.QueueProvider.DeleteMessageBatch.tx", func(txCtx context.Context) (*model.ProviderResponse, error) {
		return p.deleteMessageBatchImpl(txCtx, nr)
	})
}

func (p *QueueProvider) ChangeMessageVisibilityBatch(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "sqs.QueueProvider.ChangeMessageVisibilityBatch.tx", func(txCtx context.Context) (*model.ProviderResponse, error) {
		return p.changeMessageVisibilityBatchImpl(txCtx, nr)
	})
}

func (p *QueueProvider) TagQueue(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "sqs.QueueProvider.TagQueue.tx", func(txCtx context.Context) (*model.ProviderResponse, error) {
		return p.tagQueueImpl(txCtx, nr)
	})
}

func (p *QueueProvider) UntagQueue(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "sqs.QueueProvider.UntagQueue.tx", func(txCtx context.Context) (*model.ProviderResponse, error) {
		return p.untagQueueImpl(txCtx, nr)
	})
}

func (p *QueueProvider) StartMessageMoveTask(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "sqs.QueueProvider.StartMessageMoveTask.tx", func(txCtx context.Context) (*model.ProviderResponse, error) {
		return p.startMessageMoveTaskImpl(txCtx, nr)
	})
}

func (p *QueueProvider) CancelMessageMoveTask(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.withHandlerTx(ctx, "sqs.QueueProvider.CancelMessageMoveTask.tx", func(txCtx context.Context) (*model.ProviderResponse, error) {
		return p.cancelMessageMoveTaskImpl(txCtx, nr)
	})
}

// ResetVirtualState cancels all authority-dispatched message-move timers,
// resets the shared SQS message-store virtual timers, and clears local move
// timer/task/handled state. Cancellation failures restore already-canceled
// move timers and leave local state intact, returning the error.
func (p *QueueProvider) ResetVirtualState(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	p.moveWakeMu.Lock()
	defer p.moveWakeMu.Unlock()
	run := func(idleCtx context.Context) error {
		if err := p.ensureGuard(idleCtx, "sqs.QueueProvider.ResetVirtualState"); err != nil {
			return err
		}
		vt := p.virtualClient()
		p.vtMu.Lock()
		ids := make([]string, 0, len(p.timers))
		for id := range p.timers {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		oldStates := make(map[string]queueMoveTimerState, len(p.timers))
		for id, st := range p.timers {
			oldStates[id] = st
		}
		p.vtMu.Unlock()

		var canceled []queueMoveTimerState
		for _, id := range ids {
			if vt == nil {
				continue
			}
			if _, err := vt.CancelTimer(idleCtx, id); err != nil {
				compErr := p.rollbackMoveTimers(idleCtx, vt, oldStates, canceled, vt, nil, nil)
				return queueMoveJoinCompensation(fmt.Errorf("sqs move: reset cancel virtual timer %s: %w", id, err), compErr)
			}
			canceled = append(canceled, oldStates[id])
		}

		if st, ok := p.messages.(interface {
			ResetVirtualState(context.Context) error
		}); ok {
			if err := st.ResetVirtualState(idleCtx); err != nil {
				compErr := p.rollbackMoveTimers(idleCtx, vt, oldStates, canceled, vt, nil, nil)
				return queueMoveJoinCompensation(err, compErr)
			}
		}

		if err := p.guardMutation(idleCtx, "sqs.QueueProvider.ResetVirtualState", func() error {
			p.vtMu.Lock()
			p.timers = make(map[string]queueMoveTimerState)
			p.handled = make(map[string]virtualtime.WakeResult)
			p.handledSeq = nil
			p.vtMu.Unlock()
			globalMoveTasksMu.Lock()
			for _, t := range globalMoveTasks.tasks {
				if t.cancelFn != nil {
					t.cancelFn()
				}
			}
			globalMoveTasks = newMoveTasks()
			globalMoveTasksMu.Unlock()
			return nil
		}); err != nil {
			compErr := p.rollbackMoveTimers(idleCtx, vt, oldStates, canceled, vt, nil, nil)
			return queueMoveJoinCompensation(err, compErr)
		}
		return nil
	}
	if queueInTrackedSlotContext(ctx) {
		return run(ctx)
	}
	boundary := p.currentBoundary()
	if err := queueFenceContextAllowed(ctx, boundary, "virtual timer reset"); err != nil {
		return err
	}
	if boundary != nil {
		return boundary.Idle(ctx, "sqs.QueueProvider.ResetVirtualState", run)
	}
	return run(ctx)
}
