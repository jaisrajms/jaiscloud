package esm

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

	streamstore "jaiscloud/internal/aws/store/stream"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/virtualtime"
)

// Lambda ESM virtual-time poller identity. One poll timer per enabled mapping
// exists at a time; each occurrence embeds its due instant in the timer id so a
// dispatched timer stays unique until acknowledged while the next poll uses a
// fresh id.
const (
	esmTimerOwnerID = "aws-lambda-esm"
	esmTimerKind    = "lambda-esm-poll"
	esmTimerPrefix  = "aws-lambda-esm/poll/"
	maxESMHandled   = 1024
)

// esmVirtualTimerClient is the subset of *virtualtime.Client ESM uses. Tests
// can inject deterministic fault/response doubles while production wiring
// passes the real client through SetVirtualTimer/SetVirtualTimerContext.
type esmVirtualTimerClient interface {
	RegisterTimer(ctx context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error)
	CancelTimer(ctx context.Context, timerID string) (*virtualtime.TimerCancelResponse, error)
	Boundary() *virtualtime.EffectBoundary
	PendingTimers() []virtualtime.Timer
}

type esmTimerPayload struct {
	UUID         string    `json:"uuid"`
	DueTime      time.Time `json:"dueTime"`
	Cursor       int       `json:"cursor,omitempty"`
	QueueOutage  int       `json:"queueOutage,omitempty"`
	FnOutage     int       `json:"fnOutage,omitempty"`
	StreamOutage int       `json:"streamOutage,omitempty"`
}

type esmTimerState struct {
	timerID        string
	idempotencyKey string
	due            time.Time
	leaseToken     string
	uuid           string
	cursor         int
	queueOutage    int
	fnOutage       int
	streamOutage   int
}

func (p *Provider) freshESMIdempotencyKey(timerID string) string {
	nonce := p.idemNonce
	if nonce == "" {
		nonce = "nil"
	}
	return fmt.Sprintf("%s/g%s-%d", timerID, nonce, p.idemSeq.Add(1))
}

func esmJoinCompensation(base error, comp ...error) error {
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

func (p *Provider) virtualAckTimeout() time.Duration {
	if vt := p.virtualClient(); vt != nil {
		if lp, ok := vt.(interface{ EffectiveLimits() virtualtime.Limits }); ok {
			lim := lp.EffectiveLimits().WithDefaults()
			if lim.AckTimeoutMS > 0 {
				return time.Duration(lim.AckTimeoutMS) * time.Millisecond
			}
		}
	}
	return time.Duration((virtualtime.Limits{}).WithDefaults().AckTimeoutMS) * time.Millisecond
}

func esmAckDeliveryBound(ackTimeout time.Duration) time.Duration {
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

// runTrackedEffect runs an external effect in a goroutine and selects on a
// delivery deadline plus a bounded grace period strictly below AckTimeout. The
// tracked obligation stays pending/non-quiescent until the callee actually
// settles, even if it ignores ctx and the wake returns incomplete first. The
// default (non-slot) path stays synchronous and unchanged.
func (p *Provider) runTrackedEffect(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return nil
	}
	if _, tracked := virtualtime.SlotTokenFromContext(ctx); !tracked {
		return p.effect(ctx, name, func() error { return fn(ctx) })
	}
	if err := p.ensureGuard(ctx, name); err != nil {
		return err
	}
	ack := p.virtualAckTimeout()
	bound := esmAckDeliveryBound(ack)
	if bound <= 0 {
		return fn(ctx)
	}
	// Intentional real-time wait: external queue/stream/function/destination I/O
	// bounded strictly below the authority AckTimeout.
	deliveryCtx, cancelDelivery := context.WithTimeout(ctx, bound)
	defer cancelDelivery()

	var trackedTask *virtualtime.TrackedTask
	if b := p.currentBoundary(); b != nil {
		if tr := b.CurrentTracker(); tr != nil {
			tt, err := tr.Begin(ctx, virtualtime.TaskEffect, name)
			if err != nil {
				return virtualtime.NewError(virtualtime.CodeIncomplete,
					"lambda esm: track external effect: "+err.Error())
			}
			trackedTask = tt
		}
	}
	done := make(chan error, 1)
	go func() {
		defer func() {
			_ = recover()
			if trackedTask != nil {
				trackedTask.End()
			}
		}()
		done <- fn(deliveryCtx)
	}()
	select {
	case err := <-done:
		return p.boundedVirtualResult(deliveryCtx, name, err)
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
			return p.boundedVirtualResult(deliveryCtx, name, err)
		case <-graceCtx.Done():
			return virtualtime.NewError(virtualtime.CodeIncomplete,
				"lambda esm: external effect "+name+" did not settle before ack timeout")
		}
	}
}

func (p *Provider) boundedVirtualResult(deliveryCtx context.Context, name string, err error) error {
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || deliveryCtx.Err() != nil {
			return virtualtime.NewError(virtualtime.CodeIncomplete,
				fmt.Sprintf("lambda esm: external effect %s did not settle before deadline: %v", name, err))
		}
		return err
	}
	if ctxErr := deliveryCtx.Err(); ctxErr != nil {
		return virtualtime.NewError(virtualtime.CodeIncomplete,
			fmt.Sprintf("lambda esm: external effect %s did not settle before deadline: %v", name, ctxErr))
	}
	return nil
}

func esmClientReady(vt esmVirtualTimerClient) bool {
	if c, ok := vt.(*virtualtime.Client); ok {
		return c.Attached()
	}
	return true
}

func (p *Provider) virtualClient() esmVirtualTimerClient {
	p.vtMu.Lock()
	defer p.vtMu.Unlock()
	return p.vt
}

func (p *Provider) isVirtualMode() bool {
	if p.virtualClient() != nil {
		return true
	}
	return clock.IsVirtualClockInstalled()
}

func (p *Provider) currentBoundary() *virtualtime.EffectBoundary {
	p.vtMu.Lock()
	guard := p.guard
	vt := p.vt
	p.vtMu.Unlock()
	if guard != nil {
		return guard
	}
	if vt != nil {
		return vt.Boundary()
	}
	return nil
}

// mutate routes ESM receiver/provider state mutations through the optional
// virtual-time effect boundary. A nil boundary preserves default behavior.
func (p *Provider) mutate(ctx context.Context, name string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if p.guard == nil {
		if b := p.currentBoundary(); b != nil {
			return b.Mutate(ctx, name, fn)
		}
		return fn()
	}
	return p.guard.Mutate(ctx, name, fn)
}

// effect routes tracked ESM side effects (queue/stream/invocation/destination)
// through the optional virtual-time effect boundary.
func (p *Provider) effect(ctx context.Context, name string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if p.guard == nil {
		if b := p.currentBoundary(); b != nil {
			return b.Effect(ctx, name, fn)
		}
		return fn()
	}
	return p.guard.Effect(ctx, name, fn)
}

func (p *Provider) ensureGuard(ctx context.Context, name string) error {
	return p.mutate(ctx, name, func() error { return nil })
}

func (p *Provider) withIdle(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if b := p.currentBoundary(); b != nil {
		return b.Idle(ctx, name, fn)
	}
	return fn(ctx)
}

func (p *Provider) fenceContextAllowed(ctx context.Context, b *virtualtime.EffectBoundary, op string) error {
	if b == nil || !b.Fenced() {
		return nil
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"lambda esm: "+op+" rejected while virtual-time slot fence is active without a tracked slot context")
	}
	if virtualtime.WakeTokenFromContext(ctx) == "" && virtualtime.DrainTokenFromContext(ctx) == "" {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"lambda esm: "+op+" rejected while virtual-time slot fence is active without a wake or drain token")
	}
	return nil
}

func (p *Provider) ensureFenceContext(ctx context.Context, op string) error {
	return p.fenceContextAllowed(ctx, p.currentBoundary(), op)
}

func esmIncompleteErr(err error) bool {
	if err == nil {
		return false
	}
	return virtualtime.IsCode(err, virtualtime.CodeIncomplete) ||
		virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, context.Canceled)
}

// boundedEffectContext bounds a tracked poll iteration/invocation below the
// authority AckTimeout so a slow external service or function cannot block a
// wake acknowledgement. Outside a tracked slot context it returns ctx as-is.
func (p *Provider) boundedEffectContext(ctx context.Context) (context.Context, context.CancelFunc) {
	noop := func() {}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return ctx, noop
	}
	vt := p.virtualClient()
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
	// Intentional real-time wait: external queue/stream/function I/O bound
	// strictly below the authority AckTimeout.
	return context.WithTimeout(ctx, bound)
}

func esmPollTimerID(uuid string, due time.Time) string {
	return esmTimerPrefix + uuid + "/" + strconv.FormatInt(due.UTC().UnixNano(), 10)
}

func parseESMTimerID(id string) (uuid string, due time.Time, ok bool) {
	if !strings.HasPrefix(id, esmTimerPrefix) {
		return "", time.Time{}, false
	}
	rest := strings.TrimPrefix(id, esmTimerPrefix)
	parts := strings.Split(rest, "/")
	if len(parts) != 2 || parts[0] == "" {
		return "", time.Time{}, false
	}
	nanos, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil || nanos <= 0 {
		return "", time.Time{}, false
	}
	return parts[0], time.Unix(0, nanos).UTC(), true
}

func newESMTimerState(esm EventSourceMapping, due time.Time, cursor, queueOutage, fnOutage, streamOutage int) esmTimerState {
	due = due.UTC()
	id := esmPollTimerID(esm.UUID, due)
	return esmTimerState{
		timerID:        id,
		idempotencyKey: id + "/r",
		due:            due,
		uuid:           esm.UUID,
		cursor:         cursor,
		queueOutage:    queueOutage,
		fnOutage:       fnOutage,
		streamOutage:   streamOutage,
	}
}

func esmTimerReq(st esmTimerState) (virtualtime.TimerRegisterRequest, error) {
	payload, err := json.Marshal(esmTimerPayload{
		UUID: st.uuid, DueTime: st.due.UTC(), Cursor: st.cursor,
		QueueOutage: st.queueOutage, FnOutage: st.fnOutage, StreamOutage: st.streamOutage,
	})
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
		OwnerID:        esmTimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(st.due.UTC()),
		Kind:           esmTimerKind,
		Payload:        payload,
	}, nil
}

func validateESMTimerResponse(st esmTimerState, resp *virtualtime.TimerRegisterResponse) (esmTimerState, error) {
	if resp == nil {
		return st, errors.New("lambda esm: virtual timer registration returned no response")
	}
	if resp.Timer.State != "" && resp.Timer.State != "pending" {
		return st, fmt.Errorf("lambda esm: virtual timer %s registered in state %q", st.timerID, resp.Timer.State)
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

func esmStateFromTimer(t virtualtime.Timer) (esmTimerState, bool) {
	if t.OwnerID != esmTimerOwnerID {
		return esmTimerState{}, false
	}
	if t.Kind != "" && t.Kind != esmTimerKind {
		return esmTimerState{}, false
	}
	if !strings.HasPrefix(t.TimerID, esmTimerPrefix) {
		return esmTimerState{}, false
	}
	if t.State != "" && t.State != "pending" && t.State != "dispatched" {
		return esmTimerState{}, false
	}
	uuid, due, ok := parseESMTimerID(t.TimerID)
	if !ok {
		return esmTimerState{}, false
	}
	st := esmTimerState{
		timerID:        t.TimerID,
		idempotencyKey: t.IdempotencyKey,
		due:            due,
		leaseToken:     t.LeaseToken,
		uuid:           uuid,
	}
	if len(t.Payload) > 0 {
		var pl esmTimerPayload
		if json.Unmarshal(t.Payload, &pl) == nil {
			if pl.UUID != "" {
				st.uuid = pl.UUID
			}
			if !pl.DueTime.IsZero() {
				st.due = pl.DueTime.UTC()
			}
			st.cursor = pl.Cursor
			st.queueOutage = pl.QueueOutage
			st.fnOutage = pl.FnOutage
			st.streamOutage = pl.StreamOutage
		}
	}
	if st.uuid == "" || st.due.IsZero() {
		return esmTimerState{}, false
	}
	return st, true
}

func cancelESMTimer(ctx context.Context, vt esmVirtualTimerClient, timerID string, attempts int) (*virtualtime.TimerCancelResponse, error) {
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

func (p *Provider) registerExistingESMTimer(ctx context.Context, vt esmVirtualTimerClient, st esmTimerState, commit bool) (esmTimerState, error) {
	req, err := esmTimerReq(st)
	if err != nil {
		return st, err
	}
	if st.timerID != "" {
		req.TimerID = st.timerID
	}
	// Every fresh registration (new poll occurrence, reconcile, swap, rollback
	// restoration) uses a fresh idempotency key so a canceled timer's old
	// idempotency record is never reused.
	req.IdempotencyKey = p.freshESMIdempotencyKey(req.TimerID)
	st.idempotencyKey = req.IdempotencyKey
	resp, err := vt.RegisterTimer(ctx, req)
	if err != nil {
		return st, err
	}
	st, err = validateESMTimerResponse(st, resp)
	if err != nil {
		return st, err
	}
	if commit {
		if cerr := p.mutate(ctx, "esm.virtualTimers.record", func() error {
			p.vtMu.Lock()
			defer p.vtMu.Unlock()
			if p.timers == nil {
				p.timers = make(map[string]esmTimerState)
			}
			if p.mappingTimers == nil {
				p.mappingTimers = make(map[string]string)
			}
			p.timers[st.timerID] = st
			p.mappingTimers[st.uuid] = st.timerID
			return nil
		}); cerr != nil {
			_, cancelErr := cancelESMTimer(ctx, vt, st.timerID, 2)
			return st, esmJoinCompensation(cerr, cancelErr)
		}
	}
	return st, nil
}

func (p *Provider) updateLocalESMTimerState(ctx context.Context, st esmTimerState) error {
	return p.mutate(ctx, "esm.virtualTimers.restoreLocal", func() error {
		p.vtMu.Lock()
		defer p.vtMu.Unlock()
		if p.timers == nil {
			p.timers = make(map[string]esmTimerState)
		}
		if p.mappingTimers == nil {
			p.mappingTimers = make(map[string]string)
		}
		p.timers[st.timerID] = st
		p.mappingTimers[st.uuid] = st.timerID
		return nil
	})
}

func (p *Provider) recordESMHandled(ctx context.Context, key string, res virtualtime.WakeResult) error {
	if key == "" {
		return nil
	}
	return p.mutate(ctx, "esm.virtualWakes.record", func() error {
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
		for len(p.handledSeq) > maxESMHandled {
			oldest := p.handledSeq[0]
			p.handledSeq = p.handledSeq[1:]
			delete(p.handled, oldest)
		}
		return nil
	})
}

func esmWakeKey(wake virtualtime.WakeEvent) string {
	if wake.TimerID != "" {
		return wake.TimerID
	}
	if wake.WakeID != "" {
		return wake.SlotID + "|" + wake.WakeID + "|" + wake.LeaseToken
	}
	return ""
}

func (p *Provider) cachedESMHandled(key string) (virtualtime.WakeResult, bool) {
	if key == "" {
		return virtualtime.WakeResult{}, false
	}
	p.vtMu.Lock()
	defer p.vtMu.Unlock()
	res, ok := p.handled[key]
	return res, ok
}

func esmIncompleteWake(message string, cause error) virtualtime.WakeResult {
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

// SetEffectBoundary attaches or clears the virtual-time guard for ESM receiver
// state and tracked poll effects. A nil boundary preserves default behavior and
// falls back to the attached client's boundary, if any.
func (p *Provider) SetEffectBoundary(boundary *virtualtime.EffectBoundary) {
	p.vtMu.Lock()
	p.guard = boundary
	p.vtMu.Unlock()
}

// SetVirtualTimer attaches or clears the virtual-time timer client. Passing
// nil restores default wall-clock pollers.
func (p *Provider) SetVirtualTimer(client *virtualtime.Client) {
	if err := p.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("lambda esm: configure virtual timer rejected", "err", err)
	}
}

// SetVirtualTimerContext is the context-aware attach/reattach API. Idle
// attach/swap/cancel runs in an EffectBoundary.Idle transaction and rolls back
// registered/canceled timers on failure. During an active slot fence without a
// tracked context it returns a typed error without poisoning the slot.
func (p *Provider) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	var vt esmVirtualTimerClient
	if client != nil {
		vt = client
	}
	return p.setVirtualTimerClientContext(ctx, vt)
}

func (p *Provider) setVirtualTimerClientContext(ctx context.Context, client esmVirtualTimerClient) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := p.ensureFenceContext(ctx, "virtual timer attach"); err != nil {
		return err
	}
	if client != nil {
		if err := p.fenceContextAllowed(ctx, client.Boundary(), "virtual timer attach"); err != nil {
			return err
		}
	}
	reserve := p.currentBoundary()
	if reserve == nil && client != nil {
		reserve = client.Boundary()
	}
	run := func(idleCtx context.Context) error {
		old := p.virtualClient()
		if old == client {
			if client == nil {
				return nil
			}
			return p.reconcileVirtualTimersTx(idleCtx)
		}
		// Virtual mode never keeps wall pollers active; stop them before
		// installing virtual timers or swapping clients.
		if client != nil && old == nil {
			if err := p.stopAllDefaultPollers(idleCtx); err != nil {
				return err
			}
		}

		if old != nil && client != nil {
			oldStates := p.snapshotESMTimers()
			newStates := make(map[string]esmTimerState)
			var newRegistered []string
			for _, id := range sortedESMTimerIDs(oldStates) {
				st := oldStates[id]
				built, err := p.registerExistingESMTimer(idleCtx, client, st, false)
				if err != nil {
					var comp []error
					for _, nid := range newRegistered {
						_, cerr := cancelESMTimer(idleCtx, client, nid, 2)
						comp = append(comp, cerr)
					}
					return esmJoinCompensation(fmt.Errorf("lambda esm: register replacement timer: %w", err), comp...)
				}
				newStates[built.timerID] = built
				newRegistered = append(newRegistered, built.timerID)
			}
			var canceled []string
			for _, id := range sortedESMTimerIDs(oldStates) {
				if _, err := old.CancelTimer(idleCtx, id); err != nil {
					var comp []error
					for _, nid := range newRegistered {
						_, cerr := cancelESMTimer(idleCtx, client, nid, 2)
						comp = append(comp, cerr)
					}
					for _, cid := range canceled {
						restored, rerr := p.registerExistingESMTimer(idleCtx, old, oldStates[cid], false)
						comp = append(comp, rerr)
						if rerr == nil {
							comp = append(comp, p.updateLocalESMTimerState(idleCtx, restored))
						}
					}
					return esmJoinCompensation(fmt.Errorf("lambda esm: cancel old virtual timer %s: %w", id, err), comp...)
				}
				canceled = append(canceled, id)
			}
			if err := p.commitESMTimerSwap(idleCtx, client, newStates, true); err != nil {
				var comp []error
				for _, nid := range newRegistered {
					_, cerr := cancelESMTimer(idleCtx, client, nid, 2)
					comp = append(comp, cerr)
				}
				for _, cid := range canceled {
					restored, rerr := p.registerExistingESMTimer(idleCtx, old, oldStates[cid], false)
					comp = append(comp, rerr)
					if rerr == nil {
						comp = append(comp, p.updateLocalESMTimerState(idleCtx, restored))
					}
				}
				return esmJoinCompensation(err, comp...)
			}
			return nil
		}

		if old != nil && client == nil {
			oldStates := p.snapshotESMTimers()
			var canceled []string
			for _, id := range sortedESMTimerIDs(oldStates) {
				if _, err := old.CancelTimer(idleCtx, id); err != nil {
					var comp []error
					for _, cid := range canceled {
						restored, rerr := p.registerExistingESMTimer(idleCtx, old, oldStates[cid], false)
						comp = append(comp, rerr)
						if rerr == nil {
							comp = append(comp, p.updateLocalESMTimerState(idleCtx, restored))
						}
					}
					return esmJoinCompensation(fmt.Errorf("lambda esm: cancel virtual timer %s: %w", id, err), comp...)
				}
				canceled = append(canceled, id)
			}
			if err := p.commitESMTimerSwap(idleCtx, nil, make(map[string]esmTimerState), true); err != nil {
				var comp []error
				for _, cid := range canceled {
					restored, rerr := p.registerExistingESMTimer(idleCtx, old, oldStates[cid], false)
					comp = append(comp, rerr)
					if rerr == nil {
						comp = append(comp, p.updateLocalESMTimerState(idleCtx, restored))
					}
				}
				return esmJoinCompensation(err, comp...)
			}
			return nil
		}

		if err := p.commitESMTimerSwap(idleCtx, client, make(map[string]esmTimerState), true); err != nil {
			return err
		}
		if client != nil {
			return p.reconcileVirtualTimersTx(idleCtx)
		}
		return nil
	}
	err := error(nil)
	if reserve != nil {
		err = reserve.Idle(ctx, "esm.Provider.SetVirtualTimer", run)
	} else {
		err = run(ctx)
	}
	if err == nil && p.virtualClient() == nil {
		p.rehydrateDefaultPollers(ctx)
	}
	return err
}

func (p *Provider) commitESMTimerSwap(ctx context.Context, client esmVirtualTimerClient, states map[string]esmTimerState, resetHandled bool) error {
	if err := p.mutate(ctx, "esm.Provider.SetVirtualTimer", func() error {
		p.vtMu.Lock()
		defer p.vtMu.Unlock()
		mapping := make(map[string]string, len(states))
		for _, st := range states {
			mapping[st.uuid] = st.timerID
		}
		p.vt = client
		p.timers = states
		p.mappingTimers = mapping
		if resetHandled {
			p.handled = make(map[string]virtualtime.WakeResult)
			p.handledSeq = nil
		}
		return nil
	}); err != nil {
		return err
	}
	return nil
}

func (p *Provider) snapshotESMTimers() map[string]esmTimerState {
	p.vtMu.Lock()
	defer p.vtMu.Unlock()
	out := make(map[string]esmTimerState, len(p.timers))
	for id, st := range p.timers {
		out[id] = st
	}
	return out
}

func sortedESMTimerIDs(states map[string]esmTimerState) []string {
	ids := make([]string, 0, len(states))
	for id := range states {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// ReconcileVirtualTimers ensures every enabled ESM has one poll timer, adopts
// pending timers after restore/reconnect, and cancels timers for deleted or
// disabled mappings. It is idempotent and runs as an idle transaction unless
// invoked with a tracked slot context.
func (p *Provider) ReconcileVirtualTimers(ctx context.Context) error {
	if p.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		return p.reconcileVirtualTimersTx(ctx)
	}
	if err := p.ensureFenceContext(ctx, "virtual timer reconcile"); err != nil {
		return err
	}
	reserve := p.currentBoundary()
	if reserve == nil {
		return p.reconcileVirtualTimersTx(ctx)
	}
	return reserve.Idle(ctx, "esm.Provider.ReconcileVirtualTimers", func(idleCtx context.Context) error {
		return p.reconcileVirtualTimersTx(idleCtx)
	})
}

func (p *Provider) reconcileVirtualTimersTx(ctx context.Context) error {
	vt := p.virtualClient()
	if vt == nil {
		return nil
	}
	if err := p.ensureGuard(ctx, "esm.Provider.ReconcileVirtualTimers"); err != nil {
		return err
	}
	if !esmClientReady(vt) {
		return nil
	}
	entries, err := p.resources.List(ctx, "", "", esmResourceType, "")
	if err != nil {
		return fmt.Errorf("esm: reconcile list mappings: %w", err)
	}
	desired := make(map[string]EventSourceMapping)
	for _, entry := range entries {
		var m EventSourceMapping
		if json.Unmarshal(entry.Data, &m) != nil || m.UUID == "" {
			continue
		}
		m = p.restoreTransientFields(m)
		if m.State == ESMStateEnabled && m.Enabled {
			desired[m.UUID] = m
		}
	}

	oldStates := p.snapshotESMTimers()
	p.vtMu.Lock()
	oldMapping := make(map[string]string, len(p.mappingTimers))
	for uuid, id := range p.mappingTimers {
		oldMapping[uuid] = id
	}
	p.vtMu.Unlock()

	pendingFor := make(map[string]esmTimerState)
	pendingIDs := make(map[string]bool)
	for _, t := range vt.PendingTimers() {
		st, ok := esmStateFromTimer(t)
		if !ok {
			continue
		}
		pendingIDs[st.timerID] = true
		if prev, exists := pendingFor[st.uuid]; !exists || st.due.Before(prev.due) {
			pendingFor[st.uuid] = st
		}
	}

	newStates := make(map[string]esmTimerState)
	var newRegistered []string
	for uuid, mapping := range desired {
		if id := oldMapping[uuid]; id != "" {
			if st, ok := oldStates[id]; ok && st.uuid == uuid {
				newStates[st.timerID] = st
				delete(pendingFor, uuid)
				continue
			}
		}
		if cand, ok := pendingFor[uuid]; ok {
			newStates[cand.timerID] = cand
			delete(pendingFor, uuid)
			continue
		}
		// Newly discovered enabled mapping with no pending timer: schedule an
		// immediate poll at the current committed virtual instant.
		due := clock.Now().UTC()
		st := newESMTimerState(mapping, due, mapping.LastSequenceNumber, 0, 0, 0)
		built, rerr := p.registerExistingESMTimer(ctx, vt, st, false)
		if rerr != nil {
			var comp []error
			for _, nid := range newRegistered {
				_, cerr := cancelESMTimer(ctx, vt, nid, 2)
				comp = append(comp, cerr)
			}
			return esmJoinCompensation(fmt.Errorf("esm: reconcile register poll timer for %s: %w", uuid, rerr), comp...)
		}
		newStates[built.timerID] = built
		newRegistered = append(newRegistered, built.timerID)
	}

	// Cancel timers that are no longer desired or are duplicate extra pending
	// timers for the same mapping.
	cancelSet := make(map[string]bool)
	for id := range oldStates {
		if _, keep := newStates[id]; !keep {
			cancelSet[id] = true
		}
	}
	for id := range pendingIDs {
		if _, keep := newStates[id]; !keep {
			cancelSet[id] = true
		}
	}
	cancelIDs := make([]string, 0, len(cancelSet))
	for id := range cancelSet {
		cancelIDs = append(cancelIDs, id)
	}
	sort.Strings(cancelIDs)
	var canceledStates []esmTimerState
	for _, id := range cancelIDs {
		st, ok := oldStates[id]
		if !ok {
			// Pending timer not tracked locally: reconstruct enough to restore on
			// rollback if cancel fails.
			for _, t := range vt.PendingTimers() {
				if t.TimerID == id {
					if parsed, ok := esmStateFromTimer(t); ok {
						st = parsed
						ok = true
					}
					break
				}
			}
		}
		if _, err := vt.CancelTimer(ctx, id); err != nil {
			if _, tracked := virtualtime.SlotTokenFromContext(ctx); tracked &&
				(virtualtime.IsCode(err, virtualtime.CodeSlotFenced) || virtualtime.IsCode(err, virtualtime.CodeTimerLocked)) {
				continue
			}
			var comp []error
			for _, cst := range canceledStates {
				restored, rerr := p.registerExistingESMTimer(ctx, vt, cst, false)
				comp = append(comp, rerr)
				if rerr == nil {
					comp = append(comp, p.updateLocalESMTimerState(ctx, restored))
				}
			}
			for _, nid := range newRegistered {
				_, cerr := cancelESMTimer(ctx, vt, nid, 2)
				comp = append(comp, cerr)
			}
			return esmJoinCompensation(fmt.Errorf("esm: reconcile cancel poll timer %s: %w", id, err), comp...)
		}
		if ok {
			canceledStates = append(canceledStates, st)
		}
	}
	if err := p.commitESMTimerSwap(ctx, vt, newStates, false); err != nil {
		var comp []error
		for _, cst := range canceledStates {
			restored, rerr := p.registerExistingESMTimer(ctx, vt, cst, false)
			comp = append(comp, rerr)
			if rerr == nil {
				comp = append(comp, p.updateLocalESMTimerState(ctx, restored))
			}
		}
		for _, nid := range newRegistered {
			_, cerr := cancelESMTimer(ctx, vt, nid, 2)
			comp = append(comp, cerr)
		}
		return esmJoinCompensation(err, comp...)
	}
	return nil
}

func esmOutageBackoffDelay(n int) time.Duration {
	if n < 1 {
		n = 1
	}
	shift := n - 1
	if shift > 10 {
		shift = 10
	}
	d := outageBackoffMin << shift
	if d > outageBackoffMax {
		d = outageBackoffMax
	}
	return d
}

func (p *Provider) withNextPollDue(st esmTimerState, due time.Time) *esmTimerState {
	next := st
	next.due = due.UTC()
	next.timerID = esmPollTimerID(st.uuid, next.due)
	next.idempotencyKey = next.timerID + "/r"
	next.leaseToken = ""
	return &next
}

func (p *Provider) invokeTracked(ctx context.Context, target string, payload []byte) ([]byte, error) {
	var result []byte
	var invokeErr error
	if gerr := p.runTrackedEffect(ctx, "esm.invoke", func(ectx context.Context) error {
		result, invokeErr = p.invoker.InvokeInternal(ectx, target, payload)
		return nil
	}); gerr != nil {
		return nil, gerr
	}
	return result, invokeErr
}

// HandleVirtualWake executes one ESM poll iteration at the authority slot
// time, schedules the next poll/backoff timer, and acknowledges. Duplicate and
// stale wakes are idempotent no-ops.
func (p *Provider) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	p.wakeMu.Lock()
	defer p.wakeMu.Unlock()

	vt := p.virtualClient()
	if vt == nil {
		return esmIncompleteWake("lambda esm virtual timer client is not configured", nil), nil
	}
	if !esmClientReady(vt) {
		return esmIncompleteWake("lambda esm virtual timer client is not attached", nil), nil
	}
	key := esmWakeKey(wake)
	if rec, ok := p.cachedESMHandled(key); ok {
		return rec, nil
	}
	if err := p.ensureGuard(ctx, "esm.Provider.HandleVirtualWake"); err != nil {
		return esmIncompleteWake("lambda esm wake is not tracked", err), nil
	}

	st, tracked := p.esmTimerState(wake.TimerID)
	if !tracked {
		if adopted, ok := p.adoptPendingESMTimer(ctx, vt, wake.TimerID); ok {
			st = adopted
			tracked = true
		}
	}
	if !tracked {
		uuid, _, ok := parseESMTimerID(wake.TimerID)
		if !ok {
			return esmIncompleteWake("unknown lambda esm timer id "+wake.TimerID, nil), nil
		}
		p.vtMu.Lock()
		active := p.mappingTimers[uuid]
		p.vtMu.Unlock()
		if active == "" || active != wake.TimerID {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		return esmIncompleteWake("lambda esm timer state missing for "+wake.TimerID, nil), nil
	}
	if wake.LeaseToken != "" && st.leaseToken != "" && wake.LeaseToken != st.leaseToken {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	if !wake.DueTime.Time.IsZero() && !st.due.IsZero() && !wake.DueTime.Time.Equal(st.due) {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	// A stale occurrence for a mapping that has already advanced to another
	// timer id is an idempotent no-op.
	p.vtMu.Lock()
	active := p.mappingTimers[st.uuid]
	p.vtMu.Unlock()
	if active != "" && active != wake.TimerID {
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
	if !st.due.IsZero() && slotTime.Before(st.due) {
		slotTime = st.due
	}

	current, err := p.loadESM(ctx, st.uuid)
	if err != nil {
		// Deleted mapping: stale poll occurrence, no next timer.
		res := virtualtime.WakeResult{Result: virtualtime.AckOK}
		if cerr := p.commitESMTimerWake(ctx, st.timerID, nil, key, res); cerr != nil {
			return esmIncompleteWake("lambda esm: commit deleted mapping wake", cerr), nil
		}
		return res, nil
	}
	if current.State == ESMStateDisabled || current.State == ESMStateDeleting || !current.Enabled {
		res := virtualtime.WakeResult{Result: virtualtime.AckOK}
		if cerr := p.commitESMTimerWake(ctx, st.timerID, nil, key, res); cerr != nil {
			return esmIncompleteWake("lambda esm: commit disabled mapping wake", cerr), nil
		}
		return res, nil
	}

	pollCtx, cancel := p.boundedEffectContext(ctx)
	defer cancel()

	next, res, incomplete := p.virtualPollOnce(pollCtx, current, st, slotTime)
	if incomplete {
		_ = p.recordESMHandled(ctx, key, res)
		return res, nil
	}
	if pollCtx.Err() != nil {
		inc := esmIncompleteWake("lambda esm: poll did not settle before ack timeout", pollCtx.Err())
		_ = p.recordESMHandled(ctx, key, inc)
		return inc, nil
	}
	if next != nil {
		built, rerr := p.registerExistingESMTimer(ctx, vt, *next, false)
		if rerr != nil {
			inc := esmIncompleteWake("lambda esm: next poll timer registration failed", rerr)
			_ = p.recordESMHandled(ctx, key, inc)
			return inc, nil
		}
		*next = built
	}
	if next != nil {
		res.CascadedTimerIDs = []string{next.timerID}
	}
	if cerr := p.commitESMTimerWake(ctx, st.timerID, next, key, res); cerr != nil {
		var cancelErr error
		if next != nil {
			_, cancelErr = cancelESMTimer(ctx, vt, next.timerID, 2)
		}
		return esmIncompleteWake("lambda esm: commit poll wake state", esmJoinCompensation(cerr, cancelErr)), nil
	}
	return res, nil
}

func (p *Provider) esmTimerState(timerID string) (esmTimerState, bool) {
	p.vtMu.Lock()
	defer p.vtMu.Unlock()
	st, ok := p.timers[timerID]
	return st, ok
}

func (p *Provider) adoptPendingESMTimer(ctx context.Context, vt esmVirtualTimerClient, timerID string) (esmTimerState, bool) {
	for _, t := range vt.PendingTimers() {
		if t.TimerID != timerID {
			continue
		}
		st, ok := esmStateFromTimer(t)
		if !ok {
			return esmTimerState{}, false
		}
		if err := p.mutate(ctx, "esm.virtualTimers.adopt", func() error {
			p.vtMu.Lock()
			defer p.vtMu.Unlock()
			if p.timers == nil {
				p.timers = make(map[string]esmTimerState)
			}
			if p.mappingTimers == nil {
				p.mappingTimers = make(map[string]string)
			}
			p.timers[st.timerID] = st
			p.mappingTimers[st.uuid] = st.timerID
			return nil
		}); err != nil {
			return esmTimerState{}, false
		}
		return st, true
	}
	return esmTimerState{}, false
}

func (p *Provider) commitESMTimerWake(ctx context.Context, oldID string, next *esmTimerState, key string, res virtualtime.WakeResult) error {
	return p.mutate(ctx, "esm.Provider.HandleVirtualWake.commit", func() error {
		p.vtMu.Lock()
		defer p.vtMu.Unlock()
		if oldID != "" {
			if old, ok := p.timers[oldID]; ok {
				delete(p.timers, oldID)
				if p.mappingTimers[old.uuid] == oldID {
					delete(p.mappingTimers, old.uuid)
				}
			}
		}
		if next != nil && next.timerID != "" {
			if p.timers == nil {
				p.timers = make(map[string]esmTimerState)
			}
			if p.mappingTimers == nil {
				p.mappingTimers = make(map[string]string)
			}
			p.timers[next.timerID] = *next
			p.mappingTimers[next.uuid] = next.timerID
		}
		if key != "" {
			if p.handled == nil {
				p.handled = make(map[string]virtualtime.WakeResult)
			}
			if _, ok := p.handled[key]; !ok {
				p.handled[key] = res
				p.handledSeq = append(p.handledSeq, key)
				for len(p.handledSeq) > maxESMHandled {
					oldest := p.handledSeq[0]
					p.handledSeq = p.handledSeq[1:]
					delete(p.handled, oldest)
				}
			}
		}
		return nil
	})
}

func (p *Provider) virtualPollOnce(ctx context.Context, current EventSourceMapping, st esmTimerState, slotTime time.Time) (*esmTimerState, virtualtime.WakeResult, bool) {
	switch current.SourceType {
	case ESMSourceSQS:
		return p.virtualPollSQS(ctx, current, st, slotTime)
	case ESMSourceDynamoDBStreams:
		return p.virtualPollDynamoDBStreams(ctx, current, st, slotTime)
	default:
		return nil, esmIncompleteWake("lambda esm: unknown source type "+current.SourceType, nil), true
	}
}

func (p *Provider) persistESMTracked(ctx context.Context, current EventSourceMapping) (virtualtime.WakeResult, bool) {
	if perr := p.persistESM(ctx, current); perr != nil {
		if esmIncompleteErr(perr) {
			return esmIncompleteWake("lambda esm: persist mapping state is not tracked", perr), true
		}
		p.logger.Warn("esm: failed to persist mapping state", "uuid", current.UUID, "err", perr)
	}
	return virtualtime.WakeResult{}, false
}

func (p *Provider) virtualPollSQS(ctx context.Context, current EventSourceMapping, st esmTimerState, slotTime time.Time) (*esmTimerState, virtualtime.WakeResult, bool) {
	logger := p.logger.With("esm_uuid", current.UUID, "queue", current.QueueName, "function", current.FunctionName)
	batchSize := current.BatchSize
	if batchSize <= 0 {
		batchSize = 10
	}

	var messages []InternalMessage
	var recvErr error
	if gerr := p.runTrackedEffect(ctx, "esm.InternalReceive", func(ectx context.Context) error {
		// Virtual mode never long-polls: delivery/visibility timing is driven by
		// virtual timers and non-blocking receives at slot time.
		messages, recvErr = p.queueAPI.InternalReceive(ectx, current.EventSourceArn, batchSize, 0)
		return nil
	}); gerr != nil {
		return nil, esmIncompleteWake("lambda esm: SQS receive is not tracked", gerr), true
	}
	if recvErr != nil {
		if ctx.Err() != nil || esmIncompleteErr(recvErr) {
			return nil, esmIncompleteWake("lambda esm: SQS receive did not settle before ack timeout", recvErr), true
		}
		if model.IsOutage(recvErr) {
			st.queueOutage++
			if st.queueOutage == 1 {
				logger.Warn("esm: service unreachable, backing off and keeping the mapping enabled", "err", recvErr)
			}
			return p.withNextPollDue(st, slotTime.Add(esmOutageBackoffDelay(st.queueOutage))), virtualtime.WakeResult{Result: virtualtime.AckOK}, false
		}
		logger.Warn("esm: SQS receive error", "err", recvErr)
		current.ConsecutiveErrors++
		if current.ConsecutiveErrors >= maxConsecutiveErrors {
			logger.Error("esm: too many consecutive SQS errors, disabling ESM", "errors", current.ConsecutiveErrors)
			current.State = ESMStateDisabled
			current.StateTransitionReason = "PROBLEM"
			current.LastProcessingResult = "PROBLEM: " + recvErr.Error()
			if res, inc := p.persistESMTracked(ctx, current); inc {
				return nil, res, true
			}
			return nil, virtualtime.WakeResult{Result: virtualtime.AckOK}, false
		}
		if res, inc := p.persistESMTracked(ctx, current); inc {
			return nil, res, true
		}
		return p.withNextPollDue(st, slotTime.Add(sqsEmptyPollDelay)), virtualtime.WakeResult{Result: virtualtime.AckOK}, false
	}
	if st.queueOutage > 0 {
		logger.Info("esm: queue reachable again")
		st.queueOutage = 0
	}
	if len(messages) == 0 {
		return p.withNextPollDue(st, slotTime.Add(sqsEmptyPollDelay)), virtualtime.WakeResult{Result: virtualtime.AckOK}, false
	}

	filtered := applyESMFilterCriteria(messages, current.FilterCriteria)
	if len(filtered) == 0 {
		handles := make([]string, 0, len(messages))
		for _, m := range messages {
			handles = append(handles, m.ReceiptHandle)
		}
		if derr := p.deleteSQSBatchTracked(ctx, current.EventSourceArn, handles); derr != nil {
			if esmIncompleteErr(derr) {
				return nil, esmIncompleteWake("lambda esm: SQS delete is not tracked", derr), true
			}
			logger.Warn("esm: failed to delete filtered SQS messages", "err", derr)
		}
		return p.withNextPollDue(st, slotTime.Add(sqsEmptyPollDelay)), virtualtime.WakeResult{Result: virtualtime.AckOK}, false
	}

	succeeded, unreachable := p.processSQSBatch(ctx, filtered, current, 0)
	if ctx.Err() != nil {
		return nil, esmIncompleteWake("lambda esm: SQS poll did not settle before ack timeout", ctx.Err()), true
	}
	if unreachable != nil {
		if ctx.Err() != nil || esmIncompleteErr(unreachable) {
			return nil, esmIncompleteWake("lambda esm: Lambda invocation did not settle before ack timeout", unreachable), true
		}
		if model.IsOutage(unreachable) {
			st.fnOutage++
			if st.fnOutage == 1 {
				logger.Warn("esm: service unreachable, backing off and keeping the mapping enabled", "err", unreachable)
			}
			return p.withNextPollDue(st, slotTime.Add(esmOutageBackoffDelay(st.fnOutage))), virtualtime.WakeResult{Result: virtualtime.AckOK}, false
		}
		return nil, esmIncompleteWake("lambda esm: Lambda invocation failed", unreachable), true
	}
	if st.fnOutage > 0 {
		logger.Info("esm: function reachable again")
		st.fnOutage = 0
	}
	if succeeded {
		handles := make([]string, 0, len(filtered))
		for _, m := range filtered {
			handles = append(handles, m.ReceiptHandle)
		}
		if derr := p.deleteSQSBatchTracked(ctx, current.EventSourceArn, handles); derr != nil {
			if esmIncompleteErr(derr) {
				return nil, esmIncompleteWake("lambda esm: SQS delete is not tracked", derr), true
			}
			logger.Warn("esm: failed to delete SQS messages after successful invocation", "err", derr)
		}
		current.ConsecutiveErrors = 0
		current.LastProcessingResult = "OK"
	} else {
		current.ConsecutiveErrors++
		current.LastProcessingResult = "PROBLEM: Lambda invocation failed"
		if current.ConsecutiveErrors >= maxConsecutiveErrors {
			logger.Error("esm: too many consecutive Lambda errors, disabling ESM", "errors", current.ConsecutiveErrors)
			current.State = ESMStateDisabled
			current.StateTransitionReason = "PROBLEM"
		}
	}
	if res, inc := p.persistESMTracked(ctx, current); inc {
		return nil, res, true
	}
	if current.State == ESMStateDisabled {
		return nil, virtualtime.WakeResult{Result: virtualtime.AckOK}, false
	}
	return p.withNextPollDue(st, slotTime.Add(sqsEmptyPollDelay)), virtualtime.WakeResult{Result: virtualtime.AckOK}, false
}

func (p *Provider) deleteSQSBatchTracked(ctx context.Context, queueArn string, handles []string) error {
	if len(handles) == 0 {
		return nil
	}
	var delErr error
	if gerr := p.runTrackedEffect(ctx, "esm.InternalDeleteBatch", func(ectx context.Context) error {
		delErr = p.queueAPI.InternalDeleteBatch(ectx, queueArn, handles)
		return nil
	}); gerr != nil {
		return gerr
	}
	return delErr
}

func (p *Provider) virtualPollDynamoDBStreams(ctx context.Context, current EventSourceMapping, st esmTimerState, slotTime time.Time) (*esmTimerState, virtualtime.WakeResult, bool) {
	logger := p.logger.With("esm_uuid", current.UUID, "table", current.TableName, "function", current.FunctionName)

	var info streamstore.StreamInfo
	var hasInfo bool
	var serr error
	if gerr := p.runTrackedEffect(ctx, "esm.GetStreamInfo", func(ectx context.Context) error {
		info, hasInfo, serr = p.streamStore.GetStreamInfo(ectx, current.TableName)
		return nil
	}); gerr != nil {
		return nil, esmIncompleteWake("lambda esm: stream info read is not tracked", gerr), true
	}
	if serr != nil {
		if ctx.Err() != nil || esmIncompleteErr(serr) {
			return nil, esmIncompleteWake("lambda esm: stream info read did not settle before ack timeout", serr), true
		}
		if model.IsOutage(serr) {
			st.streamOutage++
			if st.streamOutage == 1 {
				logger.Warn("esm: service unreachable, backing off and keeping the mapping enabled", "err", serr)
			}
			return p.withNextPollDue(st, slotTime.Add(esmOutageBackoffDelay(st.streamOutage))), virtualtime.WakeResult{Result: virtualtime.AckOK}, false
		}
		logger.Warn("esm: reading the DynamoDB stream failed", "err", serr)
		return p.withNextPollDue(st, slotTime.Add(sqsEmptyPollDelay)), virtualtime.WakeResult{Result: virtualtime.AckOK}, false
	}
	if !hasInfo || !info.Enabled {
		return p.withNextPollDue(st, slotTime.Add(sqsEmptyPollDelay)), virtualtime.WakeResult{Result: virtualtime.AckOK}, false
	}

	batchSize := current.BatchSize
	if batchSize <= 0 {
		batchSize = 100
	}
	cursor := st.cursor
	if cursor == 0 && current.LastSequenceNumber != 0 {
		cursor = current.LastSequenceNumber
	}

	var records []streamstore.Record
	var rerr error
	if gerr := p.runTrackedEffect(ctx, "esm.GetRecords", func(ectx context.Context) error {
		records, _, rerr = p.streamStore.GetRecords(ectx, current.TableName, cursor)
		return nil
	}); gerr != nil {
		return nil, esmIncompleteWake("lambda esm: stream records read is not tracked", gerr), true
	}
	if rerr != nil {
		if ctx.Err() != nil || esmIncompleteErr(rerr) {
			return nil, esmIncompleteWake("lambda esm: stream records read did not settle before ack timeout", rerr), true
		}
		if model.IsOutage(rerr) {
			st.streamOutage++
			if st.streamOutage == 1 {
				logger.Warn("esm: service unreachable, backing off and keeping the mapping enabled", "err", rerr)
			}
			return p.withNextPollDue(st, slotTime.Add(esmOutageBackoffDelay(st.streamOutage))), virtualtime.WakeResult{Result: virtualtime.AckOK}, false
		}
		logger.Warn("esm: reading the DynamoDB stream failed", "err", rerr)
		return p.withNextPollDue(st, slotTime.Add(sqsEmptyPollDelay)), virtualtime.WakeResult{Result: virtualtime.AckOK}, false
	}
	if len(records) == 0 {
		return p.withNextPollDue(st, slotTime.Add(sqsEmptyPollDelay)), virtualtime.WakeResult{Result: virtualtime.AckOK}, false
	}
	if st.streamOutage > 0 {
		logger.Info("esm: service reachable again")
		st.streamOutage = 0
	}

	batch := records
	if len(batch) > batchSize {
		batch = batch[:batchSize]
	}
	payload := buildDynamoDBStreamsEventPayload(batch, current.EventSourceArn, current.Cloud, current.Region)

	var result []byte
	var invokeErr error
	if gerr := p.runTrackedEffect(ctx, "esm.invoke", func(ectx context.Context) error {
		result, invokeErr = p.invoker.InvokeInternal(ectx, invokerTarget(current), payload)
		return nil
	}); gerr != nil {
		return nil, esmIncompleteWake("lambda esm: Lambda invocation is not tracked", gerr), true
	}
	if invokeErr != nil {
		if ctx.Err() != nil || esmIncompleteErr(invokeErr) {
			return nil, esmIncompleteWake("lambda esm: Lambda invocation did not settle before ack timeout", invokeErr), true
		}
		if model.IsOutage(invokeErr) {
			st.streamOutage++
			if st.streamOutage == 1 {
				logger.Warn("esm: service unreachable, backing off and keeping the mapping enabled", "err", invokeErr)
			}
			return p.withNextPollDue(st, slotTime.Add(esmOutageBackoffDelay(st.streamOutage))), virtualtime.WakeResult{Result: virtualtime.AckOK}, false
		}
		logger.Warn("esm: Lambda invocation failed for DDB stream", "err", invokeErr)
		p.sendToFailureDestination(ctx, current, nil, invokeErr)
		if ctx.Err() != nil {
			return nil, esmIncompleteWake("lambda esm: DDB failure destination did not settle before ack timeout", ctx.Err()), true
		}
		current.ConsecutiveErrors++
		current.LastProcessingResult = "PROBLEM: " + invokeErr.Error()
		if current.ConsecutiveErrors >= maxConsecutiveErrors {
			logger.Error("esm: too many consecutive Lambda errors, disabling DDB Streams ESM", "errors", current.ConsecutiveErrors)
			current.State = ESMStateDisabled
			current.StateTransitionReason = "PROBLEM"
			if res, inc := p.persistESMTracked(ctx, current); inc {
				return nil, res, true
			}
			return nil, virtualtime.WakeResult{Result: virtualtime.AckOK}, false
		}
		if res, inc := p.persistESMTracked(ctx, current); inc {
			return nil, res, true
		}
		return p.withNextPollDue(st, slotTime.Add(sqsEmptyPollDelay)), virtualtime.WakeResult{Result: virtualtime.AckOK}, false
	}

	p.sendToSuccessDestinationPayload(ctx, current, result)
	if ctx.Err() != nil {
		return nil, esmIncompleteWake("lambda esm: DDB success destination did not settle before ack timeout", ctx.Err()), true
	}
	last := batch[len(batch)-1]
	st.cursor = last.SequenceNumber
	current.LastSequenceNumber = st.cursor
	current.ConsecutiveErrors = 0
	current.LastProcessingResult = "OK"
	if res, inc := p.persistESMTracked(ctx, current); inc {
		return nil, res, true
	}
	return p.withNextPollDue(st, slotTime.Add(sqsEmptyPollDelay)), virtualtime.WakeResult{Result: virtualtime.AckOK}, false
}

func (p *Provider) ensureMappingTimer(ctx context.Context, esm EventSourceMapping) error {
	vt := p.virtualClient()
	if vt == nil {
		if clock.IsVirtualClockInstalled() {
			return errors.New("lambda esm: virtual timer client is not configured")
		}
		return nil
	}
	if !esmClientReady(vt) {
		return nil
	}
	p.vtMu.Lock()
	existing := p.mappingTimers[esm.UUID]
	_, ok := p.timers[existing]
	p.vtMu.Unlock()
	if ok {
		return nil
	}
	due := clock.Now().UTC()
	st := newESMTimerState(esm, due, esm.LastSequenceNumber, 0, 0, 0)
	_, err := p.registerExistingESMTimer(ctx, vt, st, true)
	return err
}

func (p *Provider) cancelMappingTimer(ctx context.Context, uuid string) error {
	vt := p.virtualClient()
	if vt == nil {
		return nil
	}
	states := make(map[string]esmTimerState)
	p.vtMu.Lock()
	for id, st := range p.timers {
		if st.uuid == uuid || strings.HasPrefix(id, esmTimerPrefix+uuid+"/") {
			states[id] = st
		}
	}
	p.vtMu.Unlock()
	if esmClientReady(vt) {
		for _, t := range vt.PendingTimers() {
			if !strings.HasPrefix(t.TimerID, esmTimerPrefix+uuid+"/") {
				continue
			}
			if _, ok := states[t.TimerID]; ok {
				continue
			}
			if st, ok := esmStateFromTimer(t); ok {
				states[st.timerID] = st
			}
		}
	}
	var canceled []esmTimerState
	for _, id := range sortedESMTimerIDs(states) {
		if _, err := vt.CancelTimer(ctx, id); err != nil {
			var comp []error
			for _, st := range canceled {
				restored, rerr := p.registerExistingESMTimer(ctx, vt, st, false)
				comp = append(comp, rerr)
				if rerr == nil {
					comp = append(comp, p.updateLocalESMTimerState(ctx, restored))
				}
			}
			return esmJoinCompensation(err, comp...)
		}
		canceled = append(canceled, states[id])
	}
	if err := p.mutate(ctx, "esm.Provider.cancelMappingTimer", func() error {
		p.vtMu.Lock()
		defer p.vtMu.Unlock()
		for id, st := range p.timers {
			if st.uuid == uuid || strings.HasPrefix(id, esmTimerPrefix+uuid+"/") {
				delete(p.timers, id)
			}
		}
		delete(p.mappingTimers, uuid)
		for key := range p.handled {
			if strings.HasPrefix(key, esmTimerPrefix+uuid+"/") {
				delete(p.handled, key)
			}
		}
		seq := p.handledSeq[:0]
		for _, key := range p.handledSeq {
			if _, ok := p.handled[key]; ok {
				seq = append(seq, key)
			}
		}
		p.handledSeq = seq
		return nil
	}); err != nil {
		var comp []error
		for _, st := range canceled {
			restored, rerr := p.registerExistingESMTimer(ctx, vt, st, false)
			comp = append(comp, rerr)
			if rerr == nil {
				comp = append(comp, p.updateLocalESMTimerState(ctx, restored))
			}
		}
		return esmJoinCompensation(err, comp...)
	}
	return nil
}

func (p *Provider) stopAllDefaultPollers(ctx context.Context) error {
	return p.mutate(ctx, "esm.Provider.stopAllDefaultPollers", func() error {
		p.esmMu.Lock()
		defer p.esmMu.Unlock()
		for _, poller := range p.esmPollers {
			poller.cancel()
		}
		p.esmPollers = make(map[string]*esmPoller)
		return nil
	})
}

func (p *Provider) mappingTimerStates(uuid string) []esmTimerState {
	p.vtMu.Lock()
	defer p.vtMu.Unlock()
	var out []esmTimerState
	for _, st := range p.timers {
		if st.uuid == uuid {
			out = append(out, st)
		}
	}
	return out
}

// ResetVirtualState cancels all authority-dispatched ESM poll timers and clears
// local timer, mapping, handled-wake, and fresh-idempotency state. Cancellation
// is transactional: failures restore already-canceled timers and leave local
// state intact, returning the error.
func (p *Provider) ResetVirtualState(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	p.wakeMu.Lock()
	defer p.wakeMu.Unlock()
	oldStates := p.snapshotESMTimers()
	if len(oldStates) == 0 {
		if err := p.mutate(ctx, "esm.Provider.ResetVirtualState", func() error {
			p.vtMu.Lock()
			defer p.vtMu.Unlock()
			p.timers = make(map[string]esmTimerState)
			p.mappingTimers = make(map[string]string)
			p.handled = make(map[string]virtualtime.WakeResult)
			p.handledSeq = nil
			return nil
		}); err != nil {
			return err
		}
		return nil
	}
	return p.withIdle(ctx, "esm.Provider.ResetVirtualState", func(idleCtx context.Context) error {
		if err := p.ensureGuard(idleCtx, "esm.Provider.ResetVirtualState"); err != nil {
			return err
		}
		vt := p.virtualClient()
		ids := sortedESMTimerIDs(oldStates)
		restoreCanceled := func(canceled []esmTimerState) error {
			if vt == nil {
				return nil
			}
			var errs []error
			for i := len(canceled) - 1; i >= 0; i-- {
				st := canceled[i]
				restored, rerr := p.registerExistingESMTimer(idleCtx, vt, st, false)
				if rerr != nil {
					errs = append(errs, fmt.Errorf("lambda esm: restore timer %s: %w", st.timerID, rerr))
					continue
				}
				if lerr := p.updateLocalESMTimerState(idleCtx, restored); lerr != nil {
					errs = append(errs, fmt.Errorf("lambda esm: restore local timer %s: %w", st.timerID, lerr))
				}
			}
			return errors.Join(errs...)
		}
		var canceled []esmTimerState
		for _, id := range ids {
			if vt == nil {
				continue
			}
			if _, err := cancelESMTimer(idleCtx, vt, id, 2); err != nil {
				return errors.Join(fmt.Errorf("lambda esm: reset cancel virtual timer %s: %w", id, err), restoreCanceled(canceled))
			}
			canceled = append(canceled, oldStates[id])
		}
		if err := p.mutate(idleCtx, "esm.Provider.ResetVirtualState", func() error {
			p.vtMu.Lock()
			defer p.vtMu.Unlock()
			p.timers = make(map[string]esmTimerState)
			p.mappingTimers = make(map[string]string)
			p.handled = make(map[string]virtualtime.WakeResult)
			p.handledSeq = nil
			p.idemSeq.Add(1)
			return nil
		}); err != nil {
			return errors.Join(err, restoreCanceled(canceled))
		}
		return nil
	})
}
