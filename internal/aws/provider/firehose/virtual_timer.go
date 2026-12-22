package firehose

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

// Firehose virtual-time flush timer identity. Each occurrence carries the due
// instant in the timer id so a dispatched timer remains unique until its wake
// is acknowledged while the next occurrence uses a fresh id.
const (
	firehoseTimerOwnerID = "aws-firehose"
	firehoseTimerKind    = "firehose-flush"
	firehoseTimerPrefix  = "aws-firehose/flush/"
	maxHandledWakes      = 1024
)

type firehoseTimerState struct {
	timerID        string
	idempotencyKey string
	due            time.Time
	leaseToken     string
	account        string
	region         string
	stream         string
	streamKey      string
}

type firehoseTimerPayload struct {
	Account  string    `json:"account"`
	Region   string    `json:"region"`
	Stream   string    `json:"stream"`
	DueTime  time.Time `json:"dueTime"`
	Interval int64     `json:"intervalSeconds"`
}

func (p *Provider) virtualClient() *virtualtime.Client {
	p.vtMu.Lock()
	defer p.vtMu.Unlock()
	return p.vt
}

func (p *Provider) currentBoundary() *virtualtime.EffectBoundary {
	if p.guard != nil {
		return p.guard
	}
	if vt := p.virtualClient(); vt != nil {
		return vt.Boundary()
	}
	return nil
}

// mutate routes internal buffer/timer state mutations through the optional
// virtual-time effect boundary. A nil guard preserves default behavior.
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

// effect routes a tracked side effect (the S3 flush write) through the optional
// virtual-time effect boundary. A nil guard preserves default behavior.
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

func (p *Provider) withIdle(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if b := p.currentBoundary(); b != nil {
		return b.Idle(ctx, name, fn)
	}
	return fn(ctx)
}

func (p *Provider) withIdleOrGuard(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		if b := p.currentBoundary(); b != nil && !b.Fenced() {
			return b.Idle(ctx, name, fn)
		}
	}
	return fn(ctx)
}

func (p *Provider) ensureGuard(ctx context.Context, name string) error {
	return p.mutate(ctx, name, func() error { return nil })
}

// boundedEffectContext bounds a tracked external effect strictly below the
// authority AckTimeout so a slow flush write cannot block the wake past the
// acknowledgement window. Outside a wake/slot it returns ctx unchanged.
func (p *Provider) boundedEffectContext(ctx context.Context) (context.Context, context.CancelFunc) {
	noop := func() {}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return ctx, noop
	}
	vt := p.virtualClient()
	if vt == nil {
		return ctx, noop
	}
	lim := vt.EffectiveLimits().WithDefaults()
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
	// Intentional real-time wait: external S3 flush I/O bound below AckTimeout.
	return context.WithTimeout(ctx, bound)
}

func fenceContextAllowed(ctx context.Context, b *virtualtime.EffectBoundary, op string) error {
	if b == nil || !b.Fenced() {
		return nil
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"firehose: "+op+" rejected while virtual-time slot fence is active without a tracked slot context")
	}
	if virtualtime.WakeTokenFromContext(ctx) == "" && virtualtime.DrainTokenFromContext(ctx) == "" {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"firehose: "+op+" rejected while virtual-time slot fence is active without a wake or drain token")
	}
	return nil
}

func (p *Provider) ensureFenceContext(ctx context.Context, op string) error {
	return fenceContextAllowed(ctx, p.currentBoundary(), op)
}

func streamTimerKey(account, region, stream string) string {
	return account + ":" + region + ":" + stream
}

func firehoseBaseTimerID(account, region, stream string) string {
	return firehoseTimerPrefix + account + "/" + region + "/" + stream
}

func firehoseOccurrenceTimerID(account, region, stream string, due time.Time) string {
	return firehoseBaseTimerID(account, region, stream) + "/" + strconv.FormatInt(due.UTC().UnixNano(), 10)
}

func parseFirehoseTimerID(id string) (account, region, stream string, due time.Time, ok bool) {
	if !strings.HasPrefix(id, firehoseTimerPrefix) {
		return "", "", "", time.Time{}, false
	}
	rest := strings.TrimPrefix(id, firehoseTimerPrefix)
	parts := strings.Split(rest, "/")
	if len(parts) != 4 {
		return "", "", "", time.Time{}, false
	}
	nanos, err := strconv.ParseInt(parts[3], 10, 64)
	if err != nil || nanos <= 0 {
		return "", "", "", time.Time{}, false
	}
	return parts[0], parts[1], parts[2], time.Unix(0, nanos).UTC(), true
}

func streamKeyFromTimer(t firehoseTimerState) string {
	return bufferKey(t.account, t.region, t.stream)
}

func (p *Provider) buildFirehoseTimerRequest(ctx context.Context, account, region, stream string, due time.Time, timerID string) (virtualtime.TimerRegisterRequest, firehoseTimerState, error) {
	due = due.UTC()
	payload, err := json.Marshal(firehoseTimerPayload{
		Account:  account,
		Region:   region,
		Stream:   stream,
		DueTime:  due,
		Interval: int64(flushInterval / time.Second),
	})
	if err != nil {
		return virtualtime.TimerRegisterRequest{}, firehoseTimerState{}, err
	}
	var gen uint64
	if err := p.mutate(ctx, "firehose.Provider.timerGen", func() error {
		p.vtMu.Lock()
		p.timerGen++
		gen = p.timerGen
		p.vtMu.Unlock()
		return nil
	}); err != nil {
		return virtualtime.TimerRegisterRequest{}, firehoseTimerState{}, err
	}
	idem := fmt.Sprintf("%s/g%d", timerID, gen)
	st := firehoseTimerState{
		timerID:        timerID,
		idempotencyKey: idem,
		due:            due,
		account:        account,
		region:         region,
		stream:         stream,
		streamKey:      streamTimerKey(account, region, stream),
	}
	req := virtualtime.TimerRegisterRequest{
		TimerID:        timerID,
		IdempotencyKey: idem,
		OwnerID:        firehoseTimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(due),
		Kind:           firehoseTimerKind,
		Payload:        payload,
	}
	return req, st, nil
}

func validateFirehoseTimerResponse(st firehoseTimerState, resp *virtualtime.TimerRegisterResponse) (firehoseTimerState, error) {
	if resp == nil {
		return st, errors.New("firehose: virtual timer registration returned no response")
	}
	if resp.Timer.State != "" && resp.Timer.State != "pending" {
		return st, fmt.Errorf("firehose: virtual timer %s registered in state %q", st.timerID, resp.Timer.State)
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

func (p *Provider) registerFirehoseTimer(ctx context.Context, vt *virtualtime.Client, st firehoseTimerState) (firehoseTimerState, error) {
	if vt == nil {
		return st, nil
	}
	if !vt.Attached() {
		return st, fmt.Errorf("firehose: virtual timer client is not attached")
	}
	req, _, err := p.buildFirehoseTimerRequest(ctx, st.account, st.region, st.stream, st.due, st.timerID)
	if err != nil {
		return st, err
	}
	// Always use the generation-based fresh idempotency key from build; reusing
	// a canceled timer's old idempotency key returns its terminal view.
	st.idempotencyKey = req.IdempotencyKey
	resp, err := vt.RegisterTimer(ctx, req)
	if err != nil {
		return st, err
	}
	st, err = validateFirehoseTimerResponse(st, resp)
	if err != nil {
		return st, err
	}
	if err := p.mutate(ctx, "firehose.Provider.virtualTimers.record", func() error {
		p.vtMu.Lock()
		defer p.vtMu.Unlock()
		if p.timers == nil {
			p.timers = make(map[string]firehoseTimerState)
		}
		if p.streamTimers == nil {
			p.streamTimers = make(map[string]string)
		}
		p.timers[st.timerID] = st
		p.streamTimers[st.streamKey] = st.timerID
		return nil
	}); err != nil {
		_, _ = cancelFirehoseTimer(ctx, vt, st.timerID, 2)
		return st, err
	}
	return st, nil
}

func cancelFirehoseTimer(ctx context.Context, vt *virtualtime.Client, timerID string, attempts int) (*virtualtime.TimerCancelResponse, error) {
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

func (p *Provider) dropStreamTimerLocal(ctx context.Context, streamKey, timerID string) error {
	return p.mutate(ctx, "firehose.Provider.virtualTimers.drop", func() error {
		p.vtMu.Lock()
		defer p.vtMu.Unlock()
		if timerID != "" {
			delete(p.timers, timerID)
			if p.streamTimers[streamKey] == timerID {
				delete(p.streamTimers, streamKey)
			}
		} else if id := p.streamTimers[streamKey]; id != "" {
			delete(p.timers, id)
			delete(p.streamTimers, streamKey)
		}
		return nil
	})
}

func (p *Provider) streamTimerIDLocal(streamKey string) string {
	p.vtMu.Lock()
	defer p.vtMu.Unlock()
	return p.streamTimers[streamKey]
}

func (p *Provider) recordHandled(ctx context.Context, key string, res virtualtime.WakeResult) error {
	return p.mutate(ctx, "firehose.Provider.virtualWakes.record", func() error {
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
		for len(p.handledSeq) > maxHandledWakes {
			oldest := p.handledSeq[0]
			p.handledSeq = p.handledSeq[1:]
			delete(p.handled, oldest)
		}
		return nil
	})
}

func firehoseWakeKey(wake virtualtime.WakeEvent) string {
	if wake.WakeID != "" {
		return wake.SlotID + "|" + wake.WakeID + "|" + wake.TimerID + "|" + wake.LeaseToken
	}
	return wake.SlotID + "|" + wake.TimerID + "|" + wake.LeaseToken + "|" + wake.DueTime.UTC().Format(time.RFC3339Nano)
}

func incompleteFirehoseWake(message string, cause error) virtualtime.WakeResult {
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

// SetEffectBoundary attaches or clears the virtual-time guard for provider
// internal buffer and timer state. A nil boundary preserves default behavior.
func (p *Provider) SetEffectBoundary(boundary *virtualtime.EffectBoundary) {
	p.guard = boundary
}

// SetVirtualTimer attaches or clears the virtual-time timer client. A nil
// client restores default wall-clock flusher behavior.
func (p *Provider) SetVirtualTimer(client *virtualtime.Client) {
	if err := p.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("firehose: configure virtual timer rejected", "err", err)
	}
}

// SetVirtualTimerContext is the context-aware attach/reattach API. Passing nil
// switches back to default wall-clock behavior. It rejects mutation during an
// active slot fence without poisoning the tracker.
func (p *Provider) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := p.ensureFenceContext(ctx, "virtual timer attach"); err != nil {
		return err
	}
	if client != nil {
		if err := fenceContextAllowed(ctx, client.Boundary(), "virtual timer attach"); err != nil {
			return err
		}
	}
	return p.withIdle(ctx, "firehose.Provider.SetVirtualTimer", func(idleCtx context.Context) error {
		if err := p.ensureGuard(idleCtx, "firehose.Provider.SetVirtualTimer"); err != nil {
			return err
		}
		p.vtMu.Lock()
		old := p.vt
		var oldIDs []string
		if old != nil && old != client {
			for id := range p.timers {
				oldIDs = append(oldIDs, id)
			}
		}
		p.vtMu.Unlock()
		if old != client {
			for _, id := range oldIDs {
				if old != nil {
					_, _ = cancelFirehoseTimer(idleCtx, old, id, 2)
				}
			}
			if err := p.mutate(idleCtx, "firehose.Provider.SetVirtualTimer", func() error {
				p.vtMu.Lock()
				defer p.vtMu.Unlock()
				p.vt = client
				p.timers = make(map[string]firehoseTimerState)
				p.streamTimers = make(map[string]string)
				p.handled = make(map[string]virtualtime.WakeResult)
				p.handledSeq = nil
				p.timerGen = 0
				return nil
			}); err != nil {
				return err
			}
		}
		if client != nil {
			return p.reconcileVirtualTimersTx(idleCtx)
		}
		return nil
	})
}

func (p *Provider) findPendingManagedTimer(vt *virtualtime.Client) (firehoseTimerState, bool) {
	var best firehoseTimerState
	found := false
	for _, t := range vt.PendingTimers() {
		if t.OwnerID != firehoseTimerOwnerID {
			continue
		}
		if t.Kind != "" && t.Kind != firehoseTimerKind {
			continue
		}
		if !strings.HasPrefix(t.TimerID, firehoseTimerPrefix) {
			continue
		}
		if t.State != "" && t.State != "pending" {
			continue
		}
		acct, reg, stream, due, ok := parseFirehoseTimerID(t.TimerID)
		if !ok {
			continue
		}
		if len(t.Payload) > 0 {
			var pl firehoseTimerPayload
			if json.Unmarshal(t.Payload, &pl) == nil && pl.Account != "" && pl.Stream != "" {
				acct, reg, stream = pl.Account, pl.Region, pl.Stream
				if !pl.DueTime.IsZero() {
					due = pl.DueTime.UTC()
				}
			}
		}
		st := firehoseTimerState{
			timerID:        t.TimerID,
			idempotencyKey: t.IdempotencyKey,
			due:            due,
			leaseToken:     t.LeaseToken,
			account:        acct,
			region:         reg,
			stream:         stream,
			streamKey:      streamTimerKey(acct, reg, stream),
		}
		if !found || due.Before(best.due) {
			best = st
			found = true
		}
	}
	return best, found
}

// ReconcileVirtualTimers registers a flush timer for every delivery stream that
// has no tracked timer and adopts existing pending owner timers after reconnect.
func (p *Provider) ReconcileVirtualTimers(ctx context.Context) error {
	if p.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := p.ensureFenceContext(ctx, "virtual timer reconcile"); err != nil {
		return err
	}
	return p.withIdle(ctx, "firehose.Provider.ReconcileVirtualTimers", func(idleCtx context.Context) error {
		return p.reconcileVirtualTimersTx(idleCtx)
	})
}

func (p *Provider) reconcileVirtualTimersTx(ctx context.Context) error {
	vt := p.virtualClient()
	if vt == nil {
		return nil
	}
	if err := p.ensureGuard(ctx, "firehose.Provider.ReconcileVirtualTimers"); err != nil {
		return err
	}
	entries, err := p.resources.List(ctx, "", "", rtDeliveryStream, "")
	if err != nil {
		return fmt.Errorf("firehose: reconcile list streams: %w", err)
	}
	for _, entry := range entries {
		var s deliveryStream
		if err := json.Unmarshal(entry.Data, &s); err != nil || s.Name == "" {
			continue
		}
		account, region := entry.Account, entry.Region
		if account == "" {
			account = "000000000000"
		}
		if region == "" {
			region = "us-east-1"
		}
		key := streamTimerKey(account, region, s.Name)
		p.vtMu.Lock()
		existing := p.streamTimers[key]
		_, hasLocal := p.timers[existing]
		p.vtMu.Unlock()
		if hasLocal {
			continue
		}
		if cand, ok := p.findPendingManagedTimerFor(vt, key); ok {
			if err := p.mutate(ctx, "firehose.Provider.ReconcileVirtualTimers.adopt", func() error {
				p.vtMu.Lock()
				defer p.vtMu.Unlock()
				if p.timers == nil {
					p.timers = make(map[string]firehoseTimerState)
				}
				if p.streamTimers == nil {
					p.streamTimers = make(map[string]string)
				}
				p.timers[cand.timerID] = cand
				p.streamTimers[key] = cand.timerID
				return nil
			}); err != nil {
				return err
			}
			continue
		}
		if !vt.Attached() {
			return nil
		}
		due := clock.Now().UTC().Add(flushInterval)
		timerID := firehoseOccurrenceTimerID(account, region, s.Name, due)
		st := firehoseTimerState{
			timerID:        timerID,
			idempotencyKey: fmt.Sprintf("%s/r", timerID),
			due:            due,
			account:        account,
			region:         region,
			stream:         s.Name,
			streamKey:      key,
		}
		if _, err := p.registerFirehoseTimer(ctx, vt, st); err != nil {
			return fmt.Errorf("firehose: reconcile register timer for %s: %w", s.Name, err)
		}
	}
	return nil
}

func (p *Provider) findPendingManagedTimerFor(vt *virtualtime.Client, streamKey string) (firehoseTimerState, bool) {
	var best firehoseTimerState
	found := false
	for _, t := range vt.PendingTimers() {
		if t.OwnerID != firehoseTimerOwnerID {
			continue
		}
		if t.Kind != "" && t.Kind != firehoseTimerKind {
			continue
		}
		if !strings.HasPrefix(t.TimerID, firehoseTimerPrefix) {
			continue
		}
		if t.State != "" && t.State != "pending" {
			continue
		}
		acct, reg, stream, due, ok := parseFirehoseTimerID(t.TimerID)
		if !ok {
			continue
		}
		if len(t.Payload) > 0 {
			var pl firehoseTimerPayload
			if json.Unmarshal(t.Payload, &pl) == nil && pl.Account != "" && pl.Stream != "" {
				acct, reg, stream = pl.Account, pl.Region, pl.Stream
				if !pl.DueTime.IsZero() {
					due = pl.DueTime.UTC()
				}
			}
		}
		if streamTimerKey(acct, reg, stream) != streamKey {
			continue
		}
		st := firehoseTimerState{
			timerID:        t.TimerID,
			idempotencyKey: t.IdempotencyKey,
			due:            due,
			leaseToken:     t.LeaseToken,
			account:        acct,
			region:         reg,
			stream:         stream,
			streamKey:      streamKey,
		}
		if !found || due.Before(best.due) {
			best = st
			found = true
		}
	}
	return best, found
}

func (p *Provider) commitWakeLocal(ctx context.Context, oldID string, next *firehoseTimerState, streamKey, wakeKey string, res virtualtime.WakeResult) error {
	return p.mutate(ctx, "firehose.Provider.HandleVirtualWake", func() error {
		p.vtMu.Lock()
		defer p.vtMu.Unlock()
		if oldID != "" {
			delete(p.timers, oldID)
			if p.streamTimers[streamKey] == oldID {
				delete(p.streamTimers, streamKey)
			}
		}
		if next != nil && next.timerID != "" {
			if p.timers == nil {
				p.timers = make(map[string]firehoseTimerState)
			}
			if p.streamTimers == nil {
				p.streamTimers = make(map[string]string)
			}
			p.timers[next.timerID] = *next
			p.streamTimers[streamKey] = next.timerID
		}
		if p.handled == nil {
			p.handled = make(map[string]virtualtime.WakeResult)
		}
		if _, ok := p.handled[wakeKey]; !ok {
			p.handled[wakeKey] = res
			p.handledSeq = append(p.handledSeq, wakeKey)
			for len(p.handledSeq) > maxHandledWakes {
				oldest := p.handledSeq[0]
				p.handledSeq = p.handledSeq[1:]
				delete(p.handled, oldest)
			}
		}
		return nil
	})
}

// HandleVirtualWake flushes one stream's buffer at the authority slot time and
// registers the next per-stream flush timer before acknowledging. Duplicate and
// stale wakes are idempotent no-ops.
func (p *Provider) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	p.wakeMu.Lock()
	defer p.wakeMu.Unlock()

	vt := p.virtualClient()
	if vt == nil {
		return incompleteFirehoseWake("firehose virtual timer client is not configured", nil), nil
	}
	key := firehoseWakeKey(wake)
	p.vtMu.Lock()
	if rec, ok := p.handled[key]; ok {
		p.vtMu.Unlock()
		return rec, nil
	}
	st, tracked := p.timers[wake.TimerID]
	p.vtMu.Unlock()

	if err := p.ensureGuard(ctx, "firehose.Provider.HandleVirtualWake"); err != nil {
		return incompleteFirehoseWake("firehose wake is not tracked", err), nil
	}

	if !tracked {
		acct, reg, stream, due, ok := parseFirehoseTimerID(wake.TimerID)
		if !ok {
			return incompleteFirehoseWake("unknown firehose timer id "+wake.TimerID, nil), nil
		}
		if !wake.DueTime.Time.IsZero() && !wake.DueTime.Time.Equal(due) {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		st = firehoseTimerState{
			timerID:        wake.TimerID,
			idempotencyKey: fmt.Sprintf("%s/r", wake.TimerID),
			due:            due,
			leaseToken:     wake.LeaseToken,
			account:        acct,
			region:         reg,
			stream:         stream,
			streamKey:      streamTimerKey(acct, reg, stream),
		}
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

	// A deleted stream's stale timer is an idempotent no-op.
	if _, err := p.loadStream(ctx, st.account, st.region, st.stream); err != nil {
		res := virtualtime.WakeResult{Result: virtualtime.AckOK}
		_ = p.commitWakeLocal(ctx, st.timerID, nil, st.streamKey, key, res)
		return res, nil
	}

	flushErr := p.flushStreamAt(ctx, st.account, st.region, st.stream, slotTime)
	if flushErr != nil && (virtualtime.IsCode(flushErr, virtualtime.CodeIncomplete) || virtualtime.IsCode(flushErr, virtualtime.CodeAdvanceInProgress)) {
		res := incompleteFirehoseWake("firehose flush is not tracked", flushErr)
		_ = p.recordHandled(ctx, key, res)
		return res, nil
	}
	if flushErr != nil && (errors.Is(flushErr, context.DeadlineExceeded) || errors.Is(flushErr, context.Canceled)) {
		res := incompleteFirehoseWake("firehose flush did not settle before ack timeout", flushErr)
		_ = p.recordHandled(ctx, key, res)
		return res, nil
	}

	base := slotTime
	if !wake.DueTime.Time.IsZero() && wake.DueTime.Time.After(base) {
		base = wake.DueTime.Time.UTC()
	}
	if !st.due.IsZero() && st.due.After(base) {
		base = st.due.UTC()
	}
	nextDue := base.Add(flushInterval)
	if !nextDue.After(slotTime) {
		res := incompleteFirehoseWake(fmt.Sprintf("firehose next flush %s is not after slot time %s", nextDue.UTC().Format(time.RFC3339Nano), slotTime.Format(time.RFC3339Nano)), nil)
		_ = p.recordHandled(ctx, key, res)
		return res, nil
	}
	nextTimerID := firehoseOccurrenceTimerID(st.account, st.region, st.stream, nextDue)
	nextSt := firehoseTimerState{
		timerID:        nextTimerID,
		idempotencyKey: fmt.Sprintf("%s/r", nextTimerID),
		due:            nextDue,
		account:        st.account,
		region:         st.region,
		stream:         st.stream,
		streamKey:      st.streamKey,
	}
	req, built, err := p.buildFirehoseTimerRequest(ctx, st.account, st.region, st.stream, nextDue, nextTimerID)
	if err == nil {
		req.IdempotencyKey = nextSt.idempotencyKey
		resp, rerr := vt.RegisterTimer(ctx, req)
		if rerr != nil {
			err = rerr
		} else if built, err = validateFirehoseTimerResponse(built, resp); err == nil {
			nextSt = built
		}
	}
	if err != nil {
		res := incompleteFirehoseWake("firehose: next flush timer registration failed", err)
		_ = p.recordHandled(ctx, key, res)
		return res, nil
	}

	res := virtualtime.WakeResult{Result: virtualtime.AckOK, CascadedTimerIDs: []string{nextSt.timerID}}
	if flushErr != nil {
		res.Result = virtualtime.AckFailed
		res.Error = &virtualtime.AckError{Code: "FirehoseDeliveryFailed", Message: flushErr.Error(), Retryable: true}
	}
	if err := p.commitWakeLocal(ctx, st.timerID, &nextSt, st.streamKey, key, res); err != nil {
		_, _ = cancelFirehoseTimer(ctx, vt, nextSt.timerID, 2)
		return incompleteFirehoseWake("firehose: commit wake state", err), nil
	}
	return res, nil
}

// ResetVirtualState cancels all authority-dispatched Firehose flush timers and
// clears local timer, handled-wake, and generation state. Cancellation is
// transactional: failures restore already-canceled timers and leave local
// state intact, returning the error.
func (p *Provider) ResetVirtualState(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	p.wakeMu.Lock()
	defer p.wakeMu.Unlock()
	return p.withIdleOrGuard(ctx, "firehose.Provider.ResetVirtualState", func(idleCtx context.Context) error {
		if err := p.ensureGuard(idleCtx, "firehose.Provider.ResetVirtualState"); err != nil {
			return err
		}
		vt := p.virtualClient()
		p.vtMu.Lock()
		ids := make([]string, 0, len(p.timers))
		for id := range p.timers {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		states := make([]firehoseTimerState, 0, len(ids))
		for _, id := range ids {
			states = append(states, p.timers[id])
		}
		p.vtMu.Unlock()

		restoreCanceled := func(canceled []firehoseTimerState) error {
			if vt == nil {
				return nil
			}
			var errs []error
			for i := len(canceled) - 1; i >= 0; i-- {
				st := canceled[i]
				st.idempotencyKey = ""
				if _, rerr := p.registerFirehoseTimer(idleCtx, vt, st); rerr != nil {
					errs = append(errs, fmt.Errorf("firehose: restore timer %s: %w", st.timerID, rerr))
				}
			}
			return errors.Join(errs...)
		}

		var canceled []firehoseTimerState
		for _, st := range states {
			if vt == nil {
				continue
			}
			if _, err := cancelFirehoseTimer(idleCtx, vt, st.timerID, 2); err != nil {
				return errors.Join(fmt.Errorf("firehose: reset cancel virtual timer %s: %w", st.timerID, err), restoreCanceled(canceled))
			}
			canceled = append(canceled, st)
		}
		if err := p.mutate(idleCtx, "firehose.Provider.ResetVirtualState", func() error {
			p.vtMu.Lock()
			defer p.vtMu.Unlock()
			p.timers = make(map[string]firehoseTimerState)
			p.streamTimers = make(map[string]string)
			p.handled = make(map[string]virtualtime.WakeResult)
			p.handledSeq = nil
			p.timerGen++
			return nil
		}); err != nil {
			return errors.Join(err, restoreCanceled(canceled))
		}
		return nil
	})
}
