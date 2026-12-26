package compute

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

// EC2 synthetic metadata state-transition timer identity. The default emulator
// models pending→running, stopping→stopped and shutting-down→terminated with a
// 2s delay; in virtual mode the delay is an authority-dispatched aws-ec2 timer.
const (
	ec2TimerOwnerID         = "aws-ec2"
	ec2TimerKind            = "instance-transition"
	ec2TimerPrefix          = "aws-ec2/instance/"
	instanceTransitionDelay = 2 * time.Second
	maxHandledInstanceWakes = 1024
)

type instanceTimerState struct {
	timerID        string
	idempotencyKey string
	due            time.Time
	leaseToken     string
	account        string
	region         string
	instanceID     string
	fromState      string
	toState        string
	key            string
}

type instanceTimerPayload struct {
	Account   string    `json:"account"`
	Region    string    `json:"region"`
	Instance  string    `json:"instanceId"`
	FromState string    `json:"fromState"`
	ToState   string    `json:"toState"`
	DueTime   time.Time `json:"dueTime"`
}

type instanceTransitionPlan struct {
	account    string
	region     string
	original   ec2Instance
	updated    ec2Instance
	oldTimer   instanceTimerState
	hasOld     bool
	newTimer   instanceTimerState
	reuse      bool
	registered bool
}

func (p *ComputeProvider) virtualClient() *virtualtime.Client {
	p.vtMu.Lock()
	defer p.vtMu.Unlock()
	return p.vt
}

func (p *ComputeProvider) currentBoundary() *virtualtime.EffectBoundary {
	if p.guard != nil {
		return p.guard
	}
	if vt := p.virtualClient(); vt != nil {
		return vt.Boundary()
	}
	return nil
}

// mutate routes provider internal timer state and instance transitions through
// the optional virtual-time effect boundary. A nil guard preserves default
// behavior.
func (p *ComputeProvider) mutate(ctx context.Context, name string, fn func() error) error {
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

func (p *ComputeProvider) withIdle(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if b := p.currentBoundary(); b != nil {
		return b.Idle(ctx, name, fn)
	}
	return fn(ctx)
}

func (p *ComputeProvider) withIdleOrGuard(ctx context.Context, name string, fn func(context.Context) error) error {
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

func (p *ComputeProvider) ensureGuard(ctx context.Context, name string) error {
	return p.mutate(ctx, name, func() error { return nil })
}

func fenceContextAllowed(ctx context.Context, b *virtualtime.EffectBoundary, op string) error {
	if b == nil || !b.Fenced() {
		return nil
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"ec2: "+op+" rejected while virtual-time slot fence is active without a tracked slot context")
	}
	if virtualtime.WakeTokenFromContext(ctx) == "" && virtualtime.DrainTokenFromContext(ctx) == "" {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"ec2: "+op+" rejected while virtual-time slot fence is active without a wake or drain token")
	}
	return nil
}

func (p *ComputeProvider) ensureFenceContext(ctx context.Context, op string) error {
	return fenceContextAllowed(ctx, p.currentBoundary(), op)
}

func (p *ComputeProvider) virtualModeActive() bool {
	return p.virtualClient() != nil || clock.IsVirtualClockInstalled()
}

func instanceTimerKey(account, region, id string) string {
	return account + ":" + region + ":" + id
}

func instanceTransitionForState(state string) (from, to string, ok bool) {
	switch state {
	case "pending":
		return "pending", "running", true
	case "stopping":
		return "stopping", "stopped", true
	case "shutting-down":
		return "shutting-down", "terminated", true
	}
	return "", "", false
}

func instanceFromStateForTarget(target string) string {
	switch target {
	case "running":
		return "pending"
	case "stopped":
		return "stopping"
	case "terminated":
		return "shutting-down"
	}
	return ""
}

func instanceOccurrenceTimerID(account, region, id, target string, due time.Time) string {
	return ec2TimerPrefix + account + "/" + region + "/" + id + "/" + target + "/" +
		strconv.FormatInt(due.UTC().UnixNano(), 10)
}

func parseInstanceTimerID(timerID string) (account, region, id, target string, due time.Time, ok bool) {
	if !strings.HasPrefix(timerID, ec2TimerPrefix) {
		return "", "", "", "", time.Time{}, false
	}
	rest := strings.TrimPrefix(timerID, ec2TimerPrefix)
	parts := strings.Split(rest, "/")
	if len(parts) != 5 {
		return "", "", "", "", time.Time{}, false
	}
	nanos, err := strconv.ParseInt(parts[4], 10, 64)
	if err != nil || nanos <= 0 {
		return "", "", "", "", time.Time{}, false
	}
	if instanceFromStateForTarget(parts[3]) == "" {
		return "", "", "", "", time.Time{}, false
	}
	return parts[0], parts[1], parts[2], parts[3], time.Unix(0, nanos).UTC(), true
}

func (p *ComputeProvider) buildInstanceTimerRequest(ctx context.Context, st instanceTimerState) (virtualtime.TimerRegisterRequest, instanceTimerState, error) {
	due := st.due.UTC()
	payload, err := json.Marshal(instanceTimerPayload{
		Account:   st.account,
		Region:    st.region,
		Instance:  st.instanceID,
		FromState: st.fromState,
		ToState:   st.toState,
		DueTime:   due,
	})
	if err != nil {
		return virtualtime.TimerRegisterRequest{}, instanceTimerState{}, err
	}
	idem := st.idempotencyKey
	if idem == "" {
		var gen uint64
		if gerr := p.mutate(ctx, "compute.ComputeProvider.timerGen", func() error {
			p.vtMu.Lock()
			p.timerGen++
			gen = p.timerGen
			p.vtMu.Unlock()
			return nil
		}); gerr != nil {
			return virtualtime.TimerRegisterRequest{}, instanceTimerState{}, gerr
		}
		idem = fmt.Sprintf("%s/g%d", st.timerID, gen)
	}
	st.idempotencyKey = idem
	req := virtualtime.TimerRegisterRequest{
		TimerID:        st.timerID,
		IdempotencyKey: idem,
		OwnerID:        ec2TimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(due),
		Kind:           ec2TimerKind,
		Payload:        payload,
	}
	return req, st, nil
}

func validateInstanceTimerResponse(st instanceTimerState, resp *virtualtime.TimerRegisterResponse) (instanceTimerState, error) {
	if resp == nil {
		return st, errors.New("ec2: virtual timer registration returned no response")
	}
	if resp.Timer.State != "" && resp.Timer.State != "pending" {
		return st, fmt.Errorf("ec2: virtual timer %s registered in state %q", st.timerID, resp.Timer.State)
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

func (p *ComputeProvider) registerInstanceTimerRPC(ctx context.Context, vt *virtualtime.Client, st instanceTimerState) (instanceTimerState, error) {
	if vt == nil {
		return st, nil
	}
	if !vt.Attached() {
		return st, errors.New("ec2: virtual timer client is not attached")
	}
	st.idempotencyKey = ""
	req, built, err := p.buildInstanceTimerRequest(ctx, st)
	if err != nil {
		return st, err
	}
	resp, err := vt.RegisterTimer(ctx, req)
	if err != nil {
		return st, err
	}
	return validateInstanceTimerResponse(built, resp)
}

func cancelInstanceTimer(ctx context.Context, vt *virtualtime.Client, timerID string, attempts int) error {
	if vt == nil || timerID == "" {
		return nil
	}
	if attempts < 1 {
		attempts = 1
	}
	var last error
	for i := 0; i < attempts; i++ {
		if _, err := vt.CancelTimer(ctx, timerID); err == nil {
			return nil
		} else {
			last = err
		}
	}
	if last == nil {
		last = fmt.Errorf("ec2: cancel virtual timer %q failed", timerID)
	}
	return last
}

func (p *ComputeProvider) recordInstanceTimerLocal(ctx context.Context, st instanceTimerState, replaceOldID string) error {
	return p.mutate(ctx, "compute.ComputeProvider.virtualTimers.record", func() error {
		p.vtMu.Lock()
		defer p.vtMu.Unlock()
		if p.timers == nil {
			p.timers = make(map[string]instanceTimerState)
		}
		if p.instTimers == nil {
			p.instTimers = make(map[string]string)
		}
		if replaceOldID != "" && replaceOldID != st.timerID {
			delete(p.timers, replaceOldID)
		}
		p.timers[st.timerID] = st
		p.instTimers[st.key] = st.timerID
		return nil
	})
}

func (p *ComputeProvider) instanceTimerSnapshotLocal(key string) (instanceTimerState, bool) {
	p.vtMu.Lock()
	defer p.vtMu.Unlock()
	id := p.instTimers[key]
	if id == "" {
		return instanceTimerState{}, false
	}
	st, ok := p.timers[id]
	return st, ok
}

func (p *ComputeProvider) removeInstanceTimerLocal(ctx context.Context, st instanceTimerState) error {
	return p.mutate(ctx, "compute.ComputeProvider.virtualTimers.remove", func() error {
		p.vtMu.Lock()
		defer p.vtMu.Unlock()
		delete(p.timers, st.timerID)
		if p.instTimers[st.key] == st.timerID || st.timerID == "" {
			delete(p.instTimers, st.key)
		}
		return nil
	})
}

func (p *ComputeProvider) restoreInstanceTimer(ctx context.Context, vt *virtualtime.Client, st instanceTimerState) error {
	if vt == nil || st.timerID == "" {
		return nil
	}
	st.idempotencyKey = ""
	restored, err := p.registerInstanceTimerRPC(ctx, vt, st)
	if err != nil {
		return err
	}
	return p.recordInstanceTimerLocal(ctx, restored, "")
}

func instanceWakeKey(wake virtualtime.WakeEvent) string {
	if wake.WakeID != "" {
		return wake.SlotID + "|" + wake.WakeID + "|" + wake.TimerID + "|" + wake.LeaseToken
	}
	return wake.SlotID + "|" + wake.TimerID + "|" + wake.LeaseToken + "|" + wake.DueTime.UTC().Format(time.RFC3339Nano)
}

func incompleteInstanceWake(message string, cause error) virtualtime.WakeResult {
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
// internal transition timer state and instance metadata mutations. A nil
// boundary preserves default behavior.
func (p *ComputeProvider) SetEffectBoundary(boundary *virtualtime.EffectBoundary) {
	p.guard = boundary
}

// SetVirtualTimer attaches or clears the virtual-time timer client. A nil
// client restores default wall-clock AfterFunc transitions.
func (p *ComputeProvider) SetVirtualTimer(client *virtualtime.Client) {
	if err := p.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("ec2: configure virtual timer rejected", "err", err)
	}
}

// SetVirtualTimerContext is the context-aware attach/reattach API. Passing nil
// switches back to default wall-clock transitions. It rejects mutation during
// an active slot fence without poisoning the tracker.
func (p *ComputeProvider) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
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
	return p.withIdle(ctx, "compute.ComputeProvider.SetVirtualTimer", func(idleCtx context.Context) error {
		if err := p.ensureGuard(idleCtx, "compute.ComputeProvider.SetVirtualTimer"); err != nil {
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
					_ = cancelInstanceTimer(idleCtx, old, id, 2)
				}
			}
			if err := p.mutate(idleCtx, "compute.ComputeProvider.SetVirtualTimer", func() error {
				p.vtMu.Lock()
				defer p.vtMu.Unlock()
				p.vt = client
				p.timers = make(map[string]instanceTimerState)
				p.instTimers = make(map[string]string)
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

func (p *ComputeProvider) findPendingInstanceTimer(vt *virtualtime.Client, key, from, to string) (instanceTimerState, bool) {
	var best instanceTimerState
	found := false
	for _, t := range vt.PendingTimers() {
		if t.OwnerID != ec2TimerOwnerID {
			continue
		}
		if t.Kind != "" && t.Kind != ec2TimerKind {
			continue
		}
		if !strings.HasPrefix(t.TimerID, ec2TimerPrefix) {
			continue
		}
		if t.State != "" && t.State != "pending" {
			continue
		}
		acct, reg, id, target, due, ok := parseInstanceTimerID(t.TimerID)
		if !ok {
			continue
		}
		fromState := instanceFromStateForTarget(target)
		if len(t.Payload) > 0 {
			var pl instanceTimerPayload
			if json.Unmarshal(t.Payload, &pl) == nil {
				if pl.Account != "" {
					acct = pl.Account
				}
				if pl.Region != "" {
					reg = pl.Region
				}
				if pl.Instance != "" {
					id = pl.Instance
				}
				if pl.ToState != "" {
					target = pl.ToState
					fromState = instanceFromStateForTarget(target)
				}
				if pl.FromState != "" {
					fromState = pl.FromState
				}
				if !pl.DueTime.IsZero() {
					due = pl.DueTime.UTC()
				}
			}
		}
		if instanceTimerKey(acct, reg, id) != key {
			continue
		}
		if from != "" && fromState != from {
			continue
		}
		if to != "" && target != to {
			continue
		}
		st := instanceTimerState{
			timerID:        t.TimerID,
			idempotencyKey: t.IdempotencyKey,
			due:            due,
			leaseToken:     t.LeaseToken,
			account:        acct,
			region:         reg,
			instanceID:     id,
			fromState:      fromState,
			toState:        target,
			key:            key,
		}
		if !found || due.Before(best.due) {
			best = st
			found = true
		}
	}
	return best, found
}

// ReconcileVirtualTimers registers transition timers for every pending/stopping/
// shutting-down instance that has no tracked timer and adopts existing pending
// owner timers after reconnect.
func (p *ComputeProvider) ReconcileVirtualTimers(ctx context.Context) error {
	if p.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := p.ensureFenceContext(ctx, "virtual timer reconcile"); err != nil {
		return err
	}
	return p.withIdle(ctx, "compute.ComputeProvider.ReconcileVirtualTimers", func(idleCtx context.Context) error {
		return p.reconcileVirtualTimersTx(idleCtx)
	})
}

func (p *ComputeProvider) reconcileVirtualTimersTx(ctx context.Context) error {
	vt := p.virtualClient()
	if vt == nil {
		return nil
	}
	if err := p.ensureGuard(ctx, "compute.ComputeProvider.ReconcileVirtualTimers"); err != nil {
		return err
	}
	entries, err := p.resources.List(ctx, "", "", rtInstance, "")
	if err != nil {
		return fmt.Errorf("ec2: reconcile list instances: %w", err)
	}
	now := clock.Now().UTC()
	for _, entry := range entries {
		var inst ec2Instance
		if err := json.Unmarshal(entry.Data, &inst); err != nil || inst.InstanceId == "" {
			continue
		}
		from, to, ok := instanceTransitionForState(inst.State)
		if !ok {
			continue
		}
		account, region := entry.Account, entry.Region
		if account == "" {
			account = p.accountID
		}
		if region == "" {
			region = p.region
		}
		if account == "" {
			account = "000000000000"
		}
		if region == "" {
			region = "us-east-1"
		}
		key := instanceTimerKey(account, region, inst.InstanceId)
		if _, ok := p.instanceTimerSnapshotLocal(key); ok {
			continue
		}
		if cand, ok := p.findPendingInstanceTimer(vt, key, from, to); ok {
			if err := p.recordInstanceTimerLocal(ctx, cand, ""); err != nil {
				return err
			}
			continue
		}
		due := inst.TransitionDue.UTC()
		if inst.TransitionDue.IsZero() {
			if inst.State == "pending" && !inst.LaunchTime.IsZero() {
				due = inst.LaunchTime.UTC().Add(instanceTransitionDelay)
			} else {
				due = now.Add(instanceTransitionDelay)
			}
			if err := p.mutate(ctx, "compute.ComputeProvider.ReconcileVirtualTimers.updateDue", func() error {
				cur, lerr := p.loadInstance(ctx, account, region, inst.InstanceId)
				if lerr != nil {
					return nil
				}
				if cur.State != inst.State {
					return nil
				}
				if cur.TransitionDue.IsZero() {
					cur.TransitionDue = due
					return p.saveInstance(ctx, account, region, cur)
				}
				due = cur.TransitionDue.UTC()
				return nil
			}); err != nil {
				return err
			}
		}
		if !now.Before(due) {
			if err := p.applyOverdueInstanceTransition(ctx, account, region, inst.InstanceId, inst.State, to); err != nil {
				return err
			}
			continue
		}
		if !vt.Attached() {
			continue
		}
		timerID := instanceOccurrenceTimerID(account, region, inst.InstanceId, to, due)
		st := instanceTimerState{
			timerID:        timerID,
			idempotencyKey: fmt.Sprintf("%s/r", timerID),
			due:            due,
			account:        account,
			region:         region,
			instanceID:     inst.InstanceId,
			fromState:      inst.State,
			toState:        to,
			key:            key,
		}
		registered, err := p.registerInstanceTimerRPC(ctx, vt, st)
		if err != nil {
			return fmt.Errorf("ec2: reconcile transition timer for %s: %w", inst.InstanceId, err)
		}
		if err := p.recordInstanceTimerLocal(ctx, registered, ""); err != nil {
			return err
		}
	}
	return nil
}

func (p *ComputeProvider) applyOverdueInstanceTransition(ctx context.Context, account, region, id, from, to string) error {
	return p.mutate(ctx, "compute.ComputeProvider.ReconcileVirtualTimers.applyOverdue", func() error {
		cur, err := p.loadInstance(ctx, account, region, id)
		if err != nil || cur.State != from {
			return nil
		}
		cur.State = to
		cur.TransitionDue = time.Time{}
		return p.saveInstance(ctx, account, region, cur)
	})
}

// HandleVirtualWake applies one pending instance metadata transition at the
// authority slot time. Duplicate and stale wakes are idempotent no-ops.
func (p *ComputeProvider) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	p.wakeMu.Lock()
	defer p.wakeMu.Unlock()

	vt := p.virtualClient()
	if vt == nil {
		return incompleteInstanceWake("ec2 virtual timer client is not configured", nil), nil
	}
	wkey := instanceWakeKey(wake)
	p.vtMu.Lock()
	if rec, ok := p.handled[wkey]; ok {
		p.vtMu.Unlock()
		return rec, nil
	}
	st, tracked := p.timers[wake.TimerID]
	p.vtMu.Unlock()

	if err := p.ensureGuard(ctx, "compute.ComputeProvider.HandleVirtualWake"); err != nil {
		return incompleteInstanceWake("ec2 wake is not tracked", err), nil
	}

	if !tracked {
		acct, reg, id, target, due, ok := parseInstanceTimerID(wake.TimerID)
		if !ok {
			return incompleteInstanceWake("unknown ec2 transition timer id "+wake.TimerID, nil), nil
		}
		key := instanceTimerKey(acct, reg, id)
		if cur, ok := p.instanceTimerSnapshotLocal(key); ok && cur.timerID != wake.TimerID {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		from := instanceFromStateForTarget(target)
		if from == "" {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		st = instanceTimerState{
			timerID:        wake.TimerID,
			idempotencyKey: fmt.Sprintf("%s/r", wake.TimerID),
			due:            due,
			leaseToken:     wake.LeaseToken,
			account:        acct,
			region:         reg,
			instanceID:     id,
			fromState:      from,
			toState:        target,
			key:            key,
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
	if !st.due.IsZero() && slotTime.Before(st.due) {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}

	res := virtualtime.WakeResult{Result: virtualtime.AckOK}
	err := p.mutate(ctx, "compute.ComputeProvider.HandleVirtualWake", func() error {
		inst, lerr := p.loadInstance(ctx, st.account, st.region, st.instanceID)
		if lerr == nil && inst.State == st.fromState {
			inst.State = st.toState
			inst.TransitionDue = time.Time{}
			if serr := p.saveInstance(ctx, st.account, st.region, inst); serr != nil {
				return serr
			}
		}
		p.vtMu.Lock()
		delete(p.timers, st.timerID)
		if p.instTimers[st.key] == st.timerID {
			delete(p.instTimers, st.key)
		}
		if p.handled == nil {
			p.handled = make(map[string]virtualtime.WakeResult)
		}
		if _, ok := p.handled[wkey]; !ok {
			p.handled[wkey] = res
			p.handledSeq = append(p.handledSeq, wkey)
			for len(p.handledSeq) > maxHandledInstanceWakes {
				oldest := p.handledSeq[0]
				p.handledSeq = p.handledSeq[1:]
				delete(p.handled, oldest)
			}
		}
		p.vtMu.Unlock()
		return nil
	})
	if err != nil {
		if virtualtime.IsCode(err, virtualtime.CodeIncomplete) || virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
			return incompleteInstanceWake("ec2 transition is not tracked", err), nil
		}
		return incompleteInstanceWake("ec2 transition commit failed", err), nil
	}
	return res, nil
}

// scheduleWallInstanceTransition is the default wall-mode synthetic 2s
// transition. Virtual mode uses authority-dispatched aws-ec2 timers instead.
func (p *ComputeProvider) scheduleWallInstanceTransition(account, region, id, from, to string) {
	// Real wall time: default-mode synthetic 2s EC2 metadata transition latency.
	time.AfterFunc(instanceTransitionDelay, func() {
		ctx := context.Background()
		loaded, err := p.loadInstance(ctx, account, region, id)
		if err != nil || loaded.State != from {
			return
		}
		loaded.State = to
		loaded.TransitionDue = time.Time{}
		_ = p.saveInstance(ctx, account, region, loaded)
	})
}

func (p *ComputeProvider) createInstancesVirtual(ctx context.Context, account, region string, created []ec2Instance) error {
	vt := p.virtualClient()
	if vt == nil {
		return p.mutate(ctx, "compute.ComputeProvider.RunInstances", func() error {
			var saved []ec2Instance
			for _, inst := range created {
				if err := p.saveInstance(ctx, account, region, inst); err != nil {
					for i := len(saved) - 1; i >= 0; i-- {
						_ = p.resources.Delete(ctx, account, region, rtInstance, saved[i].InstanceId)
					}
					return err
				}
				saved = append(saved, inst)
			}
			return nil
		})
	}
	if !vt.Attached() {
		return errors.New("ec2: virtual timer client is not attached")
	}
	type registeredInstance struct {
		inst ec2Instance
		st   instanceTimerState
	}
	regs := make([]registeredInstance, 0, len(created))
	for _, inst := range created {
		due := inst.TransitionDue.UTC()
		if due.IsZero() {
			due = clock.Now().UTC().Add(instanceTransitionDelay)
		}
		timerID := instanceOccurrenceTimerID(account, region, inst.InstanceId, "running", due)
		st := instanceTimerState{
			timerID:    timerID,
			due:        due,
			account:    account,
			region:     region,
			instanceID: inst.InstanceId,
			fromState:  "pending",
			toState:    "running",
			key:        instanceTimerKey(account, region, inst.InstanceId),
		}
		registered, err := p.registerInstanceTimerRPC(ctx, vt, st)
		if err != nil {
			for _, r := range regs {
				_ = cancelInstanceTimer(ctx, vt, r.st.timerID, 2)
			}
			return fmt.Errorf("ec2: register instance transition timer: %w", err)
		}
		regs = append(regs, registeredInstance{inst: inst, st: registered})
	}
	err := p.mutate(ctx, "compute.ComputeProvider.RunInstances.commit", func() error {
		saved := 0
		for _, r := range regs {
			if serr := p.saveInstance(ctx, account, region, r.inst); serr != nil {
				for i := saved - 1; i >= 0; i-- {
					_ = p.resources.Delete(ctx, account, region, rtInstance, regs[i].inst.InstanceId)
				}
				return serr
			}
			saved++
		}
		p.vtMu.Lock()
		if p.timers == nil {
			p.timers = make(map[string]instanceTimerState)
		}
		if p.instTimers == nil {
			p.instTimers = make(map[string]string)
		}
		for _, r := range regs {
			p.timers[r.st.timerID] = r.st
			p.instTimers[r.st.key] = r.st.timerID
		}
		p.vtMu.Unlock()
		return nil
	})
	if err != nil {
		for _, r := range regs {
			_ = cancelInstanceTimer(ctx, vt, r.st.timerID, 2)
		}
		return err
	}
	return nil
}

func (p *ComputeProvider) buildInstanceTransitionPlans(ctx context.Context, account, region string, ids []string, intermediate, final string) ([]*instanceTransitionPlan, error) {
	plans := make([]*instanceTransitionPlan, 0, len(ids))
	for _, id := range ids {
		inst, err := p.loadInstance(ctx, account, region, id)
		if err != nil {
			return nil, err
		}
		due := clock.Now().UTC().Add(instanceTransitionDelay)
		updated := inst
		updated.State = intermediate
		updated.TransitionDue = due
		key := instanceTimerKey(account, region, id)
		old, hasOld := p.instanceTimerSnapshotLocal(key)
		newSt := instanceTimerState{
			timerID:    instanceOccurrenceTimerID(account, region, id, final, due),
			due:        due,
			account:    account,
			region:     region,
			instanceID: id,
			fromState:  intermediate,
			toState:    final,
			key:        key,
		}
		plans = append(plans, &instanceTransitionPlan{
			account:  account,
			region:   region,
			original: inst,
			updated:  updated,
			oldTimer: old,
			hasOld:   hasOld,
			newTimer: newSt,
		})
	}
	return plans, nil
}

func (p *ComputeProvider) applyInstancePlansVirtual(ctx context.Context, plans []*instanceTransitionPlan) error {
	if len(plans) == 0 {
		return nil
	}
	vt := p.virtualClient()
	if vt == nil {
		return p.mutate(ctx, "compute.ComputeProvider.instanceTransition", func() error {
			var saved []*instanceTransitionPlan
			for _, pl := range plans {
				if err := p.saveInstance(ctx, pl.account, pl.region, pl.updated); err != nil {
					for i := len(saved) - 1; i >= 0; i-- {
						_ = p.saveInstance(ctx, saved[i].account, saved[i].region, saved[i].original)
					}
					return err
				}
				saved = append(saved, pl)
			}
			return nil
		})
	}
	if !vt.Attached() {
		return errors.New("ec2: virtual timer client is not attached")
	}
	var canceled []*instanceTransitionPlan
	for _, pl := range plans {
		if pl.hasOld && pl.oldTimer.timerID != pl.newTimer.timerID {
			if err := cancelInstanceTimer(ctx, vt, pl.oldTimer.timerID, 2); err != nil {
				for i := len(canceled) - 1; i >= 0; i-- {
					_ = p.restoreInstanceTimer(ctx, vt, canceled[i].oldTimer)
				}
				return fmt.Errorf("ec2: cancel instance transition timer: %w", err)
			}
			canceled = append(canceled, pl)
		}
	}
	var registered []*instanceTransitionPlan
	for _, pl := range plans {
		if pl.hasOld && pl.oldTimer.timerID == pl.newTimer.timerID && pl.oldTimer.due.Equal(pl.newTimer.due) {
			pl.newTimer = pl.oldTimer
			pl.reuse = true
			continue
		}
		registeredSt, err := p.registerInstanceTimerRPC(ctx, vt, pl.newTimer)
		if err != nil {
			for _, r := range registered {
				_ = cancelInstanceTimer(ctx, vt, r.newTimer.timerID, 2)
			}
			for i := len(canceled) - 1; i >= 0; i-- {
				_ = p.restoreInstanceTimer(ctx, vt, canceled[i].oldTimer)
			}
			return fmt.Errorf("ec2: register instance transition timer: %w", err)
		}
		pl.newTimer = registeredSt
		pl.registered = true
		registered = append(registered, pl)
	}
	err := p.mutate(ctx, "compute.ComputeProvider.instanceTransition.commit", func() error {
		var saved []*instanceTransitionPlan
		for _, pl := range plans {
			if serr := p.saveInstance(ctx, pl.account, pl.region, pl.updated); serr != nil {
				for i := len(saved) - 1; i >= 0; i-- {
					_ = p.saveInstance(ctx, saved[i].account, saved[i].region, saved[i].original)
				}
				return serr
			}
			saved = append(saved, pl)
		}
		p.vtMu.Lock()
		if p.timers == nil {
			p.timers = make(map[string]instanceTimerState)
		}
		if p.instTimers == nil {
			p.instTimers = make(map[string]string)
		}
		for _, pl := range plans {
			if pl.hasOld && pl.oldTimer.timerID != pl.newTimer.timerID {
				delete(p.timers, pl.oldTimer.timerID)
				if p.instTimers[pl.newTimer.key] == pl.oldTimer.timerID {
					delete(p.instTimers, pl.newTimer.key)
				}
			}
			p.timers[pl.newTimer.timerID] = pl.newTimer
			p.instTimers[pl.newTimer.key] = pl.newTimer.timerID
		}
		p.vtMu.Unlock()
		return nil
	})
	if err != nil {
		for _, r := range registered {
			_ = cancelInstanceTimer(ctx, vt, r.newTimer.timerID, 2)
		}
		for i := len(canceled) - 1; i >= 0; i-- {
			_ = p.restoreInstanceTimer(ctx, vt, canceled[i].oldTimer)
		}
		return err
	}
	return nil
}

// ResetVirtualState cancels all authority-dispatched EC2 state-transition
// timers and clears local timer, handled-wake, and generation state.
// Cancellation is transactional: failures restore already-canceled timers and
// leave local state intact, returning the error.
func (p *ComputeProvider) ResetVirtualState(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	p.wakeMu.Lock()
	defer p.wakeMu.Unlock()
	return p.withIdleOrGuard(ctx, "compute.ComputeProvider.ResetVirtualState", func(idleCtx context.Context) error {
		if err := p.ensureGuard(idleCtx, "compute.ComputeProvider.ResetVirtualState"); err != nil {
			return err
		}
		vt := p.virtualClient()
		p.vtMu.Lock()
		ids := make([]string, 0, len(p.timers))
		for id := range p.timers {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		states := make([]instanceTimerState, 0, len(ids))
		for _, id := range ids {
			states = append(states, p.timers[id])
		}
		p.vtMu.Unlock()
		restoreCanceled := func(canceled []instanceTimerState) error {
			if vt == nil {
				return nil
			}
			var errs []error
			for i := len(canceled) - 1; i >= 0; i-- {
				st := canceled[i]
				st.idempotencyKey = ""
				restored, rerr := p.registerInstanceTimerRPC(idleCtx, vt, st)
				if rerr != nil {
					errs = append(errs, fmt.Errorf("ec2: restore timer %s: %w", st.timerID, rerr))
					continue
				}
				if lerr := p.recordInstanceTimerLocal(idleCtx, restored, ""); lerr != nil {
					errs = append(errs, fmt.Errorf("ec2: restore local timer %s: %w", st.timerID, lerr))
				}
			}
			return errors.Join(errs...)
		}
		var canceled []instanceTimerState
		for _, st := range states {
			if vt == nil {
				continue
			}
			if err := cancelInstanceTimer(idleCtx, vt, st.timerID, 2); err != nil {
				return errors.Join(fmt.Errorf("ec2: reset cancel virtual timer %s: %w", st.timerID, err), restoreCanceled(canceled))
			}
			canceled = append(canceled, st)
		}
		if err := p.mutate(idleCtx, "compute.ComputeProvider.ResetVirtualState", func() error {
			p.vtMu.Lock()
			defer p.vtMu.Unlock()
			p.timers = make(map[string]instanceTimerState)
			p.instTimers = make(map[string]string)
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
