package pubsub

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"jaiscloud/internal/clock"
	pubsubcore "jaiscloud/internal/gcp/service/pubsub"
	pubsubstore "jaiscloud/internal/gcp/store/pubsub"
	"jaiscloud/internal/virtualtime"
)

// SetEffectBoundary attaches or clears the virtual-time guard used by the REST
// provider, its shared expiration engine, and the message store. It is a plain
// mutex-protected wiring setter with no effect-boundary re-entry.
func (p *Provider) SetEffectBoundary(guard *virtualtime.EffectBoundary) {
	if p == nil || p.guard == nil {
		return
	}
	p.guard.Set(guard)
	p.propagateGuard(guard)
}

func (p *Provider) propagateGuard(guard *virtualtime.EffectBoundary) {
	if p == nil {
		return
	}
	if p.core != nil {
		p.core.SetEffectBoundary(guard)
	}
	if p.messages != nil {
		if setter, ok := p.messages.(interface {
			SetEffectBoundary(*virtualtime.EffectBoundary)
		}); ok {
			setter.SetEffectBoundary(guard)
		}
	}
}

// Guard returns the active effect boundary (or nil).
func (p *Provider) Guard() *virtualtime.EffectBoundary {
	if p == nil {
		return nil
	}
	if p.guard != nil {
		if b := p.guard.Get(); b != nil {
			return b
		}
	}
	if p.core != nil {
		return p.core.Guard()
	}
	return nil
}

func (p *Provider) mutate(ctx context.Context, name string, fn func() error) error {
	if fn == nil {
		return nil
	}
	if p == nil || p.guard == nil {
		return fn()
	}
	return p.guard.Mutate(ctx, name, fn)
}

func (p *Provider) effect(ctx context.Context, name string, fn func() error) error {
	if fn == nil {
		return nil
	}
	if p == nil || p.guard == nil {
		return fn()
	}
	return p.guard.Effect(ctx, name, fn)
}

func (p *Provider) withIdle(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return nil
	}
	if b := p.Guard(); b != nil {
		return b.Idle(ctx, name, fn)
	}
	return fn(ctx)
}

// runGuarded serializes idle work under the boundary, tracks it when already in
// a tracked slot context, and rejects/poisons an untracked call during an
// active slot fence.
func (p *Provider) runGuarded(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return nil
	}
	if b := p.Guard(); b != nil {
		if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
			return b.Mutate(ctx, name, func() error { return fn(ctx) })
		}
		if b.Fenced() {
			return b.Mutate(ctx, name, func() error { return fn(ctx) })
		}
		return b.Idle(ctx, name, fn)
	}
	return fn(ctx)
}

// idleOrTracked runs fn as one EffectBoundary.Idle transaction when idle, or
// under the tracked slot token when called inside an active tracked slot.
func (p *Provider) idleOrTracked(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return nil
	}
	if b := p.Guard(); b != nil {
		if _, ok := virtualtime.SlotTokenFromContext(ctx); ok && b.Fenced() {
			return b.Mutate(ctx, name, func() error { return fn(ctx) })
		}
		return b.Idle(ctx, name, fn)
	}
	return fn(ctx)
}

// providerIdleCall wraps a mutating operation in one Idle/tracked transaction.
func providerIdleCall[T any](ctx context.Context, p *Provider, name string, fn func(context.Context) (T, error)) (T, error) {
	var out T
	err := p.idleOrTracked(ctx, name, func(txCtx context.Context) error {
		var innerErr error
		out, innerErr = fn(txCtx)
		return innerErr
	})
	if err != nil {
		var zero T
		return zero, err
	}
	return out, nil
}

// virtualAckTimeout returns the authority AckTimeout when attached, otherwise
// the protocol default. External publish delivery is bounded strictly below it
// so a tracked slot can still settle/quiesce within the ack window.
func (p *Provider) virtualAckTimeout() time.Duration {
	if p != nil && p.core != nil {
		if d := p.core.AckTimeout(); d > 0 {
			return d
		}
	}
	lim := (virtualtime.Limits{}).WithDefaults()
	ms := lim.AckTimeoutMS
	if ms <= 0 {
		ms = 30000
	}
	return time.Duration(ms) * time.Millisecond
}

func publishAckBound(ackTimeout time.Duration) time.Duration {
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

func publishBoundedResult(deliveryCtx context.Context, name string, err error) error {
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || deliveryCtx.Err() != nil {
			return virtualtime.NewError(virtualtime.CodeIncomplete,
				fmt.Sprintf("pubsub: external dispatch %s did not settle before deadline: %v", name, err))
		}
		return err
	}
	if ctxErr := deliveryCtx.Err(); ctxErr != nil {
		return virtualtime.NewError(virtualtime.CodeIncomplete,
			fmt.Sprintf("pubsub: external dispatch %s did not settle before deadline: %v", name, ctxErr))
	}
	return nil
}

// runPublishEffect runs bounded external push/function dispatch inside the
// same publish Idle/tracked transaction. It starts a tracked TaskEffect when a
// slot tracker is active; a callee that ignores context leaves that task
// pending (non-quiescent) and yields VirtualTimeIncomplete rather than a
// post-commit fence error.
func (p *Provider) runPublishEffect(ctx context.Context, name string, fn func(context.Context) error) error {
	if fn == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ack := p.virtualAckTimeout()
	bound := publishAckBound(ack)
	if bound <= 0 {
		return fn(ctx)
	}
	deliveryCtx, cancelDelivery := context.WithTimeout(ctx, bound)
	defer cancelDelivery()

	var tracked *virtualtime.TrackedTask
	if _, trackedCtx := virtualtime.SlotTokenFromContext(ctx); trackedCtx {
		if b := p.Guard(); b != nil {
			if tr := b.CurrentTracker(); tr != nil {
				tt, err := tr.Begin(ctx, virtualtime.TaskEffect, "pubsub."+name)
				if err != nil {
					return virtualtime.NewError(virtualtime.CodeIncomplete,
						"pubsub: track publish effect: "+err.Error())
				}
				tracked = tt
			}
		}
	}
	done := make(chan error, 1)
	go func() {
		var err error
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("pubsub: external dispatch %s panic: %v", name, r)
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
		return publishBoundedResult(deliveryCtx, name, err)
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
			return publishBoundedResult(deliveryCtx, name, err)
		case <-graceCtx.Done():
			return virtualtime.NewError(virtualtime.CodeIncomplete,
				"pubsub: external dispatch "+name+" did not settle before ack timeout")
		}
	}
}

// IsVirtualMode reports whether the shared expiration engine has an attached
// virtual timer client.
func (p *Provider) IsVirtualMode() bool {
	return p != nil && p.core != nil && p.core.IsVirtualMode()
}

// CurrentTime returns the slot/committed virtual instant when attached,
// otherwise clock.Now (default mode).
func (p *Provider) CurrentTime() time.Time {
	if p != nil && p.core != nil {
		return p.core.CurrentTime()
	}
	return clock.Now().UTC()
}

// ExpirationEngine returns the provider's shared expiration timer engine.
func (p *Provider) ExpirationEngine() *pubsubcore.ExpirationEngine {
	if p == nil || p.core == nil {
		return nil
	}
	return p.core.ExpirationEngine()
}

// SetVirtualTimer installs the virtual-time client driving subscription
// expiration. Passing nil restores default behavior.
func (p *Provider) SetVirtualTimer(client *virtualtime.Client) {
	if err := p.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("pubsub: configure virtual timer rejected", "err", err)
	}
}

// SetVirtualTimerContext is the context-aware attach/reattach API.
func (p *Provider) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	if p == nil || p.core == nil {
		return nil
	}
	if err := p.core.SetVirtualTimerContext(ctx, client); err != nil {
		return err
	}
	if p.guard != nil {
		p.guard.SetIfNil(p.core.Guard())
	}
	p.propagateGuard(p.Guard())
	return nil
}

// SetVirtualTimerClient installs a VirtualTimerClient test seam.
func (p *Provider) SetVirtualTimerClient(client pubsubcore.VirtualTimerClient) error {
	return p.SetVirtualTimerClientContext(context.Background(), client)
}

// SetVirtualTimerClientContext is the context-aware test-seam attach API.
func (p *Provider) SetVirtualTimerClientContext(ctx context.Context, client pubsubcore.VirtualTimerClient) error {
	if p == nil || p.core == nil {
		return nil
	}
	if err := p.core.SetVirtualTimerClientContext(ctx, client); err != nil {
		return err
	}
	if p.guard != nil {
		p.guard.SetIfNil(p.core.Guard())
	}
	p.propagateGuard(p.Guard())
	return nil
}

// setVirtualTimerClient is the package-internal test helper mirroring the
// other GCP engines; it logs instead of returning the attach error.
func (p *Provider) setVirtualTimerClient(client pubsubcore.VirtualTimerClient) {
	if err := p.SetVirtualTimerClientContext(context.Background(), client); err != nil {
		slog.Warn("pubsub: configure virtual timer failed", "err", err)
	}
}

// ReconcileVirtualTimers applies overdue expirations and arms future ones.
func (p *Provider) ReconcileVirtualTimers(ctx context.Context) error {
	if p == nil || p.core == nil {
		return nil
	}
	return p.core.ReconcileVirtualTimers(ctx)
}

// HandleVirtualWake applies one authority-dispatched expiration wake.
func (p *Provider) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	if p == nil || p.core == nil {
		return virtualtime.WakeResult{
			Result: virtualtime.AckIncomplete,
			Error:  &virtualtime.AckError{Code: string(virtualtime.CodeIncomplete), Message: "pubsub expiration engine is not configured"},
		}, nil
	}
	return p.core.HandleVirtualWake(ctx, wake)
}

func (p *Provider) TrackProject(project string) {
	if p != nil && p.core != nil {
		p.core.TrackProject(project)
	}
}

// keep pubsubstore imported for the propagation interface documentation/typing
// even when the concrete store is injected through the interface.
var _ pubsubstore.Messages

// ResetVirtualState cancels all shared Pub/Sub expiration timers and clears the
// shared in-memory timer registry, surfacing cancellation errors.
func (p *Provider) ResetVirtualState(ctx context.Context) error {
	if p == nil || p.core == nil {
		return nil
	}
	return p.core.ResetVirtualState(ctx)
}
