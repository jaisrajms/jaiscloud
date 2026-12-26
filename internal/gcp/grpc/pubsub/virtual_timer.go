package pubsub

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"jaiscloud/internal/clock"
	pubsubcore "jaiscloud/internal/gcp/service/pubsub"
	"jaiscloud/internal/virtualtime"
)

// SetEffectBoundary attaches or clears the virtual-time guard used by the gRPC
// service, its shared expiration engine, the message store, and every active
// ack-tombstone registry. It is a plain mutex-protected wiring setter with no
// effect-boundary re-entry.
func (s *Service) SetEffectBoundary(guard *virtualtime.EffectBoundary) {
	if s == nil || s.guard == nil {
		return
	}
	s.guard.Set(guard)
	s.propagateGuard(guard)
}

func (s *Service) propagateGuard(guard *virtualtime.EffectBoundary) {
	if s == nil {
		return
	}
	if s.core != nil {
		s.core.SetEffectBoundary(guard)
	}
	if s.messages != nil {
		if setter, ok := s.messages.(interface {
			SetEffectBoundary(*virtualtime.EffectBoundary)
		}); ok {
			setter.SetEffectBoundary(guard)
		}
	}
	s.regMu.Lock()
	regs := make([]*ackRegistry, 0, len(s.regs))
	for _, r := range s.regs {
		regs = append(regs, r)
	}
	s.regMu.Unlock()
	for _, r := range regs {
		if r != nil && r.guard != nil {
			r.guard.Set(guard)
		}
	}
}

// Guard returns the active effect boundary (or nil).
func (s *Service) Guard() *virtualtime.EffectBoundary {
	if s == nil {
		return nil
	}
	if s.guard != nil {
		if b := s.guard.Get(); b != nil {
			return b
		}
	}
	if s.core != nil {
		return s.core.Guard()
	}
	return nil
}

func (s *Service) mutate(ctx context.Context, name string, fn func() error) error {
	if fn == nil {
		return nil
	}
	if s == nil || s.guard == nil {
		return fn()
	}
	return s.guard.Mutate(ctx, name, fn)
}

func (s *Service) effect(ctx context.Context, name string, fn func() error) error {
	if fn == nil {
		return nil
	}
	if s == nil || s.guard == nil {
		return fn()
	}
	return s.guard.Effect(ctx, name, fn)
}

func (s *Service) withIdle(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return nil
	}
	if b := s.Guard(); b != nil {
		return b.Idle(ctx, name, fn)
	}
	return fn(ctx)
}

// runGuarded serializes idle work under the boundary, tracks it when already in
// a tracked slot context, and rejects/poisons an untracked call during an
// active slot fence (used for ack/modify paths).
func (s *Service) runGuarded(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return nil
	}
	if b := s.Guard(); b != nil {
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

// streamIdleOrAbort wraps a StreamingPull/request-stream mutation. During an
// active slot fence (without a tracked slot token) it returns the typed
// VirtualTimeAdvanceInProgress error without poisoning the slot; a race with
// BindSlot is serialized by the EffectBoundary Idle reservation.
func (s *Service) streamIdleOrAbort(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return nil
	}
	if b := s.Guard(); b != nil {
		if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
			return b.Mutate(ctx, name, func() error { return fn(ctx) })
		}
		return b.Idle(ctx, name, fn)
	}
	return fn(ctx)
}

// idleOrTracked runs fn as one EffectBoundary.Idle transaction when idle, or
// under the tracked slot token when called inside an active tracked slot.
func (s *Service) idleOrTracked(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return nil
	}
	if b := s.Guard(); b != nil {
		if _, ok := virtualtime.SlotTokenFromContext(ctx); ok && b.Fenced() {
			return b.Mutate(ctx, name, func() error { return fn(ctx) })
		}
		return b.Idle(ctx, name, fn)
	}
	return fn(ctx)
}

// grpcIdleCall wraps a mutating operation in one Idle/tracked transaction.
func grpcIdleCall[T any](ctx context.Context, s *Service, name string, fn func(context.Context) (T, error)) (T, error) {
	var out T
	err := s.idleOrTracked(ctx, name, func(txCtx context.Context) error {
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
// the protocol default.
func (s *Service) virtualAckTimeout() time.Duration {
	if s != nil && s.core != nil {
		if d := s.core.AckTimeout(); d > 0 {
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

// runPublishEffect runs bounded external push dispatch inside the same publish
// Idle/tracked transaction, with tracked effect/quiescence semantics matching
// the other Slice D/E bounded external effects.
func (s *Service) runPublishEffect(ctx context.Context, name string, fn func(context.Context) error) error {
	if fn == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ack := s.virtualAckTimeout()
	bound := publishAckBound(ack)
	if bound <= 0 {
		return fn(ctx)
	}
	deliveryCtx, cancelDelivery := context.WithTimeout(ctx, bound)
	defer cancelDelivery()

	var tracked *virtualtime.TrackedTask
	if _, trackedCtx := virtualtime.SlotTokenFromContext(ctx); trackedCtx {
		if b := s.Guard(); b != nil {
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
func (s *Service) IsVirtualMode() bool {
	return s != nil && s.core != nil && s.core.IsVirtualMode()
}

// CurrentTime returns the slot/committed virtual instant when attached,
// otherwise clock.Now (default mode).
func (s *Service) CurrentTime() time.Time {
	if s != nil && s.core != nil {
		return s.core.CurrentTime()
	}
	return clock.Now().UTC()
}

// ExpirationEngine returns the service's shared expiration timer engine.
func (s *Service) ExpirationEngine() *pubsubcore.ExpirationEngine {
	if s == nil || s.core == nil {
		return nil
	}
	return s.core.ExpirationEngine()
}

// SetVirtualTimer installs the virtual-time client driving subscription
// expiration. Passing nil restores default behavior.
func (s *Service) SetVirtualTimer(client *virtualtime.Client) {
	if err := s.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("pubsub: configure virtual timer rejected", "err", err)
	}
}

// SetVirtualTimerContext is the context-aware attach/reattach API.
func (s *Service) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	if s == nil || s.core == nil {
		return nil
	}
	if err := s.core.SetVirtualTimerContext(ctx, client); err != nil {
		return err
	}
	if s.guard != nil {
		s.guard.SetIfNil(s.core.Guard())
	}
	s.propagateGuard(s.Guard())
	return nil
}

// SetVirtualTimerClient installs a VirtualTimerClient test seam.
func (s *Service) SetVirtualTimerClient(client pubsubcore.VirtualTimerClient) error {
	return s.SetVirtualTimerClientContext(context.Background(), client)
}

// SetVirtualTimerClientContext is the context-aware test-seam attach API.
func (s *Service) SetVirtualTimerClientContext(ctx context.Context, client pubsubcore.VirtualTimerClient) error {
	if s == nil || s.core == nil {
		return nil
	}
	if err := s.core.SetVirtualTimerClientContext(ctx, client); err != nil {
		return err
	}
	if s.guard != nil {
		s.guard.SetIfNil(s.core.Guard())
	}
	s.propagateGuard(s.Guard())
	return nil
}

func (s *Service) setVirtualTimerClient(client pubsubcore.VirtualTimerClient) {
	if err := s.SetVirtualTimerClientContext(context.Background(), client); err != nil {
		slog.Warn("pubsub: configure virtual timer failed", "err", err)
	}
}

// ReconcileVirtualTimers applies overdue expirations and arms future ones.
func (s *Service) ReconcileVirtualTimers(ctx context.Context) error {
	if s == nil || s.core == nil {
		return nil
	}
	return s.core.ReconcileVirtualTimers(ctx)
}

// HandleVirtualWake applies one authority-dispatched expiration wake.
func (s *Service) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	if s == nil || s.core == nil {
		return virtualtime.WakeResult{
			Result: virtualtime.AckIncomplete,
			Error:  &virtualtime.AckError{Code: string(virtualtime.CodeIncomplete), Message: "pubsub expiration engine is not configured"},
		}, nil
	}
	return s.core.HandleVirtualWake(ctx, wake)
}

func (s *Service) TrackProject(project string) {
	if s != nil && s.core != nil {
		s.core.TrackProject(project)
	}
}

// ResetVirtualState cancels all shared Pub/Sub expiration timers and clears the
// shared in-memory timer registry, surfacing cancellation errors.
func (s *Service) ResetVirtualState(ctx context.Context) error {
	if s == nil || s.core == nil {
		return nil
	}
	return s.core.ResetVirtualState(ctx)
}
