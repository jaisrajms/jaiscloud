// Package pubsub is the transport-neutral core for the Cloud Pub/Sub surfaces
// both transports serve.
//
// Pub/Sub predates the dual-protocol core pattern: the REST provider
// (internal/gcp/provider/pubsub) and the gRPC service (internal/gcp/grpc/pubsub)
// each own most of their logic. This core holds the operations that were
// gRPC-only and had no REST route — subscription seek (the time and snapshot
// forms) and push-config modification — so a REST request and a gRPC request
// share one implementation of the ack-version (EOD2) invariants instead of
// drifting. It operates on the same shared stores as both transports
// (store.ResourceStore for control-plane metadata, pubsubstore.Messages for the
// published messages), so it reads and writes exactly the state the transports
// already use.
//
// The core is deliberately incremental: it grows as more of the service is
// moved behind it, rather than replacing the two transports at once.
package pubsub

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"jaiscloud/internal/clock"
	pubsubstore "jaiscloud/internal/gcp/store/pubsub"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

// Resource-type strings mirror the REST provider's / gRPC service's persisted
// types so every caller shares the same control-plane entries.
const (
	rtSubscription       = "gcp_subscription"
	rtSubscriptionPolicy = "gcp_subscription_policy"
	rtSnapshot           = "gcp_snapshot"
)

// Service is the transport-neutral Pub/Sub core for seek and push-config.
type Service struct {
	resources store.ResourceStore
	messages  pubsubstore.Messages
	guard     *GuardSlot
	engine    *ExpirationEngine
}

// NewService returns a core backed by the shared stores.
func NewService(resources store.ResourceStore, messages pubsubstore.Messages) *Service {
	engine := SharedExpirationEngine(resources, messages)
	guard := NewGuardSlot()
	if b := engine.Guard(); b != nil {
		guard.Set(b)
	}
	return &Service{resources: resources, messages: messages, guard: guard, engine: engine}
}

// SplitSubscriptionName parses "projects/{p}/subscriptions/{s}" (or the
// relative "subscriptions/{s}"), returning the project and subscription id.
// project is empty when the name carries none.
func SplitSubscriptionName(name string) (project, sub string, ok bool) {
	parts := strings.Split(name, "/")
	switch len(parts) {
	case 4:
		if parts[0] == "projects" && parts[2] == "subscriptions" {
			return parts[1], parts[3], true
		}
	case 2:
		if parts[0] == "subscriptions" {
			return "", parts[1], true
		}
	}
	return "", "", false
}

// SplitSnapshotName parses "projects/{p}/snapshots/{s}".
func SplitSnapshotName(name string) (project, snap string, ok bool) {
	parts := strings.Split(name, "/")
	if len(parts) != 4 || parts[0] != "projects" || parts[2] != "snapshots" {
		return "", "", false
	}
	return parts[1], parts[3], true
}

// ─── virtual-time / guard wiring (RL-10) ─────────────────────────────────────

func (s *Service) SetEffectBoundary(guard *virtualtime.EffectBoundary) {
	if s == nil {
		return
	}
	if s.guard != nil {
		s.guard.Set(guard)
	}
	if s.engine != nil {
		s.engine.SetEffectBoundary(guard)
	}
	if s.messages != nil {
		if setter, ok := s.messages.(interface {
			SetEffectBoundary(*virtualtime.EffectBoundary)
		}); ok {
			setter.SetEffectBoundary(guard)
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
	if s.engine != nil {
		return s.engine.Guard()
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

// runGuarded serializes idle work under the boundary, tracks it when the
// caller is already inside a tracked slot context, and rejects/poisons an
// untracked call during an active slot fence (used for ack/modify paths).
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

// IsVirtualMode reports whether the shared expiration engine has an attached
// virtual timer client.
func (s *Service) IsVirtualMode() bool {
	if s == nil || s.engine == nil {
		return false
	}
	return s.engine.IsVirtualMode()
}

// CurrentTime returns the slot/committed virtual instant when attached,
// otherwise clock.Now (default mode).
func (s *Service) CurrentTime() time.Time {
	if s != nil && s.engine != nil {
		return s.engine.CurrentTime()
	}
	return clock.Now().UTC()
}

// ExpirationEngine returns the shared expiration timer engine.
func (s *Service) ExpirationEngine() *ExpirationEngine {
	if s == nil {
		return nil
	}
	return s.engine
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
	if s == nil || s.engine == nil {
		return nil
	}
	if err := s.engine.SetVirtualTimerContext(ctx, client); err != nil {
		return err
	}
	if s.guard != nil {
		s.guard.SetIfNil(s.engine.Guard())
	}
	s.propagateGuard()
	return nil
}

// SetVirtualTimerClient installs a VirtualTimerClient test seam.
func (s *Service) SetVirtualTimerClient(client VirtualTimerClient) error {
	return s.SetVirtualTimerClientContext(context.Background(), client)
}

// SetVirtualTimerClientContext is the context-aware test-seam attach API.
func (s *Service) SetVirtualTimerClientContext(ctx context.Context, client VirtualTimerClient) error {
	if s == nil || s.engine == nil {
		return nil
	}
	if err := s.engine.SetVirtualTimerClientContext(ctx, client); err != nil {
		return err
	}
	if s.guard != nil {
		s.guard.SetIfNil(s.engine.Guard())
	}
	s.propagateGuard()
	return nil
}

func (s *Service) propagateGuard() {
	if s == nil {
		return
	}
	b := s.Guard()
	if s.messages != nil {
		if setter, ok := s.messages.(interface {
			SetEffectBoundary(*virtualtime.EffectBoundary)
		}); ok {
			setter.SetEffectBoundary(b)
		}
	}
}

// ReconcileVirtualTimers applies overdue expirations and arms future ones.
func (s *Service) ReconcileVirtualTimers(ctx context.Context) error {
	if s == nil || s.engine == nil {
		return nil
	}
	return s.engine.ReconcileVirtualTimers(ctx)
}

// HandleVirtualWake applies one authority-dispatched expiration wake.
func (s *Service) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	if s == nil || s.engine == nil {
		return wakeIncompleteResult("pubsub expiration engine is not configured"), nil
	}
	return s.engine.HandleVirtualWake(ctx, wake)
}

// AckTimeout returns the attached virtual authority's effective AckTimeout
// when virtual mode is active, or 0 in default mode.
func (s *Service) AckTimeout() time.Duration {
	if s == nil || s.engine == nil {
		return 0
	}
	return s.engine.AckTimeout()
}

func (s *Service) PrepareSubscriptionCreate(meta map[string]any) {
	if s != nil && s.engine != nil {
		s.engine.PrepareSubscriptionCreate(meta)
	}
}

func (s *Service) PrepareSubscriptionUpdate(oldEntry store.ResourceEntry, meta map[string]any, expirationPolicyTouched bool) {
	if s != nil && s.engine != nil {
		s.engine.PrepareSubscriptionUpdate(oldEntry, meta, expirationPolicyTouched)
	}
}

func (s *Service) SyncSubscriptionTimer(ctx context.Context, project, sub string) error {
	if s == nil || s.engine == nil {
		return nil
	}
	return s.engine.SyncSubscriptionTimer(ctx, project, sub)
}

func (s *Service) CancelSubscriptionTimer(ctx context.Context, project, sub string) error {
	if s == nil || s.engine == nil {
		return nil
	}
	return s.engine.CancelSubscriptionTimer(ctx, project, sub)
}

func (s *Service) TrackProject(project string) {
	if s != nil && s.engine != nil {
		s.engine.TrackProject(project)
	}
}

// ResetVirtualState cancels all tracked expiration timers and clears the shared
// in-memory timer registry, surfacing cancellation errors.
func (s *Service) ResetVirtualState(ctx context.Context) error {
	if s == nil || s.engine == nil {
		return nil
	}
	return s.engine.ResetVirtualState(ctx)
}
