package secretmanager

import (
	"context"
	"log/slog"
	"time"

	"jaiscloud/internal/clock"
	secretmanagersvc "jaiscloud/internal/gcp/service/secretmanager"
	secretmanagerstore "jaiscloud/internal/gcp/store/secretmanager"
	"jaiscloud/internal/virtualtime"
)

type (
	storeSecret  = secretmanagerstore.Secret
	storeVersion = secretmanagerstore.Version
)

func serviceGuardValue(s *Service) *virtualtime.EffectBoundary {
	if s == nil || s.guard == nil {
		return nil
	}
	return s.guard.Get()
}

func setServiceGuard(s *Service, guard *virtualtime.EffectBoundary) {
	if s == nil || s.guard == nil {
		return
	}
	s.guard.Set(guard)
}

func setServiceGuardIfNil(s *Service, guard *virtualtime.EffectBoundary) {
	if s == nil || s.guard == nil {
		return
	}
	s.guard.SetIfNil(guard)
}

func serviceLifecycle(s *Service) *secretmanagersvc.LifecycleEngine {
	s.wiringMu.RLock()
	defer s.wiringMu.RUnlock()
	return s.lifecycle
}

func setServiceLifecycle(s *Service, engine *secretmanagersvc.LifecycleEngine) {
	s.wiringMu.Lock()
	s.lifecycle = engine
	s.wiringMu.Unlock()
}

func (s *Service) engine() *secretmanagersvc.LifecycleEngine { return serviceLifecycle(s) }

// SetEffectBoundary attaches or clears the virtual-time guard used by the gRPC
// service and its shared lifecycle timer engine. It is a plain mutex-protected
// wiring setter with no effect-boundary/background-context re-entry.
func (s *Service) SetEffectBoundary(guard *virtualtime.EffectBoundary) {
	setServiceGuard(s, guard)
	if lc := serviceLifecycle(s); lc != nil {
		lc.SetEffectBoundary(guard)
	}
}

func (s *Service) mutate(ctx context.Context, name string, fn func() error) error {
	if fn == nil {
		return nil
	}
	if s.guard != nil {
		return s.guard.Mutate(ctx, name, fn)
	}
	return fn()
}

type secretIdleBoundary interface {
	Idle(ctx context.Context, name string, fn func(context.Context) error) error
}

func (s *Service) withIdle(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return nil
	}
	var b *virtualtime.EffectBoundary
	if g := serviceGuardValue(s); g != nil {
		b = g
	} else if lc := serviceLifecycle(s); lc != nil {
		b = lc.Guard()
	}
	if b == nil {
		return fn(ctx)
	}
	if ig, ok := any(b).(secretIdleBoundary); ok {
		return ig.Idle(ctx, name, fn)
	}
	return b.Mutate(ctx, name, func() error { return fn(ctx) })
}

func (s *Service) effect(ctx context.Context, name string, fn func() error) error {
	if fn == nil {
		return nil
	}
	if s.guard != nil && serviceGuardValue(s) != nil {
		return s.guard.Effect(ctx, name, fn)
	}
	if lc := serviceLifecycle(s); lc != nil {
		if b := lc.Guard(); b != nil {
			return b.Effect(ctx, name, fn)
		}
	}
	return fn()
}

func (s *Service) SetVirtualTimer(client *virtualtime.Client) {
	if err := s.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("secretmanager: configure virtual timer rejected", "err", err)
	}
}

func (s *Service) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	lc := serviceLifecycle(s)
	if lc == nil {
		return nil
	}
	if err := lc.SetVirtualTimerContext(ctx, client); err != nil {
		return err
	}
	return s.syncGuardFromLifecycle(ctx)
}

func (s *Service) SetVirtualTimerClient(client secretmanagersvc.VirtualTimerClient) error {
	lc := serviceLifecycle(s)
	if lc == nil {
		return nil
	}
	if err := lc.SetVirtualTimerClientContext(context.Background(), client); err != nil {
		return err
	}
	return s.syncGuardFromLifecycle(context.Background())
}

func (s *Service) setVirtualTimerClient(client secretmanagersvc.VirtualTimerClient) {
	if err := s.SetVirtualTimerClient(client); err != nil {
		slog.Warn("secretmanager: configure virtual timer failed", "err", err)
	}
}

func (s *Service) syncGuardFromLifecycle(_ context.Context) error {
	lc := serviceLifecycle(s)
	if lc == nil || serviceGuardValue(s) != nil {
		return nil
	}
	if b := lc.Guard(); b != nil {
		setServiceGuardIfNil(s, b)
	}
	return nil
}

func (s *Service) ReconcileVirtualTimers(ctx context.Context) error {
	lc := serviceLifecycle(s)
	if lc == nil {
		return nil
	}
	return lc.ReconcileVirtualTimers(ctx)
}

func (s *Service) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	lc := serviceLifecycle(s)
	if lc == nil {
		return virtualtime.WakeResult{
			Result: virtualtime.AckIncomplete,
			Error:  &virtualtime.AckError{Code: string(virtualtime.CodeIncomplete), Message: "secretmanager lifecycle engine is not configured"},
		}, nil
	}
	return lc.HandleVirtualWake(ctx, wake)
}

// LifecycleEngine returns the service's lifecycle timer engine (shared with
// the REST provider constructed over the same store).
func (s *Service) LifecycleEngine() *secretmanagersvc.LifecycleEngine {
	return serviceLifecycle(s)
}

func (s *Service) virtualLifecycle() bool {
	lc := serviceLifecycle(s)
	return lc != nil && lc.IsVirtualMode()
}

func (s *Service) now() time.Time {
	if lc := serviceLifecycle(s); lc != nil {
		return lc.CurrentTime()
	}
	return clock.Now()
}

func (s *Service) hasPublisher() bool {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	return s.publisher != nil
}

func (s *Service) lifecycleHooks() secretmanagersvc.LifecycleHooks {
	return secretmanagersvc.LifecycleHooks{
		NotifySecretDeleted:    s.lifecycleNotifySecretDeleted,
		NotifySecretRotated:    s.lifecycleNotifySecretRotated,
		NotifyVersionDestroyed: s.lifecycleNotifyVersionDestroyed,
	}
}

// SetLifecycleEngine binds the service to an explicitly shared lifecycle
// engine and registers its notification hooks. A nil engine reattaches the
// store's shared engine.
func (s *Service) SetLifecycleEngine(engine *secretmanagersvc.LifecycleEngine) {
	if engine == nil {
		engine = secretmanagersvc.SharedLifecycleEngineWithID(s.secrets, "grpc", s.lifecycleHooks(), s.hasPublisher)
	} else {
		engine.RegisterHooks("grpc", s.lifecycleHooks(), s.hasPublisher)
	}
	setServiceLifecycle(s, engine)
	if g := serviceGuardValue(s); g != nil {
		engine.SetEffectBoundary(g)
	}
}

func (s *Service) trackProjectCtx(ctx context.Context, project string) {
	if project == "" {
		return
	}
	if err := s.withIdle(ctx, "secretmanager.Service.TrackProject", func(idleCtx context.Context) error {
		return s.mutate(idleCtx, "secretmanager.Service.TrackProject", func() error {
			s.lifecycleMu.Lock()
			if s.lifecycleSeen == nil {
				s.lifecycleSeen = map[string]struct{}{}
			}
			s.lifecycleSeen[project] = struct{}{}
			s.lifecycleMu.Unlock()
			return nil
		})
	}); err != nil {
		return
	}
	if lc := serviceLifecycle(s); lc != nil {
		_ = lc.TrackProjectContext(ctx, project)
	}
}

func (s *Service) lifecycleNotifySecretDeleted(ctx context.Context, project, secretID string, sec storeSecret) error {
	if err := s.effect(ctx, "secretmanager.Service.notifySecretExpired", func() error { return nil }); err != nil {
		return err
	}
	s.notifySecretDelete(ctx, project, secretID, sec, secretmanagersvc.DeleteTypeExpiration)
	return nil
}

func (s *Service) lifecycleNotifySecretRotated(ctx context.Context, project, secretID string, sec storeSecret) error {
	if err := s.effect(ctx, "secretmanager.Service.notifySecretRotated", func() error { return nil }); err != nil {
		return err
	}
	s.notifySecret(ctx, project, secretID, secretmanagersvc.EventSecretRotate, sec)
	return nil
}

func (s *Service) lifecycleNotifyVersionDestroyed(ctx context.Context, project, secretID string, v storeVersion) error {
	if err := s.effect(ctx, "secretmanager.Service.notifyVersionDestroyed", func() error { return nil }); err != nil {
		return err
	}
	if parent, perr := s.secrets.GetSecret(ctx, project, secretID); perr == nil {
		s.notifyVersion(ctx, project, parent, secretmanagersvc.EventSecretVersionDestroy,
			versionToProto(project, v, parent.ReplicationPolicy()))
	}
	return nil
}

// ResetVirtualState cancels all shared Secret Manager lifecycle timers and
// clears the shared in-memory timer registry, surfacing cancellation errors.
func (s *Service) ResetVirtualState(ctx context.Context) error {
	if lc := serviceLifecycle(s); lc != nil {
		return lc.ResetVirtualState(ctx)
	}
	return nil
}
