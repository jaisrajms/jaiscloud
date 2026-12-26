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

func providerGuardValue(p *Provider) *virtualtime.EffectBoundary {
	if p == nil || p.guard == nil {
		return nil
	}
	return p.guard.Get()
}

func setProviderGuard(p *Provider, guard *virtualtime.EffectBoundary) {
	if p == nil || p.guard == nil {
		return
	}
	p.guard.Set(guard)
}

func setProviderGuardIfNil(p *Provider, guard *virtualtime.EffectBoundary) {
	if p == nil || p.guard == nil {
		return
	}
	p.guard.SetIfNil(guard)
}

func providerLifecycle(p *Provider) *secretmanagersvc.LifecycleEngine {
	p.wiringMu.RLock()
	defer p.wiringMu.RUnlock()
	return p.lifecycle
}

func setProviderLifecycle(p *Provider, engine *secretmanagersvc.LifecycleEngine) {
	p.wiringMu.Lock()
	p.lifecycle = engine
	p.wiringMu.Unlock()
}

func (p *Provider) engine() *secretmanagersvc.LifecycleEngine { return providerLifecycle(p) }

// SetEffectBoundary attaches or clears the virtual-time guard used by the REST
// provider and its shared lifecycle timer engine. It is a plain mutex-protected
// wiring setter with no effect-boundary/background-context re-entry.
func (p *Provider) SetEffectBoundary(guard *virtualtime.EffectBoundary) {
	setProviderGuard(p, guard)
	if lc := providerLifecycle(p); lc != nil {
		lc.SetEffectBoundary(guard)
	}
}

func (p *Provider) mutate(ctx context.Context, name string, fn func() error) error {
	if fn == nil {
		return nil
	}
	if p.guard != nil {
		return p.guard.Mutate(ctx, name, fn)
	}
	return fn()
}

type secretIdleBoundary interface {
	Idle(ctx context.Context, name string, fn func(context.Context) error) error
}

func (p *Provider) withIdle(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return nil
	}
	var b *virtualtime.EffectBoundary
	if g := providerGuardValue(p); g != nil {
		b = g
	} else if lc := providerLifecycle(p); lc != nil {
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

func (p *Provider) effect(ctx context.Context, name string, fn func() error) error {
	if fn == nil {
		return nil
	}
	if p.guard != nil && providerGuardValue(p) != nil {
		return p.guard.Effect(ctx, name, fn)
	}
	if lc := providerLifecycle(p); lc != nil {
		if b := lc.Guard(); b != nil {
			return b.Effect(ctx, name, fn)
		}
	}
	return fn()
}

// SetVirtualTimer installs the virtual-time client driving lifecycle timers.
// Passing nil restores wall-clock behavior.
func (p *Provider) SetVirtualTimer(client *virtualtime.Client) {
	if err := p.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("secretmanager: configure virtual timer rejected", "err", err)
	}
}

func (p *Provider) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	lc := providerLifecycle(p)
	if lc == nil {
		return nil
	}
	if err := lc.SetVirtualTimerContext(ctx, client); err != nil {
		return err
	}
	return p.syncGuardFromLifecycle(ctx)
}

func (p *Provider) SetVirtualTimerClient(client secretmanagersvc.VirtualTimerClient) error {
	lc := providerLifecycle(p)
	if lc == nil {
		return nil
	}
	if err := lc.SetVirtualTimerClientContext(context.Background(), client); err != nil {
		return err
	}
	return p.syncGuardFromLifecycle(context.Background())
}

func (p *Provider) setVirtualTimerClient(client secretmanagersvc.VirtualTimerClient) {
	if err := p.SetVirtualTimerClient(client); err != nil {
		slog.Warn("secretmanager: configure virtual timer failed", "err", err)
	}
}

func (p *Provider) syncGuardFromLifecycle(_ context.Context) error {
	lc := providerLifecycle(p)
	if lc == nil || providerGuardValue(p) != nil {
		return nil
	}
	if b := lc.Guard(); b != nil {
		setProviderGuardIfNil(p, b)
	}
	return nil
}

func (p *Provider) ReconcileVirtualTimers(ctx context.Context) error {
	lc := providerLifecycle(p)
	if lc == nil {
		return nil
	}
	return lc.ReconcileVirtualTimers(ctx)
}

func (p *Provider) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	lc := providerLifecycle(p)
	if lc == nil {
		return virtualtime.WakeResult{
			Result: virtualtime.AckIncomplete,
			Error:  &virtualtime.AckError{Code: string(virtualtime.CodeIncomplete), Message: "secretmanager lifecycle engine is not configured"},
		}, nil
	}
	return lc.HandleVirtualWake(ctx, wake)
}

// LifecycleEngine returns the provider's lifecycle timer engine (shared with
// the gRPC service constructed over the same store).
func (p *Provider) LifecycleEngine() *secretmanagersvc.LifecycleEngine {
	return providerLifecycle(p)
}

func (p *Provider) virtualLifecycle() bool {
	lc := providerLifecycle(p)
	return lc != nil && lc.IsVirtualMode()
}

func (p *Provider) now() time.Time {
	if lc := providerLifecycle(p); lc != nil {
		return lc.CurrentTime()
	}
	return clock.Now()
}

func (p *Provider) hasPublisher() bool {
	p.lifecycleMu.Lock()
	defer p.lifecycleMu.Unlock()
	return p.publisher != nil
}

func (p *Provider) lifecycleHooks() secretmanagersvc.LifecycleHooks {
	return secretmanagersvc.LifecycleHooks{
		NotifySecretDeleted:    p.lifecycleNotifySecretDeleted,
		NotifySecretRotated:    p.lifecycleNotifySecretRotated,
		NotifyVersionDestroyed: p.lifecycleNotifyVersionDestroyed,
	}
}

// SetLifecycleEngine binds the provider to an explicitly shared lifecycle
// engine and registers its notification hooks. A nil engine reattaches the
// store's shared engine.
func (p *Provider) SetLifecycleEngine(engine *secretmanagersvc.LifecycleEngine) {
	if engine == nil {
		engine = secretmanagersvc.SharedLifecycleEngineWithID(p.secrets, "rest", p.lifecycleHooks(), p.hasPublisher)
	} else {
		engine.RegisterHooks("rest", p.lifecycleHooks(), p.hasPublisher)
	}
	setProviderLifecycle(p, engine)
	if g := providerGuardValue(p); g != nil {
		engine.SetEffectBoundary(g)
	}
}

func (p *Provider) trackProjectCtx(ctx context.Context, account string) {
	if account == "" {
		return
	}
	if err := p.withIdle(ctx, "secretmanager.Provider.TrackProject", func(idleCtx context.Context) error {
		return p.mutate(idleCtx, "secretmanager.Provider.TrackProject", func() error {
			p.lifecycleMu.Lock()
			if p.lifecycleSeen == nil {
				p.lifecycleSeen = map[string]struct{}{}
			}
			p.lifecycleSeen[account] = struct{}{}
			p.lifecycleMu.Unlock()
			return nil
		})
	}); err != nil {
		return
	}
	if lc := providerLifecycle(p); lc != nil {
		_ = lc.TrackProjectContext(ctx, account)
	}
}

// Lifecycle notification hooks called from the shared timer engine. Each
// Pub/Sub publish is a guarded tracked effect.

func (p *Provider) lifecycleNotifySecretDeleted(ctx context.Context, project, secretID string, sec storeSecret) error {
	if err := p.effect(ctx, "secretmanager.Provider.notifySecretExpired", func() error { return nil }); err != nil {
		return err
	}
	nr := syntheticRequest(project)
	p.notifySecretDelete(ctx, nr, sec, secretmanagersvc.DeleteTypeExpiration)
	return nil
}

func (p *Provider) lifecycleNotifySecretRotated(ctx context.Context, project, secretID string, sec storeSecret) error {
	if err := p.effect(ctx, "secretmanager.Provider.notifySecretRotated", func() error { return nil }); err != nil {
		return err
	}
	nr := syntheticRequest(project)
	p.notifySecret(ctx, nr, secretmanagersvc.EventSecretRotate, sec)
	return nil
}

func (p *Provider) lifecycleNotifyVersionDestroyed(ctx context.Context, project, secretID string, v storeVersion) error {
	if err := p.effect(ctx, "secretmanager.Provider.notifyVersionDestroyed", func() error { return nil }); err != nil {
		return err
	}
	nr := syntheticRequest(project)
	if parent, perr := p.secrets.GetSecret(ctx, project, secretID); perr == nil {
		p.notifyVersion(ctx, nr, secretmanagersvc.EventSecretVersionDestroy, parent,
			fromStoreVersion(nr, v), parent.ReplicationPolicy())
	}
	return nil
}

// ResetVirtualState cancels all shared Secret Manager lifecycle timers and
// clears the shared in-memory timer registry, surfacing cancellation errors.
func (p *Provider) ResetVirtualState(ctx context.Context) error {
	if lc := providerLifecycle(p); lc != nil {
		return lc.ResetVirtualState(ctx)
	}
	return nil
}
