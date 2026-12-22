package secretmanager

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"jaiscloud/internal/clock"
	secretmanagerstore "jaiscloud/internal/gcp/store/secretmanager"
	"jaiscloud/internal/virtualtime"
)

// ErrSkipRotation aborts RotateSecretIfDue's atomic update when the schedule
// is no longer due under the store lock.
var ErrSkipRotation = errors.New("secret rotation not due")

const (
	// TimerOwnerID is the virtual-time timer owner for Secret Manager. It is
	// shared by the REST provider and gRPC service so deterministic timer ids
	// and owner ordering collapse their lifecycle work to one identity.
	TimerOwnerID = "gcp-secretmanager"
	// Lifecycle timer kinds.
	TimerKindSecretExpire   = "secret-expire"
	TimerKindSecretRotate   = "secret-rotate"
	TimerKindVersionDestroy = "version-destroy"
	// TimerIDPrefix prefixes every deterministic Secret Manager timer id.
	TimerIDPrefix = "gcp-secretmanager/"
)

// VirtualTimerClient is the subset of *virtualtime.Client the lifecycle engine
// uses. Tests may inject a deterministic stub through the transport helpers.
type VirtualTimerClient interface {
	RegisterTimer(ctx context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error)
	CancelTimer(ctx context.Context, timerID string) (*virtualtime.TimerCancelResponse, error)
	Boundary() *virtualtime.EffectBoundary
	EffectiveLimits() virtualtime.Limits
}

// GuardSlot is a mutex-protected holder for a virtual-time EffectBoundary.
// Wiring setters replace the boundary under its lock without re-entering the
// boundary itself, so they are safe inside an Idle transaction while a slot
// BindSlot is waiting. Mutate/Effect are the validated guard boundary methods.
type GuardSlot struct {
	mu sync.RWMutex
	b  *virtualtime.EffectBoundary
}

func NewGuardSlot() *GuardSlot { return &GuardSlot{} }

func (g *GuardSlot) Get() *virtualtime.EffectBoundary {
	if g == nil {
		return nil
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.b
}

func guardSlotSet(g *GuardSlot, b *virtualtime.EffectBoundary) {
	if g == nil {
		return
	}
	g.mu.Lock()
	g.b = b
	g.mu.Unlock()
}

func guardSlotSetIfNil(g *GuardSlot, b *virtualtime.EffectBoundary) {
	if g == nil || b == nil {
		return
	}
	g.mu.Lock()
	if g.b == nil {
		g.b = b
	}
	g.mu.Unlock()
}

func (g *GuardSlot) Set(b *virtualtime.EffectBoundary) {
	guardSlotSet(g, b)
}

func (g *GuardSlot) SetIfNil(b *virtualtime.EffectBoundary) {
	guardSlotSetIfNil(g, b)
}

func (g *GuardSlot) Mutate(ctx context.Context, name string, fn func() error) error {
	if fn == nil {
		return nil
	}
	if b := g.Get(); b != nil {
		return b.Mutate(ctx, name, fn)
	}
	return fn()
}

func (g *GuardSlot) Effect(ctx context.Context, name string, fn func() error) error {
	if fn == nil {
		return nil
	}
	if b := g.Get(); b != nil {
		return b.Effect(ctx, name, fn)
	}
	return fn()
}

// LifecycleHooks are the transport-specific notification effects owned by the
// REST provider and gRPC service.
type LifecycleHooks struct {
	NotifySecretDeleted    func(ctx context.Context, project, secretID string, sec secretmanagerstore.Secret) error
	NotifySecretRotated    func(ctx context.Context, project, secretID string, sec secretmanagerstore.Secret) error
	NotifyVersionDestroyed func(ctx context.Context, project, secretID string, v secretmanagerstore.Version) error
}

type TimerState struct {
	TimerID        string
	IdempotencyKey string
	Due            time.Time
	SlotKey        string
	Kind           string
	ProjectID      string
	SecretID       string
	VersionID      string
}

type DesiredTimer struct {
	TimerID   string
	SlotKey   string
	Kind      string
	Due       time.Time
	ProjectID string
	SecretID  string
	VersionID string
}

type timerPayload struct {
	ProjectID    string    `json:"project"`
	SecretID     string    `json:"secret"`
	VersionID    string    `json:"version,omitempty"`
	Kind         string    `json:"kind"`
	ScheduleTime time.Time `json:"scheduleTime"`
}

type timerSnapshot struct {
	vt       VirtualTimerClient
	timers   map[string]TimerState
	slots    map[string]string
	timerGen map[string]uint64
	guard    *virtualtime.EffectBoundary
}

type hookRegistration struct {
	id     string
	hooks  LifecycleHooks
	active func() bool
}

// LifecycleEngine owns the virtual timers for proactive Secret Manager
// lifecycle transitions shared by the REST provider and gRPC service.
type LifecycleEngine struct {
	secrets secretmanagerstore.Store

	hooksMu sync.RWMutex
	hooks   []hookRegistration

	guard *GuardSlot

	wakeMu   sync.Mutex
	timerMu  sync.Mutex
	vt       VirtualTimerClient
	timers   map[string]TimerState
	slots    map[string]string
	timerGen map[string]uint64

	projectMu sync.Mutex
	projects  map[string]struct{}
}

// NewLifecycleEngine creates an independent lifecycle timer engine.
func NewLifecycleEngine(secrets secretmanagerstore.Store, hooks LifecycleHooks) *LifecycleEngine {
	e := &LifecycleEngine{
		secrets: secrets, guard: NewGuardSlot(),
		timers: make(map[string]TimerState), slots: make(map[string]string),
		timerGen: make(map[string]uint64), projects: make(map[string]struct{}),
	}
	e.RegisterHooks("", hooks, nil)
	return e
}

var sharedLifecycleRegistry = struct {
	mu      sync.Mutex
	engines map[uintptr]*LifecycleEngine
}{engines: make(map[uintptr]*LifecycleEngine)}

func sharedStoreKey(secrets secretmanagerstore.Store) (uintptr, bool) {
	if secrets == nil {
		return 0, false
	}
	v := reflect.ValueOf(secrets)
	switch v.Kind() {
	case reflect.Ptr, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan, reflect.UnsafePointer:
		if v.IsNil() {
			return 0, false
		}
		return v.Pointer(), true
	default:
		return 0, false
	}
}

// SharedLifecycleEngine returns the process-wide lifecycle timer engine for
// the backing store, creating it on first use. The REST provider and gRPC
// service constructed over the same Store therefore share one timer registry,
// one slot map, and one wake serialization domain.
func SharedLifecycleEngine(secrets secretmanagerstore.Store, hooks LifecycleHooks) *LifecycleEngine {
	return SharedLifecycleEngineWithID(secrets, "", hooks, nil)
}

// SharedLifecycleEngineWithID registers hooks under id on the shared engine for
// secrets. Registering the same id again replaces that transport's hooks.
func SharedLifecycleEngineWithID(secrets secretmanagerstore.Store, id string, hooks LifecycleHooks, active func() bool) *LifecycleEngine {
	key, ok := sharedStoreKey(secrets)
	if !ok {
		return NewLifecycleEngine(secrets, hooks)
	}
	sharedLifecycleRegistry.mu.Lock()
	defer sharedLifecycleRegistry.mu.Unlock()
	e := sharedLifecycleRegistry.engines[key]
	if e == nil {
		e = &LifecycleEngine{
			secrets: secrets, guard: NewGuardSlot(),
			timers: make(map[string]TimerState), slots: make(map[string]string),
			timerGen: make(map[string]uint64), projects: make(map[string]struct{}),
		}
		sharedLifecycleRegistry.engines[key] = e
	}
	e.RegisterHooks(id, hooks, active)
	return e
}

// SharedLifecycleEngineForStore returns the already-created shared engine for
// secrets, if any.
func SharedLifecycleEngineForStore(secrets secretmanagerstore.Store) *LifecycleEngine {
	key, ok := sharedStoreKey(secrets)
	if !ok {
		return nil
	}
	sharedLifecycleRegistry.mu.Lock()
	defer sharedLifecycleRegistry.mu.Unlock()
	return sharedLifecycleRegistry.engines[key]
}

func engineGuardValue(e *LifecycleEngine) *virtualtime.EffectBoundary {
	if e == nil || e.guard == nil {
		return nil
	}
	return e.guard.Get()
}

func setEngineGuard(e *LifecycleEngine, guard *virtualtime.EffectBoundary) {
	if e == nil || e.guard == nil {
		return
	}
	e.guard.Set(guard)
}

func registerEngineHooks(e *LifecycleEngine, id string, hooks LifecycleHooks, active func() bool) {
	e.hooksMu.Lock()
	defer e.hooksMu.Unlock()
	reg := hookRegistration{id: id, hooks: hooks, active: active}
	for i := range e.hooks {
		if e.hooks[i].id == id {
			e.hooks[i] = reg
			return
		}
	}
	e.hooks = append(e.hooks, reg)
}

// RegisterHooks attaches transport-specific notification hooks. When several
// transports are registered over the same store, only the first active hook
// set (for example the one with a configured publisher) publishes each event,
// preventing duplicate Pub/Sub notifications across REST/gRPC. It is a plain
// mutex-protected wiring setter with no guard/boundary re-entry.
func (e *LifecycleEngine) RegisterHooks(id string, hooks LifecycleHooks, active func() bool) {
	if e == nil {
		return
	}
	registerEngineHooks(e, id, hooks, active)
}

func (e *LifecycleEngine) hookList() []hookRegistration {
	e.hooksMu.RLock()
	defer e.hooksMu.RUnlock()
	out := make([]hookRegistration, len(e.hooks))
	copy(out, e.hooks)
	return out
}

func (e *LifecycleEngine) notifySecretDeleted(ctx context.Context, project, secretID string, sec secretmanagerstore.Secret) error {
	for _, reg := range e.hookList() {
		if reg.active != nil && !reg.active() {
			continue
		}
		if reg.hooks.NotifySecretDeleted != nil {
			return reg.hooks.NotifySecretDeleted(ctx, project, secretID, sec)
		}
	}
	return nil
}

func (e *LifecycleEngine) notifySecretRotated(ctx context.Context, project, secretID string, sec secretmanagerstore.Secret) error {
	for _, reg := range e.hookList() {
		if reg.active != nil && !reg.active() {
			continue
		}
		if reg.hooks.NotifySecretRotated != nil {
			return reg.hooks.NotifySecretRotated(ctx, project, secretID, sec)
		}
	}
	return nil
}

func (e *LifecycleEngine) notifyVersionDestroyed(ctx context.Context, project, secretID string, v secretmanagerstore.Version) error {
	for _, reg := range e.hookList() {
		if reg.active != nil && !reg.active() {
			continue
		}
		if reg.hooks.NotifyVersionDestroyed != nil {
			return reg.hooks.NotifyVersionDestroyed(ctx, project, secretID, v)
		}
	}
	return nil
}

// currentTime returns the slot/committed instant visible to the attached
// virtual-time client, falling back to clock.Now for tests and default mode.
func (e *LifecycleEngine) currentTime() time.Time {
	return e.currentTimeFromClient(e.virtualClient())
}

// CurrentTime returns the current slot/committed virtual instant when attached
// to a virtual-time client, otherwise clock.Now (default mode).
func (e *LifecycleEngine) CurrentTime() time.Time {
	return e.currentTime()
}

func (e *LifecycleEngine) currentTimeFromClient(vt VirtualTimerClient) time.Time {
	if vt != nil {
		if src, ok := vt.(interface{ VisibleTime() time.Time }); ok {
			if t := src.VisibleTime(); !t.IsZero() {
				return t.UTC()
			}
		}
		if src, ok := vt.(interface{ CommittedTime() time.Time }); ok {
			if t := src.CommittedTime(); !t.IsZero() {
				return t.UTC()
			}
		}
	}
	return clock.Now().UTC()
}

func (e *LifecycleEngine) mutate(ctx context.Context, name string, fn func() error) error {
	if fn == nil {
		return nil
	}
	if e.guard != nil {
		return e.guard.Mutate(ctx, name, fn)
	}
	return fn()
}

type secretIdleBoundary interface {
	Idle(ctx context.Context, name string, fn func(context.Context) error) error
}

func (e *LifecycleEngine) withIdle(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return nil
	}
	var b *virtualtime.EffectBoundary
	if g := engineGuardValue(e); g != nil {
		b = g
	} else if vt := e.virtualClient(); vt != nil {
		b = vt.Boundary()
	}
	if b == nil {
		return fn(ctx)
	}
	if ig, ok := any(b).(secretIdleBoundary); ok {
		return ig.Idle(ctx, name, fn)
	}
	return b.Mutate(ctx, name, func() error { return fn(ctx) })
}

func (e *LifecycleEngine) ensureGuard(ctx context.Context, name string) error {
	return e.mutate(ctx, name, func() error { return nil })
}

// SetEffectBoundary attaches or clears the virtual-time guard. It is a plain
// mutex-protected wiring setter: it never re-enters the effect boundary, so it
// is safe inside an Idle transaction while a slot BindSlot is waiting.
func (e *LifecycleEngine) SetEffectBoundary(guard *virtualtime.EffectBoundary) {
	if e == nil {
		return
	}
	setEngineGuard(e, guard)
}

// Guard returns the attached effect boundary (or nil).
func (e *LifecycleEngine) Guard() *virtualtime.EffectBoundary {
	if g := engineGuardValue(e); g != nil {
		return g
	}
	if vt := e.virtualClient(); vt != nil {
		return vt.Boundary()
	}
	return nil
}

func (e *LifecycleEngine) currentBoundary() *virtualtime.EffectBoundary { return e.Guard() }

// IsVirtualMode reports whether a virtual timer client is attached.
func (e *LifecycleEngine) IsVirtualMode() bool { return e.virtualClient() != nil }

func (e *LifecycleEngine) virtualClient() VirtualTimerClient {
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	return e.vt
}

// TrackProject records a project for virtual timer reconciliation.
func (e *LifecycleEngine) TrackProject(project string) {
	if project == "" {
		return
	}
	_ = e.withIdle(context.Background(), "secretmanager.LifecycleEngine.TrackProject", func(ctx context.Context) error {
		return e.recordProject(ctx, project)
	})
}

func (e *LifecycleEngine) TrackProjectContext(ctx context.Context, project string) error {
	if project == "" {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		return e.recordProject(ctx, project)
	}
	return e.withIdle(ctx, "secretmanager.LifecycleEngine.TrackProject", func(idleCtx context.Context) error {
		return e.recordProject(idleCtx, project)
	})
}

func (e *LifecycleEngine) recordProject(ctx context.Context, project string) error {
	if project == "" {
		return nil
	}
	return e.mutate(ctx, "secretmanager.LifecycleEngine.TrackProject", func() error {
		e.projectMu.Lock()
		defer e.projectMu.Unlock()
		if e.projects == nil {
			e.projects = make(map[string]struct{})
		}
		e.projects[project] = struct{}{}
		return nil
	})
}

func (e *LifecycleEngine) trackedProjects(ctx context.Context) []string {
	var out []string
	_ = e.mutate(ctx, "secretmanager.LifecycleEngine.trackedProjects", func() error {
		e.projectMu.Lock()
		defer e.projectMu.Unlock()
		out = make([]string, 0, len(e.projects))
		for p := range e.projects {
			out = append(out, p)
		}
		sort.Strings(out)
		return nil
	})
	return out
}

// --- attach/reconcile ---

func (e *LifecycleEngine) SetVirtualTimer(client *virtualtime.Client) {
	if err := e.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("secretmanager: configure virtual timer rejected", "err", err)
	}
}

func (e *LifecycleEngine) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	var vt VirtualTimerClient
	if client != nil {
		vt = client
	}
	return e.SetVirtualTimerClientContext(ctx, vt)
}

func (e *LifecycleEngine) SetVirtualTimerClient(client VirtualTimerClient) {
	if err := e.SetVirtualTimerClientContext(context.Background(), client); err != nil {
		slog.Warn("secretmanager: configure virtual timer failed", "err", err)
	}
}

func (e *LifecycleEngine) SetVirtualTimerClientContext(ctx context.Context, client VirtualTimerClient) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := e.ensureFenceContext(ctx, "virtual timer attach"); err != nil {
		return err
	}
	if client != nil {
		if err := secretFenceContextAllowed(ctx, client.Boundary(), "virtual timer attach"); err != nil {
			return err
		}
	}
	reserve := e.currentBoundary()
	if reserve == nil && client != nil {
		reserve = client.Boundary()
	}
	return e.withIdle(ctx, "secretmanager.LifecycleEngine.SetVirtualTimer", func(idleCtx context.Context) error {
		oldClient := e.virtualClient()
		if oldClient == client {
			if client == nil {
				return nil
			}
			return e.reconcileVirtualTimersTx(idleCtx)
		}
		snap := e.snapshotTimers()
		oldGuard := engineGuardValue(e)
		if client != nil && oldGuard == nil {
			if b := client.Boundary(); b != nil {
				setEngineGuard(e, b)
			}
		}
		if client == nil {
			if oldClient != nil && len(snap.timers) > 0 {
				if err := e.cancelAllAuthorityTimersTx(idleCtx, oldClient, snap); err != nil {
					return err
				}
			}
			if err := e.replaceTimerState(idleCtx, nil, timerSnapshot{}); err != nil {
				return err
			}
			if oldGuard != engineGuardValue(e) {
				_ = e.restoreGuard(idleCtx, oldGuard)
			}
			return nil
		}
		if err := e.replaceTimerState(idleCtx, client, timerSnapshot{}); err != nil {
			return err
		}
		if err := e.reconcileVirtualTimersTx(idleCtx); err != nil {
			newSnap := e.snapshotTimers()
			compErrs := e.compensateNewTimers(idleCtx, client, newSnap, snap)
			if rerr := e.replaceTimerState(idleCtx, oldClient, snap); rerr != nil {
				compErrs = append(compErrs, fmt.Errorf("secretmanager: rollback virtual timer state: %w", rerr))
			}
			if oldGuard != engineGuardValue(e) {
				if gerr := e.restoreGuard(idleCtx, oldGuard); gerr != nil {
					compErrs = append(compErrs, fmt.Errorf("secretmanager: rollback effect boundary: %w", gerr))
				}
			}
			return errors.Join(append([]error{err}, compErrs...)...)
		}
		newSnap := e.snapshotTimers()
		if oldClient != nil && len(snap.timers) > 0 {
			var obsolete []string
			for id := range snap.timers {
				if _, reused := newSnap.timers[id]; !reused {
					obsolete = append(obsolete, id)
				}
			}
			sort.Strings(obsolete)
			for _, id := range obsolete {
				if _, cerr := oldClient.CancelTimer(idleCtx, id); cerr != nil {
					return cerr
				}
			}
		}
		return nil
	})
}

func (e *LifecycleEngine) restoreGuard(_ context.Context, guard *virtualtime.EffectBoundary) error {
	setEngineGuard(e, guard)
	return nil
}

func (e *LifecycleEngine) compensateNewTimers(ctx context.Context, client VirtualTimerClient, newSnap, oldSnap timerSnapshot) []error {
	var errs []error
	for id := range newSnap.timers {
		if _, reused := oldSnap.timers[id]; reused {
			continue
		}
		if _, cerr := client.CancelTimer(ctx, id); cerr != nil {
			errs = append(errs, fmt.Errorf("secretmanager: compensate cancel timer %s: %w", id, cerr))
		}
	}
	return errs
}

func (e *LifecycleEngine) cancelAllAuthorityTimersTx(ctx context.Context, client VirtualTimerClient, snap timerSnapshot) error {
	ids := make([]string, 0, len(snap.timers))
	for id := range snap.timers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var errs []error
	for _, id := range ids {
		if _, err := client.CancelTimer(ctx, id); err != nil {
			errs = append(errs, fmt.Errorf("secretmanager: cancel timer %s: %w", id, err))
		}
	}
	return errors.Join(errs...)
}

func (e *LifecycleEngine) snapshotTimers() timerSnapshot {
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	return e.snapshotTimersLocked()
}

func (e *LifecycleEngine) snapshotTimersLocked() timerSnapshot {
	snap := timerSnapshot{
		vt: e.vt, timers: make(map[string]TimerState, len(e.timers)),
		slots: make(map[string]string, len(e.slots)), timerGen: make(map[string]uint64, len(e.timerGen)),
		guard: engineGuardValue(e),
	}
	for k, v := range e.timers {
		snap.timers[k] = v
	}
	for k, v := range e.slots {
		snap.slots[k] = v
	}
	for k, v := range e.timerGen {
		snap.timerGen[k] = v
	}
	return snap
}

func (e *LifecycleEngine) replaceTimerState(ctx context.Context, client VirtualTimerClient, snap timerSnapshot) error {
	return e.mutate(ctx, "secretmanager.LifecycleEngine.replaceTimerState", func() error {
		e.timerMu.Lock()
		defer e.timerMu.Unlock()
		e.vt = client
		e.timers = make(map[string]TimerState, len(snap.timers))
		for k, v := range snap.timers {
			e.timers[k] = v
		}
		e.slots = make(map[string]string, len(snap.slots))
		for k, v := range snap.slots {
			e.slots[k] = v
		}
		e.timerGen = make(map[string]uint64, len(snap.timerGen))
		for k, v := range snap.timerGen {
			e.timerGen[k] = v
		}
		return nil
	})
}

func secretFenceContextAllowed(ctx context.Context, b *virtualtime.EffectBoundary, op string) error {
	if b == nil || !b.Fenced() {
		return nil
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"secretmanager: "+op+" rejected while virtual-time slot fence is active without a tracked slot context")
	}
	if virtualtime.WakeTokenFromContext(ctx) == "" && virtualtime.DrainTokenFromContext(ctx) == "" {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"secretmanager: "+op+" rejected while virtual-time slot fence is active without a wake or drain token")
	}
	return nil
}

func (e *LifecycleEngine) ensureFenceContext(ctx context.Context, op string) error {
	return secretFenceContextAllowed(ctx, e.currentBoundary(), op)
}

// ReconcileVirtualTimers registers timers for all existing secrets, rotation
// schedules, expirations and scheduled version destructions in tracked
// projects.
func (e *LifecycleEngine) ReconcileVirtualTimers(ctx context.Context) error {
	if e.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		return e.reconcileVirtualTimersTx(ctx)
	}
	if err := e.ensureFenceContext(ctx, "virtual timer reconcile"); err != nil {
		return err
	}
	return e.withIdle(ctx, "secretmanager.LifecycleEngine.ReconcileVirtualTimers", func(idleCtx context.Context) error {
		return e.reconcileVirtualTimersTx(idleCtx)
	})
}

type reconcileEvent struct {
	due      time.Time
	timerID  string
	kind     string
	project  string
	secretID string
	version  string
}

type reconcileSecretRef struct {
	project  string
	secretID string
}

// reconcileVirtualTimersTx first applies lifecycle transitions that are
// already due at the current slot/committed instant, then arms future timers.
// Overdue restored timers therefore never hit the authority's TimerInPast
// rejection: the transition happens now and only its successor (with due >
// committed) is registered.
func (e *LifecycleEngine) reconcileVirtualTimersTx(ctx context.Context) error {
	if e.virtualClient() == nil {
		return nil
	}
	if err := e.ensureGuard(ctx, "secretmanager.LifecycleEngine.ReconcileVirtualTimers"); err != nil {
		return err
	}
	now := e.currentTime()
	var (
		errs   []error
		events []reconcileEvent
		refs   []reconcileSecretRef
	)
	for _, project := range e.trackedProjects(ctx) {
		secrets, err := e.secrets.ListSecrets(ctx, project)
		if err != nil {
			errs = append(errs, fmt.Errorf("secretmanager: list secrets for %s: %w", project, err))
			continue
		}
		for _, sec := range secrets {
			refs = append(refs, reconcileSecretRef{project: project, secretID: sec.ID})
			evs, cerr := e.collectSecretOverdueEvents(ctx, project, sec, now)
			if cerr != nil {
				errs = append(errs, cerr)
				continue
			}
			events = append(events, evs...)
		}
	}
	sort.Slice(events, func(i, j int) bool {
		if !events[i].due.Equal(events[j].due) {
			return events[i].due.Before(events[j].due)
		}
		return events[i].timerID < events[j].timerID
	})
	deleted := make(map[string]bool)
	for _, ev := range events {
		secKey := ev.project + "\x00" + ev.secretID
		if deleted[secKey] {
			continue
		}
		switch ev.kind {
		case TimerKindSecretExpire:
			var expired secretmanagerstore.Secret
			var didDelete bool
			if err := e.mutate(ctx, "secretmanager.LifecycleEngine.ReconcileExpire", func() error {
				var xerr error
				expired, didDelete, xerr = ExpireSecretIfDueAt(ctx, e.secrets, ev.project, ev.secretID, now)
				return xerr
			}); err != nil {
				errs = append(errs, err)
				continue
			}
			if didDelete {
				deleted[secKey] = true
				if err := e.notifySecretDeleted(ctx, ev.project, ev.secretID, expired); err != nil {
					errs = append(errs, fmt.Errorf("notify reconciled secret expiration: %w", err))
				}
			}
		case TimerKindSecretRotate:
			if _, gerr := e.secrets.GetSecret(ctx, ev.project, ev.secretID); gerr != nil {
				if errors.Is(gerr, secretmanagerstore.ErrNoSuchSecret) {
					continue
				}
				errs = append(errs, gerr)
				continue
			}
			var updated secretmanagerstore.Secret
			var rotated bool
			if err := e.mutate(ctx, "secretmanager.LifecycleEngine.ReconcileRotate", func() error {
				var rerr error
				updated, rotated, rerr = RotateSecretIfDueAt(ctx, e.secrets, ev.project, ev.secretID, now)
				return rerr
			}); err != nil {
				if errors.Is(err, secretmanagerstore.ErrNoSuchSecret) {
					continue
				}
				errs = append(errs, err)
				continue
			}
			if rotated {
				if err := e.notifySecretRotated(ctx, ev.project, ev.secretID, updated); err != nil {
					errs = append(errs, fmt.Errorf("notify reconciled secret rotation: %w", err))
				}
			}
		case TimerKindVersionDestroy:
			v, gerr := e.secrets.GetVersion(ctx, ev.project, ev.secretID, ev.version)
			if gerr != nil {
				if errors.Is(gerr, secretmanagerstore.ErrNoSuchVersion) || errors.Is(gerr, secretmanagerstore.ErrNoSuchSecret) {
					continue
				}
				errs = append(errs, gerr)
				continue
			}
			var updated secretmanagerstore.Version
			var destroyed bool
			if err := e.mutate(ctx, "secretmanager.LifecycleEngine.ReconcileDestroy", func() error {
				updated, destroyed = FinalizeScheduledDestroyAt(ctx, e.secrets, ev.project, ev.secretID, v, now)
				return nil
			}); err != nil {
				errs = append(errs, err)
				continue
			}
			if destroyed {
				if err := e.notifyVersionDestroyed(ctx, ev.project, ev.secretID, updated); err != nil {
					errs = append(errs, fmt.Errorf("notify reconciled version destruction: %w", err))
				}
			}
		}
	}

	for _, ref := range refs {
		match := func(slot string) bool { return slotBelongsToSecret(slot, ref.project, ref.secretID) }
		if deleted[ref.project+"\x00"+ref.secretID] {
			if err := e.syncTimersTx(ctx, match, nil); err != nil {
				errs = append(errs, err)
			}
			continue
		}
		fresh, ferr := e.secrets.GetSecret(ctx, ref.project, ref.secretID)
		if ferr != nil {
			if errors.Is(ferr, secretmanagerstore.ErrNoSuchSecret) {
				if err := e.syncTimersTx(ctx, match, nil); err != nil {
					errs = append(errs, err)
				}
				continue
			}
			errs = append(errs, ferr)
			continue
		}
		if err := e.SyncSecretTimersAndVersionsTx(ctx, ref.project, fresh); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (e *LifecycleEngine) collectSecretOverdueEvents(ctx context.Context, project string, sec secretmanagerstore.Secret, now time.Time) ([]reconcileEvent, error) {
	var events []reconcileEvent
	if !sec.ExpireTime.IsZero() && !now.Before(sec.ExpireTime) {
		due := sec.ExpireTime.UTC()
		events = append(events, reconcileEvent{
			due: due, timerID: SecretExpireTimerID(project, sec.ID, due),
			kind: TimerKindSecretExpire, project: project, secretID: sec.ID,
		})
	}
	if sec.Rotation != nil && sec.Rotation.NextRotationTime != "" {
		if next, perr := time.Parse(time.RFC3339Nano, sec.Rotation.NextRotationTime); perr == nil && !next.IsZero() && !now.Before(next) {
			due := next.UTC()
			events = append(events, reconcileEvent{
				due: due, timerID: SecretRotationTimerID(project, sec.ID, due),
				kind: TimerKindSecretRotate, project: project, secretID: sec.ID,
			})
		}
	}
	versions, verr := e.secrets.ListVersions(ctx, project, sec.ID)
	if verr != nil {
		return events, verr
	}
	for _, v := range versions {
		if v.State == "DESTROYED" || v.ScheduledDestroyTime.IsZero() || now.Before(v.ScheduledDestroyTime) {
			continue
		}
		due := v.ScheduledDestroyTime.UTC()
		events = append(events, reconcileEvent{
			due: due, timerID: VersionDestroyTimerID(project, sec.ID, v.VersionID, due),
			kind: TimerKindVersionDestroy, project: project, secretID: sec.ID, version: v.VersionID,
		})
	}
	return events, nil
}

// --- identity ---

func b64(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }

func unB64(s string) (string, bool) {
	if s == "-" {
		return "", true
	}
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return "", false
	}
	return string(b), true
}

func timerNanos(t time.Time) string { return strconv.FormatInt(t.UTC().UnixNano(), 10) }

func SecretExpireTimerID(project, secretID string, due time.Time) string {
	return TimerIDPrefix + TimerKindSecretExpire + "/" + project + "/" + b64(secretID) + "/-/" + timerNanos(due)
}

func SecretRotationTimerID(project, secretID string, due time.Time) string {
	return TimerIDPrefix + TimerKindSecretRotate + "/" + project + "/" + b64(secretID) + "/-/" + timerNanos(due)
}

func VersionDestroyTimerID(project, secretID, versionID string, due time.Time) string {
	return TimerIDPrefix + TimerKindVersionDestroy + "/" + project + "/" + b64(secretID) + "/" + b64(versionID) + "/" + timerNanos(due)
}

// ParseTimerID parses a deterministic Secret Manager timer id.
func ParseTimerID(timerID string) (kind, project, secretID, versionID string, due time.Time, ok bool) {
	if !strings.HasPrefix(timerID, TimerIDPrefix) {
		return
	}
	parts := strings.Split(strings.TrimPrefix(timerID, TimerIDPrefix), "/")
	if len(parts) != 5 {
		return
	}
	kind = parts[0]
	if kind != TimerKindSecretExpire && kind != TimerKindSecretRotate && kind != TimerKindVersionDestroy {
		return
	}
	project = parts[1]
	var okS, okV bool
	secretID, okS = unB64(parts[2])
	versionID, okV = unB64(parts[3])
	nanos, err := strconv.ParseInt(parts[4], 10, 64)
	if !okS || !okV || err != nil || nanos <= 0 || project == "" || secretID == "" {
		return "", "", "", "", time.Time{}, false
	}
	if kind == TimerKindVersionDestroy {
		if versionID == "" {
			return "", "", "", "", time.Time{}, false
		}
	} else if versionID != "" {
		return "", "", "", "", time.Time{}, false
	}
	return kind, project, secretID, versionID, time.Unix(0, nanos).UTC(), true
}

func expireSlot(project, secretID string) string {
	return "expire|" + project + "\x00" + secretID
}
func rotateSlot(project, secretID string) string {
	return "rotate|" + project + "\x00" + secretID
}
func destroySlot(project, secretID, versionID string) string {
	return "destroy|" + project + "\x00" + secretID + "\x00" + versionID
}

func slotBelongsToSecret(slot, project, secretID string) bool {
	i := strings.IndexByte(slot, '|')
	if i < 0 {
		return false
	}
	rest := slot[i+1:]
	prefix := project + "\x00" + secretID
	return rest == prefix || strings.HasPrefix(rest, prefix+"\x00")
}

func DesiredSecretTimers(project string, sec secretmanagerstore.Secret) map[string]DesiredTimer {
	out := make(map[string]DesiredTimer)
	if !sec.ExpireTime.IsZero() {
		due := sec.ExpireTime.UTC()
		slot := expireSlot(project, sec.ID)
		out[slot] = DesiredTimer{
			TimerID: SecretExpireTimerID(project, sec.ID, due), SlotKey: slot,
			Kind: TimerKindSecretExpire, Due: due, ProjectID: project, SecretID: sec.ID,
		}
	}
	if sec.Rotation != nil && sec.Rotation.NextRotationTime != "" {
		if next, err := time.Parse(time.RFC3339Nano, sec.Rotation.NextRotationTime); err == nil && !next.IsZero() {
			due := next.UTC()
			slot := rotateSlot(project, sec.ID)
			out[slot] = DesiredTimer{
				TimerID: SecretRotationTimerID(project, sec.ID, due), SlotKey: slot,
				Kind: TimerKindSecretRotate, Due: due, ProjectID: project, SecretID: sec.ID,
			}
		}
	}
	return out
}

func DesiredVersionDestroyTimer(project, secretID string, v secretmanagerstore.Version) (DesiredTimer, bool) {
	if v.State == "DESTROYED" || v.ScheduledDestroyTime.IsZero() {
		return DesiredTimer{}, false
	}
	due := v.ScheduledDestroyTime.UTC()
	slot := destroySlot(project, secretID, v.VersionID)
	return DesiredTimer{
		TimerID: VersionDestroyTimerID(project, secretID, v.VersionID, due), SlotKey: slot,
		Kind: TimerKindVersionDestroy, Due: due, ProjectID: project, SecretID: secretID, VersionID: v.VersionID,
	}, true
}

// --- sync entry points used by CRUD ---

func (e *LifecycleEngine) SyncSecretTimers(ctx context.Context, project string, sec secretmanagerstore.Secret) error {
	if e.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	match := func(slot string) bool {
		return slot == expireSlot(project, sec.ID) || slot == rotateSlot(project, sec.ID)
	}
	desired := DesiredSecretTimers(project, sec)
	return e.syncWithIdleOrSlot(ctx, "secretmanager.LifecycleEngine.SyncSecretTimers", match, desired)
}

func (e *LifecycleEngine) SyncSecretTimersAndVersionsTx(ctx context.Context, project string, sec secretmanagerstore.Secret) error {
	if e.virtualClient() == nil {
		return nil
	}
	versions, err := e.secrets.ListVersions(ctx, project, sec.ID)
	if err != nil {
		// Secret may be gone; still sync secret-level timers as absent.
		versions = nil
	}
	desired := DesiredSecretTimers(project, sec)
	for _, v := range versions {
		if d, ok := DesiredVersionDestroyTimer(project, sec.ID, v); ok {
			desired[d.SlotKey] = d
		}
	}
	match := func(slot string) bool { return slotBelongsToSecret(slot, project, sec.ID) }
	return e.syncTimersTx(ctx, match, desired)
}

func (e *LifecycleEngine) SyncSecretAndVersions(ctx context.Context, project, secretID string) error {
	if e.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	match := func(slot string) bool { return slotBelongsToSecret(slot, project, secretID) }
	return e.withIdle(ctx, "secretmanager.LifecycleEngine.SyncSecretAndVersions", func(idleCtx context.Context) error {
		return e.syncSecretAndVersionsTx(idleCtx, project, secretID, match)
	})
}

func (e *LifecycleEngine) syncSecretAndVersionsTx(ctx context.Context, project, secretID string, match func(string) bool) error {
	sec, err := e.secrets.GetSecret(ctx, project, secretID)
	if err != nil {
		if errors.Is(err, secretmanagerstore.ErrNoSuchSecret) {
			return e.syncTimersTx(ctx, match, nil)
		}
		return err
	}
	return e.SyncSecretTimersAndVersionsTx(ctx, project, sec)
}

func (e *LifecycleEngine) SyncVersionTimer(ctx context.Context, project, secretID string, v secretmanagerstore.Version) error {
	if e.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	slot := destroySlot(project, secretID, v.VersionID)
	match := func(s string) bool { return s == slot }
	desired := make(map[string]DesiredTimer)
	if d, ok := DesiredVersionDestroyTimer(project, secretID, v); ok {
		desired[slot] = d
	}
	return e.syncWithIdleOrSlot(ctx, "secretmanager.LifecycleEngine.SyncVersionTimer", match, desired)
}

// retireSecretTimersAfterExpire removes local timer slots for an expired secret
// after its expiration wake. During an active wake, authority cancellation of
// due-now sibling timers can legitimately fail with TimerLocked/SlotFenced
// (the slot fence owns those due timers). Those cancellations are deferred to
// the sibling stale wake, local slot state is retired, and the expiration wake
// still completes AckOK; stale sibling wakes for the missing secret then AckOK
// without re-notifying.
func (e *LifecycleEngine) retireSecretTimersAfterExpire(ctx context.Context, project, secretID string) error {
	if e.virtualClient() == nil {
		return nil
	}
	if err := e.ensureGuard(ctx, "secretmanager.LifecycleEngine.retireSecretTimersAfterExpire"); err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	inWake := virtualtime.WakeTokenFromContext(ctx) != ""
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		inWake = true
	}
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	if e.vt == nil {
		return nil
	}
	var slots []string
	for slot := range e.slots {
		if slotBelongsToSecret(slot, project, secretID) {
			slots = append(slots, slot)
		}
	}
	sort.Strings(slots)
	var errs []error
	for _, slot := range slots {
		timerID := e.slots[slot]
		_, cerr := e.vt.CancelTimer(ctx, timerID)
		if cerr != nil {
			deferred := virtualtime.IsCode(cerr, virtualtime.CodeTimerLocked) ||
				virtualtime.IsCode(cerr, virtualtime.CodeSlotFenced)
			if !(inWake && deferred) {
				errs = append(errs, fmt.Errorf("cancel secret timer %s: %w", timerID, cerr))
				continue
			}
		}
		if rerr := e.recordCancelLocalLocked(ctx, slot, timerID); rerr != nil {
			errs = append(errs, rerr)
		}
	}
	return errors.Join(errs...)
}

func (e *LifecycleEngine) CancelSecretTimers(ctx context.Context, project, secretID string) error {
	if e.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	match := func(slot string) bool { return slotBelongsToSecret(slot, project, secretID) }
	return e.syncWithIdleOrSlot(ctx, "secretmanager.LifecycleEngine.CancelSecretTimers", match, nil)
}

func (e *LifecycleEngine) syncWithIdleOrSlot(ctx context.Context, name string, match func(string) bool, desired map[string]DesiredTimer) error {
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		return e.syncTimersTx(ctx, match, desired)
	}
	return e.withIdle(ctx, name, func(idleCtx context.Context) error {
		return e.syncTimersTx(idleCtx, match, desired)
	})
}

func (e *LifecycleEngine) syncTimersTx(ctx context.Context, match func(string) bool, desired map[string]DesiredTimer) error {
	if err := e.ensureGuard(ctx, "secretmanager.LifecycleEngine.syncTimers"); err != nil {
		return err
	}
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	if e.vt == nil {
		return nil
	}
	scopeSnap := make(map[string]TimerState)
	for slot, id := range e.slots {
		if !match(slot) {
			continue
		}
		if st, ok := e.timers[id]; ok {
			scopeSnap[slot] = st
		}
	}
	slotSet := make(map[string]bool)
	for slot := range scopeSnap {
		slotSet[slot] = true
	}
	for slot := range desired {
		if match(slot) {
			slotSet[slot] = true
		}
	}
	slots := make([]string, 0, len(slotSet))
	for slot := range slotSet {
		slots = append(slots, slot)
	}
	sort.Strings(slots)
	now := e.currentTimeFromClient(e.vt)

	var applyErr error
	for _, slot := range slots {
		old, hasOld := scopeSnap[slot]
		des, hasDes := desired[slot]
		if hasDes && !match(slot) {
			hasDes = false
		}
		// Never register a past-due timer: reconcile processes overdue state
		// first; this guard protects any remaining CRUD sync path.
		if hasDes && des.Due.Before(now) {
			hasDes = false
		}
		if hasOld && hasDes && old.TimerID == des.TimerID && old.Due.Equal(des.Due) {
			continue
		}
		if hasDes {
			// Register the replacement before canceling the old occurrence so
			// a registration failure leaves the previous timer untouched.
			newState, err := e.registerTimerAuthorityLocked(ctx, des)
			if err != nil {
				applyErr = err
				break
			}
			oldID := ""
			if hasOld {
				oldID = old.TimerID
				if err := e.cancelTimerAuthorityLocked(ctx, old.TimerID); err != nil {
					_ = e.cancelTimerAuthorityIgnore(ctx, newState.TimerID)
					applyErr = err
					break
				}
			}
			if err := e.recordTimerLocalReplaceLocked(ctx, newState, oldID); err != nil {
				_ = e.cancelTimerAuthorityIgnore(ctx, newState.TimerID)
				applyErr = err
				break
			}
			continue
		}
		if hasOld {
			if err := e.cancelTimerAuthorityLocked(ctx, old.TimerID); err != nil {
				applyErr = err
				break
			}
			if err := e.recordCancelLocalLocked(ctx, slot, old.TimerID); err != nil {
				applyErr = err
				break
			}
		}
	}
	if applyErr != nil {
		if restoreErr := e.restoreScopeSnapshotLocked(ctx, match, scopeSnap); restoreErr != nil {
			return errors.Join(applyErr, fmt.Errorf("secretmanager: rollback timers: %w", restoreErr))
		}
		return applyErr
	}
	return nil
}

func (e *LifecycleEngine) restoreScopeSnapshotLocked(ctx context.Context, match func(string) bool, snap map[string]TimerState) error {
	cur := make(map[string]TimerState)
	for slot, id := range e.slots {
		if !match(slot) {
			continue
		}
		if st, ok := e.timers[id]; ok {
			cur[slot] = st
		}
	}
	slotSet := make(map[string]bool)
	for slot := range cur {
		slotSet[slot] = true
	}
	for slot := range snap {
		slotSet[slot] = true
	}
	slots := make([]string, 0, len(slotSet))
	for slot := range slotSet {
		slots = append(slots, slot)
	}
	sort.Strings(slots)
	var errs []error
	for _, slot := range slots {
		c, hasC := cur[slot]
		o, hasO := snap[slot]
		if hasC && hasO && c.TimerID == o.TimerID && c.Due.Equal(o.Due) {
			continue
		}
		if hasC {
			if err := e.cancelTimerAuthorityLocked(ctx, c.TimerID); err != nil {
				errs = append(errs, err)
				continue
			}
			if err := e.recordCancelLocalLocked(ctx, slot, c.TimerID); err != nil {
				errs = append(errs, err)
				continue
			}
		}
		if hasO {
			newState, err := e.registerTimerAuthorityLocked(ctx, DesiredTimer{
				TimerID: o.TimerID, SlotKey: o.SlotKey, Kind: o.Kind, Due: o.Due,
				ProjectID: o.ProjectID, SecretID: o.SecretID, VersionID: o.VersionID,
			})
			if err != nil {
				errs = append(errs, err)
				continue
			}
			if err := e.recordTimerLocalLocked(ctx, newState); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

func (e *LifecycleEngine) registerTimerAuthorityLocked(ctx context.Context, d DesiredTimer) (TimerState, error) {
	if e.vt == nil {
		return TimerState{}, errors.New("secretmanager: virtual timer client is not configured")
	}
	idem := d.TimerID + "/g" + strconv.FormatUint(e.timerGen[d.SlotKey], 10)
	payload, err := json.Marshal(timerPayload{
		ProjectID: d.ProjectID, SecretID: d.SecretID, VersionID: d.VersionID,
		Kind: d.Kind, ScheduleTime: d.Due.UTC(),
	})
	if err != nil {
		return TimerState{}, err
	}
	resp, err := e.vt.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
		TimerID: d.TimerID, IdempotencyKey: idem, OwnerID: TimerOwnerID,
		DueTime: virtualtime.NewTimestamp(d.Due), Kind: d.Kind, Payload: payload,
	})
	if err != nil {
		return TimerState{}, err
	}
	if resp == nil {
		return TimerState{}, errors.New("secretmanager: virtual timer registration returned no response")
	}
	if resp.Timer.State != "" && resp.Timer.State != "pending" {
		return TimerState{}, fmt.Errorf("secretmanager: virtual timer %s registered in state %q", d.TimerID, resp.Timer.State)
	}
	return TimerState{
		TimerID: d.TimerID, IdempotencyKey: idem, Due: d.Due.UTC(), SlotKey: d.SlotKey,
		Kind: d.Kind, ProjectID: d.ProjectID, SecretID: d.SecretID, VersionID: d.VersionID,
	}, nil
}

func (e *LifecycleEngine) cancelTimerAuthorityLocked(ctx context.Context, timerID string) error {
	if e.vt == nil {
		return errors.New("secretmanager: virtual timer client is not configured")
	}
	_, err := e.vt.CancelTimer(ctx, timerID)
	return err
}

func (e *LifecycleEngine) cancelTimerAuthorityIgnore(ctx context.Context, timerID string) error {
	if e.vt == nil {
		return nil
	}
	_, err := e.vt.CancelTimer(ctx, timerID)
	return err
}

func (e *LifecycleEngine) recordTimerLocalLocked(ctx context.Context, st TimerState) error {
	return e.recordTimerLocalReplaceLocked(ctx, st, "")
}

func (e *LifecycleEngine) recordTimerLocalReplaceLocked(ctx context.Context, st TimerState, oldID string) error {
	return e.mutate(ctx, "secretmanager.LifecycleEngine.virtualTimers.record", func() error {
		if oldID != "" {
			if old, ok := e.timers[oldID]; ok {
				delete(e.timers, oldID)
				if e.slots[old.SlotKey] == oldID {
					delete(e.slots, old.SlotKey)
				}
			}
		}
		e.timers[st.TimerID] = st
		e.slots[st.SlotKey] = st.TimerID
		return nil
	})
}

func (e *LifecycleEngine) recordCancelLocalLocked(ctx context.Context, slot, timerID string) error {
	return e.mutate(ctx, "secretmanager.LifecycleEngine.virtualTimers.cancel", func() error {
		delete(e.timers, timerID)
		if e.slots[slot] == timerID {
			delete(e.slots, slot)
		}
		e.timerGen[slot]++
		return nil
	})
}

func (e *LifecycleEngine) forgetFiredTimer(ctx context.Context, timerID string) error {
	if err := e.ensureGuard(ctx, "secretmanager.LifecycleEngine.forgetFiredTimer"); err != nil {
		return err
	}
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	return e.removeFiredTimerLocalLocked(ctx, timerID)
}

func (e *LifecycleEngine) removeFiredTimerLocalLocked(ctx context.Context, timerID string) error {
	return e.mutate(ctx, "secretmanager.LifecycleEngine.virtualTimers.removeFired", func() error {
		st, ok := e.timers[timerID]
		if !ok {
			return nil
		}
		delete(e.timers, timerID)
		if e.slots[st.SlotKey] == timerID {
			delete(e.slots, st.SlotKey)
		}
		return nil
	})
}

func (e *LifecycleEngine) currentTimerForSlot(slot string) string {
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	return e.slots[slot]
}

// --- lazy rotate helper shared by REST/gRPC ---

// RotateSecretIfDue advances a due rotation schedule by its period and reports
// whether this call performed the rotation. It is transport-neutral; callers
// wrap it in their guard boundary and publish SECRET_ROTATE when rotated.
func RotateSecretIfDue(ctx context.Context, secrets secretmanagerstore.Store, project, secretID string) (secretmanagerstore.Secret, bool, error) {
	return RotateSecretIfDueAt(ctx, secrets, project, secretID, clock.Now())
}

// RotateSecretIfDueAt is RotateSecretIfDue evaluated at an explicit instant
// (slot or committed time in virtual mode).
func RotateSecretIfDueAt(ctx context.Context, secrets secretmanagerstore.Store, project, secretID string, now time.Time) (secretmanagerstore.Secret, bool, error) {
	sec, err := secrets.GetSecret(ctx, project, secretID)
	if err != nil {
		return secretmanagerstore.Secret{}, false, err
	}
	if sec.Rotation == nil || sec.Rotation.NextRotationTime == "" {
		return sec, false, nil
	}
	next, err := time.Parse(time.RFC3339Nano, sec.Rotation.NextRotationTime)
	if err != nil || now.Before(next) {
		return sec, false, nil
	}
	updated, err := secrets.UpdateSecretAtomic(ctx, project, secretID, func(cur secretmanagerstore.Secret) (secretmanagerstore.Secret, error) {
		if cur.Rotation == nil || cur.Rotation.NextRotationTime == "" {
			return secretmanagerstore.Secret{}, ErrSkipRotation
		}
		next, err := time.Parse(time.RFC3339Nano, cur.Rotation.NextRotationTime)
		if err != nil || now.Before(next) {
			return secretmanagerstore.Secret{}, ErrSkipRotation
		}
		if cur.Rotation.RotationPeriod != "" {
			if d, err := time.ParseDuration(cur.Rotation.RotationPeriod); err == nil {
				rotation := *cur.Rotation
				rotation.NextRotationTime = timestampCanonical(now.Add(d))
				cur.Rotation = &rotation
			} else if d, err := ParseRotationDuration(cur.Rotation.RotationPeriod); err == nil {
				rotation := *cur.Rotation
				rotation.NextRotationTime = timestampCanonical(now.Add(d))
				cur.Rotation = &rotation
			}
		}
		return cur, nil
	})
	if err != nil {
		if errors.Is(err, ErrSkipRotation) {
			if fresh, gerr := secrets.GetSecret(ctx, project, secretID); gerr == nil {
				return fresh, false, nil
			}
			return sec, false, nil
		}
		return sec, false, err
	}
	return updated, true, nil
}

func timestampCanonical(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}

// --- wake handling ---

func wakeIncompleteResult(msg string) virtualtime.WakeResult {
	return virtualtime.WakeResult{
		Result: virtualtime.AckIncomplete,
		Error:  &virtualtime.AckError{Code: string(virtualtime.CodeIncomplete), Message: msg},
	}
}

func (e *LifecycleEngine) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()
	if ctx == nil {
		ctx = context.Background()
	}
	if e.virtualClient() == nil {
		return wakeIncompleteResult("secretmanager virtual timer client is not configured"), nil
	}
	if err := e.ensureGuard(ctx, "secretmanager.LifecycleEngine.HandleVirtualWake"); err != nil {
		return wakeIncompleteResult(err.Error()), nil
	}

	var (
		kind, project, secretID, versionID string
		tracked                            TimerState
		trackedOK                          bool
		expectedDue                        time.Time
	)
	e.timerMu.Lock()
	tracked, trackedOK = e.timers[wake.TimerID]
	e.timerMu.Unlock()
	if trackedOK {
		kind, project, secretID, versionID = tracked.Kind, tracked.ProjectID, tracked.SecretID, tracked.VersionID
		expectedDue = tracked.Due
	} else {
		var parsedDue time.Time
		var ok bool
		kind, project, secretID, versionID, parsedDue, ok = ParseTimerID(wake.TimerID)
		if !ok {
			return wakeIncompleteResult("unknown secretmanager timer id " + wake.TimerID), nil
		}
		expectedDue = parsedDue
	}
	if !wake.DueTime.IsZero() {
		expectedDue = wake.DueTime.Time.UTC()
	}
	slot := ""
	switch kind {
	case TimerKindSecretExpire:
		slot = expireSlot(project, secretID)
	case TimerKindSecretRotate:
		slot = rotateSlot(project, secretID)
	case TimerKindVersionDestroy:
		slot = destroySlot(project, secretID, versionID)
	}
	if cur := e.currentTimerForSlot(slot); cur != "" && cur != wake.TimerID {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	now := e.currentTime()
	if now.Before(expectedDue) {
		if err := e.forgetFiredTimer(ctx, wake.TimerID); err != nil {
			return wakeIncompleteResult("forget not-yet-due secretmanager timer: " + err.Error()), nil
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}

	switch kind {
	case TimerKindSecretExpire:
		res, err := e.handleExpireWake(ctx, wake, project, secretID, expectedDue, now)
		if err != nil {
			return wakeIncompleteResult(err.Error()), nil
		}
		return res, nil
	case TimerKindSecretRotate:
		res, err := e.handleRotateWake(ctx, wake, project, secretID, expectedDue, now)
		if err != nil {
			return wakeIncompleteResult(err.Error()), nil
		}
		return res, nil
	case TimerKindVersionDestroy:
		res, err := e.handleDestroyWake(ctx, wake, project, secretID, versionID, expectedDue, now)
		if err != nil {
			return wakeIncompleteResult(err.Error()), nil
		}
		return res, nil
	default:
		return wakeIncompleteResult("unsupported secretmanager timer kind " + kind), nil
	}
}

func (e *LifecycleEngine) handleExpireWake(ctx context.Context, wake virtualtime.WakeEvent, project, secretID string, expectedDue, now time.Time) (virtualtime.WakeResult, error) {
	sec, err := e.secrets.GetSecret(ctx, project, secretID)
	if err != nil {
		if errors.Is(err, secretmanagerstore.ErrNoSuchSecret) {
			if ferr := e.forgetFiredTimer(ctx, wake.TimerID); ferr != nil {
				return virtualtime.WakeResult{}, fmt.Errorf("forget stale secretmanager expire timer: %w", ferr)
			}
			if cerr := e.retireSecretTimersAfterExpire(ctx, project, secretID); cerr != nil {
				return virtualtime.WakeResult{}, cerr
			}
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		return virtualtime.WakeResult{}, err
	}
	if sec.ExpireTime.IsZero() || !sec.ExpireTime.Equal(expectedDue) || !Expired(sec, now) {
		if ferr := e.forgetFiredTimer(ctx, wake.TimerID); ferr != nil {
			return virtualtime.WakeResult{}, fmt.Errorf("forget stale secretmanager expire timer: %w", ferr)
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	var expired secretmanagerstore.Secret
	var deleted bool
	err = e.mutate(ctx, "secretmanager.LifecycleEngine.ExpireSecret", func() error {
		var xerr error
		expired, deleted, xerr = ExpireSecretIfDueAt(ctx, e.secrets, project, secretID, now)
		return xerr
	})
	if err != nil {
		return virtualtime.WakeResult{}, err
	}
	if !deleted {
		if ferr := e.forgetFiredTimer(ctx, wake.TimerID); ferr != nil {
			return virtualtime.WakeResult{}, fmt.Errorf("forget stale secretmanager expire timer: %w", ferr)
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	if ferr := e.forgetFiredTimer(ctx, wake.TimerID); ferr != nil {
		return virtualtime.WakeResult{}, fmt.Errorf("forget fired secretmanager expire timer: %w", ferr)
	}
	if herr := e.notifySecretDeleted(ctx, project, secretID, expired); herr != nil {
		return virtualtime.WakeResult{}, fmt.Errorf("notify secret expiration: %w", herr)
	}
	if cerr := e.retireSecretTimersAfterExpire(ctx, project, secretID); cerr != nil {
		return virtualtime.WakeResult{}, fmt.Errorf("retire secret timers after expiration: %w", cerr)
	}
	return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
}

func (e *LifecycleEngine) handleRotateWake(ctx context.Context, wake virtualtime.WakeEvent, project, secretID string, expectedDue, now time.Time) (virtualtime.WakeResult, error) {
	sec, err := e.secrets.GetSecret(ctx, project, secretID)
	if err != nil {
		if errors.Is(err, secretmanagerstore.ErrNoSuchSecret) {
			if ferr := e.forgetFiredTimer(ctx, wake.TimerID); ferr != nil {
				return virtualtime.WakeResult{}, fmt.Errorf("forget stale secretmanager rotate timer: %w", ferr)
			}
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		return virtualtime.WakeResult{}, err
	}
	if sec.Rotation == nil || sec.Rotation.NextRotationTime == "" {
		if ferr := e.forgetFiredTimer(ctx, wake.TimerID); ferr != nil {
			return virtualtime.WakeResult{}, fmt.Errorf("forget stale secretmanager rotate timer: %w", ferr)
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	next, perr := time.Parse(time.RFC3339Nano, sec.Rotation.NextRotationTime)
	if perr != nil || !next.Equal(expectedDue) || now.Before(next) {
		if ferr := e.forgetFiredTimer(ctx, wake.TimerID); ferr != nil {
			return virtualtime.WakeResult{}, fmt.Errorf("forget stale secretmanager rotate timer: %w", ferr)
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	var updated secretmanagerstore.Secret
	var rotated bool
	err = e.mutate(ctx, "secretmanager.LifecycleEngine.RotateSecret", func() error {
		var rerr error
		updated, rotated, rerr = RotateSecretIfDueAt(ctx, e.secrets, project, secretID, now)
		return rerr
	})
	if err != nil {
		return virtualtime.WakeResult{}, err
	}
	if !rotated {
		if ferr := e.forgetFiredTimer(ctx, wake.TimerID); ferr != nil {
			return virtualtime.WakeResult{}, fmt.Errorf("forget stale secretmanager rotate timer: %w", ferr)
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	if ferr := e.forgetFiredTimer(ctx, wake.TimerID); ferr != nil {
		return virtualtime.WakeResult{}, fmt.Errorf("forget fired secretmanager rotate timer: %w", ferr)
	}
	if herr := e.notifySecretRotated(ctx, project, secretID, updated); herr != nil {
		return virtualtime.WakeResult{}, fmt.Errorf("notify secret rotation: %w", herr)
	}
	if serr := e.SyncSecretTimers(ctx, project, updated); serr != nil {
		return virtualtime.WakeResult{}, fmt.Errorf("register next secretmanager rotation timer: %w", serr)
	}
	var cascaded []string
	if nextID := e.currentTimerForSlot(rotateSlot(project, secretID)); nextID != "" && nextID != wake.TimerID {
		cascaded = append(cascaded, nextID)
	}
	return virtualtime.WakeResult{Result: virtualtime.AckOK, CascadedTimerIDs: cascaded}, nil
}

func (e *LifecycleEngine) handleDestroyWake(ctx context.Context, wake virtualtime.WakeEvent, project, secretID, versionID string, expectedDue, now time.Time) (virtualtime.WakeResult, error) {
	v, err := e.secrets.GetVersion(ctx, project, secretID, versionID)
	if err != nil {
		if errors.Is(err, secretmanagerstore.ErrNoSuchVersion) || errors.Is(err, secretmanagerstore.ErrNoSuchSecret) {
			if ferr := e.forgetFiredTimer(ctx, wake.TimerID); ferr != nil {
				return virtualtime.WakeResult{}, fmt.Errorf("forget stale secretmanager destroy timer: %w", ferr)
			}
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		return virtualtime.WakeResult{}, err
	}
	if !ScheduledDestroyDue(v, now) || !v.ScheduledDestroyTime.Equal(expectedDue) {
		if ferr := e.forgetFiredTimer(ctx, wake.TimerID); ferr != nil {
			return virtualtime.WakeResult{}, fmt.Errorf("forget stale secretmanager destroy timer: %w", ferr)
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	var updated secretmanagerstore.Version
	var destroyed bool
	err = e.mutate(ctx, "secretmanager.LifecycleEngine.FinalizeScheduledDestroy", func() error {
		updated, destroyed = FinalizeScheduledDestroyAt(ctx, e.secrets, project, secretID, v, now)
		return nil
	})
	if err != nil {
		return virtualtime.WakeResult{}, err
	}
	if ferr := e.forgetFiredTimer(ctx, wake.TimerID); ferr != nil {
		return virtualtime.WakeResult{}, fmt.Errorf("forget fired secretmanager destroy timer: %w", ferr)
	}
	if !destroyed {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	if herr := e.notifyVersionDestroyed(ctx, project, secretID, updated); herr != nil {
		return virtualtime.WakeResult{}, fmt.Errorf("notify secret version destroy: %w", herr)
	}
	if serr := e.SyncVersionTimer(ctx, project, secretID, updated); serr != nil {
		return virtualtime.WakeResult{}, fmt.Errorf("sync secretmanager destroy timer: %w", serr)
	}
	return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
}

var secretResetIdemSeq atomic.Uint64

func (e *LifecycleEngine) registerTimerStateWithClient(ctx context.Context, client VirtualTimerClient, st TimerState, fresh bool) (TimerState, error) {
	idem := st.IdempotencyKey
	if fresh || idem == "" {
		idem = st.TimerID + "/resetrestore/" + strconv.FormatUint(secretResetIdemSeq.Add(1), 10)
	}
	payload, err := json.Marshal(timerPayload{
		ProjectID: st.ProjectID, SecretID: st.SecretID, VersionID: st.VersionID,
		Kind: st.Kind, ScheduleTime: st.Due.UTC(),
	})
	if err != nil {
		return TimerState{}, err
	}
	resp, err := client.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
		TimerID: st.TimerID, IdempotencyKey: idem, OwnerID: TimerOwnerID,
		DueTime: virtualtime.NewTimestamp(st.Due), Kind: st.Kind, Payload: payload,
	})
	if err != nil {
		return TimerState{}, err
	}
	if resp == nil {
		return TimerState{}, errors.New("secretmanager: virtual timer registration returned no response")
	}
	if resp.Timer.State != "" && resp.Timer.State != "pending" {
		return TimerState{}, fmt.Errorf("secretmanager: restored virtual timer %s in state %q", st.TimerID, resp.Timer.State)
	}
	st.IdempotencyKey = idem
	return st, nil
}

// ResetVirtualState cancels all tracked Secret Manager authority timers and
// clears every in-memory timer/slot registry so recreated secrets and versions
// register fresh timers with no stale collisions. Cancellation is
// transactional: already-canceled timers are restored and local state remains
// untouched on failure, and the error is returned to the caller.
func (e *LifecycleEngine) ResetVirtualState(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()
	if err := e.ensureFenceContext(ctx, "virtual timer reset"); err != nil {
		return err
	}
	run := func(rctx context.Context) error {
		if err := e.ensureGuard(rctx, "secretmanager.LifecycleEngine.ResetVirtualState"); err != nil {
			return err
		}
		snap := e.snapshotTimers()
		if snap.vt != nil && len(snap.timers) > 0 {
			ids := make([]string, 0, len(snap.timers))
			for id := range snap.timers {
				ids = append(ids, id)
			}
			sort.Strings(ids)
			var canceled []TimerState
			for _, id := range ids {
				if _, err := snap.vt.CancelTimer(rctx, id); err != nil {
					var errs []error
					errs = append(errs, fmt.Errorf("secretmanager: cancel timer %s: %w", id, err))
					for i := len(canceled) - 1; i >= 0; i-- {
						if _, rerr := e.registerTimerStateWithClient(rctx, snap.vt, canceled[i], true); rerr != nil {
							errs = append(errs, fmt.Errorf("secretmanager: restore canceled timer %s: %w", canceled[i].TimerID, rerr))
						}
					}
					return errors.Join(errs...)
				}
				canceled = append(canceled, snap.timers[id])
			}
		}
		return e.mutate(rctx, "secretmanager.LifecycleEngine.ResetVirtualState.state", func() error {
			e.timerMu.Lock()
			defer e.timerMu.Unlock()
			if e.timerGen == nil {
				e.timerGen = make(map[string]uint64)
			}
			for k := range e.timerGen {
				e.timerGen[k]++
			}
			for _, st := range snap.timers {
				if e.timerGen[st.SlotKey] == 0 {
					e.timerGen[st.SlotKey] = 1
				}
			}
			e.timers = make(map[string]TimerState)
			e.slots = make(map[string]string)
			return nil
		})
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		return run(ctx)
	}
	if reserve := e.currentBoundary(); reserve != nil {
		return e.withIdle(ctx, "secretmanager.LifecycleEngine.ResetVirtualState", run)
	}
	return run(ctx)
}
