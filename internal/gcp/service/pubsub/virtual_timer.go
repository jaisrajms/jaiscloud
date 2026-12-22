package pubsub

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"jaiscloud/internal/clock"
	pubsubstore "jaiscloud/internal/gcp/store/pubsub"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

// RL-10: Pub/Sub subscription expiration policy is enforced through virtual
// authority timers. Default (non-virtual) mode keeps the historical
// metadata-only behavior unchanged; an explicit expirationPolicy.ttl (stored
// without a ttl for an empty/never-expire policy) is what gets a timer.
const (
	// TimerOwnerID is the virtual-time timer owner for Pub/Sub. It is shared by
	// the REST provider and gRPC service so deterministic timer ids collapse
	// their work to one identity.
	TimerOwnerID = "gcp-pubsub"
	// TimerKindSubscriptionExpire is the timer kind for subscription expiry.
	TimerKindSubscriptionExpire = "pubsub-subscription-expire"
	// TimerIDPrefix prefixes every deterministic Pub/Sub timer id.
	TimerIDPrefix = "gcp-pubsub/"

	// ExpirationDueMetaKey stores the computed absolute expiration deadline in
	// a subscription's persisted metadata while virtual mode is active. It is
	// stripped from every wire response so default metadata stays unchanged.
	ExpirationDueMetaKey = "_jaiscloudExpirationDue"

	internalMetaPrefix = "_jaiscloud"
)

var pubsubIdemFallbackSeq atomic.Uint64

// VirtualTimerClient is the subset of *virtualtime.Client the expiration
// engine uses. Tests may inject a deterministic stub through the transport
// helpers.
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

func (g *GuardSlot) Set(b *virtualtime.EffectBoundary)      { guardSlotSet(g, b) }
func (g *GuardSlot) SetIfNil(b *virtualtime.EffectBoundary) { guardSlotSetIfNil(g, b) }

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

// TimerState is one tracked authority timer.
type TimerState struct {
	TimerID        string
	IdempotencyKey string
	Due            time.Time
	SlotKey        string
	Kind           string
	ProjectID      string
	SubscriptionID string
}

// DesiredTimer is the desired authority timer for one subscription.
type DesiredTimer struct {
	TimerID        string
	SlotKey        string
	Kind           string
	Due            time.Time
	ProjectID      string
	SubscriptionID string
}

type timerPayload struct {
	ProjectID      string    `json:"project"`
	SubscriptionID string    `json:"subscription"`
	Kind           string    `json:"kind"`
	ScheduleTime   time.Time `json:"scheduleTime"`
}

type timerSnapshot struct {
	vt       VirtualTimerClient
	timers   map[string]TimerState
	slots    map[string]string
	timerGen map[string]uint64
}

// ExpirationEngine owns the virtual timers for Pub/Sub subscription
// expiration, shared by the REST provider and gRPC service over the same
// stores.
type ExpirationEngine struct {
	resources store.ResourceStore
	messages  pubsubstore.Messages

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

var sharedExpirationRegistry = struct {
	mu      sync.Mutex
	engines map[uintptr]*ExpirationEngine
}{engines: make(map[uintptr]*ExpirationEngine)}

func sharedResourceKey(resources store.ResourceStore) (uintptr, bool) {
	if resources == nil {
		return 0, false
	}
	v := reflect.ValueOf(resources)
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

// SharedExpirationEngine returns the process-wide expiration timer engine for
// the backing resource store, creating it on first use. The REST provider and
// gRPC service constructed over the same store therefore share one timer
// registry, slot map, and wake serialization domain.
func SharedExpirationEngine(resources store.ResourceStore, messages pubsubstore.Messages) *ExpirationEngine {
	key, ok := sharedResourceKey(resources)
	if !ok {
		return NewExpirationEngine(resources, messages)
	}
	sharedExpirationRegistry.mu.Lock()
	defer sharedExpirationRegistry.mu.Unlock()
	e := sharedExpirationRegistry.engines[key]
	if e == nil {
		e = NewExpirationEngine(resources, messages)
		sharedExpirationRegistry.engines[key] = e
	} else if e.messages == nil && messages != nil {
		e.messages = messages
	}
	return e
}

// SharedExpirationEngineForStore returns the already-created shared engine for
// resources, if any.
func SharedExpirationEngineForStore(resources store.ResourceStore) *ExpirationEngine {
	key, ok := sharedResourceKey(resources)
	if !ok {
		return nil
	}
	sharedExpirationRegistry.mu.Lock()
	defer sharedExpirationRegistry.mu.Unlock()
	return sharedExpirationRegistry.engines[key]
}

// NewExpirationEngine creates an independent expiration timer engine.
func NewExpirationEngine(resources store.ResourceStore, messages pubsubstore.Messages) *ExpirationEngine {
	return &ExpirationEngine{
		resources: resources,
		messages:  messages,
		guard:     NewGuardSlot(),
		timers:    make(map[string]TimerState),
		slots:     make(map[string]string),
		timerGen:  make(map[string]uint64),
		projects:  make(map[string]struct{}),
	}
}

func (e *ExpirationEngine) mutate(ctx context.Context, name string, fn func() error) error {
	if fn == nil {
		return nil
	}
	if e == nil || e.guard == nil {
		return fn()
	}
	return e.guard.Mutate(ctx, name, fn)
}

func (e *ExpirationEngine) effect(ctx context.Context, name string, fn func() error) error {
	if fn == nil {
		return nil
	}
	if e == nil || e.guard == nil {
		return fn()
	}
	return e.guard.Effect(ctx, name, fn)
}

func (e *ExpirationEngine) withIdle(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return nil
	}
	b := e.Guard()
	if b == nil {
		return fn(ctx)
	}
	return b.Idle(ctx, name, fn)
}

func (e *ExpirationEngine) ensureGuard(ctx context.Context, name string) error {
	return e.mutate(ctx, name, func() error { return nil })
}

// SetEffectBoundary attaches or clears the virtual-time guard. It is a plain
// mutex-protected wiring setter: it never re-enters the effect boundary.
func (e *ExpirationEngine) SetEffectBoundary(guard *virtualtime.EffectBoundary) {
	if e == nil {
		return
	}
	guardSlotSet(e.guard, guard)
	e.applyGuardToStores(guard)
}

func (e *ExpirationEngine) applyGuardToStores(guard *virtualtime.EffectBoundary) {
	if e == nil {
		return
	}
	if setter, ok := e.messages.(interface {
		SetEffectBoundary(*virtualtime.EffectBoundary)
	}); ok {
		setter.SetEffectBoundary(guard)
	}
}

// Guard returns the attached effect boundary (or nil).
func (e *ExpirationEngine) Guard() *virtualtime.EffectBoundary {
	if e == nil {
		return nil
	}
	if b := e.guard.Get(); b != nil {
		return b
	}
	if vt := e.virtualClient(); vt != nil {
		return vt.Boundary()
	}
	return nil
}

func (e *ExpirationEngine) currentBoundary() *virtualtime.EffectBoundary { return e.Guard() }

// IsVirtualMode reports whether a virtual timer client is attached.
func (e *ExpirationEngine) IsVirtualMode() bool { return e.virtualClient() != nil }

func (e *ExpirationEngine) virtualClient() VirtualTimerClient {
	if e == nil {
		return nil
	}
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	return e.vt
}

// CurrentTime returns the current slot/committed virtual instant when attached
// to a virtual-time client, otherwise clock.Now (default mode).
func (e *ExpirationEngine) CurrentTime() time.Time {
	return e.currentTimeFromClient(e.virtualClient())
}

func (e *ExpirationEngine) currentTime() time.Time { return e.CurrentTime() }

func (e *ExpirationEngine) currentTimeFromClient(vt VirtualTimerClient) time.Time {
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

// AckTimeout returns the attached virtual authority's effective
// AckTimeout when virtual mode is active, or 0 in default mode.
func (e *ExpirationEngine) AckTimeout() time.Duration {
	if e == nil {
		return 0
	}
	vt := e.virtualClient()
	if vt == nil {
		return 0
	}
	lim := vt.EffectiveLimits().WithDefaults()
	if lim.AckTimeoutMS <= 0 {
		return 0
	}
	return time.Duration(lim.AckTimeoutMS) * time.Millisecond
}

// TrackProject records a project for diagnostics/compatibility with the shared
// lifecycle-engine pattern. Reconcile scans all resource scopes directly.
func (e *ExpirationEngine) TrackProject(project string) {
	if e == nil || project == "" {
		return
	}
	_ = e.withIdle(context.Background(), "pubsub.ExpirationEngine.TrackProject", func(ctx context.Context) error {
		return e.mutate(ctx, "pubsub.ExpirationEngine.TrackProject", func() error {
			e.projectMu.Lock()
			defer e.projectMu.Unlock()
			if e.projects == nil {
				e.projects = make(map[string]struct{})
			}
			e.projects[project] = struct{}{}
			return nil
		})
	})
}

func (e *ExpirationEngine) fenceContextAllowed(ctx context.Context, op string) error {
	b := e.currentBoundary()
	if b == nil || !b.Fenced() {
		return nil
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"pubsub: "+op+" rejected while virtual-time slot fence is active without a tracked slot context")
	}
	if virtualtime.WakeTokenFromContext(ctx) == "" && virtualtime.DrainTokenFromContext(ctx) == "" {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"pubsub: "+op+" rejected while virtual-time slot fence is active without a wake or drain token")
	}
	return nil
}

// SetVirtualTimer installs the virtual-time client driving subscription
// expiration. Passing nil restores default wall behavior.
func (e *ExpirationEngine) SetVirtualTimer(client *virtualtime.Client) {
	if err := e.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("pubsub: configure virtual timer rejected", "err", err)
	}
}

// SetVirtualTimerContext is the context-aware attach/reattach API.
func (e *ExpirationEngine) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	var vt VirtualTimerClient
	if client != nil {
		vt = client
	}
	return e.SetVirtualTimerClientContext(ctx, vt)
}

// SetVirtualTimerClient installs a VirtualTimerClient test seam.
func (e *ExpirationEngine) SetVirtualTimerClient(client VirtualTimerClient) error {
	return e.SetVirtualTimerClientContext(context.Background(), client)
}

// SetVirtualTimerClientContext is the context-aware test-seam attach API.
func (e *ExpirationEngine) SetVirtualTimerClientContext(ctx context.Context, client VirtualTimerClient) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := e.fenceContextAllowed(ctx, "virtual timer attach"); err != nil {
		return err
	}
	if client != nil {
		if b := client.Boundary(); b != nil && b.Fenced() {
			if err := e.fenceContextAllowedWith(ctx, b, "virtual timer attach"); err != nil {
				return err
			}
		}
	}
	return e.withIdle(ctx, "pubsub.ExpirationEngine.SetVirtualTimer", func(idleCtx context.Context) error {
		oldClient := e.virtualClient()
		if oldClient == client {
			if client == nil {
				return nil
			}
			return e.reconcileVirtualTimersTx(idleCtx)
		}
		snap := e.snapshotTimers()
		oldGuard := e.guard.Get()
		if client != nil && oldGuard == nil {
			if b := client.Boundary(); b != nil {
				e.SetEffectBoundary(b)
			}
		}
		if client == nil {
			if oldClient != nil && len(snap.timers) > 0 {
				ids := make([]string, 0, len(snap.timers))
				for id := range snap.timers {
					ids = append(ids, id)
				}
				sort.Strings(ids)
				var canceled []TimerState
				var cancelErr error
				for _, id := range ids {
					if _, err := oldClient.CancelTimer(idleCtx, id); err != nil {
						cancelErr = err
						break
					}
					if st, ok := snap.timers[id]; ok {
						canceled = append(canceled, st)
					}
				}
				if cancelErr != nil {
					rerr := e.restoreCanceledTimersFresh(idleCtx, oldClient, canceled)
					if rerr != nil {
						return errors.Join(cancelErr, fmt.Errorf("pubsub: restore canceled timers: %w", rerr))
					}
					return cancelErr
				}
			}
			if err := e.replaceTimerState(idleCtx, nil, timerSnapshot{}); err != nil {
				return err
			}
			if oldGuard != e.guard.Get() {
				e.SetEffectBoundary(oldGuard)
			}
			return nil
		}
		if err := e.replaceTimerState(idleCtx, client, timerSnapshot{}); err != nil {
			return err
		}
		if err := e.reconcileVirtualTimersTx(idleCtx); err != nil {
			newSnap := e.snapshotTimers()
			compErrs := e.compensateNewTimers(idleCtx, client, newSnap, timerSnapshot{})
			restoreSnap := bumpSnapshotGensForTimers(snap, newSnap)
			if rerr := e.replaceTimerState(idleCtx, oldClient, restoreSnap); rerr != nil {
				compErrs = append(compErrs, fmt.Errorf("pubsub: rollback virtual timer state: %w", rerr))
			}
			if oldGuard != e.guard.Get() {
				e.SetEffectBoundary(oldGuard)
			}
			return errors.Join(append([]error{err}, compErrs...)...)
		}
		newSnap := e.snapshotTimers()
		if oldClient != nil && len(snap.timers) > 0 {
			var obsolete []string
			for id := range snap.timers {
				obsolete = append(obsolete, id)
			}
			sort.Strings(obsolete)
			var canceled []TimerState
			var cancelErr error
			for _, id := range obsolete {
				if _, cerr := oldClient.CancelTimer(idleCtx, id); cerr != nil {
					cancelErr = cerr
					break
				}
				if st, ok := snap.timers[id]; ok {
					canceled = append(canceled, st)
				}
			}
			if cancelErr != nil {
				var compErrs []error
				for id := range newSnap.timers {
					if _, cerr := client.CancelTimer(idleCtx, id); cerr != nil {
						compErrs = append(compErrs, fmt.Errorf("pubsub: compensate cancel new timer %s: %w", id, cerr))
					}
				}
				// Roll back local timer state and guard, then re-register old
				// timers that were already canceled with fresh idempotency keys.
				restoreSnap := bumpSnapshotGensForTimers(snap, newSnap)
				if rerr := e.replaceTimerState(idleCtx, oldClient, restoreSnap); rerr != nil {
					compErrs = append(compErrs, fmt.Errorf("pubsub: rollback virtual timer state: %w", rerr))
				} else if rerr := e.restoreCanceledTimersFresh(idleCtx, oldClient, canceled); rerr != nil {
					compErrs = append(compErrs, fmt.Errorf("pubsub: restore canceled old timers: %w", rerr))
				}
				if oldGuard != e.guard.Get() {
					e.SetEffectBoundary(oldGuard)
				}
				return errors.Join(append([]error{cancelErr}, compErrs...)...)
			}
		}
		return nil
	})
}

func (e *ExpirationEngine) fenceContextAllowedWith(ctx context.Context, b *virtualtime.EffectBoundary, op string) error {
	if b == nil || !b.Fenced() {
		return nil
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"pubsub: "+op+" rejected while virtual-time slot fence is active without a tracked slot context")
	}
	if virtualtime.WakeTokenFromContext(ctx) == "" && virtualtime.DrainTokenFromContext(ctx) == "" {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"pubsub: "+op+" rejected while virtual-time slot fence is active without a wake or drain token")
	}
	return nil
}

func (e *ExpirationEngine) compensateNewTimers(ctx context.Context, client VirtualTimerClient, newSnap, oldSnap timerSnapshot) []error {
	var errs []error
	for id := range newSnap.timers {
		if _, reused := oldSnap.timers[id]; reused {
			continue
		}
		if _, cerr := client.CancelTimer(ctx, id); cerr != nil {
			errs = append(errs, fmt.Errorf("pubsub: compensate cancel timer %s: %w", id, cerr))
		}
	}
	return errs
}

func (e *ExpirationEngine) cancelAllAuthorityTimersTx(ctx context.Context, client VirtualTimerClient, snap timerSnapshot) error {
	ids := make([]string, 0, len(snap.timers))
	for id := range snap.timers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var errs []error
	for _, id := range ids {
		if _, err := client.CancelTimer(ctx, id); err != nil {
			errs = append(errs, fmt.Errorf("pubsub: cancel timer %s: %w", id, err))
		}
	}
	return errors.Join(errs...)
}

func (e *ExpirationEngine) snapshotTimers() timerSnapshot {
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	snap := timerSnapshot{
		vt:       e.vt,
		timers:   make(map[string]TimerState, len(e.timers)),
		slots:    make(map[string]string, len(e.slots)),
		timerGen: make(map[string]uint64, len(e.timerGen)),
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

// bumpSnapshotGensForTimers returns a copy of base whose per-slot timer
// generation is advanced past any timer registered in newer, so a subsequent
// registration after rollback prefers a fresh idempotency key.
func bumpSnapshotGensForTimers(base, newer timerSnapshot) timerSnapshot {
	out := timerSnapshot{
		vt:       base.vt,
		timers:   make(map[string]TimerState, len(base.timers)),
		slots:    make(map[string]string, len(base.slots)),
		timerGen: make(map[string]uint64, len(base.timerGen)),
	}
	for k, v := range base.timers {
		out.timers[k] = v
	}
	for k, v := range base.slots {
		out.slots[k] = v
	}
	for k, v := range base.timerGen {
		out.timerGen[k] = v
	}
	for _, st := range newer.timers {
		next := newer.timerGen[st.SlotKey] + 1
		if out.timerGen[st.SlotKey] < next {
			out.timerGen[st.SlotKey] = next
		}
	}
	return out
}

func (e *ExpirationEngine) replaceTimerState(ctx context.Context, client VirtualTimerClient, snap timerSnapshot) error {
	return e.mutate(ctx, "pubsub.ExpirationEngine.replaceTimerState", func() error {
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

// restoreCanceledTimersFresh re-registers timers that were canceled during a
// failed detach/swap using fresh idempotency-key generations. The local state
// is expected to be the pre-cancel state; canceled entries are replaced as each
// register succeeds.
func (e *ExpirationEngine) restoreCanceledTimersFresh(ctx context.Context, client VirtualTimerClient, canceled []TimerState) error {
	if client == nil || len(canceled) == 0 {
		return nil
	}
	var errs []error
	for _, old := range canceled {
		d := DesiredTimer{
			TimerID: old.TimerID, SlotKey: old.SlotKey, Kind: old.Kind, Due: old.Due,
			ProjectID: old.ProjectID, SubscriptionID: old.SubscriptionID,
		}
		st, rerr := e.registerTimerWithClient(ctx, client, d, true)
		if rerr != nil {
			errs = append(errs, fmt.Errorf("pubsub: restore timer %s: %w", old.TimerID, rerr))
			continue
		}
		if uerr := e.mutate(ctx, "pubsub.ExpirationEngine.virtualTimers.restoreFresh", func() error {
			e.timerMu.Lock()
			defer e.timerMu.Unlock()
			e.timers[st.TimerID] = st
			e.slots[st.SlotKey] = st.TimerID
			if e.timerGen[st.SlotKey] == 0 {
				e.timerGen[st.SlotKey] = 1
			}
			return nil
		}); uerr != nil {
			errs = append(errs, uerr)
		}
	}
	return errors.Join(errs...)
}

// --- expiration metadata helpers ---

// parseProtoDuration parses a google.protobuf.Duration JSON string ("600s",
// "86400s", optional fraction). It mirrors the transport parsers so the shared
// core has no transport dependency.
func parseProtoDuration(s string) (time.Duration, error) {
	if !strings.HasSuffix(s, "s") {
		return 0, fmt.Errorf("duration %q must end in 's'", s)
	}
	body := strings.TrimSuffix(s, "s")
	neg := strings.HasPrefix(body, "-")
	body = strings.TrimPrefix(body, "-")
	intPart, fracPart, _ := strings.Cut(body, ".")
	if intPart == "" {
		return 0, fmt.Errorf("duration %q has no seconds", s)
	}
	secs, err := strconv.ParseInt(intPart, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid seconds in %q", s)
	}
	if secs > int64(math.MaxInt64)/int64(time.Second) {
		return 0, fmt.Errorf("duration %q is too large", s)
	}
	var nanos int64
	if fracPart != "" {
		if len(fracPart) > 9 {
			return 0, fmt.Errorf("duration %q has more than nine fractional digits", s)
		}
		nanos, err = strconv.ParseInt(fracPart+strings.Repeat("0", 9-len(fracPart)), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid fraction in %q", s)
		}
	}
	d := time.Duration(secs)*time.Second + time.Duration(nanos)
	if neg {
		d = -d
	}
	return d, nil
}

func metaMap(data json.RawMessage) map[string]any {
	var m map[string]any
	if len(data) > 0 {
		_ = json.Unmarshal(data, &m)
	}
	if m == nil {
		m = map[string]any{}
	}
	return m
}

// SubscriptionExpirationTTL extracts a positive expirationPolicy.ttl duration.
// An absent policy, an empty policy object, or a policy without ttl means "no
// timer" (never expire / metadata-only).
func SubscriptionExpirationTTL(meta map[string]any) (time.Duration, bool) {
	ep, ok := meta["expirationPolicy"].(map[string]any)
	if !ok {
		return 0, false
	}
	ttl, _ := ep["ttl"].(string)
	if ttl == "" {
		return 0, false
	}
	d, err := parseProtoDuration(ttl)
	if err != nil || d <= 0 {
		return 0, false
	}
	return d, true
}

// SetExpirationDue stores the internal absolute deadline in metadata.
func SetExpirationDue(meta map[string]any, due time.Time) {
	if meta == nil || due.IsZero() {
		return
	}
	meta[ExpirationDueMetaKey] = due.UTC().Format(time.RFC3339Nano)
}

// ClearExpirationDue removes the internal deadline from metadata.
func ClearExpirationDue(meta map[string]any) {
	if meta != nil {
		delete(meta, ExpirationDueMetaKey)
	}
}

func parseExpirationDueMeta(meta map[string]any) (time.Time, bool) {
	if meta == nil {
		return time.Time{}, false
	}
	raw, _ := meta[ExpirationDueMetaKey]
	s, ok := raw.(string)
	if !ok || s == "" {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, false
	}
	return t.UTC(), true
}

// SubscriptionExpirationDue resolves a subscription's absolute expiration
// deadline. The stored internal deadline wins; otherwise the policy TTL is
// anchored at the resource entry's update (or create) timestamp, falling back
// to now for records without timestamps.
func SubscriptionExpirationDue(meta map[string]any, createdAt, updatedAt, now time.Time) (time.Time, bool) {
	ttl, ok := SubscriptionExpirationTTL(meta)
	if !ok {
		return time.Time{}, false
	}
	if due, ok := parseExpirationDueMeta(meta); ok {
		return due, true
	}
	base := updatedAt.UTC()
	if base.IsZero() {
		base = createdAt.UTC()
	}
	if base.IsZero() {
		base = now.UTC()
	}
	return base.Add(ttl), true
}

// StripInternalMeta returns a copy of meta without internal emulator keys.
func StripInternalMeta(meta map[string]any) map[string]any {
	if meta == nil {
		return nil
	}
	needsCopy := false
	for k := range meta {
		if strings.HasPrefix(k, internalMetaPrefix) {
			needsCopy = true
			break
		}
	}
	if !needsCopy {
		return meta
	}
	out := make(map[string]any, len(meta))
	for k, v := range meta {
		if strings.HasPrefix(k, internalMetaPrefix) {
			continue
		}
		out[k] = v
	}
	return out
}

func (e *ExpirationEngine) nowForMetadata() time.Time {
	if e != nil && e.IsVirtualMode() {
		return e.CurrentTime()
	}
	return clock.Now().UTC()
}

// PrepareSubscriptionCreate stamps the absolute expiration deadline when
// virtual mode is active. In default mode it is a no-op (existing metadata is
// unchanged).
func (e *ExpirationEngine) PrepareSubscriptionCreate(meta map[string]any) {
	if meta == nil {
		return
	}
	if e == nil || !e.IsVirtualMode() {
		ClearExpirationDue(meta)
		return
	}
	ttl, ok := SubscriptionExpirationTTL(meta)
	if !ok {
		ClearExpirationDue(meta)
		return
	}
	SetExpirationDue(meta, e.nowForMetadata().Add(ttl))
}

// PrepareSubscriptionUpdate preserves or recomputes the absolute expiration
// deadline across a subscription update. When expirationPolicy is not in the
// update mask the existing deadline is preserved (or derived from the old
// entry timestamps) so unrelated updates do not drift the timer.
func (e *ExpirationEngine) PrepareSubscriptionUpdate(oldEntry store.ResourceEntry, meta map[string]any, expirationPolicyTouched bool) {
	if meta == nil {
		return
	}
	if e == nil || !e.IsVirtualMode() {
		ClearExpirationDue(meta)
		return
	}
	now := e.nowForMetadata()
	if expirationPolicyTouched {
		ttl, ok := SubscriptionExpirationTTL(meta)
		if !ok {
			ClearExpirationDue(meta)
			return
		}
		SetExpirationDue(meta, now.Add(ttl))
		return
	}
	oldMeta := metaMap(oldEntry.Data)
	if due, ok := parseExpirationDueMeta(oldMeta); ok {
		SetExpirationDue(meta, due)
		return
	}
	ttl, ok := SubscriptionExpirationTTL(meta)
	if !ok {
		ClearExpirationDue(meta)
		return
	}
	if due, ok := SubscriptionExpirationDue(oldMeta, oldEntry.CreatedAt, oldEntry.UpdatedAt, now); ok {
		SetExpirationDue(meta, due)
		return
	}
	SetExpirationDue(meta, now.Add(ttl))
}

// --- identity ---

func b64ID(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }

func unb64ID(s string) (string, bool) {
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return "", false
	}
	return string(b), true
}

func timerNanos(t time.Time) string { return strconv.FormatInt(t.UTC().UnixNano(), 10) }

func subscriptionExpireSlot(project, sub string) string {
	return "expire|" + project + "\x00" + sub
}

// SubscriptionExpireTimerID returns the deterministic timer id for one
// subscription expiration occurrence.
func SubscriptionExpireTimerID(project, sub string, due time.Time) string {
	return TimerIDPrefix + TimerKindSubscriptionExpire + "/" + project + "/" + b64ID(sub) + "/" + timerNanos(due)
}

// ParseSubscriptionExpireTimerID parses a deterministic Pub/Sub expiration
// timer id.
func ParseSubscriptionExpireTimerID(timerID string) (project, sub string, due time.Time, ok bool) {
	if !strings.HasPrefix(timerID, TimerIDPrefix) {
		return "", "", time.Time{}, false
	}
	parts := strings.Split(strings.TrimPrefix(timerID, TimerIDPrefix), "/")
	if len(parts) != 4 || parts[0] != TimerKindSubscriptionExpire {
		return "", "", time.Time{}, false
	}
	project = parts[1]
	var okS bool
	sub, okS = unb64ID(parts[2])
	nanos, err := strconv.ParseInt(parts[3], 10, 64)
	if !okS || err != nil || nanos <= 0 || project == "" || sub == "" {
		return "", "", time.Time{}, false
	}
	return project, sub, time.Unix(0, nanos).UTC(), true
}

// ParseTimerID parses any supported Pub/Sub virtual timer id.
func ParseTimerID(timerID string) (kind, project, sub string, due time.Time, ok bool) {
	project, sub, due, ok = ParseSubscriptionExpireTimerID(timerID)
	if !ok {
		return "", "", "", time.Time{}, false
	}
	return TimerKindSubscriptionExpire, project, sub, due, true
}

func (e *ExpirationEngine) desiredTimerForEntry(entry store.ResourceEntry, now time.Time) (DesiredTimer, bool) {
	project := entry.Account
	if project == "" {
		project = projectIDFromEntryMeta(entry)
	}
	if project == "" {
		return DesiredTimer{}, false
	}
	meta := metaMap(entry.Data)
	due, ok := SubscriptionExpirationDue(meta, entry.CreatedAt, entry.UpdatedAt, now)
	if !ok {
		return DesiredTimer{}, false
	}
	slot := subscriptionExpireSlot(project, entry.ID)
	return DesiredTimer{
		TimerID: SubscriptionExpireTimerID(project, entry.ID, due),
		SlotKey: slot, Kind: TimerKindSubscriptionExpire, Due: due.UTC(),
		ProjectID: project, SubscriptionID: entry.ID,
	}, true
}

// projectIDFromEntryMeta extracts a project from a subscription name in
// metadata; used only as a fallback when a resource entry lacks an Account.
func projectIDFromEntryMeta(entry store.ResourceEntry) string {
	m := metaMap(entry.Data)
	name, _ := m["name"].(string)
	parts := strings.Split(name, "/")
	if len(parts) >= 4 && parts[0] == "projects" && parts[2] == "subscriptions" {
		return parts[1]
	}
	return ""
}

// --- sync / cancel APIs used by CRUD ---

func (e *ExpirationEngine) syncMatch(project, sub string) func(string) bool {
	slot := subscriptionExpireSlot(project, sub)
	return func(s string) bool { return s == slot }
}

func (e *ExpirationEngine) desiredForSubscription(ctx context.Context, project, sub string) (DesiredTimer, bool, error) {
	entry, err := e.resources.Get(ctx, project, store.GlobalRegion, rtSubscription, sub)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return DesiredTimer{}, false, nil
		}
		return DesiredTimer{}, false, err
	}
	entry.Account = project
	d, ok := e.desiredTimerForEntry(entry, e.currentTime())
	return d, ok, nil
}

// SyncSubscriptionTimer synchronizes the authority timer for one subscription
// with its current persisted metadata. It is a no-op in default/wall mode.
func (e *ExpirationEngine) SyncSubscriptionTimer(ctx context.Context, project, sub string) error {
	if e.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		return e.syncSubscriptionTimerTx(ctx, project, sub)
	}
	if err := e.fenceContextAllowed(ctx, "subscription timer sync"); err != nil {
		return err
	}
	return e.withIdle(ctx, "pubsub.ExpirationEngine.SyncSubscriptionTimer", func(idleCtx context.Context) error {
		return e.syncSubscriptionTimerTx(idleCtx, project, sub)
	})
}

func (e *ExpirationEngine) syncSubscriptionTimerTx(ctx context.Context, project, sub string) error {
	if e.virtualClient() == nil {
		return nil
	}
	if err := e.ensureGuard(ctx, "pubsub.ExpirationEngine.SyncSubscriptionTimer"); err != nil {
		return err
	}
	d, ok, err := e.desiredForSubscription(ctx, project, sub)
	if err != nil {
		return err
	}
	desired := make(map[string]DesiredTimer)
	if ok {
		desired[d.SlotKey] = d
	}
	return e.syncTimersTx(ctx, e.syncMatch(project, sub), desired)
}

// SyncSubscriptionTimerEntry synchronizes the authority timer using an
// explicit resource entry (useful to reconcile without a second store read).
func (e *ExpirationEngine) SyncSubscriptionTimerEntry(ctx context.Context, entry store.ResourceEntry) error {
	if e.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		return e.syncSubscriptionTimerEntryTx(ctx, entry)
	}
	if err := e.fenceContextAllowed(ctx, "subscription timer sync"); err != nil {
		return err
	}
	return e.withIdle(ctx, "pubsub.ExpirationEngine.SyncSubscriptionTimerEntry", func(idleCtx context.Context) error {
		return e.syncSubscriptionTimerEntryTx(idleCtx, entry)
	})
}

func (e *ExpirationEngine) syncSubscriptionTimerEntryTx(ctx context.Context, entry store.ResourceEntry) error {
	if e.virtualClient() == nil {
		return nil
	}
	if err := e.ensureGuard(ctx, "pubsub.ExpirationEngine.SyncSubscriptionTimerEntry"); err != nil {
		return err
	}
	project := entry.Account
	if project == "" {
		project = projectIDFromEntryMeta(entry)
	}
	desired := make(map[string]DesiredTimer)
	if d, ok := e.desiredTimerForEntry(entry, e.currentTime()); ok {
		desired[d.SlotKey] = d
	}
	return e.syncTimersTx(ctx, e.syncMatch(project, entry.ID), desired)
}

// CancelSubscriptionTimer removes the authority timer for one subscription.
func (e *ExpirationEngine) CancelSubscriptionTimer(ctx context.Context, project, sub string) error {
	if e.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		return e.cancelSubscriptionTimerTx(ctx, project, sub)
	}
	if err := e.fenceContextAllowed(ctx, "subscription timer cancel"); err != nil {
		return err
	}
	return e.withIdle(ctx, "pubsub.ExpirationEngine.CancelSubscriptionTimer", func(idleCtx context.Context) error {
		return e.cancelSubscriptionTimerTx(idleCtx, project, sub)
	})
}

func (e *ExpirationEngine) cancelSubscriptionTimerTx(ctx context.Context, project, sub string) error {
	if e.virtualClient() == nil {
		return nil
	}
	if err := e.ensureGuard(ctx, "pubsub.ExpirationEngine.CancelSubscriptionTimer"); err != nil {
		return err
	}
	return e.syncTimersTx(ctx, e.syncMatch(project, sub), nil)
}

func (e *ExpirationEngine) syncTimersTx(ctx context.Context, match func(string) bool, desired map[string]DesiredTimer) error {
	if err := e.ensureGuard(ctx, "pubsub.ExpirationEngine.syncTimers"); err != nil {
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
		if hasDes && des.Due.Before(now) {
			hasDes = false
		}
		if hasOld && hasDes && old.TimerID == des.TimerID && old.Due.Equal(des.Due) {
			continue
		}
		if hasDes {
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
					_ = e.mutate(ctx, "pubsub.ExpirationEngine.virtualTimers.bumpGen", func() error {
						e.timerGen[des.SlotKey]++
						return nil
					})
					applyErr = err
					break
				}
			}
			if err := e.recordTimerLocalReplaceLocked(ctx, newState, oldID); err != nil {
				_ = e.cancelTimerAuthorityIgnore(ctx, newState.TimerID)
				_ = e.mutate(ctx, "pubsub.ExpirationEngine.virtualTimers.bumpGen", func() error {
					e.timerGen[des.SlotKey]++
					return nil
				})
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
			return errors.Join(applyErr, fmt.Errorf("pubsub: rollback timers: %w", restoreErr))
		}
		return applyErr
	}
	return nil
}

func (e *ExpirationEngine) restoreScopeSnapshotLocked(ctx context.Context, match func(string) bool, snap map[string]TimerState) error {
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
				ProjectID: o.ProjectID, SubscriptionID: o.SubscriptionID,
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

func timerPayloadFor(d DesiredTimer) ([]byte, error) {
	return json.Marshal(timerPayload{
		ProjectID: d.ProjectID, SubscriptionID: d.SubscriptionID,
		Kind: d.Kind, ScheduleTime: d.Due.UTC(),
	})
}

// deterministicTimerIdempotencyKey derives a stable idempotency key from the
// timer content. It intentionally does not depend on process-local generation
// state, so a fresh engine after restart reconcile sends the same key for the
// same pending timer and the authority replays/adopts it instead of returning
// TimerConflict.
func deterministicTimerIdempotencyKey(timerID, ownerID, kind string, due time.Time, payload []byte) string {
	h := sha256.New()
	write := func(label, val string) {
		h.Write([]byte(label))
		h.Write([]byte{0})
		h.Write([]byte(strconv.Itoa(len(val))))
		h.Write([]byte{0})
		h.Write([]byte(val))
	}
	write("timer_id", timerID)
	write("owner_id", ownerID)
	write("due", due.UTC().Format(time.RFC3339Nano))
	write("kind", kind)
	write("payload", string(payload))
	return "gcp-pubsub/idem/" + fmt.Sprintf("%x", h.Sum(nil))
}

func (e *ExpirationEngine) registerTimerAuthorityLocked(ctx context.Context, d DesiredTimer) (TimerState, error) {
	if e.vt == nil {
		return TimerState{}, errors.New("pubsub: virtual timer client is not configured")
	}
	fresh := e.timerGen[d.SlotKey] > 0
	return e.registerTimerWithClient(ctx, e.vt, d, fresh)
}

func (e *ExpirationEngine) registerTimerWithClient(ctx context.Context, client VirtualTimerClient, d DesiredTimer, fresh bool) (TimerState, error) {
	if client == nil {
		return TimerState{}, errors.New("pubsub: virtual timer client is not configured")
	}
	payload, err := timerPayloadFor(d)
	if err != nil {
		return TimerState{}, err
	}
	baseIdem := deterministicTimerIdempotencyKey(d.TimerID, TimerOwnerID, d.Kind, d.Due, payload)
	request := func(idem string) (*virtualtime.TimerRegisterResponse, error) {
		return client.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
			TimerID: d.TimerID, IdempotencyKey: idem, OwnerID: TimerOwnerID,
			DueTime: virtualtime.NewTimestamp(d.Due), Kind: d.Kind, Payload: payload,
		})
	}
	stateFor := func(resp *virtualtime.TimerRegisterResponse, requestedID string) (TimerState, error) {
		if resp == nil {
			return TimerState{}, errors.New("pubsub: virtual timer registration returned no response")
		}
		if resp.Timer.State != "" && resp.Timer.State != "pending" {
			return TimerState{}, fmt.Errorf("pubsub: virtual timer %s registered in state %q", d.TimerID, resp.Timer.State)
		}
		actualKey := resp.Timer.IdempotencyKey
		if actualKey == "" {
			actualKey = requestedID
		}
		return TimerState{
			TimerID: d.TimerID, IdempotencyKey: actualKey, Due: d.Due.UTC(), SlotKey: d.SlotKey,
			Kind: d.Kind, ProjectID: d.ProjectID, SubscriptionID: d.SubscriptionID,
		}, nil
	}
	if !fresh {
		resp, rerr := request(baseIdem)
		if rerr == nil {
			if st, serr := stateFor(resp, baseIdem); serr == nil {
				return st, nil
			}
			// A canceled/stale timer under the deterministic key: fall through
			// to a fresh key so it can be registered again.
		} else {
			switch {
			case virtualtime.IsCode(rerr, virtualtime.CodeTimerConflict):
				// An active timer with the same timer_id was registered with a
				// different idempotency key (for example after an older
				// process/seed). Cancel it, then establish the deterministic
				// key so later restarts adopt idempotently.
				if _, cerr := client.CancelTimer(ctx, d.TimerID); cerr != nil {
					return TimerState{}, errors.Join(rerr, cerr)
				}
				resp2, rerr2 := request(baseIdem)
				if rerr2 == nil {
					if st, serr := stateFor(resp2, baseIdem); serr == nil {
						return st, nil
					}
				} else if !virtualtime.IsCode(rerr2, virtualtime.CodeTimerConflict) &&
					!virtualtime.IsCode(rerr2, virtualtime.CodeIdempotencyConflict) &&
					!virtualtime.IsCode(rerr2, virtualtime.CodeIdempotencyExpired) {
					return TimerState{}, rerr2
				}
			case virtualtime.IsCode(rerr, virtualtime.CodeIdempotencyConflict):
				_, _ = client.CancelTimer(ctx, d.TimerID)
			case virtualtime.IsCode(rerr, virtualtime.CodeIdempotencyExpired):
				// fall through to fresh key
			default:
				return TimerState{}, rerr
			}
		}
	}
	// Fresh key loop. Used after a local cancel/rollback (fresh key required
	// even against simple test doubles), for stale/canceled idempotency
	// records, and to recover from a conflicting active timer.
	for attempt := 0; attempt < 32; attempt++ {
		idem := baseIdem + "/f" + strconv.FormatUint(pubsubIdemFallbackSeq.Add(1), 10)
		resp, rerr := request(idem)
		if rerr == nil {
			if st, serr := stateFor(resp, idem); serr == nil {
				return st, nil
			}
			continue
		}
		switch {
		case virtualtime.IsCode(rerr, virtualtime.CodeTimerConflict):
			if _, cerr := client.CancelTimer(ctx, d.TimerID); cerr != nil {
				return TimerState{}, errors.Join(rerr, cerr)
			}
			// Retry this fresh key once after canceling the conflicting timer.
			resp2, rerr2 := request(idem)
			if rerr2 == nil {
				if st, serr := stateFor(resp2, idem); serr == nil {
					return st, nil
				}
				continue
			}
			if !virtualtime.IsCode(rerr2, virtualtime.CodeIdempotencyConflict) &&
				!virtualtime.IsCode(rerr2, virtualtime.CodeIdempotencyExpired) &&
				!virtualtime.IsCode(rerr2, virtualtime.CodeTimerConflict) {
				return TimerState{}, rerr2
			}
		case virtualtime.IsCode(rerr, virtualtime.CodeIdempotencyConflict),
			virtualtime.IsCode(rerr, virtualtime.CodeIdempotencyExpired):
			continue
		default:
			return TimerState{}, rerr
		}
	}
	return TimerState{}, fmt.Errorf("pubsub: could not register virtual timer %s after retries", d.TimerID)
}

func (e *ExpirationEngine) cancelTimerAuthorityLocked(ctx context.Context, timerID string) error {
	if e.vt == nil {
		return errors.New("pubsub: virtual timer client is not configured")
	}
	_, err := e.vt.CancelTimer(ctx, timerID)
	return err
}

func (e *ExpirationEngine) cancelTimerAuthorityIgnore(ctx context.Context, timerID string) error {
	if e.vt == nil {
		return nil
	}
	_, err := e.vt.CancelTimer(ctx, timerID)
	return err
}

func (e *ExpirationEngine) recordTimerLocalLocked(ctx context.Context, st TimerState) error {
	return e.recordTimerLocalReplaceLocked(ctx, st, "")
}

func (e *ExpirationEngine) recordTimerLocalReplaceLocked(ctx context.Context, st TimerState, oldID string) error {
	return e.mutate(ctx, "pubsub.ExpirationEngine.virtualTimers.record", func() error {
		if oldID != "" && oldID != st.TimerID {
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

func (e *ExpirationEngine) recordCancelLocalLocked(ctx context.Context, slot, timerID string) error {
	return e.mutate(ctx, "pubsub.ExpirationEngine.virtualTimers.cancel", func() error {
		delete(e.timers, timerID)
		if e.slots[slot] == timerID {
			delete(e.slots, slot)
		}
		e.timerGen[slot]++
		return nil
	})
}

func (e *ExpirationEngine) forgetFiredTimer(ctx context.Context, timerID string) error {
	if err := e.ensureGuard(ctx, "pubsub.ExpirationEngine.forgetFiredTimer"); err != nil {
		return err
	}
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	return e.removeFiredTimerLocalLocked(ctx, timerID)
}

func (e *ExpirationEngine) removeFiredTimerLocalLocked(ctx context.Context, timerID string) error {
	return e.mutate(ctx, "pubsub.ExpirationEngine.virtualTimers.removeFired", func() error {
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

func (e *ExpirationEngine) currentTimerForSlot(slot string) string {
	e.timerMu.Lock()
	defer e.timerMu.Unlock()
	return e.slots[slot]
}

// --- reconciliation ---

func (e *ExpirationEngine) reconcileMatchAll(string) bool { return true }

// ReconcileVirtualTimers applies overdue subscription expirations at the
// current virtual instant and arms timers for future expirations. It is safe
// to call at startup/attach or after a store restore and is idempotent when a
// subscription's timer is already tracked.
func (e *ExpirationEngine) ReconcileVirtualTimers(ctx context.Context) error {
	if e.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		return e.reconcileVirtualTimersTx(ctx)
	}
	if err := e.fenceContextAllowed(ctx, "virtual timer reconcile"); err != nil {
		return err
	}
	return e.withIdle(ctx, "pubsub.ExpirationEngine.ReconcileVirtualTimers", func(idleCtx context.Context) error {
		return e.reconcileVirtualTimersTx(idleCtx)
	})
}

func (e *ExpirationEngine) reconcileVirtualTimersTx(ctx context.Context) error {
	if e.virtualClient() == nil {
		return nil
	}
	if err := e.ensureGuard(ctx, "pubsub.ExpirationEngine.ReconcileVirtualTimers"); err != nil {
		return err
	}
	entries, err := e.resources.List(ctx, "", "", rtSubscription, "")
	if err != nil {
		return fmt.Errorf("pubsub: list subscriptions for virtual timer reconcile: %w", err)
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Account != entries[j].Account {
			return entries[i].Account < entries[j].Account
		}
		return entries[i].ID < entries[j].ID
	})
	now := e.currentTime()
	desired := make(map[string]DesiredTimer)
	var errs []error
	for _, entry := range entries {
		account := entry.Account
		if account == "" {
			account = projectIDFromEntryMeta(entry)
		}
		meta := metaMap(entry.Data)
		due, ok := SubscriptionExpirationDue(meta, entry.CreatedAt, entry.UpdatedAt, now)
		if !ok {
			continue
		}
		if !now.Before(due) {
			if err := e.mutate(ctx, "pubsub.ExpirationEngine.ReconcileExpire", func() error {
				return e.expireSubscriptionAt(ctx, account, entry.ID, now)
			}); err != nil {
				errs = append(errs, fmt.Errorf("pubsub: reconcile expired subscription %s/%s: %w", account, entry.ID, err))
			}
			continue
		}
		if account == "" {
			continue
		}
		slot := subscriptionExpireSlot(account, entry.ID)
		desired[slot] = DesiredTimer{
			TimerID: SubscriptionExpireTimerID(account, entry.ID, due), SlotKey: slot,
			Kind: TimerKindSubscriptionExpire, Due: due.UTC(), ProjectID: account, SubscriptionID: entry.ID,
		}
	}
	if serr := e.syncTimersTx(ctx, e.reconcileMatchAll, desired); serr != nil {
		errs = append(errs, serr)
	}
	return errors.Join(errs...)
}

// cleanupSubscriptionOrphan removes the subscription's backlog first and its
// IAM policy second, surfacing storage/policy errors. The subscription resource
// itself is deleted last by expireSubscriptionTx so a partial failure keeps
// the identity needed for deterministic retry.
func (e *ExpirationEngine) cleanupSubscriptionOrphan(ctx context.Context, project, sub string) error {
	if e.messages != nil {
		msgs, lerr := e.messages.List(ctx, sub)
		if lerr != nil {
			return lerr
		}
		for _, m := range msgs {
			if derr := e.messages.Delete(ctx, sub, m.MessageID); derr != nil {
				return derr
			}
		}
	}
	if err := e.resources.Delete(ctx, project, store.GlobalRegion, rtSubscriptionPolicy, sub); err != nil && !errors.Is(err, store.ErrNotFound) {
		return err
	}
	return nil
}

func (e *ExpirationEngine) expireSubscriptionTx(ctx context.Context, project, sub string) error {
	if err := e.cleanupSubscriptionOrphan(ctx, project, sub); err != nil {
		return err
	}
	if err := e.resources.Delete(ctx, project, store.GlobalRegion, rtSubscription, sub); err != nil && !errors.Is(err, store.ErrNotFound) {
		return err
	}
	return nil
}

func (e *ExpirationEngine) expireSubscriptionAt(ctx context.Context, project, sub string, now time.Time) error {
	entry, err := e.resources.Get(ctx, project, store.GlobalRegion, rtSubscription, sub)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			// Identity came from the reconcile listing: still finish any
			// orphaned backlog/policy cleanup deterministically.
			return e.expireSubscriptionTx(ctx, project, sub)
		}
		return err
	}
	meta := metaMap(entry.Data)
	due, ok := SubscriptionExpirationDue(meta, entry.CreatedAt, entry.UpdatedAt, now)
	if !ok || now.Before(due) {
		return nil
	}
	return e.expireSubscriptionTx(ctx, project, sub)
}

// --- wake handling ---

func wakeIncompleteResult(msg string) virtualtime.WakeResult {
	return virtualtime.WakeResult{
		Result: virtualtime.AckIncomplete,
		Error:  &virtualtime.AckError{Code: string(virtualtime.CodeIncomplete), Message: msg},
	}
}

// HandleVirtualWake applies one authority-dispatched subscription expiration
// wake. Duplicate/stale wakes are idempotent AckOK no-ops.
func (e *ExpirationEngine) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()
	if ctx == nil {
		ctx = context.Background()
	}
	if e.virtualClient() == nil {
		return wakeIncompleteResult("pubsub virtual timer client is not configured"), nil
	}
	if err := e.ensureGuard(ctx, "pubsub.ExpirationEngine.HandleVirtualWake"); err != nil {
		return wakeIncompleteResult(err.Error()), nil
	}
	var (
		project, sub string
		tracked      TimerState
		trackedOK    bool
		expectedDue  time.Time
	)
	e.timerMu.Lock()
	tracked, trackedOK = e.timers[wake.TimerID]
	e.timerMu.Unlock()
	if trackedOK {
		project, sub = tracked.ProjectID, tracked.SubscriptionID
		expectedDue = tracked.Due
	} else {
		var ok bool
		project, sub, expectedDue, ok = ParseSubscriptionExpireTimerID(wake.TimerID)
		if !ok {
			return wakeIncompleteResult("unknown pubsub timer id " + wake.TimerID), nil
		}
	}
	if !wake.DueTime.IsZero() {
		expectedDue = wake.DueTime.Time.UTC()
	}
	slot := subscriptionExpireSlot(project, sub)
	if cur := e.currentTimerForSlot(slot); cur != "" && cur != wake.TimerID {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	now := e.currentTime()
	if now.Before(expectedDue) {
		if err := e.forgetFiredTimer(ctx, wake.TimerID); err != nil {
			return wakeIncompleteResult("forget not-yet-due pubsub timer: " + err.Error()), nil
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	entry, err := e.resources.Get(ctx, project, store.GlobalRegion, rtSubscription, sub)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			// The resource identity is still known from the timer id/tracked
			// state: finish cleanup of any orphaned backlog/policy even if the
			// resource itself was already removed (e.g. previous partial
			// cleanup or duplicate wake).
			cerr := e.mutate(ctx, "pubsub.ExpirationEngine.ExpireSubscriptionOrphan", func() error {
				return e.cleanupSubscriptionOrphan(ctx, project, sub)
			})
			if cerr != nil {
				return wakeIncompleteResult(cerr.Error()), nil
			}
			if ferr := e.forgetFiredTimer(ctx, wake.TimerID); ferr != nil {
				return wakeIncompleteResult("forget stale pubsub timer: " + ferr.Error()), nil
			}
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		return wakeIncompleteResult(err.Error()), nil
	}
	entry.Account = project
	meta := metaMap(entry.Data)
	due, ok := SubscriptionExpirationDue(meta, entry.CreatedAt, entry.UpdatedAt, now)
	if !ok || !due.Equal(expectedDue) || now.Before(due) {
		if ferr := e.forgetFiredTimer(ctx, wake.TimerID); ferr != nil {
			return wakeIncompleteResult("forget stale pubsub timer: " + ferr.Error()), nil
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	err = e.mutate(ctx, "pubsub.ExpirationEngine.ExpireSubscription", func() error {
		return e.expireSubscriptionTx(ctx, project, sub)
	})
	if err != nil {
		return wakeIncompleteResult(err.Error()), nil
	}
	if ferr := e.forgetFiredTimer(ctx, wake.TimerID); ferr != nil {
		return wakeIncompleteResult("forget fired pubsub timer: " + ferr.Error()), nil
	}
	return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
}

// ResetVirtualState cancels every tracked authority expiration timer and
// clears the in-memory timer/slot registry so recreated subscriptions register
// fresh timers. Cancellation is transactional and errors are surfaced; local
// state is left untouched on failure.
func (e *ExpirationEngine) ResetVirtualState(ctx context.Context) error {
	if e == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	e.wakeMu.Lock()
	defer e.wakeMu.Unlock()
	if err := e.fenceContextAllowed(ctx, "virtual timer reset"); err != nil {
		return err
	}
	run := func(rctx context.Context) error {
		if err := e.ensureGuard(rctx, "pubsub.ExpirationEngine.ResetVirtualState"); err != nil {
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
					rerr := e.restoreCanceledTimersFresh(rctx, snap.vt, canceled)
					return errors.Join(fmt.Errorf("pubsub: reset cancel timer %s: %w", id, err), rerr)
				}
				canceled = append(canceled, snap.timers[id])
			}
		}
		return e.mutate(rctx, "pubsub.ExpirationEngine.ResetVirtualState.state", func() error {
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
	return e.withIdle(ctx, "pubsub.ExpirationEngine.ResetVirtualState", run)
}
