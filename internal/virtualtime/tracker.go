package virtualtime

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// TaskKind classifies tracked virtual-mode work.
type TaskKind string

const (
	TaskWake     TaskKind = "wake"
	TaskHandler  TaskKind = "handler"
	TaskMutation TaskKind = "mutation"
	TaskEffect   TaskKind = "effect"
	TaskAsync    TaskKind = "async"
)

var trackerGeneration atomic.Uint64

// SlotToken is an opaque token proving that work is executing inside a tracked
// per-slot context. Tokens are issued only by VirtualTaskTracker and are
// invalid outside that tracker's active lifetime.
type SlotToken struct {
	tracker *VirtualTaskTracker
	gen     uint64
}

// Valid reports whether the token belongs to a live tracker. A zero token is
// invalid.
func (t SlotToken) Valid() bool {
	if t.tracker == nil || t.gen == 0 {
		return false
	}
	return t.tracker.validToken(t)
}

type slotTokenContextKey struct{}

func withSlotToken(ctx context.Context, token SlotToken) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, slotTokenContextKey{}, token)
}

// SlotTokenFromContext returns the tracked slot token carried by ctx.
func SlotTokenFromContext(ctx context.Context) (SlotToken, bool) {
	if ctx == nil {
		return SlotToken{}, false
	}
	tok, ok := ctx.Value(slotTokenContextKey{}).(SlotToken)
	if !ok || !tok.Valid() {
		return SlotToken{}, false
	}
	return tok, true
}

// TaskInfo describes one pending tracked task.
type TaskInfo struct {
	ID     uint64
	Kinds  TaskKind
	Name   string
	Parent uint64
}

// TrackerSnapshot is a diagnostic snapshot of a slot task tracker.
type TrackerSnapshot struct {
	SlotID             string
	SlotTime           time.Time
	Pending            int
	Poisoned           bool
	PoisonReason       string
	UntrackedMutations int
	Tasks              []TaskInfo
}

// VirtualTaskTracker tracks all virtual-mode work for one slot. Every wake,
// handler, asynchronous effect and guarded mutation must run inside Track (or
// Begin/End). An untracked mutation during the slot poisons the tracker, which
// forces the slot's quiescence predicate to fail and the client to report
// incomplete (never ok/commit).
type VirtualTaskTracker struct {
	mu           sync.Mutex
	gen          uint64
	slotID       string
	slotTime     time.Time
	active       bool
	nextTaskID   uint64
	tasks        map[uint64]TaskInfo
	poisoned     bool
	poisonReason string
	untracked    int
}

// NewVirtualTaskTracker creates an active tracker for slotID at slotTime.
func NewVirtualTaskTracker(slotID string, slotTime time.Time) *VirtualTaskTracker {
	return &VirtualTaskTracker{
		gen:      trackerGeneration.Add(1),
		slotID:   slotID,
		slotTime: slotTime.UTC(),
		active:   true,
		tasks:    make(map[uint64]TaskInfo),
	}
}

func (t *VirtualTaskTracker) validToken(tok SlotToken) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.active && tok.tracker == t && tok.gen == t.gen
}

// SlotID returns the tracked slot id.
func (t *VirtualTaskTracker) SlotID() string {
	if t == nil {
		return ""
	}
	return t.slotID
}

// SlotTime returns the tracked slot instant in UTC.
func (t *VirtualTaskTracker) SlotTime() time.Time {
	if t == nil {
		return time.Time{}
	}
	return t.slotTime
}

// Active reports whether the tracker still accepts tracked work.
func (t *VirtualTaskTracker) Active() bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.active
}

func (t *VirtualTaskTracker) beginLocked(name string, kind TaskKind, parent uint64) uint64 {
	t.nextTaskID++
	id := t.nextTaskID
	t.tasks[id] = TaskInfo{ID: id, Kinds: kind, Name: name, Parent: parent}
	return id
}

func (t *VirtualTaskTracker) endLocked(id uint64) {
	delete(t.tasks, id)
}

func (t *VirtualTaskTracker) parentFromContext(ctx context.Context) uint64 {
	if ctx == nil {
		return 0
	}
	if id, ok := ctx.Value(taskIDContextKey{}).(uint64); ok {
		return id
	}
	return 0
}

type taskIDContextKey struct{}

// Track runs fn as a tracked task, placing a valid SlotToken in the context
// passed to fn. Nested calls inherit the parent relationship. If fn panics, the
// task is removed, the tracker is poisoned, and the panic is re-raised.
func (t *VirtualTaskTracker) Track(ctx context.Context, name string, fn func(context.Context) error) (err error) {
	if t == nil {
		if fn == nil {
			return nil
		}
		return fn(ctx)
	}
	if fn == nil {
		return nil
	}

	t.mu.Lock()
	if !t.active {
		t.mu.Unlock()
		return NewError(CodeSlotFenced, "virtual task tracker is closed")
	}
	parent := t.parentFromContext(ctx)
	id := t.beginLocked(name, TaskHandler, parent)
	tok := SlotToken{tracker: t, gen: t.gen}
	t.mu.Unlock()

	trackedCtx := context.WithValue(withSlotToken(ctx, tok), taskIDContextKey{}, id)
	defer func() {
		if r := recover(); r != nil {
			t.mu.Lock()
			t.endLocked(id)
			t.poisoned = true
			if t.poisonReason == "" {
				t.poisonReason = fmt.Sprintf("panic in tracked task %s: %v", name, r)
			}
			t.mu.Unlock()
			panic(r)
		}
		t.mu.Lock()
		t.endLocked(id)
		t.mu.Unlock()
	}()
	return fn(trackedCtx)
}

// TrackKind is Track with an explicit task kind.
func (t *VirtualTaskTracker) TrackKind(ctx context.Context, kind TaskKind, name string, fn func(context.Context) error) error {
	if t == nil {
		if fn == nil {
			return nil
		}
		return fn(ctx)
	}
	if fn == nil {
		return nil
	}
	t.mu.Lock()
	if !t.active {
		t.mu.Unlock()
		return NewError(CodeSlotFenced, "virtual task tracker is closed")
	}
	parent := t.parentFromContext(ctx)
	id := t.beginLocked(name, kind, parent)
	tok := SlotToken{tracker: t, gen: t.gen}
	t.mu.Unlock()
	trackedCtx := context.WithValue(withSlotToken(ctx, tok), taskIDContextKey{}, id)
	defer func() {
		t.mu.Lock()
		t.endLocked(id)
		t.mu.Unlock()
	}()
	return fn(trackedCtx)
}

// TrackedTask is a manually completed asynchronous task handle.
type TrackedTask struct {
	tracker *VirtualTaskTracker
	id      uint64
	token   SlotToken
	once    sync.Once
}

// Token returns the slot token for this task.
func (tt *TrackedTask) Token() SlotToken {
	if tt == nil {
		return SlotToken{}
	}
	return tt.token
}

// End marks the asynchronous task complete. It is idempotent.
func (tt *TrackedTask) End() {
	if tt == nil || tt.tracker == nil {
		return
	}
	tt.once.Do(func() {
		tt.tracker.mu.Lock()
		tt.tracker.endLocked(tt.id)
		tt.tracker.mu.Unlock()
	})
}

// Begin registers an asynchronous tracked task that the caller must End. This
// is used for asynchronous effects/deliveries that must be proven settled
// before a slot can report complete.
func (t *VirtualTaskTracker) Begin(ctx context.Context, kind TaskKind, name string) (*TrackedTask, error) {
	if t == nil {
		return nil, NewError(CodeIncomplete, "nil virtual task tracker")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.active {
		return nil, NewError(CodeSlotFenced, "virtual task tracker is closed")
	}
	parent := t.parentFromContext(ctx)
	id := t.beginLocked(name, kind, parent)
	tok := SlotToken{tracker: t, gen: t.gen}
	return &TrackedTask{tracker: t, id: id, token: tok}, nil
}

// NoteUntrackedMutation records a mutation attempt outside a tracked slot
// context. It permanently poisons the slot tracker.
func (t *VirtualTaskTracker) NoteUntrackedMutation(reason string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.untracked++
	t.poisoned = true
	if t.poisonReason == "" {
		if reason == "" {
			reason = "untracked mutation during virtual-time slot"
		}
		t.poisonReason = reason
	}
}

// Poison marks the tracker poisoned.
func (t *VirtualTaskTracker) Poison(reason string) {
	t.NoteUntrackedMutation(reason)
}

// Poisoned reports whether an untracked mutation violated the slot fence.
func (t *VirtualTaskTracker) Poisoned() bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.poisoned
}

// PoisonReason returns the first recorded poison reason.
func (t *VirtualTaskTracker) PoisonReason() string {
	if t == nil {
		return ""
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.poisonReason
}

// Pending returns the number of in-flight tracked tasks.
func (t *VirtualTaskTracker) Pending() int {
	if t == nil {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.tasks)
}

// UntrackedMutations returns the count of recorded untracked mutations.
func (t *VirtualTaskTracker) UntrackedMutations() int {
	if t == nil {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.untracked
}

// Quiescent reports the protocol §4.3 per-participant quiescence predicate:
// zero pending tracked tasks, no untracked mutation guard violation.
func (t *VirtualTaskTracker) Quiescent() bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.tasks) == 0 && !t.poisoned && t.untracked == 0
}

// Close closes the tracker. Tokens issued by it become invalid. Tasks still
// pending or poison state remain visible for diagnostics/quiescence checks.
func (t *VirtualTaskTracker) Close() {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.active = false
	t.mu.Unlock()
}

// Snapshot returns a copy of the tracker state.
func (t *VirtualTaskTracker) Snapshot() TrackerSnapshot {
	if t == nil {
		return TrackerSnapshot{}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	tasks := make([]TaskInfo, 0, len(t.tasks))
	for _, ti := range t.tasks {
		tasks = append(tasks, ti)
	}
	return TrackerSnapshot{
		SlotID:             t.slotID,
		SlotTime:           t.slotTime,
		Pending:            len(t.tasks),
		Poisoned:           t.poisoned,
		PoisonReason:       t.poisonReason,
		UntrackedMutations: t.untracked,
		Tasks:              tasks,
	}
}

// EffectBoundary is the guarded mutation/effect boundary. In virtual mode all
// mutating store/effect operations pass through Mutate/Effect. While a slot is
// fenced, a mutation requires a tracked SlotToken in its context; a mutation
// without one poisons the slot tracker and fails with VirtualTimeIncomplete.
//
// The boundary is a read-write lock as well as a guard: BindSlot waits for
// already-accepted in-flight idle mutations to finish (drain before ready), and
// ClearSlot waits for in-flight slot mutations to settle before releasing the
// barrier (commit). Raw state mutation is not exposed by GuardedState, so code
// outside this package cannot bypass the boundary.
type EffectBoundary struct {
	mu      sync.RWMutex
	tracker *VirtualTaskTracker
}

// NewEffectBoundary creates an unfenced boundary.
func NewEffectBoundary() *EffectBoundary { return &EffectBoundary{} }

// BindSlot fences the boundary for a slot and waits for accepted in-flight idle
// mutations to complete before returning (drain-before-ready).
func (b *EffectBoundary) BindSlot(tracker *VirtualTaskTracker) {
	b.mu.Lock()
	b.tracker = tracker
	b.mu.Unlock()
}

// ClearSlot releases the slot fence and waits for in-flight tracked mutations
// to complete. If tracker is non-nil and does not match the bound tracker, the
// call is ignored.
func (b *EffectBoundary) ClearSlot(tracker *VirtualTaskTracker) {
	b.mu.Lock()
	if tracker == nil || b.tracker == tracker {
		b.tracker = nil
	}
	b.mu.Unlock()
}

// Fenced reports whether a slot fence is currently bound.
func (b *EffectBoundary) Fenced() bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.tracker != nil
}

// CurrentTracker returns the bound slot tracker or nil.
func (b *EffectBoundary) CurrentTracker() *VirtualTaskTracker {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.tracker
}

type idleReservationState int

const (
	idleReservationOpen idleReservationState = iota
	idleReservationClosing
	idleReservationClosed
)

// idleReservation records that an Idle transaction holds the boundary's read
// reservation. Entered reentrant operations register in-flight before invoking
// their callback; when the outer Idle returns it closes the reservation to new
// entries, waits for all already-entered operations while still holding the
// boundary read reservation, then marks itself closed and releases the read
// lock. The context token is invalid once closing/closed, so a leaked context
// falls back to the normal boundary path rather than bypassing BindSlot.
type idleReservation struct {
	boundary *EffectBoundary

	mu       sync.Mutex
	cond     *sync.Cond
	state    idleReservationState
	inflight int
}

func newIdleReservation(b *EffectBoundary) *idleReservation {
	res := &idleReservation{boundary: b, state: idleReservationOpen}
	res.cond = sync.NewCond(&res.mu)
	return res
}

// tryEnter atomically registers a reentrant operation while the reservation is
// open or draining (closing). Already-entered children may still perform
// nested guarded work/nested Idle after the outer callback returns; the mutex
// check ensures an enter cannot slip in after closeAndWait observes inflight==0
// and transitions to closed. Only a closed reservation rejects the entry and
// tells the caller to fall through to the normal boundary path.
func (r *idleReservation) tryEnter() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.state == idleReservationClosed {
		return false
	}
	r.inflight++
	return true
}

func (r *idleReservation) exit() {
	r.mu.Lock()
	if r.inflight > 0 {
		r.inflight--
	}
	if r.inflight == 0 && r.state == idleReservationClosing {
		r.cond.Broadcast()
	}
	r.mu.Unlock()
}

// closeAndWait transitions the reservation to draining/closing, waits for all
// entered reentrant operations (including nested work entered by those children
// while draining) to finish while the caller still holds the boundary read
// reservation, then atomically transitions to closed under the same mutex held
// for the inflight==0 check. Because tryEnter increments only under that mutex,
// no new entrant can slip between observing inflight==0 and setting closed.
func (r *idleReservation) closeAndWait() {
	r.mu.Lock()
	r.state = idleReservationClosing
	for r.inflight > 0 {
		r.cond.Wait()
	}
	r.state = idleReservationClosed
	r.mu.Unlock()
}

type idleReservationNode struct {
	res    *idleReservation
	parent *idleReservationNode
}

type idleReservationContextKey struct{}

func withIdleReservation(ctx context.Context, res *idleReservation) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	parent, _ := ctx.Value(idleReservationContextKey{}).(*idleReservationNode)
	return context.WithValue(ctx, idleReservationContextKey{}, &idleReservationNode{res: res, parent: parent})
}

// enterIdleReservation scans the propagated reservation stack for this
// boundary and atomically enters the first non-closed reservation (open or
// draining/closing). Closed reservations are skipped; nil means the caller must
// take the normal boundary path (RLock and fence check).
func enterIdleReservation(ctx context.Context, b *EffectBoundary) *idleReservation {
	if ctx == nil {
		return nil
	}
	node, _ := ctx.Value(idleReservationContextKey{}).(*idleReservationNode)
	for n := node; n != nil; n = n.parent {
		if n.res != nil && n.res.boundary == b && n.res.tryEnter() {
			return n.res
		}
	}
	return nil
}

// Idle runs a multi-step idle operation as one atomic transaction against slot
// fencing. It acquires the boundary read reservation for the full duration of
// fn, so BindSlot waits until the whole operation (including authority RPCs and
// local guarded mutations) completes instead of fencing mid-transaction.
//
// If a slot fence is already bound, Idle returns a typed
// VirtualTimeAdvanceInProgress error without poisoning the slot tracker and
// without running fn. Inner Mutate/Effect/GuardedState.Mutate calls made with
// the context passed to fn reuse the active reservation instead of re-acquiring
// RLock (which could deadlock behind a waiting BindSlot); the reservation token
// is valid only for this boundary and only while Idle is active.
func (b *EffectBoundary) Idle(ctx context.Context, name string, fn func(context.Context) error) error {
	if fn == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	// Nested Idle in the same transaction (context-propagated) reuses the outer
	// reservation, registering in-flight so the outer Idle waits for it before
	// releasing the boundary read reservation.
	if res := enterIdleReservation(ctx, b); res != nil {
		defer res.exit()
		return fn(ctx)
	}
	b.mu.RLock()
	if b.tracker != nil {
		b.mu.RUnlock()
		return &Error{
			Code:    CodeAdvanceInProgress,
			Message: "idle transaction rejected while a virtual-time slot barrier is active",
			Status:  http.StatusServiceUnavailable,
			Kind:    OpSlot,
		}
	}
	res := newIdleReservation(b)
	defer func() {
		// Close to new entries and wait for all already-entered reentrant
		// operations while still holding the boundary read reservation, then
		// mark closed and release RLock.
		res.closeAndWait()
		b.mu.RUnlock()
	}()
	return fn(withIdleReservation(ctx, res))
}

func (b *EffectBoundary) run(ctx context.Context, kind TaskKind, name string, fn func() error) error {
	if fn == nil {
		return nil
	}
	// Inside an active same-boundary Idle transaction the outer call already
	// holds b.mu.RLock, so BindSlot cannot bind a fence. Atomically enter the
	// reservation before invoking fn; if the reservation is closing/closed,
	// fall through to the normal boundary path (RLock + fence check + poison).
	if res := enterIdleReservation(ctx, b); res != nil {
		defer res.exit()
		if b.tracker != nil {
			return &Error{
				Code:    CodeAdvanceInProgress,
				Message: "virtual-time slot barrier became active during idle transaction",
				Status:  http.StatusServiceUnavailable,
				Kind:    OpSlot,
			}
		}
		return fn()
	}
	b.mu.RLock()
	tracker := b.tracker
	if tracker == nil {
		// Healthy idle: accepted mutation runs outside a slot fence. Holding
		// RLock makes BindSlot wait for it to finish before fencing.
		defer b.mu.RUnlock()
		return fn()
	}
	// Slot fence active: require a valid tracked token for this tracker.
	tok, ok := SlotTokenFromContext(ctx)
	if !ok || tok.tracker != tracker || !tracker.validToken(tok) {
		opName := string(kind) + ":" + name
		tracker.NoteUntrackedMutation("untracked " + opName + " during slot " + tracker.slotID)
		err := &Error{
			Code:    CodeIncomplete,
			Message: "untracked " + opName + " during virtual-time slot; slot poisoned",
			Kind:    OpSlot,
		}
		deferredTracker := tracker
		b.mu.RUnlock()
		_ = deferredTracker
		return err
	}
	// Tracked mutation: hold RLock while running under the tracker so ClearSlot
	// cannot release the barrier early.
	defer b.mu.RUnlock()
	trackedCtx := ctx
	return tracker.TrackKind(trackedCtx, kind, name, func(_ context.Context) error {
		return fn()
	})
}

// Mutate runs a guarded state mutation. During an active slot fence ctx must
// carry a tracked SlotToken (obtained by running inside VirtualTaskTracker.Track
// or another guarded operation).
func (b *EffectBoundary) Mutate(ctx context.Context, name string, fn func() error) error {
	return b.run(ctx, TaskMutation, name, fn)
}

// Effect runs a guarded side effect with the same tracked-token requirement as
// Mutate during a slot fence.
func (b *EffectBoundary) Effect(ctx context.Context, name string, fn func() error) error {
	return b.run(ctx, TaskEffect, name, fn)
}

// Poisoned reports whether the currently bound slot tracker has been poisoned.
func (b *EffectBoundary) Poisoned() bool {
	b.mu.RLock()
	tracker := b.tracker
	b.mu.RUnlock()
	return tracker != nil && tracker.Poisoned()
}

// Quiescent reports whether the boundary has no active tracker or the bound
// tracker is quiescent.
func (b *EffectBoundary) Quiescent() bool {
	b.mu.RLock()
	tracker := b.tracker
	b.mu.RUnlock()
	if tracker == nil {
		return true
	}
	return tracker.Quiescent()
}

// GuardedState is a generic mutable value whose only public mutation path is
// the guarded boundary. Its raw value field is unexported, so packages outside
// virtualtime cannot mutate it without going through Mutate (compile-level
// no-bypass enforcement). Tests inside this package can simulate a bypass by
// touching the unexported field and calling tracker.NoteUntrackedMutation.
type GuardedState[T any] struct {
	mu       sync.RWMutex
	boundary *EffectBoundary
	value    T
}

// NewGuardedState creates a guarded value bound to boundary.
func NewGuardedState[T any](boundary *EffectBoundary, initial T) *GuardedState[T] {
	if boundary == nil {
		boundary = NewEffectBoundary()
	}
	return &GuardedState[T]{boundary: boundary, value: initial}
}

// Read returns a copy of the current value. Reads do not mutate state.
func (g *GuardedState[T]) Read() T {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.value
}

// Mutate applies fn to the guarded value through the boundary. During a slot
// fence ctx must carry a valid tracked SlotToken.
func (g *GuardedState[T]) Mutate(ctx context.Context, name string, fn func(*T) error) error {
	return g.boundary.Mutate(ctx, name, func() error {
		g.mu.Lock()
		defer g.mu.Unlock()
		return fn(&g.value)
	})
}
