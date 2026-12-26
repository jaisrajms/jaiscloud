package clock

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// Clock abstracts time so providers can be tested deterministically.
//
// ALL IMPLEMENTATIONS MUST RETURN UTC. This is not optional: every AWS API
// response carries timestamps on the wire in UTC (ISO 8601 / Unix epoch). A
// provider that uses a non-UTC time.Time produces timestamps that are wrong for
// clients outside the UTC timezone. Replacing bare time.Now() with clock.Now()
// therefore fixes two issues simultaneously: it routes through the global clock
// for time-freeze support, AND it normalises to UTC for AWS wire compatibility.
//
// Rule: never call time.Now() directly in provider, store, or worker code.
// Use clock.Now() instead. See AGENTS.md §Time for the full policy.
type Clock interface {
	Now() time.Time
}

// RealClock returns the actual wall-clock time in UTC.
// UTC is mandatory — AWS APIs expect timestamps in UTC on the wire.
type RealClock struct{}

func (RealClock) Now() time.Time { return time.Now().UTC() }

// FixedClock always returns the same instant (frozen time) in UTC.
// UTC is mandatory — see the Clock interface doc above.
type FixedClock struct {
	T time.Time
}

func (f FixedClock) Now() time.Time { return f.T.UTC() }

// OffsetClock returns wall time offset from a base instant in UTC.
// The clock starts at base (stored in UTC) and advances at real wall-clock speed
// from the moment NewOffsetClock is called. Two calls N seconds apart return
// values N seconds apart — the clock is just anchored to a different epoch.
// UTC is mandatory — see the Clock interface doc above.
type OffsetClock struct {
	base   time.Time
	origin time.Time
}

func NewOffsetClock(base time.Time) *OffsetClock {
	// Real wall time: origin is the actual wall-clock instant when the offset
	// clock was created. time.Since(origin) in Now() measures real elapsed time
	// so the clock advances at real speed from the chosen base.
	return &OffsetClock{base: base.UTC(), origin: time.Now()}
}

func (o *OffsetClock) Now() time.Time {
	// Real wall time: time.Since measures actual elapsed duration since creation,
	// which is the correct behaviour for offset mode (advances at real speed).
	return o.base.Add(time.Since(o.origin))
}

// ErrVirtualTimeManaged is returned by TrySetGlobalClock when a virtual-time
// clock is installed. In virtual mode no clock writer may replace the managed
// clock with a real, fixed, or offset clock.
var ErrVirtualTimeManaged = errors.New("clock is managed by virtual time")

// VirtualClock is a read-only clock whose visible instant is driven by an
// external virtual-time authority. It never advances on its own: it returns
// exactly the last cached committed/visible instant set by the installed
// VirtualClockWriter owned by the virtual-time mode Owner.
//
// VirtualClock is safe for concurrent use. All values are returned in UTC.
type VirtualClock struct {
	mu sync.RWMutex
	t  time.Time
}

// NewVirtualClock creates a VirtualClock initially held at t (stored in UTC).
func NewVirtualClock(t time.Time) *VirtualClock {
	return &VirtualClock{t: t.UTC()}
}

// Now returns the cached held instant in UTC.
func (v *VirtualClock) Now() time.Time {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.t
}

// Held is an alias for Now, making it explicit that the instant is held until
// the virtual-time owner advances it through a committed slot.
func (v *VirtualClock) Held() time.Time { return v.Now() }

// set replaces the held instant. It is unexported so only an installed owner
// capability (VirtualClockWriter) can mutate a VirtualClock; the read-only
// VirtualClock API prevents arbitrary code from changing virtual time.
func (v *VirtualClock) set(t time.Time) {
	v.mu.Lock()
	v.t = t.UTC()
	v.mu.Unlock()
}

// VirtualClockWriter is the single-owner mutation capability for an installed
// VirtualClock. It is issued only once by InstallOwnerVirtualClock to the
// caller that installs virtual mode; reinstall/idempotent calls never mint
// another writer. It becomes invalid if its clock is uninstalled or another
// clock takes ownership. Production code receives this capability only through
// the mode Owner.
type VirtualClockWriter struct {
	clock *VirtualClock
	gen   uint64
}

// Set updates the held instant when this writer still owns the installed
// virtual clock. It never falls back to real/fixed/offset time. A detached
// writer is rejected with ErrVirtualTimeManaged.
func (w *VirtualClockWriter) Set(t time.Time) error {
	if w == nil || w.clock == nil {
		return ErrVirtualTimeManaged
	}
	clockMu.Lock()
	defer clockMu.Unlock()
	if virtualClock == nil || virtualClock != w.clock || w.gen != virtualClockGen {
		return ErrVirtualTimeManaged
	}
	w.clock.set(t)
	return nil
}

// clockHolder is the uniform concrete type always stored in globalClock.
// atomic.Value panics if the concrete type of stored values changes across Store
// calls — RealClock{}, FixedClock{}, and *OffsetClock are three different types,
// so this wrapper is mandatory.
type clockHolder struct{ clk Clock }

// globalClock is the process-wide clock used by all providers, stores, and workers.
var globalClock atomic.Value

// clockMu serialises guard checks and clock store operations. Now() remains
// lock-free through globalClock; only writers and installation take clockMu.
var clockMu sync.Mutex

// virtualClock is the installed virtual clock, or nil when virtual mode is not
// installed. Once installed it stays installed for the process lifetime in
// production; only the explicit *ForTesting helper clears it.
var virtualClock *VirtualClock
var virtualClockGen uint64

// InstallOwnerVirtualClock creates and installs the process-wide virtual clock
// for the single virtual-time mode owner, returning the read-only clock and the
// one-time owner mutation capability. It is deliberately the only function that
// can issue a VirtualClockWriter; it accepts no existing *VirtualClock, so a
// caller holding the read-only clock from CurrentVirtualClock/config cannot
// reinstall it or mint a capability.
//
// Installation is first-caller-wins: once virtual mode is installed, every
// further call (including an apparent idempotent reinstall) fails with
// ErrVirtualTimeManaged and returns no clock and no writer. Only the original
// installing owner retains the writer returned here. Uninstall is available
// only through the explicit test-only seam.
func InstallOwnerVirtualClock(initial time.Time) (*VirtualClock, *VirtualClockWriter, error) {
	clockMu.Lock()
	defer clockMu.Unlock()
	if virtualClock != nil {
		return nil, nil, ErrVirtualTimeManaged
	}
	v := &VirtualClock{t: initial.UTC()}
	virtualClockGen++
	virtualClock = v
	globalClock.Store(clockHolder{v})
	return v, &VirtualClockWriter{clock: v, gen: virtualClockGen}, nil
}

// IsVirtualClockInstalled reports whether the virtual-time clock guard is active.
func IsVirtualClockInstalled() bool {
	clockMu.Lock()
	defer clockMu.Unlock()
	return virtualClock != nil
}

// CurrentVirtualClock returns the installed VirtualClock, or nil when virtual
// mode is not installed.
func CurrentVirtualClock() *VirtualClock {
	clockMu.Lock()
	defer clockMu.Unlock()
	return virtualClock
}

// SetGlobalClock replaces the process-wide clock.
// Pass RealClock{} (not nil) to restore wall time.
//
// While a virtual-time clock is installed, SetGlobalClock is a no-op: virtual
// mode must never transition to real, fixed, or offset clocks. Callers that
// need to observe the rejection should use TrySetGlobalClock.
func SetGlobalClock(clk Clock) {
	_ = TrySetGlobalClock(clk)
}

// TrySetGlobalClock replaces the process-wide clock unless a virtual-time clock
// is installed. It returns ErrVirtualTimeManaged while virtual mode is active.
// Outside virtual mode it behaves exactly like SetGlobalClock.
func TrySetGlobalClock(clk Clock) error {
	if clk == nil {
		clk = RealClock{}
	}
	clockMu.Lock()
	defer clockMu.Unlock()
	if virtualClock != nil {
		return ErrVirtualTimeManaged
	}
	globalClock.Store(clockHolder{clk})
	return nil
}

// Now returns the current time from the global clock, always in UTC.
//
// This is the correct way to get the current time in provider, store, and
// worker code. It routes through the global atomic clock so tests can freeze
// or offset time, and always returns UTC for AWS wire compatibility.
//
// Falls back to time.Now().UTC() if SetGlobalClock has never been called.
func Now() time.Time {
	if h, ok := globalClock.Load().(clockHolder); ok {
		return h.clk.Now()
	}
	return time.Now().UTC()
}

// RealNow returns the actual wall-clock time in UTC, bypassing the global clock.
//
// Use this instead of time.Now() when real elapsed time is required — container
// lifecycle waits, keepalive timers, GC eviction, TLS cert windows, request
// latency measurement. Calling RealNow() makes the intent explicit: "I need
// real wall time here, not the simulated clock."
//
// Never call time.Now() directly — use clock.Now() or clock.RealNow().
func RealNow() time.Time {
	return time.Now().UTC()
}
