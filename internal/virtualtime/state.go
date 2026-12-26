package virtualtime

import (
	"fmt"
	"strings"
	"sync"
	"time"

	"jaiscloud/internal/clock"
)

// State is the authoritative process-local clock-mode/failure state.
type State string

const (
	StateConnecting    State = "connecting"
	StateHealthyIdle   State = "healthy_idle"
	StateHealthyActive State = "healthy_active"
	StateDegraded      State = "degraded"
	StateLost          State = "lost"
	StateIncomplete    State = "incomplete"
)

// Healthy reports whether the state is one of the healthy states.
func (s State) Healthy() bool {
	return s == StateHealthyIdle || s == StateHealthyActive
}

// Terminal reports whether the state is lost or incomplete. Neither state may
// transition back to healthy; explicit operator recovery/restart is required.
func (s State) Terminal() bool { return s == StateLost || s == StateIncomplete }

// SlotPhase is the current slot lifecycle phase tracked by the owner.
type SlotPhase string

const (
	SlotPhaseNone              SlotPhase = "none"
	SlotPhasePreparing         SlotPhase = "preparing"
	SlotPhaseReady             SlotPhase = "ready"
	SlotPhasePreparingReselect SlotPhase = "preparing-reselect"
	SlotPhaseActive            SlotPhase = "active"
	SlotPhaseDraining          SlotPhase = "draining"
	SlotPhaseCommitted         SlotPhase = "committed"
	SlotPhaseAborted           SlotPhase = "aborted"
)

// OwnerStatus is a diagnostic/status snapshot for doctor and admin routes. It
// contains no secrets.
type OwnerStatus struct {
	Mode             string        `json:"mode"`
	State            State         `json:"state"`
	SlotPhase        SlotPhase     `json:"slot_phase"`
	HeldTime         time.Time     `json:"held_time"`
	Failure          *Error        `json:"failure,omitempty"`
	ReconnectAttempt int           `json:"reconnect_attempt,omitempty"`
	ReconnectDelay   time.Duration `json:"reconnect_delay_ns,omitempty"`
	Recovery         string        `json:"recovery,omitempty"`
}

// Owner is the single authoritative clock-mode/failure state machine in the
// process. It owns the VirtualClock backend, guards all state transitions, and
// maps states to the endpoint x state rejection contract.
//
// In virtual mode there is no transition to real, fixed, or offset clocks:
// SetClockMode rejects anything except "virtual", and installing the virtual
// clock arms internal/clock's writer guard so SetGlobalClock(RealClock{} /
// FixedClock / OffsetClock) cannot replace it.
type Owner struct {
	mu               sync.RWMutex
	state            State
	phase            SlotPhase
	held             time.Time
	failure          *Error
	degraded         *Error
	reconnectAttempt int
	reconnectDelay   time.Duration
	vclock           *clock.VirtualClock
	vwriter          *clock.VirtualClockWriter
}

// NewOwner creates an Owner in the connecting state. The virtual clock is not
// installed globally until InstallVirtualClock is called.
func NewOwner() *Owner {
	return &Owner{
		state: StateConnecting,
		phase: SlotPhaseNone,
		held:  time.Unix(0, 0).UTC(),
	}
}

// InstallVirtualClock creates (once) and globally installs the VirtualClock
// backend and arms the clock-writer guard in internal/clock. It is idempotent
// for the same owner.
func (o *Owner) InstallVirtualClock() (*clock.VirtualClock, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.vclock != nil {
		if clock.CurrentVirtualClock() == o.vclock && o.vwriter != nil {
			// Idempotent call by the original owner: return the same read-only
			// clock, never mint a new writer.
			return o.vclock, nil
		}
		// The clock was detached by the test-only seam; do not re-mint a writer
		// against an existing pointer.
		return nil, clock.ErrVirtualTimeManaged
	}
	vc, writer, err := clock.InstallOwnerVirtualClock(o.held)
	if err != nil {
		return nil, err
	}
	o.vclock = vc
	o.vwriter = writer
	return vc, nil
}

// VirtualClock returns the installed virtual clock, or nil.
func (o *Owner) VirtualClock() *clock.VirtualClock {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.vclock
}

// UninstallVirtualClockForTesting is the explicit TEST-ONLY seam that clears
// the process-wide virtual clock guard if this owner installed it. It is not
// part of the production API; production code must never transition out of
// virtual mode, and no non-testing uninstall operation exists on Owner.
func (o *Owner) UninstallVirtualClockForTesting() {
	o.mu.Lock()
	vc := o.vclock
	o.vclock = nil
	o.vwriter = nil
	o.mu.Unlock()
	if vc != nil && clock.CurrentVirtualClock() == vc {
		clock.UninstallVirtualClockForTesting()
	}
}

// Mode always returns "virtual" for an owner.
func (o *Owner) Mode() string { return "virtual" }

// SetClockMode rejects any transition away from virtual mode. It exists so
// config/lifecycle code paths that formerly wrote the clock mode can be routed
// through the owner and receive a typed rejection.
func (o *Owner) SetClockMode(mode string) error {
	if strings.EqualFold(strings.TrimSpace(mode), "virtual") {
		return nil
	}
	return NewError(CodeManaged, "time is managed by the configured virtual-time source")
}

// State returns the current state.
func (o *Owner) State() State {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.state
}

// SlotPhase returns the current slot phase.
func (o *Owner) SlotPhase() SlotPhase {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.phase
}

// HeldTime returns the cached committed/visible virtual instant.
func (o *Owner) HeldTime() time.Time {
	o.mu.RLock()
	vc := o.vclock
	held := o.held
	o.mu.RUnlock()
	if vc != nil {
		return vc.Now()
	}
	return held
}

// setHeldLocked updates the held instant and virtual clock. Lost/incomplete are
// terminal: the held instant never changes afterward.
func (o *Owner) setHeldLocked(t time.Time) {
	if o.state.Terminal() {
		return
	}
	o.held = t.UTC()
	if o.vwriter != nil {
		_ = o.vwriter.Set(o.held)
	}
}

// Hold sets the visible/held virtual instant. It is only valid in connecting,
// healthy, or degraded states; terminal states keep the held time forever.
func (o *Owner) Hold(t time.Time) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.state.Terminal() {
		return o.stateErrorLocked()
	}
	o.setHeldLocked(t)
	return nil
}

func (o *Owner) canTransitionLocked(to State) bool {
	from := o.state
	if from == to {
		return true
	}
	if from.Terminal() {
		// lost/incomplete never transition back to healthy/lost-other; same
		// state is handled above as idempotent.
		return false
	}
	switch from {
	case StateConnecting:
		return to == StateHealthyIdle || to == StateHealthyActive || to == StateDegraded ||
			to == StateLost || to == StateIncomplete
	case StateHealthyIdle:
		return to == StateHealthyActive || to == StateDegraded ||
			to == StateLost || to == StateIncomplete
	case StateHealthyActive:
		return to == StateHealthyIdle || to == StateDegraded ||
			to == StateLost || to == StateIncomplete
	case StateDegraded:
		return to == StateHealthyIdle || to == StateHealthyActive ||
			to == StateDegraded || to == StateLost || to == StateIncomplete
	}
	return false
}

func invalidTransition(from, to State) error {
	return fmt.Errorf("invalid virtual-time state transition %s -> %s", from, to)
}

// MarkHealthy transitions to healthy_idle or healthy_active and optionally
// updates the held instant. It is valid from connecting, degraded, or the other
// healthy state.
func (o *Owner) MarkHealthy(active bool, held *time.Time) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	target := StateHealthyIdle
	if active {
		target = StateHealthyActive
	}
	if !o.canTransitionLocked(target) {
		return invalidTransition(o.state, target)
	}
	o.state = target
	o.failure = nil
	o.degraded = nil
	o.reconnectAttempt = 0
	o.reconnectDelay = 0
	if held != nil {
		o.setHeldLocked(*held)
	}
	if !active && o.phase == SlotPhaseNone {
		// keep phase
	}
	return nil
}

// MarkDegraded transitions to degraded/reconnecting. Lost and incomplete are
// terminal and reject this transition.
func (o *Owner) MarkDegraded(cause error) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if !o.canTransitionLocked(StateDegraded) {
		return invalidTransition(o.state, StateDegraded)
	}
	o.state = StateDegraded
	if cause != nil {
		var ve *Error
		if e, ok := cause.(*Error); ok {
			ve = e
		} else {
			ve = NewError(CodeUnavailable, cause.Error())
		}
		cp := *ve
		o.degraded = &cp
	}
	return nil
}

// MarkLost transitions irreversibly to lost with a typed failure code.
func (o *Owner) MarkLost(code Code, message string) error {
	if code == "" {
		code = CodeUnavailable
	}
	err := &Error{Code: code, Message: message}
	return o.markTerminal(StateLost, err)
}

// MarkIncomplete transitions irreversibly to incomplete (slot abort, untracked
// mutation, quiescence failure, protocol violation).
func (o *Owner) MarkIncomplete(code Code, message string) error {
	if code == "" {
		code = CodeIncomplete
	}
	err := &Error{Code: code, Message: message}
	return o.markTerminal(StateIncomplete, err)
}

func (o *Owner) markTerminal(target State, cause *Error) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.state == target {
		if o.failure == nil && cause != nil {
			cp := *cause
			o.failure = &cp
		}
		return nil
	}
	if !o.canTransitionLocked(target) {
		return invalidTransition(o.state, target)
	}
	if target == StateIncomplete {
		o.phase = SlotPhaseAborted
	}
	o.state = target
	o.failure = cause
	o.degraded = nil
	o.reconnectAttempt = 0
	o.reconnectDelay = 0
	// Keep the held instant (and VirtualClock) forever in terminal states.
	if o.vwriter != nil {
		_ = o.vwriter.Set(o.held)
	}
	return nil
}

// SetSlotPhase updates the lifecycle phase. It is only valid in a healthy or
// connecting state; terminal states cannot enter new slot phases.
func (o *Owner) SetSlotPhase(phase SlotPhase) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.state.Terminal() {
		return o.stateErrorLocked()
	}
	o.phase = phase
	return nil
}

// SetReconnectStatus records the current reconnect attempt/delay for status.
func (o *Owner) SetReconnectStatus(attempt int, delay time.Duration) {
	o.mu.Lock()
	o.reconnectAttempt = attempt
	o.reconnectDelay = delay
	o.mu.Unlock()
}

// Status returns a copy of the owner status.
func (o *Owner) Status() OwnerStatus {
	o.mu.RLock()
	defer o.mu.RUnlock()
	held := o.held
	if o.vclock != nil {
		held = o.vclock.Now()
	}
	var failure *Error
	if o.failure != nil {
		cp := *o.failure
		failure = &cp
	} else if o.degraded != nil {
		cp := *o.degraded
		failure = &cp
	}
	st := OwnerStatus{
		Mode:             "virtual",
		State:            o.state,
		SlotPhase:        o.phase,
		HeldTime:         held,
		Failure:          failure,
		ReconnectAttempt: o.reconnectAttempt,
		ReconnectDelay:   o.reconnectDelay,
	}
	if o.state.Terminal() {
		st.Recovery = "operator recovery required: restore the virtual-time authority/world or restart JaisCloud with a valid participant state"
	}
	return st
}

func (o *Owner) stateErrorLocked() *Error {
	switch o.state {
	case StateConnecting, StateDegraded, StateLost:
		return &Error{Code: CodeUnavailable, Message: "virtual time is not available", Retryable: true, Status: 503}
	case StateIncomplete:
		return &Error{Code: CodeIncomplete, Message: "virtual-time slot is incomplete; operator recovery required", Status: 503}
	case StateHealthyActive:
		return &Error{Code: CodeAdvanceInProgress, Message: "virtual-time slot/advance is in progress", Status: 503}
	}
	return nil
}

func errorForNonHealthyState(state State, activeCode Code) *Error {
	switch state {
	case StateConnecting, StateDegraded, StateLost:
		return &Error{Code: CodeUnavailable, Message: "virtual time is not available", Retryable: true, Status: 503}
	case StateIncomplete:
		return &Error{Code: CodeIncomplete, Message: "virtual-time slot is incomplete; operator recovery required", Status: 503}
	case StateHealthyActive:
		return &Error{Code: activeCode, Message: "rejected while a virtual-time slot/advance is active", Status: 503}
	}
	return nil
}

// CheckBusiness reports the rejection for cloud API business routes (including
// reads/lazy checks) in the current state. nil means traffic is served normally.
func (o *Owner) CheckBusiness() error {
	st := o.State()
	if st == StateHealthyIdle {
		return nil
	}
	return errorForNonHealthyState(st, CodeAdvanceInProgress)
}

// CheckReady reports the rejection for GET /_jaiscloud/ready.
func (o *Owner) CheckReady() error { return o.CheckBusiness() }

// CheckAdmin reports the rejection for admin mutations/export/other admin
// routes. During an active slot it returns VirtualTimeBarrierActive.
func (o *Owner) CheckAdmin() error {
	st := o.State()
	if st == StateHealthyIdle {
		return nil
	}
	return errorForNonHealthyState(st, CodeBarrierActive)
}

// CheckAdminExport is the admin export check (same state rules as admin).
func (o *Owner) CheckAdminExport() error { return o.CheckAdmin() }

// CheckReset reports the rejection for participant-scoped reset. It is an admin
// mutation bounded by the same state rules.
func (o *Owner) CheckReset() error { return o.CheckAdmin() }

// CheckClockWrite always rejects clock writes in virtual mode.
func (o *Owner) CheckClockWrite() error {
	return NewError(CodeManaged, "time is managed by the configured virtual-time source")
}

// CheckTick always rejects per-engine tick endpoints in virtual mode.
func (o *Owner) CheckTick() error { return o.CheckClockWrite() }

// CheckStatusRoute reports whether pure-status routes (health, doctor, clock
// GET) are available. They are always available.
func (o *Owner) CheckStatusRoute() error { return nil }

// CheckHealth is an alias for CheckStatusRoute (GET /_jaiscloud/health).
func (o *Owner) CheckHealth() error { return o.CheckStatusRoute() }

// CheckDoctor is an alias for CheckStatusRoute (GET /_jaiscloud/doctor).
func (o *Owner) CheckDoctor() error { return o.CheckStatusRoute() }

// CheckClockRead is an alias for CheckStatusRoute (GET /_jaiscloud/clock).
func (o *Owner) CheckClockRead() error { return o.CheckStatusRoute() }
