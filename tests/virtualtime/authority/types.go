// Package authority implements a minimal, test-only mock virtual-time authority.
//
// It is an independent test double for the frozen workload protocol defined in
// docs/virtual-time-protocol.md (v1.0.0). It is NOT a production companion
// implementation, is not the protocol owner, and must not be imported by
// production JaisCloud code.
package authority

import (
	"encoding/json"
	"time"
)

const (
	// ProtocolVersion is the frozen protocol version implemented by the mock.
	ProtocolVersion = "1.0.0"
	// WireMajor is the protocol major wire prefix.
	WireMajor = "v1"
)

// TimeFormat is the normative RFC 3339 UTC nanosecond timestamp format.
const TimeFormat = "2006-01-02T15:04:05.000000000Z"

// FormatTime formats an instant in the normative protocol format.
func FormatTime(t time.Time) string {
	return t.UTC().Format(TimeFormat)
}

// ParseTime parses a normative RFC 3339 timestamp.
func ParseTime(s string) (time.Time, error) {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, err
	}
	return t.UTC(), nil
}

// Limits are the authority-announced effective limits (protocol §3.1/§6).
type Limits struct {
	MaxCatchUpEvents         int `json:"max_catch_up_events"`
	MaxSameInstantCascades   int `json:"max_same_instant_cascades"`
	MaxPendingTimers         int `json:"max_pending_timers"`
	MaxTraceEvents           int `json:"max_trace_events"`
	AckTimeoutMs             int `json:"ack_timeout_ms"`
	MaxStreamReplayEvents    int `json:"max_stream_replay_events"`
	MaxSlotWakes             int `json:"max_slot_wakes"`
	IdempotencyRetentionSize int `json:"idempotency_retention_size,omitempty"`
}

// DefaultLimits returns the plan §6.2 defaults. Idempotency retention is a
// fixture-local bound.
func DefaultLimits() Limits {
	return Limits{
		MaxCatchUpEvents:         10000,
		MaxSameInstantCascades:   1000,
		MaxPendingTimers:         100000,
		MaxTraceEvents:           10000,
		AckTimeoutMs:             30000,
		MaxStreamReplayEvents:    10000,
		MaxSlotWakes:             100000,
		IdempotencyRetentionSize: 100000,
	}
}

func (l Limits) normalized() Limits {
	d := DefaultLimits()
	if l.MaxCatchUpEvents <= 0 {
		l.MaxCatchUpEvents = d.MaxCatchUpEvents
	}
	if l.MaxSameInstantCascades <= 0 {
		l.MaxSameInstantCascades = d.MaxSameInstantCascades
	}
	if l.MaxPendingTimers <= 0 {
		l.MaxPendingTimers = d.MaxPendingTimers
	}
	if l.MaxTraceEvents <= 0 {
		l.MaxTraceEvents = d.MaxTraceEvents
	}
	if l.AckTimeoutMs <= 0 {
		l.AckTimeoutMs = d.AckTimeoutMs
	}
	if l.MaxStreamReplayEvents <= 0 {
		l.MaxStreamReplayEvents = d.MaxStreamReplayEvents
	}
	if l.MaxSlotWakes <= 0 {
		l.MaxSlotWakes = d.MaxSlotWakes
	}
	if l.IdempotencyRetentionSize <= 0 {
		l.IdempotencyRetentionSize = d.IdempotencyRetentionSize
	}
	return l
}

// Binding maps a bearer token to exactly one world/participant principal.
type Binding struct {
	WorldID       string `json:"world_id"`
	ParticipantID string `json:"participant_id"`
}

// Config configures the test double. Zero values get deterministic defaults.
type Config struct {
	WorldID   string
	Epoch     string
	StartTime time.Time
	// Bindings maps bearer token -> principal binding. If empty, a single
	// default loopback test binding is used for the default world/participant.
	Bindings map[string]Binding
	Limits   Limits
}

func (c Config) normalized() Config {
	if c.WorldID == "" {
		c.WorldID = "world-a"
	}
	if c.Epoch == "" {
		c.Epoch = "E1"
	}
	if c.StartTime.IsZero() {
		c.StartTime = time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	}
	c.StartTime = c.StartTime.UTC()
	if len(c.Bindings) == 0 {
		c.Bindings = map[string]Binding{
			"test-token": {WorldID: c.WorldID, ParticipantID: "p1"},
		}
	}
	c.Limits = c.Limits.normalized()
	return c
}

// TimerView is the wire representation of a timer returned by snapshots and
// mutation responses.
type TimerView struct {
	TimerID        string          `json:"timer_id"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	OwnerID        string          `json:"owner_id"`
	DueTime        string          `json:"due_time"`
	Kind           string          `json:"kind,omitempty"`
	Payload        json.RawMessage `json:"payload,omitempty"`
	State          string          `json:"state"`
	LeaseToken     string          `json:"lease_token,omitempty"`
}

// timer is the internal timer record.
type timer struct {
	TimerID             string
	IdempotencyKey      string
	OwnerID             string
	Kind                string
	Payload             json.RawMessage
	DueTime             time.Time
	State               string // pending | canceled | terminal | dispatched
	LeaseToken          string
	ParticipantID       string
	Incarnation         string
	RegistrationContext string // idle | drain | wake
	RegisteredByWakeID  string
	RegisteredInSlotID  string
	Sequence            uint64
}

func (t *timer) view() TimerView {
	return TimerView{
		TimerID:        t.TimerID,
		IdempotencyKey: t.IdempotencyKey,
		OwnerID:        t.OwnerID,
		DueTime:        FormatTime(t.DueTime),
		Kind:           t.Kind,
		Payload:        append(json.RawMessage(nil), t.Payload...),
		State:          t.State,
		LeaseToken:     t.LeaseToken,
	}
}

// TimerSnapshot is one entry in a participant readiness snapshot.
type TimerSnapshot struct {
	TimerID    string `json:"timer_id"`
	OwnerID    string `json:"owner_id,omitempty"`
	DueTime    string `json:"due_time"`
	LeaseToken string `json:"lease_token,omitempty"`
}

// StreamEvent is one authority->participant event in the per-incarnation
// sequence domain.
type StreamEvent struct {
	ProtocolVersion string      `json:"protocol_version"`
	WorldID         string      `json:"world_id"`
	Epoch           string      `json:"epoch"`
	ParticipantID   string      `json:"participant_id"`
	Incarnation     string      `json:"incarnation"`
	Sequence        uint64      `json:"sequence"`
	Type            string      `json:"type"`
	Payload         interface{} `json:"payload"`
}

// WakePayload is the protocol §3.7 wake stream payload.
type WakePayload struct {
	WakeID     string   `json:"wake_id"`
	SlotID     string   `json:"slot_id"`
	TimerID    string   `json:"timer_id"`
	LeaseToken string   `json:"lease_token"`
	BatchIndex int      `json:"batch_index"`
	DueTime    string   `json:"due_time"`
	SlotTime   string   `json:"slot_time"`
	OrderKey   []string `json:"order_key"`
}

// Stream event types.
const (
	EventSlotBegin    = "slot_begin"
	EventSlotCancel   = "slot_cancel"
	EventSlotActivate = "slot_activate"
	EventWake         = "wake"
	EventSlotDrain    = "slot_drain"
	EventSlotCommit   = "slot_commit"
	EventSlotAbort    = "slot_abort"
	EventFatal        = "fatal"
	EventResyncNeeded = "resync_required"
)

// APIError is a deterministic protocol error envelope.
type APIError struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

// TraceEntry is one bounded ordering/state trace record.
type TraceEntry struct {
	Seq         uint64   `json:"seq"`
	RealTime    string   `json:"real_time"`
	VirtualTime string   `json:"virtual_time"`
	Type        string   `json:"type"`
	Participant string   `json:"participant,omitempty"`
	SlotID      string   `json:"slot_id,omitempty"`
	WakeID      string   `json:"wake_id,omitempty"`
	TimerID     string   `json:"timer_id,omitempty"`
	BatchIndex  int      `json:"batch_index,omitempty"`
	OrderKey    []string `json:"order_key,omitempty"`
	Detail      string   `json:"detail,omitempty"`
}

// Metrics are deterministic fixture counters plus real-time measurements.
type Metrics struct {
	SlotsStarted          int64  `json:"slots_started"`
	SlotsCommitted        int64  `json:"slots_committed"`
	SlotsAborted          int64  `json:"slots_aborted"`
	SlotsCancelled        int64  `json:"slots_cancelled"`
	IdleSlots             int64  `json:"idle_slots"`
	WakesDispatched       int64  `json:"wakes_dispatched"`
	DuplicateWakeInjected int64  `json:"duplicate_wake_injected"`
	DuplicateAckReturned  int64  `json:"duplicate_ack_returned"`
	AcksAccepted          int64  `json:"acks_accepted"`
	TimersRegistered      int64  `json:"timers_registered"`
	TimersCanceled        int64  `json:"timers_canceled"`
	TimersRejected        int64  `json:"timers_rejected"`
	StreamEvents          int64  `json:"stream_events"`
	StreamDisconnects     int64  `json:"stream_disconnects"`
	Attaches              int64  `json:"attaches"`
	Resets                int64  `json:"resets"`
	LimitAborts           int64  `json:"limit_aborts"`
	TraceEvents           int64  `json:"trace_events"`
	TotalAdvanceMS        int64  `json:"total_advance_ms"`
	TotalAdvanceNanos     int64  `json:"total_advance_nanos"`
	LastAdvanceMS         int64  `json:"last_advance_ms"`
	WakesTotal            int64  `json:"wakes_total"`
	SlotWakesTotal        int64  `json:"slot_wakes_total"`
	MessagesPerVirtualHr  int64  `json:"messages_total"`
	StartedAtReal         string `json:"started_at_real"`
}

// Injection configures failure/behaviour injection for the test double.
type Injection struct {
	// DropStreamOnce closes the currently open stream for a participant, and
	// optionally suppresses reconnections for SuppressReconnectMs real ms.
	DropStreamParticipant string `json:"drop_stream_participant,omitempty"`
	SuppressReconnectMs   int    `json:"suppress_reconnect_ms,omitempty"`
	// DuplicateWakeNext replays the next wake with the same wake_id/lease_token
	// after its first ack (A1).
	DuplicateWakeNext bool `json:"duplicate_wake_next,omitempty"`
	// FailNextAck makes the authority synthetically time out the next wake ack.
	FailNextAck bool `json:"fail_next_ack,omitempty"`
	// FailNextReady makes the authority abort the next slot as if ready timed out.
	FailNextReady bool `json:"fail_next_ready,omitempty"`
	// AbortNextSlot abort the next slot after activation with this code.
	AbortNextSlot string `json:"abort_next_slot,omitempty"`
	// SetEpoch changes the world epoch to simulate authoritative world reset.
	SetEpoch string `json:"set_epoch,omitempty"`
	// ExpireIdempotency evicts all current idempotency records, turning later
	// reuse into IdempotencyExpired.
	ExpireIdempotency bool `json:"expire_idempotency,omitempty"`
	// Clear resets pending injections and the frozen flag is unaffected.
	Clear bool `json:"clear,omitempty"`
}

// ControlStatus is returned by the mock authority control status endpoint.
type ControlStatus struct {
	WorldID       string    `json:"world_id"`
	Epoch         string    `json:"epoch"`
	Protocol      string    `json:"protocol_version"`
	CommittedTime string    `json:"committed_time"`
	VisibleTime   string    `json:"visible_time"`
	Frozen        bool      `json:"frozen"`
	Incomplete    bool      `json:"incomplete"`
	AbortCode     string    `json:"abort_code,omitempty"`
	MaxCatchUp    int       `json:"max_catch_up_events"`
	Participants  []PartSum `json:"participants"`
	PendingTimers int       `json:"pending_timers"`
	Limits        Limits    `json:"effective_limits"`
	Metrics       Metrics   `json:"metrics"`
}

// PartSum summarizes one participant for control status.
type PartSum struct {
	ParticipantID  string `json:"participant_id"`
	Incarnation    string `json:"incarnation,omitempty"`
	Active         bool   `json:"active"`
	PendingTimers  int    `json:"pending_timers"`
	Sequence       uint64 `json:"sequence"`
	StreamOpen     bool   `json:"stream_open"`
	HasObligations bool   `json:"has_obligations"`
}
