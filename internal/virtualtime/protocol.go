// Package virtualtime implements the JaisCloud workload-side client and
// process-local state machine for the frozen v1 virtual-time workload protocol
// (docs/virtual-time-protocol.md, protocol 1.0.0).
//
// The package is cloud-neutral: it contains no provider logic and is shared by
// the AWS and GCP emulator binaries.
package virtualtime

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// ProtocolVersion is the compiled workload protocol version. Only this version
// is supported by the v1 client.
const ProtocolVersion = "1.0.0"

// WireMajorVersion is the major wire version implemented by this client.
const WireMajorVersion = "v1"

// HTTP identity headers used by GET /v1/status and GET /v1/stream.
const (
	HeaderProtocol    = "X-Virtual-Time-Protocol"
	HeaderWorld       = "X-Virtual-Time-World"
	HeaderParticipant = "X-Virtual-Time-Participant"
	HeaderEpoch       = "X-Virtual-Time-Epoch"
	HeaderIncarnation = "X-Virtual-Time-Incarnation"
	HeaderLastEventID = "Last-Event-ID"
)

// Code is a typed virtual-time error code shared by the wire envelope and the
// in-process state machine.
type Code string

// Frozen JaisCloud-facing error codes and protocol operation/error codes.
const (
	CodeManaged               Code = "VirtualTimeManaged"
	CodeUnavailable           Code = "VirtualTimeUnavailable"
	CodeBarrierActive         Code = "VirtualTimeBarrierActive"
	CodeAdvanceInProgress     Code = "VirtualTimeAdvanceInProgress"
	CodeWorldMismatch         Code = "VirtualTimeWorldMismatch"
	CodeParticipantMismatch   Code = "VirtualTimeParticipantMismatch"
	CodeEpochMismatch         Code = "VirtualTimeEpochMismatch"
	CodeIncarnationSuperseded Code = "VirtualTimeIncarnationSuperseded"
	CodeProtocolUnsupported   Code = "VirtualTimeProtocolUnsupported"
	CodeConfigConflict        Code = "VirtualTimeConfigConflict"
	CodeConfigInvalid         Code = "VirtualTimeConfigInvalid"
	CodeConnectFailed         Code = "VirtualTimeConnectFailed"
	CodeIncomplete            Code = "VirtualTimeIncomplete"
	CodeRecoveryRequired      Code = "VirtualTimeRecoveryRequired"

	CodeUnauthorized         Code = "VirtualTimeUnauthorized"
	CodeResyncRequired       Code = "ResyncRequired"
	CodeIdempotencyConflict  Code = "IdempotencyConflict"
	CodeIdempotencyExpired   Code = "IdempotencyExpired"
	CodeLimitsIncompatible   Code = "LimitsIncompatible"
	CodeParticipantRecovery  Code = "ParticipantRecoveryRequired"
	CodeTimerLocked          Code = "TimerLocked"
	CodeTimerConflict        Code = "TimerConflict"
	CodeAckConflict          Code = "AckConflict"
	CodeTooManyTimers        Code = "TooManyTimers"
	CodeTimerInPast          Code = "TimerInPast"
	CodeTimerBeforeSlot      Code = "TimerBeforeSlot"
	CodeSlotFenced           Code = "SlotFenced"
	CodeAckTimeout           Code = "AckTimeout"
	CodeCascadeLimit         Code = "CascadeLimitExceeded"
	CodeCatchUpLimit         Code = "CatchUpLimitExceeded"
	CodeBacklogLimit         Code = "BacklogLimitExceeded"
	CodeInconsistentTimer    Code = "InconsistentTimerSnapshot"
	CodeQuiescenceIncomplete Code = "QuiescenceIncomplete"
	CodeLateTimerBeforeSlot  Code = "LateTimerBeforeSlot"
)

// Error is the stable typed virtual-time error shape. Its JSON form is the
// protocol error envelope:
//
//	{"error":{"code":"...","message":"...","retryable":false}}
type Error struct {
	Code      Code   `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`

	// Status is the HTTP status to use when exposing this error on an HTTP
	// boundary. Zero means use the code's default mapping.
	Status int `json:"-"`
	// Kind records the operation context that produced the error so error
	// classification can distinguish attach-idempotency failures from ordinary
	// operation failures. It is not serialized.
	Kind OperationKind `json:"-"`
}

// ErrorEnvelope is the stable JSON envelope for virtual-time errors.
type ErrorEnvelope struct {
	Error *Error `json:"error"`
}

func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	if e.Message == "" {
		return string(e.Code)
	}
	return string(e.Code) + ": " + e.Message
}

// HTTPStatus returns the status code for this error: the captured wire status
// when present, otherwise the code's documented default.
func (e *Error) HTTPStatus() int {
	if e == nil {
		return http.StatusOK
	}
	if e.Status != 0 {
		return e.Status
	}
	return DefaultHTTPStatus(e.Code)
}

// Envelope wraps an error in the stable JSON error envelope.
func (e *Error) Envelope() ErrorEnvelope { return ErrorEnvelope{Error: e} }

// NewError builds a typed error with the default HTTP status for code.
func NewError(code Code, message string) *Error {
	return &Error{Code: code, Message: message, Retryable: DefaultRetryable(code)}
}

// WithHTTPStatus sets the HTTP status on a copy of the error.
func (e *Error) WithHTTPStatus(status int) *Error {
	if e == nil {
		return nil
	}
	cp := *e
	cp.Status = status
	return &cp
}

// WithRetryable sets Retryable on a copy of the error.
func (e *Error) WithRetryable(retryable bool) *Error {
	if e == nil {
		return nil
	}
	cp := *e
	cp.Retryable = retryable
	return &cp
}

// IsCode reports whether err is (or wraps) a *Error with the given code.
func IsCode(err error, code Code) bool {
	var e *Error
	if errors.As(err, &e) {
		return e.Code == code
	}
	return false
}

// ErrorCode returns the typed code of err, or "" when err is not a typed
// virtual-time error.
func ErrorCode(err error) Code {
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ""
}

// DefaultRetryable reports whether code is retryable by default according to
// the protocol error-classification table.
func DefaultRetryable(code Code) bool {
	switch code {
	case CodeUnavailable, CodeConnectFailed, CodeResyncRequired, CodeAckTimeout:
		return true
	}
	return false
}

// DefaultHTTPStatus maps a typed code to its JaisCloud HTTP status. The
// endpoint x state matrix in plan §4.9 defines these statuses.
func DefaultHTTPStatus(code Code) int {
	switch code {
	case CodeManaged:
		return http.StatusConflict
	case CodeConfigConflict, CodeConfigInvalid:
		return http.StatusBadRequest
	case CodeUnavailable, CodeConnectFailed, CodeBarrierActive, CodeAdvanceInProgress, CodeIncomplete:
		return http.StatusServiceUnavailable
	case CodeUnauthorized:
		return http.StatusUnauthorized
	case CodeWorldMismatch, CodeParticipantMismatch, CodeEpochMismatch,
		CodeIncarnationSuperseded, CodeProtocolUnsupported, CodeRecoveryRequired,
		CodeParticipantRecovery, CodeResyncRequired,
		CodeIdempotencyConflict, CodeLimitsIncompatible,
		CodeTimerLocked, CodeTimerConflict, CodeAckConflict, CodeSlotFenced:
		return http.StatusConflict
	case CodeTooManyTimers:
		return http.StatusTooManyRequests
	case CodeTimerInPast, CodeTimerBeforeSlot:
		return http.StatusUnprocessableEntity
	case CodeIdempotencyExpired:
		return http.StatusGone
	}
	return http.StatusInternalServerError
}

// ParseErrorEnvelope parses the stable JSON error envelope. A body that is not
// a valid envelope is reported as a protocol error carrying the HTTP status.
func ParseErrorEnvelope(status int, body []byte) *Error {
	var env ErrorEnvelope
	if err := json.Unmarshal(body, &env); err == nil && env.Error != nil && env.Error.Code != "" {
		e := *env.Error
		e.Status = status
		return &e
	}
	code := CodeUnavailable
	if status >= 400 && status < 500 {
		code = CodeRecoveryRequired
	}
	if status >= 300 && status < 400 {
		code = CodeConfigInvalid
	}
	return &Error{
		Code:      code,
		Message:   fmt.Sprintf("virtual-time authority returned HTTP %d without a typed error envelope", status),
		Retryable: status >= 500,
		Status:    status,
	}
}

// Timestamp is an RFC 3339 UTC timestamp with fixed nanosecond precision,
// matching the protocol's wire format. The embedded time.Time is always UTC.
type Timestamp struct {
	time.Time
}

// ProtocolTimeLayout is the canonical wire layout for all timestamps.
const ProtocolTimeLayout = "2006-01-02T15:04:05.000000000Z"

// NewTimestamp constructs a protocol timestamp from t, normalised to UTC.
func NewTimestamp(t time.Time) Timestamp { return Timestamp{Time: t.UTC()} }

// ParseTimestamp parses a protocol UTC timestamp. Offsets other than Z are
// rejected because the protocol requires UTC timestamps ending in Z.
func ParseTimestamp(s string) (Timestamp, error) {
	if !strings.HasSuffix(s, "Z") {
		return Timestamp{}, fmt.Errorf("virtual-time timestamp must be UTC ending in Z")
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return Timestamp{}, fmt.Errorf("invalid virtual-time timestamp: %w", err)
	}
	return Timestamp{Time: t.UTC()}, nil
}

// MarshalJSON encodes the timestamp in fixed nanosecond UTC form.
func (t Timestamp) MarshalJSON() ([]byte, error) {
	return json.Marshal(t.UTC().Format(ProtocolTimeLayout))
}

// UnmarshalJSON decodes a protocol UTC timestamp.
func (t *Timestamp) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	parsed, err := ParseTimestamp(s)
	if err != nil {
		return err
	}
	*t = parsed
	return nil
}

// IsZero reports whether the timestamp is unset.
func (t Timestamp) IsZero() bool { return t.Time.IsZero() }

// ClientLimits are the four hard client capability caps sent in attach.
type ClientLimits struct {
	MaxCatchUpEvents       int `json:"max_catch_up_events"`
	MaxSameInstantCascades int `json:"max_same_instant_cascades"`
	MaxPendingTimers       int `json:"max_pending_timers"`
	MaxTraceEvents         int `json:"max_trace_events"`
}

// DefaultClientLimits returns the plan §6.2 binding defaults.
func DefaultClientLimits() ClientLimits {
	return ClientLimits{
		MaxCatchUpEvents:       10000,
		MaxSameInstantCascades: 1000,
		MaxPendingTimers:       100000,
		MaxTraceEvents:         10000,
	}
}

// Limits are the authority-announced effective bounds returned by attach.
type Limits struct {
	ClientLimits
	AckTimeoutMS          int `json:"ack_timeout_ms"`
	MaxStreamReplayEvents int `json:"max_stream_replay_events"`
	MaxSlotWakes          int `json:"max_slot_wakes"`
}

// DefaultLimits returns the protocol/plan binding defaults.
func DefaultLimits() Limits {
	return Limits{
		ClientLimits:          DefaultClientLimits(),
		AckTimeoutMS:          30000,
		MaxStreamReplayEvents: 10000,
		MaxSlotWakes:          100000,
	}
}

// WithDefaults fills zero-valued limits with the documented defaults.
func (l Limits) WithDefaults() Limits {
	d := DefaultLimits()
	if l.MaxCatchUpEvents == 0 {
		l.MaxCatchUpEvents = d.MaxCatchUpEvents
	}
	if l.MaxSameInstantCascades == 0 {
		l.MaxSameInstantCascades = d.MaxSameInstantCascades
	}
	if l.MaxPendingTimers == 0 {
		l.MaxPendingTimers = d.MaxPendingTimers
	}
	if l.MaxTraceEvents == 0 {
		l.MaxTraceEvents = d.MaxTraceEvents
	}
	if l.AckTimeoutMS == 0 {
		l.AckTimeoutMS = d.AckTimeoutMS
	}
	if l.MaxStreamReplayEvents == 0 {
		l.MaxStreamReplayEvents = d.MaxStreamReplayEvents
	}
	if l.MaxSlotWakes == 0 {
		l.MaxSlotWakes = d.MaxSlotWakes
	}
	return l
}

// Validate checks that all hard limits are positive.
func (l ClientLimits) Validate() error {
	fields := []struct {
		name string
		v    int
	}{
		{"max_catch_up_events", l.MaxCatchUpEvents},
		{"max_same_instant_cascades", l.MaxSameInstantCascades},
		{"max_pending_timers", l.MaxPendingTimers},
		{"max_trace_events", l.MaxTraceEvents},
	}
	for _, f := range fields {
		if f.v <= 0 {
			return NewError(CodeConfigInvalid, "client limit "+f.name+" must be positive")
		}
	}
	return nil
}

// Negotiate validates that the client's hard capability satisfies the
// authority's effective limits. A client cap lower than the effective bound
// would make the client unable to honour the authority's slot-level decisions,
// so attach fails with LimitsIncompatible.
func NegotiateLimits(clientHard ClientLimits, effective Limits) error {
	effective = effective.WithDefaults()
	if err := clientHard.Validate(); err != nil {
		return err
	}
	if effective.MaxCatchUpEvents > clientHard.MaxCatchUpEvents ||
		effective.MaxSameInstantCascades > clientHard.MaxSameInstantCascades ||
		effective.MaxPendingTimers > clientHard.MaxPendingTimers ||
		effective.MaxTraceEvents > clientHard.MaxTraceEvents {
		return NewError(CodeLimitsIncompatible, "client hard limits cannot satisfy authority effective limits")
	}
	if effective.AckTimeoutMS <= 0 || effective.MaxStreamReplayEvents <= 0 || effective.MaxSlotWakes <= 0 {
		return NewError(CodeLimitsIncompatible, "authority effective limits are invalid")
	}
	return nil
}

// AttachRequest is POST /v1/attach.
type AttachRequest struct {
	ProtocolVersion      string       `json:"protocol_version"`
	WorldID              string       `json:"world_id"`
	ParticipantID        string       `json:"participant_id"`
	AttachID             string       `json:"attach_id"`
	ExpectedEpoch        string       `json:"expected_epoch,omitempty"`
	RequestedIncarnation string       `json:"requested_incarnation,omitempty"`
	ClientLimits         ClientLimits `json:"client_limits"`
}

// AttachResponse is the atomic attach/resync snapshot.
type AttachResponse struct {
	ProtocolVersion  string        `json:"protocol_version"`
	WorldID          string        `json:"world_id"`
	ParticipantID    string        `json:"participant_id"`
	Incarnation      string        `json:"incarnation"`
	Epoch            string        `json:"epoch"`
	CommittedTime    Timestamp     `json:"committed_time"`
	SnapshotSequence uint64        `json:"snapshot_sequence"`
	EffectiveLimits  Limits        `json:"effective_limits"`
	ActiveSlot       *SlotSnapshot `json:"active_slot"`
	PendingTimers    []Timer       `json:"pending_timers"`
}

// Snapshot is the shared atomic snapshot shape used by attach and status.
type Snapshot struct {
	ProtocolVersion  string        `json:"protocol_version"`
	WorldID          string        `json:"world_id"`
	ParticipantID    string        `json:"participant_id"`
	Incarnation      string        `json:"incarnation"`
	Epoch            string        `json:"epoch"`
	CommittedTime    Timestamp     `json:"committed_time"`
	SnapshotSequence uint64        `json:"snapshot_sequence"`
	EffectiveLimits  Limits        `json:"effective_limits,omitempty"`
	ActiveSlot       *SlotSnapshot `json:"active_slot"`
	PendingTimers    []Timer       `json:"pending_timers"`
}

// StatusResponse is GET /v1/status. Its shape matches attach, with incarnation
// possibly null before the participant has been admitted.
type StatusResponse struct {
	ProtocolVersion  string        `json:"protocol_version"`
	WorldID          string        `json:"world_id"`
	ParticipantID    string        `json:"participant_id"`
	Incarnation      *string       `json:"incarnation"`
	Epoch            string        `json:"epoch"`
	CommittedTime    Timestamp     `json:"committed_time"`
	SnapshotSequence uint64        `json:"snapshot_sequence"`
	ActiveSlot       *SlotSnapshot `json:"active_slot"`
	PendingTimers    []Timer       `json:"pending_timers"`
}

// SlotSnapshot describes the participant's view of the active slot in an
// attach/status snapshot. It is the recovery source of truth for a reconnecting
// participant.
type SlotSnapshot struct {
	SlotID          string     `json:"slot_id"`
	Phase           string     `json:"phase"`
	SlotTime        Timestamp  `json:"slot_time"`
	TargetTime      Timestamp  `json:"target_time,omitempty"`
	DrainToken      string     `json:"drain_token,omitempty"`
	ReadyStatus     string     `json:"ready_status,omitempty"`
	CompleteStatus  string     `json:"complete_status,omitempty"`
	CommitAcked     bool       `json:"commit_acked,omitempty"`
	OutstandingWake *WakeEvent `json:"outstanding_wake,omitempty"`
	UndeliveredWake *WakeEvent `json:"undelivered_wake,omitempty"`
}

// UnmarshalJSON accepts both outstanding_wake and undelivered_wake aliases.
func (s *SlotSnapshot) UnmarshalJSON(data []byte) error {
	type alias SlotSnapshot
	var aux alias
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	*s = SlotSnapshot(aux)
	if s.OutstandingWake == nil && s.UndeliveredWake != nil {
		s.OutstandingWake = s.UndeliveredWake
	}
	s.UndeliveredWake = nil
	return nil
}

// Timer is a participant-owned authority-stored timer.
type Timer struct {
	TimerID        string          `json:"timer_id"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	OwnerID        string          `json:"owner_id"`
	DueTime        Timestamp       `json:"due_time"`
	Kind           string          `json:"kind,omitempty"`
	Payload        json.RawMessage `json:"payload,omitempty"`
	State          string          `json:"state,omitempty"`
	LeaseToken     string          `json:"lease_token,omitempty"`
}

// TimerRegisterRequest is POST /v1/timers.
type TimerRegisterRequest struct {
	ProtocolVersion string          `json:"protocol_version"`
	WorldID         string          `json:"world_id"`
	Epoch           string          `json:"epoch"`
	ParticipantID   string          `json:"participant_id"`
	Incarnation     string          `json:"incarnation"`
	TimerID         string          `json:"timer_id"`
	IdempotencyKey  string          `json:"idempotency_key"`
	OwnerID         string          `json:"owner_id"`
	DueTime         Timestamp       `json:"due_time"`
	Kind            string          `json:"kind,omitempty"`
	Payload         json.RawMessage `json:"payload,omitempty"`
	WakeToken       string          `json:"wake_token,omitempty"`
	DrainToken      string          `json:"drain_token,omitempty"`
}

// TimerRegisterResponse is the response to POST /v1/timers.
type TimerRegisterResponse struct {
	ProtocolVersion string `json:"protocol_version"`
	WorldID         string `json:"world_id"`
	Epoch           string `json:"epoch"`
	ParticipantID   string `json:"participant_id"`
	Incarnation     string `json:"incarnation,omitempty"`
	Timer           Timer  `json:"timer"`
	State           string `json:"state"`
	LeaseToken      string `json:"lease_token"`
	AsOfSequence    uint64 `json:"as_of_sequence"`
}

// UnmarshalJSON accepts either a nested "timer" object or flat timer fields.
func (r *TimerRegisterResponse) UnmarshalJSON(data []byte) error {
	type alias TimerRegisterResponse
	var aux struct {
		*alias
		Timer *Timer `json:"timer"`
	}
	aux.alias = (*alias)(r)
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	if aux.Timer != nil {
		r.Timer = *aux.Timer
	} else {
		// Parse flat shape: timer fields live at the top level.
		var flat struct {
			Timer
			State        string `json:"state"`
			LeaseToken   string `json:"lease_token"`
			AsOfSequence uint64 `json:"as_of_sequence"`
		}
		if err := json.Unmarshal(data, &flat); err != nil {
			return err
		}
		r.Timer = flat.Timer
		r.State = flat.State
		r.LeaseToken = flat.LeaseToken
		r.AsOfSequence = flat.AsOfSequence
	}
	if r.Timer.LeaseToken == "" {
		r.Timer.LeaseToken = r.LeaseToken
	}
	if r.Timer.State == "" {
		r.Timer.State = r.State
	}
	return nil
}

// TimerCancelResponse is the response to POST /v1/timers/{timer_id}/cancel.
type TimerCancelResponse struct {
	ProtocolVersion string `json:"protocol_version"`
	WorldID         string `json:"world_id"`
	Epoch           string `json:"epoch"`
	ParticipantID   string `json:"participant_id"`
	Incarnation     string `json:"incarnation,omitempty"`
	Timer           Timer  `json:"timer"`
	TimerID         string `json:"timer_id,omitempty"`
	State           string `json:"state"`
	LeaseToken      string `json:"lease_token,omitempty"`
	AsOfSequence    uint64 `json:"as_of_sequence"`
}

// UnmarshalJSON accepts nested timer or flat cancel response fields.
func (r *TimerCancelResponse) UnmarshalJSON(data []byte) error {
	type alias TimerCancelResponse
	var aux struct {
		ProtocolVersion string `json:"protocol_version"`
		WorldID         string `json:"world_id"`
		Epoch           string `json:"epoch"`
		ParticipantID   string `json:"participant_id"`
		Incarnation     string `json:"incarnation,omitempty"`
		Timer           *Timer `json:"timer"`
		AsOfSequence    uint64 `json:"as_of_sequence"`
	}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	r.ProtocolVersion = aux.ProtocolVersion
	r.WorldID = aux.WorldID
	r.Epoch = aux.Epoch
	r.ParticipantID = aux.ParticipantID
	r.Incarnation = aux.Incarnation
	r.AsOfSequence = aux.AsOfSequence
	if aux.Timer != nil {
		r.Timer = *aux.Timer
		r.State = r.Timer.State
		r.LeaseToken = r.Timer.LeaseToken
		r.TimerID = r.Timer.TimerID
		return nil
	}
	var flat struct {
		Timer
		State      string `json:"state"`
		LeaseToken string `json:"lease_token"`
	}
	if err := json.Unmarshal(data, &flat); err != nil {
		return err
	}
	r.Timer = flat.Timer
	if r.Timer.TimerID == "" {
		r.Timer.TimerID = flat.TimerID
	}
	r.State = flat.State
	r.LeaseToken = flat.LeaseToken
	r.TimerID = flat.TimerID
	if r.LeaseToken != "" {
		r.Timer.LeaseToken = r.LeaseToken
	}
	if r.State != "" {
		r.Timer.State = r.State
	}
	return nil
}

// EventType enumerates protocol stream event types.
type EventType string

const (
	EventSlotBegin      EventType = "slot_begin"
	EventSlotCancel     EventType = "slot_cancel"
	EventSlotActivate   EventType = "slot_activate"
	EventWake           EventType = "wake"
	EventSlotDrain      EventType = "slot_drain"
	EventSlotCommit     EventType = "slot_commit"
	EventSlotAbort      EventType = "slot_abort"
	EventFatal          EventType = "fatal"
	EventResyncRequired EventType = "resync_required"
)

// Event is one SSE stream event envelope.
type Event struct {
	ProtocolVersion string          `json:"protocol_version"`
	WorldID         string          `json:"world_id"`
	Epoch           string          `json:"epoch"`
	ParticipantID   string          `json:"participant_id"`
	Incarnation     string          `json:"incarnation"`
	Sequence        uint64          `json:"sequence"`
	Type            EventType       `json:"type"`
	Payload         json.RawMessage `json:"payload"`
}

// DecodePayload decodes the event payload into v.
func (e Event) DecodePayload(v any) error {
	if len(e.Payload) == 0 || string(e.Payload) == "null" {
		return nil
	}
	return json.Unmarshal(e.Payload, v)
}

// SlotBeginPayload is the payload of a slot_begin event.
type SlotBeginPayload struct {
	SlotID     string    `json:"slot_id"`
	SlotTime   Timestamp `json:"slot_time"`
	TargetTime Timestamp `json:"target_time,omitempty"`
	Deadline   Timestamp `json:"deadline,omitempty"`
	DrainToken string    `json:"drain_token"`
}

// SlotCancelPayload is the payload of a slot_cancel event.
type SlotCancelPayload struct {
	SlotID   string    `json:"slot_id"`
	SlotTime Timestamp `json:"slot_time,omitempty"`
	Reason   string    `json:"reason"`
}

// SlotActivatePayload is the payload of a slot_activate event.
type SlotActivatePayload struct {
	SlotID   string    `json:"slot_id"`
	SlotTime Timestamp `json:"slot_time"`
}

// WakeEvent is the payload of a wake event (§3.7).
type WakeEvent struct {
	WakeID     string    `json:"wake_id"`
	SlotID     string    `json:"slot_id"`
	TimerID    string    `json:"timer_id"`
	LeaseToken string    `json:"lease_token"`
	BatchIndex int       `json:"batch_index"`
	DueTime    Timestamp `json:"due_time"`
	SlotTime   Timestamp `json:"slot_time"`
	OrderKey   []string  `json:"order_key,omitempty"`
}

// SlotDrainPayload is the payload of a slot_drain event.
type SlotDrainPayload struct {
	SlotID string `json:"slot_id"`
}

// SlotCommitPayload is the payload of a slot_commit event.
type SlotCommitPayload struct {
	SlotID   string    `json:"slot_id"`
	SlotTime Timestamp `json:"slot_time"`
}

// SlotAbortPayload is the payload of a slot_abort event.
type SlotAbortPayload struct {
	SlotID string `json:"slot_id"`
	Code   Code   `json:"code"`
	Detail string `json:"detail,omitempty"`
}

// FatalPayload is the payload of a fatal event.
type FatalPayload struct {
	Code    Code   `json:"code"`
	Message string `json:"message"`
}

// ResyncRequiredPayload is the payload of a resync_required event.
type ResyncRequiredPayload struct {
	Reason string `json:"reason,omitempty"`
}

// AckResult is the wake acknowledgement result.
type AckResult string

const (
	AckOK         AckResult = "ok"
	AckFailed     AckResult = "failed"
	AckRetry      AckResult = "retry"
	AckIncomplete AckResult = "incomplete"
)

// AckError is the optional business error in a wake ack.
type AckError struct {
	Code      string `json:"code,omitempty"`
	Message   string `json:"message,omitempty"`
	Retryable bool   `json:"retryable,omitempty"`
}

// ReadyRequest is POST /v1/slots/{slot_id}/ready.
type ReadyRequest struct {
	ProtocolVersion string  `json:"protocol_version"`
	WorldID         string  `json:"world_id"`
	Epoch           string  `json:"epoch"`
	ParticipantID   string  `json:"participant_id"`
	Incarnation     string  `json:"incarnation"`
	SlotID          string  `json:"slot_id"`
	Status          string  `json:"status"`
	Reason          string  `json:"reason,omitempty"`
	DrainToken      string  `json:"drain_token"`
	PendingTimers   []Timer `json:"pending_timers"`
}

// CancelAckRequest is POST /v1/slots/{slot_id}/cancel-ack.
type CancelAckRequest struct {
	ProtocolVersion string `json:"protocol_version"`
	WorldID         string `json:"world_id"`
	Epoch           string `json:"epoch"`
	ParticipantID   string `json:"participant_id"`
	Incarnation     string `json:"incarnation"`
	SlotID          string `json:"slot_id"`
	Status          string `json:"status,omitempty"`
	Reason          string `json:"reason,omitempty"`
}

// CompleteRequest is POST /v1/slots/{slot_id}/complete.
type CompleteRequest struct {
	ProtocolVersion string `json:"protocol_version"`
	WorldID         string `json:"world_id"`
	Epoch           string `json:"epoch"`
	ParticipantID   string `json:"participant_id"`
	Incarnation     string `json:"incarnation"`
	SlotID          string `json:"slot_id"`
	Status          string `json:"status"`
	Reason          string `json:"reason,omitempty"`
}

// CommitAckRequest is POST /v1/slots/{slot_id}/commit-ack.
type CommitAckRequest struct {
	ProtocolVersion string `json:"protocol_version"`
	WorldID         string `json:"world_id"`
	Epoch           string `json:"epoch"`
	ParticipantID   string `json:"participant_id"`
	Incarnation     string `json:"incarnation"`
	SlotID          string `json:"slot_id"`
	Status          string `json:"status,omitempty"`
}

// WakeAckRequest is POST /v1/wakes/{wake_id}/ack.
type WakeAckRequest struct {
	ProtocolVersion  string    `json:"protocol_version"`
	WorldID          string    `json:"world_id"`
	Epoch            string    `json:"epoch"`
	ParticipantID    string    `json:"participant_id"`
	Incarnation      string    `json:"incarnation"`
	SlotID           string    `json:"slot_id"`
	WakeID           string    `json:"wake_id"`
	LeaseToken       string    `json:"lease_token"`
	Result           AckResult `json:"result"`
	CascadedTimerIDs []string  `json:"cascaded_timer_ids"`
	Error            *AckError `json:"error"`
}

// AckResponse is the common response shape for slot/wake acknowledgements.
type AckResponse struct {
	ProtocolVersion string    `json:"protocol_version"`
	WorldID         string    `json:"world_id"`
	Epoch           string    `json:"epoch"`
	ParticipantID   string    `json:"participant_id"`
	Incarnation     string    `json:"incarnation,omitempty"`
	SlotID          string    `json:"slot_id,omitempty"`
	WakeID          string    `json:"wake_id,omitempty"`
	Status          string    `json:"status,omitempty"`
	Result          AckResult `json:"result,omitempty"`
	AsOfSequence    uint64    `json:"as_of_sequence"`
}

// ResetRequest is POST /v1/participants/{participant_id}/reset.
type ResetRequest struct {
	ProtocolVersion     string `json:"protocol_version"`
	WorldID             string `json:"world_id"`
	ParticipantID       string `json:"participant_id"`
	Epoch               string `json:"epoch"`
	ExpectedEpoch       string `json:"expected_epoch"`
	ExpectedIncarnation string `json:"expected_incarnation"`
	ResetID             string `json:"reset_id"`
}

// ResetResponse is the response to participant-scoped reset.
type ResetResponse struct {
	ProtocolVersion  string    `json:"protocol_version"`
	WorldID          string    `json:"world_id"`
	ParticipantID    string    `json:"participant_id"`
	Epoch            string    `json:"epoch"`
	Incarnation      string    `json:"incarnation"`
	CommittedTime    Timestamp `json:"committed_time"`
	SnapshotSequence uint64    `json:"snapshot_sequence"`
}
