package virtualtime

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
)

// SequenceDomain is the per-(world, epoch, participant, incarnation) stream
// sequence domain.
type SequenceDomain struct {
	WorldID       string `json:"world_id"`
	Epoch         string `json:"epoch"`
	ParticipantID string `json:"participant_id"`
	Incarnation   string `json:"incarnation"`
}

// SequenceAction is the outcome of validating a stream event sequence.
type SequenceAction string

const (
	SequenceApply     SequenceAction = "apply"
	SequenceDuplicate SequenceAction = "duplicate"
)

// SequenceGapError is returned when an incoming event is not exactly
// last_applied + 1. It is classified as a resync condition.
type SequenceGapError struct {
	Domain   SequenceDomain
	Expected uint64
	Got      uint64
}

func (e *SequenceGapError) Error() string {
	return fmt.Sprintf("virtual-time stream sequence gap for (%s,%s,%s,%s): expected %d, got %d",
		e.Domain.WorldID, e.Domain.Epoch, e.Domain.ParticipantID, e.Domain.Incarnation,
		e.Expected, e.Got)
}

// SequenceValidator validates one participant stream's contiguous sequence
// domain. Duplicates <= last_applied are ignored; gaps are rejected without
// advancing state; events are never applied out of order.
type SequenceValidator struct {
	mu          sync.Mutex
	domain      SequenceDomain
	lastApplied uint64
}

// NewSequenceValidator creates a validator for domain starting after snapshot
// sequence initial (snapshot effects through initial are already applied).
func NewSequenceValidator(domain SequenceDomain, initial uint64) *SequenceValidator {
	return &SequenceValidator{domain: domain, lastApplied: initial}
}

// Domain returns the current sequence domain.
func (v *SequenceValidator) Domain() SequenceDomain {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.domain
}

// LastApplied returns the last applied stream sequence.
func (v *SequenceValidator) LastApplied() uint64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.lastApplied
}

// ResetToSnapshot installs the domain and snapshot sequence from a fresh
// atomic attach/status snapshot. Any buffered/stream state is superseded.
func (v *SequenceValidator) ResetToSnapshot(domain SequenceDomain, sequence uint64) {
	v.mu.Lock()
	v.domain = domain
	v.lastApplied = sequence
	v.mu.Unlock()
}

// Validate checks the event identity envelope and sequence against the domain.
func (v *SequenceValidator) Validate(ev Event) (SequenceAction, error) {
	if ev.ProtocolVersion != ProtocolVersion {
		return "", &Error{Code: CodeProtocolUnsupported, Message: "stream event protocol_version mismatch"}
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if ev.WorldID != v.domain.WorldID {
		return "", &Error{Code: CodeWorldMismatch, Message: "stream event world_id mismatch"}
	}
	if ev.ParticipantID != v.domain.ParticipantID {
		return "", &Error{Code: CodeParticipantMismatch, Message: "stream event participant_id mismatch"}
	}
	if ev.Epoch != v.domain.Epoch {
		return "", &Error{Code: CodeEpochMismatch, Message: "stream event epoch mismatch"}
	}
	if ev.Incarnation != v.domain.Incarnation {
		return "", &Error{Code: CodeIncarnationSuperseded, Message: "stream event incarnation mismatch"}
	}
	if ev.Sequence == 0 {
		return "", &Error{Code: CodeIncomplete, Message: "stream event is missing a sequence number", Kind: OpSlot}
	}
	if ev.Sequence <= v.lastApplied {
		return SequenceDuplicate, nil
	}
	if ev.Sequence != v.lastApplied+1 {
		return "", &SequenceGapError{
			Domain:   v.domain,
			Expected: v.lastApplied + 1,
			Got:      ev.Sequence,
		}
	}
	return SequenceApply, nil
}

// MarkApplied advances lastApplied after the event's state transition has been
// applied. It rejects out-of-order/duplicate advancement to preserve the
// contiguity invariant.
func (v *SequenceValidator) MarkApplied(sequence uint64) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if sequence <= v.lastApplied {
		return nil
	}
	if sequence != v.lastApplied+1 {
		return &SequenceGapError{Domain: v.domain, Expected: v.lastApplied + 1, Got: sequence}
	}
	v.lastApplied = sequence
	return nil
}

// SSEEvent is one parsed Server-Sent Events message.
type SSEEvent struct {
	ID    string
	Event string
	Data  []byte
	Retry string
}

// DefaultMaxSSEEventBytes bounds one SSE event/line so a malformed or hostile
// stream cannot grow client memory without bound.
const DefaultMaxSSEEventBytes = 4 << 20

// SSEReader parses a text/event-stream body into bounded SSEEvent values.
type SSEReader struct {
	br       *bufio.Reader
	maxBytes int
}

// NewSSEReader creates an SSE parser over r with the default event size bound.
func NewSSEReader(r io.Reader) *SSEReader {
	return NewSSEReaderWithLimit(r, DefaultMaxSSEEventBytes)
}

// NewSSEReaderWithLimit creates an SSE parser with an explicit event/line byte
// bound (<=0 uses DefaultMaxSSEEventBytes).
func NewSSEReaderWithLimit(r io.Reader, maxBytes int) *SSEReader {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxSSEEventBytes
	}
	return &SSEReader{br: bufio.NewReaderSize(r, 64*1024), maxBytes: maxBytes}
}

func sseTooLargeError() error {
	return &Error{Code: CodeIncomplete, Message: "virtual-time SSE event exceeds size bound", Kind: OpStream}
}

// readLineLimited reads one line (with or without trailing newline) without
// allowing the line to grow beyond limit bytes.
func (r *SSEReader) readLineLimited(limit int) (string, bool, error) {
	var buf []byte
	for {
		frag, err := r.br.ReadSlice('\n')
		if len(frag) > 0 {
			if len(buf)+len(frag) > limit {
				return "", false, sseTooLargeError()
			}
			buf = append(buf, frag...)
		}
		switch err {
		case nil:
			return string(buf), false, nil
		case bufio.ErrBufferFull:
			continue
		case io.EOF:
			if len(buf) == 0 {
				return "", true, io.EOF
			}
			return string(buf), true, nil
		default:
			return "", false, err
		}
	}
}

func makeSSEEvent(id, event, retry string, dataLines []string) *SSEEvent {
	return &SSEEvent{
		ID: id, Event: event, Retry: retry,
		Data: []byte(strings.Join(dataLines, "\n")),
	}
}

// Next returns the next SSE event. io.EOF is returned when the stream ends
// cleanly. Comment lines and blank heartbeats are skipped. Lines/events larger
// than the configured limit fail closed with VirtualTimeIncomplete.
func (r *SSEReader) Next() (*SSEEvent, error) {
	var id, event, retry string
	var dataLines []string
	hasField := false
	totalBytes := 0

	for {
		line, eof, err := r.readLineLimited(r.maxBytes)
		if err != nil {
			if err == io.EOF {
				if hasField && len(dataLines) > 0 {
					return makeSSEEvent(id, event, retry, dataLines), nil
				}
				return nil, io.EOF
			}
			return nil, err
		}
		totalBytes += len(line)
		if totalBytes > r.maxBytes {
			return nil, sseTooLargeError()
		}
		line = strings.TrimSuffix(line, "\n")
		line = strings.TrimSuffix(line, "\r")
		if line == "" {
			if hasField && len(dataLines) > 0 {
				return makeSSEEvent(id, event, retry, dataLines), nil
			}
			// Blank comment/heartbeat block: reset and keep reading.
			id, event, retry = "", "", ""
			dataLines = nil
			hasField = false
			totalBytes = 0
			if eof {
				return nil, io.EOF
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			if eof {
				return nil, io.EOF
			}
			continue
		}
		field := line
		value := ""
		if idx := strings.IndexByte(line, ':'); idx >= 0 {
			field = line[:idx]
			value = line[idx+1:]
			if strings.HasPrefix(value, " ") {
				value = value[1:]
			}
		}
		switch field {
		case "id":
			id = value
			hasField = true
		case "event":
			event = value
			hasField = true
		case "data":
			dataLines = append(dataLines, value)
			hasField = true
		case "retry":
			retry = value
			hasField = true
		default:
			// Unknown fields are ignored per SSE.
		}
		if eof {
			if hasField && len(dataLines) > 0 {
				return makeSSEEvent(id, event, retry, dataLines), nil
			}
			return nil, io.EOF
		}
	}
}

// DecodeSSEEvent decodes an SSE message's JSON data into an Event and verifies
// that the SSE id matches the envelope sequence (when an id is present).
func DecodeSSEEvent(msg *SSEEvent) (*Event, error) {
	var ev Event
	if err := json.Unmarshal(msg.Data, &ev); err != nil {
		return nil, &Error{Code: CodeIncomplete, Message: "malformed virtual-time stream event JSON", Kind: OpSlot}
	}
	if msg.ID != "" {
		idSeq, err := strconv.ParseUint(strings.TrimSpace(msg.ID), 10, 64)
		if err != nil || idSeq != ev.Sequence {
			return nil, &Error{Code: CodeIncomplete, Message: "virtual-time stream event id does not match sequence", Kind: OpSlot}
		}
	}
	if msg.Event != "" && msg.Event != string(ev.Type) {
		return nil, &Error{Code: CodeIncomplete, Message: "virtual-time stream event name does not match type", Kind: OpSlot}
	}
	return &ev, nil
}
