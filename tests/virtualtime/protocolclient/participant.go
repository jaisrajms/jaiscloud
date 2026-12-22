package protocolclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"
)

// Participant is a scripted test workload that drives the workload-side
// protocol against the mock authority. It is intentionally simple and is only
// used by fixture/vector tests.
type Participant struct {
	Client *Client

	OnSlotBegin  func(ev Event, p *Participant) (status string, err error)
	OnSlotCancel func(ev Event, p *Participant) error
	OnWake       func(ev Event, p *Participant) (result string, cascaded []string, err error)
	OnSlotDrain  func(ev Event, p *Participant) (status, reason string, err error)
	OnSlotCommit func(ev Event, p *Participant) error
	OnSlotAbort  func(ev Event, p *Participant) error
	OnEvent      func(ev Event, p *Participant)

	AutoReconnect    bool
	MaxReconnects    int
	ReconnectBackoff time.Duration
	// RefreshBeforeReady fetches GET /v1/status at slot_begin so authority-side
	// seeded timers appear in the readiness snapshot. Useful for test drivers;
	// production workloads track their own registrations.
	RefreshBeforeReady bool

	mu                  sync.Mutex
	Journal             map[string]WakeAckBody
	AckResponses        map[string]map[string]interface{}
	WakeExecutions      int
	DuplicateWakeEvents int
	Events              []Event
	Errors              []error
	SlotCancels         int
	Commits             int
	Aborts              []Event
	VisibleTimes        []string
}

// NewParticipant creates a scripted participant for client.
func NewParticipant(client *Client) *Participant {
	return &Participant{
		Client:       client,
		Journal:      make(map[string]WakeAckBody),
		AckResponses: make(map[string]map[string]interface{}),
	}
}

func journalKey(ev Event) string {
	return ev.String("slot_id") + "|" + ev.String("wake_id") + "|" + ev.String("lease_token")
}

func (p *Participant) recordEvent(ev Event) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.Events = append(p.Events, ev)
}

func (p *Participant) recordError(err error) {
	if err == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.Errors = append(p.Errors, err)
}

// ErrorsCopy returns recorded non-fatal API errors.
func (p *Participant) ErrorsCopy() []error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]error(nil), p.Errors...)
}

// EventsCopy returns all observed stream events in order.
func (p *Participant) EventsCopy() []Event {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]Event(nil), p.Events...)
}

// HandleEvent handles one stream event.
func (p *Participant) HandleEvent(ctx context.Context, ev Event) error {
	p.recordEvent(ev)
	if p.OnEvent != nil {
		p.OnEvent(ev, p)
	}
	switch ev.Type {
	case "slot_begin":
		status := "ready"
		if p.OnSlotBegin != nil {
			st, err := p.OnSlotBegin(ev, p)
			if err != nil {
				return err
			}
			if st != "" {
				status = st
			}
		}
		slotID := ev.String("slot_id")
		var timers []map[string]interface{}
		if status != "incomplete" {
			if p.RefreshBeforeReady {
				if err := p.Client.RefreshStatus(ctx); err != nil {
					var ae *APIError
					if !errors.As(err, &ae) {
						return err
					}
				}
			}
			timers = p.Client.PendingSnapshotAt(ev.String("slot_time"))
		}
		if _, err := p.Client.Ready(ctx, slotID, status, ev.String("drain_token"), timers); err != nil {
			var ae *APIError
			if errors.As(err, &ae) {
				p.recordError(err)
				return nil
			}
			return err
		}
		return nil
	case "slot_cancel":
		p.mu.Lock()
		p.SlotCancels++
		p.mu.Unlock()
		if p.OnSlotCancel != nil {
			if err := p.OnSlotCancel(ev, p); err != nil {
				return err
			}
		}
		_, err := p.Client.CancelAck(ctx, ev.String("slot_id"), "ok")
		if err != nil {
			var ae *APIError
			if errors.As(err, &ae) {
				p.recordError(err)
				return nil
			}
			return err
		}
		return nil
	case "slot_activate":
		p.mu.Lock()
		p.VisibleTimes = append(p.VisibleTimes, ev.String("slot_time"))
		p.mu.Unlock()
		return nil
	case "wake":
		return p.handleWake(ctx, ev)
	case "slot_drain":
		status, reason := "ok", ""
		if p.OnSlotDrain != nil {
			var err error
			status, reason, err = p.OnSlotDrain(ev, p)
			if err != nil {
				return err
			}
		}
		if _, err := p.Client.Complete(ctx, ev.String("slot_id"), status, reason); err != nil {
			var ae *APIError
			if errors.As(err, &ae) {
				p.recordError(err)
				return nil
			}
			return err
		}
		return nil
	case "slot_commit":
		if p.OnSlotCommit != nil {
			if err := p.OnSlotCommit(ev, p); err != nil {
				return err
			}
		}
		p.Client.ClearDrainMarkers()
		if _, err := p.Client.CommitAck(ctx, ev.String("slot_id"), "ok"); err != nil {
			var ae *APIError
			if errors.As(err, &ae) {
				p.recordError(err)
				return nil
			}
			return err
		}
		p.mu.Lock()
		p.Commits++
		p.mu.Unlock()
		return nil
	case "slot_abort":
		p.mu.Lock()
		p.Aborts = append(p.Aborts, ev)
		p.mu.Unlock()
		if p.OnSlotAbort != nil {
			return p.OnSlotAbort(ev, p)
		}
		return nil
	case "fatal":
		return fmt.Errorf("authority fatal event: %s", ev.String("code"))
	case "resync_required":
		return &APIError{HTTP: 409, Code: "ResyncRequired", Message: "authority requested resync"}
	default:
		return nil
	}
}

func (p *Participant) handleWake(ctx context.Context, ev Event) error {
	key := journalKey(ev)
	p.mu.Lock()
	ack, seen := p.Journal[key]
	p.mu.Unlock()
	slotID := ev.String("slot_id")
	wakeID := ev.String("wake_id")
	if seen {
		// Duplicate wake delivery after ack: return the stored ack body
		// without re-running the handler or side effects.
		p.mu.Lock()
		p.DuplicateWakeEvents++
		p.mu.Unlock()
		resp, err := p.Client.WakeAck(ctx, wakeID, slotID, ack)
		if err != nil {
			var ae *APIError
			if errors.As(err, &ae) {
				p.recordError(err)
				return nil
			}
			return err
		}
		p.mu.Lock()
		p.AckResponses["dup:"+key] = resp
		p.mu.Unlock()
		return nil
	}
	result := "ok"
	var cascaded []string
	if p.OnWake != nil {
		res, casc, err := p.OnWake(ev, p)
		if err != nil {
			return err
		}
		if res != "" {
			result = res
		}
		cascaded = casc
	}
	ack = WakeAckBody{Result: result, CascadedTimerIDs: cascaded}
	p.mu.Lock()
	p.WakeExecutions++
	p.Journal[key] = ack
	p.mu.Unlock()
	resp, err := p.Client.WakeAck(ctx, wakeID, slotID, ack)
	if err != nil {
		var ae *APIError
		if errors.As(err, &ae) {
			p.recordError(err)
			return nil
		}
		return err
	}
	p.Client.ForgiveTimer(ev.String("timer_id"))
	p.mu.Lock()
	p.AckResponses[key] = resp
	p.mu.Unlock()
	return nil
}

func (p *Participant) processSnapshot(ctx context.Context, snapshot map[string]interface{}) error {
	asRaw, ok := snapshot["active_slot"]
	if !ok || asRaw == nil {
		return nil
	}
	as, ok := asRaw.(map[string]interface{})
	if !ok {
		return nil
	}
	phase, _ := as["phase"].(string)
	if phase == "preparing" {
		rs, _ := as["ready_status"].(string)
		if rs == "" {
			slotTime, _ := as["slot_time"].(string)
			slotID, _ := as["slot_id"].(string)
			drainToken, _ := as["drain_token"].(string)
			status := "ready"
			if p.OnSlotBegin != nil {
				ev := Event{Type: "slot_begin", Payload: map[string]interface{}{
					"slot_id": slotID, "slot_time": slotTime, "drain_token": drainToken,
				}}
				st, err := p.OnSlotBegin(ev, p)
				if err != nil {
					return err
				}
				if st != "" {
					status = st
				}
			}
			var timers []map[string]interface{}
			if status != "incomplete" {
				timers = p.Client.PendingSnapshotAt(slotTime)
			}
			if _, err := p.Client.Ready(ctx, slotID, status, drainToken, timers); err != nil {
				p.recordError(err)
			}
		}
	}
	if owRaw, ok := as["outstanding_wake"]; ok && owRaw != nil {
		if ow, ok := owRaw.(map[string]interface{}); ok {
			ev := Event{Type: "wake", Payload: ow}
			if err := p.handleWake(ctx, ev); err != nil {
				return err
			}
		}
	}
	if phase == "draining" {
		cs, _ := as["complete_status"].(string)
		if cs == "" {
			slotID, _ := as["slot_id"].(string)
			status, reason := "ok", ""
			if p.OnSlotDrain != nil {
				ev := Event{Type: "slot_drain", Payload: map[string]interface{}{"slot_id": slotID}}
				var err error
				status, reason, err = p.OnSlotDrain(ev, p)
				if err != nil {
					return err
				}
			}
			if _, err := p.Client.Complete(ctx, slotID, status, reason); err != nil {
				p.recordError(err)
			}
		}
	}
	if phase == "committed" {
		ca, _ := as["commit_ack"].(bool)
		if !ca {
			slotID, _ := as["slot_id"].(string)
			p.Client.ClearDrainMarkers()
			if _, err := p.Client.CommitAck(ctx, slotID, "ok"); err != nil {
				p.recordError(err)
			}
		}
	}
	return nil
}

func isFatalAPIError(err error) bool {
	var ae *APIError
	if !errors.As(err, &ae) {
		return false
	}
	switch ae.Code {
	case "VirtualTimeUnauthorized", "VirtualTimeWorldMismatch", "VirtualTimeParticipantMismatch",
		"VirtualTimeEpochMismatch", "VirtualTimeIncarnationSuperseded", "VirtualTimeProtocolUnsupported",
		"LimitsIncompatible", "ParticipantRecoveryRequired", "IdempotencyExpired", "IdempotencyConflict":
		return true
	}
	return false
}

func isReconnectable(err error) bool {
	if err == nil {
		return true
	}
	if errors.Is(err, io.EOF) {
		return true
	}
	if isFatalAPIError(err) {
		return false
	}
	var ae *APIError
	if errors.As(err, &ae) {
		if ae.Code == "ResyncRequired" {
			return true
		}
		// Operation-level errors do not close the stream; fatal errors were
		// handled above.
		return false
	}
	var gap *ErrGap
	if errors.As(err, &gap) {
		return true
	}
	// Transport errors (including context cancellation are filtered by caller).
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	return true
}

// Run consumes the SSE stream, applying default or scripted protocol actions.
// It optionally reconnects with a new logical attach_id using expected_epoch
// and requested_incarnation.
func (p *Participant) Run(ctx context.Context, snapshot map[string]interface{}) error {
	if snapshot != nil {
		if err := p.processSnapshot(ctx, snapshot); err != nil {
			return err
		}
	}
	reconnects := 0
	maxReconnects := p.MaxReconnects
	if p.AutoReconnect && maxReconnects <= 0 {
		maxReconnects = 10
	}
	for {
		_, _, seq := p.Client.SessionState()
		err := p.Client.Stream(ctx, StreamOptions{Since: seq}, func(ev Event) error {
			return p.HandleEvent(ctx, ev)
		})
		if ctx.Err() != nil {
			return nil
		}
		if err == nil {
			err = io.EOF
		}
		if !p.AutoReconnect || reconnects >= maxReconnects || !isReconnectable(err) {
			return err
		}
		reconnects++
		if p.ReconnectBackoff > 0 {
			select {
			case <-time.After(p.ReconnectBackoff):
			case <-ctx.Done():
				return nil
			}
		}
		inc, epoch, _ := p.Client.SessionState()
		attachID := fmt.Sprintf("reconnect-%d-%d", time.Now().UnixNano(), reconnects)
		resp, aerr := p.Client.Attach(ctx, AttachOptions{
			AttachID:             attachID,
			ExpectedEpoch:        epoch,
			RequestedIncarnation: inc,
		})
		if aerr != nil {
			if isFatalAPIError(aerr) {
				return aerr
			}
			// Retryable attach failure: try again on next loop iteration if
			// budget remains.
			continue
		}
		if err := p.processSnapshot(ctx, resp); err != nil {
			return err
		}
	}
}

// IsFatalAPIError reports whether an API error class is fatal per protocol §5.
func IsFatalAPIError(err error) bool { return isFatalAPIError(err) }

// IsResyncError reports whether an error requires a fresh logical attach.
func IsResyncError(err error) bool {
	if errors.Is(err, io.EOF) {
		return true
	}
	var ae *APIError
	if errors.As(err, &ae) && ae.Code == "ResyncRequired" {
		return true
	}
	var gap *ErrGap
	if errors.As(err, &gap) {
		return true
	}
	return false
}

// IsDuplicateWakeEvent is a helper for tests asserting duplicate delivery.
func (p *Participant) IsDuplicateWakeEvent(ev Event) bool {
	if ev.Type != "wake" {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	_, seen := p.Journal[journalKey(ev)]
	return seen
}

var _ = strings.HasPrefix
