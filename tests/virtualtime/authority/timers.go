package authority

import (
	"encoding/json"
	"fmt"
	"time"
)

type timerRegisterRequest struct {
	ProtocolVersion string          `json:"protocol_version"`
	WorldID         string          `json:"world_id"`
	Epoch           string          `json:"epoch,omitempty"`
	ParticipantID   string          `json:"participant_id"`
	Incarnation     string          `json:"incarnation,omitempty"`
	TimerID         string          `json:"timer_id"`
	IdempotencyKey  string          `json:"idempotency_key,omitempty"`
	OwnerID         string          `json:"owner_id"`
	DueTime         string          `json:"due_time"`
	Kind            string          `json:"kind,omitempty"`
	Payload         json.RawMessage `json:"payload,omitempty"`
	WakeToken       string          `json:"wake_token,omitempty"`
	DrainToken      string          `json:"drain_token,omitempty"`
}

type timerCancelRequest struct {
	ProtocolVersion string `json:"protocol_version"`
	WorldID         string `json:"world_id"`
	Epoch           string `json:"epoch,omitempty"`
	ParticipantID   string `json:"participant_id"`
	Incarnation     string `json:"incarnation,omitempty"`
	WakeToken       string `json:"wake_token,omitempty"`
	DrainToken      string `json:"drain_token,omitempty"`
}

func (a *Authority) validatePostIdentityLocked(binding Binding, protocol, world, pid, epoch, inc string, requireInc bool) (*participant, *Error) {
	if binding.WorldID != a.worldID || world != a.worldID {
		return nil, errConflict("VirtualTimeWorldMismatch", "token/world/body world do not match authority world")
	}
	if pid == "" || binding.ParticipantID != pid {
		return nil, errForbidden("VirtualTimeParticipantMismatch", "authenticated participant does not match participant_id")
	}
	if protocol != ProtocolVersion {
		return nil, errConflict("VirtualTimeProtocolUnsupported", "unsupported protocol_version "+protocol)
	}
	if epoch == "" || epoch != a.epoch {
		return nil, errConflict("VirtualTimeEpochMismatch", "epoch is missing or does not match authority epoch")
	}
	p := a.participants[pid]
	if p == nil || !p.Active || p.Incarnation == "" {
		if p != nil && inc != "" && (p.Superseded[inc] || p.ReleasedInc[inc]) {
			return nil, a.supersededErrLocked(p)
		}
		return nil, errConflict("ParticipantRecoveryRequired", "participant has no active incarnation; attach first")
	}
	if inc != "" && inc != p.Incarnation {
		if p.Superseded[inc] || p.ReleasedInc[inc] {
			return nil, a.supersededErrLocked(p)
		}
		return nil, errConflict("ParticipantRecoveryRequired", "incarnation does not match active incarnation")
	}
	if requireInc && inc == "" {
		return nil, errBadRequest("InvalidRequest", "incarnation is required")
	}
	return p, nil
}

func (a *Authority) supersededErrLocked(p *participant) *Error {
	e := errConflict("VirtualTimeIncarnationSuperseded", "incarnation was superseded")
	if p != nil {
		e.CurrentIncarnation = p.Incarnation
	}
	return e
}

func (a *Authority) handleTimerRegister(binding Binding, req timerRegisterRequest) (map[string]interface{}, *Error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	p, verr := a.validatePostIdentityLocked(binding, req.ProtocolVersion, req.WorldID, req.ParticipantID, req.Epoch, req.Incarnation, false)
	if verr != nil {
		return nil, verr
	}
	if req.TimerID == "" || req.OwnerID == "" || req.DueTime == "" {
		return nil, errBadRequest("InvalidRequest", "timer_id, owner_id, and due_time are required")
	}
	due, err := ParseTime(req.DueTime)
	if err != nil {
		return nil, errBadRequest("InvalidRequest", "invalid due_time: "+err.Error())
	}
	idemKey := req.IdempotencyKey
	if idemKey == "" {
		idemKey = req.TimerID
	}

	// Context and token validation.
	s := a.activeSlot
	ctx := "idle"
	var wakeID string
	if s != nil && !s.Done {
		switch s.Phase {
		case "preparing":
			if _, ready := s.Ready[p.ID]; ready {
				return nil, slotFenced("timer registration is fenced after ready")
			}
			if !s.Participants[p.ID] {
				return nil, slotFenced("participant is not part of the active preparation")
			}
			if req.DrainToken == "" || req.DrainToken != s.DrainToken {
				return nil, slotFenced("drain_token is required during slot_begin drain phase")
			}
			if due.Before(s.Time) {
				a.metrics.TimersRejected++
				s.CancelRequested = true
				s.CancelReason = "LateTimerBeforeSlot"
				a.appendTraceLocked(TraceEntry{
					Type:        "timer.rejected_before_slot",
					Participant: p.ID,
					SlotID:      s.ID,
					TimerID:     req.TimerID,
					Detail:      "due=" + FormatTime(due) + " slot=" + FormatTime(s.Time),
				})
				a.broadcastLocked()
				return nil, errUnprocessable("TimerBeforeSlot", "timer due before slot_time during drain phase: "+FormatTime(due))
			}
			ctx = "drain"
		case "active":
			w := s.CurrentWake
			if w == nil || w.Acked || req.WakeToken == "" || req.WakeToken != w.WakeToken ||
				w.ParticipantID != p.ID || w.Incarnation != p.Incarnation {
				return nil, slotFenced("timer registration during an active slot requires a current wake_token")
			}
			if due.Before(s.Time) {
				a.metrics.TimersRejected++
				return nil, errUnprocessable("TimerInPast", "timer due before active slot_time: "+FormatTime(due))
			}
			ctx = "wake"
			wakeID = w.WakeID
		default:
			return nil, slotFenced("timer registration is fenced during " + s.Phase)
		}
	} else {
		if due.Before(a.committed) {
			a.metrics.TimersRejected++
			return nil, errUnprocessable("TimerInPast", "timer due before committed_time: "+FormatTime(due))
		}
	}

	// Idempotency and duplicate identity checks.
	idemFullKey := p.ID + "\x00" + p.Incarnation + "\x00" + idemKey
	content := string(canonicalJSON(map[string]interface{}{
		"timer_id": req.TimerID,
		"owner_id": req.OwnerID,
		"due_time": FormatTime(due),
		"kind":     req.Kind,
		"payload":  canonicalRaw(req.Payload),
	}))
	if p.ExpiredIdem[idemKey] {
		return nil, errGone("IdempotencyExpired", "idempotency_key expired: "+idemKey)
	}
	if rec, ok := a.idemRecords[idemFullKey]; ok {
		if rec.ContentHash != content {
			return nil, errConflict("IdempotencyConflict", "idempotency_key reused with different timer content")
		}
		if t := a.findTimerLocked(p.ID, p.Incarnation, rec.TimerID); t != nil {
			a.appendTraceLocked(TraceEntry{Type: "timer.idempotent_replay", Participant: p.ID, TimerID: req.TimerID})
			resp := a.timerResponseLocked(p, t)
			return resp, nil
		}
		return nil, errGone("IdempotencyExpired", "idempotency_key references evicted timer")
	}
	if existing := a.findTimerLocked(p.ID, p.Incarnation, req.TimerID); existing != nil {
		if existing.State == "pending" || existing.State == "dispatched" {
			return nil, errConflict("TimerConflict", "timer_id is already active with different registration")
		}
	}
	if a.pendingCountForLocked(p.ID, p.Incarnation) >= a.limits.MaxPendingTimers {
		a.metrics.TimersRejected++
		return nil, errTooMany("TooManyTimers", fmt.Sprintf("max_pending_timers=%d reached", a.limits.MaxPendingTimers))
	}

	// Validate wake_token cascade due time against wake context (already done).
	a.timerSeq++
	t := &timer{
		TimerID:             req.TimerID,
		IdempotencyKey:      idemKey,
		OwnerID:             req.OwnerID,
		Kind:                req.Kind,
		Payload:             append(json.RawMessage(nil), req.Payload...),
		DueTime:             due,
		State:               "pending",
		LeaseToken:          a.nextLeaseLocked(),
		ParticipantID:       p.ID,
		Incarnation:         p.Incarnation,
		RegistrationContext: ctx,
		RegisteredByWakeID:  wakeID,
		Sequence:            uint64(a.timerSeq),
	}
	if s != nil && !s.Done && (ctx == "drain" || ctx == "wake") {
		t.RegisteredInSlotID = s.ID
	}
	a.timers[a.timerKey(p.ID, p.Incarnation, t.TimerID)] = t
	a.idemSeq++
	a.idemRecords[idemFullKey] = &idemRecord{
		Key:         idemKey,
		ContentHash: content,
		TimerID:     t.TimerID,
		Order:       a.idemSeq,
		LeaseToken:  t.LeaseToken,
		Incarnation: p.Incarnation,
		Participant: p.ID,
	}
	a.enforceIdempotencyRetentionLocked()
	a.metrics.TimersRegistered++
	a.appendTraceLocked(TraceEntry{
		Type:        "timer.register",
		Participant: p.ID,
		SlotID:      t.RegisteredInSlotID,
		WakeID:      wakeID,
		TimerID:     t.TimerID,
		Detail:      fmt.Sprintf("owner=%s due=%s ctx=%s", t.OwnerID, FormatTime(due), ctx),
	})
	return a.timerResponseLocked(p, t), nil
}

func (a *Authority) enforceIdempotencyRetentionLocked() {
	max := a.limits.IdempotencyRetentionSize
	if max <= 0 || len(a.idemRecords) <= max {
		return
	}
	for len(a.idemRecords) > max {
		var oldestKey string
		var oldestOrder int64
		first := true
		for k, r := range a.idemRecords {
			if first || r.Order < oldestOrder {
				oldestKey = k
				oldestOrder = r.Order
				first = false
			}
		}
		if oldestKey == "" {
			break
		}
		r := a.idemRecords[oldestKey]
		if p := a.participants[r.Participant]; p != nil {
			p.ExpiredIdem[r.Key] = true
		}
		delete(a.idemRecords, oldestKey)
	}
}

func (a *Authority) timerResponseLocked(p *participant, t *timer) map[string]interface{} {
	v := t.view()
	resp := a.identityLocked(p.ID)
	resp["incarnation"] = p.Incarnation
	resp["timer"] = v
	resp["timer_id"] = v.TimerID
	resp["idempotency_key"] = v.IdempotencyKey
	resp["owner_id"] = v.OwnerID
	resp["due_time"] = v.DueTime
	resp["kind"] = v.Kind
	resp["payload"] = v.Payload
	resp["state"] = v.State
	resp["lease_token"] = v.LeaseToken
	resp["as_of_sequence"] = p.Sequence
	return resp
}

func (a *Authority) handleTimerCancel(binding Binding, timerID string, req timerCancelRequest) (map[string]interface{}, *Error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	p, verr := a.validatePostIdentityLocked(binding, req.ProtocolVersion, req.WorldID, req.ParticipantID, req.Epoch, req.Incarnation, false)
	if verr != nil {
		return nil, verr
	}
	t := a.findTimerLocked(p.ID, p.Incarnation, timerID)
	if t == nil {
		resp := a.identityLocked(p.ID)
		resp["incarnation"] = p.Incarnation
		resp["timer_id"] = timerID
		resp["state"] = "canceled"
		resp["as_of_sequence"] = p.Sequence
		return resp, nil
	}
	if t.State != "pending" {
		resp := a.identityLocked(p.ID)
		resp["incarnation"] = p.Incarnation
		resp["timer_id"] = timerID
		resp["state"] = t.State
		resp["lease_token"] = t.LeaseToken
		resp["as_of_sequence"] = p.Sequence
		return resp, nil
	}
	// Fence rules.
	s := a.activeSlot
	if s != nil && !s.Done {
		if !t.DueTime.After(s.Time) {
			return nil, errConflict("TimerLocked", "timer is due at or before the active/begin slot fence and cannot be canceled")
		}
		switch s.Phase {
		case "preparing":
			if req.DrainToken == "" || req.DrainToken != s.DrainToken {
				return nil, slotFenced("future timer cancel during drain requires drain_token")
			}
		case "active":
			w := s.CurrentWake
			if w == nil || req.WakeToken == "" || req.WakeToken != w.WakeToken || w.ParticipantID != p.ID {
				return nil, slotFenced("future timer cancel during active slot requires current wake_token")
			}
		default:
			return nil, slotFenced("timer cancel fenced during " + s.Phase)
		}
	}
	t.State = "canceled"
	a.metrics.TimersCanceled++
	a.appendTraceLocked(TraceEntry{
		Type:        "timer.cancel",
		Participant: p.ID,
		TimerID:     timerID,
	})
	resp := a.identityLocked(p.ID)
	resp["incarnation"] = p.Incarnation
	resp["timer_id"] = timerID
	resp["state"] = "canceled"
	resp["lease_token"] = t.LeaseToken
	resp["as_of_sequence"] = p.Sequence
	return resp, nil
}

// parseDurationOrTarget is retained for control API helpers.
func parseTimeArg(s string) (time.Time, error) {
	return ParseTime(s)
}
