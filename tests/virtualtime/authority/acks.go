package authority

import (
	"encoding/json"
	"fmt"
)

type readyRequest struct {
	ProtocolVersion string          `json:"protocol_version"`
	WorldID         string          `json:"world_id"`
	Epoch           string          `json:"epoch,omitempty"`
	ParticipantID   string          `json:"participant_id"`
	Incarnation     string          `json:"incarnation"`
	SlotID          string          `json:"slot_id"`
	Status          string          `json:"status"`
	DrainToken      string          `json:"drain_token,omitempty"`
	PendingTimers   []TimerSnapshot `json:"pending_timers"`
}

type cancelAckRequest struct {
	ProtocolVersion string `json:"protocol_version"`
	WorldID         string `json:"world_id"`
	Epoch           string `json:"epoch,omitempty"`
	ParticipantID   string `json:"participant_id"`
	Incarnation     string `json:"incarnation"`
	SlotID          string `json:"slot_id"`
	Status          string `json:"status,omitempty"`
}

type completeRequest struct {
	ProtocolVersion string `json:"protocol_version"`
	WorldID         string `json:"world_id"`
	Epoch           string `json:"epoch,omitempty"`
	ParticipantID   string `json:"participant_id"`
	Incarnation     string `json:"incarnation"`
	SlotID          string `json:"slot_id"`
	Status          string `json:"status"`
	Reason          string `json:"reason,omitempty"`
}

type commitAckRequest struct {
	ProtocolVersion string `json:"protocol_version"`
	WorldID         string `json:"world_id"`
	Epoch           string `json:"epoch,omitempty"`
	ParticipantID   string `json:"participant_id"`
	Incarnation     string `json:"incarnation"`
	SlotID          string `json:"slot_id"`
	Status          string `json:"status,omitempty"`
}

type wakeAckRequest struct {
	ProtocolVersion  string          `json:"protocol_version"`
	WorldID          string          `json:"world_id"`
	Epoch            string          `json:"epoch,omitempty"`
	ParticipantID    string          `json:"participant_id"`
	Incarnation      string          `json:"incarnation"`
	SlotID           string          `json:"slot_id,omitempty"`
	WakeID           string          `json:"wake_id,omitempty"`
	LeaseToken       string          `json:"lease_token,omitempty"`
	Result           string          `json:"result"`
	CascadedTimerIDs []string        `json:"cascaded_timer_ids,omitempty"`
	Error            json.RawMessage `json:"error,omitempty"`
}

func (a *Authority) ackResponseLocked(p *participant, extra map[string]interface{}) map[string]interface{} {
	resp := a.identityLocked(p.ID)
	resp["incarnation"] = p.Incarnation
	resp["as_of_sequence"] = p.Sequence
	for k, v := range extra {
		resp[k] = v
	}
	return resp
}

func (a *Authority) markProtocolAbortLocked(s *slot, code, detail string) {
	if s == nil {
		return
	}
	if s.AbortCode == "" {
		s.AbortCode = code
		s.AbortDetail = detail
	}
	s.AbortRequested = true
	a.broadcastLocked()
}

func normalizeReadyStatus(st string) (string, bool) {
	switch st {
	case "ready", "ok":
		return "ok", true
	case "incomplete":
		return "incomplete", true
	default:
		return "", false
	}
}

func normalizeCompleteStatus(st string) (string, bool) {
	switch st {
	case "ok", "complete":
		return "ok", true
	case "incomplete":
		return "incomplete", true
	default:
		return "", false
	}
}

func (a *Authority) handleReady(binding Binding, slotID string, raw []byte) (map[string]interface{}, *Error) {
	var req readyRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, errBadRequest("InvalidRequest", "invalid ready JSON")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	p, verr := a.validatePostIdentityLocked(binding, req.ProtocolVersion, req.WorldID, req.ParticipantID, req.Epoch, req.Incarnation, true)
	if verr != nil {
		return nil, verr
	}
	s := a.activeSlot
	if s == nil || s.ID != slotID || req.SlotID != slotID || s.Phase != "preparing" || !s.Participants[p.ID] {
		return nil, slotFenced("ready is outside its slot_begin..activate/cancel/abort window")
	}
	canonical := string(canonicalRaw(raw))
	if rec, ok := s.Ready[p.ID]; ok {
		if rec.BodyCanonical != canonical {
			return nil, errConflict("AckConflict", "conflicting ready retry for slot "+slotID)
		}
		a.metrics.DuplicateAckReturned++
		return rec.Response, nil
	}
	status, ok := normalizeReadyStatus(req.Status)
	if !ok {
		a.markProtocolAbortLocked(s, "ProtocolViolation", "malformed ready status: "+req.Status)
		return nil, errBadRequest("ProtocolViolation", "invalid ready status "+req.Status)
	}
	if req.DrainToken != s.DrainToken {
		return nil, slotFenced("ready drain_token does not match slot_begin")
	}
	if status == "ok" {
		if berr := a.validateReadySnapshotLocked(s, p, req.PendingTimers); berr != nil {
			a.markProtocolAbortLocked(s, "InconsistentTimerSnapshot", berr.Message)
			return nil, berr
		}
	}
	resp := a.ackResponseLocked(p, map[string]interface{}{
		"slot_id": slotID,
		"status":  req.Status,
	})
	rec := &ackRecord{
		BodyCanonical: canonical,
		Status:        status,
		Response:      resp,
		AtSequence:    p.Sequence,
	}
	s.Ready[p.ID] = rec
	a.metrics.AcksAccepted++
	a.appendTraceLocked(TraceEntry{
		Type:        "slot.ready",
		Participant: p.ID,
		SlotID:      slotID,
		Detail:      "status=" + status,
	})
	a.broadcastLocked()
	return resp, nil
}

func (a *Authority) validateReadySnapshotLocked(s *slot, p *participant, got []TimerSnapshot) *Error {
	expected := a.sortedPendingSnapshotLocked(p, s.Time)
	if len(expected) != len(got) {
		return errConflict("InconsistentTimerSnapshot", fmt.Sprintf("ready snapshot has %d timers, authority expects %d", len(got), len(expected)))
	}
	byID := make(map[string]TimerSnapshot, len(got))
	for _, g := range got {
		if _, dup := byID[g.TimerID]; dup {
			return errConflict("InconsistentTimerSnapshot", "ready snapshot contains duplicate timer "+g.TimerID)
		}
		byID[g.TimerID] = g
	}
	for _, e := range expected {
		g, ok := byID[e.TimerID]
		if !ok {
			return errConflict("InconsistentTimerSnapshot", "ready snapshot missing timer "+e.TimerID)
		}
		gd, err := ParseTime(g.DueTime)
		if err != nil {
			return errConflict("InconsistentTimerSnapshot", "bad due_time in ready snapshot for "+e.TimerID)
		}
		ed, _ := ParseTime(e.DueTime)
		if !gd.Equal(ed) {
			return errConflict("InconsistentTimerSnapshot", "due_time mismatch for "+e.TimerID)
		}
		if g.OwnerID != "" && e.OwnerID != "" && g.OwnerID != e.OwnerID {
			return errConflict("InconsistentTimerSnapshot", "owner_id mismatch for "+e.TimerID)
		}
		if g.LeaseToken != "" && e.LeaseToken != "" && g.LeaseToken != e.LeaseToken {
			return errConflict("InconsistentTimerSnapshot", "lease_token mismatch for "+e.TimerID)
		}
	}
	return nil
}

func (a *Authority) handleCancelAck(binding Binding, slotID string, raw []byte) (map[string]interface{}, *Error) {
	var req cancelAckRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, errBadRequest("InvalidRequest", "invalid cancel-ack JSON")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	p, verr := a.validatePostIdentityLocked(binding, req.ProtocolVersion, req.WorldID, req.ParticipantID, req.Epoch, req.Incarnation, true)
	if verr != nil {
		return nil, verr
	}
	s := a.activeSlot
	if s == nil || s.ID != slotID || req.SlotID != slotID || s.Phase != "cancelled" || !s.Participants[p.ID] {
		return nil, slotFenced("cancel-ack is outside the slot_cancel..next slot_begin window")
	}
	canonical := string(canonicalRaw(raw))
	if rec, ok := s.CancelAck[p.ID]; ok {
		if rec.BodyCanonical != canonical {
			return nil, errConflict("AckConflict", "conflicting cancel-ack retry for slot "+slotID)
		}
		a.metrics.DuplicateAckReturned++
		return rec.Response, nil
	}
	status := req.Status
	if status == "" {
		status = "ok"
	}
	switch status {
	case "ok":
		status = "ok"
	case "incomplete":
		status = "incomplete"
	default:
		a.markProtocolAbortLocked(s, "ProtocolViolation", "malformed cancel-ack status: "+req.Status)
		return nil, errBadRequest("ProtocolViolation", "invalid cancel-ack status "+req.Status)
	}
	resp := a.ackResponseLocked(p, map[string]interface{}{
		"slot_id": slotID,
		"status":  status,
	})
	s.CancelAck[p.ID] = &ackRecord{
		BodyCanonical: canonical,
		Status:        status,
		Response:      resp,
		AtSequence:    p.Sequence,
	}
	a.metrics.AcksAccepted++
	a.appendTraceLocked(TraceEntry{Type: "slot.cancel_ack", Participant: p.ID, SlotID: slotID, Detail: "status=" + status})
	a.broadcastLocked()
	return resp, nil
}

func (a *Authority) handleComplete(binding Binding, slotID string, raw []byte) (map[string]interface{}, *Error) {
	var req completeRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, errBadRequest("InvalidRequest", "invalid complete JSON")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	p, verr := a.validatePostIdentityLocked(binding, req.ProtocolVersion, req.WorldID, req.ParticipantID, req.Epoch, req.Incarnation, true)
	if verr != nil {
		return nil, verr
	}
	s := a.activeSlot
	if s == nil || s.ID != slotID || req.SlotID != slotID || s.Phase != "draining" || !s.Participants[p.ID] {
		return nil, slotFenced("complete is outside the slot_drain..slot_commit/abort window")
	}
	canonical := string(canonicalRaw(raw))
	if rec, ok := s.Complete[p.ID]; ok {
		if rec.BodyCanonical != canonical {
			return nil, errConflict("AckConflict", "conflicting complete retry for slot "+slotID)
		}
		a.metrics.DuplicateAckReturned++
		return rec.Response, nil
	}
	status, ok := normalizeCompleteStatus(req.Status)
	if !ok {
		a.markProtocolAbortLocked(s, "ProtocolViolation", "malformed complete status: "+req.Status)
		return nil, errBadRequest("ProtocolViolation", "invalid complete status "+req.Status)
	}
	resp := a.ackResponseLocked(p, map[string]interface{}{
		"slot_id": slotID,
		"status":  req.Status,
	})
	s.Complete[p.ID] = &ackRecord{
		BodyCanonical: canonical,
		Status:        status,
		Response:      resp,
		AtSequence:    p.Sequence,
	}
	a.metrics.AcksAccepted++
	a.appendTraceLocked(TraceEntry{Type: "slot.complete", Participant: p.ID, SlotID: slotID, Detail: "status=" + status + " reason=" + req.Reason})
	a.broadcastLocked()
	return resp, nil
}

func (a *Authority) handleCommitAck(binding Binding, slotID string, raw []byte) (map[string]interface{}, *Error) {
	var req commitAckRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, errBadRequest("InvalidRequest", "invalid commit-ack JSON")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	p, verr := a.validatePostIdentityLocked(binding, req.ProtocolVersion, req.WorldID, req.ParticipantID, req.Epoch, req.Incarnation, true)
	if verr != nil {
		return nil, verr
	}
	var s *slot
	if a.activeSlot != nil {
		if a.activeSlot.ID == slotID && a.activeSlot.Phase == "committed" {
			s = a.activeSlot
		}
	} else if a.lastCommitted != nil && a.lastCommitted.ID == slotID && a.lastCommitted.Phase == "committed" {
		s = a.lastCommitted
	}
	if s == nil || req.SlotID != slotID || !s.Participants[p.ID] {
		return nil, slotFenced("commit-ack is outside the post-commit window or fenced by a newer slot")
	}
	canonical := string(canonicalRaw(raw))
	if rec, ok := s.CommitAck[p.ID]; ok {
		if rec.BodyCanonical != canonical {
			return nil, errConflict("AckConflict", "conflicting commit-ack retry for slot "+slotID)
		}
		a.metrics.DuplicateAckReturned++
		return rec.Response, nil
	}
	status := req.Status
	if status == "" {
		status = "ok"
	}
	switch status {
	case "ok", "incomplete":
	default:
		a.markProtocolAbortLocked(s, "ProtocolViolation", "malformed commit-ack status: "+req.Status)
		return nil, errBadRequest("ProtocolViolation", "invalid commit-ack status "+req.Status)
	}
	resp := a.ackResponseLocked(p, map[string]interface{}{
		"slot_id": slotID,
		"status":  status,
	})
	s.CommitAck[p.ID] = &ackRecord{
		BodyCanonical: canonical,
		Status:        status,
		Response:      resp,
		AtSequence:    p.Sequence,
	}
	a.metrics.AcksAccepted++
	a.appendTraceLocked(TraceEntry{Type: "slot.commit_ack", Participant: p.ID, SlotID: slotID, Detail: "status=" + status})
	a.broadcastLocked()
	return resp, nil
}

func (a *Authority) handleWakeAck(binding Binding, wakeID string, raw []byte) (map[string]interface{}, *Error) {
	var req wakeAckRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, errBadRequest("InvalidRequest", "invalid wake ack JSON")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	p, verr := a.validatePostIdentityLocked(binding, req.ProtocolVersion, req.WorldID, req.ParticipantID, req.Epoch, req.Incarnation, true)
	if verr != nil {
		return nil, verr
	}
	s := a.activeSlot
	if s == nil || (s.Phase != "active" && s.Phase != "draining" && s.Phase != "committed" && s.Phase != "preparing") {
		return nil, slotFenced("wake ack is outside the dispatched..slot_abort/commit window")
	}
	if s.Phase == "committed" || s.Phase == "aborted" {
		return nil, slotFenced("wake ack received after slot commit/abort")
	}
	w := s.Wakes[wakeID]
	if w == nil {
		return nil, slotFenced("unknown wake or wake ack outside its slot")
	}
	if req.SlotID != "" && req.SlotID != w.SlotID {
		a.markProtocolAbortLocked(s, "ProtocolViolation", "wake ack slot_id does not match wake slot")
		return nil, errBadRequest("ProtocolViolation", "slot_id does not match wake")
	}
	if w.ParticipantID != p.ID || w.Incarnation != p.Incarnation {
		return nil, slotFenced("wake ack participant/incarnation does not match wake")
	}
	if !w.Dispatched {
		return nil, slotFenced("wake not dispatched")
	}
	canonical := string(canonicalRaw(raw))
	if w.Acked {
		if w.AckCanonical != canonical {
			return nil, errConflict("AckConflict", "conflicting wake ack retry for wake "+wakeID)
		}
		w.DuplicateAcked = true
		a.metrics.DuplicateAckReturned++
		a.appendTraceLocked(TraceEntry{
			Type:        "wake.duplicate_ack",
			Participant: p.ID,
			SlotID:      s.ID,
			WakeID:      wakeID,
			TimerID:     w.TimerID,
			BatchIndex:  w.BatchIndex,
			OrderKey:    append([]string(nil), w.OrderKey...),
		})
		a.broadcastLocked()
		return w.AckResponse, nil
	}
	switch req.Result {
	case "ok", "failed", "retry", "incomplete":
	default:
		a.markProtocolAbortLocked(s, "ProtocolViolation", "malformed wake ack result: "+req.Result)
		return nil, errBadRequest("ProtocolViolation", "invalid wake ack result "+req.Result)
	}
	// Validate cascaded timer registrations.
	for _, tid := range req.CascadedTimerIDs {
		ct := a.findTimerLocked(p.ID, p.Incarnation, tid)
		if ct == nil || ct.State != "pending" || ct.RegisteredByWakeID != wakeID {
			a.markProtocolAbortLocked(s, "ProtocolViolation", "ack references cascaded timer not registered by wake: "+tid)
			return nil, errConflict("ProtocolViolation", "cascaded timer not registered by this wake: "+tid)
		}
	}
	if req.Result == "retry" && len(req.CascadedTimerIDs) == 0 {
		a.markProtocolAbortLocked(s, "ProtocolViolation", "retry ack requires at least one cascaded retry timer")
		return nil, errBadRequest("ProtocolViolation", "retry ack requires at least one new retry timer")
	}
	resp := a.ackResponseLocked(p, map[string]interface{}{
		"slot_id":  w.SlotID,
		"wake_id":  wakeID,
		"timer_id": w.TimerID,
		"result":   req.Result,
	})
	w.Acked = true
	w.AckResult = req.Result
	w.AckCanonical = canonical
	w.AckResponse = resp
	a.metrics.AcksAccepted++
	a.appendTraceLocked(TraceEntry{
		Type:        "wake.ack",
		Participant: p.ID,
		SlotID:      s.ID,
		WakeID:      wakeID,
		TimerID:     w.TimerID,
		BatchIndex:  w.BatchIndex,
		OrderKey:    append([]string(nil), w.OrderKey...),
		Detail:      "result=" + req.Result,
	})
	a.broadcastLocked()
	return resp, nil
}
