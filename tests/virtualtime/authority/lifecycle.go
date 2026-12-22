package authority

type resetRequest struct {
	ProtocolVersion     string `json:"protocol_version"`
	WorldID             string `json:"world_id"`
	Epoch               string `json:"epoch,omitempty"`
	ParticipantID       string `json:"participant_id"`
	ExpectedEpoch       string `json:"expected_epoch,omitempty"`
	ExpectedIncarnation string `json:"expected_incarnation,omitempty"`
	ResetID             string `json:"reset_id"`
}

func (a *Authority) handleReset(binding Binding, pathParticipant string, req resetRequest) (map[string]interface{}, *Error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if binding.WorldID != a.worldID || req.WorldID != a.worldID {
		return nil, errConflict("VirtualTimeWorldMismatch", "token/world/body world do not match authority world")
	}
	if pathParticipant == "" || binding.ParticipantID != pathParticipant || req.ParticipantID != pathParticipant {
		return nil, errForbidden("VirtualTimeParticipantMismatch", "authenticated participant does not match reset participant")
	}
	if req.ProtocolVersion != ProtocolVersion {
		return nil, errConflict("VirtualTimeProtocolUnsupported", "unsupported protocol_version "+req.ProtocolVersion)
	}
	if req.ResetID == "" {
		return nil, errBadRequest("InvalidRequest", "reset_id is required")
	}
	if req.Epoch != "" && req.Epoch != a.epoch {
		return nil, errConflict("VirtualTimeEpochMismatch", "epoch does not match authority epoch")
	}
	if req.ExpectedEpoch != "" && req.ExpectedEpoch != a.epoch {
		return nil, errConflict("VirtualTimeEpochMismatch", "expected_epoch does not match authority epoch")
	}
	if a.incomplete {
		code := a.abortCode
		if code == "" {
			code = "QuiescenceIncomplete"
		}
		return nil, &Error{HTTP: 503, Code: "VirtualTimeIncomplete", Message: "world incomplete after abort (" + code + ")"}
	}
	if a.activeSlot != nil && !a.activeSlot.Done {
		return nil, errRetryable("VirtualTimeUnavailable", "reset is unavailable while a slot is active")
	}
	p := a.participants[pathParticipant]
	if p == nil || !p.Active || p.Incarnation == "" {
		if p != nil && req.ExpectedIncarnation != "" && (p.Superseded[req.ExpectedIncarnation] || p.ReleasedInc[req.ExpectedIncarnation]) {
			return nil, a.supersededErrLocked(p)
		}
		return nil, errConflict("ParticipantRecoveryRequired", "participant has no active incarnation to reset")
	}
	reqHash := string(canonicalJSON(req))
	if rec, ok := p.Resets[req.ResetID]; ok {
		if rec.RequestHash != reqHash {
			return nil, errConflict("IdempotencyConflict", "reset_id reused with different request")
		}
		if p.Superseded[rec.Incarnation] || p.ReleasedInc[rec.Incarnation] || !p.Active || p.Incarnation != rec.Incarnation {
			return nil, a.supersededErrLocked(p)
		}
		resp := a.identityLocked(p.ID)
		resp["incarnation"] = rec.Incarnation
		resp["committed_time"] = FormatTime(rec.Committed)
		resp["visible_time"] = FormatTime(rec.Committed)
		resp["snapshot_sequence"] = uint64(0)
		resp["as_of_sequence"] = uint64(0)
		resp["pending_timers"] = []TimerView{}
		resp["active_slot"] = nil
		resp["effective_limits"] = a.limits
		return resp, nil
	}
	if req.ExpectedIncarnation != "" && req.ExpectedIncarnation != p.Incarnation {
		if p.Superseded[req.ExpectedIncarnation] || p.ReleasedInc[req.ExpectedIncarnation] {
			return nil, a.supersededErrLocked(p)
		}
		return nil, errConflict("ParticipantRecoveryRequired", "expected_incarnation does not match active incarnation")
	}

	oldInc := p.Incarnation
	newInc := a.nextIncarnationLocked()
	if oldInc != "" {
		p.Superseded[oldInc] = true
	}
	for _, t := range a.timers {
		if t.ParticipantID == p.ID && t.Incarnation == oldInc && (t.State == "pending" || t.State == "dispatched") {
			t.State = "canceled"
		}
	}
	for k, rec := range a.idemRecords {
		if rec.Participant == p.ID && rec.Incarnation == oldInc {
			delete(a.idemRecords, k)
		}
	}
	for aid, rec := range p.AttachIDs {
		if rec.Incarnation == oldInc {
			p.ExpiredAttachIDs[aid] = true
			delete(p.AttachIDs, aid)
		}
	}
	p.Incarnation = newInc
	p.Active = true
	p.Sequence = 0
	p.Events = nil
	p.ExpiredIdem = make(map[string]bool)
	p.CloseStream = true
	p.StreamConnID++
	p.StreamOpen = false
	p.Resets[req.ResetID] = &resetRecord{
		RequestHash: reqHash,
		Incarnation: newInc,
		Epoch:       a.epoch,
		Committed:   a.committed,
	}
	a.metrics.Resets++
	a.appendTraceLocked(TraceEntry{
		Type:        "participant.reset",
		Participant: p.ID,
		Detail:      "old=" + oldInc + " new=" + newInc,
	})
	a.notifyParticipantLocked(p)
	a.broadcastLocked()
	resp := a.identityLocked(p.ID)
	resp["incarnation"] = newInc
	resp["committed_time"] = FormatTime(a.committed)
	resp["visible_time"] = FormatTime(a.visible)
	resp["snapshot_sequence"] = uint64(0)
	resp["as_of_sequence"] = uint64(0)
	resp["pending_timers"] = []TimerView{}
	resp["active_slot"] = nil
	resp["effective_limits"] = a.limits
	return resp, nil
}
