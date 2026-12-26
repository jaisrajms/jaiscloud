package authority

import (
	"fmt"
	"sort"
	"time"
)

type clientLimits struct {
	MaxCatchUpEvents       *int `json:"max_catch_up_events"`
	MaxSameInstantCascades *int `json:"max_same_instant_cascades"`
	MaxPendingTimers       *int `json:"max_pending_timers"`
	MaxTraceEvents         *int `json:"max_trace_events"`
}

type attachRequest struct {
	ProtocolVersion      string        `json:"protocol_version"`
	WorldID              string        `json:"world_id"`
	ParticipantID        string        `json:"participant_id"`
	AttachID             string        `json:"attach_id"`
	ExpectedEpoch        string        `json:"expected_epoch,omitempty"`
	RequestedIncarnation string        `json:"requested_incarnation,omitempty"`
	ClientLimits         *clientLimits `json:"client_limits,omitempty"`
}

func (a *Authority) identityLocked(participantID string) map[string]interface{} {
	return map[string]interface{}{
		"protocol_version": ProtocolVersion,
		"world_id":         a.worldID,
		"participant_id":   participantID,
		"epoch":            a.epoch,
	}
}

func (a *Authority) mergeIdentityLocked(dst map[string]interface{}, participantID string) map[string]interface{} {
	for k, v := range a.identityLocked(participantID) {
		dst[k] = v
	}
	return dst
}

func (a *Authority) pendingTimerViewsLocked(p *participant) []TimerView {
	out := []TimerView{}
	if p == nil || p.Incarnation == "" {
		return out
	}
	for _, t := range a.pendingTimersLocked(p.ID, p.Incarnation) {
		out = append(out, t.view())
	}
	return out
}

func (a *Authority) activeWakeForLocked(s *slot, p *participant) map[string]interface{} {
	if s == nil || s.CurrentWake == nil || !s.CurrentWake.Dispatched {
		return nil
	}
	w := s.CurrentWake
	if w.ParticipantID != p.ID || w.Incarnation != p.Incarnation {
		return nil
	}
	if w.Acked {
		return nil
	}
	return map[string]interface{}{
		"wake_id":       w.WakeID,
		"slot_id":       w.SlotID,
		"lease_token":   w.LeaseToken,
		"timer_id":      w.TimerID,
		"batch_index":   w.BatchIndex,
		"due_time":      FormatTime(w.DueTime),
		"slot_time":     FormatTime(w.SlotTime),
		"order_key":     append([]string(nil), w.OrderKey...),
		"execution_key": a.executionKeyLocked(w),
	}
}

func (a *Authority) executionKeyLocked(w *wake) string {
	return fmt.Sprintf("%s/%s/%s/%s/%s/%s/%s", a.worldID, a.epoch, w.ParticipantID, w.Incarnation, w.SlotID, w.TimerID, w.LeaseToken)
}

func (a *Authority) activeSlotSnapshotLocked(s *slot, p *participant) map[string]interface{} {
	if s == nil || s.Done {
		return nil
	}
	readyStatus := ""
	if r := s.Ready[p.ID]; r != nil {
		readyStatus = r.Status
	}
	completeStatus := ""
	if r := s.Complete[p.ID]; r != nil {
		completeStatus = r.Status
	}
	commitAck := false
	if r := s.CommitAck[p.ID]; r != nil {
		commitAck = r.Status != "incomplete"
	}
	if s.AttachCommitted != nil && s.AttachCommitted[p.ID] {
		commitAck = true
	}
	snap := map[string]interface{}{
		"slot_id":         s.ID,
		"phase":           s.Phase,
		"slot_time":       FormatTime(s.Time),
		"target_time":     FormatTime(s.Target),
		"ready_status":    readyStatus,
		"complete_status": completeStatus,
		"commit_ack":      commitAck,
		"commit_acked":    commitAck,
		"activated":       s.Activated,
		"committed":       s.Phase == "committed",
		"batch_index":     s.BatchIndex,
	}
	if s.Phase == "preparing" {
		snap["drain_token"] = s.DrainToken
	}
	if w := a.activeWakeForLocked(s, p); w != nil {
		snap["outstanding_wake"] = w
	}
	return snap
}

func (a *Authority) snapshotResponseLocked(p *participant, inc uint64) map[string]interface{} {
	resp := a.identityLocked(p.ID)
	resp["incarnation"] = p.Incarnation
	resp["committed_time"] = FormatTime(a.committed)
	resp["visible_time"] = FormatTime(a.visible)
	resp["snapshot_sequence"] = p.Sequence
	resp["effective_limits"] = a.limits
	resp["pending_timers"] = a.pendingTimerViewsLocked(p)
	resp["active_slot"] = a.activeSlotSnapshotLocked(a.activeSlot, p)
	_ = inc
	return resp
}

func (a *Authority) checkClientLimitsLocked(cl *clientLimits) *Error {
	if cl == nil {
		return nil
	}
	check := func(name string, client *int, effective int) *Error {
		if client != nil && *client < effective {
			return errConflict("LimitsIncompatible", fmt.Sprintf("client limit %s=%d is below effective limit %d", name, *client, effective))
		}
		return nil
	}
	if err := check("max_catch_up_events", cl.MaxCatchUpEvents, a.limits.MaxCatchUpEvents); err != nil {
		return err
	}
	if err := check("max_same_instant_cascades", cl.MaxSameInstantCascades, a.limits.MaxSameInstantCascades); err != nil {
		return err
	}
	if err := check("max_pending_timers", cl.MaxPendingTimers, a.limits.MaxPendingTimers); err != nil {
		return err
	}
	if err := check("max_trace_events", cl.MaxTraceEvents, a.limits.MaxTraceEvents); err != nil {
		return err
	}
	return nil
}

func (a *Authority) logAttach(binding Binding, req attachRequest) {
	a.appendTraceLocked(TraceEntry{
		Type:        "attach",
		Participant: req.ParticipantID,
		Detail:      "attach_id=" + req.AttachID,
	})
	_ = binding
}

func (a *Authority) handleAttach(binding Binding, req attachRequest) (map[string]interface{}, *Error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	// Validation order: auth binding, protocol, world, epoch.
	if binding.WorldID != a.worldID || req.WorldID != a.worldID {
		return nil, errConflict("VirtualTimeWorldMismatch", "token/world/body world do not match authority world")
	}
	if req.ParticipantID == "" || binding.ParticipantID != req.ParticipantID {
		return nil, errForbidden("VirtualTimeParticipantMismatch", "authenticated participant does not match participant_id")
	}
	if req.ProtocolVersion != ProtocolVersion {
		return nil, errConflict("VirtualTimeProtocolUnsupported", "unsupported protocol_version "+req.ProtocolVersion)
	}
	if req.AttachID == "" {
		return nil, errBadRequest("InvalidRequest", "attach_id is required")
	}
	if req.ExpectedEpoch != "" && req.ExpectedEpoch != a.epoch {
		return nil, errConflict("VirtualTimeEpochMismatch", "expected_epoch does not match authority epoch")
	}

	p := a.participantLocked(req.ParticipantID)
	if time.Now().Before(p.SuppressUntil) {
		return nil, errRetryable("VirtualTimeUnavailable", "participant reconnect suppressed by test injection")
	}
	reqHash := string(canonicalJSON(req))

	if rec, ok := p.AttachIDs[req.AttachID]; ok {
		if rec.Expired {
			return nil, errGone("IdempotencyExpired", "attach_id expired")
		}
		if rec.RequestHash != reqHash {
			return nil, errConflict("IdempotencyConflict", "attach_id reused with different request")
		}
		if rec.Epoch != a.epoch || p.Superseded[rec.Incarnation] || !p.Active || p.Incarnation != rec.Incarnation {
			if p.Superseded[rec.Incarnation] {
				return a.incarnationSupersededLocked(p)
			}
			return nil, errGone("IdempotencyExpired", "attach_id admission cannot be proven in current epoch")
		}
		a.metrics.Attaches++
		a.logAttach(binding, req)
		return a.snapshotResponseLocked(p, p.Sequence), nil
	}
	if p.ExpiredAttachIDs[req.AttachID] {
		return nil, errGone("IdempotencyExpired", "attach_id expired")
	}

	requested := req.RequestedIncarnation
	resume := false
	if requested != "" {
		if p.Active && requested == p.Incarnation {
			resume = true
		} else if p.Superseded[requested] {
			return a.incarnationSupersededLocked(p)
		} else if p.ReleasedInc[requested] {
			return a.incarnationSupersededLocked(p)
		} else if a.hasObligationsLocked(p) {
			return nil, errConflict("ParticipantRecoveryRequired", "requested incarnation is unknown and participant has orphaned obligations")
		}
	} else {
		if a.hasObligationsLocked(p) {
			return nil, errConflict("ParticipantRecoveryRequired", "participant has orphaned obligations and no requested incarnation")
		}
	}
	if err := a.checkClientLimitsLocked(req.ClientLimits); err != nil {
		return nil, err
	}

	if !resume {
		old := p.Incarnation
		if p.Active && old != "" {
			p.Superseded[old] = true
		}
		p.Incarnation = a.nextIncarnationLocked()
		p.Active = true
		// New incarnation gets a fresh stream sequence domain.
		if old != p.Incarnation {
			p.Sequence = 0
			p.Events = nil
			p.CloseStream = true
			p.StreamConnID++
			a.notifyParticipantLocked(p)
		}
	}
	// A reconnect during the post-commit window satisfies commit acknowledgement
	// via the attach snapshot showing committed state.
	if s := a.activeSlot; s != nil && s.Phase == "committed" && s.Participants[p.ID] {
		if s.AttachCommitted == nil {
			s.AttachCommitted = make(map[string]bool)
		}
		s.AttachCommitted[p.ID] = true
		a.broadcastLocked()
	}
	p.AttachIDs[req.AttachID] = &attachRecord{
		RequestHash: reqHash,
		Incarnation: p.Incarnation,
		Epoch:       a.epoch,
	}
	a.metrics.Attaches++
	a.logAttach(binding, req)
	return a.snapshotResponseLocked(p, p.Sequence), nil
}

func (a *Authority) incarnationSupersededLocked(p *participant) (map[string]interface{}, *Error) {
	e := errConflict("VirtualTimeIncarnationSuperseded", "requested incarnation was superseded")
	e.CurrentIncarnation = p.Incarnation
	return nil, e
}

func (a *Authority) handleStatus(binding Binding, epochHdr, incHdr string) (map[string]interface{}, *Error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if binding.WorldID != a.worldID {
		return nil, errConflict("VirtualTimeWorldMismatch", "token world does not match authority world")
	}
	if epochHdr != "" && epochHdr != a.epoch {
		return nil, errConflict("VirtualTimeEpochMismatch", "epoch header does not match authority epoch")
	}
	p := a.participants[binding.ParticipantID]
	if incHdr != "" {
		if p == nil || !p.Active || p.Incarnation == "" {
			if p != nil && (p.Superseded[incHdr] || p.ReleasedInc[incHdr]) {
				return a.incarnationSupersededLocked(p)
			}
			return nil, errConflict("ParticipantRecoveryRequired", "incarnation header is unknown for participant")
		}
		if incHdr != p.Incarnation {
			if p.Superseded[incHdr] || p.ReleasedInc[incHdr] {
				return a.incarnationSupersededLocked(p)
			}
			return nil, errConflict("ParticipantRecoveryRequired", "incarnation header does not match active incarnation")
		}
		if epochHdr == "" {
			return nil, errConflict("VirtualTimeEpochMismatch", "epoch header is required after attach")
		}
		return a.snapshotResponseLocked(p, p.Sequence), nil
	}
	if p != nil && (p.Active || a.hasObligationsLocked(p)) {
		return nil, errConflict("ParticipantRecoveryRequired", "X-Virtual-Time-Incarnation header is required for a participant with an active incarnation")
	}
	// No admitted incarnation: safe empty snapshot.
	resp := a.identityLocked(binding.ParticipantID)
	resp["incarnation"] = nil
	resp["committed_time"] = FormatTime(a.committed)
	resp["visible_time"] = FormatTime(a.visible)
	resp["snapshot_sequence"] = uint64(0)
	resp["effective_limits"] = a.limits
	resp["pending_timers"] = []TimerView{}
	resp["active_slot"] = nil
	return resp, nil
}

func (a *Authority) sortedPendingSnapshotLocked(p *participant, slotTime time.Time) []TimerSnapshot {
	var out []TimerSnapshot
	if p == nil || p.Incarnation == "" {
		return out
	}
	for _, t := range a.pendingTimersLocked(p.ID, p.Incarnation) {
		if t.DueTime.After(slotTime) {
			// Accepted drain-phase registrations are included in the
			// readiness snapshot even when due after slot_time.
			if t.RegistrationContext != "drain" {
				continue
			}
		}
		out = append(out, TimerSnapshot{
			TimerID:    t.TimerID,
			OwnerID:    t.OwnerID,
			DueTime:    FormatTime(t.DueTime),
			LeaseToken: t.LeaseToken,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].TimerID < out[j].TimerID })
	return out
}
