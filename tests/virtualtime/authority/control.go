package authority

import (
	"encoding/json"
	"fmt"
	"time"
)

// SeedTimer describes a control-plane timer seed (test fixture helper).
type SeedTimer struct {
	ParticipantID  string          `json:"participant_id,omitempty"`
	Incarnation    string          `json:"incarnation,omitempty"`
	TimerID        string          `json:"timer_id"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	OwnerID        string          `json:"owner_id"`
	DueTime        string          `json:"due_time"`
	Kind           string          `json:"kind,omitempty"`
	Payload        json.RawMessage `json:"payload,omitempty"`
}

// SeedRequest is the control seed request.
type SeedRequest struct {
	Timers []SeedTimer `json:"timers"`
}

// SeedResponse is the control seed response.
type SeedResponse struct {
	Seeded  int         `json:"seeded"`
	Timers  []TimerView `json:"timers"`
	Message string      `json:"message,omitempty"`
}

// ControlSeed inserts timers directly for fixture setup. Timers are scoped to
// an attached participant incarnation.
func (a *Authority) ControlSeed(req SeedRequest) (*SeedResponse, *Error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.incomplete {
		return nil, &Error{HTTP: 503, Code: "VirtualTimeIncomplete", Message: "world is incomplete"}
	}
	if a.activeSlot != nil && !a.activeSlot.Done {
		return nil, errConflict("SlotFenced", "control seed is not allowed during an active slot")
	}
	resp := &SeedResponse{Timers: []TimerView{}}
	for i, st := range req.Timers {
		if st.TimerID == "" || st.OwnerID == "" || st.DueTime == "" {
			return nil, errBadRequest("ControlInvalidSeed", fmt.Sprintf("seed timer[%d] requires timer_id, owner_id, due_time", i))
		}
		due, err := ParseTime(st.DueTime)
		if err != nil {
			return nil, errBadRequest("ControlInvalidSeed", fmt.Sprintf("seed timer[%d] invalid due_time: %v", i, err))
		}
		if due.Before(a.committed) {
			return nil, errUnprocessable("TimerInPast", fmt.Sprintf("seed timer[%d] due_time is before committed_time", i))
		}
		pid := st.ParticipantID
		if pid == "" {
			active := a.activeParticipantsLocked()
			if len(active) == 0 {
				return nil, errConflict("ParticipantRecoveryRequired", "seed requires an attached participant")
			}
			pid = active[0].ID
		}
		p := a.participants[pid]
		if p == nil || !p.Active || p.Incarnation == "" {
			return nil, errConflict("ParticipantRecoveryRequired", "seed participant is not attached: "+pid)
		}
		if st.Incarnation != "" && st.Incarnation != p.Incarnation {
			if p.Superseded[st.Incarnation] || p.ReleasedInc[st.Incarnation] {
				return nil, a.supersededErrLocked(p)
			}
			return nil, errConflict("ParticipantRecoveryRequired", "seed incarnation does not match active incarnation")
		}
		if existing := a.findTimerLocked(p.ID, p.Incarnation, st.TimerID); existing != nil &&
			(existing.State == "pending" || existing.State == "dispatched") {
			return nil, errConflict("TimerConflict", "seed timer_id already active: "+st.TimerID)
		}
		if a.pendingCountForLocked(p.ID, p.Incarnation) >= a.limits.MaxPendingTimers {
			return nil, errTooMany("TooManyTimers", fmt.Sprintf("max_pending_timers=%d reached", a.limits.MaxPendingTimers))
		}
		key := st.IdempotencyKey
		if key == "" {
			key = st.TimerID
		}
		a.timerSeq++
		t := &timer{
			TimerID:             st.TimerID,
			IdempotencyKey:      key,
			OwnerID:             st.OwnerID,
			Kind:                st.Kind,
			Payload:             append(json.RawMessage(nil), st.Payload...),
			DueTime:             due,
			State:               "pending",
			LeaseToken:          a.nextLeaseLocked(),
			ParticipantID:       p.ID,
			Incarnation:         p.Incarnation,
			RegistrationContext: "seed",
			Sequence:            uint64(a.timerSeq),
		}
		a.timers[a.timerKey(p.ID, p.Incarnation, t.TimerID)] = t
		resp.Timers = append(resp.Timers, t.view())
		resp.Seeded++
		a.metrics.TimersRegistered++
		a.appendTraceLocked(TraceEntry{
			Type:        "timer.seed",
			Participant: p.ID,
			TimerID:     t.TimerID,
			Detail:      fmt.Sprintf("owner=%s due=%s", t.OwnerID, FormatTime(due)),
		})
	}
	a.broadcastLocked()
	return resp, nil
}

// ControlInject applies test-only failure/behaviour injection.
func (a *Authority) ControlInject(inj Injection) *Error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if inj.Clear {
		a.inject = Injection{}
	}
	var logDetail string
	if inj.DropStreamParticipant != "" {
		p := a.participants[inj.DropStreamParticipant]
		if p == nil {
			return errBadRequest("ControlUnknownParticipant", "unknown participant "+inj.DropStreamParticipant)
		}
		p.CloseStream = true
		if inj.SuppressReconnectMs > 0 {
			p.SuppressUntil = time.Now().Add(time.Duration(inj.SuppressReconnectMs) * time.Millisecond)
		}
		a.metrics.StreamDisconnects++
		a.notifyParticipantLocked(p)
		logDetail = "drop_stream=" + p.ID
		a.appendTraceLocked(TraceEntry{Type: "inject.drop_stream", Participant: p.ID, Detail: fmt.Sprintf("suppress_ms=%d", inj.SuppressReconnectMs)})
	}
	if inj.DuplicateWakeNext {
		a.inject.DuplicateWakeNext = true
		logDetail = "duplicate_wake_next"
		a.appendTraceLocked(TraceEntry{Type: "inject.duplicate_wake_next"})
	}
	if inj.FailNextAck {
		a.inject.FailNextAck = true
		logDetail = "fail_next_ack"
		a.appendTraceLocked(TraceEntry{Type: "inject.fail_next_ack"})
	}
	if inj.FailNextReady {
		a.inject.FailNextReady = true
		logDetail = "fail_next_ready"
		a.appendTraceLocked(TraceEntry{Type: "inject.fail_next_ready"})
	}
	if inj.AbortNextSlot != "" {
		a.inject.AbortNextSlot = inj.AbortNextSlot
		logDetail = "abort_next_slot=" + inj.AbortNextSlot
		a.appendTraceLocked(TraceEntry{Type: "inject.abort_next_slot", Detail: inj.AbortNextSlot})
	}
	if inj.ExpireIdempotency {
		for k, rec := range a.idemRecords {
			if p := a.participants[rec.Participant]; p != nil {
				p.ExpiredIdem[rec.Key] = true
			}
			delete(a.idemRecords, k)
		}
		logDetail = "expire_idempotency"
		a.appendTraceLocked(TraceEntry{Type: "inject.expire_idempotency"})
	}
	if inj.SetEpoch != "" {
		if a.activeSlot != nil && !a.activeSlot.Done {
			return errConflict("SlotFenced", "cannot change epoch during an active slot")
		}
		a.setEpochLocked(inj.SetEpoch)
		logDetail = "set_epoch=" + inj.SetEpoch
	} else if logDetail != "" {
		a.appendTraceLocked(TraceEntry{Type: "inject", Detail: logDetail})
	}
	a.broadcastLocked()
	return nil
}

func (a *Authority) setEpochLocked(newEpoch string) {
	a.epoch = newEpoch
	a.activeSlot = nil
	a.lastCommitted = nil
	a.lastAborted = nil
	a.lastCancelled = nil
	a.timers = make(map[string]*timer)
	a.idemRecords = make(map[string]*idemRecord)
	for _, id := range a.participantOrder {
		p := a.participants[id]
		if p == nil {
			continue
		}
		if p.Incarnation != "" {
			p.Superseded[p.Incarnation] = true
		}
		p.Active = false
		p.Incarnation = ""
		p.Sequence = 0
		p.Events = nil
		for aid := range p.AttachIDs {
			p.ExpiredAttachIDs[aid] = true
		}
		p.AttachIDs = make(map[string]*attachRecord)
		p.ExpiredIdem = make(map[string]bool)
		p.Resets = make(map[string]*resetRecord)
		p.CloseStream = true
		p.StreamConnID++
		p.StreamOpen = false
		a.notifyParticipantLocked(p)
	}
	a.appendTraceLocked(TraceEntry{Type: "world.epoch_changed", Detail: newEpoch})
}

type LimitsPatch struct {
	MaxCatchUpEvents         *int `json:"max_catch_up_events"`
	MaxSameInstantCascades   *int `json:"max_same_instant_cascades"`
	MaxPendingTimers         *int `json:"max_pending_timers"`
	MaxTraceEvents           *int `json:"max_trace_events"`
	AckTimeoutMs             *int `json:"ack_timeout_ms"`
	MaxStreamReplayEvents    *int `json:"max_stream_replay_events"`
	MaxSlotWakes             *int `json:"max_slot_wakes"`
	IdempotencyRetentionSize *int `json:"idempotency_retention_size"`
}

// ControlSetLimits patches effective limits (tests for limit-exceeded paths).
func (a *Authority) ControlSetLimits(p LimitsPatch) (Limits, *Error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	apply := func(dst *int, src *int, name string) *Error {
		if src == nil {
			return nil
		}
		if *src <= 0 {
			return errBadRequest("ControlInvalidLimits", name+" must be positive")
		}
		*dst = *src
		return nil
	}
	if err := apply(&a.limits.MaxCatchUpEvents, p.MaxCatchUpEvents, "max_catch_up_events"); err != nil {
		return a.limits, err
	}
	if err := apply(&a.limits.MaxSameInstantCascades, p.MaxSameInstantCascades, "max_same_instant_cascades"); err != nil {
		return a.limits, err
	}
	if err := apply(&a.limits.MaxPendingTimers, p.MaxPendingTimers, "max_pending_timers"); err != nil {
		return a.limits, err
	}
	if err := apply(&a.limits.MaxTraceEvents, p.MaxTraceEvents, "max_trace_events"); err != nil {
		return a.limits, err
	}
	if err := apply(&a.limits.AckTimeoutMs, p.AckTimeoutMs, "ack_timeout_ms"); err != nil {
		return a.limits, err
	}
	if err := apply(&a.limits.MaxStreamReplayEvents, p.MaxStreamReplayEvents, "max_stream_replay_events"); err != nil {
		return a.limits, err
	}
	if err := apply(&a.limits.MaxSlotWakes, p.MaxSlotWakes, "max_slot_wakes"); err != nil {
		return a.limits, err
	}
	if err := apply(&a.limits.IdempotencyRetentionSize, p.IdempotencyRetentionSize, "idempotency_retention_size"); err != nil {
		return a.limits, err
	}
	a.appendTraceLocked(TraceEntry{Type: "control.set_limits"})
	a.broadcastLocked()
	return a.limits, nil
}

// ControlRecover performs the mock's explicit operator recovery from an
// incomplete/aborted world. It does not roll back effects; dispatched timers
// from the aborted slot are marked terminal so recovery can proceed.
func (a *Authority) ControlRecover() ControlStatus {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, t := range a.timers {
		if t.State == "dispatched" {
			t.State = "terminal"
		}
		if t.RegistrationContext == "drain" {
			t.RegistrationContext = "idle"
			t.RegisteredInSlotID = ""
		}
	}
	if a.activeSlot != nil && a.activeSlot.Phase != "committed" {
		a.activeSlot = nil
	}
	a.incomplete = false
	a.abortCode = ""
	a.appendTraceLocked(TraceEntry{Type: "control.recover"})
	a.broadcastLocked()
	return a.controlStatusLocked()
}
