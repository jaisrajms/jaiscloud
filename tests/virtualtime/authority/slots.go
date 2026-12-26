package authority

import (
	"fmt"
	"sort"
	"time"
)

type ackRecord struct {
	BodyCanonical string
	Status        string
	Response      map[string]interface{}
	AtSequence    uint64
}

type wake struct {
	WakeID         string
	SlotID         string
	TimerID        string
	OwnerID        string
	ParticipantID  string
	Incarnation    string
	LeaseToken     string
	WakeToken      string
	BatchIndex     int
	DueTime        time.Time
	SlotTime       time.Time
	OrderKey       []string
	Dispatched     bool
	Acked          bool
	AckResult      string
	AckCanonical   string
	AckResponse    map[string]interface{}
	DuplicateAcked bool
}

func (w *wake) payload() WakePayload {
	return WakePayload{
		WakeID:     w.WakeID,
		SlotID:     w.SlotID,
		TimerID:    w.TimerID,
		LeaseToken: w.LeaseToken,
		BatchIndex: w.BatchIndex,
		DueTime:    FormatTime(w.DueTime),
		SlotTime:   FormatTime(w.SlotTime),
		OrderKey:   append([]string(nil), w.OrderKey...),
	}
}

type slot struct {
	ID              string
	Time            time.Time
	Target          time.Time
	DrainToken      string
	Phase           string // preparing | cancelled | active | draining | committed | aborted
	Activated       bool
	Done            bool
	CancelRequested bool
	CancelReason    string
	AbortRequested  bool
	AbortCode       string
	AbortDetail     string
	Participants    map[string]bool
	Ready           map[string]*ackRecord
	CancelAck       map[string]*ackRecord
	Complete        map[string]*ackRecord
	CommitAck       map[string]*ackRecord
	AttachCommitted map[string]bool
	Wakes           map[string]*wake
	WakeOrder       []string
	CurrentWake     *wake
	BatchIndex      int
	CascadeWakes    int
	Idle            bool
	StartedAt       time.Time
}

func newSlot(id string, slotTime, target time.Time, drainToken string, participants []*participant) *slot {
	s := &slot{
		ID:              id,
		Time:            slotTime,
		Target:          target,
		DrainToken:      drainToken,
		Phase:           "preparing",
		Participants:    make(map[string]bool),
		Ready:           make(map[string]*ackRecord),
		CancelAck:       make(map[string]*ackRecord),
		Complete:        make(map[string]*ackRecord),
		CommitAck:       make(map[string]*ackRecord),
		AttachCommitted: make(map[string]bool),
		Wakes:           make(map[string]*wake),
		StartedAt:       time.Now(),
	}
	for _, p := range participants {
		s.Participants[p.ID] = true
	}
	return s
}

// SlotSummary is the test-harness view of an executed slot.
type SlotSummary struct {
	SlotID       string        `json:"slot_id"`
	SlotTime     string        `json:"slot_time"`
	TargetTime   string        `json:"target_time,omitempty"`
	Phase        string        `json:"phase"`
	Committed    bool          `json:"committed"`
	Aborted      bool          `json:"aborted"`
	AbortCode    string        `json:"abort_code,omitempty"`
	CancelReason string        `json:"cancel_reason,omitempty"`
	Idle         bool          `json:"idle"`
	Wakes        []WakeSummary `json:"wakes"`
}

// WakeSummary is the ordering-trace view of one wake.
type WakeSummary struct {
	WakeID      string   `json:"wake_id"`
	TimerID     string   `json:"timer_id"`
	OwnerID     string   `json:"owner_id"`
	Participant string   `json:"participant_id"`
	BatchIndex  int      `json:"batch_index"`
	DueTime     string   `json:"due_time"`
	SlotTime    string   `json:"slot_time"`
	OrderKey    []string `json:"order_key"`
	Result      string   `json:"result,omitempty"`
	Duplicate   bool     `json:"duplicate,omitempty"`
	LeaseToken  string   `json:"lease_token,omitempty"`
}

// AdvanceResult is the control response for advance/step/run-until-idle.
type AdvanceResult struct {
	CommittedTime string        `json:"committed_time"`
	VisibleTime   string        `json:"visible_time"`
	Frozen        bool          `json:"frozen"`
	Incomplete    bool          `json:"incomplete"`
	AbortCode     string        `json:"abort_code,omitempty"`
	Slots         []SlotSummary `json:"slots"`
	Executed      int           `json:"executed"`
	Wakes         int           `json:"wakes"`
	DurationMS    int64         `json:"duration_ms"`
	Messages      int64         `json:"messages"`
	Metrics       Metrics       `json:"metrics"`
}

func (a *Authority) slotSummaryLocked(s *slot) SlotSummary {
	sum := SlotSummary{
		SlotID:       s.ID,
		SlotTime:     FormatTime(s.Time),
		TargetTime:   FormatTime(s.Target),
		Phase:        s.Phase,
		Committed:    s.Phase == "committed" && s.Done,
		Aborted:      s.Phase == "aborted",
		AbortCode:    s.AbortCode,
		CancelReason: s.CancelReason,
		Idle:         s.Idle,
		Wakes:        []WakeSummary{},
	}
	if s.Phase == "committed" && s.Activated {
		sum.Committed = true
	}
	for _, wid := range s.WakeOrder {
		w := s.Wakes[wid]
		if w == nil {
			continue
		}
		sum.Wakes = append(sum.Wakes, WakeSummary{
			WakeID:      w.WakeID,
			TimerID:     w.TimerID,
			OwnerID:     w.OwnerID,
			Participant: w.ParticipantID,
			BatchIndex:  w.BatchIndex,
			DueTime:     FormatTime(w.DueTime),
			SlotTime:    FormatTime(w.SlotTime),
			OrderKey:    append([]string(nil), w.OrderKey...),
			Result:      w.AckResult,
			LeaseToken:  w.LeaseToken,
		})
	}
	return sum
}

func (a *Authority) ackDeadline() time.Time {
	return time.Now().Add(time.Duration(a.limits.AckTimeoutMs) * time.Millisecond)
}

func (a *Authority) selectNextDueLocked() (time.Time, bool) {
	var best time.Time
	found := false
	for _, t := range a.timers {
		if t.State != "pending" {
			continue
		}
		due := t.DueTime
		if due.Before(a.committed) {
			continue
		}
		if !found || due.Before(best) {
			best = due
			found = true
		}
	}
	return best, found
}

func (a *Authority) selectDueThroughLocked(through time.Time) (time.Time, bool) {
	var best time.Time
	found := false
	for _, t := range a.timers {
		if t.State != "pending" {
			continue
		}
		due := t.DueTime
		if due.Before(a.committed) || due.After(through) {
			continue
		}
		if !found || due.Before(best) {
			best = due
			found = true
		}
	}
	return best, found
}

// ControlFreeze marks the mock authority frozen (it is always explicit-step
// driven; freeze is an observable control state and idempotent).
func (a *Authority) ControlFreeze() ControlStatus {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.frozen = true
	a.appendTraceLocked(TraceEntry{Type: "control.freeze"})
	return a.controlStatusLocked()
}

func (a *Authority) controlStatusLocked() ControlStatus {
	return ControlStatus{
		WorldID:       a.worldID,
		Epoch:         a.epoch,
		Protocol:      ProtocolVersion,
		CommittedTime: FormatTime(a.committed),
		VisibleTime:   FormatTime(a.visible),
		Frozen:        a.frozen,
		Incomplete:    a.incomplete,
		AbortCode:     a.abortCode,
		MaxCatchUp:    a.limits.MaxCatchUpEvents,
		Participants:  a.snapshotParticipantsLocked(),
		PendingTimers: a.pendingCountLocked(),
		Limits:        a.limits,
		Metrics:       a.metrics,
	}
}

// ControlStatus returns the current control status.
func (a *Authority) ControlStatus() ControlStatus {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.controlStatusLocked()
}

// ControlMetrics returns the fixture metrics.
func (a *Authority) ControlMetrics() Metrics {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.metrics
}

// TraceSince returns trace entries with Seq > since (bounded ring).
func (a *Authority) TraceSince(since uint64) []TraceEntry {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]TraceEntry, 0, len(a.trace))
	for _, e := range a.trace {
		if e.Seq > since {
			out = append(out, e)
		}
	}
	return out
}

func (a *Authority) errIfIncompleteLocked() *Error {
	if !a.incomplete {
		return nil
	}
	code := a.abortCode
	if code == "" {
		code = "QuiescenceIncomplete"
	}
	return &Error{HTTP: 503, Code: "VirtualTimeIncomplete", Message: "world is incomplete after slot abort: " + code + "; operator recovery required"}
}

// ControlAdvance advances committed virtual time to the requested target,
// executing each due-timer slot in chronological order and an idle slot at
// target if needed.
func (a *Authority) ControlAdvance(to time.Time) (*AdvanceResult, *Error) {
	start := time.Now()
	a.controlMu.Lock()
	defer a.controlMu.Unlock()

	a.mu.Lock()
	if err := a.errIfIncompleteLocked(); err != nil {
		a.mu.Unlock()
		return a.resultWithErrLocked(err), err
	}
	if to.Before(a.committed) {
		msg := fmt.Sprintf("target %s is before committed time %s", FormatTime(to), FormatTime(a.committed))
		a.mu.Unlock()
		return nil, errUnprocessable("ControlInvalidTarget", msg)
	}
	a.mu.Unlock()

	res := &AdvanceResult{Slots: []SlotSummary{}}
	wakeCounter := 0
	var lastErr *Error
	for {
		a.mu.Lock()
		if err := a.errIfIncompleteLocked(); err != nil {
			a.mu.Unlock()
			res = a.fillResultLocked(res, start)
			lastErr = err
			goto done
		}
		if !a.committed.Before(to) {
			a.mu.Unlock()
			break
		}
		T, hasDue := a.selectDueThroughLocked(to)
		if !hasDue {
			T = to
		}
		if T.Before(a.committed) {
			T = a.committed
		}
		a.mu.Unlock()

		summaries, err := a.executeSlot(T, to, &wakeCounter)
		a.mu.Lock()
		res.Slots = append(res.Slots, summaries...)
		for _, s := range summaries {
			if s.Phase == "cancelled" {
				continue
			}
			res.Executed++
			res.Wakes += len(s.Wakes)
			if s.Aborted {
				res.Incomplete = true
				if res.AbortCode == "" {
					res.AbortCode = s.AbortCode
				}
			}
		}
		a.mu.Unlock()
		if err != nil {
			lastErr = err
			break
		}
	}
done:
	a.mu.Lock()
	res = a.fillResultLocked(res, start)
	a.mu.Unlock()
	return res, lastErr
}

func (a *Authority) resultWithErrLocked(err *Error) *AdvanceResult {
	res := &AdvanceResult{Slots: []SlotSummary{}}
	res.Incomplete = true
	res.AbortCode = err.Code
	res = a.fillResultLocked(res, time.Now())
	return res
}

func (a *Authority) fillResultLocked(res *AdvanceResult, start time.Time) *AdvanceResult {
	res.CommittedTime = FormatTime(a.committed)
	res.VisibleTime = FormatTime(a.visible)
	res.Frozen = a.frozen
	res.Incomplete = a.incomplete
	if a.abortCode != "" {
		res.AbortCode = a.abortCode
	}
	res.DurationMS = time.Since(start).Milliseconds()
	res.Messages = a.metrics.MessagesPerVirtualHr
	res.Metrics = a.metrics
	a.metrics.TotalAdvanceMS += res.DurationMS
	a.metrics.TotalAdvanceNanos += time.Since(start).Nanoseconds()
	a.metrics.LastAdvanceMS = res.DurationMS
	a.lastAdvanceResult = res
	return res
}

// ControlStep executes the next due-timer slot (earliest pending timer at or
// after committed time). If idle is true and there are no due timers, it runs
// one idle slot at the current committed time. Cancelled preparation slots are
// included in the result and a fresh slot is selected automatically.
func (a *Authority) ControlStep(idle bool) (*AdvanceResult, *Error) {
	start := time.Now()
	a.controlMu.Lock()
	defer a.controlMu.Unlock()

	a.mu.Lock()
	if err := a.errIfIncompleteLocked(); err != nil {
		a.mu.Unlock()
		return a.resultWithErrLocked(err), err
	}
	T, hasDue := a.selectNextDueLocked()
	if !hasDue {
		if !idle {
			res := a.fillResultLocked(&AdvanceResult{Slots: []SlotSummary{}}, start)
			a.mu.Unlock()
			return res, nil
		}
		T = a.committed
	}
	target := T
	a.mu.Unlock()

	res := &AdvanceResult{Slots: []SlotSummary{}}
	wakeCounter := 0
	summaries, err := a.executeSlot(T, target, &wakeCounter)
	a.mu.Lock()
	res.Slots = append(res.Slots, summaries...)
	for _, s := range summaries {
		if s.Phase == "cancelled" {
			continue
		}
		res.Executed++
		res.Wakes += len(s.Wakes)
		if s.Aborted {
			res.Incomplete = true
			res.AbortCode = s.AbortCode
		}
	}
	res = a.fillResultLocked(res, start)
	a.mu.Unlock()
	return res, err
}

// ControlRunUntilIdle executes slots for all currently pending timers (or all
// with due_time <= through if the optional truncation window is non-zero).
func (a *Authority) ControlRunUntilIdle(through *time.Time) (*AdvanceResult, *Error) {
	start := time.Now()
	a.controlMu.Lock()
	defer a.controlMu.Unlock()

	res := &AdvanceResult{Slots: []SlotSummary{}}
	wakeCounter := 0
	slotsRun := 0
	const maxSlotsSafety = 1000000
	var lastErr *Error
	for {
		a.mu.Lock()
		if err := a.errIfIncompleteLocked(); err != nil {
			a.mu.Unlock()
			lastErr = err
			goto done
		}
		var T time.Time
		var found bool
		if through != nil {
			T, found = a.selectDueThroughLocked(*through)
		} else {
			T, found = a.selectNextDueLocked()
		}
		if !found {
			a.mu.Unlock()
			break
		}
		slotsRun++
		if slotsRun > maxSlotsSafety {
			a.mu.Unlock()
			lastErr = &Error{HTTP: 409, Code: "CatchUpLimitExceeded", Message: "run-until-idle safety slot limit exceeded"}
			break
		}
		a.mu.Unlock()

		summaries, err := a.executeSlot(T, T, &wakeCounter)
		a.mu.Lock()
		res.Slots = append(res.Slots, summaries...)
		for _, s := range summaries {
			if s.Phase == "cancelled" {
				continue
			}
			res.Executed++
			res.Wakes += len(s.Wakes)
			if s.Aborted {
				res.Incomplete = true
				if res.AbortCode == "" {
					res.AbortCode = s.AbortCode
				}
			}
		}
		a.mu.Unlock()
		if err != nil {
			lastErr = err
			break
		}
	}
done:
	a.mu.Lock()
	res = a.fillResultLocked(res, start)
	a.mu.Unlock()
	return res, lastErr
}

// executeSlot drives one selected slot (and reselects automatically after a
// non-blocking preparation cancel). It does not hold controlMu; callers do.
func (a *Authority) executeSlot(initialT, target time.Time, wakeCounter *int) ([]SlotSummary, *Error) {
	var summaries []SlotSummary
	slotTime := initialT
	for {
		// Create slot and send slot_begin.
		a.mu.Lock()
		switch a.activeSlot {
		case nil:
		default:
			// A previous cancelled slot is replaced by the new slot id; a
			// normally completed slot has already been cleared.
		}
		pts := a.activeParticipantsLocked()
		id := a.nextSlotIDLocked()
		s := newSlot(id, slotTime, target, fmt.Sprintf("drain-%s", id), pts)
		a.activeSlot = s
		participantIDs := make([]string, 0, len(s.Participants))
		for pid := range s.Participants {
			participantIDs = append(participantIDs, pid)
		}
		sort.Strings(participantIDs)
		deadline := a.ackDeadline()
		beginPayload := map[string]interface{}{
			"slot_id":     s.ID,
			"slot_time":   FormatTime(s.Time),
			"target_time": FormatTime(s.Target),
			"deadline":    deadline.UTC().Format(time.RFC3339Nano),
			"drain_token": s.DrainToken,
		}
		for _, pid := range participantIDs {
			p := a.participants[pid]
			if p != nil && p.Active {
				a.appendEventLocked(p, EventSlotBegin, beginPayload)
			}
		}
		a.metrics.SlotsStarted++
		a.appendTraceLocked(TraceEntry{
			Type:   "slot.begin",
			SlotID: s.ID,
			Detail: fmt.Sprintf("T=%s target=%s participants=%d", FormatTime(s.Time), FormatTime(s.Target), len(participantIDs)),
		})
		failReady := a.inject.FailNextReady
		if failReady {
			a.inject.FailNextReady = false
		}
		a.mu.Unlock()

		if failReady {
			err := a.abortSlot(s, "AckTimeout", "injected ready timeout")
			a.mu.Lock()
			summaries = append(summaries, a.slotSummaryLocked(s))
			a.mu.Unlock()
			return summaries, err
		}

		// Wait for readiness (or cancellation / abort request).
		a.mu.Lock()
		ready := a.waitWhile(deadline, func() bool {
			if s.AbortRequested {
				return true
			}
			for pid := range s.Participants {
				rec, ok := s.Ready[pid]
				if !ok {
					return false
				}
				if rec.Status == "incomplete" {
					return true
				}
			}
			return true
		})
		if !ready {
			a.mu.Unlock()
			err := a.abortSlot(s, "AckTimeout", "ready acknowledgement timeout")
			a.mu.Lock()
			summaries = append(summaries, a.slotSummaryLocked(s))
			a.mu.Unlock()
			return summaries, err
		}
		if s.AbortRequested {
			code := s.AbortCode
			detail := s.AbortDetail
			if code == "" {
				code = "ProtocolViolation"
			}
			a.mu.Unlock()
			err := a.abortSlot(s, code, detail)
			a.mu.Lock()
			summaries = append(summaries, a.slotSummaryLocked(s))
			a.mu.Unlock()
			return summaries, err
		}
		if s.CancelRequested {
			// Non-blocking preparation cancel (LateTimerBeforeSlot).
			s.Phase = "cancelled"
			if s.CancelReason == "" {
				s.CancelReason = "LateTimerBeforeSlot"
			}
			a.metrics.SlotsCancelled++
			cancelPayload := map[string]interface{}{
				"slot_id":   s.ID,
				"slot_time": FormatTime(s.Time),
				"reason":    s.CancelReason,
			}
			for _, pid := range participantIDs {
				p := a.participants[pid]
				if p != nil && p.Active {
					a.appendEventLocked(p, EventSlotCancel, cancelPayload)
				}
			}
			a.appendTraceLocked(TraceEntry{Type: "slot.cancel", SlotID: s.ID, Detail: s.CancelReason})
			cancelDeadline := a.ackDeadline()
			a.broadcastLocked()
			cancelDone := a.waitWhile(cancelDeadline, func() bool {
				if s.AbortRequested {
					return true
				}
				for pid := range s.Participants {
					rec, ok := s.CancelAck[pid]
					if !ok {
						return false
					}
					if rec.Status == "incomplete" {
						return true
					}
				}
				return true
			})
			if !cancelDone {
				a.mu.Unlock()
				err := a.abortSlot(s, "AckTimeout", "cancel-ack timeout")
				a.mu.Lock()
				summaries = append(summaries, a.slotSummaryLocked(s))
				a.mu.Unlock()
				return summaries, err
			}
			if s.AbortRequested {
				code := s.AbortCode
				if code == "" {
					code = "ProtocolViolation"
				}
				detail := s.AbortDetail
				a.mu.Unlock()
				err := a.abortSlot(s, code, detail)
				a.mu.Lock()
				summaries = append(summaries, a.slotSummaryLocked(s))
				a.mu.Unlock()
				return summaries, err
			}
			for _, rec := range s.CancelAck {
				if rec.Status == "incomplete" {
					a.mu.Unlock()
					err := a.abortSlot(s, "QuiescenceIncomplete", "cancel-ack reported incomplete")
					a.mu.Lock()
					summaries = append(summaries, a.slotSummaryLocked(s))
					a.mu.Unlock()
					return summaries, err
				}
			}
			a.clearSlotRegistrationsLocked(s.ID)
			summary := a.slotSummaryLocked(s)
			summaries = append(summaries, summary)
			a.lastCancelled = s
			a.mu.Unlock()
			// Re-select a new slot id/time from accepted timers.
			a.mu.Lock()
			T, hasDue := a.selectDueThroughLocked(target)
			if !hasDue {
				T = target
			}
			if T.Before(a.committed) {
				T = a.committed
			}
			a.mu.Unlock()
			slotTime = T
			continue
		}
		// Ready settled: check incomplete statuses and proceed to activation.
		for _, rec := range s.Ready {
			if rec.Status == "incomplete" {
				a.mu.Unlock()
				err := a.abortSlot(s, "QuiescenceIncomplete", "ready reported incomplete")
				a.mu.Lock()
				summaries = append(summaries, a.slotSummaryLocked(s))
				a.mu.Unlock()
				return summaries, err
			}
		}
		s.Phase = "active"
		s.Activated = true
		a.visible = s.Time
		activatePayload := map[string]interface{}{
			"slot_id":   s.ID,
			"slot_time": FormatTime(s.Time),
		}
		for _, pid := range participantIDs {
			p := a.participants[pid]
			if p != nil && p.Active {
				a.appendEventLocked(p, EventSlotActivate, activatePayload)
			}
		}
		a.appendTraceLocked(TraceEntry{Type: "slot.activate", SlotID: s.ID, Detail: FormatTime(s.Time)})
		injectAbort := a.inject.AbortNextSlot
		if injectAbort != "" {
			a.inject.AbortNextSlot = ""
		}
		a.broadcastLocked()
		a.mu.Unlock()

		if injectAbort != "" {
			err := a.abortSlot(s, injectAbort, "injected abort after activation")
			a.mu.Lock()
			summaries = append(summaries, a.slotSummaryLocked(s))
			a.mu.Unlock()
			return summaries, err
		}

		// Dispatch batches serially.
		a.mu.Lock()
		batch := a.pendingTimersDueLocked(s.Time)
		if len(batch) == 0 {
			s.Idle = true
		}
		a.mu.Unlock()

		batchIndex := 0
		aborted := false
		var abortErr *Error
		for len(batch) > 0 {
			// Filter to still-pending timers and track wake IDs for cascade.
			batchWakeIDs := make(map[string]bool)
			for _, t := range batch {
				a.mu.Lock()
				if s.AbortRequested {
					code := s.AbortCode
					detail := s.AbortDetail
					if code == "" {
						code = "ProtocolViolation"
					}
					a.mu.Unlock()
					abortErr = a.abortSlot(s, code, detail)
					aborted = true
					break
				}
				if t.State != "pending" {
					a.mu.Unlock()
					continue
				}
				// Limit enforcement before dispatch.
				if batchIndex > 0 && s.CascadeWakes+1 > a.limits.MaxSameInstantCascades {
					a.metrics.LimitAborts++
					a.mu.Unlock()
					abortErr = a.abortSlot(s, "CascadeLimitExceeded", fmt.Sprintf("max_same_instant_cascades=%d exceeded", a.limits.MaxSameInstantCascades))
					aborted = true
					break
				}
				if *wakeCounter+1 > a.limits.MaxCatchUpEvents {
					a.metrics.LimitAborts++
					a.mu.Unlock()
					abortErr = a.abortSlot(s, "CatchUpLimitExceeded", fmt.Sprintf("max_catch_up_events=%d exceeded", a.limits.MaxCatchUpEvents))
					aborted = true
					break
				}
				if len(s.WakeOrder)+1 > a.limits.MaxSlotWakes {
					a.metrics.LimitAborts++
					a.mu.Unlock()
					abortErr = a.abortSlot(s, "BacklogLimitExceeded", fmt.Sprintf("max_slot_wakes=%d exceeded", a.limits.MaxSlotWakes))
					aborted = true
					break
				}
				if batchIndex > 0 {
					s.CascadeWakes++
				}
				*wakeCounter++
				w := a.createWakeLocked(s, t, batchIndex)
				s.CurrentWake = w
				batchWakeIDs[w.WakeID] = true
				a.appendEventLocked(a.participants[w.ParticipantID], EventWake, w.payload())
				a.metrics.WakesDispatched++
				a.metrics.WakesTotal++
				a.metrics.SlotWakesTotal++
				a.appendTraceLocked(TraceEntry{
					Type:        "wake.dispatch",
					Participant: w.ParticipantID,
					SlotID:      s.ID,
					WakeID:      w.WakeID,
					TimerID:     w.TimerID,
					BatchIndex:  w.BatchIndex,
					OrderKey:    append([]string(nil), w.OrderKey...),
					Detail:      "owner=" + w.OwnerID,
				})
				failAck := a.inject.FailNextAck
				if failAck {
					a.inject.FailNextAck = false
				}
				ackDeadline := a.ackDeadline()
				a.broadcastLocked()
				if failAck {
					a.mu.Unlock()
					abortErr = a.abortSlot(s, "AckTimeout", "injected wake ack timeout")
					aborted = true
					break
				}
				// Wait for wake acknowledgement under deadline.
				acked := a.waitWhile(ackDeadline, func() bool {
					return w.Acked || s.AbortRequested
				})
				if !acked {
					a.mu.Unlock()
					abortErr = a.abortSlot(s, "AckTimeout", "wake acknowledgement timeout")
					aborted = true
					break
				}
				if s.AbortRequested {
					code := s.AbortCode
					detail := s.AbortDetail
					if code == "" {
						code = "ProtocolViolation"
					}
					a.mu.Unlock()
					abortErr = a.abortSlot(s, code, detail)
					aborted = true
					break
				}
				if w.AckResult == "incomplete" {
					a.mu.Unlock()
					abortErr = a.abortSlot(s, "QuiescenceIncomplete", "wake reported incomplete")
					aborted = true
					break
				}
				// Optional duplicate-wake replay injection (same execution key).
				// The authority already accepted this wake's ack; replaying the
				// wake event exercises participant journal/idempotent ack handling
				// without requiring a second HTTP ack (a participant may return
				// its stored ack locally from its ack cache; an HTTP duplicate ack
				// is still accepted idempotently if it arrives in-window).
				if a.inject.DuplicateWakeNext {
					a.inject.DuplicateWakeNext = false
					a.metrics.DuplicateWakeInjected++
					dupPayload := w.payload()
					a.appendEventLocked(a.participants[w.ParticipantID], EventWake, dupPayload)
					a.appendTraceLocked(TraceEntry{
						Type:        "wake.duplicate_injected",
						Participant: w.ParticipantID,
						SlotID:      s.ID,
						WakeID:      w.WakeID,
						TimerID:     w.TimerID,
						BatchIndex:  w.BatchIndex,
						OrderKey:    append([]string(nil), w.OrderKey...),
					})
				}
				s.CurrentWake = nil
				if t.State == "dispatched" {
					t.State = "terminal"
				}
				a.mu.Unlock()
			}
			if aborted {
				break
			}
			// Next batch: timers registered by wakes in this batch due <= T.
			a.mu.Lock()
			var next []*timer
			for _, t := range a.timers {
				if t.State != "pending" {
					continue
				}
				if !t.DueTime.After(s.Time) && batchWakeIDs[t.RegisteredByWakeID] {
					next = append(next, t)
				}
			}
			sortTimers(next)
			// Reset wake IDs for next batch as well: cascades from the next
			// batch's wakes use new IDs.
			if len(next) == 0 {
				a.mu.Unlock()
				break
			}
			batch = next
			batchIndex++
			// Clear wake IDs map for next iteration? No: next batch collects
			// timers registered by its own wakes; build fresh map each loop.
			a.mu.Unlock()
		}
		if aborted {
			a.mu.Lock()
			summaries = append(summaries, a.slotSummaryLocked(s))
			a.mu.Unlock()
			return summaries, abortErr
		}

		// Drain and complete.
		a.mu.Lock()
		s.Phase = "draining"
		drainPayload := map[string]interface{}{"slot_id": s.ID, "slot_time": FormatTime(s.Time)}
		for _, pid := range participantIDs {
			p := a.participants[pid]
			if p != nil && p.Active {
				a.appendEventLocked(p, EventSlotDrain, drainPayload)
			}
		}
		a.appendTraceLocked(TraceEntry{Type: "slot.drain", SlotID: s.ID})
		a.broadcastLocked()
		drainDeadline := a.ackDeadline()
		drained := a.waitWhile(drainDeadline, func() bool {
			if s.AbortRequested {
				return true
			}
			for pid := range s.Participants {
				rec, ok := s.Complete[pid]
				if !ok {
					return false
				}
				if rec.Status == "incomplete" {
					return true
				}
			}
			return true
		})
		if !drained {
			a.mu.Unlock()
			abortErr = a.abortSlot(s, "AckTimeout", "complete acknowledgement timeout")
			a.mu.Lock()
			summaries = append(summaries, a.slotSummaryLocked(s))
			a.mu.Unlock()
			return summaries, abortErr
		}
		if s.AbortRequested {
			code := s.AbortCode
			detail := s.AbortDetail
			if code == "" {
				code = "ProtocolViolation"
			}
			a.mu.Unlock()
			abortErr = a.abortSlot(s, code, detail)
			a.mu.Lock()
			summaries = append(summaries, a.slotSummaryLocked(s))
			a.mu.Unlock()
			return summaries, abortErr
		}
		for _, rec := range s.Complete {
			if rec.Status == "incomplete" {
				a.mu.Unlock()
				abortErr = a.abortSlot(s, "QuiescenceIncomplete", "complete reported incomplete")
				a.mu.Lock()
				summaries = append(summaries, a.slotSummaryLocked(s))
				a.mu.Unlock()
				return summaries, abortErr
			}
		}
		// Authority-side quiescence check: no due timer <= slot time remains.
		for _, t := range a.timers {
			if t.State == "pending" && !t.DueTime.After(s.Time) {
				a.mu.Unlock()
				abortErr = a.abortSlot(s, "QuiescenceIncomplete", "due timer remains at drain: "+t.TimerID)
				a.mu.Lock()
				summaries = append(summaries, a.slotSummaryLocked(s))
				a.mu.Unlock()
				return summaries, abortErr
			}
		}
		// Commit.
		s.Phase = "committed"
		a.committed = s.Time
		if a.visible.Before(s.Time) {
			a.visible = s.Time
		}
		a.metrics.SlotsCommitted++
		commitPayload := map[string]interface{}{
			"slot_id":   s.ID,
			"slot_time": FormatTime(s.Time),
		}
		for _, pid := range participantIDs {
			p := a.participants[pid]
			if p != nil && p.Active {
				a.appendEventLocked(p, EventSlotCommit, commitPayload)
			}
		}
		a.appendTraceLocked(TraceEntry{Type: "slot.commit", SlotID: s.ID, Detail: FormatTime(s.Time)})
		a.broadcastLocked()
		commitDeadline := a.ackDeadline()
		committedAck := a.waitWhile(commitDeadline, func() bool {
			if s.AbortRequested {
				return true
			}
			for pid := range s.Participants {
				if _, ok := s.CommitAck[pid]; !ok && !s.AttachCommitted[pid] {
					return false
				}
			}
			return true
		})
		if !committedAck {
			a.mu.Unlock()
			abortErr = a.abortSlot(s, "AckTimeout", "commit-ack timeout")
			a.mu.Lock()
			summaries = append(summaries, a.slotSummaryLocked(s))
			a.mu.Unlock()
			return summaries, abortErr
		}
		if s.AbortRequested {
			code := s.AbortCode
			detail := s.AbortDetail
			if code == "" {
				code = "ProtocolViolation"
			}
			a.mu.Unlock()
			abortErr = a.abortSlot(s, code, detail)
			a.mu.Lock()
			summaries = append(summaries, a.slotSummaryLocked(s))
			a.mu.Unlock()
			return summaries, abortErr
		}
		for _, rec := range s.CommitAck {
			if rec.Status == "incomplete" {
				a.mu.Unlock()
				abortErr = a.abortSlot(s, "QuiescenceIncomplete", "commit-ack reported incomplete")
				a.mu.Lock()
				summaries = append(summaries, a.slotSummaryLocked(s))
				a.mu.Unlock()
				return summaries, abortErr
			}
		}
		a.clearSlotRegistrationsLocked(s.ID)
		s.Done = true
		a.lastCommitted = s
		a.activeSlot = nil
		a.broadcastLocked()
		summaries = append(summaries, a.slotSummaryLocked(s))
		a.mu.Unlock()
		return summaries, nil
	}
}

func (a *Authority) clearSlotRegistrationsLocked(slotID string) {
	if slotID == "" {
		return
	}
	for _, t := range a.timers {
		if t.RegisteredInSlotID == slotID && t.RegistrationContext == "drain" {
			t.RegistrationContext = "idle"
			t.RegisteredInSlotID = ""
		}
	}
}

func (a *Authority) pendingTimersDueLocked(t time.Time) []*timer {
	var out []*timer
	for _, tm := range a.timers {
		if tm.State == "pending" && !tm.DueTime.After(t) {
			out = append(out, tm)
		}
	}
	sortTimers(out)
	return out
}

func (a *Authority) createWakeLocked(s *slot, t *timer, batchIndex int) *wake {
	wid := a.nextWakeIDLocked()
	w := &wake{
		WakeID:        wid,
		SlotID:        s.ID,
		TimerID:       t.TimerID,
		OwnerID:       t.OwnerID,
		ParticipantID: t.ParticipantID,
		Incarnation:   t.Incarnation,
		LeaseToken:    t.LeaseToken,
		WakeToken:     t.LeaseToken,
		BatchIndex:    batchIndex,
		DueTime:       t.DueTime,
		SlotTime:      s.Time,
		OrderKey:      []string{FormatTime(t.DueTime), t.OwnerID, t.TimerID},
		Dispatched:    true,
	}
	s.Wakes[wid] = w
	s.WakeOrder = append(s.WakeOrder, wid)
	s.BatchIndex = batchIndex
	t.State = "dispatched"
	t.RegisteredByWakeID = ""
	return w
}

// abortSlot sends slot_abort and marks the world incomplete. It acquires the
// authority lock itself.
func (a *Authority) abortSlot(s *slot, code, detail string) *Error {
	if code == "" {
		code = "ProtocolViolation"
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if s.Phase == "aborted" {
		return &Error{HTTP: 409, Code: s.AbortCode, Message: "slot already aborted"}
	}
	if s.Phase == "committed" && s.Done {
		return nil
	}
	s.Phase = "aborted"
	s.AbortCode = code
	s.AbortDetail = detail
	s.CurrentWake = nil
	a.incomplete = true
	a.abortCode = code
	a.metrics.SlotsAborted++
	payload := map[string]interface{}{
		"slot_id": s.ID,
		"code":    code,
		"detail":  detail,
	}
	for pid := range s.Participants {
		p := a.participants[pid]
		if p != nil && p.Active {
			a.appendEventLocked(p, EventSlotAbort, payload)
		}
	}
	a.appendTraceLocked(TraceEntry{Type: "slot.abort", SlotID: s.ID, Detail: code + ": " + detail})
	a.lastAborted = s
	a.activeSlot = nil
	a.metrics.MessagesPerVirtualHr++
	a.broadcastLocked()
	return &Error{HTTP: 409, Code: code, Message: "slot aborted: " + detail}
}

// timeoutEvent is used only for tests that need to verify error mapping.
func slotFenced(msg string) *Error {
	return errConflict("SlotFenced", msg)
}
