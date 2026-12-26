package authority

import (
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"
)

// Authority is the in-memory test-double implementation of protocol v1.
type Authority struct {
	cfg Config
	mu  sync.Mutex
	// controlMu serializes control-driven slot progression.
	controlMu sync.Mutex

	worldID string
	epoch   string
	limits  Limits
	// bindings maps bearer token -> principal.
	bindings map[string]Binding

	committed  time.Time
	visible    time.Time
	frozen     bool
	incomplete bool
	abortCode  string

	waitCh chan struct{}

	participants     map[string]*participant // participant_id -> state
	timers           map[string]*timer       // pid\x00inc\x00timer_id
	idemRecords      map[string]*idemRecord  // pid\x00inc\x00idempotency_key
	idemSeq          int64
	participantOrder []string

	slotCounter        int
	wakeCounter        int
	incarnationCounter int
	leaseCounter       int
	timerSeq           int
	activeSlot         *slot
	lastCommitted      *slot
	lastAborted        *slot
	lastCancelled      *slot

	trace    []TraceEntry
	traceSeq uint64
	metrics  Metrics

	inject Injection

	reconnectSuppressedUntil map[string]time.Time

	// control measurement
	lastAdvanceResult *AdvanceResult
}

type participant struct {
	ID               string
	Incarnation      string
	Active           bool
	Superseded       map[string]bool
	ReleasedInc      map[string]bool
	Sequence         uint64
	Events           []StreamEvent
	NotifyCh         chan struct{}
	StreamOpen       bool
	StreamConnID     int
	CloseStream      bool
	AttachIDs        map[string]*attachRecord
	ExpiredAttachIDs map[string]bool
	Resets           map[string]*resetRecord
	ExpiredIdem      map[string]bool
	SuppressUntil    time.Time
	LastAttachAt     time.Time
}

type attachRecord struct {
	RequestHash string
	Incarnation string
	Epoch       string
	Expired     bool
}

type resetRecord struct {
	RequestHash string
	Incarnation string
	Epoch       string
	Committed   time.Time
}

type idemRecord struct {
	Key         string
	ContentHash string
	TimerID     string
	Order       int64
	LeaseToken  string
	Incarnation string
	Participant string
}

// New creates a mock authority from config.
func New(cfg Config) *Authority {
	cfg = cfg.normalized()
	a := &Authority{
		cfg:                      cfg,
		worldID:                  cfg.WorldID,
		epoch:                    cfg.Epoch,
		limits:                   cfg.Limits,
		bindings:                 cfg.Bindings,
		committed:                cfg.StartTime,
		visible:                  cfg.StartTime,
		frozen:                   true,
		waitCh:                   make(chan struct{}),
		participants:             make(map[string]*participant),
		timers:                   make(map[string]*timer),
		idemRecords:              make(map[string]*idemRecord),
		reconnectSuppressedUntil: make(map[string]time.Time),
	}
	a.metrics.StartedAtReal = time.Now().UTC().Format(time.RFC3339Nano)
	return a
}

func (a *Authority) broadcastLocked() {
	close(a.waitCh)
	a.waitCh = make(chan struct{})
}

// waitWhile must be called with a.mu held; it releases the lock while waiting
// and reacquires it before returning. cond is evaluated under the lock.
func (a *Authority) waitWhile(deadline time.Time, cond func() bool) bool {
	for {
		if cond() {
			return true
		}
		remain := time.Until(deadline)
		if remain <= 0 {
			return false
		}
		ch := a.waitCh
		a.mu.Unlock()
		t := time.NewTimer(remain)
		select {
		case <-ch:
		case <-t.C:
		}
		t.Stop()
		a.mu.Lock()
	}
}

func (a *Authority) participantLocked(id string) *participant {
	p := a.participants[id]
	if p == nil {
		p = &participant{
			ID:               id,
			Superseded:       make(map[string]bool),
			ReleasedInc:      make(map[string]bool),
			AttachIDs:        make(map[string]*attachRecord),
			ExpiredAttachIDs: make(map[string]bool),
			Resets:           make(map[string]*resetRecord),
			ExpiredIdem:      make(map[string]bool),
			NotifyCh:         make(chan struct{}),
		}
		a.participants[id] = p
		a.participantOrder = append(a.participantOrder, id)
	}
	return p
}

func (a *Authority) notifyParticipantLocked(p *participant) {
	if p.NotifyCh != nil {
		close(p.NotifyCh)
	}
	p.NotifyCh = make(chan struct{})
}

func (a *Authority) timerKey(pid, inc, timerID string) string {
	return pid + "\x00" + inc + "\x00" + timerID
}

func (a *Authority) findTimerLocked(pid, inc, timerID string) *timer {
	return a.timers[a.timerKey(pid, inc, timerID)]
}

func (a *Authority) appendEventLocked(p *participant, typ string, payload interface{}) StreamEvent {
	p.Sequence++
	ev := StreamEvent{
		ProtocolVersion: ProtocolVersion,
		WorldID:         a.worldID,
		Epoch:           a.epoch,
		ParticipantID:   p.ID,
		Incarnation:     p.Incarnation,
		Sequence:        p.Sequence,
		Type:            typ,
		Payload:         payload,
	}
	p.Events = append(p.Events, ev)
	max := a.limits.MaxStreamReplayEvents
	if len(p.Events) > max {
		p.Events = p.Events[len(p.Events)-max:]
	}
	a.metrics.StreamEvents++
	a.metrics.MessagesPerVirtualHr++
	a.notifyParticipantLocked(p)
	a.broadcastLocked()
	return ev
}

func (a *Authority) appendTraceLocked(e TraceEntry) {
	a.traceSeq++
	e.Seq = a.traceSeq
	e.RealTime = time.Now().UTC().Format(time.RFC3339Nano)
	if e.VirtualTime == "" {
		e.VirtualTime = FormatTime(a.visible)
	}
	a.trace = append(a.trace, e)
	max := a.limits.MaxTraceEvents
	if len(a.trace) > max {
		a.trace = a.trace[len(a.trace)-max:]
	}
	a.metrics.TraceEvents++
}

func (a *Authority) pendingTimersLocked(pid, inc string) []*timer {
	var out []*timer
	for _, t := range a.timers {
		if t.ParticipantID == pid && t.Incarnation == inc && t.State == "pending" {
			out = append(out, t)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].DueTime.Equal(out[j].DueTime) {
			return out[i].DueTime.Before(out[j].DueTime)
		}
		if out[i].OwnerID != out[j].OwnerID {
			return out[i].OwnerID < out[j].OwnerID
		}
		return out[i].TimerID < out[j].TimerID
	})
	return out
}

func (a *Authority) allPendingTimersLocked() []*timer {
	var out []*timer
	for _, t := range a.timers {
		if t.State == "pending" {
			out = append(out, t)
		}
	}
	sortTimers(out)
	return out
}

func sortTimers(ts []*timer) {
	sort.Slice(ts, func(i, j int) bool {
		if !ts[i].DueTime.Equal(ts[j].DueTime) {
			return ts[i].DueTime.Before(ts[j].DueTime)
		}
		if ts[i].OwnerID != ts[j].OwnerID {
			return ts[i].OwnerID < ts[j].OwnerID
		}
		return ts[i].TimerID < ts[j].TimerID
	})
}

func (a *Authority) activeParticipantsLocked() []*participant {
	var out []*participant
	for _, id := range a.participantOrder {
		p := a.participants[id]
		if p != nil && p.Active && p.Incarnation != "" {
			out = append(out, p)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (a *Authority) hasObligationsLocked(p *participant) bool {
	if p == nil {
		return false
	}
	for _, t := range a.timers {
		if t.ParticipantID == p.ID && t.State == "pending" {
			return true
		}
	}
	if a.activeSlot != nil {
		if _, ok := a.activeSlot.Participants[p.ID]; ok && a.activeSlot.Phase != "committed" {
			return true
		}
	}
	// The existence of a non-superseded active incarnation with admitted
	// identity is an obligation only when there are retained records or
	// timers; a fresh participant with no records has none.
	if p.Active && p.Incarnation != "" {
		// Attach idempotency records alone do not create business obligations,
		// but an un-acked committed slot would have been captured above.
		for _, r := range p.Resets {
			if r.Incarnation == p.Incarnation {
				return true
			}
		}
	}
	return false
}

func (a *Authority) pendingCountLocked() int {
	n := 0
	for _, t := range a.timers {
		if t.State == "pending" {
			n++
		}
	}
	return n
}

func (a *Authority) pendingCountForLocked(pid, inc string) int {
	n := 0
	for _, t := range a.timers {
		if t.ParticipantID == pid && t.Incarnation == inc && t.State == "pending" {
			n++
		}
	}
	return n
}

func canonicalJSON(v interface{}) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		return []byte("null")
	}
	var generic interface{}
	if err := json.Unmarshal(b, &generic); err != nil {
		return b
	}
	out, err := json.Marshal(generic)
	if err != nil {
		return b
	}
	return out
}

func canonicalRaw(raw []byte) []byte {
	var generic interface{}
	if err := json.Unmarshal(raw, &generic); err != nil {
		return raw
	}
	out, err := json.Marshal(generic)
	if err != nil {
		return raw
	}
	return out
}

func contentHashRaw(raw []byte) string {
	return string(canonicalRaw(raw))
}

func (a *Authority) nextLeaseLocked() string {
	a.leaseCounter++
	return fmt.Sprintf("lease-%d", a.leaseCounter)
}

func (a *Authority) nextIncarnationLocked() string {
	a.incarnationCounter++
	return fmt.Sprintf("I%d", a.incarnationCounter)
}

func (a *Authority) nextSlotIDLocked() string {
	a.slotCounter++
	return fmt.Sprintf("S-%d", a.slotCounter)
}

func (a *Authority) nextWakeIDLocked() string {
	a.wakeCounter++
	return fmt.Sprintf("W-%d", a.wakeCounter)
}

func (a *Authority) snapshotParticipantsLocked() []PartSum {
	out := make([]PartSum, 0, len(a.participantOrder))
	for _, id := range a.participantOrder {
		p := a.participants[id]
		if p == nil {
			continue
		}
		pending := 0
		if p.Incarnation != "" {
			pending = a.pendingCountForLocked(p.ID, p.Incarnation)
		}
		out = append(out, PartSum{
			ParticipantID:  p.ID,
			Incarnation:    p.Incarnation,
			Active:         p.Active,
			PendingTimers:  pending,
			Sequence:       p.Sequence,
			StreamOpen:     p.StreamOpen,
			HasObligations: a.hasObligationsLocked(p),
		})
	}
	return out
}
