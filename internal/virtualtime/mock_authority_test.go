package virtualtime

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// mockAuthority is a test-only v1 workload protocol authority/test server. It
// implements enough of the frozen protocol to exercise the M0 client package:
// attach/status/stream scoping, sequence domains, timers/idempotency, reset,
// slot acknowledgements/windows and slot event delivery. It is a test double,
// not a protocol owner or a production companion component.
type mockAuthority struct {
	mu        sync.Mutex
	worldID   string
	epoch     string
	committed time.Time
	limits    Limits
	tokens    map[string]string // participant_id -> bearer token (nil/empty disables auth)

	t         *testing.T
	server    *httptest.Server
	stopCh    chan struct{}
	closeOnce sync.Once

	participants map[string]*mockParticipant
	incCounter   int
	slot         *mockSlot

	attachCalls        int
	attachIDs          []string
	attachRequests     []AttachRequest
	statusCalls        int
	streamCalls        int
	streamSince        []string
	streamLastIDs      []string
	resetCalls         int
	resetIDs           []string
	timerRegisterCalls int
	cancelCalls        int
	ackCalls           map[string]int
	lastResetID        string

	dropAttachResponses    int
	dropResetResponses     int
	dropNextAck            map[string]int // op -> remaining drops
	streamCloseAfterReplay bool
	streamResyncNext       bool
	evictedBefore          uint64
	timerAsOfAhead         bool
	nextTimerLease         int
	lastReady              ReadyRequest
	totalRequests          int
	ackDelay               time.Duration
}

type mockParticipant struct {
	id            string
	incarnation   string
	superseded    map[string]bool
	timers        map[string]*mockTimer
	idem          map[string]mockTimerIdem
	expiredIdem   map[string]bool
	lastSeq       uint64
	events        []Event
	attachRecords map[string]mockAttachRecord
	resetRecords  map[string]mockResetRecord
	slotAcks      map[string]mockAckRecord
	wakeAcks      map[string]mockAckRecord
	notify        chan struct{}
}

type mockTimerIdem struct {
	hash    string
	timerID string
}

type mockTimer struct {
	Timer
	incarnation string
	batch       int
}

type mockAttachRecord struct {
	hash        string
	incarnation string
}

type mockResetRecord struct {
	hash string
	resp ResetResponse
}

type mockAckRecord struct {
	hash string
	resp AckResponse
}

type mockSlot struct {
	id             string
	time           time.Time
	target         time.Time
	phase          string
	drainToken     string
	readyStatus    string
	completeStatus string
	commitAcked    bool
	activeWake     *WakeEvent
	knownWakes     map[string]WakeEvent
	wakesAcked     map[string]bool
	incomplete     bool
	cancelReason   string
}

func newMockAuthority(t *testing.T) *mockAuthority {
	t.Helper()
	m := &mockAuthority{
		worldID:      "world-a",
		epoch:        "E1",
		committed:    time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC),
		limits:       DefaultLimits(),
		tokens:       map[string]string{"jaiscloud-aws-1": "test-token"},
		t:            t,
		stopCh:       make(chan struct{}),
		participants: map[string]*mockParticipant{},
		ackCalls:     map[string]int{},
		dropNextAck:  map[string]int{},
	}
	m.server = httptest.NewServer(http.HandlerFunc(m.serveHTTP))
	return m
}

func (m *mockAuthority) close() {
	m.closeOnce.Do(func() {
		close(m.stopCh)
		m.server.Close()
	})
}

func (m *mockAuthority) url() string { return m.server.URL }

func (m *mockAuthority) config(participantID string) Config {
	if participantID == "" {
		participantID = "jaiscloud-aws-1"
	}
	token := m.tokens[participantID]
	if token == "" {
		token = "test-token"
	}
	return Config{
		SourceURL:             m.server.URL,
		WorldID:               m.worldID,
		ParticipantID:         participantID,
		Token:                 token,
		AllowInsecureLoopback: true,
	}
}

func (m *mockAuthority) client(t *testing.T, participantID string, opts ...Option) *Client {
	t.Helper()
	base := []Option{
		WithSleep(func(ctx context.Context, d time.Duration) error { return nil }),
		WithRNG(func() float64 { return 0 }),
	}
	base = append(base, opts...)
	c, err := NewClient(m.config(participantID), base...)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return c
}

func (m *mockAuthority) ensureParticipantLocked(id string) *mockParticipant {
	p := m.participants[id]
	if p == nil {
		p = &mockParticipant{
			id: id, superseded: map[string]bool{},
			timers: map[string]*mockTimer{}, idem: map[string]mockTimerIdem{},
			expiredIdem: map[string]bool{}, attachRecords: map[string]mockAttachRecord{},
			resetRecords: map[string]mockResetRecord{}, slotAcks: map[string]mockAckRecord{},
			wakeAcks: map[string]mockAckRecord{}, notify: make(chan struct{}, 1),
		}
		m.participants[id] = p
	}
	return p
}

func (p *mockParticipant) hasObligationsLocked(m *mockAuthority) bool {
	if p.incarnation != "" {
		return true
	}
	if len(p.timers) > 0 {
		return true
	}
	if m.slot != nil {
		for _, w := range m.slot.knownWakes {
			_ = w
			return true
		}
	}
	return false
}

func (p *mockParticipant) notifyStream() {
	select {
	case p.notify <- struct{}{}:
	default:
	}
}

func writeMockJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeMockError(w http.ResponseWriter, status int, code Code, msg string, retryable bool) {
	writeMockJSON(w, status, ErrorEnvelope{Error: &Error{Code: code, Message: msg, Retryable: retryable}})
}

func abortConnection() {
	panic(http.ErrAbortHandler)
}

func (m *mockAuthority) authorize(w http.ResponseWriter, r *http.Request, participant string) bool {
	m.mu.Lock()
	expected, constrained := m.tokens[participant]
	m.mu.Unlock()
	return m.authorizeExpected(w, r, expected, constrained)
}

func (m *mockAuthority) authorizeLocked(w http.ResponseWriter, r *http.Request, participant string) bool {
	expected, constrained := m.tokens[participant]
	return m.authorizeExpected(w, r, expected, constrained)
}

func (m *mockAuthority) authorizeExpected(w http.ResponseWriter, r *http.Request, expected string, constrained bool) bool {
	if !constrained || expected == "" {
		return true
	}
	got := ""
	if r != nil {
		got = r.Header.Get("Authorization")
	}
	if got != "Bearer "+expected {
		writeMockError(w, http.StatusUnauthorized, CodeUnauthorized, "unauthorized participant token", false)
		return false
	}
	return true
}

func (m *mockAuthority) validateBodyIdentity(w http.ResponseWriter, protocol, world, epoch, participant, incarnation string, requireInc bool) bool {
	if protocol != ProtocolVersion {
		writeMockError(w, http.StatusConflict, CodeProtocolUnsupported, "unsupported protocol", false)
		return false
	}
	if world != m.worldID {
		writeMockError(w, http.StatusConflict, CodeWorldMismatch, "world mismatch", false)
		return false
	}
	if !m.authorizeLocked(w, nil, participant) {
		return false
	}
	if epoch != m.epoch {
		writeMockError(w, http.StatusConflict, CodeEpochMismatch, "epoch mismatch", false)
		return false
	}
	m.mu.Lock()
	p := m.participants[participant]
	m.mu.Unlock()
	if p == nil || p.incarnation == "" {
		writeMockError(w, http.StatusConflict, CodeParticipantRecovery, "participant has no active incarnation", false)
		return false
	}
	if incarnation != p.incarnation {
		if p.superseded[incarnation] {
			writeMockError(w, http.StatusConflict, CodeIncarnationSuperseded, "incarnation superseded", false)
		} else {
			writeMockError(w, http.StatusConflict, CodeParticipantRecovery, "unknown participant incarnation", false)
		}
		return false
	}
	if requireInc && incarnation == "" {
		writeMockError(w, http.StatusConflict, CodeParticipantRecovery, "missing incarnation", false)
		return false
	}
	return true
}

func (m *mockAuthority) serveHTTP(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	m.totalRequests++
	m.mu.Unlock()
	path := r.URL.Path
	switch {
	case r.Method == http.MethodPost && path == "/v1/attach":
		m.handleAttach(w, r)
	case r.Method == http.MethodGet && path == "/v1/status":
		m.handleStatus(w, r)
	case r.Method == http.MethodGet && path == "/v1/stream":
		m.handleStream(w, r)
	case r.Method == http.MethodPost && path == "/v1/timers":
		m.handleRegisterTimer(w, r)
	case r.Method == http.MethodPost && strings.HasPrefix(path, "/v1/timers/") && strings.HasSuffix(path, "/cancel"):
		m.handleCancelTimer(w, r)
	case r.Method == http.MethodPost && strings.HasPrefix(path, "/v1/participants/") && strings.HasSuffix(path, "/reset"):
		m.handleReset(w, r)
	case r.Method == http.MethodPost && strings.HasPrefix(path, "/v1/slots/") && strings.HasSuffix(path, "/ready"):
		m.handleSlotAck(w, r, "ready")
	case r.Method == http.MethodPost && strings.HasPrefix(path, "/v1/slots/") && strings.HasSuffix(path, "/cancel-ack"):
		m.handleSlotAck(w, r, "cancel-ack")
	case r.Method == http.MethodPost && strings.HasPrefix(path, "/v1/slots/") && strings.HasSuffix(path, "/complete"):
		m.handleSlotAck(w, r, "complete")
	case r.Method == http.MethodPost && strings.HasPrefix(path, "/v1/slots/") && strings.HasSuffix(path, "/commit-ack"):
		m.handleSlotAck(w, r, "commit-ack")
	case r.Method == http.MethodPost && strings.HasPrefix(path, "/v1/wakes/") && strings.HasSuffix(path, "/ack"):
		m.handleWakeAck(w, r)
	default:
		writeMockError(w, http.StatusNotFound, CodeConfigInvalid, "unknown mock authority route", false)
	}
}

func (m *mockAuthority) handleAttach(w http.ResponseWriter, r *http.Request) {
	var req AttachRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeMockError(w, http.StatusBadRequest, CodeConfigInvalid, "bad attach json", false)
		return
	}
	m.mu.Lock()
	m.attachCalls++
	m.attachIDs = append(m.attachIDs, req.AttachID)
	m.attachRequests = append(m.attachRequests, req)
	m.mu.Unlock()
	if req.ProtocolVersion != ProtocolVersion {
		writeMockError(w, http.StatusConflict, CodeProtocolUnsupported, "unsupported protocol", false)
		return
	}
	if req.WorldID != m.worldID {
		writeMockError(w, http.StatusConflict, CodeWorldMismatch, "world mismatch", false)
		return
	}
	if !m.authorize(w, r, req.ParticipantID) {
		return
	}

	m.mu.Lock()
	if req.ExpectedEpoch != "" && req.ExpectedEpoch != m.epoch {
		m.mu.Unlock()
		writeMockError(w, http.StatusConflict, CodeEpochMismatch, "expected epoch mismatch", false)
		return
	}
	p := m.ensureParticipantLocked(req.ParticipantID)
	hash := canonicalJSON(req)
	if rec, ok := p.attachRecords[req.AttachID]; ok {
		if rec.hash != hash {
			m.mu.Unlock()
			writeMockError(w, http.StatusConflict, CodeIdempotencyConflict, "attach_id reused with a different request", false)
			return
		}
		// Same logical attach retry: same incarnation and current snapshot.
		resp := m.snapshotAttachLocked(p, rec.incarnation)
		m.mu.Unlock()
		if m.takeDrop(&m.dropAttachResponses) {
			abortConnection()
			return
		}
		writeMockJSON(w, http.StatusOK, resp)
		return
	}
	incarnation := ""
	if req.RequestedIncarnation != "" {
		if p.incarnation == req.RequestedIncarnation {
			incarnation = p.incarnation
		} else if p.superseded[req.RequestedIncarnation] {
			m.mu.Unlock()
			writeMockJSON(w, http.StatusConflict, map[string]any{
				"error":               map[string]any{"code": CodeIncarnationSuperseded, "message": "incarnation superseded", "retryable": false},
				"current_incarnation": p.incarnation,
			})
			return
		} else if p.hasObligationsLocked(m) {
			m.mu.Unlock()
			writeMockError(w, http.StatusConflict, CodeParticipantRecovery, "participant recovery required", false)
			return
		}
	} else if p.hasObligationsLocked(m) {
		m.mu.Unlock()
		writeMockError(w, http.StatusConflict, CodeParticipantRecovery, "participant recovery required", false)
		return
	}
	eff := m.limits.WithDefaults()
	if req.ClientLimits.MaxCatchUpEvents < eff.MaxCatchUpEvents ||
		req.ClientLimits.MaxSameInstantCascades < eff.MaxSameInstantCascades ||
		req.ClientLimits.MaxPendingTimers < eff.MaxPendingTimers ||
		req.ClientLimits.MaxTraceEvents < eff.MaxTraceEvents {
		m.mu.Unlock()
		writeMockError(w, http.StatusConflict, CodeLimitsIncompatible, "client limits incompatible", false)
		return
	}
	if incarnation == "" {
		m.incCounter++
		incarnation = fmt.Sprintf("I%d", m.incCounter)
		if p.incarnation != "" && p.incarnation != incarnation {
			p.superseded[p.incarnation] = true
		}
		p.incarnation = incarnation
		p.lastSeq = 0
		p.events = nil
		p.timers = map[string]*mockTimer{}
		p.idem = map[string]mockTimerIdem{}
	}
	p.attachRecords[req.AttachID] = mockAttachRecord{hash: hash, incarnation: incarnation}
	resp := m.snapshotAttachLocked(p, incarnation)
	m.mu.Unlock()
	if m.takeDrop(&m.dropAttachResponses) {
		abortConnection()
		return
	}
	writeMockJSON(w, http.StatusOK, resp)
}

func (m *mockAuthority) takeDrop(counter *int) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if *counter > 0 {
		*counter--
		return true
	}
	return false
}

func (m *mockAuthority) snapshotAttachLocked(p *mockParticipant, incarnation string) AttachResponse {
	pending := m.pendingTimersLocked(p)
	var active *SlotSnapshot
	if m.slot != nil {
		active = m.slotSnapshotLocked(p)
	}
	return AttachResponse{
		ProtocolVersion:  ProtocolVersion,
		WorldID:          m.worldID,
		ParticipantID:    p.id,
		Incarnation:      incarnation,
		Epoch:            m.epoch,
		CommittedTime:    NewTimestamp(m.committed),
		SnapshotSequence: p.lastSeq,
		EffectiveLimits:  m.limits.WithDefaults(),
		ActiveSlot:       active,
		PendingTimers:    pending,
	}
}

func (m *mockAuthority) pendingTimersLocked(p *mockParticipant) []Timer {
	ids := make([]string, 0, len(p.timers))
	for id, t := range p.timers {
		if timerIsPending(t.Timer) {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	out := make([]Timer, 0, len(ids))
	for _, id := range ids {
		out = append(out, cloneTimer(p.timers[id].Timer))
	}
	return out
}

func (m *mockAuthority) slotSnapshotLocked(p *mockParticipant) *SlotSnapshot {
	if m.slot == nil {
		return nil
	}
	s := &SlotSnapshot{
		SlotID:         m.slot.id,
		Phase:          m.slot.phase,
		SlotTime:       NewTimestamp(m.slot.time),
		TargetTime:     NewTimestamp(m.slot.target),
		DrainToken:     m.slot.drainToken,
		ReadyStatus:    m.slot.readyStatus,
		CompleteStatus: m.slot.completeStatus,
		CommitAcked:    m.slot.commitAcked,
	}
	if m.slot.activeWake != nil && m.slot.phase == "active" {
		w := *m.slot.activeWake
		s.OutstandingWake = &w
	}
	return s
}

func (m *mockAuthority) handleStatus(w http.ResponseWriter, r *http.Request) {
	protocol := r.Header.Get(HeaderProtocol)
	world := r.Header.Get(HeaderWorld)
	participant := r.Header.Get(HeaderParticipant)
	epochH := r.Header.Get(HeaderEpoch)
	incH := r.Header.Get(HeaderIncarnation)
	m.mu.Lock()
	m.statusCalls++
	m.mu.Unlock()
	if protocol != ProtocolVersion {
		writeMockError(w, http.StatusConflict, CodeProtocolUnsupported, "unsupported protocol", false)
		return
	}
	if world != m.worldID {
		writeMockError(w, http.StatusConflict, CodeWorldMismatch, "world mismatch", false)
		return
	}
	if !m.authorize(w, r, participant) {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if epochH != "" && epochH != m.epoch {
		writeMockError(w, http.StatusConflict, CodeEpochMismatch, "epoch mismatch", false)
		return
	}
	p := m.ensureParticipantLocked(participant)
	if incH != "" {
		if p.incarnation != incH {
			if p.superseded[incH] {
				writeMockError(w, http.StatusConflict, CodeIncarnationSuperseded, "incarnation superseded", false)
			} else {
				writeMockError(w, http.StatusConflict, CodeParticipantRecovery, "unknown incarnation", false)
			}
			return
		}
		var incPtr *string = &p.incarnation
		resp := StatusResponse{
			ProtocolVersion: ProtocolVersion, WorldID: m.worldID, ParticipantID: p.id,
			Incarnation: incPtr, Epoch: m.epoch, CommittedTime: NewTimestamp(m.committed),
			SnapshotSequence: p.lastSeq, ActiveSlot: nil, PendingTimers: m.pendingTimersLocked(p),
		}
		if m.slot != nil {
			resp.ActiveSlot = m.slotSnapshotLocked(p)
		}
		writeMockJSON(w, http.StatusOK, resp)
		return
	}
	if p.hasObligationsLocked(m) || p.incarnation != "" {
		writeMockError(w, http.StatusConflict, CodeParticipantRecovery, "incarnation header required", false)
		return
	}
	writeMockJSON(w, http.StatusOK, StatusResponse{
		ProtocolVersion: ProtocolVersion, WorldID: m.worldID, ParticipantID: p.id,
		Incarnation: nil, Epoch: m.epoch, CommittedTime: NewTimestamp(m.committed),
		SnapshotSequence: 0, ActiveSlot: nil, PendingTimers: []Timer{},
	})
}

func (m *mockAuthority) validateGETHeaders(w http.ResponseWriter, r *http.Request, requireInc bool) (*mockParticipant, string, bool) {
	protocol := r.Header.Get(HeaderProtocol)
	world := r.Header.Get(HeaderWorld)
	participant := r.Header.Get(HeaderParticipant)
	epochH := r.Header.Get(HeaderEpoch)
	incH := r.Header.Get(HeaderIncarnation)
	m.mu.Lock()
	defer m.mu.Unlock()
	if protocol != ProtocolVersion {
		writeMockError(w, http.StatusConflict, CodeProtocolUnsupported, "unsupported protocol", false)
		return nil, "", false
	}
	if world != m.worldID {
		writeMockError(w, http.StatusConflict, CodeWorldMismatch, "world mismatch", false)
		return nil, "", false
	}
	if !m.authorizeLocked(w, r, participant) {
		return nil, "", false
	}
	if epochH != m.epoch {
		writeMockError(w, http.StatusConflict, CodeEpochMismatch, "epoch header mismatch", false)
		return nil, "", false
	}
	p := m.participants[participant]
	if p == nil || p.incarnation == "" {
		writeMockError(w, http.StatusConflict, CodeParticipantRecovery, "unknown participant", false)
		return nil, "", false
	}
	if requireInc && incH == "" {
		writeMockError(w, http.StatusConflict, CodeParticipantRecovery, "incarnation header required", false)
		return nil, "", false
	}
	if incH != "" && incH != p.incarnation {
		if p.superseded[incH] {
			writeMockError(w, http.StatusConflict, CodeIncarnationSuperseded, "incarnation superseded", false)
		} else {
			writeMockError(w, http.StatusConflict, CodeParticipantRecovery, "unknown incarnation", false)
		}
		return nil, "", false
	}
	return p, incH, true
}

func (m *mockAuthority) handleStream(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	m.streamCalls++
	sinceQ := r.URL.Query().Get("since")
	m.streamSince = append(m.streamSince, sinceQ)
	m.streamLastIDs = append(m.streamLastIDs, r.Header.Get(HeaderLastEventID))
	m.mu.Unlock()
	p, _, ok := m.validateGETHeaders(w, r, true)
	if !ok {
		return
	}
	sinceStr := r.Header.Get(HeaderLastEventID)
	if sinceStr == "" {
		sinceStr = r.URL.Query().Get("since")
	}
	var since uint64
	if sinceStr != "" {
		v, err := strconv.ParseUint(sinceStr, 10, 64)
		if err != nil {
			writeMockError(w, http.StatusBadRequest, CodeConfigInvalid, "invalid since", false)
			return
		}
		since = v
	}
	m.mu.Lock()
	if m.streamResyncNext {
		m.streamResyncNext = false
		m.mu.Unlock()
		writeMockError(w, http.StatusConflict, CodeResyncRequired, "resync required", true)
		return
	}
	if m.evictedBefore > 0 && since < m.evictedBefore-1 {
		m.mu.Unlock()
		writeMockError(w, http.StatusConflict, CodeResyncRequired, "cursor outside replay buffer", true)
		return
	}
	m.mu.Unlock()

	flusher, _ := w.(http.Flusher)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	if flusher != nil {
		flusher.Flush()
	}
	sent := since
	for {
		m.mu.Lock()
		var batch []Event
		for _, ev := range p.events {
			if ev.Sequence > sent {
				batch = append(batch, ev)
			}
		}
		closeAfter := m.streamCloseAfterReplay
		m.mu.Unlock()
		for _, ev := range batch {
			data, _ := json.Marshal(ev)
			fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", ev.Sequence, ev.Type, data)
			sent = ev.Sequence
		}
		if flusher != nil {
			flusher.Flush()
		}
		if closeAfter {
			return
		}
		// A short poll fallback avoids lost notifications when an old stream
		// handler on a closed connection races on the shared notify channel.
		ticker := time.NewTicker(2 * time.Millisecond)
		select {
		case <-r.Context().Done():
			ticker.Stop()
			return
		case <-m.stopCh:
			ticker.Stop()
			return
		case <-p.notify:
			ticker.Stop()
		case <-ticker.C:
			ticker.Stop()
		}
	}
}

func (m *mockAuthority) validatePOSTBody(w http.ResponseWriter, r *http.Request, protocol, world, epoch, participant, incarnation string) bool {
	if protocol != ProtocolVersion {
		writeMockError(w, http.StatusConflict, CodeProtocolUnsupported, "unsupported protocol", false)
		return false
	}
	if world != m.worldID {
		writeMockError(w, http.StatusConflict, CodeWorldMismatch, "world mismatch", false)
		return false
	}
	if !m.authorize(w, r, participant) {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if epoch != m.epoch {
		writeMockError(w, http.StatusConflict, CodeEpochMismatch, "epoch mismatch", false)
		return false
	}
	p := m.participants[participant]
	if p == nil || p.incarnation == "" {
		writeMockError(w, http.StatusConflict, CodeParticipantRecovery, "participant has no active incarnation", false)
		return false
	}
	if incarnation != p.incarnation {
		if p.superseded[incarnation] {
			writeMockError(w, http.StatusConflict, CodeIncarnationSuperseded, "incarnation superseded", false)
		} else {
			writeMockError(w, http.StatusConflict, CodeParticipantRecovery, "unknown incarnation", false)
		}
		return false
	}
	return true
}

func (m *mockAuthority) handleRegisterTimer(w http.ResponseWriter, r *http.Request) {
	var req TimerRegisterRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeMockError(w, http.StatusBadRequest, CodeConfigInvalid, "bad timer json", false)
		return
	}
	if !m.validatePOSTBody(w, r, req.ProtocolVersion, req.WorldID, req.Epoch, req.ParticipantID, req.Incarnation) {
		return
	}
	m.mu.Lock()
	m.timerRegisterCalls++
	p := m.ensureParticipantLocked(req.ParticipantID)
	// Bounded idempotency retention: simulated expired key.
	if p.expiredIdem[req.IdempotencyKey] {
		m.mu.Unlock()
		writeMockError(w, http.StatusGone, CodeIdempotencyExpired, "idempotency key expired", false)
		return
	}
	// Existing idempotency record.
	reqHash := canonicalJSON(struct {
		TimerID, OwnerID, Kind string
		DueTime                Timestamp
		Payload                json.RawMessage
	}{req.TimerID, req.OwnerID, req.Kind, req.DueTime, req.Payload})
	if prev, ok := p.idem[req.IdempotencyKey]; ok {
		if prev.hash != reqHash || prev.timerID != req.TimerID {
			m.mu.Unlock()
			writeMockError(w, http.StatusConflict, CodeIdempotencyConflict, "idempotency conflict", false)
			return
		}
		if t, ok := p.timers[prev.timerID]; ok {
			resp := m.timerResponseLocked(p, t)
			m.mu.Unlock()
			writeMockJSON(w, http.StatusOK, resp)
			return
		}
	}
	// Existing active timer with same timer_id: idempotent if identical request
	// (same idempotency key/payload), else conflict.
	if existing, ok := p.timers[req.TimerID]; ok && timerIsPending(existing.Timer) {
		if existing.IdempotencyKey == req.IdempotencyKey && existing.OwnerID == req.OwnerID && existing.DueTime.Equal(req.DueTime.Time) {
			resp := m.timerResponseLocked(p, existing)
			m.mu.Unlock()
			writeMockJSON(w, http.StatusOK, resp)
			return
		}
		m.mu.Unlock()
		writeMockError(w, http.StatusConflict, CodeTimerConflict, "timer conflict", false)
		return
	}
	// Slot context validation.
	if m.slot != nil {
		switch m.slot.phase {
		case "preparing":
			if req.DrainToken == "" || req.DrainToken != m.slot.drainToken {
				m.mu.Unlock()
				writeMockError(w, http.StatusConflict, CodeSlotFenced, "drain token required/fenced", false)
				return
			}
			if req.DueTime.Time.Before(m.slot.time) {
				m.slot.cancelReason = string(CodeLateTimerBeforeSlot)
				// A late drain registration is rejected with no timer stored.
				m.mu.Unlock()
				writeMockError(w, http.StatusUnprocessableEntity, CodeTimerBeforeSlot, "timer due before slot time", false)
				return
			}
		case "active", "draining":
			if m.slot.activeWake == nil || req.WakeToken == "" || req.WakeToken != m.slot.activeWake.LeaseToken {
				m.mu.Unlock()
				writeMockError(w, http.StatusConflict, CodeSlotFenced, "wake token required/fenced", false)
				return
			}
			if req.DueTime.Time.Before(m.slot.time) {
				m.mu.Unlock()
				writeMockError(w, http.StatusUnprocessableEntity, CodeTimerInPast, "timer due in past", false)
				return
			}
		default:
			m.mu.Unlock()
			writeMockError(w, http.StatusConflict, CodeSlotFenced, "timer registration fenced during slot", false)
			return
		}
	}
	// Healthy idle past-due check.
	idle := m.slot == nil || m.slot.phase == "committed" || m.slot.phase == "aborted"
	if idle && req.DueTime.Time.Before(m.committed) {
		m.mu.Unlock()
		writeMockError(w, http.StatusUnprocessableEntity, CodeTimerInPast, "past-due timer rejected", false)
		return
	}
	if len(p.timers) >= m.limits.WithDefaults().MaxPendingTimers {
		m.mu.Unlock()
		writeMockError(w, http.StatusTooManyRequests, CodeTooManyTimers, "too many timers", false)
		return
	}
	m.nextTimerLease++
	lease := fmt.Sprintf("lease-%d", m.nextTimerLease)
	stored := Timer{
		TimerID: req.TimerID, IdempotencyKey: req.IdempotencyKey, OwnerID: req.OwnerID,
		DueTime: req.DueTime, Kind: req.Kind, Payload: append([]byte(nil), req.Payload...),
		State: "pending", LeaseToken: lease,
	}
	batch := 0
	if m.slot != nil && (m.slot.phase == "active" || m.slot.phase == "draining") && m.slot.activeWake != nil && !stored.DueTime.Time.After(m.slot.time) {
		batch = m.slot.activeWake.BatchIndex + 1
	}
	p.timers[req.TimerID] = &mockTimer{Timer: stored, incarnation: p.incarnation, batch: batch}
	p.idem[req.IdempotencyKey] = mockTimerIdem{hash: reqHash, timerID: req.TimerID}
	resp := m.timerResponseLocked(p, p.timers[req.TimerID])
	m.mu.Unlock()
	writeMockJSON(w, http.StatusOK, resp)
}

func (m *mockAuthority) timerResponseLocked(p *mockParticipant, t *mockTimer) TimerRegisterResponse {
	asOf := p.lastSeq
	if m.timerAsOfAhead {
		asOf = p.lastSeq + 1
	}
	return TimerRegisterResponse{
		ProtocolVersion: ProtocolVersion, WorldID: m.worldID, Epoch: m.epoch,
		ParticipantID: p.id, Incarnation: p.incarnation,
		Timer: cloneTimer(t.Timer), State: t.State, LeaseToken: t.LeaseToken, AsOfSequence: asOf,
	}
}

func (m *mockAuthority) handleCancelTimer(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	timerID := strings.TrimSuffix(strings.TrimPrefix(path, "/v1/timers/"), "/cancel")
	var req TimerCancelRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeMockError(w, http.StatusBadRequest, CodeConfigInvalid, "bad cancel json", false)
		return
	}
	if req.TimerID == "" {
		req.TimerID = timerID
	}
	if !m.validatePOSTBody(w, r, req.ProtocolVersion, req.WorldID, req.Epoch, req.ParticipantID, req.Incarnation) {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cancelCalls++
	p := m.ensureParticipantLocked(req.ParticipantID)
	t := p.timers[timerID]
	if t == nil {
		writeMockError(w, http.StatusNotFound, CodeTimerConflict, "timer not found", false)
		return
	}
	if timerIsPending(t.Timer) && m.slot != nil && m.slotFenceActiveLocked() && !t.DueTime.Time.After(m.slot.time) {
		writeMockError(w, http.StatusConflict, CodeTimerLocked, "timer locked by active slot fence", false)
		return
	}
	t.State = "canceled"
	resp := TimerCancelResponse{
		ProtocolVersion: ProtocolVersion, WorldID: m.worldID, Epoch: m.epoch,
		ParticipantID: p.id, Incarnation: p.incarnation,
		Timer: cloneTimer(t.Timer), TimerID: timerID, State: t.State, LeaseToken: t.LeaseToken,
		AsOfSequence: p.lastSeq,
	}
	writeMockJSON(w, http.StatusOK, resp)
}

func (m *mockAuthority) slotFenceActiveLocked() bool {
	if m.slot == nil {
		return false
	}
	switch m.slot.phase {
	case "preparing", "ready", "preparing-reselect", "active", "draining":
		return true
	}
	return false
}

func (m *mockAuthority) handleReset(w http.ResponseWriter, r *http.Request) {
	var req ResetRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeMockError(w, http.StatusBadRequest, CodeConfigInvalid, "bad reset json", false)
		return
	}
	if req.ProtocolVersion != ProtocolVersion || req.WorldID != m.worldID {
		writeMockError(w, http.StatusConflict, CodeWorldMismatch, "world/protocol mismatch", false)
		return
	}
	if !m.authorize(w, r, req.ParticipantID) {
		return
	}
	m.mu.Lock()
	m.resetCalls++
	m.resetIDs = append(m.resetIDs, req.ResetID)
	m.lastResetID = req.ResetID
	if req.ExpectedEpoch != "" && req.ExpectedEpoch != m.epoch {
		m.mu.Unlock()
		writeMockError(w, http.StatusConflict, CodeEpochMismatch, "epoch mismatch", false)
		return
	}
	p := m.ensureParticipantLocked(req.ParticipantID)
	hash := canonicalJSON(req)
	if rec, ok := p.resetRecords[req.ResetID]; ok {
		if rec.hash != hash {
			m.mu.Unlock()
			writeMockError(w, http.StatusConflict, CodeIdempotencyConflict, "reset_id conflict", false)
			return
		}
		resp := rec.resp
		m.mu.Unlock()
		if m.takeDrop(&m.dropResetResponses) {
			abortConnection()
			return
		}
		writeMockJSON(w, http.StatusOK, resp)
		return
	}
	if m.slot != nil && m.slotFenceActiveLocked() {
		m.mu.Unlock()
		writeMockError(w, http.StatusServiceUnavailable, CodeUnavailable, "slot active; reset unavailable", true)
		return
	}
	if req.ExpectedIncarnation != "" && req.ExpectedIncarnation != p.incarnation {
		m.mu.Unlock()
		writeMockError(w, http.StatusConflict, CodeIncarnationSuperseded, "expected incarnation superseded", false)
		return
	}
	if p.incarnation != "" {
		p.superseded[p.incarnation] = true
	}
	m.incCounter++
	newInc := fmt.Sprintf("I%d", m.incCounter)
	p.incarnation = newInc
	p.timers = map[string]*mockTimer{}
	p.idem = map[string]mockTimerIdem{}
	p.lastSeq = 0
	p.events = nil
	p.slotAcks = map[string]mockAckRecord{}
	p.wakeAcks = map[string]mockAckRecord{}
	resp := ResetResponse{
		ProtocolVersion: ProtocolVersion, WorldID: m.worldID, ParticipantID: p.id,
		Epoch: m.epoch, Incarnation: newInc, CommittedTime: NewTimestamp(m.committed),
		SnapshotSequence: 0,
	}
	p.resetRecords[req.ResetID] = mockResetRecord{hash: hash, resp: resp}
	m.mu.Unlock()
	if m.takeDrop(&m.dropResetResponses) {
		abortConnection()
		return
	}
	writeMockJSON(w, http.StatusOK, resp)
}

func (m *mockAuthority) handleSlotAck(w http.ResponseWriter, r *http.Request, op string) {
	m.mu.Lock()
	delay := m.ackDelay
	m.mu.Unlock()
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-m.stopCh:
			return
		}
	}
	var raw map[string]json.RawMessage
	body, _ := io.ReadAll(r.Body)
	_ = json.Unmarshal(body, &raw)
	var ident struct {
		ProtocolVersion, WorldID, Epoch, ParticipantID, Incarnation, SlotID, Status, Reason string
	}
	_ = json.Unmarshal(body, &ident) // not used; decode below per op
	var reqReady ReadyRequest
	var reqCancel CancelAckRequest
	var reqComplete CompleteRequest
	var reqCommit CommitAckRequest
	var slotID, participant, incarnation, epoch string
	var hash string
	switch op {
	case "ready":
		_ = json.Unmarshal(body, &reqReady)
		slotID, participant, incarnation, epoch = reqReady.SlotID, reqReady.ParticipantID, reqReady.Incarnation, reqReady.Epoch
		hash = canonicalJSON(reqReady)
		if reqReady.ProtocolVersion != ProtocolVersion || reqReady.WorldID != m.worldID { /* handled below */
		}
	case "cancel-ack":
		_ = json.Unmarshal(body, &reqCancel)
		slotID, participant, incarnation, epoch = reqCancel.SlotID, reqCancel.ParticipantID, reqCancel.Incarnation, reqCancel.Epoch
		hash = canonicalJSON(reqCancel)
	case "complete":
		_ = json.Unmarshal(body, &reqComplete)
		slotID, participant, incarnation, epoch = reqComplete.SlotID, reqComplete.ParticipantID, reqComplete.Incarnation, reqComplete.Epoch
		hash = canonicalJSON(reqComplete)
	case "commit-ack":
		_ = json.Unmarshal(body, &reqCommit)
		slotID, participant, incarnation, epoch = reqCommit.SlotID, reqCommit.ParticipantID, reqCommit.Incarnation, reqCommit.Epoch
		hash = canonicalJSON(reqCommit)
	}
	_ = raw
	var protocol, world string
	switch op {
	case "ready":
		protocol, world = reqReady.ProtocolVersion, reqReady.WorldID
	case "cancel-ack":
		protocol, world = reqCancel.ProtocolVersion, reqCancel.WorldID
	case "complete":
		protocol, world = reqComplete.ProtocolVersion, reqComplete.WorldID
	case "commit-ack":
		protocol, world = reqCommit.ProtocolVersion, reqCommit.WorldID
	}
	if !m.validatePOSTBody(w, r, protocol, world, epoch, participant, incarnation) {
		return
	}
	// Path slot id must match body.
	pathSlot := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/slots/"), "/"+op)
	if pathSlot != slotID {
		writeMockError(w, http.StatusConflict, CodeSlotFenced, "slot path/body mismatch", false)
		return
	}
	m.mu.Lock()
	m.ackCalls[op]++
	p := m.ensureParticipantLocked(participant)
	if m.slot == nil || m.slot.id != slotID {
		m.mu.Unlock()
		writeMockError(w, http.StatusConflict, CodeSlotFenced, "unknown/fenced slot", false)
		return
	}
	inWindow := false
	switch op {
	case "ready":
		inWindow = m.slot.phase == "preparing" || m.slot.phase == "ready"
	case "cancel-ack":
		inWindow = m.slot.phase == "preparing-reselect"
	case "complete":
		inWindow = m.slot.phase == "draining"
	case "commit-ack":
		inWindow = m.slot.phase == "committed"
	}
	if !inWindow {
		m.mu.Unlock()
		writeMockError(w, http.StatusConflict, CodeSlotFenced, "ack outside acceptance window", false)
		return
	}
	key := op + "|" + slotID
	if rec, ok := p.slotAcks[key]; ok {
		if rec.hash != hash {
			m.mu.Unlock()
			writeMockError(w, http.StatusConflict, CodeAckConflict, "conflicting ack retry", false)
			return
		}
		m.mu.Unlock()
		if m.takeDrop2("ack:" + op) {
			abortConnection()
			return
		}
		writeMockJSON(w, http.StatusOK, rec.resp)
		return
	}
	resp := AckResponse{
		ProtocolVersion: ProtocolVersion, WorldID: m.worldID, Epoch: m.epoch,
		ParticipantID: participant, Incarnation: incarnation, SlotID: slotID,
		AsOfSequence: p.lastSeq,
	}
	switch op {
	case "ready":
		m.lastReady = reqReady
		m.slot.readyStatus = reqReady.Status
		if reqReady.Status == "incomplete" {
			m.slot.incomplete = true
		}
		resp.Status = reqReady.Status
	case "cancel-ack":
		resp.Status = reqCancel.Status
		if reqCancel.Status == "ok" || reqCancel.Status == "" {
			m.slot.phase = "preparing-reselect"
		}
	case "complete":
		m.slot.completeStatus = reqComplete.Status
		if reqComplete.Status == "incomplete" {
			m.slot.incomplete = true
		}
		resp.Status = reqComplete.Status
	case "commit-ack":
		m.slot.commitAcked = true
		resp.Status = "ok"
	}
	p.slotAcks[key] = mockAckRecord{hash: hash, resp: resp}
	drop := m.dropNextAck[op]
	if drop > 0 {
		m.dropNextAck[op] = drop - 1
		m.mu.Unlock()
		abortConnection()
		return
	}
	m.mu.Unlock()
	writeMockJSON(w, http.StatusOK, resp)
}

func (m *mockAuthority) takeDrop2(key string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.dropNextAck[key] > 0 {
		m.dropNextAck[key]--
		return true
	}
	return false
}

func (m *mockAuthority) handleWakeAck(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var req WakeAckRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeMockError(w, http.StatusBadRequest, CodeConfigInvalid, "bad wake ack json", false)
		return
	}
	pathWake := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/wakes/"), "/ack")
	if pathWake != req.WakeID {
		writeMockError(w, http.StatusConflict, CodeSlotFenced, "wake path/body mismatch", false)
		return
	}
	if !m.validatePOSTBody(w, r, req.ProtocolVersion, req.WorldID, req.Epoch, req.ParticipantID, req.Incarnation) {
		return
	}
	m.mu.Lock()
	m.ackCalls["wake"]++
	p := m.ensureParticipantLocked(req.ParticipantID)
	if m.slot == nil || m.slot.id != req.SlotID || (m.slot.phase != "active" && m.slot.phase != "draining") {
		m.mu.Unlock()
		writeMockError(w, http.StatusConflict, CodeSlotFenced, "wake ack outside window", false)
		return
	}
	key := req.SlotID + "|" + req.WakeID + "|" + req.LeaseToken
	hash := canonicalJSON(req)
	if rec, ok := p.wakeAcks[key]; ok {
		if rec.hash != hash {
			m.mu.Unlock()
			writeMockError(w, http.StatusConflict, CodeAckConflict, "conflicting wake ack", false)
			return
		}
		resp := rec.resp
		m.mu.Unlock()
		writeMockJSON(w, http.StatusOK, resp)
		return
	}
	resp := AckResponse{
		ProtocolVersion: ProtocolVersion, WorldID: m.worldID, Epoch: m.epoch,
		ParticipantID: req.ParticipantID, Incarnation: req.Incarnation,
		SlotID: req.SlotID, WakeID: req.WakeID, Result: req.Result,
		AsOfSequence: p.lastSeq,
	}
	p.wakeAcks[key] = mockAckRecord{hash: hash, resp: resp}
	if req.Result == AckIncomplete {
		m.slot.incomplete = true
	}
	if req.Result == AckOK || req.Result == AckFailed || req.Result == AckRetry {
		timerID := ""
		if w, ok := m.slot.knownWakes[req.WakeID]; ok {
			timerID = w.TimerID
		} else if m.slot.activeWake != nil && m.slot.activeWake.WakeID == req.WakeID {
			timerID = m.slot.activeWake.TimerID
		}
		if t, ok := p.timers[timerID]; ok {
			t.State = "terminal"
		}
	}
	drop := m.dropNextAck["wake"]
	if drop > 0 {
		m.dropNextAck["wake"] = drop - 1
		m.mu.Unlock()
		abortConnection()
		return
	}
	m.mu.Unlock()
	writeMockJSON(w, http.StatusOK, resp)
}

// --- race-safe test accessors ---

func (m *mockAuthority) setEpoch(epoch string) {
	m.mu.Lock()
	m.epoch = epoch
	m.mu.Unlock()
}
func (m *mockAuthority) setToken(participantID, token string) {
	m.mu.Lock()
	m.tokens[participantID] = token
	m.mu.Unlock()
}
func (m *mockAuthority) setDropAttachResponses(n int) {
	m.mu.Lock()
	m.dropAttachResponses = n
	m.mu.Unlock()
}
func (m *mockAuthority) setDropResetResponses(n int) {
	m.mu.Lock()
	m.dropResetResponses = n
	m.mu.Unlock()
}
func (m *mockAuthority) setDropNextAck(op string, n int) {
	m.mu.Lock()
	m.dropNextAck[op] = n
	m.mu.Unlock()
}
func (m *mockAuthority) setStreamResyncNext(b bool) {
	m.mu.Lock()
	m.streamResyncNext = b
	m.mu.Unlock()
}
func (m *mockAuthority) setStreamCloseAfterReplay(b bool) {
	m.mu.Lock()
	m.streamCloseAfterReplay = b
	m.mu.Unlock()
}
func (m *mockAuthority) setEvictedBefore(n uint64) {
	m.mu.Lock()
	m.evictedBefore = n
	m.mu.Unlock()
}
func (m *mockAuthority) setTimerAsOfAhead(b bool) {
	m.mu.Lock()
	m.timerAsOfAhead = b
	m.mu.Unlock()
}
func (m *mockAuthority) setMaxPendingTimers(n int) {
	m.mu.Lock()
	m.limits.MaxPendingTimers = n
	m.mu.Unlock()
}
func (m *mockAuthority) setLimits(fn func(*Limits)) {
	m.mu.Lock()
	fn(&m.limits)
	m.mu.Unlock()
}
func (m *mockAuthority) setAckDelay(d time.Duration) {
	m.mu.Lock()
	m.ackDelay = d
	m.mu.Unlock()
}
func (m *mockAuthority) requestCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.totalRequests
}
func (m *mockAuthority) timerRegisterCallCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.timerRegisterCalls
}
func (m *mockAuthority) streamRequests() ([]string, []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.streamSince...), append([]string(nil), m.streamLastIDs...)
}
func (m *mockAuthority) statusCallCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.statusCalls
}
func (m *mockAuthority) attachCallsCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.attachCalls
}
func (m *mockAuthority) attachIDsCopy() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.attachIDs...)
}
func (m *mockAuthority) attachRequestLast() AttachRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.attachRequests) == 0 {
		return AttachRequest{}
	}
	return m.attachRequests[len(m.attachRequests)-1]
}
func (m *mockAuthority) attachRequestCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.attachRequests)
}
func (m *mockAuthority) attachRequestsCopy() []AttachRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]AttachRequest(nil), m.attachRequests...)
}
func (m *mockAuthority) incarnationCounter() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.incCounter
}
func (m *mockAuthority) resetIDsCopy() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.resetIDs...)
}
func (m *mockAuthority) cancelCallsCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.cancelCalls
}
func (m *mockAuthority) participantCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.participants)
}
func (m *mockAuthority) ackCount(op string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ackCalls[op]
}
func (m *mockAuthority) slotReadyStatus() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.slot == nil {
		return ""
	}
	return m.slot.readyStatus
}
func (m *mockAuthority) slotCompleteStatus() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.slot == nil {
		return ""
	}
	return m.slot.completeStatus
}
func (m *mockAuthority) slotCommitAcked() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.slot != nil && m.slot.commitAcked
}
func (m *mockAuthority) lastReadyRequest() ReadyRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := m.lastReady
	cp.PendingTimers = append([]Timer(nil), m.lastReady.PendingTimers...)
	return cp
}
func (m *mockAuthority) hasTimer(participantID, timerID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := m.participants[participantID]
	if p == nil {
		return false
	}
	_, ok := p.timers[timerID]
	return ok
}

// --- control helpers used by tests ---

func (m *mockAuthority) appendEventLocked(p *mockParticipant, typ EventType, payload any) Event {
	var payloadRaw json.RawMessage
	if payload != nil {
		b, _ := json.Marshal(payload)
		payloadRaw = b
	}
	p.lastSeq++
	ev := Event{
		ProtocolVersion: ProtocolVersion,
		WorldID:         m.worldID,
		Epoch:           m.epoch,
		ParticipantID:   p.id,
		Incarnation:     p.incarnation,
		Sequence:        p.lastSeq,
		Type:            typ,
		Payload:         payloadRaw,
	}
	p.events = append(p.events, ev)
	p.notifyStream()
	return ev
}

func (m *mockAuthority) appendEvent(participantID string, typ EventType, payload any) Event {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := m.ensureParticipantLocked(participantID)
	return m.appendEventLocked(p, typ, payload)
}

func (m *mockAuthority) appendEventAll(typ EventType, payload any) map[string]Event {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[string]Event{}
	for id, p := range m.participants {
		if p.incarnation != "" {
			out[id] = m.appendEventLocked(p, typ, payload)
		}
	}
	return out
}

func (m *mockAuthority) setSlot(s *mockSlot) {
	m.mu.Lock()
	m.slot = s
	m.mu.Unlock()
}

func (m *mockAuthority) setActiveWake(slotID string, wake *WakeEvent) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.slot == nil || m.slot.id != slotID {
		return
	}
	if wake == nil {
		m.slot.activeWake = nil
		return
	}
	w := *wake
	m.slot.activeWake = &w
	if m.slot.knownWakes == nil {
		m.slot.knownWakes = map[string]WakeEvent{}
	}
	m.slot.knownWakes[w.WakeID] = w
}

func (m *mockAuthority) wakeAckResult(slotID, wakeID, lease string) (AckResult, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := m.participants["jaiscloud-aws-1"]
	if p == nil {
		return "", false
	}
	rec, ok := p.wakeAcks[slotID+"|"+wakeID+"|"+lease]
	if !ok {
		return "", false
	}
	return rec.resp.Result, true
}

func (m *mockAuthority) setSlotPhase(phase string) {
	m.mu.Lock()
	if m.slot != nil {
		m.slot.phase = phase
	}
	m.mu.Unlock()
}

func (m *mockAuthority) participantState(participantID string) *mockParticipant {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.participants[participantID]
}

func (m *mockAuthority) timerCount(participantID string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := m.participants[participantID]
	if p == nil {
		return 0
	}
	return len(p.timers)
}

func (m *mockAuthority) pendingTimerCount(participantID string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := m.participants[participantID]
	if p == nil {
		return 0
	}
	n := 0
	for _, t := range p.timers {
		if timerIsPending(t.Timer) {
			n++
		}
	}
	return n
}

func (m *mockAuthority) pendingTimersByBatch(slotTime time.Time) map[int][]string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[int][]string{}
	for _, p := range m.participants {
		for _, t := range p.timers {
			if !timerIsPending(t.Timer) || t.DueTime.Time.After(slotTime.UTC()) {
				continue
			}
			out[t.batch] = append(out[t.batch], t.TimerID)
		}
	}
	for b := range out {
		sort.Strings(out[b])
	}
	return out
}

// selectSlotTimeLocked models the authority invariant: the selected slot instant
// is never before committed_time; earliest due timer <= target wins, otherwise
// an idle slot at target.
func (m *mockAuthority) selectSlotTime(target time.Time) time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	best := time.Time{}
	found := false
	for _, p := range m.participants {
		for _, t := range p.timers {
			if !timerIsPending(t.Timer) {
				continue
			}
			d := t.DueTime.Time.UTC()
			if d.Before(m.committed) || d.After(target) {
				continue
			}
			if !found || d.Before(best) {
				best = d
				found = true
			}
		}
	}
	if found {
		if best.Before(m.committed) {
			return m.committed
		}
		return best
	}
	if target.Before(m.committed) {
		return m.committed
	}
	return target
}

func (m *mockAuthority) sortedPendingDue(slotTime time.Time) []Timer {
	m.mu.Lock()
	defer m.mu.Unlock()
	var all []Timer
	for _, p := range m.participants {
		for _, t := range p.timers {
			if timerIsPending(t.Timer) && !t.DueTime.Time.After(slotTime) {
				all = append(all, cloneTimer(t.Timer))
			}
		}
	}
	sort.Slice(all, func(i, j int) bool {
		if !all[i].DueTime.Time.Equal(all[j].DueTime.Time) {
			return all[i].DueTime.Time.Before(all[j].DueTime.Time)
		}
		if all[i].OwnerID != all[j].OwnerID {
			return all[i].OwnerID < all[j].OwnerID
		}
		return all[i].TimerID < all[j].TimerID
	})
	return all
}

func (m *mockAuthority) slotIncomplete() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.slot != nil && m.slot.incomplete
}

func (m *mockAuthority) slotPhase() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.slot == nil {
		return ""
	}
	return m.slot.phase
}

func (m *mockAuthority) slotCancelReason() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.slot == nil {
		return ""
	}
	return m.slot.cancelReason
}

func (m *mockAuthority) slotAckCount(op string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ackCalls[op]
}

func (m *mockAuthority) rawRequest(t *testing.T, method, path string, headers map[string]string, body any) (*http.Response, []byte) {
	t.Helper()
	var rdr io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rdr = strings.NewReader(string(b))
	}
	req, err := http.NewRequest(method, m.server.URL+path, rdr)
	if err != nil {
		t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	return resp, data
}
