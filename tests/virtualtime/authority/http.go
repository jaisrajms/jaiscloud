package authority

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const maxBodyBytes = 8 << 20

// Server exposes the mock authority workload protocol and test control APIs.
type Server struct {
	A *Authority
}

// NewServer wraps an Authority.
func NewServer(a *Authority) *Server {
	return &Server{A: a}
}

// Handler returns the HTTP handler with workload /v1 routes and /_control
// test-driver routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/attach", s.handleAttach)
	mux.HandleFunc("GET /v1/status", s.handleStatus)
	mux.HandleFunc("GET /v1/stream", s.handleStream)
	mux.HandleFunc("POST /v1/timers", s.handleTimerRegister)
	mux.HandleFunc("POST /v1/timers/{timer_id}/cancel", s.handleTimerCancel)
	mux.HandleFunc("POST /v1/slots/{slot_id}/ready", s.handleReady)
	mux.HandleFunc("POST /v1/slots/{slot_id}/cancel-ack", s.handleCancelAck)
	mux.HandleFunc("POST /v1/slots/{slot_id}/complete", s.handleComplete)
	mux.HandleFunc("POST /v1/slots/{slot_id}/commit-ack", s.handleCommitAck)
	mux.HandleFunc("POST /v1/wakes/{wake_id}/ack", s.handleWakeAck)
	mux.HandleFunc("POST /v1/participants/{participant_id}/reset", s.handleReset)

	mux.HandleFunc("GET /_control/health", s.handleControlHealth)
	mux.HandleFunc("GET /_control/status", s.handleControlStatus)
	mux.HandleFunc("GET /_control/metrics", s.handleControlMetrics)
	mux.HandleFunc("GET /_control/trace", s.handleControlTrace)
	mux.HandleFunc("POST /_control/freeze", s.handleControlFreeze)
	mux.HandleFunc("POST /_control/seed", s.handleControlSeed)
	mux.HandleFunc("POST /_control/advance", s.handleControlAdvance)
	mux.HandleFunc("POST /_control/step", s.handleControlStep)
	mux.HandleFunc("POST /_control/run-until-idle", s.handleControlRunUntilIdle)
	mux.HandleFunc("POST /_control/inject", s.handleControlInject)
	mux.HandleFunc("POST /_control/limits", s.handleControlLimits)
	mux.HandleFunc("POST /_control/recover", s.handleControlRecover)
	return mux
}

func writeJSON(w http.ResponseWriter, status int, body interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(body)
}

func writeErr(w http.ResponseWriter, status int, err *Error, protocol, world, participant, epoch string) {
	body := map[string]interface{}{
		"error": map[string]interface{}{
			"code":      err.Code,
			"message":   err.Message,
			"retryable": err.Retryable,
		},
	}
	if protocol != "" {
		body["protocol_version"] = protocol
	}
	if world != "" {
		body["world_id"] = world
	}
	if participant != "" {
		body["participant_id"] = participant
	}
	if epoch != "" {
		body["epoch"] = epoch
	}
	if err.CurrentIncarnation != "" {
		body["current_incarnation"] = err.CurrentIncarnation
	}
	writeJSON(w, status, body)
}

func (s *Server) auth(r *http.Request) (Binding, *Error) {
	h := r.Header.Get("Authorization")
	if !strings.HasPrefix(h, "Bearer ") {
		return Binding{}, errUnauthorized("missing or unsupported Authorization bearer token")
	}
	token := strings.TrimSpace(strings.TrimPrefix(h, "Bearer "))
	if token == "" {
		return Binding{}, errUnauthorized("empty bearer token")
	}
	b, ok := s.A.bindings[token]
	if !ok {
		return Binding{}, errUnauthorized("unknown bearer token")
	}
	if b.WorldID != s.A.worldID {
		return Binding{}, errConflict("VirtualTimeWorldMismatch", "token is not bound to this authority world")
	}
	return b, nil
}

func readBody(r *http.Request) ([]byte, *Error) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes+1))
	if err != nil {
		return nil, errBadRequest("InvalidRequest", "could not read request body")
	}
	if len(body) > maxBodyBytes {
		return nil, errBadRequest("InvalidRequest", "request body too large")
	}
	return body, nil
}

func (s *Server) getHeaders(r *http.Request, binding Binding) (epoch, inc string, err *Error) {
	proto := r.Header.Get("X-Virtual-Time-Protocol")
	world := r.Header.Get("X-Virtual-Time-World")
	part := r.Header.Get("X-Virtual-Time-Participant")
	if proto != ProtocolVersion {
		return "", "", errConflict("VirtualTimeProtocolUnsupported", "missing or unsupported X-Virtual-Time-Protocol header")
	}
	if world != s.A.worldID || world != binding.WorldID {
		return "", "", errConflict("VirtualTimeWorldMismatch", "X-Virtual-Time-World does not match authority/token world")
	}
	if part == "" || part != binding.ParticipantID {
		return "", "", errForbidden("VirtualTimeParticipantMismatch", "X-Virtual-Time-Participant does not match authenticated participant")
	}
	return r.Header.Get("X-Virtual-Time-Epoch"), r.Header.Get("X-Virtual-Time-Incarnation"), nil
}

func (s *Server) handleAttach(w http.ResponseWriter, r *http.Request) {
	binding, aerr := s.auth(r)
	if aerr != nil {
		writeErr(w, aerr.HTTP, aerr, ProtocolVersion, s.A.worldID, "", "")
		return
	}
	raw, berr := readBody(r)
	if berr != nil {
		writeErr(w, berr.HTTP, berr, ProtocolVersion, binding.WorldID, binding.ParticipantID, s.A.epoch)
		return
	}
	var req attachRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		writeErr(w, 400, errBadRequest("InvalidRequest", "invalid attach JSON"), ProtocolVersion, binding.WorldID, binding.ParticipantID, s.A.epoch)
		return
	}
	resp, err := s.A.handleAttach(binding, req)
	if err != nil {
		writeErr(w, err.HTTP, err, ProtocolVersion, binding.WorldID, req.ParticipantID, s.A.epoch)
		return
	}
	writeJSON(w, 200, resp)
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	binding, aerr := s.auth(r)
	if aerr != nil {
		writeErr(w, aerr.HTTP, aerr, ProtocolVersion, s.A.worldID, "", "")
		return
	}
	epoch, inc, herr := s.getHeaders(r, binding)
	if herr != nil {
		writeErr(w, herr.HTTP, herr, ProtocolVersion, binding.WorldID, binding.ParticipantID, s.A.epoch)
		return
	}
	resp, err := s.A.handleStatus(binding, epoch, inc)
	if err != nil {
		writeErr(w, err.HTTP, err, ProtocolVersion, binding.WorldID, binding.ParticipantID, s.A.epoch)
		return
	}
	writeJSON(w, 200, resp)
}

func (s *Server) handleStream(w http.ResponseWriter, r *http.Request) {
	binding, aerr := s.auth(r)
	if aerr != nil {
		writeErr(w, aerr.HTTP, aerr, ProtocolVersion, s.A.worldID, "", "")
		return
	}
	epoch, inc, herr := s.getHeaders(r, binding)
	if herr != nil {
		writeErr(w, herr.HTTP, herr, ProtocolVersion, binding.WorldID, binding.ParticipantID, s.A.epoch)
		return
	}
	if inc == "" {
		writeErr(w, 409, errConflict("ParticipantRecoveryRequired", "X-Virtual-Time-Incarnation header is required for /v1/stream"), ProtocolVersion, binding.WorldID, binding.ParticipantID, s.A.epoch)
		return
	}
	if epoch == "" {
		writeErr(w, 409, errConflict("VirtualTimeEpochMismatch", "X-Virtual-Time-Epoch header is required for /v1/stream"), ProtocolVersion, binding.WorldID, binding.ParticipantID, s.A.epoch)
		return
	}
	sinceStr := r.URL.Query().Get("since")
	if lei := r.Header.Get("Last-Event-ID"); lei != "" {
		sinceStr = lei
	}
	var since uint64
	if sinceStr != "" {
		v, err := strconv.ParseUint(sinceStr, 10, 64)
		if err != nil {
			writeErr(w, 400, errBadRequest("InvalidRequest", "invalid since/Last-Event-ID"), ProtocolVersion, binding.WorldID, binding.ParticipantID, s.A.epoch)
			return
		}
		since = v
	}

	s.A.mu.Lock()
	if epoch != s.A.epoch {
		s.A.mu.Unlock()
		writeErr(w, 409, errConflict("VirtualTimeEpochMismatch", "epoch header does not match authority epoch"), ProtocolVersion, binding.WorldID, binding.ParticipantID, s.A.epoch)
		return
	}
	p := s.A.participants[binding.ParticipantID]
	if p == nil || !p.Active || p.Incarnation == "" {
		var e *Error
		if p != nil && (p.Superseded[inc] || p.ReleasedInc[inc]) {
			e = s.A.supersededErrLocked(p)
		} else {
			e = errConflict("ParticipantRecoveryRequired", "stream incarnation is unknown for participant")
		}
		s.A.mu.Unlock()
		writeErr(w, e.HTTP, e, ProtocolVersion, binding.WorldID, binding.ParticipantID, s.A.epoch)
		return
	}
	if inc != p.Incarnation {
		var e *Error
		if p.Superseded[inc] || p.ReleasedInc[inc] {
			e = s.A.supersededErrLocked(p)
		} else {
			e = errConflict("ParticipantRecoveryRequired", "stream incarnation does not match active incarnation")
		}
		s.A.mu.Unlock()
		writeErr(w, e.HTTP, e, ProtocolVersion, binding.WorldID, binding.ParticipantID, s.A.epoch)
		return
	}
	// Replay retention validation.
	if since > p.Sequence {
		s.A.mu.Unlock()
		writeErr(w, 409, errConflict("ResyncRequired", "since is ahead of the participant stream"), ProtocolVersion, binding.WorldID, binding.ParticipantID, s.A.epoch)
		return
	}
	if len(p.Events) > 0 {
		oldest := p.Events[0].Sequence
		if since+1 < oldest {
			s.A.mu.Unlock()
			writeErr(w, 409, errConflict("ResyncRequired", fmt.Sprintf("since=%d is outside retained replay [%d..%d]", since, oldest, p.Sequence)), ProtocolVersion, binding.WorldID, binding.ParticipantID, s.A.epoch)
			return
		}
	} else if since < p.Sequence {
		s.A.mu.Unlock()
		writeErr(w, 409, errConflict("ResyncRequired", "stream replay buffer has no retained events"), ProtocolVersion, binding.WorldID, binding.ParticipantID, s.A.epoch)
		return
	}
	replay := make([]StreamEvent, 0)
	for _, ev := range p.Events {
		if ev.Sequence > since {
			replay = append(replay, ev)
		}
	}
	p.StreamConnID++
	myID := p.StreamConnID
	p.StreamOpen = true
	p.CloseStream = false
	p.SuppressUntil = time.Time{}
	s.A.appendTraceLocked(TraceEntry{Type: "stream.open", Participant: p.ID, Detail: fmt.Sprintf("since=%d", since)})
	s.A.mu.Unlock()

	flusher, _ := w.(http.Flusher)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(200)
	if flusher != nil {
		flusher.Flush()
	}

	writeEvent := func(ev StreamEvent) bool {
		data, err := json.Marshal(ev)
		if err != nil {
			return false
		}
		if _, err := fmt.Fprintf(w, "id: %d\ndata: %s\n\n", ev.Sequence, data); err != nil {
			return false
		}
		if flusher != nil {
			flusher.Flush()
		}
		return true
	}
	last := since
	for _, ev := range replay {
		if !writeEvent(ev) {
			s.closeStreamConn(binding.ParticipantID, myID)
			return
		}
		last = ev.Sequence
	}
	for {
		s.A.mu.Lock()
		p = s.A.participants[binding.ParticipantID]
		if p == nil || p.StreamConnID != myID {
			s.A.mu.Unlock()
			return
		}
		if p.CloseStream {
			p.CloseStream = false
			p.StreamOpen = false
			s.A.mu.Unlock()
			return
		}
		if p.Incarnation != inc || s.A.epoch != epoch {
			s.A.mu.Unlock()
			return
		}
		var batch []StreamEvent
		for _, ev := range p.Events {
			if ev.Sequence > last {
				batch = append(batch, ev)
			}
		}
		if len(batch) > 0 {
			last = batch[len(batch)-1].Sequence
			s.A.mu.Unlock()
			for _, ev := range batch {
				if !writeEvent(ev) {
					s.closeStreamConn(binding.ParticipantID, myID)
					return
				}
			}
			continue
		}
		ch := p.NotifyCh
		s.A.mu.Unlock()
		select {
		case <-ch:
		case <-r.Context().Done():
			s.closeStreamConn(binding.ParticipantID, myID)
			return
		}
	}
}

func (s *Server) closeStreamConn(pid string, connID int) {
	s.A.mu.Lock()
	defer s.A.mu.Unlock()
	p := s.A.participants[pid]
	if p != nil && p.StreamConnID == connID && p.StreamOpen {
		p.StreamOpen = false
	}
}

func (s *Server) handleTimerRegister(w http.ResponseWriter, r *http.Request) {
	binding, aerr := s.auth(r)
	if aerr != nil {
		writeErr(w, aerr.HTTP, aerr, ProtocolVersion, s.A.worldID, "", "")
		return
	}
	raw, berr := readBody(r)
	if berr != nil {
		writeErr(w, berr.HTTP, berr, ProtocolVersion, binding.WorldID, binding.ParticipantID, s.A.epoch)
		return
	}
	var req timerRegisterRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		writeErr(w, 400, errBadRequest("InvalidRequest", "invalid timer register JSON"), ProtocolVersion, binding.WorldID, binding.ParticipantID, s.A.epoch)
		return
	}
	resp, err := s.A.handleTimerRegister(binding, req)
	if err != nil {
		writeErr(w, err.HTTP, err, ProtocolVersion, binding.WorldID, req.ParticipantID, s.A.epoch)
		return
	}
	writeJSON(w, 200, resp)
}

func (s *Server) handleTimerCancel(w http.ResponseWriter, r *http.Request) {
	binding, aerr := s.auth(r)
	if aerr != nil {
		writeErr(w, aerr.HTTP, aerr, ProtocolVersion, s.A.worldID, "", "")
		return
	}
	raw, berr := readBody(r)
	if berr != nil {
		writeErr(w, berr.HTTP, berr, ProtocolVersion, binding.WorldID, binding.ParticipantID, s.A.epoch)
		return
	}
	var req timerCancelRequest
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &req); err != nil {
			writeErr(w, 400, errBadRequest("InvalidRequest", "invalid timer cancel JSON"), ProtocolVersion, binding.WorldID, binding.ParticipantID, s.A.epoch)
			return
		}
	}
	resp, err := s.A.handleTimerCancel(binding, r.PathValue("timer_id"), req)
	if err != nil {
		writeErr(w, err.HTTP, err, ProtocolVersion, binding.WorldID, req.ParticipantID, s.A.epoch)
		return
	}
	writeJSON(w, 200, resp)
}

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	s.handleRawAck(w, r, func(binding Binding, raw []byte) (map[string]interface{}, *Error) {
		return s.A.handleReady(binding, r.PathValue("slot_id"), raw)
	})
}

func (s *Server) handleCancelAck(w http.ResponseWriter, r *http.Request) {
	s.handleRawAck(w, r, func(binding Binding, raw []byte) (map[string]interface{}, *Error) {
		return s.A.handleCancelAck(binding, r.PathValue("slot_id"), raw)
	})
}

func (s *Server) handleComplete(w http.ResponseWriter, r *http.Request) {
	s.handleRawAck(w, r, func(binding Binding, raw []byte) (map[string]interface{}, *Error) {
		return s.A.handleComplete(binding, r.PathValue("slot_id"), raw)
	})
}

func (s *Server) handleCommitAck(w http.ResponseWriter, r *http.Request) {
	s.handleRawAck(w, r, func(binding Binding, raw []byte) (map[string]interface{}, *Error) {
		return s.A.handleCommitAck(binding, r.PathValue("slot_id"), raw)
	})
}

func (s *Server) handleWakeAck(w http.ResponseWriter, r *http.Request) {
	s.handleRawAck(w, r, func(binding Binding, raw []byte) (map[string]interface{}, *Error) {
		return s.A.handleWakeAck(binding, r.PathValue("wake_id"), raw)
	})
}

func (s *Server) handleRawAck(w http.ResponseWriter, r *http.Request, fn func(Binding, []byte) (map[string]interface{}, *Error)) {
	binding, aerr := s.auth(r)
	if aerr != nil {
		writeErr(w, aerr.HTTP, aerr, ProtocolVersion, s.A.worldID, "", "")
		return
	}
	raw, berr := readBody(r)
	if berr != nil {
		writeErr(w, berr.HTTP, berr, ProtocolVersion, binding.WorldID, binding.ParticipantID, s.A.epoch)
		return
	}
	resp, err := fn(binding, raw)
	if err != nil {
		writeErr(w, err.HTTP, err, ProtocolVersion, binding.WorldID, binding.ParticipantID, s.A.epoch)
		return
	}
	writeJSON(w, 200, resp)
}

func (s *Server) handleReset(w http.ResponseWriter, r *http.Request) {
	binding, aerr := s.auth(r)
	if aerr != nil {
		writeErr(w, aerr.HTTP, aerr, ProtocolVersion, s.A.worldID, "", "")
		return
	}
	raw, berr := readBody(r)
	if berr != nil {
		writeErr(w, berr.HTTP, berr, ProtocolVersion, binding.WorldID, binding.ParticipantID, s.A.epoch)
		return
	}
	var req resetRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		writeErr(w, 400, errBadRequest("InvalidRequest", "invalid reset JSON"), ProtocolVersion, binding.WorldID, binding.ParticipantID, s.A.epoch)
		return
	}
	resp, err := s.A.handleReset(binding, r.PathValue("participant_id"), req)
	if err != nil {
		writeErr(w, err.HTTP, err, ProtocolVersion, binding.WorldID, req.ParticipantID, s.A.epoch)
		return
	}
	writeJSON(w, 200, resp)
}

func (s *Server) handleControlHealth(w http.ResponseWriter, r *http.Request) {
	st := s.A.ControlStatus()
	writeJSON(w, 200, map[string]interface{}{
		"status":           "ok",
		"protocol_version": ProtocolVersion,
		"world_id":         st.WorldID,
		"frozen":           st.Frozen,
		"incomplete":       st.Incomplete,
	})
}

func (s *Server) handleControlStatus(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, s.A.ControlStatus())
}

func (s *Server) handleControlMetrics(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, s.A.ControlMetrics())
}

func (s *Server) handleControlTrace(w http.ResponseWriter, r *http.Request) {
	var since uint64
	if v := r.URL.Query().Get("since"); v != "" {
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			writeErr(w, 400, errBadRequest("InvalidRequest", "invalid since"), ProtocolVersion, s.A.worldID, "", "")
			return
		}
		since = n
	}
	entries := s.A.TraceSince(since)
	writeJSON(w, 200, map[string]interface{}{
		"world_id": s.A.worldID,
		"entries":  entries,
		"count":    len(entries),
	})
}

func (s *Server) handleControlFreeze(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, s.A.ControlFreeze())
}

func (s *Server) handleControlSeed(w http.ResponseWriter, r *http.Request) {
	raw, berr := readBody(r)
	if berr != nil {
		writeErr(w, berr.HTTP, berr, ProtocolVersion, s.A.worldID, "", "")
		return
	}
	var req SeedRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		writeErr(w, 400, errBadRequest("ControlInvalidSeed", "invalid seed JSON"), ProtocolVersion, s.A.worldID, "", "")
		return
	}
	resp, err := s.A.ControlSeed(req)
	if err != nil {
		writeErr(w, err.HTTP, err, ProtocolVersion, s.A.worldID, "", s.A.epoch)
		return
	}
	writeJSON(w, 200, resp)
}

type advanceRequest struct {
	DurationMS *int64 `json:"duration_ms"`
	MS         *int64 `json:"ms"`
	To         string `json:"to"`
	TargetTime string `json:"target_time"`
}

type controlErrorBody struct {
	Error *APIError `json:"error"`
}

func (s *Server) writeControlResult(w http.ResponseWriter, res *AdvanceResult, err *Error) {
	if err == nil {
		writeJSON(w, 200, res)
		return
	}
	status := err.HTTP
	if status == 0 {
		status = 409
	}
	body := map[string]interface{}{}
	if res != nil {
		raw, _ := json.Marshal(res)
		_ = json.Unmarshal(raw, &body)
	}
	body["error"] = &APIError{Code: err.Code, Message: err.Message, Retryable: err.Retryable}
	writeJSON(w, status, body)
}

func (s *Server) handleControlAdvance(w http.ResponseWriter, r *http.Request) {
	raw, berr := readBody(r)
	if berr != nil {
		writeErr(w, berr.HTTP, berr, ProtocolVersion, s.A.worldID, "", "")
		return
	}
	var req advanceRequest
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &req); err != nil {
			writeErr(w, 400, errBadRequest("ControlInvalidRequest", "invalid advance JSON"), ProtocolVersion, s.A.worldID, "", "")
			return
		}
	}
	st := s.A.ControlStatus()
	var target time.Time
	if req.To != "" || req.TargetTime != "" {
		ts := req.To
		if ts == "" {
			ts = req.TargetTime
		}
		t, err := ParseTime(ts)
		if err != nil {
			writeErr(w, 400, errBadRequest("ControlInvalidTarget", "invalid to/target_time: "+err.Error()), ProtocolVersion, s.A.worldID, "", "")
			return
		}
		target = t
	} else if req.DurationMS != nil || req.MS != nil {
		ms := int64(0)
		if req.DurationMS != nil {
			ms = *req.DurationMS
		} else if req.MS != nil {
			ms = *req.MS
		}
		if ms < 0 {
			writeErr(w, 400, errBadRequest("ControlInvalidRequest", "duration must be non-negative"), ProtocolVersion, s.A.worldID, "", "")
			return
		}
		t, _ := ParseTime(st.CommittedTime)
		target = t.Add(time.Duration(ms) * time.Millisecond)
	} else {
		writeErr(w, 400, errBadRequest("ControlInvalidRequest", "advance requires to/target_time or duration_ms/ms"), ProtocolVersion, s.A.worldID, "", "")
		return
	}
	res, err := s.A.ControlAdvance(target)
	s.writeControlResult(w, res, err)
}

func (s *Server) handleControlStep(w http.ResponseWriter, r *http.Request) {
	raw, berr := readBody(r)
	if berr != nil {
		writeErr(w, berr.HTTP, berr, ProtocolVersion, s.A.worldID, "", "")
		return
	}
	var req struct {
		Idle bool `json:"idle"`
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &req); err != nil {
			writeErr(w, 400, errBadRequest("ControlInvalidRequest", "invalid step JSON"), ProtocolVersion, s.A.worldID, "", "")
			return
		}
	}
	res, err := s.A.ControlStep(req.Idle)
	s.writeControlResult(w, res, err)
}

func (s *Server) handleControlRunUntilIdle(w http.ResponseWriter, r *http.Request) {
	raw, berr := readBody(r)
	if berr != nil {
		writeErr(w, berr.HTTP, berr, ProtocolVersion, s.A.worldID, "", "")
		return
	}
	var req struct {
		Through string `json:"through"`
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &req); err != nil {
			writeErr(w, 400, errBadRequest("ControlInvalidRequest", "invalid run-until-idle JSON"), ProtocolVersion, s.A.worldID, "", "")
			return
		}
	}
	var through *time.Time
	if req.Through != "" {
		t, err := ParseTime(req.Through)
		if err != nil {
			writeErr(w, 400, errBadRequest("ControlInvalidRequest", "invalid through: "+err.Error()), ProtocolVersion, s.A.worldID, "", "")
			return
		}
		through = &t
	}
	res, err := s.A.ControlRunUntilIdle(through)
	s.writeControlResult(w, res, err)
}

func (s *Server) handleControlInject(w http.ResponseWriter, r *http.Request) {
	raw, berr := readBody(r)
	if berr != nil {
		writeErr(w, berr.HTTP, berr, ProtocolVersion, s.A.worldID, "", "")
		return
	}
	var inj Injection
	if err := json.Unmarshal(raw, &inj); err != nil {
		writeErr(w, 400, errBadRequest("ControlInvalidRequest", "invalid inject JSON"), ProtocolVersion, s.A.worldID, "", "")
		return
	}
	if err := s.A.ControlInject(inj); err != nil {
		writeErr(w, err.HTTP, err, ProtocolVersion, s.A.worldID, "", s.A.epoch)
		return
	}
	writeJSON(w, 200, map[string]interface{}{
		"status": "ok",
		"state":  s.A.ControlStatus(),
	})
}

func (s *Server) handleControlLimits(w http.ResponseWriter, r *http.Request) {
	raw, berr := readBody(r)
	if berr != nil {
		writeErr(w, berr.HTTP, berr, ProtocolVersion, s.A.worldID, "", "")
		return
	}
	var patch LimitsPatch
	if err := json.Unmarshal(raw, &patch); err != nil {
		writeErr(w, 400, errBadRequest("ControlInvalidRequest", "invalid limits JSON"), ProtocolVersion, s.A.worldID, "", "")
		return
	}
	limits, err := s.A.ControlSetLimits(patch)
	if err != nil {
		writeErr(w, err.HTTP, err, ProtocolVersion, s.A.worldID, "", s.A.epoch)
		return
	}
	writeJSON(w, 200, map[string]interface{}{
		"status":           "ok",
		"effective_limits": limits,
	})
}

func (s *Server) handleControlRecover(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, s.A.ControlRecover())
}
