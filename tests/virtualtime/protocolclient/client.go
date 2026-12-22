// Package protocolclient is a small test-only Go workload client used to
// exercise the mock authority fixture. It is not part of production JaisCloud.
package protocolclient

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"sync"
	"time"
)

const ProtocolVersion = "1.0.0"

// APIError is a typed error returned by the mock authority.
type APIError struct {
	HTTP               int
	Code               string
	Message            string
	Retryable          bool
	CurrentIncarnation string
	Body               map[string]interface{}
}

func (e *APIError) Error() string {
	return fmt.Sprintf("%s (HTTP %d): %s", e.Code, e.HTTP, e.Message)
}

// Options configures a Client.
type Options struct {
	BaseURL       string
	Token         string
	WorldID       string
	ParticipantID string
	HTTPClient    *http.Client
}

type knownTimer struct {
	view  map[string]interface{}
	due   string
	timer string
	owner string
	lease string
	drain bool
}

// Client speaks the mock authority HTTP/SSE workload protocol.
type Client struct {
	BaseURL       string
	Token         string
	WorldID       string
	ParticipantID string
	HTTP          *http.Client

	mu          sync.Mutex
	incarnation string
	epoch       string
	sequence    uint64
	known       map[string]*knownTimer
}

// New creates a protocol client.
func New(opts Options) *Client {
	hc := opts.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
	}
	return &Client{
		BaseURL:       opts.BaseURL,
		Token:         opts.Token,
		WorldID:       opts.WorldID,
		ParticipantID: opts.ParticipantID,
		HTTP:          hc,
		known:         make(map[string]*knownTimer),
	}
}

// SessionState returns the client's last attached incarnation, epoch, and
// applied/snapshot sequence.
func (c *Client) SessionState() (incarnation, epoch string, sequence uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.incarnation, c.epoch, c.sequence
}

// SetSessionState updates local session identity (used by tests simulating a
// persisted session across restart).
func (c *Client) SetSessionState(incarnation, epoch string, sequence uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.incarnation = incarnation
	c.epoch = epoch
	c.sequence = sequence
}

func (c *Client) identityLocked() map[string]interface{} {
	m := map[string]interface{}{
		"protocol_version": ProtocolVersion,
		"world_id":         c.WorldID,
		"participant_id":   c.ParticipantID,
	}
	if c.epoch != "" {
		m["epoch"] = c.epoch
	}
	if c.incarnation != "" {
		m["incarnation"] = c.incarnation
	}
	return m
}

func (c *Client) doJSON(ctx context.Context, method, path string, body interface{}, headers map[string]string) (map[string]interface{}, error) {
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, reader)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	var out map[string]interface{}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &out); err != nil {
			return nil, fmt.Errorf("decode %s %s response %q: %w", method, path, string(raw), err)
		}
	}
	if resp.StatusCode >= 400 {
		ae := &APIError{HTTP: resp.StatusCode, Body: out}
		if out != nil {
			if eo, ok := out["error"].(map[string]interface{}); ok {
				ae.Code, _ = eo["code"].(string)
				ae.Message, _ = eo["message"].(string)
				ae.Retryable, _ = eo["retryable"].(bool)
			}
			ae.CurrentIncarnation, _ = out["current_incarnation"].(string)
		}
		return out, ae
	}
	return out, nil
}

// PostRaw sends a raw JSON body to path (for conflicting retry tests).
func (c *Client) PostRaw(ctx context.Context, path string, raw []byte) (map[string]interface{}, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+path, bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.Token)
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	var out map[string]interface{}
	if len(body) > 0 {
		_ = json.Unmarshal(body, &out)
	}
	if resp.StatusCode >= 400 {
		ae := &APIError{HTTP: resp.StatusCode, Body: out}
		if eo, ok := out["error"].(map[string]interface{}); ok {
			ae.Code, _ = eo["code"].(string)
			ae.Message, _ = eo["message"].(string)
			ae.Retryable, _ = eo["retryable"].(bool)
		}
		return out, ae
	}
	return out, nil
}

// AttachOptions controls POST /v1/attach.
type AttachOptions struct {
	AttachID             string
	ExpectedEpoch        string
	RequestedIncarnation string
	ClientLimits         map[string]interface{}
}

// Attach calls POST /v1/attach and updates the local session.
func (c *Client) Attach(ctx context.Context, opts AttachOptions) (map[string]interface{}, error) {
	body := map[string]interface{}{
		"protocol_version": ProtocolVersion,
		"world_id":         c.WorldID,
		"participant_id":   c.ParticipantID,
		"attach_id":        opts.AttachID,
	}
	if opts.ExpectedEpoch != "" {
		body["expected_epoch"] = opts.ExpectedEpoch
	}
	if opts.RequestedIncarnation != "" {
		body["requested_incarnation"] = opts.RequestedIncarnation
	}
	if opts.ClientLimits != nil {
		body["client_limits"] = opts.ClientLimits
	}
	resp, err := c.doJSON(ctx, http.MethodPost, "/v1/attach", body, nil)
	if err != nil {
		return resp, err
	}
	c.applySnapshot(resp)
	return resp, nil
}

func (c *Client) applySnapshot(resp map[string]interface{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if inc, ok := resp["incarnation"].(string); ok {
		c.incarnation = inc
	}
	if epoch, ok := resp["epoch"].(string); ok {
		c.epoch = epoch
	}
	if seq, ok := resp["snapshot_sequence"].(float64); ok {
		c.sequence = uint64(seq)
	}
	if timers, ok := resp["pending_timers"].([]interface{}); ok {
		c.known = make(map[string]*knownTimer)
		for _, raw := range timers {
			if m, ok := raw.(map[string]interface{}); ok {
				c.addKnownTimerLocked(m, "")
			}
		}
	}
}

func (c *Client) addKnownTimerLocked(m map[string]interface{}, contextHint string) {
	tid, _ := m["timer_id"].(string)
	if tid == "" {
		return
	}
	lease, _ := m["lease_token"].(string)
	kt := &knownTimer{
		view:  m,
		timer: tid,
		owner: str(m["owner_id"]),
		due:   str(m["due_time"]),
		lease: lease,
		drain: contextHint == "drain",
	}
	c.known[tid] = kt
}

func str(v interface{}) string {
	s, _ := v.(string)
	return s
}

// Status calls GET /v1/status.
func (c *Client) Status(ctx context.Context) (map[string]interface{}, error) {
	c.mu.Lock()
	epoch := c.epoch
	inc := c.incarnation
	c.mu.Unlock()
	headers := map[string]string{
		"X-Virtual-Time-Protocol":    ProtocolVersion,
		"X-Virtual-Time-World":       c.WorldID,
		"X-Virtual-Time-Participant": c.ParticipantID,
	}
	if epoch != "" {
		headers["X-Virtual-Time-Epoch"] = epoch
	}
	if inc != "" {
		headers["X-Virtual-Time-Incarnation"] = inc
	}
	resp, err := c.doJSON(ctx, http.MethodGet, "/v1/status", nil, headers)
	if err == nil {
		c.applySnapshot(resp)
	}
	return resp, err
}

// RefreshStatus fetches and applies status without failing on errors.
func (c *Client) RefreshStatus(ctx context.Context) error {
	_, err := c.Status(ctx)
	return err
}

// TimerRegisterOptions are fields for POST /v1/timers.
type TimerRegisterOptions struct {
	TimerID        string                 `json:"timer_id"`
	IdempotencyKey string                 `json:"idempotency_key,omitempty"`
	OwnerID        string                 `json:"owner_id"`
	DueTime        string                 `json:"due_time"`
	Kind           string                 `json:"kind,omitempty"`
	Payload        map[string]interface{} `json:"payload,omitempty"`
	WakeToken      string                 `json:"wake_token,omitempty"`
	DrainToken     string                 `json:"drain_token,omitempty"`
	Incarnation    string                 `json:"-"`
	RawPayload     json.RawMessage        `json:"-"`
}

// RegisterTimer calls POST /v1/timers.
func (c *Client) RegisterTimer(ctx context.Context, opts TimerRegisterOptions) (map[string]interface{}, error) {
	c.mu.Lock()
	body := c.identityLocked()
	if opts.Incarnation != "" {
		body["incarnation"] = opts.Incarnation
	}
	body["timer_id"] = opts.TimerID
	if opts.IdempotencyKey != "" {
		body["idempotency_key"] = opts.IdempotencyKey
	}
	body["owner_id"] = opts.OwnerID
	body["due_time"] = opts.DueTime
	if opts.Kind != "" {
		body["kind"] = opts.Kind
	}
	if opts.Payload != nil {
		body["payload"] = opts.Payload
	}
	if opts.WakeToken != "" {
		body["wake_token"] = opts.WakeToken
	}
	if opts.DrainToken != "" {
		body["drain_token"] = opts.DrainToken
	}
	c.mu.Unlock()
	resp, err := c.doJSON(ctx, http.MethodPost, "/v1/timers", body, nil)
	if err == nil {
		c.mu.Lock()
		if tv, ok := resp["timer"].(map[string]interface{}); ok {
			hint := ""
			if opts.DrainToken != "" {
				hint = "drain"
			}
			c.addKnownTimerLocked(tv, hint)
			if st, _ := tv["state"].(string); st == "canceled" || st == "terminal" {
				delete(c.known, opts.TimerID)
			}
		}
		c.mu.Unlock()
	}
	return resp, err
}

// CancelTimer calls POST /v1/timers/{timer_id}/cancel.
func (c *Client) CancelTimer(ctx context.Context, timerID string, extra map[string]interface{}) (map[string]interface{}, error) {
	c.mu.Lock()
	body := c.identityLocked()
	c.mu.Unlock()
	for k, v := range extra {
		body[k] = v
	}
	resp, err := c.doJSON(ctx, http.MethodPost, "/v1/timers/"+url.PathEscape(timerID)+"/cancel", body, nil)
	if err == nil {
		c.mu.Lock()
		delete(c.known, timerID)
		c.mu.Unlock()
	}
	return resp, err
}

// Reset calls POST /v1/participants/{participant_id}/reset.
func (c *Client) Reset(ctx context.Context, resetID, expectedEpoch, expectedIncarnation string) (map[string]interface{}, error) {
	c.mu.Lock()
	body := map[string]interface{}{
		"protocol_version":     ProtocolVersion,
		"world_id":             c.WorldID,
		"participant_id":       c.ParticipantID,
		"reset_id":             resetID,
		"expected_epoch":       expectedEpoch,
		"expected_incarnation": expectedIncarnation,
	}
	if c.epoch != "" {
		body["epoch"] = c.epoch
	}
	c.mu.Unlock()
	resp, err := c.doJSON(ctx, http.MethodPost, "/v1/participants/"+url.PathEscape(c.ParticipantID)+"/reset", body, nil)
	if err == nil {
		c.mu.Lock()
		if inc, ok := resp["incarnation"].(string); ok {
			c.incarnation = inc
		}
		if epoch, ok := resp["epoch"].(string); ok {
			c.epoch = epoch
		}
		c.sequence = 0
		c.known = make(map[string]*knownTimer)
		c.mu.Unlock()
	}
	return resp, err
}

// Ready calls POST /v1/slots/{slot_id}/ready.
func (c *Client) Ready(ctx context.Context, slotID, status, drainToken string, timers []map[string]interface{}) (map[string]interface{}, error) {
	c.mu.Lock()
	body := c.identityLocked()
	c.mu.Unlock()
	body["slot_id"] = slotID
	body["status"] = status
	if drainToken != "" {
		body["drain_token"] = drainToken
	}
	if timers == nil {
		timers = []map[string]interface{}{}
	}
	body["pending_timers"] = timers
	return c.doJSON(ctx, http.MethodPost, "/v1/slots/"+url.PathEscape(slotID)+"/ready", body, nil)
}

// CancelAck calls POST /v1/slots/{slot_id}/cancel-ack.
func (c *Client) CancelAck(ctx context.Context, slotID, status string) (map[string]interface{}, error) {
	c.mu.Lock()
	body := c.identityLocked()
	c.mu.Unlock()
	body["slot_id"] = slotID
	if status != "" {
		body["status"] = status
	}
	return c.doJSON(ctx, http.MethodPost, "/v1/slots/"+url.PathEscape(slotID)+"/cancel-ack", body, nil)
}

// Complete calls POST /v1/slots/{slot_id}/complete.
func (c *Client) Complete(ctx context.Context, slotID, status, reason string) (map[string]interface{}, error) {
	c.mu.Lock()
	body := c.identityLocked()
	c.mu.Unlock()
	body["slot_id"] = slotID
	body["status"] = status
	if reason != "" {
		body["reason"] = reason
	}
	return c.doJSON(ctx, http.MethodPost, "/v1/slots/"+url.PathEscape(slotID)+"/complete", body, nil)
}

// CommitAck calls POST /v1/slots/{slot_id}/commit-ack.
func (c *Client) CommitAck(ctx context.Context, slotID, status string) (map[string]interface{}, error) {
	c.mu.Lock()
	body := c.identityLocked()
	c.mu.Unlock()
	body["slot_id"] = slotID
	if status != "" {
		body["status"] = status
	}
	return c.doJSON(ctx, http.MethodPost, "/v1/slots/"+url.PathEscape(slotID)+"/commit-ack", body, nil)
}

// WakeAckBody is the ack request body sent to POST /v1/wakes/{wake_id}/ack.
type WakeAckBody struct {
	Result           string   `json:"result"`
	CascadedTimerIDs []string `json:"cascaded_timer_ids,omitempty"`
	Error            *string  `json:"error,omitempty"`
}

// WakeAck calls POST /v1/wakes/{wake_id}/ack.
func (c *Client) WakeAck(ctx context.Context, wakeID, slotID string, ack WakeAckBody) (map[string]interface{}, error) {
	c.mu.Lock()
	body := c.identityLocked()
	c.mu.Unlock()
	if slotID != "" {
		body["slot_id"] = slotID
	}
	body["result"] = ack.Result
	if len(ack.CascadedTimerIDs) > 0 {
		body["cascaded_timer_ids"] = ack.CascadedTimerIDs
	}
	if ack.Error != nil {
		body["error"] = *ack.Error
	}
	return c.doJSON(ctx, http.MethodPost, "/v1/wakes/"+url.PathEscape(wakeID)+"/ack", body, nil)
}

// Event is one decoded SSE event.
type Event struct {
	Sequence uint64
	Type     string
	Payload  map[string]interface{}
	Raw      map[string]interface{}
}

// String returns payload string field.
func (e Event) String(key string) string {
	if e.Payload == nil {
		return ""
	}
	s, _ := e.Payload[key].(string)
	return s
}

// Int returns payload numeric field.
func (e Event) Int(key string) int {
	if e.Payload == nil {
		return 0
	}
	if f, ok := e.Payload[key].(float64); ok {
		return int(f)
	}
	return 0
}

// PendingSnapshotAt returns known pending timers due <= slotTime plus any
// known drain-phase registrations, in timer_id sorted order.
func (c *Client) PendingSnapshotAt(slotTime string) []map[string]interface{} {
	st, _ := time.Parse(time.RFC3339Nano, slotTime)
	c.mu.Lock()
	defer c.mu.Unlock()
	type item struct {
		id string
		m  map[string]interface{}
	}
	var items []item
	for id, kt := range c.known {
		due, err := time.Parse(time.RFC3339Nano, kt.due)
		include := false
		if err == nil && !due.After(st) {
			include = true
		}
		if kt.drain {
			include = true
		}
		if !include {
			continue
		}
		m := map[string]interface{}{
			"timer_id":    id,
			"due_time":    kt.due,
			"owner_id":    kt.owner,
			"lease_token": kt.lease,
		}
		items = append(items, item{id: id, m: m})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].id < items[j].id })
	out := make([]map[string]interface{}, 0, len(items))
	for _, it := range items {
		out = append(out, it.m)
	}
	return out
}

// ClearDrainMarkers clears drain registration flags after a slot ends.
func (c *Client) ClearDrainMarkers() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, kt := range c.known {
		kt.drain = false
	}
}

// ForgiveTimer removes a timer from the known pending set (for example after
// its wake has been acknowledged).
func (c *Client) ForgiveTimer(timerID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.known, timerID)
}

// KnownTimerIDs returns the client's known pending timer ids.
func (c *Client) KnownTimerIDs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, len(c.known))
	for id := range c.known {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// StreamOptions controls GET /v1/stream.
type StreamOptions struct {
	Since uint64
}

// ErrGap indicates an out-of-order/gap event was observed.
type ErrGap struct {
	Expected, Got uint64
}

func (e *ErrGap) Error() string {
	return fmt.Sprintf("stream gap: expected sequence %d, got %d", e.Expected, e.Got)
}

// Stream opens the SSE stream and calls handler for each event in order.
// Duplicate events (sequence <= last applied) are ignored; a gap returns
// *ErrGap and closes the stream without applying out-of-order state.
func (c *Client) Stream(ctx context.Context, opts StreamOptions, handler func(Event) error) error {
	c.mu.Lock()
	epoch := c.epoch
	inc := c.incarnation
	c.mu.Unlock()
	if inc == "" {
		return fmt.Errorf("stream requires an attached incarnation")
	}
	u := c.BaseURL + "/v1/stream?since=" + strconv.FormatUint(opts.Since, 10)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.Token)
	req.Header.Set("X-Virtual-Time-Protocol", ProtocolVersion)
	req.Header.Set("X-Virtual-Time-World", c.WorldID)
	req.Header.Set("X-Virtual-Time-Participant", c.ParticipantID)
	if epoch != "" {
		req.Header.Set("X-Virtual-Time-Epoch", epoch)
	}
	req.Header.Set("X-Virtual-Time-Incarnation", inc)
	req.Header.Set("Accept", "text/event-stream")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		raw, _ := io.ReadAll(resp.Body)
		var out map[string]interface{}
		_ = json.Unmarshal(raw, &out)
		ae := &APIError{HTTP: resp.StatusCode, Body: out}
		if eo, ok := out["error"].(map[string]interface{}); ok {
			ae.Code, _ = eo["code"].(string)
			ae.Message, _ = eo["message"].(string)
			ae.Retryable, _ = eo["retryable"].(bool)
		}
		return ae
	}
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	last := opts.Since
	var dataLines []string
	flush := func() error {
		if len(dataLines) == 0 {
			return nil
		}
		raw := []byte(joinLines(dataLines))
		dataLines = nil
		var m map[string]interface{}
		if err := json.Unmarshal(raw, &m); err != nil {
			return fmt.Errorf("decode stream event: %w", err)
		}
		seq := uint64(0)
		if f, ok := m["sequence"].(float64); ok {
			seq = uint64(f)
		}
		if seq <= last {
			// Duplicate is ignored per protocol §3.3.
			return nil
		}
		if seq != last+1 {
			return &ErrGap{Expected: last + 1, Got: seq}
		}
		ev := Event{Sequence: seq, Raw: m}
		ev.Type, _ = m["type"].(string)
		if pm, ok := m["payload"].(map[string]interface{}); ok {
			ev.Payload = pm
		}
		if err := handler(ev); err != nil {
			return err
		}
		last = seq
		c.mu.Lock()
		if seq > c.sequence {
			c.sequence = seq
		}
		c.mu.Unlock()
		return nil
	}
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			if err := flush(); err != nil {
				return err
			}
			continue
		}
		if stringsHasPrefix(line, ":") {
			continue
		}
		if stringsHasPrefix(line, "data:") {
			dataLines = append(dataLines, trimSpacePrefix(line[len("data:"):]))
		}
	}
	if err := flush(); err != nil {
		return err
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	return io.EOF
}

func joinLines(lines []string) string {
	out := ""
	for i, l := range lines {
		if i > 0 {
			out += "\n"
		}
		out += l
	}
	return out
}

func stringsHasPrefix(s, p string) bool {
	return len(s) >= len(p) && s[:len(p)] == p
}

func trimSpacePrefix(s string) string {
	for len(s) > 0 && (s[0] == ' ' || s[0] == '\t') {
		s = s[1:]
	}
	return s
}
