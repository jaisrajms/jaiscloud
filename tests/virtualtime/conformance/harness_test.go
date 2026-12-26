package conformance_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

var baseTime = time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)

func protoTS(d time.Duration) virtualtime.Timestamp {
	return virtualtime.NewTimestamp(baseTime.Add(d))
}

type capturedReady struct {
	SlotID        string
	PendingTimers []capturedTimerSnapshot
}

type capturedTimerSnapshot struct {
	TimerID    string `json:"timer_id"`
	OwnerID    string `json:"owner_id"`
	DueTime    string `json:"due_time"`
	LeaseToken string `json:"lease_token"`
}

type fixture struct {
	t       *testing.T
	a       *authority.Authority
	srv     *httptest.Server
	handler http.Handler
	mu      sync.Mutex

	dropOnce       map[string]int
	alwaysDrop     string
	attachIDs      []string
	readySnapshots []capturedReady
	requestsByKey  map[string]int
	idSeq          atomic.Int64
	tokenByPart    map[string]string
}

func newFixture(t *testing.T, mutate func(*authority.Config)) *fixture {
	t.Helper()
	cfg := authority.Config{
		WorldID:   "world-a",
		Epoch:     "E1",
		StartTime: baseTime,
		Bindings: map[string]authority.Binding{
			"tok1": {WorldID: "world-a", ParticipantID: "p1"},
			"tok2": {WorldID: "world-a", ParticipantID: "p2"},
			"tok3": {WorldID: "world-a", ParticipantID: "p3"},
		},
		Limits: authority.Limits{AckTimeoutMs: 2000},
	}
	if mutate != nil {
		mutate(&cfg)
	}
	a := authority.New(cfg)
	f := &fixture{
		t:             t,
		a:             a,
		handler:       authority.NewServer(a).Handler(),
		dropOnce:      make(map[string]int),
		requestsByKey: make(map[string]int),
		tokenByPart:   map[string]string{"p1": "tok1", "p2": "tok2", "p3": "tok3"},
	}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serveHTTP))
	t.Cleanup(f.srv.Close)
	return f
}

func faultKey(r *http.Request) string {
	p := r.URL.Path
	switch {
	case r.Method == http.MethodPost && p == "/v1/attach":
		return "attach"
	case r.Method == http.MethodPost && strings.HasSuffix(p, "/reset"):
		return "reset"
	case r.Method == http.MethodPost && strings.HasSuffix(p, "/ready"):
		return "ready"
	case r.Method == http.MethodPost && strings.HasSuffix(p, "/complete"):
		return "complete"
	case r.Method == http.MethodPost && strings.HasSuffix(p, "/commit-ack"):
		return "commit-ack"
	case r.Method == http.MethodPost && strings.HasSuffix(p, "/cancel-ack"):
		return "cancel-ack"
	case r.Method == http.MethodPost && strings.Contains(p, "/wakes/") && strings.HasSuffix(p, "/ack"):
		return "wake-ack"
	case r.Method == http.MethodPost && p == "/v1/timers":
		return "timers"
	}
	return ""
}

func (f *fixture) serveHTTP(w http.ResponseWriter, r *http.Request) {
	key := faultKey(r)
	if key != "" {
		f.mu.Lock()
		f.requestsByKey[key]++
		f.mu.Unlock()
	}
	if key == "attach" && r.Method == http.MethodPost {
		raw, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(raw))
		var body struct {
			AttachID string `json:"attach_id"`
		}
		_ = json.Unmarshal(raw, &body)
		if body.AttachID != "" {
			f.mu.Lock()
			f.attachIDs = append(f.attachIDs, body.AttachID)
			f.mu.Unlock()
		}
	}
	if key == "ready" && r.Method == http.MethodPost {
		raw, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(raw))
		var body struct {
			SlotID        string                  `json:"slot_id"`
			PendingTimers []capturedTimerSnapshot `json:"pending_timers"`
		}
		if json.Unmarshal(raw, &body) == nil {
			f.mu.Lock()
			f.readySnapshots = append(f.readySnapshots, capturedReady{
				SlotID:        body.SlotID,
				PendingTimers: append([]capturedTimerSnapshot(nil), body.PendingTimers...),
			})
			f.mu.Unlock()
		}
	}
	f.mu.Lock()
	always := f.alwaysDrop != "" && f.alwaysDrop == key
	drop := false
	if !always && key != "" && f.dropOnce[key] > 0 {
		f.dropOnce[key]--
		drop = true
	}
	f.mu.Unlock()
	if always || drop {
		// Execute the authority handler so state mutation happens, then drop
		// the response (for "lost response" tests). The client sees a retryable
		// 503 and must retry idempotently.
		f.handler.ServeHTTP(httptest.NewRecorder(), r)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":{"code":"VirtualTimeUnavailable","message":"injected response loss","retryable":true}}`))
		return
	}
	f.handler.ServeHTTP(w, r)
}

func (f *fixture) dropOnceKey(key string, n int) {
	f.mu.Lock()
	f.dropOnce[key] += n
	f.mu.Unlock()
}

func (f *fixture) setAlwaysDrop(key string) {
	f.mu.Lock()
	f.alwaysDrop = key
	f.mu.Unlock()
}

func (f *fixture) attachIDsCopy() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.attachIDs...)
}

func (f *fixture) readySnapshotsFor(slotID string) []capturedReady {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []capturedReady
	for _, r := range f.readySnapshots {
		if r.SlotID == slotID {
			out = append(out, r)
		}
	}
	return out
}

func (f *fixture) requestCount(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requestsByKey[key]
}

func (f *fixture) idGen(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, f.idSeq.Add(1))
}

func (f *fixture) client(participant string, opts ...virtualtime.Option) *virtualtime.Client {
	f.t.Helper()
	return f.clientWith(participant, nil, opts...)
}

func (f *fixture) clientWith(participant string, cfgMut func(*virtualtime.Config), opts ...virtualtime.Option) *virtualtime.Client {
	f.t.Helper()
	token := f.tokenByPart[participant]
	if token == "" {
		f.t.Fatalf("no token for participant %s", participant)
	}
	cfg := virtualtime.Config{
		SourceURL:             f.srv.URL,
		WorldID:               "world-a",
		ParticipantID:         participant,
		Token:                 token,
		AllowInsecureLoopback: true,
		InitialConnectTimeout: 3 * time.Second,
	}
	if cfgMut != nil {
		cfgMut(&cfg)
	}
	base := []virtualtime.Option{
		virtualtime.WithHTTPClient(f.srv.Client()),
		virtualtime.WithSleep(func(ctx context.Context, d time.Duration) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
				return nil
			}
		}),
		virtualtime.WithRNG(func() float64 { return 0 }),
		virtualtime.WithIDGenerator(f.idGen),
	}
	base = append(base, opts...)
	c, err := virtualtime.NewClient(cfg, base...)
	if err != nil {
		f.t.Fatalf("NewClient %s: %v", participant, err)
	}
	return c
}

func (f *fixture) connect(t *testing.T, c *virtualtime.Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect: %v", err)
	}
}

type runHandle struct {
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	mu     sync.Mutex
	err    error
}

func (h *runHandle) result() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.err
}

func (h *runHandle) finished() bool {
	select {
	case <-h.done:
		return true
	default:
		return false
	}
}

func (h *runHandle) wait(d time.Duration) bool {
	select {
	case <-h.done:
		return true
	case <-time.After(d):
		return false
	}
}

func (f *fixture) startRun(t *testing.T, c *virtualtime.Client, handler virtualtime.WakeHandler) *runHandle {
	t.Helper()
	if !c.Attached() {
		f.connect(t, c)
	}
	ctx, cancel := context.WithCancel(context.Background())
	h := &runHandle{ctx: ctx, cancel: cancel, done: make(chan struct{})}
	go func() {
		err := c.Run(ctx, handler)
		h.mu.Lock()
		h.err = err
		h.mu.Unlock()
		close(h.done)
	}()
	t.Cleanup(func() {
		cancel()
		h.wait(2 * time.Second)
	})
	// Wait for the participant stream to open in the authority.
	pid := c.Status().ParticipantID
	if !f.waitFor(3*time.Second, func() bool {
		for _, p := range f.a.ControlStatus().Participants {
			if p.ParticipantID == pid && p.StreamOpen {
				return true
			}
		}
		if h.finished() {
			t.Fatalf("Run ended before stream open: %v", h.result())
		}
		return false
	}) {
		t.Fatalf("participant %s stream did not open", pid)
	}
	return h
}

func (h *runHandle) stop() {
	if h == nil || h.cancel == nil {
		return
	}
	h.cancel()
	h.wait(2 * time.Second)
	h.cancel = nil
}

func (f *fixture) waitFor(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return cond()
}

func (f *fixture) advance(d time.Duration) (*authority.AdvanceResult, *authority.Error) {
	return f.a.ControlAdvance(baseTime.Add(d))
}

func (f *fixture) advanceTo(target time.Duration) (*authority.AdvanceResult, *authority.Error) {
	return f.a.ControlAdvance(baseTime.Add(target))
}

func hasCode(err error, code virtualtime.Code) bool {
	return virtualtime.IsCode(err, code)
}

func wakeOrder(sum authority.SlotSummary) []string {
	out := make([]string, 0, len(sum.Wakes))
	for _, w := range sum.Wakes {
		out = append(out, w.TimerID)
	}
	return out
}

func rawJSONRequest(t *testing.T, method, url, token string, headers map[string]string, body interface{}) (int, map[string]interface{}) {
	t.Helper()
	var rdr io.Reader
	if body != nil {
		var b []byte
		switch v := body.(type) {
		case string:
			b = []byte(v)
		default:
			var err error
			b, err = json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
		}
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, url, rdr)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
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
	defer resp.Body.Close()
	var out map[string]interface{}
	raw, _ := io.ReadAll(resp.Body)
	_ = json.Unmarshal(raw, &out)
	return resp.StatusCode, out
}

func errorCode(body map[string]interface{}) string {
	if eo, ok := body["error"].(map[string]interface{}); ok {
		if s, ok := eo["code"].(string); ok {
			return s
		}
	}
	return ""
}
