package m3_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

var m3Base = time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)

// M3Measurement is one M3 reliability/lifecycle/isolation fixture measurement.
type M3Measurement struct {
	Name   string                 `json:"name"`
	WallMS float64                `json:"wall_ms"`
	Bounds map[string]interface{} `json:"bounds,omitempty"`
	Extra  map[string]interface{} `json:"extra,omitempty"`
}

var (
	m3Mu           sync.Mutex
	m3Measurements []M3Measurement
	m3OutDir       string
)

func TestMain(m *testing.M) {
	m3OutDir = os.Getenv("VT_M3_OUT")
	code := m.Run()
	if m3OutDir != "" {
		_ = os.MkdirAll(m3OutDir, 0o755)
		payload := map[string]interface{}{
			"protocol_version": authority.ProtocolVersion,
			"measurements":     m3Measurements,
		}
		raw, _ := json.MarshalIndent(payload, "", "  ")
		if err := os.WriteFile(filepath.Join(m3OutDir, "measurements.json"), append(raw, '\n'), 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "write m3 measurements: %v\n", err)
			code = 1
		}
	}
	os.Exit(code)
}

func recordM3(t testing.TB, m M3Measurement) {
	t.Helper()
	t.Logf("M3 %s: wall=%.2fms bounds=%v extra=%v", m.Name, m.WallMS, m.Bounds, m.Extra)
	m3Mu.Lock()
	m3Measurements = append(m3Measurements, m)
	m3Mu.Unlock()
}

type fixture struct {
	t       testing.TB
	worldID string
	epoch   string
	a       *authority.Authority
	srv     *httptest.Server
	handler http.Handler
	tokens  map[string]string // participant -> token
	idSeq   atomic.Int64

	mu              sync.Mutex
	outage          bool
	blockWakeAck    bool
	forceResyncOnce bool
	attachIDs       []string
	requests        map[string]int
	blockedWakeAcks int
}

func newFixture(t testing.TB, worldID string, tokens map[string]string, mutate func(*authority.Config)) *fixture {
	t.Helper()
	if worldID == "" {
		worldID = "world-a"
	}
	if len(tokens) == 0 {
		tokens = map[string]string{"p1": "tok1", "p2": "tok2"}
	}
	bindings := map[string]authority.Binding{}
	reverse := map[string]string{}
	for participant, token := range tokens {
		bindings[token] = authority.Binding{WorldID: worldID, ParticipantID: participant}
		reverse[participant] = token
	}
	cfg := authority.Config{
		WorldID:   worldID,
		Epoch:     "E1",
		StartTime: m3Base,
		Bindings:  bindings,
		Limits:    authority.Limits{AckTimeoutMs: 4000},
	}
	if mutate != nil {
		mutate(&cfg)
	}
	a := authority.New(cfg)
	f := &fixture{
		t:        t,
		worldID:  worldID,
		epoch:    cfg.Epoch,
		a:        a,
		handler:  authority.NewServer(a).Handler(),
		tokens:   reverse,
		requests: make(map[string]int),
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
	case r.Method == http.MethodPost && p == "/v1/timers":
		return "timers"
	case r.Method == http.MethodPost && strings.HasSuffix(p, "/ready"):
		return "ready"
	case r.Method == http.MethodPost && strings.HasSuffix(p, "/reset"):
		return "reset"
	case r.Method == http.MethodPost && strings.Contains(p, "/wakes/") && strings.HasSuffix(p, "/ack"):
		return "wake-ack"
	case r.Method == http.MethodGet && p == "/v1/stream":
		return "stream"
	}
	return ""
}

func writeErrJSON(w http.ResponseWriter, status int, code, message string, retryable bool) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]interface{}{
		"error": map[string]interface{}{
			"code":      code,
			"message":   message,
			"retryable": retryable,
		},
	})
}

func (f *fixture) serveHTTP(w http.ResponseWriter, r *http.Request) {
	key := faultKey(r)
	if key != "" {
		f.mu.Lock()
		f.requests[key]++
		f.mu.Unlock()
	}
	if key == "attach" {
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
	f.mu.Lock()
	outage := f.outage
	blockAck := f.blockWakeAck && key == "wake-ack"
	resync := f.forceResyncOnce && key == "stream"
	if blockAck {
		f.blockedWakeAcks++
	}
	if resync {
		f.forceResyncOnce = false
	}
	f.mu.Unlock()
	if outage {
		writeErrJSON(w, http.StatusServiceUnavailable, "VirtualTimeUnavailable", "injected source outage", true)
		return
	}
	if blockAck {
		writeErrJSON(w, http.StatusServiceUnavailable, "VirtualTimeUnavailable", "injected wake-ack response loss", true)
		return
	}
	if resync {
		writeErrJSON(w, http.StatusConflict, "ResyncRequired", "injected replay-cursor resync", true)
		return
	}
	f.handler.ServeHTTP(w, r)
}

func (f *fixture) setOutage(v bool) {
	f.mu.Lock()
	f.outage = v
	f.mu.Unlock()
}

func (f *fixture) setBlockWakeAck(v bool) {
	f.mu.Lock()
	f.blockWakeAck = v
	f.mu.Unlock()
}

func (f *fixture) forceResyncNextStream() {
	f.mu.Lock()
	f.forceResyncOnce = true
	f.mu.Unlock()
}

func (f *fixture) attachIDsCopy() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.attachIDs...)
}

func (f *fixture) requestCount(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requests[key]
}

func (f *fixture) idGen(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, f.idSeq.Add(1))
}

func defaultSleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		return nil
	}
}

func (f *fixture) client(participant string, cfgMut func(*virtualtime.Config), opts ...virtualtime.Option) *virtualtime.Client {
	f.t.Helper()
	token := f.tokens[participant]
	if token == "" {
		f.t.Fatalf("no token for participant %s", participant)
	}
	cfg := virtualtime.Config{
		SourceURL:             f.srv.URL,
		WorldID:               f.worldID,
		ParticipantID:         participant,
		Token:                 token,
		AllowInsecureLoopback: true,
		InitialConnectTimeout: 5 * time.Second,
	}
	if cfgMut != nil {
		cfgMut(&cfg)
	}
	base := []virtualtime.Option{
		virtualtime.WithHTTPClient(f.srv.Client()),
		virtualtime.WithSleep(defaultSleep),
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

func (f *fixture) connect(t testing.TB, c *virtualtime.Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect: %v", err)
	}
}

func (f *fixture) waitFor(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(2 * time.Millisecond)
	}
	return cond()
}

func (f *fixture) participantStreamOpen(pid string) bool {
	for _, p := range f.a.ControlStatus().Participants {
		if p.ParticipantID == pid && p.StreamOpen {
			return true
		}
	}
	return false
}

type runHandle struct {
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

func (f *fixture) startRun(t testing.TB, c *virtualtime.Client, handler virtualtime.WakeHandler) *runHandle {
	t.Helper()
	if !c.Attached() {
		f.connect(t, c)
	}
	ctx, cancel := context.WithCancel(context.Background())
	h := &runHandle{cancel: cancel, done: make(chan struct{})}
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
	pid := c.Status().ParticipantID
	if !f.waitFor(3*time.Second, func() bool {
		if f.participantStreamOpen(pid) {
			return true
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

func protoTSHours(h int) virtualtime.Timestamp {
	return virtualtime.NewTimestamp(m3Base.Add(time.Duration(h) * time.Hour))
}

func advanceHours(f *fixture, h int) (*authority.AdvanceResult, *authority.Error) {
	return f.a.ControlAdvance(m3Base.Add(time.Duration(h) * time.Hour))
}

func hasCode(err error, code virtualtime.Code) bool { return virtualtime.IsCode(err, code) }

type fileJournal struct {
	path string
	mu   sync.Mutex
	recs map[string]virtualtime.AckRecord
}

func newFileJournal(path string) (*fileJournal, error) {
	j := &fileJournal{path: path, recs: make(map[string]virtualtime.AckRecord)}
	raw, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return j, nil
		}
		return nil, err
	}
	if len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, &j.recs); err != nil {
			return nil, err
		}
	}
	if j.recs == nil {
		j.recs = make(map[string]virtualtime.AckRecord)
	}
	return j, nil
}

func (j *fileJournal) persistLocked() error {
	raw, err := json.MarshalIndent(j.recs, "", "  ")
	if err != nil {
		return err
	}
	tmp := j.path + ".tmp"
	if err := os.WriteFile(tmp, append(raw, '\n'), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, j.path)
}

func (j *fileJournal) Get(key virtualtime.ExecutionKey) (virtualtime.AckRecord, bool, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	rec, ok := j.recs[key.String()]
	return rec, ok, nil
}

func (j *fileJournal) Put(key virtualtime.ExecutionKey, rec virtualtime.AckRecord) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	rec.Key = key
	j.recs[key.String()] = rec
	return j.persistLocked()
}

func (j *fileJournal) Len() int {
	j.mu.Lock()
	defer j.mu.Unlock()
	return len(j.recs)
}

func TestM3ReconnectBackoffAndResyncUnderOutage(t *testing.T) {
	t.Run("backoff-schedule-and-attempt-cap", func(t *testing.T) {
		f := newFixture(t, "world-a", nil, nil)
		f.setOutage(true)
		policy := virtualtime.ReconnectPolicy{
			Base:        100 * time.Millisecond,
			Multiplier:  2,
			Cap:         300 * time.Millisecond,
			MaxAttempts: 5,
			Jitter:      0.20,
		}
		var mu sync.Mutex
		var sleeps []time.Duration
		rng := func() float64 { return 0.5 }
		c := f.client("p1", func(cfg *virtualtime.Config) { cfg.Reconnect = policy },
			virtualtime.WithRNG(rng),
			virtualtime.WithSleep(func(ctx context.Context, d time.Duration) error {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				mu.Lock()
				sleeps = append(sleeps, d)
				mu.Unlock()
				return nil
			}),
		)
		start := time.Now()
		err := c.Connect(context.Background())
		wall := float64(time.Since(start).Microseconds()) / 1000.0
		if !hasCode(err, virtualtime.CodeConnectFailed) {
			t.Fatalf("Connect error = %v, want ConnectFailed at attempt cap", err)
		}
		want := []time.Duration{
			policy.Delay(1, rng),
			policy.Delay(2, rng),
			policy.Delay(3, rng),
			policy.Delay(4, rng),
		}
		mu.Lock()
		got := append([]time.Duration(nil), sleeps...)
		mu.Unlock()
		if len(got) != len(want) {
			t.Fatalf("sleep delays = %v, want %v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("sleep delay[%d] = %v, want %v (all=%v)", i, got[i], want[i], got)
			}
		}
		if want[0] != 110*time.Millisecond || want[1] != 220*time.Millisecond || want[2] != 330*time.Millisecond || want[3] != 330*time.Millisecond {
			t.Fatalf("unexpected deterministic schedule values: %v", want)
		}
		ids := f.attachIDsCopy()
		if len(ids) != policy.MaxAttempts {
			t.Fatalf("attach attempts = %d, want %d", len(ids), policy.MaxAttempts)
		}
		for _, id := range ids {
			if id != ids[0] {
				t.Fatalf("uncertain connect retries changed attach_id: %v", ids)
			}
		}
		if c.Owner().State() != virtualtime.StateLost {
			t.Fatalf("owner state after cap = %s, want lost", c.Owner().State())
		}
		zero := time.Unix(0, 0).UTC()
		if !c.CommittedTime().Equal(zero) || !c.Now().Equal(zero) {
			t.Fatalf("failed connect changed clock: committed=%v now=%v", c.CommittedTime(), c.Now())
		}
		recordM3(t, M3Measurement{
			Name:   "m3-reconnect-backoff-cap",
			WallMS: wall,
			Bounds: map[string]interface{}{
				"attempts":               len(ids),
				"same_attach_id":         true,
				"delays_ms":              []int64{got[0].Milliseconds(), got[1].Milliseconds(), got[2].Milliseconds(), got[3].Milliseconds()},
				"state":                  string(c.Owner().State()),
				"connect_failed_bounded": wall < 1000,
			},
		})
		if wall > 1000 {
			t.Fatalf("injected-sleep backoff wall %.1fms exceeds 1000ms bound", wall)
		}
	})

	t.Run("resync-and-fresh-logical-attach-under-outage", func(t *testing.T) {
		f := newFixture(t, "world-a", nil, nil)
		policy := virtualtime.ReconnectPolicy{
			Base:        10 * time.Millisecond,
			Multiplier:  2,
			Cap:         20 * time.Millisecond,
			MaxAttempts: 5,
			Jitter:      0,
		}
		var mu sync.Mutex
		var sleeps []time.Duration
		c := f.client("p1", func(cfg *virtualtime.Config) { cfg.Reconnect = policy },
			virtualtime.WithRNG(func() float64 { return 0 }),
			virtualtime.WithSleep(func(ctx context.Context, d time.Duration) error {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				mu.Lock()
				sleeps = append(sleeps, d)
				mu.Unlock()
				return nil
			}),
		)
		run := f.startRun(t, c, nil)
		defer run.stop()
		if _, aerr := advanceHours(f, 1); aerr != nil {
			t.Fatalf("advance1: %v", aerr)
		}
		epoch, inc := c.Identity()
		idsBefore := f.attachIDsCopy()
		f.forceResyncNextStream()
		if err := f.a.ControlInject(authority.Injection{DropStreamParticipant: "p1"}); err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		if !f.waitFor(3*time.Second, func() bool {
			state := c.Owner().State()
			return len(f.attachIDsCopy()) >= len(idsBefore)+2 &&
				state == virtualtime.StateHealthyIdle &&
				f.participantStreamOpen("p1")
		}) {
			t.Fatalf("client did not recover after forced resync; state=%s ids=%v sleeps=%v",
				c.Owner().State(), f.attachIDsCopy(), sleeps)
		}
		recoveryWall := float64(time.Since(start).Microseconds()) / 1000.0
		idsAfter := f.attachIDsCopy()
		if len(idsAfter) != len(idsBefore)+2 {
			t.Fatalf("attach ids after resync = %v, want two new logical attaches", idsAfter)
		}
		if idsAfter[len(idsAfter)-1] == idsAfter[len(idsAfter)-2] ||
			idsAfter[len(idsAfter)-2] == idsAfter[len(idsBefore)-1] {
			t.Fatalf("resync reconnect reused attach ids: %v", idsAfter)
		}
		if epoch2, inc2 := c.Identity(); epoch2 != epoch || inc2 != inc {
			t.Fatalf("resync reconnect changed identity: %s/%s -> %s/%s", epoch, inc, epoch2, inc2)
		}
		mu.Lock()
		gotSleeps := append([]time.Duration(nil), sleeps...)
		mu.Unlock()
		wantSleeps := []time.Duration{policy.Delay(1, func() float64 { return 0 }), policy.Delay(2, func() float64 { return 0 })}
		if len(gotSleeps) != 2 || gotSleeps[0] != wantSleeps[0] || gotSleeps[1] != wantSleeps[1] {
			t.Fatalf("resync backoff sleeps = %v, want %v", gotSleeps, wantSleeps)
		}
		if f.requestCount("stream") < 3 {
			t.Fatalf("stream requests = %d, want initial + resync-failed + recovered", f.requestCount("stream"))
		}
		if !c.CommittedTime().Equal(m3Base.Add(time.Hour)) {
			t.Fatalf("resync changed committed time: %v", c.CommittedTime())
		}
		if _, aerr := advanceHours(f, 2); aerr != nil {
			t.Fatalf("advance after resync: %v", aerr)
		}
		if !c.CommittedTime().Equal(m3Base.Add(2 * time.Hour)) {
			t.Fatalf("client committed after post-resync slot = %v", c.CommittedTime())
		}
		recordM3(t, M3Measurement{
			Name:   "m3-resync-fresh-attach",
			WallMS: recoveryWall,
			Bounds: map[string]interface{}{
				"new_attach_ids":        2,
				"sleeps_ms":             []int64{gotSleeps[0].Milliseconds(), gotSleeps[1].Milliseconds()},
				"same_incarnation":      true,
				"stream_requests":       f.requestCount("stream"),
				"recovery_bounded":      recoveryWall < 2000,
				"post_resync_committed": true,
			},
		})
		if recoveryWall > 2000 {
			t.Fatalf("resync recovery wall %.1fms exceeds 2000ms bound", recoveryWall)
		}
	})
}

func TestM3SourceOutageMidSlotJournalReplay(t *testing.T) {
	f := newFixture(t, "world-a", nil, func(c *authority.Config) {
		c.Limits.AckTimeoutMs = 4000
	})
	restoreCh := make(chan struct{})
	sleepEntered := make(chan struct{})
	var sleepGate sync.Once
	var sleepCalls atomic.Int64
	sleepFn := func(ctx context.Context, d time.Duration) error {
		if d <= 0 {
			return ctx.Err()
		}
		if sleepCalls.Add(1) == 1 {
			sleepGate.Do(func() { close(sleepEntered) })
		}
		select {
		case <-restoreCh:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	c := f.client("p1", nil, virtualtime.WithSleep(sleepFn))
	f.connect(t, c)
	if _, err := c.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
		TimerID: "outage-timer", OwnerID: "owner", DueTime: protoTSHours(1),
	}); err != nil {
		t.Fatal(err)
	}
	handlerStarted := make(chan struct{})
	releaseHandler := make(chan struct{})
	var executions atomic.Int64
	run := f.startRun(t, c, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
		executions.Add(1)
		close(handlerStarted)
		<-releaseHandler
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	})
	defer run.stop()

	advCh := make(chan struct {
		res *authority.AdvanceResult
		err *authority.Error
	}, 1)
	go func() {
		res, err := advanceHours(f, 1)
		advCh <- struct {
			res *authority.AdvanceResult
			err *authority.Error
		}{res, err}
	}()
	select {
	case <-handlerStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("wake handler did not start")
	}
	// Source outage mid-slot: network/API unreachable and existing stream cut.
	f.setOutage(true)
	if err := f.a.ControlInject(authority.Injection{DropStreamParticipant: "p1"}); err != nil {
		t.Fatal(err)
	}
	close(releaseHandler)
	select {
	case <-sleepEntered:
	case <-time.After(2 * time.Second):
		t.Fatalf("client did not enter degraded reconnect backoff; state=%s", c.Owner().State())
	}
	if !f.waitFor(time.Second, func() bool { return c.Owner().State() == virtualtime.StateDegraded }) {
		t.Fatalf("client state during outage = %s, want degraded", c.Owner().State())
	}
	if err := c.Owner().CheckBusiness(); !hasCode(err, virtualtime.CodeUnavailable) {
		t.Fatalf("business check during degraded = %v, want VirtualTimeUnavailable", err)
	}
	st := f.a.ControlStatus()
	if st.Incomplete {
		t.Fatalf("authority aborted too early during outage: %+v", st)
	}
	if st.CommittedTime != "2026-12-21T00:00:00.000000000Z" {
		t.Fatalf("authority committed time changed during outage: %s", st.CommittedTime)
	}
	if !c.CommittedTime().Equal(m3Base) {
		t.Fatalf("client committed time changed during outage: %v", c.CommittedTime())
	}
	if now := c.Now(); !now.Equal(m3Base) && !now.Equal(m3Base.Add(time.Hour)) {
		t.Fatalf("client clock fell back to non-virtual time during outage: %v", now)
	}
	idsBefore := f.attachIDsCopy()
	// Restore source; client must reconnect with a new attach id, replay the
	// journaled wake ack without re-running the effect, and finish the slot.
	restoreStart := time.Now()
	f.setOutage(false)
	close(restoreCh)
	var advanceRes struct {
		res *authority.AdvanceResult
		err *authority.Error
	}
	select {
	case advanceRes = <-advCh:
	case <-time.After(5 * time.Second):
		t.Fatal("slot did not complete after source restore")
	}
	recoveryWall := float64(time.Since(restoreStart).Microseconds()) / 1000.0
	if advanceRes.err != nil {
		t.Fatalf("advance after outage restore: %v (res=%+v)", advanceRes.err, advanceRes.res)
	}
	if !f.waitFor(2*time.Second, func() bool { return c.Owner().State() == virtualtime.StateHealthyIdle && f.participantStreamOpen("p1") }) {
		t.Fatalf("client not healthy after outage restore: state=%s", c.Owner().State())
	}
	if executions.Load() != 1 {
		t.Fatalf("handler executions after mid-slot outage = %d, want 1", executions.Load())
	}
	if j, ok := c.Journal().(*virtualtime.MemoryJournal); !ok || j.Len() != 1 {
		t.Fatalf("journal after outage replay = %v ok=%v, want 1 record", c.Journal(), ok)
	}
	if !c.CommittedTime().Equal(m3Base.Add(time.Hour)) {
		t.Fatalf("client committed after recovery = %v", c.CommittedTime())
	}
	if f.a.ControlStatus().Incomplete {
		t.Fatal("authority incomplete after outage recovery")
	}
	idsAfter := f.attachIDsCopy()
	if len(idsAfter) <= len(idsBefore) {
		t.Fatalf("reconnect after outage did not attach: %v", idsAfter)
	}
	if idsAfter[len(idsAfter)-1] == idsAfter[len(idsBefore)-1] {
		t.Fatalf("reconnect after outage reused attach_id: %v", idsAfter)
	}
	recordM3(t, M3Measurement{
		Name:   "m3-source-outage-mid-slot",
		WallMS: recoveryWall,
		Bounds: map[string]interface{}{
			"handler_executions":   1,
			"journal_records":      1,
			"degraded_business":    "VirtualTimeUnavailable",
			"clock_held":           true,
			"authority_incomplete": false,
			"recovery_bounded":     recoveryWall < 3000,
		},
	})
	if recoveryWall > 3000 {
		t.Fatalf("mid-slot outage recovery wall %.1fms exceeds 3000ms bound", recoveryWall)
	}
}

func TestM3CrashRestartJournalRestoration(t *testing.T) {
	dir := t.TempDir()
	journalPath := filepath.Join(dir, "journal.json")
	f := newFixture(t, "world-a", map[string]string{"p1": "tok1"}, func(c *authority.Config) {
		c.Limits.AckTimeoutMs = 5000
	})
	j1, err := newFileJournal(journalPath)
	if err != nil {
		t.Fatal(err)
	}
	c1 := f.client("p1", nil, virtualtime.WithJournal(j1))
	f.connect(t, c1)
	epoch, inc := c1.Identity()
	if _, err := c1.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
		TimerID: "crash-job", OwnerID: "owner", DueTime: protoTSHours(1),
	}); err != nil {
		t.Fatal(err)
	}
	f.setBlockWakeAck(true)
	ctx := context.Background()
	stream, err := c1.OpenStream(ctx)
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	advCh := make(chan struct {
		res *authority.AdvanceResult
		err *authority.Error
	}, 1)
	go func() {
		res, aerr := advanceHours(f, 1)
		advCh <- struct {
			res *authority.AdvanceResult
			err *authority.Error
		}{res, aerr}
	}()
	var effects atomic.Int64
	var wakeEv *virtualtime.Event
	for i := 0; i < 3; i++ {
		ev, err := stream.Next()
		if err != nil {
			t.Fatalf("stream Next %d: %v", i, err)
		}
		switch ev.Type {
		case virtualtime.EventSlotBegin, virtualtime.EventSlotActivate:
			if err := c1.HandleEvent(ctx, *ev, nil); err != nil {
				t.Fatalf("HandleEvent %s: %v", ev.Type, err)
			}
		case virtualtime.EventWake:
			evCopy := *ev
			wakeEv = &evCopy
			err := c1.HandleEvent(ctx, *ev, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
				effects.Add(1)
				return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
			})
			if err == nil {
				t.Fatal("expected wake ack failure while middleware blocks wake-ack HTTP")
			}
		}
	}
	if wakeEv == nil {
		t.Fatal("wake event not observed")
	}
	_ = stream.Close()
	if effects.Load() != 1 {
		t.Fatalf("pre-crash effects = %d, want 1", effects.Load())
	}
	if j1.Len() != 1 {
		t.Fatalf("file journal before crash = %d records, want 1", j1.Len())
	}
	if f.a.ControlStatus().Incomplete {
		t.Fatal("authority aborted before crash/restart window")
	}
	// Simulated crash: discard c1; restart from durable journal and persisted
	// session epoch/incarnation. The authority still has the outstanding wake.
	j2, err := newFileJournal(journalPath)
	if err != nil {
		t.Fatal(err)
	}
	if j2.Len() != 1 {
		t.Fatalf("reloaded journal = %d records, want 1", j2.Len())
	}
	f.setBlockWakeAck(false)
	c2 := f.client("p1", nil,
		virtualtime.WithJournal(j2),
		virtualtime.WithResumeState(epoch, inc),
		virtualtime.WithIDGenerator(func(prefix string) string { return "restart-" + prefix + "-1" }),
	)
	start := time.Now()
	if err := c2.Connect(ctx); err != nil {
		t.Fatalf("restart Connect: %v", err)
	}
	if epoch2, inc2 := c2.Identity(); epoch2 != epoch || inc2 != inc {
		t.Fatalf("restart identity = %s/%s, want %s/%s", epoch2, inc2, epoch, inc)
	}
	var restartHandlerCalls atomic.Int64
	run2 := f.startRun(t, c2, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
		restartHandlerCalls.Add(1)
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	})
	var adv struct {
		res *authority.AdvanceResult
		err *authority.Error
	}
	select {
	case adv = <-advCh:
	case <-time.After(5 * time.Second):
		t.Fatal("slot did not finish after journal-restored restart")
	}
	recoveryWall := float64(time.Since(start).Microseconds()) / 1000.0
	if adv.err != nil {
		t.Fatalf("advance after restart: %v", adv.err)
	}
	if !f.waitFor(2*time.Second, func() bool { return c2.Owner().State() == virtualtime.StateHealthyIdle }) {
		t.Fatalf("restarted client state = %s", c2.Owner().State())
	}
	run2.stop()
	if effects.Load() != 1 || restartHandlerCalls.Load() != 0 {
		t.Fatalf("duplicate effect after restart: effects=%d restartHandlers=%d", effects.Load(), restartHandlerCalls.Load())
	}
	if !c2.CommittedTime().Equal(m3Base.Add(time.Hour)) {
		t.Fatalf("restarted client committed = %v", c2.CommittedTime())
	}
	if f.a.ControlStatus().Incomplete {
		t.Fatal("authority incomplete after journal-restored restart")
	}
	recordM3(t, M3Measurement{
		Name:   "m3-crash-restart-journal",
		WallMS: recoveryWall,
		Bounds: map[string]interface{}{
			"effects_before_crash":  1,
			"effects_after_restart": 1,
			"restart_handler_calls": 0,
			"journal_records":       j2.Len(),
			"recovery_bounded":      recoveryWall < 2000,
		},
	})
	if recoveryWall > 2000 {
		t.Fatalf("journal restart recovery wall %.1fms exceeds 2000ms bound", recoveryWall)
	}

	// Ephemeral restart without persisted session/journal state fails closed.
	f2 := newFixture(t, "world-a", map[string]string{"p1": "tok1"}, nil)
	cOld := f2.client("p1", nil)
	f2.connect(t, cOld)
	if _, err := cOld.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
		TimerID: "orphan", OwnerID: "owner", DueTime: protoTSHours(2),
	}); err != nil {
		t.Fatal(err)
	}
	fresh := f2.client("p1", nil)
	if _, err := fresh.Attach(context.Background()); !hasCode(err, virtualtime.CodeParticipantRecovery) {
		t.Fatalf("ephemeral restart without persisted state error = %v, want ParticipantRecoveryRequired", err)
	}
}

func TestM3SlowIgnoreContextExternalEffectsBounded(t *testing.T) {
	t.Run("slow-within-ack-timeout-commits", func(t *testing.T) {
		f := newFixture(t, "world-a", nil, func(c *authority.Config) { c.Limits.AckTimeoutMs = 500 })
		c := f.client("p1", nil)
		f.connect(t, c)
		if _, err := c.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
			TimerID: "slow-ok", OwnerID: "owner", DueTime: protoTSHours(1),
		}); err != nil {
			t.Fatal(err)
		}
		run := f.startRun(t, c, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
			time.Sleep(20 * time.Millisecond)
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		})
		res, aerr := advanceHours(f, 1)
		run.stop()
		if aerr != nil || res.Incomplete {
			t.Fatalf("slow effect within ack timeout aborted: err=%v incomplete=%v", aerr, res.Incomplete)
		}
		if !c.CommittedTime().Equal(m3Base.Add(time.Hour)) {
			t.Fatalf("committed = %v", c.CommittedTime())
		}
	})

	t.Run("ignore-context-effect-exceeds-ack-timeout", func(t *testing.T) {
		const ackTimeout = 120 * time.Millisecond
		f := newFixture(t, "world-a", nil, func(c *authority.Config) { c.Limits.AckTimeoutMs = int(ackTimeout / time.Millisecond) })
		c := f.client("p1", nil)
		f.connect(t, c)
		if _, err := c.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
			TimerID: "slow-ignore", OwnerID: "owner", DueTime: protoTSHours(1),
		}); err != nil {
			t.Fatal(err)
		}
		var executions atomic.Int64
		run := f.startRun(t, c, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
			executions.Add(1)
			// Deliberately ignores ctx and outlives the authority AckTimeout.
			time.Sleep(300 * time.Millisecond)
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		})
		start := time.Now()
		res, aerr := advanceHours(f, 1)
		if aerr == nil || aerr.Code != "AckTimeout" {
			t.Fatalf("advance error = %v res=%+v, want AckTimeout", aerr, res)
		}
		if !f.waitFor(time.Second, func() bool { return run.finished() }) {
			t.Fatal("client Run did not terminate after ignored-context effect timeout")
		}
		elapsed := float64(time.Since(start).Microseconds()) / 1000.0
		if !hasCode(run.result(), virtualtime.CodeSlotFenced) && !hasCode(run.result(), virtualtime.CodeAckTimeout) {
			t.Fatalf("Run result = %v, want SlotFenced or AckTimeout", run.result())
		}
		if c.Owner().State() != virtualtime.StateIncomplete {
			t.Fatalf("client state = %s, want incomplete", c.Owner().State())
		}
		if !c.CommittedTime().Equal(m3Base) {
			t.Fatalf("ignored-context effect advanced committed time: %v", c.CommittedTime())
		}
		if !f.a.ControlStatus().Incomplete {
			t.Fatal("authority not incomplete after AckTimeout abort")
		}
		if executions.Load() != 1 {
			t.Fatalf("executions = %d, want 1", executions.Load())
		}
		if elapsed < 80 || elapsed > 2000 {
			t.Fatalf("ignored-context effect elapsed %.1fms outside bounded window (want >=80ms and <=2000ms)", elapsed)
		}
		recordM3(t, M3Measurement{
			Name:   "m3-slow-ignore-context-effect",
			WallMS: elapsed,
			Bounds: map[string]interface{}{
				"ack_timeout_ms":      ackTimeout.Milliseconds(),
				"error":               aerr.Code,
				"handler_executions":  1,
				"committed_unchanged": true,
				"state_incomplete":    true,
				"elapsed_bounded":     elapsed <= 2000,
				"no_indefinite_stall": true,
			},
		})
	})
}

func TestM3MultiWorldParticipantIsolationAndSecrets(t *testing.T) {
	fA := newFixture(t, "world-a", map[string]string{"p1": "tok1", "p2": "tok2"}, nil)
	fB := newFixture(t, "world-b", map[string]string{"p1": "tok3"}, func(c *authority.Config) {
		// Deliberately include a cross-world-bound token to prove auth binding
		// rejects world mismatch before state access.
		c.Bindings["tokA1"] = authority.Binding{WorldID: "world-a", ParticipantID: "p1"}
	})
	cA1 := fA.client("p1", nil)
	cA2 := fA.client("p2", nil)
	cB1 := fB.client("p1", nil)
	ctx := context.Background()
	for _, c := range []*virtualtime.Client{cA1, cA2, cB1} {
		if err := c.Connect(ctx); err != nil {
			t.Fatalf("Connect: %v", err)
		}
	}
	if _, err := cA1.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
		TimerID: "a1-timer", OwnerID: "owner", DueTime: protoTSHours(1),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := cA2.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
		TimerID: "a2-timer", OwnerID: "owner", DueTime: protoTSHours(2),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := cB1.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
		TimerID: "b1-timer", OwnerID: "owner", DueTime: protoTSHours(3),
	}); err != nil {
		t.Fatal(err)
	}
	// Participant-scoped reset in world A cancels only p1's timer; p2 in the
	// same world and p1 in world B remain untouched.
	if _, err := cA1.ResetParticipant(ctx); err != nil {
		t.Fatalf("reset p1/world-a: %v", err)
	}
	if got := fA.a.ControlStatus().PendingTimers; got != 1 {
		t.Fatalf("world-a pending after reset = %d, want p2 timer only", got)
	}
	if got := fB.a.ControlStatus().PendingTimers; got != 1 {
		t.Fatalf("world-b pending changed by world-a reset: %d", got)
	}
	var mu sync.Mutex
	var a1Wakes, a2Wakes, b1Wakes []string
	runA1 := fA.startRun(t, cA1, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
		mu.Lock()
		a1Wakes = append(a1Wakes, w.TimerID)
		mu.Unlock()
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	})
	defer runA1.stop()
	runA2 := fA.startRun(t, cA2, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
		mu.Lock()
		a2Wakes = append(a2Wakes, w.TimerID)
		mu.Unlock()
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	})
	defer runA2.stop()
	runB1 := fB.startRun(t, cB1, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
		mu.Lock()
		b1Wakes = append(b1Wakes, w.TimerID)
		mu.Unlock()
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	})
	defer runB1.stop()
	start := time.Now()
	resA, errA := advanceHours(fA, 2)
	if errA != nil {
		t.Fatalf("advance world-a: %v", errA)
	}
	if resA.CommittedTime != "2026-12-21T02:00:00.000000000Z" {
		t.Fatalf("world-a committed = %s", resA.CommittedTime)
	}
	if stB := fB.a.ControlStatus(); stB.CommittedTime != "2026-12-21T00:00:00.000000000Z" || stB.PendingTimers != 1 {
		t.Fatalf("world-b changed by world-a advance: %+v", stB)
	}
	if !cB1.CommittedTime().Equal(m3Base) {
		t.Fatalf("world-b client committed changed: %v", cB1.CommittedTime())
	}
	resB, errB := advanceHours(fB, 3)
	if errB != nil {
		t.Fatalf("advance world-b: %v", errB)
	}
	if resB.CommittedTime != "2026-12-21T03:00:00.000000000Z" {
		t.Fatalf("world-b committed = %s", resB.CommittedTime)
	}
	if stA := fA.a.ControlStatus(); stA.CommittedTime != "2026-12-21T02:00:00.000000000Z" {
		t.Fatalf("world-a changed by world-b advance: %+v", stA)
	}
	if len(a1Wakes) != 0 || len(a2Wakes) != 1 || a2Wakes[0] != "a2-timer" {
		t.Fatalf("world-a wakes a1=%v a2=%v", a1Wakes, a2Wakes)
	}
	if len(b1Wakes) != 1 || b1Wakes[0] != "b1-timer" {
		t.Fatalf("world-b wakes = %v", b1Wakes)
	}
	// Cross-world token isolation: unknown token -> 401; token bound to another
	// world -> 409 VirtualTimeWorldMismatch before state access.
	postAttach := func(baseURL, token string) (int, map[string]interface{}) {
		body, _ := json.Marshal(map[string]interface{}{
			"protocol_version": virtualtime.ProtocolVersion,
			"world_id":         "world-b",
			"participant_id":   "p1",
			"attach_id":        "cross-" + token,
		})
		req, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/attach", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out map[string]interface{}
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return resp.StatusCode, out
	}
	code, body := postAttach(fB.srv.URL, "tok1")
	if code != http.StatusUnauthorized {
		t.Fatalf("cross-world unknown token HTTP %d %+v, want 401", code, body)
	}
	code, body = postAttach(fB.srv.URL, "tokA1")
	if code != http.StatusConflict {
		t.Fatalf("cross-world-bound token HTTP %d %+v, want 409 WorldMismatch", code, body)
	}
	if eo, ok := body["error"].(map[string]interface{}); !ok || eo["code"] != "VirtualTimeWorldMismatch" {
		t.Fatalf("cross-world-bound token body = %+v", body)
	}
	// Secrets/tokens never appear in status/trace/metrics diagnostics.
	secrets := []string{"tok1", "tok2", "tok3", "tokA1"}
	for name, f := range map[string]*fixture{"world-a": fA, "world-b": fB} {
		statusRaw, _ := json.Marshal(f.a.ControlStatus())
		traceRaw, _ := json.Marshal(f.a.TraceSince(0))
		metricsRaw, _ := json.Marshal(f.a.ControlMetrics())
		for _, secret := range secrets {
			for label, raw := range map[string][]byte{"status": statusRaw, "trace": traceRaw, "metrics": metricsRaw} {
				if bytes.Contains(raw, []byte(secret)) {
					t.Fatalf("%s %s leaked secret %q", name, label, secret)
				}
			}
		}
	}
	wall := float64(time.Since(start).Microseconds()) / 1000.0
	recordM3(t, M3Measurement{
		Name:   "m3-multi-world-participant-isolation",
		WallMS: wall,
		Bounds: map[string]interface{}{
			"worlds":                2,
			"participants":          3,
			"cross_world_token_401": true,
			"cross_world_bound_409": true,
			"secrets_redacted":      true,
			"reset_isolated":        true,
			"advance_isolated":      true,
		},
	})
	if wall > 2000 {
		t.Fatalf("isolation test wall %.1fms exceeds 2000ms bound", wall)
	}
}

func TestM3ClientBoundsLifecycleMetadataAndJournalRetention(t *testing.T) {
	f := newFixture(t, "world-a", map[string]string{"p1": "tok1"}, func(c *authority.Config) {
		c.Limits.MaxTraceEvents = 8
		c.Limits.MaxPendingTimers = 4
		c.Limits.IdempotencyRetentionSize = 4
		c.Limits.MaxStreamReplayEvents = 12
		c.Limits.AckTimeoutMs = 1000
	})
	journal := virtualtime.NewMemoryJournalWithLimit(3)
	c := f.client("p1", nil, virtualtime.WithJournal(journal))
	ctx := context.Background()
	if err := c.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if got := c.EffectiveLimits().MaxTraceEvents; got != 8 {
		t.Fatalf("client effective max_trace_events = %d, want 8", got)
	}
	if got := c.TraceCapacity(); got != 8 {
		t.Fatalf("client trace ring capacity = %d, want 8", got)
	}
	// Register pending timers up to the authority pending bound; 5th rejected.
	for i := 0; i < 4; i++ {
		if _, err := c.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
			TimerID: fmt.Sprintf("bound-%d", i), OwnerID: "owner", DueTime: protoTSHours(50),
		}); err != nil {
			t.Fatalf("register bound-%d: %v", i, err)
		}
	}
	if _, err := c.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
		TimerID: "bound-overflow", OwnerID: "owner", DueTime: protoTSHours(50),
	}); !hasCode(err, virtualtime.CodeTooManyTimers) {
		t.Fatalf("pending overflow error = %v, want TooManyTimers", err)
	}
	if got := len(c.PendingTimers()); got != 4 {
		t.Fatalf("client pending timers = %d, want 4", got)
	}
	// Metadata export is secret-free and includes the manifest; preflight
	// rejects past/policy-invalid restore timers before mutating state.
	meta, err := c.ExportMetadata()
	if err != nil {
		t.Fatalf("ExportMetadata: %v", err)
	}
	if meta.Schema != virtualtime.MetadataSchema || meta.WorldID != "world-a" ||
		meta.ParticipantID != "p1" || len(meta.Timers) != 4 {
		t.Fatalf("metadata shape = schema:%s world:%s participant:%s timers:%d",
			meta.Schema, meta.WorldID, meta.ParticipantID, len(meta.Timers))
	}
	metaRaw, _ := json.Marshal(meta)
	if bytes.Contains(metaRaw, []byte("tok1")) {
		t.Fatal("exported virtual-time metadata leaked auth token")
	}
	pre, err := c.PreflightImport(ctx, meta)
	if err != nil || pre.TimerCount != 4 {
		t.Fatalf("PreflightImport = %+v err=%v", pre, err)
	}
	past := meta
	past.Timers = append([]virtualtime.TimerManifest(nil), meta.Timers...)
	past.Timers[0].DueTime = virtualtime.NewTimestamp(m3Base.Add(-time.Hour))
	if _, err := c.PreflightImport(ctx, past); !hasCode(err, virtualtime.CodeTimerInPast) {
		t.Fatalf("past restore timer error = %v, want TimerInPast", err)
	}
	badWorld := meta
	badWorld.WorldID = "world-b"
	if err := c.ValidateMetadata(badWorld); !hasCode(err, virtualtime.CodeWorldMismatch) {
		t.Fatalf("bad world metadata error = %v, want WorldMismatch", err)
	}
	badEpoch := meta
	badEpoch.Epoch = "E-other"
	if err := c.ValidateMetadata(badEpoch); !hasCode(err, virtualtime.CodeEpochMismatch) {
		t.Fatalf("bad epoch metadata error = %v, want EpochMismatch", err)
	}
	dup := meta
	dup.Timers = append([]virtualtime.TimerManifest(nil), meta.Timers...)
	dup.Timers[1].TimerID = dup.Timers[0].TimerID
	if err := c.ValidateMetadata(dup); !hasCode(err, virtualtime.CodeTimerConflict) {
		t.Fatalf("duplicate manifest timer error = %v, want TimerConflict", err)
	}
	// Drive enough operations/slots to exceed the trace ring capacity; the
	// bounded client trace ring and authority trace/replay stay capped.
	run := f.startRun(t, c, nil)
	for h := 1; h <= 10; h++ {
		if res, aerr := advanceHours(f, h); aerr != nil || res.Incomplete {
			t.Fatalf("idle advance %d: err=%v incomplete=%v", h, aerr, res.Incomplete)
		}
	}
	run.stop()
	if got := c.TraceCount(); got == 0 || got > 8 {
		t.Fatalf("client trace retained = %d, want 1..8", got)
	}
	if got := len(c.TraceEvents(0)); got != c.TraceCount() {
		t.Fatalf("TraceEvents(0) = %d, TraceCount = %d", got, c.TraceCount())
	}
	traceRaw, _ := json.Marshal(c.TraceEvents(0))
	if bytes.Contains(traceRaw, []byte("tok1")) {
		t.Fatal("client trace leaked auth token")
	}
	authTrace := f.a.TraceSince(0)
	if len(authTrace) == 0 || len(authTrace) > 8 {
		t.Fatalf("authority trace retained = %d, want 1..8", len(authTrace))
	}
	seq := uint64(0)
	for _, p := range f.a.ControlStatus().Participants {
		if p.ParticipantID == "p1" {
			seq = p.Sequence
		}
	}
	if seq < 40 {
		t.Fatalf("stream sequence = %d, want > replay retention from 10 idle slots", seq)
	}
	// Replay eviction still returns typed ResyncRequired with the small bound.
	req, _ := http.NewRequest(http.MethodGet, f.srv.URL+"/v1/stream?since=0", nil)
	req.Header.Set("Authorization", "Bearer tok1")
	for k, v := range map[string]string{
		"X-Virtual-Time-Protocol":    virtualtime.ProtocolVersion,
		"X-Virtual-Time-World":       "world-a",
		"X-Virtual-Time-Participant": "p1",
		"X-Virtual-Time-Epoch":       meta.Epoch,
		"X-Virtual-Time-Incarnation": meta.Incarnation,
	} {
		req.Header.Set(k, v)
	}
	resp, err := f.srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("evicted replay status = %d, want 409", resp.StatusCode)
	}
	// Client journal retention: bounded to 3 live records + expired tombstones;
	// evicted key returns typed IdempotencyExpired, never silent miss/re-run.
	for i := 0; i < 4; i++ {
		key := virtualtime.ExecutionKey{
			WorldID: "world-a", Epoch: meta.Epoch, ParticipantID: "p1", Incarnation: meta.Incarnation,
			SlotID: "S", TimerID: fmt.Sprintf("j-%d", i), LeaseToken: "l",
		}
		if err := journal.Put(key, virtualtime.AckRecord{Result: virtualtime.AckOK}); err != nil {
			t.Fatal(err)
		}
	}
	evicted := virtualtime.ExecutionKey{
		WorldID: "world-a", Epoch: meta.Epoch, ParticipantID: "p1", Incarnation: meta.Incarnation,
		SlotID: "S", TimerID: "j-0", LeaseToken: "l",
	}
	if _, _, err := journal.Get(evicted); !hasCode(err, virtualtime.CodeIdempotencyExpired) {
		t.Fatalf("evicted client journal key error = %v, want IdempotencyExpired", err)
	}
	snap, err := journal.ExportSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Records) != 3 {
		t.Fatalf("client journal snapshot records = %d, want 3", len(snap.Records))
	}
	recordM3(t, M3Measurement{
		Name: "m3-client-bounds-lifecycle-metadata",
		Bounds: map[string]interface{}{
			"client_trace_capacity":    8,
			"client_trace_retained":    c.TraceCount(),
			"authority_trace_retained": len(authTrace),
			"pending_timers":           len(c.PendingTimers()),
			"replay_evicted_status":    resp.StatusCode,
			"journal_retention":        3,
			"journal_snapshot_records": len(snap.Records),
			"metadata_timers":          len(meta.Timers),
			"metadata_secret_free":     true,
		},
	})
}
