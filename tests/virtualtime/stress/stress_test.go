package stress_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

var stressBase = time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)

// Measurement is one captured performance/reliability result.
type Measurement struct {
	Name                   string                 `json:"name"`
	WallMS                 float64                `json:"wall_ms"`
	VirtualHours           float64                `json:"virtual_hours,omitempty"`
	Slots                  int                    `json:"slots,omitempty"`
	Wakes                  int                    `json:"wakes,omitempty"`
	StreamEvents           int64                  `json:"stream_events,omitempty"`
	Messages               int64                  `json:"messages,omitempty"`
	MessagesPerVirtualHour float64                `json:"messages_per_virtual_hour,omitempty"`
	WakeLatencyMinMS       float64                `json:"wake_latency_min_ms"`
	WakeLatencyP50MS       float64                `json:"wake_latency_p50_ms"`
	WakeLatencyP95MS       float64                `json:"wake_latency_p95_ms"`
	WakeLatencyMaxMS       float64                `json:"wake_latency_max_ms"`
	Bounds                 map[string]interface{} `json:"bounds,omitempty"`
	Extra                  map[string]interface{} `json:"extra,omitempty"`
}

var (
	measurementsMu sync.Mutex
	measurements   []Measurement
	stressOutDir   string
)

func TestMain(m *testing.M) {
	stressOutDir = os.Getenv("VT_STRESS_OUT")
	code := m.Run()
	if stressOutDir != "" {
		_ = os.MkdirAll(stressOutDir, 0o755)
		payload := map[string]interface{}{
			"protocol_version": authority.ProtocolVersion,
			"heavy":            stressHeavy(),
			"measurements":     measurements,
		}
		raw, _ := json.MarshalIndent(payload, "", "  ")
		path := filepath.Join(stressOutDir, "measurements.json")
		if err := os.WriteFile(path, append(raw, '\n'), 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "write stress measurements: %v\n", err)
			code = 1
		} else {
			fmt.Fprintf(os.Stderr, "stress measurements written to %s\n", path)
		}
	}
	os.Exit(code)
}

func stressHeavy() bool {
	v := os.Getenv("VT_STRESS_HEAVY")
	return v == "1" || v == "true"
}

func recordMeasurement(t *testing.T, m Measurement) {
	t.Helper()
	t.Logf("STRESS %s: wall=%.2fms slots=%d wakes=%d events=%d messages=%d msgs/vhr=%.1f wake_latency p50=%.3fms p95=%.3fms max=%.3fms",
		m.Name, m.WallMS, m.Slots, m.Wakes, m.StreamEvents, m.Messages, m.MessagesPerVirtualHour,
		m.WakeLatencyP50MS, m.WakeLatencyP95MS, m.WakeLatencyMaxMS)
	measurementsMu.Lock()
	measurements = append(measurements, m)
	measurementsMu.Unlock()
}

type stressFixture struct {
	t     *testing.T
	a     *authority.Authority
	srv   *httptest.Server
	idSeq atomic.Int64
}

func newStressFixture(t *testing.T, mutate func(*authority.Config)) *stressFixture {
	t.Helper()
	cfg := authority.Config{
		WorldID:   "world-a",
		Epoch:     "E1",
		StartTime: stressBase,
		Bindings: map[string]authority.Binding{
			"tok1": {WorldID: "world-a", ParticipantID: "p1"},
		},
		Limits: authority.Limits{AckTimeoutMs: 5000},
	}
	if mutate != nil {
		mutate(&cfg)
	}
	a := authority.New(cfg)
	srv := httptest.NewServer(authority.NewServer(a).Handler())
	t.Cleanup(srv.Close)
	return &stressFixture{t: t, a: a, srv: srv}
}

func (f *stressFixture) idGen(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, f.idSeq.Add(1))
}

func (f *stressFixture) client() *virtualtime.Client {
	f.t.Helper()
	cfg := virtualtime.Config{
		SourceURL:             f.srv.URL,
		WorldID:               "world-a",
		ParticipantID:         "p1",
		Token:                 "tok1",
		AllowInsecureLoopback: true,
		InitialConnectTimeout: 5 * time.Second,
	}
	c, err := virtualtime.NewClient(cfg,
		virtualtime.WithHTTPClient(f.srv.Client()),
		virtualtime.WithSleep(func(ctx context.Context, d time.Duration) error { return ctx.Err() }),
		virtualtime.WithRNG(func() float64 { return 0 }),
		virtualtime.WithIDGenerator(f.idGen),
	)
	if err != nil {
		f.t.Fatalf("NewClient: %v", err)
	}
	return c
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

func (f *stressFixture) connect(t *testing.T, c *virtualtime.Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect: %v", err)
	}
}

func (f *stressFixture) startRun(t *testing.T, c *virtualtime.Client, handler virtualtime.WakeHandler) *runHandle {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	if err := c.Connect(ctx); err != nil {
		cancel()
		t.Fatalf("Connect: %v", err)
	}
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
		select {
		case <-h.done:
		case <-time.After(2 * time.Second):
		}
	})
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		for _, p := range f.a.ControlStatus().Participants {
			if p.ParticipantID == "p1" && p.StreamOpen {
				return h
			}
		}
		select {
		case <-h.done:
			t.Fatalf("Run ended before stream open: %v", h.result())
		default:
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("stream did not open")
	return h
}

func (h *runHandle) stop() {
	if h == nil || h.cancel == nil {
		return
	}
	h.cancel()
	select {
	case <-h.done:
	case <-time.After(2 * time.Second):
	}
	h.cancel = nil
}

func (f *stressFixture) advanceHours(hours int) (*authority.AdvanceResult, *authority.Error) {
	return f.a.ControlAdvance(stressBase.Add(time.Duration(hours) * time.Hour))
}

func protoTS(hours int) virtualtime.Timestamp {
	return virtualtime.NewTimestamp(stressBase.Add(time.Duration(hours) * time.Hour))
}

func wakeLatency(entries []authority.TraceEntry) (min, p50, p95, max float64) {
	dispatch := map[string]time.Time{}
	var lat []float64
	for _, e := range entries {
		ts, err := time.Parse(time.RFC3339Nano, e.RealTime)
		if err != nil {
			continue
		}
		if e.Type == "wake.dispatch" && e.WakeID != "" {
			dispatch[e.WakeID] = ts
		}
		if e.Type == "wake.ack" && e.WakeID != "" {
			if start, ok := dispatch[e.WakeID]; ok {
				v := float64(ts.Sub(start).Nanoseconds()) / 1e6
				if v < 0 {
					v = 0
				}
				lat = append(lat, v)
			}
		}
	}
	if len(lat) == 0 {
		return 0, 0, 0, 0
	}
	sort.Float64s(lat)
	pct := func(p float64) float64 {
		idx := int(float64(len(lat)-1) * p)
		if idx < 0 {
			idx = 0
		}
		if idx >= len(lat) {
			idx = len(lat) - 1
		}
		return lat[idx]
	}
	return lat[0], pct(0.50), pct(0.95), lat[len(lat)-1]
}

func TestStressHourlyCatchUp(t *testing.T) {
	cases := []int{24}
	if stressHeavy() {
		cases = append(cases, 72)
	}
	for _, hours := range cases {
		t.Run(fmt.Sprintf("%dh", hours), func(t *testing.T) {
			f := newStressFixture(t, nil)
			c := f.client()
			f.connect(t, c)
			ctx := context.Background()
			for h := 1; h <= hours; h++ {
				if _, err := c.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
					TimerID: fmt.Sprintf("hourly-%03d", h),
					OwnerID: "scheduler",
					DueTime: protoTS(h),
				}); err != nil {
					t.Fatalf("register hour %d: %v", h, err)
				}
			}
			var wakes atomic.Int64
			start := time.Now()
			run := f.startRun(t, c, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
				wakes.Add(1)
				return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
			})
			res, aerr := f.advanceHours(hours)
			wall := float64(time.Since(start).Microseconds()) / 1000.0
			run.stop()
			if aerr != nil {
				t.Fatalf("advance: %v", aerr)
			}
			if res.Incomplete || res.Executed != hours || res.Wakes != hours {
				t.Fatalf("result = executed:%d wakes:%d incomplete:%v abort:%s", res.Executed, res.Wakes, res.Incomplete, res.AbortCode)
			}
			if res.CommittedTime != authority.FormatTime(stressBase.Add(time.Duration(hours)*time.Hour)) {
				t.Fatalf("committed = %s", res.CommittedTime)
			}
			if wakes.Load() != int64(hours) {
				t.Fatalf("handler wakes = %d, want %d", wakes.Load(), hours)
			}
			if !c.CommittedTime().Equal(stressBase.Add(time.Duration(hours) * time.Hour)) {
				t.Fatalf("client committed = %v", c.CommittedTime())
			}
			m := f.a.ControlMetrics()
			min, p50, p95, max := wakeLatency(f.a.TraceSince(0))
			measure := Measurement{
				Name:                   fmt.Sprintf("hourly-catchup-%dh", hours),
				WallMS:                 wall,
				VirtualHours:           float64(hours),
				Slots:                  res.Executed,
				Wakes:                  res.Wakes,
				StreamEvents:           m.StreamEvents,
				Messages:               m.MessagesPerVirtualHr,
				MessagesPerVirtualHour: float64(m.MessagesPerVirtualHr) / float64(hours),
				WakeLatencyMinMS:       min,
				WakeLatencyP50MS:       p50,
				WakeLatencyP95MS:       p95,
				WakeLatencyMaxMS:       max,
			}
			recordMeasurement(t, measure)
			if wall > 30000 {
				t.Fatalf("wall time %.1fms exceeds 30000ms hard fixture bound", wall)
			}
			if p95 > 500 {
				t.Fatalf("p95 wake latency %.2fms exceeds 500ms hard fixture bound", p95)
			}
		})
	}
}

func TestStressSyntheticCatchUp(t *testing.T) {
	wakes := 2000
	name := "synthetic-catchup-2000-wakes"
	if stressHeavy() {
		wakes = 10000
		name = "synthetic-catchup-10000-wakes"
	}
	f := newStressFixture(t, func(c *authority.Config) {
		// Keep client-negotiable defaults (MaxCatchUpEvents=10000); explicit
		// ack timeout bound for the stress run.
		c.Limits.AckTimeoutMs = 30000
	})
	c := f.client()
	ctx := context.Background()
	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	seed := authority.SeedRequest{Timers: make([]authority.SeedTimer, 0, wakes)}
	due := protoTS(1)
	for i := 0; i < wakes; i++ {
		seed.Timers = append(seed.Timers, authority.SeedTimer{
			TimerID: fmt.Sprintf("syn-%06d", i),
			OwnerID: "synthetic",
			DueTime: due.Time.Format(authority.TimeFormat),
		})
	}
	startSeed := time.Now()
	seedResp, serr := f.a.ControlSeed(seed)
	if serr != nil {
		t.Fatalf("seed %d timers: %v", wakes, serr)
	}
	if seedResp.Seeded != wakes {
		t.Fatalf("seeded = %d, want %d", seedResp.Seeded, wakes)
	}
	seedWall := float64(time.Since(startSeed).Microseconds()) / 1000.0
	// Load the seeded pending timers into the real client so its ready
	// snapshot matches authority records.
	if _, err := c.FetchAndApplyStatus(ctx); err != nil {
		t.Fatalf("FetchAndApplyStatus after seed: %v", err)
	}
	if got := len(c.PendingTimers()); got != wakes {
		t.Fatalf("client pending timers after seed = %d, want %d", got, wakes)
	}
	var executed atomic.Int64
	start := time.Now()
	run := f.startRun(t, c, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
		executed.Add(1)
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	})
	res, aerr := f.advanceHours(1)
	wall := float64(time.Since(start).Microseconds()) / 1000.0
	run.stop()
	if aerr != nil {
		t.Fatalf("advance: %v", aerr)
	}
	if res.Incomplete || res.Wakes != wakes || len(res.Slots) != 1 || !res.Slots[0].Committed {
		t.Fatalf("result incomplete=%v wakes=%d slots=%d abort=%s", res.Incomplete, res.Wakes, len(res.Slots), res.AbortCode)
	}
	if executed.Load() != int64(wakes) {
		t.Fatalf("executed wakes = %d, want %d", executed.Load(), wakes)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("client pending after catch-up = %d", got)
	}
	m := f.a.ControlMetrics()
	min, p50, p95, max := wakeLatency(f.a.TraceSince(0))
	measure := Measurement{
		Name:                   name,
		WallMS:                 wall,
		VirtualHours:           1,
		Slots:                  1,
		Wakes:                  res.Wakes,
		StreamEvents:           m.StreamEvents,
		Messages:               m.MessagesPerVirtualHr,
		MessagesPerVirtualHour: float64(m.MessagesPerVirtualHr),
		WakeLatencyMinMS:       min,
		WakeLatencyP50MS:       p50,
		WakeLatencyP95MS:       p95,
		WakeLatencyMaxMS:       max,
		Extra: map[string]interface{}{
			"seed_wall_ms": seedWall,
		},
	}
	recordMeasurement(t, measure)
	if wall > 60000 {
		t.Fatalf("synthetic catch-up wall %.1fms exceeds 60000ms fixture bound", wall)
	}
	if p95 > 1000 {
		t.Fatalf("p95 wake latency %.2fms exceeds 1000ms fixture bound", p95)
	}
}

func TestStressMultiThousandTimers(t *testing.T) {
	timerCount := 1000
	name := "multi-timers-1000"
	if stressHeavy() {
		timerCount = 3000
		name = "multi-timers-3000"
	}
	f := newStressFixture(t, nil)
	c := f.client()
	ctx := context.Background()
	if err := c.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	seed := authority.SeedRequest{Timers: make([]authority.SeedTimer, 0, timerCount)}
	// Three distinct due instants with mixed owners to exercise deterministic
	// sorting across a multi-thousand pending set while remaining one advance.
	for i := 0; i < timerCount; i++ {
		hour := 1 + (i % 3)
		seed.Timers = append(seed.Timers, authority.SeedTimer{
			TimerID: fmt.Sprintf("mt-%05d", timerCount-i),
			OwnerID: fmt.Sprintf("owner-%d", i%5),
			DueTime: authority.FormatTime(stressBase.Add(time.Duration(hour) * time.Hour)),
		})
	}
	startSeed := time.Now()
	seedResp, serr := f.a.ControlSeed(seed)
	if serr != nil {
		t.Fatalf("seed timers: %v", serr)
	}
	seedWall := float64(time.Since(startSeed).Microseconds()) / 1000.0
	if seedResp.Seeded != timerCount {
		t.Fatalf("seeded = %d", seedResp.Seeded)
	}
	if got := f.a.ControlStatus().PendingTimers; got != timerCount {
		t.Fatalf("pending = %d, want %d", got, timerCount)
	}
	if _, err := c.FetchAndApplyStatus(ctx); err != nil {
		t.Fatalf("FetchAndApplyStatus: %v", err)
	}
	if got := len(c.PendingTimers()); got != timerCount {
		t.Fatalf("client pending = %d, want %d", got, timerCount)
	}
	var executed atomic.Int64
	start := time.Now()
	run := f.startRun(t, c, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
		executed.Add(1)
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	})
	res, aerr := f.advanceHours(3)
	wall := float64(time.Since(start).Microseconds()) / 1000.0
	run.stop()
	if aerr != nil {
		t.Fatalf("advance: %v", aerr)
	}
	if res.Incomplete || res.Wakes != timerCount || res.Executed != 3 {
		t.Fatalf("result executed=%d wakes=%d incomplete=%v abort=%s", res.Executed, res.Wakes, res.Incomplete, res.AbortCode)
	}
	if executed.Load() != int64(timerCount) {
		t.Fatalf("executed = %d, want %d", executed.Load(), timerCount)
	}
	for _, s := range res.Slots {
		if len(s.Wakes) == 0 {
			continue
		}
		for i := 1; i < len(s.Wakes); i++ {
			prev, cur := s.Wakes[i-1], s.Wakes[i]
			if prev.OrderKey[0] > cur.OrderKey[0] ||
				(prev.OrderKey[0] == cur.OrderKey[0] && prev.OrderKey[1] > cur.OrderKey[1]) ||
				(prev.OrderKey[0] == cur.OrderKey[0] && prev.OrderKey[1] == cur.OrderKey[1] && prev.OrderKey[2] >= cur.OrderKey[2]) {
				t.Fatalf("wake order not sorted: %v then %v", prev.OrderKey, cur.OrderKey)
			}
		}
	}
	m := f.a.ControlMetrics()
	min, p50, p95, max := wakeLatency(f.a.TraceSince(0))
	measure := Measurement{
		Name:                   name,
		WallMS:                 wall,
		VirtualHours:           3,
		Slots:                  res.Executed,
		Wakes:                  res.Wakes,
		StreamEvents:           m.StreamEvents,
		Messages:               m.MessagesPerVirtualHr,
		MessagesPerVirtualHour: float64(m.MessagesPerVirtualHr) / 3,
		WakeLatencyMinMS:       min,
		WakeLatencyP50MS:       p50,
		WakeLatencyP95MS:       p95,
		WakeLatencyMaxMS:       max,
		Extra: map[string]interface{}{
			"timers":       timerCount,
			"seed_wall_ms": seedWall,
		},
	}
	recordMeasurement(t, measure)
	if wall > 30000 {
		t.Fatalf("multi-timer wall %.1fms exceeds 30000ms fixture bound", wall)
	}
	if p95 > 1000 {
		t.Fatalf("p95 %.2fms exceeds 1000ms fixture bound", p95)
	}
}

func TestStressDuplicateAndOutOfOrderWakeInjection(t *testing.T) {
	const duplicates = 32
	f := newStressFixture(t, nil)
	c := f.client()
	f.connect(t, c)
	ctx := context.Background()
	for i := 1; i <= duplicates; i++ {
		if _, err := c.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
			TimerID: fmt.Sprintf("dup-%03d", i),
			OwnerID: "dup-owner",
			DueTime: protoTS(i),
		}); err != nil {
			t.Fatal(err)
		}
	}
	var executions atomic.Int64
	start := time.Now()
	run := f.startRun(t, c, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
		executions.Add(1)
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	})
	for i := 1; i <= duplicates; i++ {
		if err := f.a.ControlInject(authority.Injection{DuplicateWakeNext: true}); err != nil {
			t.Fatalf("inject duplicate %d: %v", i, err)
		}
		res, aerr := f.advanceHours(i)
		if aerr != nil || res.Incomplete {
			t.Fatalf("advance %d: err=%v incomplete=%v", i, aerr, res.Incomplete)
		}
	}
	wall := float64(time.Since(start).Microseconds()) / 1000.0
	run.stop()
	if executions.Load() != duplicates {
		t.Fatalf("handler executions = %d, want %d (duplicate wakes must not re-run)", executions.Load(), duplicates)
	}
	if j, ok := c.Journal().(*virtualtime.MemoryJournal); !ok || j.Len() != duplicates {
		t.Fatalf("journal records = %v ok=%v, want %d", c.Journal(), ok, duplicates)
	}
	m := f.a.ControlMetrics()
	if m.DuplicateWakeInjected != duplicates {
		t.Fatalf("DuplicateWakeInjected = %d, want %d", m.DuplicateWakeInjected, duplicates)
	}
	if m.SlotsCommitted != duplicates {
		t.Fatalf("SlotsCommitted = %d, want %d", m.SlotsCommitted, duplicates)
	}

	// Out-of-order/gap wake events fed to the real client's sequence validator
	// must be rejected before payload decode/handler execution (no effect).
	f2 := newStressFixture(t, nil)
	c2 := f2.client()
	if err := c2.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	_, inc := c2.Identity()
	epoch := "E1"
	const injections = 2000
	var handlerCalls atomic.Int64
	handler := func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
		handlerCalls.Add(1)
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	rejected := 0
	for i := 0; i < injections; i++ {
		ev := virtualtime.Event{
			ProtocolVersion: virtualtime.ProtocolVersion,
			WorldID:         "world-a",
			Epoch:           epoch,
			ParticipantID:   "p1",
			Incarnation:     inc,
			Sequence:        uint64(2 + i*3), // always ahead of expected sequence
			Type:            virtualtime.EventWake,
			Payload:         json.RawMessage(`{}`),
		}
		err := c2.HandleEvent(ctx, ev, handler)
		var gap *virtualtime.SequenceGapError
		if errors.As(err, &gap) {
			rejected++
		} else if err != nil {
			t.Fatalf("injection %d unexpected error: %v", i, err)
		}
	}
	if rejected != injections {
		t.Fatalf("out-of-order rejected = %d, want %d", rejected, injections)
	}
	if handlerCalls.Load() != 0 {
		t.Fatalf("out-of-order wake handler calls = %d, want 0", handlerCalls.Load())
	}
	if c2.LastAppliedSequence() != 0 {
		t.Fatalf("out-of-order advanced sequence to %d", c2.LastAppliedSequence())
	}
	min, p50, p95, max := wakeLatency(f.a.TraceSince(0))
	recordMeasurement(t, Measurement{
		Name:                   "duplicate-and-out-of-order-wakes",
		WallMS:                 wall,
		VirtualHours:           float64(duplicates),
		Slots:                  duplicates,
		Wakes:                  duplicates,
		StreamEvents:           m.StreamEvents,
		Messages:               m.MessagesPerVirtualHr,
		MessagesPerVirtualHour: float64(m.MessagesPerVirtualHr) / float64(duplicates),
		WakeLatencyMinMS:       min,
		WakeLatencyP50MS:       p50,
		WakeLatencyP95MS:       p95,
		WakeLatencyMaxMS:       max,
		Bounds: map[string]interface{}{
			"duplicate_injections":  duplicates,
			"out_of_order_rejected": rejected,
			"handler_executions":    executions.Load(),
		},
	})
	if wall > 15000 {
		t.Fatalf("duplicate injection wall %.1fms exceeds 15000ms fixture bound", wall)
	}
}

func TestStressBoundedMemoryAndLimitFailures(t *testing.T) {
	f := newStressFixture(t, func(c *authority.Config) {
		c.Limits.MaxPendingTimers = 16
		c.Limits.MaxTraceEvents = 24
		c.Limits.MaxStreamReplayEvents = 12
		c.Limits.IdempotencyRetentionSize = 4
		c.Limits.AckTimeoutMs = 1000
	})
	c := f.client()
	ctx := context.Background()
	if err := c.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	// Idempotency retention bound: 5 keys with retention 4 evicts k1; reusing
	// k1 must return IdempotencyExpired, never create a duplicate.
	for i := 1; i <= 5; i++ {
		if _, err := c.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
			TimerID:        fmt.Sprintf("idem-%d", i),
			IdempotencyKey: fmt.Sprintf("k-%d", i),
			OwnerID:        "owner",
			DueTime:        protoTS(100),
		}); err != nil {
			t.Fatalf("register idem-%d: %v", i, err)
		}
	}
	if _, err := c.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
		TimerID: "idem-1", IdempotencyKey: "k-1", OwnerID: "owner", DueTime: protoTS(100),
	}); !virtualtime.IsCode(err, virtualtime.CodeIdempotencyExpired) {
		t.Fatalf("evicted idempotency key error = %v, want IdempotencyExpired", err)
	}
	// Pending timer bound: fill to 16 then reject the 17th without growth.
	for len(c.PendingTimers()) < 16 {
		i := len(c.PendingTimers())
		if _, err := c.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
			TimerID: fmt.Sprintf("fill-%02d", i), OwnerID: "owner", DueTime: protoTS(100),
		}); err != nil {
			t.Fatalf("fill timer %d: %v", i, err)
		}
	}
	_, err := c.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
		TimerID: "overflow", OwnerID: "owner", DueTime: protoTS(100),
	})
	if !virtualtime.IsCode(err, virtualtime.CodeTooManyTimers) {
		t.Fatalf("overflow error = %v, want TooManyTimers", err)
	}
	if got := f.a.ControlStatus().PendingTimers; got != 16 {
		t.Fatalf("pending after overflow = %d, want 16", got)
	}
	if got := len(c.PendingTimers()); got != 16 {
		t.Fatalf("client pending after overflow = %d, want 16", got)
	}
	// Trace/replay rings: generate 12 idle hourly slots (48 stream events, well
	// above both bounds), then verify bounded trace and stream replay resync.
	run := f.startRun(t, c, nil)
	for h := 1; h <= 12; h++ {
		res, aerr := f.advanceHours(h)
		if aerr != nil || res.Incomplete {
			t.Fatalf("advance %d: %v %+v", h, aerr, res)
		}
	}
	run.stop()
	trace := f.a.TraceSince(0)
	if len(trace) == 0 || len(trace) > 24 {
		t.Fatalf("retained trace ring = %d entries, want <= 24 and > 0", len(trace))
	}
	var seq uint64
	for _, p := range f.a.ControlStatus().Participants {
		if p.ParticipantID == "p1" {
			seq = p.Sequence
		}
	}
	if seq < 48 {
		t.Fatalf("stream sequence after 12 idle slots = %d, want >= 48", seq)
	}
	// Raw GET stream since=0 must be evicted (409 ResyncRequired) with replay
	// retention 12; retained cursor must still open (200).
	epoch, inc := c.Identity()
	headers := map[string]string{
		"X-Virtual-Time-Protocol":    virtualtime.ProtocolVersion,
		"X-Virtual-Time-World":       "world-a",
		"X-Virtual-Time-Participant": "p1",
		"X-Virtual-Time-Epoch":       epoch,
		"X-Virtual-Time-Incarnation": inc,
	}
	getStream := func(since uint64, cancelAfterOpen bool) (int, map[string]interface{}) {
		req, _ := http.NewRequest(http.MethodGet, f.srv.URL+fmt.Sprintf("/v1/stream?since=%d", since), nil)
		req.Header.Set("Authorization", "Bearer tok1")
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		ctxc := context.Background()
		var cancel context.CancelFunc
		if cancelAfterOpen {
			ctxc, cancel = context.WithCancel(ctxc)
			defer cancel()
			req = req.WithContext(ctxc)
		}
		resp, err := f.srv.Client().Do(req)
		if err != nil {
			t.Fatalf("stream request: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			return resp.StatusCode, nil
		}
		var out map[string]interface{}
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return resp.StatusCode, out
	}
	evictedCode, body := getStream(0, false)
	if evictedCode != http.StatusConflict || body == nil {
		t.Fatalf("evicted cursor HTTP %d %+v, want 409 ResyncRequired", evictedCode, body)
	}
	if eo, ok := body["error"].(map[string]interface{}); !ok || eo["code"] != "ResyncRequired" {
		t.Fatalf("evicted cursor body = %+v", body)
	}
	retainedCode, _ := getStream(seq-1, true)
	if retainedCode != http.StatusOK {
		t.Fatalf("retained cursor status = %d, want 200", retainedCode)
	}
	m := f.a.ControlMetrics()
	recordMeasurement(t, Measurement{
		Name:         "bounded-memory-and-replay",
		StreamEvents: m.StreamEvents,
		Messages:     m.MessagesPerVirtualHr,
		Bounds: map[string]interface{}{
			"max_pending_timers":     16,
			"pending_timers":         f.a.ControlStatus().PendingTimers,
			"max_trace_events":       24,
			"trace_retained":         len(trace),
			"max_stream_replay":      12,
			"stream_sequence":        seq,
			"evicted_cursor_status":  evictedCode,
			"retained_cursor_status": retainedCode,
			"idempotency_retention":  4,
			"idempotency_evicted":    "IdempotencyExpired",
		},
	})
	// Keep compiler honest about Body container use below (stress limit test).
	_ = body
}

func codeCheck(code int) int { return code }

func TestStressLimitFailures(t *testing.T) {
	// Cascade limit abort.
	f := newStressFixture(t, func(c *authority.Config) {
		c.Limits.MaxSameInstantCascades = 2
		c.Limits.AckTimeoutMs = 500
	})
	c := f.client()
	ctx := context.Background()
	if err := c.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
		TimerID: "z", OwnerID: "owner", DueTime: protoTS(1),
	}); err != nil {
		t.Fatal(err)
	}
	var n atomic.Int64
	var cc *virtualtime.Client = c
	run := f.startRun(t, c, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
		n.Add(1)
		tid := fmt.Sprintf("c-%d", n.Load())
		if _, err := cc.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
			TimerID: tid, OwnerID: "owner", DueTime: w.SlotTime,
		}); err != nil {
			return virtualtime.WakeResult{Result: virtualtime.AckIncomplete}, err
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK, CascadedTimerIDs: []string{tid}}, nil
	})
	res, aerr := f.advanceHours(1)
	run.stop()
	if aerr == nil || aerr.Code != "CascadeLimitExceeded" || !res.Incomplete || n.Load() != 3 {
		t.Fatalf("cascade limit result err=%v incomplete=%v wakes=%d", aerr, res.Incomplete, n.Load())
	}

	// Catch-up limit abort (committed stops at last complete slot).
	f2 := newStressFixture(t, func(c *authority.Config) {
		c.Limits.MaxCatchUpEvents = 2
		c.Limits.AckTimeoutMs = 500
	})
	c2 := f2.client()
	if err := c2.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		if _, err := c2.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
			TimerID: fmt.Sprintf("t%d", i), OwnerID: "owner", DueTime: protoTS(i),
		}); err != nil {
			t.Fatal(err)
		}
	}
	run2 := f2.startRun(t, c2, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	})
	res2, aerr2 := f2.advanceHours(3)
	run2.stop()
	if aerr2 == nil || aerr2.Code != "CatchUpLimitExceeded" || res2.CommittedTime != "2026-12-21T02:00:00.000000000Z" {
		t.Fatalf("catchup limit err=%v committed=%s", aerr2, res2.CommittedTime)
	}

	// Slot backlog limit abort.
	f3 := newStressFixture(t, func(c *authority.Config) {
		c.Limits.MaxSlotWakes = 1
		c.Limits.AckTimeoutMs = 500
	})
	c3 := f3.client()
	if err := c3.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	for _, tid := range []string{"x", "y"} {
		if _, err := c3.RegisterTimer(ctx, virtualtime.TimerRegisterRequest{
			TimerID: tid, OwnerID: "owner", DueTime: protoTS(1),
		}); err != nil {
			t.Fatal(err)
		}
	}
	run3 := f3.startRun(t, c3, func(ctx context.Context, w virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	})
	res3, aerr3 := f3.advanceHours(1)
	run3.stop()
	if aerr3 == nil || aerr3.Code != "BacklogLimitExceeded" || res3.CommittedTime != "2026-12-21T00:00:00.000000000Z" {
		t.Fatalf("backlog limit err=%v committed=%s", aerr3, res3.CommittedTime)
	}
	recordMeasurement(t, Measurement{
		Name: "limit-failures",
		Bounds: map[string]interface{}{
			"cascade":  "CascadeLimitExceeded",
			"catch_up": "CatchUpLimitExceeded",
			"backlog":  "BacklogLimitExceeded",
		},
	})
}
