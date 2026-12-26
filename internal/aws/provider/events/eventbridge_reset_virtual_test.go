package events

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/aws/provider/events/scheduler"
	"jaiscloud/internal/clock"
	ev "jaiscloud/internal/events"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

const ebResetFaultBody = `{"error":{"code":"TimerConflict","message":"injected cancel failure","retryable":false}}`

type ebResetFaults struct {
	mu          sync.Mutex
	failCancels int
}

func (f *ebResetFaults) failNextCancels(n int) {
	f.mu.Lock()
	f.failCancels += n
	f.mu.Unlock()
}

func (f *ebResetFaults) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		isCancel := r.Method == http.MethodPost &&
			strings.HasPrefix(r.URL.Path, "/v1/timers/") && strings.HasSuffix(r.URL.Path, "/cancel")
		if isCancel {
			f.mu.Lock()
			fail := f.failCancels > 0
			if fail {
				f.failCancels--
			}
			f.mu.Unlock()
			if fail {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusConflict)
				_, _ = io.WriteString(w, ebResetFaultBody)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func newEventBridgeResetVirtualClient(t *testing.T) (*authority.Authority, *virtualtime.Client, *ebResetFaults) {
	t.Helper()
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(clock.UninstallVirtualClockForTesting)

	start := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	a := authority.New(authority.Config{
		WorldID:   "world-a",
		Epoch:     "E1",
		StartTime: start,
		Bindings: map[string]authority.Binding{
			"test-token": {WorldID: "world-a", ParticipantID: "p1"},
		},
		Limits: authority.Limits{AckTimeoutMs: 5000},
	})
	faults := &ebResetFaults{}
	srv := httptest.NewServer(faults.wrap(authority.NewServer(a).Handler()))
	t.Cleanup(srv.Close)

	c, err := virtualtime.NewClient(virtualtime.Config{
		SourceURL:             srv.URL,
		WorldID:               "world-a",
		ParticipantID:         "p1",
		Token:                 "test-token",
		AllowInsecureLoopback: true,
	}, virtualtime.WithHTTPClient(srv.Client()),
		virtualtime.WithSleep(func(context.Context, time.Duration) error { return nil }),
		virtualtime.WithRNG(func() float64 { return 0 }))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if _, err := c.Owner().InstallVirtualClock(); err != nil {
		t.Fatalf("InstallVirtualClock: %v", err)
	}
	t.Cleanup(c.Owner().UninstallVirtualClockForTesting)
	if err := c.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return a, c, faults
}

func seedEventBridgeDerivedState(t *testing.T, p *EventBridgeProvider) {
	t.Helper()
	if _, err := p.compiledPattern(`{"source":["aws.events"]}`); err != nil {
		t.Fatalf("compiledPattern: %v", err)
	}
	p.archiveMu.Lock()
	p.archiveEvents["orders"] = []map[string]any{{"id": "evt-1"}}
	p.archiveMu.Unlock()
}

func assertEventBridgeDerivedState(t *testing.T, p *EventBridgeProvider, want bool) {
	t.Helper()
	p.patternMu.Lock()
	patterns := len(p.patternCache)
	p.patternMu.Unlock()
	p.archiveMu.Lock()
	archives := len(p.archiveEvents)
	p.archiveMu.Unlock()
	if want && (patterns == 0 || archives == 0) {
		t.Fatalf("provider derived state was cleared: patterns=%d archives=%d, want present", patterns, archives)
	}
	if !want && (patterns != 0 || archives != 0) {
		t.Fatalf("provider derived state remains: patterns=%d archives=%d, want cleared", patterns, archives)
	}
}

func TestEventBridgeResetVirtualStateSurfacesSchedulerCancelFailure(t *testing.T) {
	a, c, faults := newEventBridgeResetVirtualClient(t)
	s := scheduler.New(nil)
	s.SetVirtualTimer(c)
	p := New(store.NewMemoryResourceStore(), nil, ev.NewEventBus())
	p.SetScheduler(s)

	ruleARN := "arn:aws:events:us-east-1:000000000000:rule/reset-rule"
	if err := s.Add(ruleARN, "rate(1 minute)", scheduler.HandlerCtx{
		Region: "us-east-1", AccountID: "000000000000",
	}, nil); err != nil {
		t.Fatalf("scheduler.Add: %v", err)
	}
	seedEventBridgeDerivedState(t, p)

	faults.failNextCancels(1)
	if err := p.ResetVirtualState(context.Background()); err == nil {
		t.Fatal("ResetVirtualState returned nil despite injected scheduler cancel failure")
	}
	if len(c.PendingTimers()) != 1 || a.ControlStatus().PendingTimers != 1 {
		t.Fatalf("timers after failed reset: pending=%d authority=%d, want 1/1",
			len(c.PendingTimers()), a.ControlStatus().PendingTimers)
	}
	assertEventBridgeDerivedState(t, p, true)

	if err := p.ResetVirtualState(context.Background()); err != nil {
		t.Fatalf("ResetVirtualState retry: %v", err)
	}
	if len(c.PendingTimers()) != 0 || a.ControlStatus().PendingTimers != 0 {
		t.Fatalf("timers after reset: pending=%d authority=%d, want 0/0",
			len(c.PendingTimers()), a.ControlStatus().PendingTimers)
	}
	assertEventBridgeDerivedState(t, p, false)
}

func TestEventBridgeLegacyResetDefaultBehaviorClearsState(t *testing.T) {
	p := New(store.NewMemoryResourceStore(), nil, ev.NewEventBus())
	s := scheduler.New(nil)
	p.SetScheduler(s)
	seedEventBridgeDerivedState(t, p)

	p.Reset(context.Background())
	assertEventBridgeDerivedState(t, p, false)
}

func TestEventBridgeLegacyResetVirtualCancelFailureKeepsState(t *testing.T) {
	_, c, faults := newEventBridgeResetVirtualClient(t)
	s := scheduler.New(nil)
	s.SetVirtualTimer(c)
	p := New(store.NewMemoryResourceStore(), nil, ev.NewEventBus())
	p.SetScheduler(s)

	ruleARN := "arn:aws:events:us-east-1:000000000000:rule/legacy-reset-rule"
	if err := s.Add(ruleARN, "rate(1 minute)", scheduler.HandlerCtx{
		Region: "us-east-1", AccountID: "000000000000",
	}, nil); err != nil {
		t.Fatalf("scheduler.Add: %v", err)
	}
	seedEventBridgeDerivedState(t, p)

	faults.failNextCancels(1)
	p.Reset(context.Background())
	if len(c.PendingTimers()) != 1 {
		t.Fatalf("pending timers after failed legacy Reset = %d, want 1", len(c.PendingTimers()))
	}
	assertEventBridgeDerivedState(t, p, true)

	p.Reset(context.Background())
	if len(c.PendingTimers()) != 0 {
		t.Fatalf("pending timers after legacy Reset retry = %d, want 0", len(c.PendingTimers()))
	}
	assertEventBridgeDerivedState(t, p, false)
}
