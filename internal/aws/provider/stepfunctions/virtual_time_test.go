package stepfunctions_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	sfnprovider "jaiscloud/internal/aws/provider/stepfunctions"
	sfnengine "jaiscloud/internal/aws/provider/stepfunctions/engine"
	sfnstore "jaiscloud/internal/aws/store/stepfunctions"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

type providerTimerFaults struct {
	mu         sync.Mutex
	failReg    int
	failCancel int
}

func (f *providerTimerFaults) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		isReg := r.Method == http.MethodPost && r.URL.Path == "/v1/timers"
		isCancel := r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/v1/timers/") && strings.HasSuffix(r.URL.Path, "/cancel")
		if isReg || isCancel {
			f.mu.Lock()
			fail := false
			if isReg && f.failReg > 0 {
				f.failReg--
				fail = true
			}
			if isCancel && f.failCancel > 0 {
				f.failCancel--
				fail = true
			}
			f.mu.Unlock()
			if fail {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusConflict)
				_, _ = io.WriteString(w, `{"error":{"code":"TimerConflict","message":"injected","retryable":false}}`)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func newProviderVT(t *testing.T) (*authority.Authority, *virtualtime.Client, *providerTimerFaults, *sfnprovider.Provider, map[string]provider.HandlerFunc, string) {
	t.Helper()
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(clock.UninstallVirtualClockForTesting)
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	a := authority.New(authority.Config{
		WorldID: "world-a", Epoch: "E1", StartTime: base,
		Bindings: map[string]authority.Binding{"tok": {WorldID: "world-a", ParticipantID: "p1"}},
		Limits:   authority.Limits{AckTimeoutMs: 1000},
	})
	faults := &providerTimerFaults{}
	srv := httptest.NewServer(faults.wrap(authority.NewServer(a).Handler()))
	t.Cleanup(srv.Close)
	c, err := virtualtime.NewClient(virtualtime.Config{
		SourceURL: srv.URL, WorldID: "world-a", ParticipantID: "p1",
		Token: "tok", AllowInsecureLoopback: true,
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
	store := sfnstore.NewMemoryStepFunctionsStore()
	eng := sfnengine.New(store, nil)
	p := sfnprovider.New(store, sfnprovider.WithEngine(eng))
	p.SetEffectBoundary(c.Boundary())
	if err := p.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatalf("SetVirtualTimerContext: %v", err)
	}
	routes := p.Routes()
	created := callSFN(t, routes, "CreateStateMachine", map[string]any{
		"name":       "vsm",
		"definition": `{"StartAt":"W","States":{"W":{"Type":"Wait","Seconds":10,"End":true}}}`,
		"roleArn":    testRole,
	})
	return a, c, faults, p, routes, created["stateMachineArn"].(string)
}

func TestProviderVirtualStartAndWake(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	a, c, _, p, routes, smARN := newProviderVT(t)
	started := callSFN(t, routes, "StartExecution", map[string]any{"stateMachineArn": smARN, "name": "run1", "input": "{}"})
	execARN := started["executionArn"].(string)
	if len(c.PendingTimers()) != 1 {
		t.Fatalf("pending timers = %+v", c.PendingTimers())
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, p.HandleVirtualWake) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("virtual client Run did not stop")
		}
	})
	res, aerr := a.ControlAdvance(base.Add(10 * time.Second))
	if aerr != nil || res.Incomplete {
		t.Fatalf("advance err=%v res=%+v", aerr, res)
	}
	resp := callSFN(t, routes, "DescribeExecution", map[string]any{"executionArn": execARN})
	if resp["status"] != "SUCCEEDED" {
		t.Fatalf("execution status = %v, want SUCCEEDED", resp["status"])
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending after completion = %d", got)
	}
}

func TestProviderVirtualStartRollbackAndStopRollback(t *testing.T) {
	_, c, faults, _, routes, smARN := newProviderVT(t)
	faults.mu.Lock()
	faults.failReg = 1
	faults.mu.Unlock()
	if _, err := routes["StepFunctions.StartExecution"](context.Background(), sfnNR(map[string]any{"stateMachineArn": smARN, "name": "rb", "input": "{}"})); err == nil {
		t.Fatal("StartExecution succeeded despite timer registration failure")
	}
	if len(c.PendingTimers()) != 0 {
		t.Fatalf("pending timers after failed start = %d", len(c.PendingTimers()))
	}
	if _, err := routes["StepFunctions.DescribeExecution"](context.Background(), sfnNR(map[string]any{"executionArn": "arn:aws:states:us-east-1:000000000000:execution:vsm/rb"})); err == nil {
		t.Fatal("failed StartExecution left execution behind")
	}

	started := callSFN(t, routes, "StartExecution", map[string]any{"stateMachineArn": smARN, "name": "run1", "input": "{}"})
	execARN := started["executionArn"].(string)
	faults.mu.Lock()
	faults.failCancel = 2
	faults.mu.Unlock()
	if _, err := routes["StepFunctions.StopExecution"](context.Background(), sfnNR(map[string]any{"executionArn": execARN, "error": "Manual", "cause": "stop"})); err == nil {
		t.Fatal("StopExecution succeeded despite timer cancel failure")
	}
	resp := callSFN(t, routes, "DescribeExecution", map[string]any{"executionArn": execARN})
	if resp["status"] != "RUNNING" {
		t.Fatalf("status after failed stop = %v, want RUNNING", resp["status"])
	}
	if len(c.PendingTimers()) != 1 {
		t.Fatalf("pending after failed stop = %d, want 1", len(c.PendingTimers()))
	}
	callSFN(t, routes, "StopExecution", map[string]any{"executionArn": execARN, "error": "Manual", "cause": "stop"})
	resp = callSFN(t, routes, "DescribeExecution", map[string]any{"executionArn": execARN})
	if resp["status"] != "ABORTED" {
		t.Fatalf("status after stop = %v, want ABORTED", resp["status"])
	}
	if len(c.PendingTimers()) != 0 {
		t.Fatalf("pending after stop = %d", len(c.PendingTimers()))
	}
}

func TestProviderGuardRejectsUntrackedCreateAndPoisons(t *testing.T) {
	store := sfnstore.NewMemoryStepFunctionsStore()
	p := sfnprovider.New(store)
	b := virtualtime.NewEffectBoundary()
	tr := virtualtime.NewVirtualTaskTracker("S-provider", time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC))
	t.Cleanup(func() { b.ClearSlot(tr); tr.Close() })
	p.SetEffectBoundary(b)
	b.BindSlot(tr)

	if _, err := p.CreateStateMachine(context.Background(), sfnNR(map[string]any{
		"name": "blocked", "definition": testDef, "roleArn": testRole,
	})); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked CreateStateMachine err = %v, want VirtualTimeIncomplete", err)
	}
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("tracker = %+v, want poisoned/non-quiescent", tr.Snapshot())
	}
	if got := len(store.ListStateMachines("")); got != 0 {
		t.Fatalf("untracked CreateStateMachine mutated store: %d machines", got)
	}
}
