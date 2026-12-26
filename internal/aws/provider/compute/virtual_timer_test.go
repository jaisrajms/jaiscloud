package compute

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

const (
	ec2TestAccount = "000000000000"
	ec2TestRegion  = "us-east-1"
)

var ec2TestBase = time.Date(2026, 12, 21, 0, 59, 30, 0, time.UTC)

type ec2TimerFaults struct {
	mu            sync.Mutex
	failRegisters int
	failCancels   int
	registerCalls int
	cancelCalls   int
}

func (f *ec2TimerFaults) failNextRegisters(n int) {
	f.mu.Lock()
	f.failRegisters += n
	f.mu.Unlock()
}

func (f *ec2TimerFaults) failNextCancels(n int) {
	f.mu.Lock()
	f.failCancels += n
	f.mu.Unlock()
}

func (f *ec2TimerFaults) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		isReg := r.Method == http.MethodPost && r.URL.Path == "/v1/timers"
		isCancel := r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/v1/timers/") && strings.HasSuffix(r.URL.Path, "/cancel")
		if isReg || isCancel {
			f.mu.Lock()
			fail := false
			if isReg {
				f.registerCalls++
				if f.failRegisters > 0 {
					f.failRegisters--
					fail = true
				}
			} else {
				f.cancelCalls++
				if f.failCancels > 0 {
					f.failCancels--
					fail = true
				}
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

func newVirtualEC2Client(t *testing.T) (*authority.Authority, *virtualtime.Client, *ec2TimerFaults) {
	t.Helper()
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(clock.UninstallVirtualClockForTesting)
	a := authority.New(authority.Config{
		WorldID:   "world-ec2",
		Epoch:     "E1",
		StartTime: ec2TestBase,
		Bindings:  map[string]authority.Binding{"tok": {WorldID: "world-ec2", ParticipantID: "p1"}},
		Limits:    authority.Limits{AckTimeoutMs: 1000},
	})
	faults := &ec2TimerFaults{}
	srv := httptest.NewServer(faults.wrap(authority.NewServer(a).Handler()))
	t.Cleanup(srv.Close)
	c, err := virtualtime.NewClient(virtualtime.Config{
		SourceURL:             srv.URL,
		WorldID:               "world-ec2",
		ParticipantID:         "p1",
		Token:                 "tok",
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

func startVirtualEC2Run(t *testing.T, c *virtualtime.Client, h virtualtime.WakeHandler) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, h) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("client Run did not stop")
		}
	})
}

type recordingEC2Store struct {
	store.ResourceStore
	mu         sync.Mutex
	runningIDs []string
}

func (s *recordingEC2Store) Upsert(ctx context.Context, account, region string, entry store.ResourceEntry) error {
	if entry.Type == rtInstance {
		var inst ec2Instance
		if json.Unmarshal(entry.Data, &inst) == nil && inst.State == "running" {
			s.mu.Lock()
			s.runningIDs = append(s.runningIDs, inst.InstanceId)
			s.mu.Unlock()
		}
	}
	return s.ResourceStore.Upsert(ctx, account, region, entry)
}

func (s *recordingEC2Store) runningSnapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.runningIDs...)
}

func ec2NR(action string, params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "ec2",
		AccountID: ec2TestAccount,
		Region:    ec2TestRegion,
		Params:    params,
	}
}

func runEC2Instance(t *testing.T, p *ComputeProvider) string {
	t.Helper()
	resp, err := p.RunInstances(context.Background(), ec2NR("RunInstances", map[string]any{
		"ImageId": "ami-123", "MinCount": "1", "MaxCount": "1",
	}))
	if err != nil {
		t.Fatalf("RunInstances: %v", err)
	}
	instances := resp.Data["Instances"].([]map[string]any)
	if len(instances) != 1 {
		t.Fatalf("RunInstances instances = %d, want 1", len(instances))
	}
	return instances[0]["InstanceId"].(string)
}

func loadEC2Instance(t *testing.T, p *ComputeProvider, id string) ec2Instance {
	t.Helper()
	inst, err := p.loadInstance(context.Background(), ec2TestAccount, ec2TestRegion, id)
	if err != nil {
		t.Fatalf("loadInstance(%s): %v", id, err)
	}
	return inst
}

func seedEC2Instance(t *testing.T, resources store.ResourceStore, inst ec2Instance) {
	t.Helper()
	if err := resources.Upsert(context.Background(), ec2TestAccount, ec2TestRegion, store.ResourceEntry{
		Type: rtInstance, ID: inst.InstanceId, Data: mustJSON(inst),
	}); err != nil {
		t.Fatalf("seed instance %s: %v", inst.InstanceId, err)
	}
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}

func TestVirtualEC2TransitionsCatchUpSlotTime(t *testing.T) {
	a, c, _ := newVirtualEC2Client(t)
	p := New(store.NewMemoryResourceStore(), ec2TestAccount, ec2TestRegion)
	p.SetEffectBoundary(c.Boundary())
	p.SetVirtualTimer(c)
	id := runEC2Instance(t, p)
	inst := loadEC2Instance(t, p, id)
	if inst.State != "pending" {
		t.Fatalf("state after run = %s, want pending", inst.State)
	}
	if !inst.LaunchTime.Equal(ec2TestBase) {
		t.Fatalf("LaunchTime = %v, want slot base %v", inst.LaunchTime, ec2TestBase)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 {
		t.Fatalf("pending timers = %d, want 1", len(pending))
	}
	if pending[0].OwnerID != "aws-ec2" {
		t.Fatalf("owner = %q, want aws-ec2", pending[0].OwnerID)
	}
	wantDue := ec2TestBase.Add(instanceTransitionDelay)
	if !pending[0].DueTime.Time.Equal(wantDue) {
		t.Fatalf("due = %v, want %v", pending[0].DueTime.Time, wantDue)
	}
	startVirtualEC2Run(t, c, p.HandleVirtualWake)
	if res, err := a.ControlAdvance(wantDue); err != nil || res.Incomplete {
		t.Fatalf("advance res=%+v err=%v", res, err)
	}
	inst = loadEC2Instance(t, p, id)
	if inst.State != "running" {
		t.Fatalf("state after advance = %s, want running", inst.State)
	}
	if !inst.LaunchTime.Equal(ec2TestBase) {
		t.Fatalf("LaunchTime changed to %v, want base", inst.LaunchTime)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending timers after running = %d, want 0", got)
	}

	// Stop at the committed slot base+2s → stopping, transition due base+4s.
	slotStop := wantDue
	if _, err := p.StopInstances(context.Background(), ec2NR("StopInstances", map[string]any{"InstanceId.1": id})); err != nil {
		t.Fatalf("StopInstances: %v", err)
	}
	if got := loadEC2Instance(t, p, id).State; got != "stopping" {
		t.Fatalf("state after stop = %s, want stopping", got)
	}
	pending = c.PendingTimers()
	if len(pending) != 1 || !pending[0].DueTime.Time.Equal(slotStop.Add(instanceTransitionDelay)) {
		t.Fatalf("stop pending = %+v, want due %v", pending, slotStop.Add(instanceTransitionDelay))
	}
	if res, err := a.ControlAdvance(slotStop.Add(instanceTransitionDelay)); err != nil || res.Incomplete {
		t.Fatalf("stop advance res=%+v err=%v", res, err)
	}
	if got := loadEC2Instance(t, p, id).State; got != "stopped" {
		t.Fatalf("state after stop transition = %s, want stopped", got)
	}

	// Terminate at base+4s → shutting-down, transition due base+6s.
	slotTerm := slotStop.Add(instanceTransitionDelay)
	if _, err := p.TerminateInstances(context.Background(), ec2NR("TerminateInstances", map[string]any{"InstanceId.1": id})); err != nil {
		t.Fatalf("TerminateInstances: %v", err)
	}
	if got := loadEC2Instance(t, p, id).State; got != "shutting-down" {
		t.Fatalf("state after terminate = %s, want shutting-down", got)
	}
	if res, err := a.ControlAdvance(slotTerm.Add(instanceTransitionDelay)); err != nil || res.Incomplete {
		t.Fatalf("terminate advance res=%+v err=%v", res, err)
	}
	if got := loadEC2Instance(t, p, id).State; got != "terminated" {
		t.Fatalf("state after terminate transition = %s, want terminated", got)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending timers after terminated = %d, want 0", got)
	}
	if c.Boundary().Poisoned() || !c.Boundary().Quiescent() {
		t.Fatalf("boundary poisoned=%v quiescent=%v", c.Boundary().Poisoned(), c.Boundary().Quiescent())
	}
}

func TestVirtualEC2OrderedByTimerIDAndDuplicateWake(t *testing.T) {
	a, c, _ := newVirtualEC2Client(t)
	rs := &recordingEC2Store{ResourceStore: store.NewMemoryResourceStore()}
	p := New(rs, ec2TestAccount, ec2TestRegion)
	p.SetEffectBoundary(c.Boundary())
	due := ec2TestBase.Add(instanceTransitionDelay)
	// Seed in reverse order; deterministic timer-id order should be i-a then i-b.
	seedEC2Instance(t, rs, ec2Instance{InstanceId: "i-b", State: "pending", LaunchTime: ec2TestBase, TransitionDue: due})
	seedEC2Instance(t, rs, ec2Instance{InstanceId: "i-a", State: "pending", LaunchTime: ec2TestBase, TransitionDue: due})
	if err := p.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatalf("SetVirtualTimerContext: %v", err)
	}
	if got := len(c.PendingTimers()); got != 2 {
		t.Fatalf("pending timers = %d, want 2", got)
	}
	if err := a.ControlInject(authority.Injection{DuplicateWakeNext: true}); err != nil {
		t.Fatalf("inject: %v", err)
	}
	startVirtualEC2Run(t, c, p.HandleVirtualWake)
	if res, err := a.ControlAdvance(due); err != nil || res.Incomplete {
		t.Fatalf("advance res=%+v err=%v", res, err)
	}
	if got := loadEC2Instance(t, p, "i-a").State; got != "running" {
		t.Fatalf("i-a state = %s, want running", got)
	}
	if got := loadEC2Instance(t, p, "i-b").State; got != "running" {
		t.Fatalf("i-b state = %s, want running", got)
	}
	running := rs.runningSnapshot()
	if len(running) != 2 || running[0] != "i-a" || running[1] != "i-b" {
		t.Fatalf("transition order = %v, want [i-a i-b] (duplicate wake must not repeat)", running)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending after transitions = %d, want 0", got)
	}
	if c.Boundary().Poisoned() || !c.Boundary().Quiescent() {
		t.Fatalf("boundary poisoned=%v quiescent=%v", c.Boundary().Poisoned(), c.Boundary().Quiescent())
	}
}

func TestVirtualEC2ReconcilePendingTransitions(t *testing.T) {
	a, c, _ := newVirtualEC2Client(t)
	resources := store.NewMemoryResourceStore()
	p := New(resources, ec2TestAccount, ec2TestRegion)
	now := ec2TestBase
	seedEC2Instance(t, resources, ec2Instance{InstanceId: "i-pending", State: "pending", LaunchTime: now})
	seedEC2Instance(t, resources, ec2Instance{InstanceId: "i-stopping", State: "stopping", TransitionDue: now.Add(instanceTransitionDelay)})
	seedEC2Instance(t, resources, ec2Instance{InstanceId: "i-shutting", State: "shutting-down", TransitionDue: now.Add(instanceTransitionDelay)})
	seedEC2Instance(t, resources, ec2Instance{InstanceId: "i-running", State: "running", LaunchTime: now})
	p.SetEffectBoundary(c.Boundary())
	if err := p.SetVirtualTimerContext(context.Background(), c); err != nil {
		t.Fatalf("SetVirtualTimerContext: %v", err)
	}
	pending := c.PendingTimers()
	if len(pending) != 3 {
		t.Fatalf("reconciled pending timers = %d, want 3: %+v", len(pending), pending)
	}
	for _, tm := range pending {
		if tm.OwnerID != "aws-ec2" {
			t.Fatalf("timer owner = %q, want aws-ec2", tm.OwnerID)
		}
		if !tm.DueTime.Time.Equal(now.Add(instanceTransitionDelay)) {
			t.Fatalf("timer due = %v, want %v", tm.DueTime.Time, now.Add(instanceTransitionDelay))
		}
	}
	startVirtualEC2Run(t, c, p.HandleVirtualWake)
	if res, err := a.ControlAdvance(now.Add(instanceTransitionDelay)); err != nil || res.Incomplete {
		t.Fatalf("advance res=%+v err=%v", res, err)
	}
	if got := loadEC2Instance(t, p, "i-pending").State; got != "running" {
		t.Fatalf("pending → %s, want running", got)
	}
	if got := loadEC2Instance(t, p, "i-stopping").State; got != "stopped" {
		t.Fatalf("stopping → %s, want stopped", got)
	}
	if got := loadEC2Instance(t, p, "i-shutting").State; got != "terminated" {
		t.Fatalf("shutting-down → %s, want terminated", got)
	}
	if got := loadEC2Instance(t, p, "i-running").State; got != "running" {
		t.Fatalf("running changed to %s", got)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending after reconcile advance = %d, want 0", got)
	}
}

func TestVirtualEC2CRUDTimerRollback(t *testing.T) {
	a, c, faults := newVirtualEC2Client(t)
	p := New(store.NewMemoryResourceStore(), ec2TestAccount, ec2TestRegion)
	p.SetEffectBoundary(c.Boundary())
	p.SetVirtualTimer(c)

	// RunInstances timer registration failure removes created instance and timer.
	faults.failNextRegisters(1)
	if _, err := p.RunInstances(context.Background(), ec2NR("RunInstances", map[string]any{
		"ImageId": "ami-123", "MinCount": "1", "MaxCount": "1",
	})); err == nil {
		t.Fatal("RunInstances succeeded despite timer registration failure")
	}
	entries, _ := p.resources.List(context.Background(), ec2TestAccount, ec2TestRegion, rtInstance, "")
	if len(entries) != 0 {
		t.Fatalf("instances after failed RunInstances = %d, want 0", len(entries))
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending after failed RunInstances = %d, want 0", got)
	}

	id := runEC2Instance(t, p)
	if got := len(c.PendingTimers()); got != 1 {
		t.Fatalf("pending after run = %d, want 1", got)
	}
	// Terminate while pending: old timer is canceled, new registration fails;
	// rollback restores state and the original pending→running timer.
	faults.failNextRegisters(1)
	if _, err := p.TerminateInstances(context.Background(), ec2NR("TerminateInstances", map[string]any{"InstanceId.1": id})); err == nil {
		t.Fatal("TerminateInstances succeeded despite new timer registration failure")
	}
	if got := loadEC2Instance(t, p, id).State; got != "pending" {
		t.Fatalf("state after failed terminate = %s, want pending", got)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || !strings.Contains(pending[0].TimerID, "/running/") {
		t.Fatalf("pending after failed terminate = %+v, want restored running timer", pending)
	}
	if got := a.ControlStatus().PendingTimers; got != 1 {
		t.Fatalf("authority pending after failed terminate = %d, want 1", got)
	}

	// Advance to running, then Stop timer failure rolls back state.
	due := pending[0].DueTime.Time
	startVirtualEC2Run(t, c, p.HandleVirtualWake)
	if res, err := a.ControlAdvance(due); err != nil || res.Incomplete {
		t.Fatalf("advance res=%+v err=%v", res, err)
	}
	faults.failNextRegisters(1)
	if _, err := p.StopInstances(context.Background(), ec2NR("StopInstances", map[string]any{"InstanceId.1": id})); err == nil {
		t.Fatal("StopInstances succeeded despite timer registration failure")
	}
	if got := loadEC2Instance(t, p, id).State; got != "running" {
		t.Fatalf("state after failed stop = %s, want running", got)
	}

	if _, err := p.StopInstances(context.Background(), ec2NR("StopInstances", map[string]any{"InstanceId.1": id})); err != nil {
		t.Fatalf("StopInstances: %v", err)
	}
	if got := loadEC2Instance(t, p, id).State; got != "stopping" {
		t.Fatalf("state after stop = %s, want stopping", got)
	}
	pending = c.PendingTimers()
	if len(pending) != 1 {
		t.Fatalf("pending after stop = %d, want 1", len(pending))
	}
	// Cancel failure during replace keeps state and old timer intact.
	faults.failNextCancels(2)
	if _, err := p.TerminateInstances(context.Background(), ec2NR("TerminateInstances", map[string]any{"InstanceId.1": id})); err == nil {
		t.Fatal("TerminateInstances succeeded despite cancel failure")
	}
	if got := loadEC2Instance(t, p, id).State; got != "stopping" {
		t.Fatalf("state after failed cancel = %s, want stopping", got)
	}
	pending = c.PendingTimers()
	if len(pending) != 1 || !strings.Contains(pending[0].TimerID, "/stopped/") {
		t.Fatalf("pending after failed cancel = %+v, want old stopped timer", pending)
	}
	// Retry terminate replaces timer and completes at the slot time.
	if _, err := p.TerminateInstances(context.Background(), ec2NR("TerminateInstances", map[string]any{"InstanceId.1": id})); err != nil {
		t.Fatalf("terminate retry: %v", err)
	}
	if got := loadEC2Instance(t, p, id).State; got != "shutting-down" {
		t.Fatalf("state after terminate retry = %s, want shutting-down", got)
	}
	stopDue := due.Add(instanceTransitionDelay)
	if res, err := a.ControlAdvance(stopDue); err != nil || res.Incomplete {
		t.Fatalf("advance after retry res=%+v err=%v", res, err)
	}
	if got := loadEC2Instance(t, p, id).State; got != "terminated" {
		t.Fatalf("state after advance = %s, want terminated", got)
	}
	if got := len(c.PendingTimers()); got != 0 {
		t.Fatalf("pending after terminated = %d, want 0", got)
	}
}

func TestEC2DefaultModeWallTransitionsUnchanged(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: ec2TestBase})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	p := New(store.NewMemoryResourceStore(), ec2TestAccount, ec2TestRegion)
	id := runEC2Instance(t, p)
	waitForEC2State := func(want string) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for {
			if got := loadEC2Instance(t, p, id).State; got == want {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("instance %s state = %s, want %s", id, loadEC2Instance(t, p, id).State, want)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	if got := loadEC2Instance(t, p, id).State; got != "pending" {
		t.Fatalf("initial state = %s, want pending", got)
	}
	waitForEC2State("running")
	if _, err := p.StopInstances(context.Background(), ec2NR("StopInstances", map[string]any{"InstanceId.1": id})); err != nil {
		t.Fatalf("StopInstances: %v", err)
	}
	if got := loadEC2Instance(t, p, id).State; got != "stopping" {
		t.Fatalf("state after stop = %s, want stopping", got)
	}
	waitForEC2State("stopped")
	if _, err := p.TerminateInstances(context.Background(), ec2NR("TerminateInstances", map[string]any{"InstanceId.1": id})); err != nil {
		t.Fatalf("TerminateInstances: %v", err)
	}
	if got := loadEC2Instance(t, p, id).State; got != "shutting-down" {
		t.Fatalf("state after terminate = %s, want shutting-down", got)
	}
	waitForEC2State("terminated")
}

func TestEC2GuardRejectsUntrackedMutationAndPoisonsSlot(t *testing.T) {
	slotTime := ec2TestBase.Add(time.Minute)
	p := New(store.NewMemoryResourceStore(), ec2TestAccount, ec2TestRegion)
	tr := virtualtime.NewVirtualTaskTracker("S1", slotTime)
	b := virtualtime.NewEffectBoundary()
	t.Cleanup(func() {
		b.ClearSlot(tr)
		tr.Close()
	})
	p.SetEffectBoundary(b)
	b.BindSlot(tr)
	if _, err := p.RunInstances(context.Background(), ec2NR("RunInstances", map[string]any{
		"ImageId": "ami-123", "MinCount": "1", "MaxCount": "1",
	})); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked RunInstances err = %v, want VirtualTimeIncomplete", err)
	}
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("tracker = %+v, want poisoned/non-quiescent", tr.Snapshot())
	}
	entries, _ := p.resources.List(context.Background(), ec2TestAccount, ec2TestRegion, rtInstance, "")
	if len(entries) != 0 {
		t.Fatalf("untracked RunInstances created %d instances", len(entries))
	}

	tr2 := virtualtime.NewVirtualTaskTracker("S2", slotTime)
	b2 := virtualtime.NewEffectBoundary()
	t.Cleanup(func() {
		b2.ClearSlot(tr2)
		tr2.Close()
	})
	p2 := New(store.NewMemoryResourceStore(), ec2TestAccount, ec2TestRegion)
	p2.SetEffectBoundary(b2)
	runEC2Instance(t, p2)

	tr3 := virtualtime.NewVirtualTaskTracker("S3", slotTime)
	b3 := virtualtime.NewEffectBoundary()
	t.Cleanup(func() {
		b3.ClearSlot(tr3)
		tr3.Close()
	})
	p3 := New(store.NewMemoryResourceStore(), ec2TestAccount, ec2TestRegion)
	p3.SetEffectBoundary(b3)
	b3.BindSlot(tr3)
	err := tr3.Track(context.Background(), "handler", func(tctx context.Context) error {
		_, err := p3.RunInstances(tctx, ec2NR("RunInstances", map[string]any{
			"ImageId": "ami-123", "MinCount": "1", "MaxCount": "1",
		}))
		return err
	})
	if err != nil {
		t.Fatalf("tracked RunInstances: %v", err)
	}
	if tr3.Poisoned() {
		t.Fatalf("tracked RunInstances poisoned tracker: %+v", tr3.Snapshot())
	}
}

func TestVirtualEC2UntrackedWakePoisonsNoTransition(t *testing.T) {
	_, c, _ := newVirtualEC2Client(t)
	p := New(store.NewMemoryResourceStore(), ec2TestAccount, ec2TestRegion)
	p.SetEffectBoundary(c.Boundary())
	p.SetVirtualTimer(c)
	id := runEC2Instance(t, p)
	pending := c.PendingTimers()
	if len(pending) != 1 {
		t.Fatalf("pending timers = %d, want 1", len(pending))
	}
	due := pending[0].DueTime.Time
	tr := virtualtime.NewVirtualTaskTracker("S-untracked", due)
	b := virtualtime.NewEffectBoundary()
	t.Cleanup(func() {
		b.ClearSlot(tr)
		tr.Close()
	})
	p.SetEffectBoundary(b)
	b.BindSlot(tr)
	res, err := p.HandleVirtualWake(context.Background(), virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S-untracked", TimerID: pending[0].TimerID, LeaseToken: pending[0].LeaseToken,
		DueTime: virtualtime.NewTimestamp(due), SlotTime: virtualtime.NewTimestamp(due),
	})
	if err != nil {
		t.Fatalf("HandleVirtualWake: %v", err)
	}
	if res.Result != virtualtime.AckIncomplete {
		t.Fatalf("untracked wake = %+v, want incomplete", res)
	}
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("tracker = %+v, want poisoned/non-quiescent", tr.Snapshot())
	}
	if got := loadEC2Instance(t, p, id).State; got != "pending" {
		t.Fatalf("untracked wake mutated instance to %s", got)
	}
	b.ClearSlot(tr)
	tr.Close()
	p.SetEffectBoundary(nil)
}

func TestVirtualEC2ResetVirtualStateClearsAndSurfacesCancelFailure(t *testing.T) {
	_, c, faults := newVirtualEC2Client(t)
	p := New(store.NewMemoryResourceStore(), ec2TestAccount, ec2TestRegion)
	p.SetEffectBoundary(c.Boundary())
	p.SetVirtualTimer(c)
	id := runEC2Instance(t, p)
	old := c.PendingTimers()
	if len(old) != 1 {
		t.Fatalf("pending before reset = %d, want 1", len(old))
	}
	faults.failNextCancels(2)
	if err := p.ResetVirtualState(context.Background()); err == nil {
		t.Fatal("ResetVirtualState succeeded despite cancel failure")
	}
	if len(c.PendingTimers()) != 1 {
		t.Fatalf("pending after failed reset = %d, want 1", len(c.PendingTimers()))
	}
	if err := p.ResetVirtualState(context.Background()); err != nil {
		t.Fatalf("ResetVirtualState retry: %v", err)
	}
	if len(c.PendingTimers()) != 0 {
		t.Fatalf("pending after reset = %d, want 0", len(c.PendingTimers()))
	}
	if err := p.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("reconcile after reset: %v", err)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 {
		t.Fatalf("pending after reconcile = %d, want 1", len(pending))
	}
	if pending[0].IdempotencyKey == old[0].IdempotencyKey {
		t.Fatalf("post-reset ec2 timer reused canceled idempotency key %q", pending[0].IdempotencyKey)
	}
	if got := loadEC2Instance(t, p, id).State; got != "pending" {
		t.Fatalf("instance state = %s, want pending after virtual reset", got)
	}
}
