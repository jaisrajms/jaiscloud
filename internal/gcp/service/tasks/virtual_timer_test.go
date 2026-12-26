package tasks

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	tasksstore "jaiscloud/internal/gcp/store/tasks"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

type tasksVTClient struct {
	mu           sync.Mutex
	registers    []virtualtime.TimerRegisterRequest
	cancels      []string
	registerErr  error
	cancelErr    error
	registerHook func(virtualtime.TimerRegisterRequest) error
	cancelHook   func(string) error
	boundary     *virtualtime.EffectBoundary
	limits       virtualtime.Limits
}

func (f *tasksVTClient) RegisterTimer(_ context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.registerHook != nil {
		if err := f.registerHook(req); err != nil {
			return nil, err
		}
	}
	if f.registerErr != nil {
		return nil, f.registerErr
	}
	cp := req
	cp.Payload = append(json.RawMessage(nil), req.Payload...)
	f.registers = append(f.registers, cp)
	return &virtualtime.TimerRegisterResponse{
		ProtocolVersion: virtualtime.ProtocolVersion,
		WorldID:         "world-a",
		Epoch:           "E1",
		ParticipantID:   "p1",
		Incarnation:     "I1",
		Timer: virtualtime.Timer{
			TimerID:        req.TimerID,
			IdempotencyKey: req.IdempotencyKey,
			OwnerID:        req.OwnerID,
			DueTime:        req.DueTime,
			Kind:           req.Kind,
			Payload:        append(json.RawMessage(nil), req.Payload...),
			State:          "pending",
		},
		State:      "pending",
		LeaseToken: "lease-" + req.TimerID,
	}, nil
}

func (f *tasksVTClient) CancelTimer(_ context.Context, timerID string) (*virtualtime.TimerCancelResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cancelHook != nil {
		if err := f.cancelHook(timerID); err != nil {
			return nil, err
		}
	}
	if f.cancelErr != nil {
		return nil, f.cancelErr
	}
	f.cancels = append(f.cancels, timerID)
	return &virtualtime.TimerCancelResponse{
		ProtocolVersion: virtualtime.ProtocolVersion,
		WorldID:         "world-a",
		Epoch:           "E1",
		ParticipantID:   "p1",
		Incarnation:     "I1",
		TimerID:         timerID,
		State:           "canceled",
	}, nil
}

func (f *tasksVTClient) Boundary() *virtualtime.EffectBoundary {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.boundary
}

func (f *tasksVTClient) EffectiveLimits() virtualtime.Limits {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.limits
}

func (f *tasksVTClient) setLimits(l virtualtime.Limits) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.limits = l
}

func (f *tasksVTClient) setRegisterHook(fn func(virtualtime.TimerRegisterRequest) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.registerHook = fn
}

func (f *tasksVTClient) setCancelHook(fn func(string) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancelHook = fn
}

func (f *tasksVTClient) setBoundary(b *virtualtime.EffectBoundary) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.boundary = b
}

func (f *tasksVTClient) registersCopy() []virtualtime.TimerRegisterRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]virtualtime.TimerRegisterRequest, len(f.registers))
	copy(out, f.registers)
	return out
}

func (f *tasksVTClient) cancelsCopy() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.cancels))
	copy(out, f.cancels)
	return out
}

type tasksVTDispatcher struct {
	calls  int32
	status tasksstore.Status
	mu     sync.Mutex
	names  []string
}

func (d *tasksVTDispatcher) Deliver(_ context.Context, t tasksstore.Task) tasksstore.Status {
	atomic.AddInt32(&d.calls, 1)
	d.mu.Lock()
	d.names = append(d.names, t.Name)
	d.mu.Unlock()
	return d.status
}

func (d *tasksVTDispatcher) count() int32 { return atomic.LoadInt32(&d.calls) }

func (d *tasksVTDispatcher) delivered() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.names...)
}

func newTasksVTClientCore(t *testing.T) (*Service, *Engine, *tasksstore.MemoryStore, *tasksVTClient, *tasksVTDispatcher) {
	t.Helper()
	mem := tasksstore.NewMemoryStore()
	disp := &tasksVTDispatcher{}
	engine := NewEngine(mem, disp)
	fake := &tasksVTClient{}
	engine.setVirtualTimerClient(fake)
	core := NewService(mem, store.NewMemoryResourceStore())
	core.SetEngine(engine)
	return core, engine, mem, fake, disp
}

func tasksVTQueue(name string) tasksstore.Queue {
	return tasksstore.Queue{Name: name}
}

func tasksVTRequest(url string) *tasksstore.HttpRequest {
	return &tasksstore.HttpRequest{URL: url, HTTPMethod: "POST", Body: []byte("x")}
}

func tasksVTTask(name, url string, due time.Time) tasksstore.Task {
	return tasksstore.Task{Name: name, Target: tasksstore.TargetHTTP, HTTP: tasksVTRequest(url), ScheduleTime: due}
}

func tasksFixed(t *testing.T, at time.Time) {
	t.Helper()
	clock.SetGlobalClock(clock.FixedClock{T: at})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
}

func registersForTask(regs []virtualtime.TimerRegisterRequest, task string) []virtualtime.TimerRegisterRequest {
	var out []virtualtime.TimerRegisterRequest
	for _, r := range regs {
		if strings.Contains(r.TimerID, "/"+task+"/") {
			out = append(out, r)
		}
	}
	return out
}

func timerIDsForTask(regs []virtualtime.TimerRegisterRequest, task, kind string) []string {
	var out []string
	for _, r := range regs {
		if r.Kind == kind && strings.Contains(r.TimerID, "/"+task+"/") {
			out = append(out, r.TimerID)
		}
	}
	return out
}

func TestVirtualTasksCreateRegistersDeterministicTimers(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()
	core, _, _, fake, _ := newTasksVTClientCore(t)
	if _, err := core.CreateQueue(ctx, "proj", "us-central1", tasksVTQueue("q1")); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	due := at.Add(5 * time.Minute)
	if _, err := core.CreateTask(ctx, "proj", "us-central1", "q1", tasksVTTask("t1", "http://example.test/hook", due)); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	regs := fake.registersCopy()
	if len(regs) != 2 {
		t.Fatalf("registers = %d, want dispatch+retention (2)", len(regs))
	}
	wantDispatch := timerIDForTask("proj", "us-central1", "q1", "t1", taskTimerKindDispatch, due)
	wantRetention := timerIDForTask("proj", "us-central1", "q1", "t1", taskTimerKindRetention, due.Add(maxTaskRetention))
	if regs[0].TimerID != wantDispatch || regs[0].Kind != taskTimerKindDispatch {
		t.Fatalf("dispatch timer = %+v, want id=%s kind=%s", regs[0], wantDispatch, taskTimerKindDispatch)
	}
	if regs[1].TimerID != wantRetention || regs[1].Kind != taskTimerKindRetention {
		t.Fatalf("retention timer = %+v, want id=%s kind=%s", regs[1], wantRetention, taskTimerKindRetention)
	}
	for _, r := range regs {
		if r.OwnerID != "gcp-cloud-tasks" {
			t.Fatalf("owner_id = %q, want gcp-cloud-tasks", r.OwnerID)
		}
		if r.IdempotencyKey == "" {
			t.Fatal("idempotency key is empty")
		}
		var p virtualTimerPayload
		if err := json.Unmarshal(r.Payload, &p); err != nil {
			t.Fatalf("decode payload: %v", err)
		}
		if p.ProjectID != "proj" || p.Location != "us-central1" || p.Queue != "q1" || p.Name != "t1" || p.Kind != r.Kind {
			t.Fatalf("payload identity = %+v", p)
		}
		if !p.ScheduleTime.Equal(due) {
			t.Fatalf("payload scheduleTime = %v, want %v", p.ScheduleTime, due)
		}
	}
	if !regs[0].DueTime.Time.Equal(due) {
		t.Fatalf("dispatch due = %v, want %v", regs[0].DueTime.Time, due)
	}
	if !regs[1].DueTime.Time.Equal(due.Add(maxTaskRetention)) {
		t.Fatalf("retention due = %v, want %v", regs[1].DueTime.Time, due.Add(maxTaskRetention))
	}
	if got := fake.cancelsCopy(); len(got) != 0 {
		t.Fatalf("unexpected cancels: %v", got)
	}
}

func TestVirtualTasksCRUDTimerLifecycle(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()
	core, _, _, fake, _ := newTasksVTClientCore(t)
	if _, err := core.CreateQueue(ctx, "proj", "us-central1", tasksVTQueue("q1")); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	due := at.Add(5 * time.Minute)
	if _, err := core.CreateTask(ctx, "proj", "us-central1", "q1", tasksVTTask("t1", "http://example.test/1", due)); err != nil {
		t.Fatalf("CreateTask t1: %v", err)
	}
	firstRegs := fake.registersCopy()
	if len(firstRegs) != 2 {
		t.Fatalf("registers after create = %d, want 2", len(firstRegs))
	}

	// Pause cancels both task timers.
	paused, err := core.PauseQueue(ctx, "proj", "us-central1", "q1")
	if err != nil || paused.State != tasksstore.StatePaused {
		t.Fatalf("PauseQueue state=%q err=%v", paused.State, err)
	}
	if got := fake.cancelsCopy(); len(got) != 2 {
		t.Fatalf("cancels after pause = %v, want dispatch+retention", got)
	}
	if _, err := core.PauseQueue(ctx, "proj", "us-central1", "q1"); err == nil {
		t.Fatal("repeated PauseQueue accepted")
	}
	if got := fake.cancelsCopy(); len(got) != 2 {
		t.Fatalf("repeated pause issued another cancel: %v", got)
	}

	// Creating a task while paused registers no timers.
	t2Due := due.Add(time.Minute)
	if _, err := core.CreateTask(ctx, "proj", "us-central1", "q1", tasksVTTask("t2", "http://example.test/2", t2Due)); err != nil {
		t.Fatalf("CreateTask t2 paused: %v", err)
	}
	if got := len(fake.registersCopy()); got != 2 {
		t.Fatalf("paused CreateTask registered timers: registers=%d", got)
	}

	// Resume re-registers timers for every task in the queue, using fresh
	// idempotency keys after cancellation.
	resumed, err := core.ResumeQueue(ctx, "proj", "us-central1", "q1")
	if err != nil || resumed.State != tasksstore.StateRunning {
		t.Fatalf("ResumeQueue state=%q err=%v", resumed.State, err)
	}
	regs := fake.registersCopy()
	if len(regs) != 6 {
		t.Fatalf("registers after resume = %d, want 6 (2 old + t1/t2 dispatch+retention)", len(regs))
	}
	if regs[2].IdempotencyKey == firstRegs[0].IdempotencyKey || regs[3].IdempotencyKey == firstRegs[1].IdempotencyKey {
		t.Fatalf("resume reused idempotency keys after cancel: %+v", regs[2:4])
	}

	// DeleteTask cancels only that task's timers.
	if err := core.DeleteTask(ctx, "proj", "us-central1", "q1", "t1"); err != nil {
		t.Fatalf("DeleteTask t1: %v", err)
	}
	if got := len(fake.cancelsCopy()); got != 4 {
		t.Fatalf("cancels after DeleteTask = %d, want 4", got)
	}
	if _, err := core.GetTask(ctx, "proj", "us-central1", "q1", "t1"); err == nil {
		t.Fatal("deleted task survived")
	}

	// DeleteQueue cascades and cancels remaining task timers.
	if err := core.DeleteQueue(ctx, "proj", "us-central1", "q1"); err != nil {
		t.Fatalf("DeleteQueue: %v", err)
	}
	if got := len(fake.cancelsCopy()); got != 6 {
		t.Fatalf("cancels after DeleteQueue = %d, want 6", got)
	}
	if _, err := core.GetQueue(ctx, "proj", "us-central1", "q1"); err == nil {
		t.Fatal("deleted queue survived")
	}
}

func TestVirtualTasksPurgeCancelsTimers(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()
	core, _, _, fake, _ := newTasksVTClientCore(t)
	if _, err := core.CreateQueue(ctx, "proj", "us-central1", tasksVTQueue("q1")); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	due := at.Add(5 * time.Minute)
	if _, err := core.CreateTask(ctx, "proj", "us-central1", "q1", tasksVTTask("t1", "http://example.test/1", due)); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := core.PurgeQueue(ctx, "proj", "us-central1", "q1"); err != nil {
		t.Fatalf("PurgeQueue: %v", err)
	}
	if got := len(fake.cancelsCopy()); got != 2 {
		t.Fatalf("cancels after purge = %d, want 2", got)
	}
	if tasks, err := core.ListTasks(ctx, "proj", "us-central1", "q1"); err != nil || len(tasks) != 0 {
		t.Fatalf("tasks after purge = %d err=%v", len(tasks), err)
	}
	q, err := core.GetQueue(ctx, "proj", "us-central1", "q1")
	if err != nil || !q.PurgeTime.Equal(at) {
		t.Fatalf("purgeTime = %v err=%v, want %v", q.PurgeTime, err, at)
	}
}

func TestVirtualTasksReconcilePreExistingAndIdempotent(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()
	mem := tasksstore.NewMemoryStore()
	if err := mem.CreateQueue(ctx, "proj", "us-central1", tasksstore.Queue{Name: "q1", State: tasksstore.StateRunning}); err != nil {
		t.Fatalf("seed queue: %v", err)
	}
	due := at.Add(5 * time.Minute)
	if err := mem.CreateTask(ctx, "proj", "us-central1", "q1", tasksVTTask("pre", "http://example.test/hook", due)); err != nil {
		t.Fatalf("seed task: %v", err)
	}
	disp := &tasksVTDispatcher{}
	engine := NewEngine(mem, disp)
	fake := &tasksVTClient{}
	engine.setVirtualTimerClient(fake)
	if regs := fake.registersCopy(); len(regs) != 2 {
		t.Fatalf("startup reconcile registers = %d, want 2", len(regs))
	}
	if err := engine.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatalf("second ReconcileVirtualTimers: %v", err)
	}
	if got := len(fake.registersCopy()); got != 2 {
		t.Fatalf("idempotent reconcile registered extra timers: %d", got)
	}
	clock.SetGlobalClock(clock.FixedClock{T: due})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	dispatchID := timerIDForTask("proj", "us-central1", "q1", "pre", taskTimerKindDispatch, due)
	res, err := engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: dispatchID, LeaseToken: "lease-1",
		DueTime: virtualtime.NewTimestamp(due), SlotTime: virtualtime.NewTimestamp(due),
	})
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("pre-existing wake result=%+v err=%v, want ok", res, err)
	}
	if disp.count() != 1 {
		t.Fatalf("pre-existing deliveries = %d, want 1", disp.count())
	}
	if _, err := mem.GetTask(ctx, "proj", "us-central1", "q1", "pre"); !errors.Is(err, tasksstore.ErrNoSuchTask) {
		t.Fatalf("delivered task not deleted: %v", err)
	}
}

func TestVirtualTasksWakeSuccessUsesSlotTimeAndDuplicateNoop(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()
	var (
		mu      sync.Mutex
		hits    int
		headers http.Header
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits++
		headers = r.Header.Clone()
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	mem := tasksstore.NewMemoryStore()
	engine := NewEngine(mem, NewRunner())
	fake := &tasksVTClient{}
	engine.setVirtualTimerClient(fake)
	core := NewService(mem, store.NewMemoryResourceStore())
	core.SetEngine(engine)
	if _, err := core.CreateQueue(ctx, "proj", "us-central1", tasksVTQueue("q1")); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	due := at.Add(5 * time.Minute)
	if _, err := core.CreateTask(ctx, "proj", "us-central1", "q1", tasksVTTask("t1", server.URL, due)); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	regs := fake.registersCopy()
	dispatchID := timerIDForTask("proj", "us-central1", "q1", "t1", taskTimerKindDispatch, due)
	if regs[0].TimerID != dispatchID {
		t.Fatalf("dispatch timer id = %q, want %q", regs[0].TimerID, dispatchID)
	}
	clock.SetGlobalClock(clock.FixedClock{T: due})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	wake := virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: dispatchID, LeaseToken: "lease-1",
		DueTime: virtualtime.NewTimestamp(due), SlotTime: virtualtime.NewTimestamp(due),
	}
	res, err := engine.HandleVirtualWake(ctx, wake)
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("wake result=%+v err=%v, want ok", res, err)
	}
	mu.Lock()
	if hits != 1 {
		mu.Unlock()
		t.Fatalf("deliveries = %d, want 1", hits)
	}
	h := headers
	mu.Unlock()
	if got := h.Get("User-Agent"); got != "Google-Cloud-Tasks" {
		t.Fatalf("User-Agent = %q", got)
	}
	if got := h.Get("X-CloudTasks-QueueName"); got != "q1" {
		t.Fatalf("X-CloudTasks-QueueName = %q", got)
	}
	if got := h.Get("X-CloudTasks-TaskName"); got != "t1" {
		t.Fatalf("X-CloudTasks-TaskName = %q", got)
	}
	if got := h.Get("X-CloudTasks-TaskETA"); got != strconv.FormatInt(due.Unix(), 10) {
		t.Fatalf("X-CloudTasks-TaskETA = %q, want %d", got, due.Unix())
	}
	if got := h.Get("X-CloudTasks-TaskRetryCount"); got != "0" {
		t.Fatalf("X-CloudTasks-TaskRetryCount = %q", got)
	}
	if _, err := core.GetTask(ctx, "proj", "us-central1", "q1", "t1"); err == nil {
		t.Fatal("successful task was not deleted")
	}
	cancels := fake.cancelsCopy()
	wantRetention := timerIDForTask("proj", "us-central1", "q1", "t1", taskTimerKindRetention, due.Add(maxTaskRetention))
	if len(cancels) != 1 || cancels[0] != wantRetention {
		t.Fatalf("cancels after success = %v, want [%s]", cancels, wantRetention)
	}

	// Duplicate wake of the same timer is an idempotent no-op.
	dup, err := engine.HandleVirtualWake(ctx, wake)
	if err != nil || dup.Result != virtualtime.AckOK {
		t.Fatalf("duplicate wake result=%+v err=%v, want ok", dup, err)
	}
	mu.Lock()
	if hits != 1 {
		mu.Unlock()
		t.Fatalf("duplicate wake delivered again: hits=%d", hits)
	}
	mu.Unlock()
	if len(fake.registersCopy()) != 2 {
		t.Fatalf("duplicate wake registered extra timers: %d", len(fake.registersCopy()))
	}
	if len(fake.cancelsCopy()) != 1 {
		t.Fatalf("duplicate wake canceled extra timers: %v", fake.cancelsCopy())
	}
}

func TestVirtualTasksWakeRetryBackoffAndDuplicate(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()
	core, engine, _, fake, disp := newTasksVTClientCore(t)
	disp.status = tasksstore.Status{Code: http.StatusInternalServerError, Message: "boom"}
	if _, err := core.CreateQueue(ctx, "proj", "us-central1", tasksstore.Queue{
		Name: "q1",
		RetryConfig: &tasksstore.RetryConfig{
			MaxAttempts: 5, MinBackoff: 2 * time.Second, MaxBackoff: time.Hour, MaxDoublings: 4,
		},
	}); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	due := at.Add(5 * time.Minute)
	if _, err := core.CreateTask(ctx, "proj", "us-central1", "q1", tasksVTTask("t1", "http://example.test/hook", due)); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	oldRetention := timerIDForTask("proj", "us-central1", "q1", "t1", taskTimerKindRetention, due.Add(maxTaskRetention))
	dispatch1 := timerIDForTask("proj", "us-central1", "q1", "t1", taskTimerKindDispatch, due)
	clock.SetGlobalClock(clock.FixedClock{T: due})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	wake1 := virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: dispatch1, LeaseToken: "lease-1",
		DueTime: virtualtime.NewTimestamp(due), SlotTime: virtualtime.NewTimestamp(due),
	}
	res, err := engine.HandleVirtualWake(ctx, wake1)
	if err != nil || res.Result != virtualtime.AckRetry {
		t.Fatalf("first wake result=%+v err=%v, want retry", res, err)
	}
	retry1 := due.Add(2 * time.Second)
	wantDispatch2 := timerIDForTask("proj", "us-central1", "q1", "t1", taskTimerKindDispatch, retry1)
	if len(res.CascadedTimerIDs) != 1 || res.CascadedTimerIDs[0] != wantDispatch2 {
		t.Fatalf("cascaded = %v, want [%s]", res.CascadedTimerIDs, wantDispatch2)
	}
	got, err := core.GetTask(ctx, "proj", "us-central1", "q1", "t1")
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if got.DispatchCount != 1 || got.ResponseCount != 1 || got.ExecutionCount != 0 {
		t.Fatalf("counters after failure = %+v", got)
	}
	if !got.ScheduleTime.Equal(retry1) {
		t.Fatalf("retry scheduleTime = %v, want %v", got.ScheduleTime, retry1)
	}
	if got.FirstAttempt == nil || !got.FirstAttempt.DispatchTime.Equal(due) {
		t.Fatalf("firstAttempt = %+v, want dispatch at slot %v", got.FirstAttempt, due)
	}
	if got.LastAttempt == nil || !got.LastAttempt.DispatchTime.Equal(due) || !got.LastAttempt.ResponseTime.Equal(due) ||
		got.LastAttempt.ResponseStatus == nil || got.LastAttempt.ResponseStatus.Code != http.StatusInternalServerError {
		t.Fatalf("lastAttempt = %+v, want failure at slot %v", got.LastAttempt, due)
	}
	regs := fake.registersCopy()
	if len(regs) != 4 {
		t.Fatalf("registers after retry = %d, want 4 (initial 2 + retry dispatch/retention)", len(regs))
	}
	if got, want := timerIDsForTask(regs, "t1", taskTimerKindDispatch)[1], wantDispatch2; got != want {
		t.Fatalf("retry dispatch id = %q, want %q", got, want)
	}
	wantRetention2 := timerIDForTask("proj", "us-central1", "q1", "t1", taskTimerKindRetention, retry1.Add(maxTaskRetention))
	if got := timerIDsForTask(regs, "t1", taskTimerKindRetention)[1]; got != wantRetention2 {
		t.Fatalf("retry retention id = %q, want %q", got, wantRetention2)
	}
	cancels := fake.cancelsCopy()
	if len(cancels) != 1 || cancels[0] != oldRetention {
		t.Fatalf("cancels after retry = %v, want [%s]", cancels, oldRetention)
	}

	// Duplicate of the first occurrence must not re-deliver or consume retry.
	dup, err := engine.HandleVirtualWake(ctx, wake1)
	if err != nil || dup.Result != virtualtime.AckOK {
		t.Fatalf("duplicate wake result=%+v err=%v, want ok", dup, err)
	}
	if len(fake.registersCopy()) != 4 || len(fake.cancelsCopy()) != 1 {
		t.Fatalf("duplicate wake mutated authority timers: regs=%d cancels=%v", len(fake.registersCopy()), fake.cancelsCopy())
	}

	// Second failure doubles the backoff from the retry slot T1.
	clock.SetGlobalClock(clock.FixedClock{T: retry1})
	res2, err := engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		WakeID: "W2", SlotID: "S2", TimerID: wantDispatch2, LeaseToken: "lease-2",
		DueTime: virtualtime.NewTimestamp(retry1), SlotTime: virtualtime.NewTimestamp(retry1),
	})
	if err != nil || res2.Result != virtualtime.AckRetry {
		t.Fatalf("second wake result=%+v err=%v, want retry", res2, err)
	}
	retry2 := retry1.Add(4 * time.Second)
	got, _ = core.GetTask(ctx, "proj", "us-central1", "q1", "t1")
	if !got.ScheduleTime.Equal(retry2) || got.DispatchCount != 2 {
		t.Fatalf("after second failure scheduleTime=%v dispatch=%d, want %v/2", got.ScheduleTime, got.DispatchCount, retry2)
	}
	if want := timerIDForTask("proj", "us-central1", "q1", "t1", taskTimerKindDispatch, retry2); len(res2.CascadedTimerIDs) != 1 || res2.CascadedTimerIDs[0] != want {
		t.Fatalf("second cascaded = %v, want [%s]", res2.CascadedTimerIDs, want)
	}
}

func TestVirtualTasksWakePermanentFailureDeletesWithoutRetry(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()
	mem := tasksstore.NewMemoryStore()
	disp := &tasksVTDispatcher{status: tasksstore.Status{Code: 12, Message: "unimplemented"}}
	engine := NewEngine(mem, disp)
	fake := &tasksVTClient{}
	engine.setVirtualTimerClient(fake)
	core := NewService(mem, store.NewMemoryResourceStore())
	core.SetEngine(engine)
	if _, err := core.CreateQueue(ctx, "proj", "us-central1", tasksstore.Queue{
		Name: "q1", RetryConfig: &tasksstore.RetryConfig{MaxAttempts: 5, MinBackoff: time.Second},
	}); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	due := at.Add(time.Minute)
	if _, err := core.CreateTask(ctx, "proj", "us-central1", "q1", tasksstore.Task{
		Name: "t1", Target: tasksstore.TargetAppEngine, AppEngine: &tasksstore.AppEngineHttpRequest{RelativeURI: "/do"}, ScheduleTime: due,
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	dispatchID := timerIDForTask("proj", "us-central1", "q1", "t1", taskTimerKindDispatch, due)
	clock.SetGlobalClock(clock.FixedClock{T: due})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	res, err := engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: dispatchID, LeaseToken: "lease",
		DueTime: virtualtime.NewTimestamp(due), SlotTime: virtualtime.NewTimestamp(due),
	})
	if err != nil || res.Result != virtualtime.AckFailed {
		t.Fatalf("permanent wake result=%+v err=%v, want failed", res, err)
	}
	if disp.count() != 1 {
		t.Fatalf("deliveries = %d, want 1", disp.count())
	}
	if _, err := core.GetTask(ctx, "proj", "us-central1", "q1", "t1"); err == nil {
		t.Fatal("permanently failed task was not deleted")
	}
	if len(fake.registersCopy()) != 2 {
		t.Fatalf("permanent failure registered retry timer: registers=%d", len(fake.registersCopy()))
	}
	if got := len(fake.cancelsCopy()); got != 1 {
		t.Fatalf("cancels after permanent failure = %d, want retention (1)", got)
	}
}

func TestVirtualTasksRetentionAndExpiryDeleteWithoutDelivery(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()
	core, engine, _, fake, disp := newTasksVTClientCore(t)
	if _, err := core.CreateQueue(ctx, "proj", "us-central1", tasksVTQueue("q1")); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	due := at.Add(time.Minute)
	for _, name := range []string{"t1", "t2"} {
		if _, err := core.CreateTask(ctx, "proj", "us-central1", "q1", tasksVTTask(name, "http://example.test/"+name, due)); err != nil {
			t.Fatalf("CreateTask %s: %v", name, err)
		}
	}
	retention1 := timerIDForTask("proj", "us-central1", "q1", "t1", taskTimerKindRetention, due.Add(maxTaskRetention))
	dispatch1 := timerIDForTask("proj", "us-central1", "q1", "t1", taskTimerKindDispatch, due)
	dispatch2 := timerIDForTask("proj", "us-central1", "q1", "t2", taskTimerKindDispatch, due)
	expiry := due.Add(maxTaskRetention)
	clock.SetGlobalClock(clock.FixedClock{T: expiry})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	res, err := engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		WakeID: "W-ret", SlotID: "S1", TimerID: retention1, LeaseToken: "lease",
		DueTime: virtualtime.NewTimestamp(expiry), SlotTime: virtualtime.NewTimestamp(expiry),
	})
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("retention wake result=%+v err=%v, want ok", res, err)
	}
	if _, err := core.GetTask(ctx, "proj", "us-central1", "q1", "t1"); err == nil {
		t.Fatal("retention wake did not delete t1")
	}
	if cancels := fake.cancelsCopy(); len(cancels) != 1 || cancels[0] != dispatch1 {
		t.Fatalf("retention cancels = %v, want [%s]", cancels, dispatch1)
	}

	res, err = engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		WakeID: "W-disp-expired", SlotID: "S1", TimerID: dispatch2, LeaseToken: "lease",
		DueTime: virtualtime.NewTimestamp(expiry), SlotTime: virtualtime.NewTimestamp(expiry),
	})
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("expired dispatch wake result=%+v err=%v, want ok", res, err)
	}
	if _, err := core.GetTask(ctx, "proj", "us-central1", "q1", "t2"); err == nil {
		t.Fatal("expired dispatch wake did not delete t2")
	}
	if disp.count() != 0 {
		t.Fatalf("expired tasks were delivered %d times", disp.count())
	}
}

func TestVirtualTasksRateLimitDeterministicAtSlotTime(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()
	core, engine, _, fake, disp := newTasksVTClientCore(t)
	if _, err := core.CreateQueue(ctx, "proj", "us-central1", tasksstore.Queue{
		Name: "q1", RateLimits: &tasksstore.RateLimits{MaxDispatchesPerSecond: 1, MaxBurstSize: 1, MaxConcurrentDispatches: 1000},
	}); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	due := at.Add(time.Minute)
	for _, name := range []string{"t1", "t2"} {
		if _, err := core.CreateTask(ctx, "proj", "us-central1", "q1", tasksVTTask(name, "http://example.test/"+name, due)); err != nil {
			t.Fatalf("CreateTask %s: %v", name, err)
		}
	}
	d1 := timerIDForTask("proj", "us-central1", "q1", "t1", taskTimerKindDispatch, due)
	d2 := timerIDForTask("proj", "us-central1", "q1", "t2", taskTimerKindDispatch, due)
	clock.SetGlobalClock(clock.FixedClock{T: due})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	res1, err := engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: d1, LeaseToken: "lease",
		DueTime: virtualtime.NewTimestamp(due), SlotTime: virtualtime.NewTimestamp(due),
	})
	if err != nil || res1.Result != virtualtime.AckOK {
		t.Fatalf("t1 wake result=%+v err=%v", res1, err)
	}
	if disp.count() != 1 {
		t.Fatalf("deliveries after t1 = %d, want 1", disp.count())
	}

	// Burst is exhausted at the same virtual instant; t2 is rescheduled
	// deterministically at T + 1/rate without any wall-clock dependency.
	res2, err := engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		WakeID: "W2", SlotID: "S1", TimerID: d2, LeaseToken: "lease",
		DueTime: virtualtime.NewTimestamp(due), SlotTime: virtualtime.NewTimestamp(due),
	})
	if err != nil || res2.Result != virtualtime.AckOK {
		t.Fatalf("rate-limited t2 wake result=%+v err=%v", res2, err)
	}
	if disp.count() != 1 {
		t.Fatalf("rate-limited t2 was delivered: deliveries=%d", disp.count())
	}
	nextDue := due.Add(time.Second)
	wantNext := timerIDForTask("proj", "us-central1", "q1", "t2", taskTimerKindDispatch, nextDue)
	if len(res2.CascadedTimerIDs) != 1 || res2.CascadedTimerIDs[0] != wantNext {
		t.Fatalf("rate-limited cascaded = %v, want [%s]", res2.CascadedTimerIDs, wantNext)
	}
	got, err := core.GetTask(ctx, "proj", "us-central1", "q1", "t2")
	if err != nil || got.DispatchCount != 0 || !got.ScheduleTime.Equal(due) {
		t.Fatalf("rate-limited task state = %+v err=%v, want untouched schedule/dispatch", got, err)
	}
	regs := fake.registersCopy()
	if got := timerIDsForTask(regs, "t2", taskTimerKindDispatch); len(got) != 2 || got[1] != wantNext {
		t.Fatalf("t2 dispatch timers = %v, want [%s %s]", got, d2, wantNext)
	}

	// Advancing virtual time to the next-token instant refills the bucket and
	// delivers the delayed task.
	clock.SetGlobalClock(clock.FixedClock{T: nextDue})
	res3, err := engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		WakeID: "W3", SlotID: "S2", TimerID: wantNext, LeaseToken: "lease",
		DueTime: virtualtime.NewTimestamp(nextDue), SlotTime: virtualtime.NewTimestamp(nextDue),
	})
	if err != nil || res3.Result != virtualtime.AckOK {
		t.Fatalf("refilled wake result=%+v err=%v", res3, err)
	}
	if disp.count() != 2 {
		t.Fatalf("deliveries after refill = %d, want 2", disp.count())
	}
	if _, err := core.GetTask(ctx, "proj", "us-central1", "q1", "t2"); err == nil {
		t.Fatal("refilled t2 was not deleted after delivery")
	}
}

func TestVirtualTasksCreateTimerFailureRollsBackStoreAndTimers(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()
	core, engine, _, fake, _ := newTasksVTClientCore(t)
	if _, err := core.CreateQueue(ctx, "proj", "us-central1", tasksVTQueue("q1")); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	inject := errors.New("injected create register failure")
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error { return inject })
	if _, err := core.CreateTask(ctx, "proj", "us-central1", "q1", tasksVTTask("fail", "http://example.test/x", at.Add(time.Minute))); !errors.Is(err, inject) {
		t.Fatalf("CreateTask error = %v, want injected failure", err)
	}
	if _, err := core.GetTask(ctx, "proj", "us-central1", "q1", "fail"); err == nil {
		t.Fatal("CreateTask failure left task in store")
	}
	engine.timerMu.Lock()
	timers, taskTimers := len(engine.timers), len(engine.taskTimers)
	engine.timerMu.Unlock()
	if timers != 0 || taskTimers != 0 {
		t.Fatalf("CreateTask failure left timer state: timers=%d taskTimers=%d", timers, taskTimers)
	}
	if len(fake.registersCopy()) != 0 || len(fake.cancelsCopy()) != 0 {
		t.Fatalf("failed create recorded authority ops: regs=%d cancels=%v", len(fake.registersCopy()), fake.cancelsCopy())
	}
}

func TestVirtualTasksPartialCreateRegisterFailureCompensates(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()
	core, engine, _, fake, _ := newTasksVTClientCore(t)
	if _, err := core.CreateQueue(ctx, "proj", "us-central1", tasksVTQueue("q1")); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	inject := errors.New("injected retention register failure")
	fake.setRegisterHook(func(req virtualtime.TimerRegisterRequest) error {
		if req.Kind == taskTimerKindRetention {
			return inject
		}
		return nil
	})
	if _, err := core.CreateTask(ctx, "proj", "us-central1", "q1", tasksVTTask("partial", "http://example.test/x", at.Add(time.Minute))); !errors.Is(err, inject) {
		t.Fatalf("CreateTask error = %v, want injected failure", err)
	}
	if len(fake.registersCopy()) != 1 {
		t.Fatalf("partial create registers = %d, want 1 dispatch attempt", len(fake.registersCopy()))
	}
	if cancels := fake.cancelsCopy(); len(cancels) != 1 || cancels[0] != fake.registersCopy()[0].TimerID {
		t.Fatalf("partial create compensation cancels = %v, want dispatch timer canceled", cancels)
	}
	if _, err := core.GetTask(ctx, "proj", "us-central1", "q1", "partial"); err == nil {
		t.Fatal("partial create failure left task in store")
	}
	engine.timerMu.Lock()
	timers, taskTimers := len(engine.timers), len(engine.taskTimers)
	engine.timerMu.Unlock()
	if timers != 0 || taskTimers != 0 {
		t.Fatalf("partial create failure left timer state: timers=%d taskTimers=%d", timers, taskTimers)
	}
}

func TestVirtualTasksDeleteCancelFailureRestoresCanceledTimers(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()
	core, engine, _, fake, _ := newTasksVTClientCore(t)
	if _, err := core.CreateQueue(ctx, "proj", "us-central1", tasksVTQueue("q1")); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	due := at.Add(time.Minute)
	if _, err := core.CreateTask(ctx, "proj", "us-central1", "q1", tasksVTTask("t1", "http://example.test/x", due)); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	regs := fake.registersCopy()
	if len(regs) != 2 {
		t.Fatalf("initial registers = %d, want 2", len(regs))
	}
	dispatchID := timerIDForTask("proj", "us-central1", "q1", "t1", taskTimerKindDispatch, due)
	retentionID := timerIDForTask("proj", "us-central1", "q1", "t1", taskTimerKindRetention, due.Add(maxTaskRetention))
	inject := errors.New("injected retention cancel failure")
	fake.setCancelHook(func(timerID string) error {
		if timerID == retentionID {
			return inject
		}
		return nil
	})
	if err := core.DeleteTask(ctx, "proj", "us-central1", "q1", "t1"); !errors.Is(err, inject) {
		t.Fatalf("DeleteTask error = %v, want injected failure", err)
	}
	if _, err := core.GetTask(ctx, "proj", "us-central1", "q1", "t1"); err != nil {
		t.Fatalf("failed DeleteTask removed task: %v", err)
	}
	// The dispatch timer was canceled before the retention failure and must be
	// restored with a fresh idempotency key.
	cancels := fake.cancelsCopy()
	if len(cancels) != 1 || cancels[0] != dispatchID {
		t.Fatalf("DeleteTask cancels = %v, want [%s]", cancels, dispatchID)
	}
	regs = fake.registersCopy()
	if len(regs) != 3 {
		t.Fatalf("registers after compensation = %d, want 3", len(regs))
	}
	if regs[2].TimerID != dispatchID || regs[2].IdempotencyKey == regs[0].IdempotencyKey {
		t.Fatalf("restored dispatch timer = %+v, want id=%s fresh key", regs[2], dispatchID)
	}
	engine.timerMu.Lock()
	key := taskKey("proj", "us-central1", "q1", "t1")
	byKind := engine.taskTimers[key]
	_, hasDispatch := engine.timers[dispatchID]
	_, hasRetention := engine.timers[retentionID]
	engine.timerMu.Unlock()
	if byKind[taskTimerKindDispatch] != dispatchID || byKind[taskTimerKindRetention] != retentionID || !hasDispatch || !hasRetention {
		t.Fatalf("timer tracking after failed delete = %v, dispatch=%v retention=%v", byKind, hasDispatch, hasRetention)
	}
	fake.setCancelHook(nil)
	if err := core.DeleteTask(ctx, "proj", "us-central1", "q1", "t1"); err != nil {
		t.Fatalf("DeleteTask after clearing failure: %v", err)
	}
	if _, err := core.GetTask(ctx, "proj", "us-central1", "q1", "t1"); err == nil {
		t.Fatal("DeleteTask after clearing failure left task")
	}
}

func TestVirtualTasksPauseResumeDeleteQueueFailureRollbacks(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()
	core, engine, _, fake, _ := newTasksVTClientCore(t)
	if _, err := core.CreateQueue(ctx, "proj", "us-central1", tasksVTQueue("q1")); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	due := at.Add(time.Minute)
	if _, err := core.CreateTask(ctx, "proj", "us-central1", "q1", tasksVTTask("t1", "http://example.test/x", due)); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	inject := errors.New("injected cancel failure")
	fake.setCancelHook(func(string) error { return inject })
	if _, err := core.PauseQueue(ctx, "proj", "us-central1", "q1"); !errors.Is(err, inject) {
		t.Fatalf("PauseQueue error = %v, want injected failure", err)
	}
	q, err := core.GetQueue(ctx, "proj", "us-central1", "q1")
	if err != nil || q.State != tasksstore.StateRunning {
		t.Fatalf("failed PauseQueue left queue state=%q err=%v", q.State, err)
	}
	if len(fake.cancelsCopy()) != 0 {
		t.Fatalf("failed pause recorded cancels: %v", fake.cancelsCopy())
	}
	engine.timerMu.Lock()
	key := taskKey("proj", "us-central1", "q1", "t1")
	timersLen := len(engine.timers)
	engine.timerMu.Unlock()
	if timersLen != 2 || engine.taskTimers[key][taskTimerKindDispatch] == "" {
		t.Fatalf("failed pause changed timer tracking: timers=%d", timersLen)
	}

	// DeleteQueue cancel failure also leaves queue, task, and timers intact.
	if err := core.DeleteQueue(ctx, "proj", "us-central1", "q1"); !errors.Is(err, inject) {
		t.Fatalf("DeleteQueue error = %v, want injected failure", err)
	}
	if _, err := core.GetQueue(ctx, "proj", "us-central1", "q1"); err != nil {
		t.Fatalf("failed DeleteQueue removed queue: %v", err)
	}
	if _, err := core.GetTask(ctx, "proj", "us-central1", "q1", "t1"); err != nil {
		t.Fatalf("failed DeleteQueue removed task: %v", err)
	}
	fake.setCancelHook(nil)

	if _, err := core.PauseQueue(ctx, "proj", "us-central1", "q1"); err != nil {
		t.Fatalf("PauseQueue after clearing failure: %v", err)
	}
	regsBefore := len(fake.registersCopy())
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error { return inject })
	if _, err := core.ResumeQueue(ctx, "proj", "us-central1", "q1"); !errors.Is(err, inject) {
		t.Fatalf("ResumeQueue error = %v, want injected failure", err)
	}
	q, err = core.GetQueue(ctx, "proj", "us-central1", "q1")
	if err != nil || q.State != tasksstore.StatePaused {
		t.Fatalf("failed ResumeQueue left queue state=%q err=%v", q.State, err)
	}
	if got := len(fake.registersCopy()); got != regsBefore {
		t.Fatalf("failed resume recorded registers %d -> %d", regsBefore, got)
	}
	engine.timerMu.Lock()
	timersLen = len(engine.timers)
	engine.timerMu.Unlock()
	if timersLen != 0 {
		t.Fatalf("failed resume left %d tracked timers", timersLen)
	}
	fake.setRegisterHook(nil)
	if _, err := core.ResumeQueue(ctx, "proj", "us-central1", "q1"); err != nil {
		t.Fatalf("ResumeQueue after clearing failure: %v", err)
	}
	if err := core.DeleteQueue(ctx, "proj", "us-central1", "q1"); err != nil {
		t.Fatalf("DeleteQueue after clearing failures: %v", err)
	}
	if _, err := core.GetQueue(ctx, "proj", "us-central1", "q1"); err == nil {
		t.Fatal("DeleteQueue left queue")
	}
}

func TestVirtualTasksRunTaskUsesVirtualTimersAndRollsBackRegisterFailure(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()
	mem := tasksstore.NewMemoryStore()
	disp := &tasksVTDispatcher{}
	engine := NewEngine(mem, disp)
	fake := &tasksVTClient{}
	engine.setVirtualTimerClient(fake)
	core := NewService(mem, store.NewMemoryResourceStore())
	core.SetEngine(engine)
	if _, err := core.CreateQueue(ctx, "proj", "us-central1", tasksVTQueue("q1")); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	// Seed the task directly so it has no authority timer yet.
	due := at.Add(5 * time.Minute)
	seeded := tasksVTTask("run", "http://example.test/x", due)
	seeded.ProjectID, seeded.Location, seeded.Queue = "proj", "us-central1", "q1"
	if err := mem.CreateTask(ctx, "proj", "us-central1", "q1", seeded); err != nil {
		t.Fatalf("seed task: %v", err)
	}
	inject := errors.New("injected run register failure")
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error { return inject })
	if _, err := core.RunTask(ctx, "proj", "us-central1", "q1", "run"); !errors.Is(err, inject) {
		t.Fatalf("RunTask error = %v, want injected failure", err)
	}
	if disp.count() != 0 {
		t.Fatalf("failed RunTask delivered %d times", disp.count())
	}
	got, err := core.GetTask(ctx, "proj", "us-central1", "q1", "run")
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if got.DispatchCount != 0 || got.LastAttempt != nil {
		t.Fatalf("failed RunTask changed task: %+v", got)
	}
	if len(fake.registersCopy()) != 0 {
		t.Fatalf("failed RunTask recorded registers: %d", len(fake.registersCopy()))
	}

	// Clearing the failure runs synchronously, registers the due timers before
	// delivery, then cancels them because the successful task is deleted.
	fake.setRegisterHook(nil)
	ran, err := core.RunTask(ctx, "proj", "us-central1", "q1", "run")
	if err != nil {
		t.Fatalf("RunTask after clearing failure: %v", err)
	}
	if disp.count() != 1 || ran.DispatchCount != 1 || ran.ResponseCount != 1 {
		t.Fatalf("RunTask result = %+v deliveries=%d", ran, disp.count())
	}
	if _, err := core.GetTask(ctx, "proj", "us-central1", "q1", "run"); err == nil {
		t.Fatal("RunTask success did not delete task")
	}
	if got := len(fake.registersCopy()); got != 2 {
		t.Fatalf("RunTask registers = %d, want 2", got)
	}
	if got := len(fake.cancelsCopy()); got != 2 {
		t.Fatalf("RunTask cancels = %d, want 2", got)
	}
}

func TestVirtualTasksRunTaskFailureRegistersBackoffTimerAtSlotTime(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()
	core, _, _, fake, disp := newTasksVTClientCore(t)
	disp.status = tasksstore.Status{Code: http.StatusInternalServerError}
	if _, err := core.CreateQueue(ctx, "proj", "us-central1", tasksstore.Queue{
		Name: "q1", RetryConfig: &tasksstore.RetryConfig{MaxAttempts: 5, MinBackoff: 2 * time.Second, MaxBackoff: time.Hour},
	}); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	due := at.Add(5 * time.Minute)
	if _, err := core.CreateTask(ctx, "proj", "us-central1", "q1", tasksVTTask("t1", "http://example.test/x", due)); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	ran, err := core.RunTask(ctx, "proj", "us-central1", "q1", "t1")
	if err != nil {
		t.Fatalf("RunTask: %v", err)
	}
	retry := at.Add(2 * time.Second)
	if !ran.ScheduleTime.Equal(retry) || ran.DispatchCount != 1 {
		t.Fatalf("RunTask failure result = %+v, want scheduleTime %v dispatch=1", ran, retry)
	}
	if disp.count() != 1 {
		t.Fatalf("deliveries = %d, want 1", disp.count())
	}
	regs := fake.registersCopy()
	wantDispatch := timerIDForTask("proj", "us-central1", "q1", "t1", taskTimerKindDispatch, retry)
	wantRetention := timerIDForTask("proj", "us-central1", "q1", "t1", taskTimerKindRetention, retry.Add(maxTaskRetention))
	dispatchIDs := timerIDsForTask(regs, "t1", taskTimerKindDispatch)
	retentionIDs := timerIDsForTask(regs, "t1", taskTimerKindRetention)
	if len(dispatchIDs) != 2 || dispatchIDs[1] != wantDispatch {
		t.Fatalf("dispatch timers = %v, want second %s", dispatchIDs, wantDispatch)
	}
	if len(retentionIDs) != 2 || retentionIDs[1] != wantRetention {
		t.Fatalf("retention timers = %v, want second %s", retentionIDs, wantRetention)
	}
	oldDispatch := timerIDForTask("proj", "us-central1", "q1", "t1", taskTimerKindDispatch, due)
	oldRetention := timerIDForTask("proj", "us-central1", "q1", "t1", taskTimerKindRetention, due.Add(maxTaskRetention))
	cancels := fake.cancelsCopy()
	if len(cancels) != 2 || cancels[0] != oldDispatch || cancels[1] != oldRetention {
		t.Fatalf("RunTask failure cancels = %v, want [old dispatch, old retention]", cancels)
	}
}

func TestVirtualTasksSlowHTTPDeliveryBoundedBelowAckTimeout(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()
	const ackTimeout = time.Second
	const bound = 800 * time.Millisecond
	if got := ackTimeoutDeliveryBound(ackTimeout); got != bound {
		t.Fatalf("ackTimeoutDeliveryBound(%v) = %v, want %v", ackTimeout, got, bound)
	}
	var handlerCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		handlerCalls.Add(1)
		select {
		case <-r.Context().Done():
		case <-time.After(1100 * time.Millisecond):
		}
	}))
	defer server.Close()

	mem := tasksstore.NewMemoryStore()
	engine := NewEngine(mem, NewRunner())
	fake := &tasksVTClient{}
	fake.setLimits(virtualtime.Limits{AckTimeoutMS: int(ackTimeout / time.Millisecond)})
	engine.setVirtualTimerClient(fake)
	core := NewService(mem, store.NewMemoryResourceStore())
	core.SetEngine(engine)
	if _, err := core.CreateQueue(ctx, "proj", "us-central1", tasksstore.Queue{
		Name: "q1", RetryConfig: &tasksstore.RetryConfig{MaxAttempts: 1, MinBackoff: time.Second, MaxBackoff: time.Hour},
	}); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	due := at.Add(time.Minute)
	if _, err := core.CreateTask(ctx, "proj", "us-central1", "q1", tasksVTTask("slow", server.URL, due)); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	dispatchID := timerIDForTask("proj", "us-central1", "q1", "slow", taskTimerKindDispatch, due)
	clock.SetGlobalClock(clock.FixedClock{T: due})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	start := time.Now()
	res, err := engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: dispatchID, LeaseToken: "lease",
		DueTime: virtualtime.NewTimestamp(due), SlotTime: virtualtime.NewTimestamp(due),
	})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("HandleVirtualWake: %v", err)
	}
	if res.Result != virtualtime.AckFailed {
		t.Fatalf("slow target result = %q, want failed (%+v)", res.Result, res.Error)
	}
	if handlerCalls.Load() == 0 {
		t.Fatal("slow target was never invoked")
	}
	if elapsed >= ackTimeout {
		t.Fatalf("slow target blocked %v, want bounded below %v ack timeout (bound %v)", elapsed, ackTimeout, bound)
	}
	if _, err := core.GetTask(ctx, "proj", "us-central1", "q1", "slow"); err == nil {
		t.Fatal("slow target exhausted task was not deleted")
	}
}

func TestVirtualTasksReconcileAtomicWithConcurrentSlotFence(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()
	mem := tasksstore.NewMemoryStore()
	if err := mem.CreateQueue(ctx, "proj", "us-central1", tasksstore.Queue{Name: "q1", State: tasksstore.StateRunning}); err != nil {
		t.Fatalf("seed queue: %v", err)
	}
	due := at.Add(5 * time.Minute)
	if err := mem.CreateTask(ctx, "proj", "us-central1", "q1", tasksVTTask("atomic", "http://example.test/x", due)); err != nil {
		t.Fatalf("seed task: %v", err)
	}
	engine := NewEngine(mem, &tasksVTDispatcher{})
	boundary := virtualtime.NewEffectBoundary()
	engine.SetEffectBoundary(boundary)
	tracker := virtualtime.NewVirtualTaskTracker("S-atomic", at)
	fake := &tasksVTClient{}
	var hookOnce sync.Once
	var bindCompletedDuringIdle atomic.Bool
	bindDone := make(chan struct{})
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
		hookOnce.Do(func() {
			go func() {
				boundary.BindSlot(tracker)
				close(bindDone)
			}()
			select {
			case <-bindDone:
				bindCompletedDuringIdle.Store(true)
			case <-time.After(50 * time.Millisecond):
			}
		})
		return nil
	})
	if err := engine.setVirtualTimerClientContext(ctx, fake); err != nil {
		t.Fatalf("atomic attach/reconcile: %v", err)
	}
	select {
	case <-bindDone:
	case <-time.After(time.Second):
		t.Fatal("BindSlot did not complete after idle reconcile returned")
	}
	if bindCompletedDuringIdle.Load() {
		t.Fatal("BindSlot acquired the boundary while idle reconcile was still in progress")
	}
	if tracker.Poisoned() || tracker.UntrackedMutations() != 0 {
		t.Fatalf("concurrent fence poisoned tracker: %+v", tracker.Snapshot())
	}
	if got := len(fake.registersCopy()); got != 2 {
		t.Fatalf("atomic reconcile registers = %d, want 2", got)
	}
	boundary.ClearSlot(tracker)
	tracker.Close()
}

func TestVirtualTasksFencedAttachReconcileAndCRUD(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()
	core, engine, _, fake1, _ := newTasksVTClientCore(t)
	if _, err := core.CreateQueue(ctx, "proj", "us-central1", tasksVTQueue("q1")); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	due := at.Add(5 * time.Minute)
	if _, err := core.CreateTask(ctx, "proj", "us-central1", "q1", tasksVTTask("fenced", "http://example.test/x", due)); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	regsBefore := len(fake1.registersCopy())

	boundary := virtualtime.NewEffectBoundary()
	engine.SetEffectBoundary(boundary)
	// SetEffectBoundary clears queue state only; timer maps remain attached.
	tracker := virtualtime.NewVirtualTaskTracker("S-fence", at)
	boundary.BindSlot(tracker)

	fake2 := &tasksVTClient{}
	err := engine.setVirtualTimerClientContext(ctx, fake2)
	if !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced attach error = %v, want VirtualTimeAdvanceInProgress", err)
	}
	if tracker.Poisoned() || tracker.UntrackedMutations() != 0 {
		t.Fatalf("fenced attach tracker state = %+v, want unpoisoned", tracker.Snapshot())
	}
	if engine.virtualClient() != fake1 || len(fake2.registersCopy()) != 0 {
		t.Fatalf("fenced attach replaced client or registered timers: regs=%d", len(fake2.registersCopy()))
	}
	if err := engine.ReconcileVirtualTimers(ctx); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced reconcile error = %v, want VirtualTimeAdvanceInProgress", err)
	}
	if tracker.Poisoned() || len(fake1.registersCopy()) != regsBefore {
		t.Fatalf("fenced reconcile poisoned or mutated timers: poisoned=%v regs=%d", tracker.Poisoned(), len(fake1.registersCopy()))
	}
	if _, err := core.CreateTask(ctx, "proj", "us-central1", "q1", tasksVTTask("blocked", "http://example.test/b", due)); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced CreateTask error = %v, want VirtualTimeAdvanceInProgress", err)
	}
	if _, err := core.GetTask(ctx, "proj", "us-central1", "q1", "blocked"); err == nil {
		t.Fatal("fenced CreateTask mutated store")
	}
	if err := core.DeleteTask(ctx, "proj", "us-central1", "q1", "fenced"); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced DeleteTask error = %v, want VirtualTimeAdvanceInProgress", err)
	}
	if tracker.Poisoned() || len(fake1.registersCopy()) != regsBefore || len(fake1.cancelsCopy()) != 0 {
		t.Fatalf("fenced CRUD poisoned/mutated: poisoned=%v regs=%d cancels=%v",
			tracker.Poisoned(), len(fake1.registersCopy()), fake1.cancelsCopy())
	}
	boundary.ClearSlot(tracker)
	tracker.Close()

	// Once idle, context-aware attach succeeds and reconciles a fresh client.
	if err := engine.setVirtualTimerClientContext(ctx, fake2); err != nil {
		t.Fatalf("idle attach after fence: %v", err)
	}
	if engine.virtualClient() != fake2 {
		t.Fatal("idle attach did not install new client")
	}
	if got := len(fake2.registersCopy()); got != 2 {
		t.Fatalf("idle attach reconcile registers = %d, want 2", got)
	}
}

func TestVirtualTasksWakeUntrackedGuardPoisonsSlot(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()
	core, engine, _, fake, disp := newTasksVTClientCore(t)
	if _, err := core.CreateQueue(ctx, "proj", "us-central1", tasksVTQueue("q1")); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	due := at.Add(time.Minute)
	if _, err := core.CreateTask(ctx, "proj", "us-central1", "q1", tasksVTTask("guarded", "http://example.test/x", due)); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	dispatchID := timerIDForTask("proj", "us-central1", "q1", "guarded", taskTimerKindDispatch, due)
	boundary := virtualtime.NewEffectBoundary()
	engine.SetEffectBoundary(boundary)
	tracker := virtualtime.NewVirtualTaskTracker("S-poison", due)
	boundary.BindSlot(tracker)
	clock.SetGlobalClock(clock.FixedClock{T: due})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	wake := virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S-poison", TimerID: dispatchID, LeaseToken: "lease",
		DueTime: virtualtime.NewTimestamp(due), SlotTime: virtualtime.NewTimestamp(due),
	}
	res, err := engine.HandleVirtualWake(ctx, wake)
	if err != nil {
		t.Fatalf("untracked HandleVirtualWake: %v", err)
	}
	if res.Result != virtualtime.AckIncomplete || !tracker.Poisoned() || tracker.Quiescent() {
		t.Fatalf("untracked wake result=%+v tracker=%+v, want incomplete + poisoned", res, tracker.Snapshot())
	}
	if disp.count() != 0 {
		t.Fatalf("untracked wake reached dispatcher %d times", disp.count())
	}
	boundary.ClearSlot(tracker)
	tracker.Close()

	// A tracked wake on a fresh slot settles quiescently and delivers once.
	tracker2 := virtualtime.NewVirtualTaskTracker("S-ok", due)
	boundary.BindSlot(tracker2)
	var trackedRes virtualtime.WakeResult
	if err := tracker2.TrackKind(ctx, virtualtime.TaskWake, "wake:W2", func(tctx context.Context) error {
		var herr error
		trackedRes, herr = engine.HandleVirtualWake(tctx, virtualtime.WakeEvent{
			WakeID: "W2", SlotID: "S-ok", TimerID: dispatchID, LeaseToken: "lease-2",
			DueTime: virtualtime.NewTimestamp(due), SlotTime: virtualtime.NewTimestamp(due),
		})
		return herr
	}); err != nil {
		t.Fatalf("tracked wake: %v", err)
	}
	if trackedRes.Result != virtualtime.AckOK {
		t.Fatalf("tracked wake result = %+v, want ok", trackedRes)
	}
	if disp.count() != 1 {
		t.Fatalf("tracked wake deliveries = %d, want 1", disp.count())
	}
	if !tracker2.Quiescent() || tracker2.Poisoned() {
		t.Fatalf("tracked wake did not settle quiescently: %+v", tracker2.Snapshot())
	}
	boundary.ClearSlot(tracker2)
	tracker2.Close()
	_ = fake
}

func TestVirtualTasksGuardRejectsUntrackedTimerStateMutation(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()
	core, engine, _, _, _ := newTasksVTClientCore(t)
	if _, err := core.CreateQueue(ctx, "proj", "us-central1", tasksVTQueue("q1")); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	due := at.Add(time.Minute)
	if _, err := core.CreateTask(ctx, "proj", "us-central1", "q1", tasksVTTask("t1", "http://example.test/x", due)); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	dispatchID := timerIDForTask("proj", "us-central1", "q1", "t1", taskTimerKindDispatch, due)
	boundary := virtualtime.NewEffectBoundary()
	engine.SetEffectBoundary(boundary)
	tracker := virtualtime.NewVirtualTaskTracker("S-timer", due)
	boundary.BindSlot(tracker)

	err := engine.forgetTimer(ctx, dispatchID)
	if !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked timer state mutation error = %v, want VirtualTimeIncomplete", err)
	}
	if !tracker.Poisoned() || tracker.Quiescent() || tracker.UntrackedMutations() != 1 {
		t.Fatalf("timer mutation tracker = %+v, want poisoned/non-quiescent with 1 untracked", tracker.Snapshot())
	}
	engine.timerMu.Lock()
	_, tracked := engine.timers[dispatchID]
	engine.timerMu.Unlock()
	if !tracked {
		t.Fatal("rejected timer mutation changed timer tracking")
	}
	boundary.ClearSlot(tracker)
	tracker.Close()
}

func TestVirtualTasksRunDoesNotTickAndNilSwitchesBackToWall(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()
	core, engine, _, fake, disp := newTasksVTClientCore(t)
	if _, err := core.CreateQueue(ctx, "proj", "us-central1", tasksVTQueue("q1")); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	due := at.Add(5 * time.Minute)
	if _, err := core.CreateTask(ctx, "proj", "us-central1", "q1", tasksVTTask("wall", "http://example.test/x", due)); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	dispatchID := timerIDForTask("proj", "us-central1", "q1", "wall", taskTimerKindDispatch, due)
	clock.SetGlobalClock(clock.FixedClock{T: due})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	// Run returns immediately without starting a ticker; TickNow is a no-op.
	engine.Run(ctx)
	engine.TickNow(ctx)
	if disp.count() != 0 {
		t.Fatalf("virtual mode wall path delivered %d times", disp.count())
	}
	res, err := engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: dispatchID, LeaseToken: "lease",
		DueTime: virtualtime.NewTimestamp(due), SlotTime: virtualtime.NewTimestamp(due),
	})
	if err != nil || res.Result != virtualtime.AckOK || disp.count() != 1 {
		t.Fatalf("wake result=%+v err=%v deliveries=%d", res, err, disp.count())
	}

	// Clearing the virtual timer restores wall behavior and stops registering
	// authority timers.
	engine.SetVirtualTimer(nil)
	nextDue := due.Add(time.Minute)
	if _, err := core.CreateTask(ctx, "proj", "us-central1", "q1", tasksVTTask("wall2", "http://example.test/w", nextDue)); err != nil {
		t.Fatalf("CreateTask wall-mode: %v", err)
	}
	regsBefore := len(fake.registersCopy())
	clock.SetGlobalClock(clock.FixedClock{T: nextDue})
	engine.TickNow(ctx)
	if disp.count() != 2 {
		t.Fatalf("after SetVirtualTimer(nil) TickNow deliveries = %d, want 2", disp.count())
	}
	if got := len(fake.registersCopy()); got != regsBefore {
		t.Fatalf("wall mode registered virtual timers: %d -> %d", regsBefore, got)
	}
}

func TestResetVirtualStateCancelsClearsAndAllowsFreshTimer(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()
	core, engine, mem, fake, _ := newTasksVTClientCore(t)
	if _, err := core.CreateQueue(ctx, "proj", "us-central1", tasksVTQueue("q1")); err != nil {
		t.Fatal(err)
	}
	due := at.Add(5 * time.Minute)
	if _, err := core.CreateTask(ctx, "proj", "us-central1", "q1", tasksVTTask("t1", "http://example.test/x", due)); err != nil {
		t.Fatal(err)
	}
	firstRegs := fake.registersCopy()
	fake.cancelErr = errors.New("injected cancel failure")
	if err := engine.ResetVirtualState(ctx); err == nil {
		t.Fatal("ResetVirtualState with cancel failure returned nil")
	}
	engine.timerMu.Lock()
	remain := len(engine.timers)
	engine.timerMu.Unlock()
	if remain != 2 || len(fake.cancelsCopy()) != 0 {
		t.Fatalf("failed reset state timers=%d cancels=%v", remain, fake.cancelsCopy())
	}
	fake.cancelErr = nil
	if err := core.ResetVirtualState(ctx); err != nil {
		t.Fatalf("ResetVirtualState: %v", err)
	}
	if got := len(fake.cancelsCopy()); got != 2 {
		t.Fatalf("cancels = %d, want 2", got)
	}
	engine.timerMu.Lock()
	tm, tt := len(engine.timers), len(engine.taskTimers)
	engine.timerMu.Unlock()
	engine.mu.Lock()
	qs := len(engine.queues)
	engine.mu.Unlock()
	if tm != 0 || tt != 0 || qs != 0 {
		t.Fatalf("reset left timers=%d taskTimers=%d queues=%d", tm, tt, qs)
	}
	if err := mem.DeleteTask(ctx, "proj", "us-central1", "q1", "t1"); err != nil {
		t.Fatal(err)
	}
	if _, err := core.CreateTask(ctx, "proj", "us-central1", "q1", tasksVTTask("t1", "http://example.test/x", due)); err != nil {
		t.Fatalf("recreate task: %v", err)
	}
	regs := fake.registersCopy()
	if len(regs) != len(firstRegs)+2 || regs[len(firstRegs)].IdempotencyKey == firstRegs[0].IdempotencyKey {
		t.Fatalf("recreated timers = %+v, want fresh keys", regs)
	}
}
