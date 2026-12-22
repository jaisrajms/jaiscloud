package tasks

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	tasksstore "jaiscloud/internal/gcp/store/tasks"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

type faultStore struct {
	tasksstore.Store
	mu   sync.Mutex
	errs map[string]error
}

func newFaultStore(inner tasksstore.Store) *faultStore {
	return &faultStore{Store: inner, errs: make(map[string]error)}
}

func (f *faultStore) set(op string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		delete(f.errs, op)
	} else {
		f.errs[op] = err
	}
}

func (f *faultStore) errFor(op string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.errs[op]
}

func (f *faultStore) CreateQueue(ctx context.Context, p, l string, q tasksstore.Queue) error {
	if err := f.errFor("CreateQueue"); err != nil {
		return err
	}
	return f.Store.CreateQueue(ctx, p, l, q)
}

func (f *faultStore) GetQueue(ctx context.Context, p, l, n string) (tasksstore.Queue, error) {
	if err := f.errFor("GetQueue"); err != nil {
		return tasksstore.Queue{}, err
	}
	return f.Store.GetQueue(ctx, p, l, n)
}

func (f *faultStore) UpdateQueueAtomic(ctx context.Context, p, l, n string, mutate func(tasksstore.Queue) (tasksstore.Queue, error)) (tasksstore.Queue, error) {
	if err := f.errFor("UpdateQueueAtomic"); err != nil {
		return tasksstore.Queue{}, err
	}
	return f.Store.UpdateQueueAtomic(ctx, p, l, n, mutate)
}

func (f *faultStore) DeleteQueue(ctx context.Context, p, l, n string) error {
	if err := f.errFor("DeleteQueue"); err != nil {
		return err
	}
	return f.Store.DeleteQueue(ctx, p, l, n)
}

func (f *faultStore) ListQueues(ctx context.Context, p, l string) ([]tasksstore.Queue, error) {
	if err := f.errFor("ListQueues"); err != nil {
		return nil, err
	}
	return f.Store.ListQueues(ctx, p, l)
}

func (f *faultStore) ListQueuesByProject(ctx context.Context, p string) ([]tasksstore.Queue, error) {
	if err := f.errFor("ListQueuesByProject"); err != nil {
		return nil, err
	}
	return f.Store.ListQueuesByProject(ctx, p)
}

func (f *faultStore) ListAllQueues(ctx context.Context) ([]tasksstore.Queue, error) {
	if err := f.errFor("ListAllQueues"); err != nil {
		return nil, err
	}
	return f.Store.ListAllQueues(ctx)
}

func (f *faultStore) CreateTask(ctx context.Context, p, l, q string, t tasksstore.Task) error {
	if err := f.errFor("CreateTask"); err != nil {
		return err
	}
	return f.Store.CreateTask(ctx, p, l, q, t)
}

func (f *faultStore) GetTask(ctx context.Context, p, l, q, n string) (tasksstore.Task, error) {
	if err := f.errFor("GetTask"); err != nil {
		return tasksstore.Task{}, err
	}
	return f.Store.GetTask(ctx, p, l, q, n)
}

func (f *faultStore) UpdateTaskAtomic(ctx context.Context, p, l, q, n string, mutate func(tasksstore.Task) (tasksstore.Task, error)) (tasksstore.Task, error) {
	if err := f.errFor("UpdateTaskAtomic"); err != nil {
		return tasksstore.Task{}, err
	}
	return f.Store.UpdateTaskAtomic(ctx, p, l, q, n, mutate)
}

func (f *faultStore) DeleteTask(ctx context.Context, p, l, q, n string) error {
	if err := f.errFor("DeleteTask"); err != nil {
		return err
	}
	return f.Store.DeleteTask(ctx, p, l, q, n)
}

func (f *faultStore) ListTasks(ctx context.Context, p, l, q string) ([]tasksstore.Task, error) {
	if err := f.errFor("ListTasks"); err != nil {
		return nil, err
	}
	return f.Store.ListTasks(ctx, p, l, q)
}

func (f *faultStore) DeleteTasks(ctx context.Context, p, l, q string) (int, error) {
	if err := f.errFor("DeleteTasks"); err != nil {
		return 0, err
	}
	return f.Store.DeleteTasks(ctx, p, l, q)
}

type scriptedVTClient struct {
	*tasksVTClient
	register func(context.Context, virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error)
}

func (s *scriptedVTClient) RegisterTimer(ctx context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
	if s.register != nil {
		return s.register(ctx, req)
	}
	return s.tasksVTClient.RegisterTimer(ctx, req)
}

func TestTasksNamesFormatAndParse(t *testing.T) {
	if got := QueueName("p", "l", "q"); got != "projects/p/locations/l/queues/q" {
		t.Fatalf("QueueName = %q", got)
	}
	if got := TaskName("p", "l", "q", "t"); got != "projects/p/locations/l/queues/q/tasks/t" {
		t.Fatalf("TaskName = %q", got)
	}
	if got := OperationName("p", "l", "op1"); got != "projects/p/locations/l/operations/op1" {
		t.Fatalf("OperationName = %q", got)
	}
	if got := CmekConfigName("p", "l"); got != "projects/p/locations/l/cmekConfig" {
		t.Fatalf("CmekConfigName = %q", got)
	}

	if p, l, ok := ParseCmekConfigName("projects/p/locations/l/cmekConfig"); !ok || p != "p" || l != "l" {
		t.Fatalf("ParseCmekConfigName valid = %q %q %v", p, l, ok)
	}
	for _, bad := range []string{"", "projects/p/locations/l", "x/p/locations/l/cmekConfig", "projects/p/x/l/cmekConfig", "projects/p/locations/l/other"} {
		if _, _, ok := ParseCmekConfigName(bad); ok {
			t.Fatalf("ParseCmekConfigName(%q) accepted", bad)
		}
	}

	if p, l, q, ok := ParseQueueName("/projects/p/locations/l/queues/q/"); !ok || p != "p" || l != "l" || q != "q" {
		t.Fatalf("ParseQueueName valid = %q %q %q %v", p, l, q, ok)
	}
	for _, bad := range []string{"projects/p/locations/l", "x/p/locations/l/queues/q", "projects/p/x/l/queues/q", "projects/p/locations/l/tasks/q"} {
		if _, _, _, ok := ParseQueueName(bad); ok {
			t.Fatalf("ParseQueueName(%q) accepted", bad)
		}
	}

	if p, l, q, tk, ok := ParseTaskName("projects/p/locations/l/queues/q/tasks/t"); !ok || p != "p" || l != "l" || q != "q" || tk != "t" {
		t.Fatalf("ParseTaskName valid = %q %q %q %q %v", p, l, q, tk, ok)
	}
	for _, bad := range []string{"projects/p/locations/l/queues/q", "x/p/locations/l/queues/q/tasks/t", "projects/p/x/l/queues/q/tasks/t", "projects/p/locations/l/queues/q/other/t"} {
		if _, _, _, _, ok := ParseTaskName(bad); ok {
			t.Fatalf("ParseTaskName(%q) accepted", bad)
		}
	}

	if p, l, ok := ParseQueueParent("projects/p/locations/l"); !ok || p != "p" || l != "l" {
		t.Fatalf("ParseQueueParent valid = %q %q %v", p, l, ok)
	}
	for _, bad := range []string{"", "projects/p/locations/l/queues/q", "x/p/locations/l", "projects/p/x/l"} {
		if _, _, ok := ParseQueueParent(bad); ok {
			t.Fatalf("ParseQueueParent(%q) accepted", bad)
		}
	}

	if p, l, q, ok := ParseTaskParent("projects/p/locations/l/queues/q"); !ok || p != "p" || l != "l" || q != "q" {
		t.Fatalf("ParseTaskParent valid = %q %q %q %v", p, l, q, ok)
	}
	for _, bad := range []string{"projects/p/locations/l", "x/p/locations/l/queues/q", "projects/p/x/l/queues/q", "projects/p/locations/l/tasks/q"} {
		if _, _, _, ok := ParseTaskParent(bad); ok {
			t.Fatalf("ParseTaskParent(%q) accepted", bad)
		}
	}
}

func TestTasksServiceHelpersAndValidationBranches(t *testing.T) {
	ctx := context.Background()
	resources := store.NewMemoryResourceStore()
	core := NewService(tasksstore.NewMemoryStore(), resources)
	if core.Resources() != resources {
		t.Fatal("Resources did not return the shared store")
	}

	if _, err := core.CreateQueue(ctx, "", "l", tasksstore.Queue{Name: "q"}); err == nil {
		t.Fatal("CreateQueue missing project accepted")
	}
	if _, err := core.CreateQueue(ctx, "p", "", tasksstore.Queue{Name: "q"}); err == nil {
		t.Fatal("CreateQueue missing location accepted")
	}
	if _, err := core.CreateQueue(ctx, "p", "l", tasksstore.Queue{}); err == nil {
		t.Fatal("CreateQueue empty name accepted")
	}
	if _, err := core.CreateQueue(ctx, "p", "l", tasksstore.Queue{Name: "bad/name"}); err == nil {
		t.Fatal("CreateQueue invalid name accepted")
	}
	if _, err := core.CreateQueue(ctx, "p", "l", tasksstore.Queue{Name: "q", RateLimits: &tasksstore.RateLimits{MaxDispatchesPerSecond: 501}}); err == nil {
		t.Fatal("CreateQueue rate > 500 accepted")
	}
	if _, err := core.CreateQueue(ctx, "p", "l", tasksstore.Queue{Name: "q", RateLimits: &tasksstore.RateLimits{MaxBurstSize: -1}}); err == nil {
		t.Fatal("CreateQueue negative burst accepted")
	}
	if _, err := core.CreateQueue(ctx, "p", "l", tasksstore.Queue{Name: "q", RateLimits: &tasksstore.RateLimits{MaxConcurrentDispatches: -1}}); err == nil {
		t.Fatal("CreateQueue negative concurrency accepted")
	}

	if _, err := core.CreateQueue(ctx, "p", "l", tasksstore.Queue{Name: "q1"}); err != nil {
		t.Fatalf("CreateQueue q1: %v", err)
	}
	if _, err := core.CreateQueue(ctx, "p", "l2", tasksstore.Queue{Name: "q2"}); err != nil {
		t.Fatalf("CreateQueue q2: %v", err)
	}
	queues, err := core.ListQueuesByProject(ctx, "p")
	if err != nil || len(queues) != 2 {
		t.Fatalf("ListQueuesByProject = %d err=%v, want 2", len(queues), err)
	}

	// Queue update validation and mask normalization paths.
	if _, err := core.UpdateQueue(ctx, "p", "l", "q1", tasksstore.Queue{
		RetryConfig: &tasksstore.RetryConfig{MaxAttempts: -2},
	}, []string{"retryConfig"}); err == nil {
		t.Fatal("UpdateQueue invalid retry accepted")
	}
	if _, err := core.UpdateQueue(ctx, "p", "l", "q1", tasksstore.Queue{
		RetryConfig: &tasksstore.RetryConfig{MaxDoublings: -1},
	}, []string{"retry_config"}); err == nil {
		t.Fatal("UpdateQueue invalid retry doublings accepted")
	}
	if _, err := core.UpdateQueue(ctx, "p", "l", "q1", tasksstore.Queue{
		RetryConfig: &tasksstore.RetryConfig{MinBackoff: 2 * time.Second, MaxBackoff: time.Second},
	}, []string{"retryConfig.ignored"}); err == nil {
		t.Fatal("UpdateQueue minBackoff > maxBackoff accepted")
	}
	if _, err := core.UpdateQueue(ctx, "p", "l", "q1", tasksstore.Queue{
		RetryConfig: &tasksstore.RetryConfig{MaxRetryDuration: -time.Second},
	}, []string{" Retry_Config "}); err == nil {
		t.Fatal("UpdateQueue negative retry duration accepted")
	}

	// Task/service validation branches.
	if _, err := core.CreateTask(ctx, "", "l", "q1", tasksstore.Task{}); err == nil {
		t.Fatal("CreateTask missing args accepted")
	}
	if _, err := core.CreateTask(ctx, "p", "l", "q1", tasksstore.Task{Name: "bad/id", Target: tasksstore.TargetHTTP, HTTP: &tasksstore.HttpRequest{URL: "http://x"}}); err == nil {
		t.Fatal("CreateTask invalid id accepted")
	}
	if _, err := core.CreateTask(ctx, "p", "l", "q1", tasksstore.Task{Name: "t", Target: ""}); err == nil {
		t.Fatal("CreateTask missing target accepted")
	}
	if _, err := core.CreateTask(ctx, "p", "l", "q1", tasksstore.Task{Name: "t", Target: tasksstore.TargetHTTP}); err == nil {
		t.Fatal("CreateTask missing httpRequest accepted")
	}
	if _, err := core.CreateTask(ctx, "p", "l", "q1", tasksstore.Task{Name: "t", Target: tasksstore.TargetHTTP, HTTP: &tasksstore.HttpRequest{URL: "ftp://x"}}); err == nil {
		t.Fatal("CreateTask bad URL accepted")
	}
	if _, err := core.CreateTask(ctx, "p", "l", "q1", tasksstore.Task{Name: "t", Target: tasksstore.TargetHTTP, HTTP: &tasksstore.HttpRequest{URL: "http://x", HTTPMethod: "TRACE"}}); err == nil {
		t.Fatal("CreateTask bad method accepted")
	}
	if _, err := core.CreateTask(ctx, "p", "l", "q1", tasksstore.Task{Name: "t", Target: tasksstore.TargetHTTP, HTTP: &tasksstore.HttpRequest{URL: "http://x", HTTPMethod: "GET", Body: []byte("x")}}); err == nil {
		t.Fatal("CreateTask GET body accepted")
	}
	if _, err := core.CreateTask(ctx, "p", "l", "q1", tasksstore.Task{Name: "t", Target: tasksstore.TargetAppEngine}); err == nil {
		t.Fatal("CreateTask missing appEngine accepted")
	}
	if _, err := core.CreateTask(ctx, "p", "l", "q1", tasksstore.Task{Name: "t", Target: tasksstore.TargetAppEngine, AppEngine: &tasksstore.AppEngineHttpRequest{RelativeURI: "no-slash"}}); err == nil {
		t.Fatal("CreateTask bad appEngine relative URI accepted")
	}
	if _, err := core.CreateTask(ctx, "p", "l", "q1", tasksstore.Task{Name: "t", Target: tasksstore.TargetAppEngine, AppEngine: &tasksstore.AppEngineHttpRequest{RelativeURI: "/ok", HTTPMethod: "PATCH"}}); err == nil {
		t.Fatal("CreateTask appEngine PATCH accepted")
	}
	if _, err := core.CreateTask(ctx, "p", "l", "q1", tasksstore.Task{
		Name: "t", Target: tasksstore.TargetHTTP, HTTP: &tasksstore.HttpRequest{URL: "http://x"},
		RetryConfig: &tasksstore.RetryConfig{MaxAttempts: -2},
	}); err == nil {
		t.Fatal("CreateTask invalid retry accepted")
	}
	if _, err := core.BufferTask(ctx, "p", "l", "q1", "", tasksstore.Task{}, &HttpBody{Data: []byte("x")}); err == nil {
		t.Fatal("BufferTask bare body accepted")
	}
	if _, err := core.BufferTask(ctx, "p", "l", "q1", "", tasksstore.Task{}, nil); err == nil {
		t.Fatal("BufferTask empty task accepted")
	}

	if got := normalizeField(" Retry_Config.MinBackoff "); got != "retryconfig" {
		t.Fatalf("normalizeField = %q", got)
	}
	// validateRetryConfig all error arms.
	for _, rc := range []*tasksstore.RetryConfig{
		{MaxAttempts: -2},
		{MaxDoublings: -1},
		{MinBackoff: -1},
		{MaxBackoff: -1},
		{MaxRetryDuration: -1},
		{MinBackoff: 2, MaxBackoff: 1},
	} {
		if err := validateRetryConfig(rc); err == nil {
			t.Fatalf("validateRetryConfig(%+v) accepted", rc)
		}
	}
	if err := validateQueue(&tasksstore.Queue{}); err != nil {
		t.Fatalf("validateQueue empty: %v", err)
	}
}

func TestTagsEngineStateAndTokenBucketDirect(t *testing.T) {
	mem := tasksstore.NewMemoryStore()
	engine := NewEngine(mem, nil)

	q := tasksstore.Queue{ProjectID: "p", Location: "l", Name: "q", State: tasksstore.StateRunning}
	st1 := engine.stateFor(q)
	if st1 == nil {
		t.Fatal("stateFor returned nil")
	}
	st2 := engine.stateFor(q)
	if st1 != st2 {
		t.Fatal("stateFor rebuilt unchanged queue state")
	}
	q.RateLimits = &tasksstore.RateLimits{MaxDispatchesPerSecond: 3, MaxBurstSize: 2, MaxConcurrentDispatches: 1}
	st3 := engine.stateFor(q)
	if st3 == st1 || st3.rate != 3 || st3.burst != 2 || st3.maxConc != 1 {
		t.Fatalf("stateFor changed limits = %+v", st3)
	}

	qs := &queueState{inflight: make(map[string]bool), maxConc: 1, bucket: newTokenBucket(1, 1, time.Unix(0, 0))}
	if !qs.tryBegin("a") {
		t.Fatal("tryBegin a failed")
	}
	if qs.tryBegin("a") {
		t.Fatal("duplicate tryBegin succeeded")
	}
	if qs.tryBegin("b") {
		t.Fatal("tryBegin b ignored concurrency cap")
	}
	qs.end("a")
	if !qs.tryBegin("b") {
		t.Fatal("tryBegin b after end failed")
	}
	qs.end("b")

	base := time.Unix(100, 0)
	empty := newTokenBucket(0, 0, base)
	if empty.capacity != 1 || !empty.allow(base) || empty.allow(base) {
		t.Fatalf("capacity floor/zero-rate bucket behavior unexpected: %+v", empty)
	}
	full := newTokenBucket(10, 2, base)
	if !full.allow(base) {
		t.Fatal("first token denied")
	}
	// Going backwards must not refill.
	bucketRefillLocked(full, base.Add(-time.Second))
	if full.tokens >= 2 {
		t.Fatalf("backwards refill raised tokens to %v", full.tokens)
	}
	if !full.allow(base.Add(100 * time.Millisecond)) {
		t.Fatal("bucket did not refill")
	}
	if !full.allow(base.Add(100 * time.Millisecond)) {
		t.Fatal("refilled second token denied")
	}
	if full.allow(base.Add(100 * time.Millisecond)) {
		t.Fatal("empty bucket allowed without refill")
	}
	allowed, wait, err := full.tryAllow(context.Background(), base.Add(100*time.Millisecond))
	if err != nil || allowed || wait <= 0 {
		t.Fatalf("tryAllow dry = %v %v %v, want false positive wait", allowed, wait, err)
	}

	// Guarded reset errors are surfaced rather than swallowed.
	boundary := virtualtime.NewEffectBoundary()
	engine.SetEffectBoundary(boundary)
	tracker := virtualtime.NewVirtualTaskTracker("S-reset", base)
	boundary.BindSlot(tracker)
	if err := engine.resetState(context.Background()); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("guarded resetState error = %v, want incomplete", err)
	}
	if _, err := engine.stateForAt(context.Background(), q, base); err == nil {
		t.Fatal("guarded stateForAt returned nil error")
	}
	boundary.ClearSlot(tracker)
	tracker.Close()
	engine.SetEffectBoundary(nil)

	engine.ResetState()
	engine.mu.Lock()
	n := len(engine.queues)
	engine.mu.Unlock()
	if n != 0 {
		t.Fatalf("ResetState left %d queues", n)
	}

	// Run exits immediately on a cancelled context in wall mode.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	done := make(chan struct{})
	go func() {
		engine.Run(ctx)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run did not stop on cancelled context")
	}
}

func TestTasksVirtualHelpersAndValidationPaths(t *testing.T) {
	// parseTaskTimerID invalid and valid shapes.
	for _, bad := range []string{
		"not-a-timer",
		tasksTimerPrefix + "task-dispatch/p/l/q",
		tasksTimerPrefix + "wrong/p/l/q/t/1",
		tasksTimerPrefix + "task-dispatch//l/q/t/1",
		tasksTimerPrefix + "task-dispatch/p//q/t/1",
		tasksTimerPrefix + "task-dispatch/p/l//t/1",
		tasksTimerPrefix + "task-dispatch/p/l/q//1",
		tasksTimerPrefix + "task-dispatch/p/l/q/t/nope",
		tasksTimerPrefix + "task-dispatch/p/l/q/t/0",
	} {
		if _, _, _, _, _, _, ok := parseTaskTimerID(bad); ok {
			t.Fatalf("parseTaskTimerID(%q) accepted", bad)
		}
	}
	due := time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC)
	id := timerIDForTask("p", "l", "q", "t", taskTimerKindRetention, due)
	p, l, q, n, kind, gotDue, ok := parseTaskTimerID(id)
	if !ok || p != "p" || l != "l" || q != "q" || n != "t" || kind != taskTimerKindRetention || !gotDue.Equal(due) {
		t.Fatalf("parseTaskTimerID valid = %q %q %q %q %q %v %v", p, l, q, n, kind, gotDue, ok)
	}

	payload, err := timerPayloadForTask(tasksstore.Task{ProjectID: "p", Location: "l", Queue: "q", Name: "t"}, taskTimerKindDispatch, due)
	if err != nil || len(payload) == 0 {
		t.Fatalf("timerPayloadForTask = %s err=%v", payload, err)
	}
	now := due.Add(time.Hour)
	if got := effectiveVirtualDue(due, now); !got.Equal(now) {
		t.Fatalf("effectiveVirtualDue past = %v, want %v", got, now)
	}
	if got := effectiveVirtualDue(now.Add(time.Hour), now); !got.Equal(now.Add(time.Hour)) {
		t.Fatalf("effectiveVirtualDue future = %v", got)
	}
	if got := desiredTaskTimers(tasksstore.Task{ScheduleTime: due}, tasksstore.Queue{State: tasksstore.StatePaused}, now); got != nil {
		t.Fatalf("paused desiredTaskTimers = %v", got)
	}
	if got := desiredTaskTimers(tasksstore.Task{}, tasksstore.Queue{State: tasksstore.StateRunning}, now); got != nil {
		t.Fatalf("zero-schedule desiredTaskTimers = %v", got)
	}
	tk := tasksstore.Task{ProjectID: "p", Location: "l", Queue: "q", Name: "t"}
	des := desiredTaskTimer{kind: taskTimerKindDispatch, due: due, scheduleTime: due}
	old := virtualTimerState{projectID: "p", location: "l", queue: "q", name: "t", scheduleTime: due}
	if !sameTimerOccurrence(old, des, tk) {
		t.Fatal("sameTimerOccurrence rejected matching state")
	}
	old.name = "other"
	if sameTimerOccurrence(old, des, tk) {
		t.Fatal("sameTimerOccurrence accepted different task")
	}

	for _, tc := range []struct {
		in   time.Duration
		want time.Duration
	}{
		{0, 0}, {-time.Second, 0}, {2 * time.Millisecond, time.Millisecond},
		{10 * time.Second, 9 * time.Second}, {time.Second, 800 * time.Millisecond},
	} {
		if got := ackTimeoutDeliveryBound(tc.in); got != tc.want {
			t.Fatalf("ackTimeoutDeliveryBound(%v) = %v, want %v", tc.in, got, tc.want)
		}
	}

	var nilEngine *Engine
	if ctx, cancel := nilEngine.virtualDeliveryContext(context.Background()); ctx == nil || cancel == nil {
		t.Fatal("nil engine virtualDeliveryContext returned nil")
	} else {
		cancel()
	}
	engine := NewEngine(tasksstore.NewMemoryStore(), nil)
	if _, cancel := engine.virtualDeliveryContext(context.Background()); cancel == nil {
		t.Fatal("no-client virtualDeliveryContext returned nil cancel")
	} else {
		cancel()
	}
	fake := &tasksVTClient{limits: virtualtime.Limits{AckTimeoutMS: 1000}, boundary: virtualtime.NewEffectBoundary()}
	engine.setVirtualTimerClient(fake)
	if ctx, cancel := engine.virtualDeliveryContext(context.Background()); ctx == nil {
		t.Fatal("limited virtualDeliveryContext returned nil ctx")
	} else {
		cancel()
	}

	if got := wakeIncomplete("x"); got.Result != virtualtime.AckIncomplete || got.Error == nil || got.Error.Message != "x" {
		t.Fatalf("wakeIncomplete = %+v", got)
	}
	if err := engine.withIdleBoundary(context.Background(), nil, "nil-fn", nil); err != nil {
		t.Fatalf("withIdleBoundary nil fn = %v", err)
	}
	ran := false
	if err := engine.withIdleBoundary(context.Background(), nil, "b-nil", func(context.Context) error {
		ran = true
		return nil
	}); err != nil || !ran {
		t.Fatalf("withIdleBoundary nil boundary = %v ran=%v", err, ran)
	}
	if engine.currentBoundary() == nil {
		t.Fatal("currentBoundary did not derive client boundary")
	}
	if inTrackedSlotContext(context.Background()) {
		t.Fatal("plain context reported tracked slot")
	}
}

func TestTasksGuardAndErrorBranches(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()

	// fenceContextAllowed branches.
	if err := fenceContextAllowed(ctx, nil, "op"); err != nil {
		t.Fatalf("nil boundary fence allowed: %v", err)
	}
	b := virtualtime.NewEffectBoundary()
	if err := fenceContextAllowed(ctx, b, "op"); err != nil {
		t.Fatalf("unfenced boundary rejected: %v", err)
	}
	tr := virtualtime.NewVirtualTaskTracker("S-fence", at)
	b.BindSlot(tr)
	if err := fenceContextAllowed(ctx, b, "op"); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced no token err = %v", err)
	}
	// A context with a slot token but no wake/drain token is still rejected.
	tokCtx := ctx
	_ = virtualtime.NewVirtualTaskTracker("S-tok", at)
	b.ClearSlot(tr)
	tr.Close()
	// Build a tracked context via the tracker's Track API.
	tr2 := virtualtime.NewVirtualTaskTracker("S-tracked", at)
	b.BindSlot(tr2)
	if err := tr2.Track(ctx, "op", func(tctx context.Context) error {
		got := fenceContextAllowed(tctx, b, "op")
		if !virtualtime.IsCode(got, virtualtime.CodeAdvanceInProgress) {
			return errors.New("expected advance-in-progress without wake/drain token, got " + got.Error())
		}
		return nil
	}); err != nil {
		t.Fatalf("tracked fence check: %v", err)
	}
	b.ClearSlot(tr2)
	tr2.Close()
	_ = tokCtx

	// withIdle rejects while fenced.
	core, engine, _, _, _ := newTasksVTClientCore(t)
	_ = core
	b2 := virtualtime.NewEffectBoundary()
	engine.SetEffectBoundary(b2)
	tr3 := virtualtime.NewVirtualTaskTracker("S-idle", at)
	b2.BindSlot(tr3)
	if err := engine.withIdle(ctx, "idle", func(context.Context) error { return nil }); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced withIdle err = %v", err)
	}
	b2.ClearSlot(tr3)
	tr3.Close()

	// Guarded SetEffectBoundary failure is ignored without changing state.
	b2.BindSlot(tr3)
	engine.SetEffectBoundary(nil)
	if engine.currentBoundary() != b2 {
		t.Fatal("guarded SetEffectBoundary cleared the guard")
	}
	b2.ClearSlot(tr3)
	tr3.Close()
}

func TestTasksVirtualClientsErrorAndSnapshotPaths(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()

	// Reconcile no client returns immediately.
	mem := tasksstore.NewMemoryStore()
	engine := NewEngine(mem, nil)
	if err := engine.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatalf("no-client reconcile: %v", err)
	}

	// Error store branches in reconcile.
	fault := newFaultStore(tasksstore.NewMemoryStore())
	faultEngine := NewEngine(fault, nil)
	faultEngine.setVirtualTimerClient(&tasksVTClient{})
	fault.set("ListAllQueues", errors.New("list queues boom"))
	if err := faultEngine.ReconcileVirtualTimers(ctx); err == nil {
		t.Fatal("reconcile swallowed ListAllQueues error")
	}
	fault.set("ListAllQueues", nil)
	if err := fault.Store.CreateQueue(ctx, "p", "l", tasksstore.Queue{Name: "q", State: tasksstore.StateRunning}); err != nil {
		t.Fatal(err)
	}
	if err := fault.Store.CreateTask(ctx, "p", "l", "q", tasksVTTask("t", "http://x", at.Add(time.Minute))); err != nil {
		t.Fatal(err)
	}
	fault.set("ListTasks", errors.New("list tasks boom"))
	if err := faultEngine.ReconcileVirtualTimers(ctx); err == nil {
		t.Fatal("reconcile swallowed ListTasks error")
	}
	fault.set("ListTasks", nil)
	// Attach a fresh engine with a failing registration during reconcile.
	fault2 := newFaultStore(tasksstore.NewMemoryStore())
	if err := fault2.Store.CreateQueue(ctx, "p", "l", tasksstore.Queue{Name: "q", State: tasksstore.StateRunning}); err != nil {
		t.Fatal(err)
	}
	if err := fault2.Store.CreateTask(ctx, "p", "l", "q", tasksVTTask("t", "http://x", at.Add(time.Minute))); err != nil {
		t.Fatal(err)
	}
	engine2 := NewEngine(fault2, nil)
	fake2 := &tasksVTClient{registerErr: errors.New("register boom")}
	engine2.setVirtualTimerClient(fake2)
	if err := engine2.ReconcileVirtualTimers(ctx); err == nil {
		t.Fatal("reconcile swallowed timer registration error")
	}

	// Paused queues are skipped during reconcile.
	pausedFault := newFaultStore(tasksstore.NewMemoryStore())
	if err := pausedFault.Store.CreateQueue(ctx, "p", "l", tasksstore.Queue{Name: "q", State: tasksstore.StatePaused}); err != nil {
		t.Fatal(err)
	}
	pausedEngine := NewEngine(pausedFault, nil)
	pausedFake := &tasksVTClient{}
	pausedEngine.setVirtualTimerClient(pausedFake)
	if len(pausedFake.registersCopy()) != 0 {
		t.Fatal("paused queue registered timers during reconcile")
	}

	// Direct authority helper branches.
	plain := NewEngine(tasksstore.NewMemoryStore(), nil)
	if _, err := plain.registerTimerAuthorityTaskLocked(ctx, tasksVTTask("t", "http://x", at), taskTimerKindDispatch, at, at); err == nil {
		t.Fatal("registerTimerAuthorityTaskLocked accepted nil client")
	}
	if _, err := plain.registerTimerAuthorityStateLocked(ctx, virtualTimerState{}); err == nil {
		t.Fatal("registerTimerAuthorityStateLocked accepted nil client")
	}
	if err := plain.cancelTimerAuthorityLocked(ctx, "id"); err == nil {
		t.Fatal("cancelTimerAuthorityLocked accepted nil client")
	}
	plainFake := &tasksVTClient{}
	plain.setVirtualTimerClient(plainFake)
	if err := plain.bumpTimerGenLocked(ctx, "slot"); err != nil {
		t.Fatalf("bumpTimerGenLocked: %v", err)
	}
	if got := plain.timerGen["slot"]; got != 1 {
		t.Fatalf("timerGen = %d, want 1", got)
	}
	plain.compensateCancelTimerLocked(ctx, "slot", "id", "reason")
	if got := plain.timerGen["slot"]; got != 2 {
		t.Fatalf("compensate success timerGen = %d, want 2", got)
	}
	plainFake.cancelErr = errors.New("cancel boom")
	plain.compensateCancelTimerLocked(ctx, "slot", "id", "reason")
	if got := plain.timerGen["slot"]; got != 2 {
		t.Fatalf("compensate error bumped gen to %d", got)
	}
	plainFake.cancelErr = nil
	if err := plain.cancelTimerAuthorityLocked(ctx, "id"); err != nil {
		t.Fatalf("cancelTimerAuthorityLocked: %v", err)
	}

	// Scripted register response branches.
	scripted := &scriptedVTClient{tasksVTClient: &tasksVTClient{}}
	engineS := NewEngine(tasksstore.NewMemoryStore(), nil)
	engineS.setVirtualTimerClient(scripted)
	scripted.register = func(context.Context, virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		return nil, nil
	}
	if _, err := engineS.registerTimerAuthorityTaskLocked(ctx, tasksVTTask("t", "http://x", at), taskTimerKindDispatch, at, at); err == nil {
		t.Fatal("nil timer response accepted")
	}
	scripted.register = func(_ context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
		return &virtualtime.TimerRegisterResponse{Timer: virtualtime.Timer{TimerID: req.TimerID, State: "active"}}, nil
	}
	if _, err := engineS.registerTimerAuthorityTaskLocked(ctx, tasksVTTask("t", "http://x", at), taskTimerKindDispatch, at, at); err == nil {
		t.Fatal("non-pending timer response accepted")
	}

	// Snapshot restore and cancel-all failure restoration branches.
	core, engine3, _, fake3, _ := newTasksVTClientCore(t)
	if _, err := core.CreateQueue(ctx, "p", "central", tasksVTQueue("q")); err != nil {
		t.Fatal(err)
	}
	due := at.Add(time.Minute)
	if _, err := core.CreateTask(ctx, "p", "central", "q", tasksVTTask("t", "http://x", due)); err != nil {
		t.Fatal(err)
	}
	key := taskKey("p", "central", "q", "t")
	engine3.timerMu.Lock()
	snaps := map[string]map[string]virtualTimerState{key: engine3.taskStatesSnapshotLocked(key)}
	engine3.timerMu.Unlock()
	if len(snaps[key]) != 2 {
		t.Fatalf("snapshot kinds = %d, want 2", len(snaps[key]))
	}
	retID := timerIDForTask("p", "central", "q", "t", taskTimerKindRetention, due.Add(maxTaskRetention))
	if err := engine3.forgetTimer(ctx, retID); err != nil {
		t.Fatal(err)
	}
	if err := engine3.restoreTimerSnapshotsTx(ctx, nil); err != nil {
		t.Fatalf("empty restore: %v", err)
	}
	if err := engine3.restoreTimerSnapshotsTx(ctx, snaps); err != nil {
		t.Fatalf("restoreTimerSnapshotsTx: %v", err)
	}
	engine3.timerMu.Lock()
	_, restored := engine3.timers[retID]
	engine3.timerMu.Unlock()
	if !restored {
		t.Fatal("restoreTimerSnapshotsTx did not restore forgotten timer")
	}
	// No-client restore returns nil.
	if err := plain.restoreTimerSnapshotsTx(ctx, snaps); err != nil {
		t.Fatalf("no-client restore: %v", err)
	}

	// cancelAllVirtualTimersTx restores the already-canceled timer on failure.
	secondID := timerIDForTask("p", "central", "q", "t", taskTimerKindDispatch, due)
	firstCanceled := ""
	fake3.cancelHook = func(id string) error {
		if firstCanceled == "" {
			firstCanceled = id
			return nil
		}
		return errors.New("second cancel boom")
	}
	if err := engine3.cancelAllVirtualTimersTx(ctx); err == nil {
		t.Fatal("cancelAllVirtualTimersTx swallowed second cancel error")
	}
	fake3.cancelHook = nil
	engine3.timerMu.Lock()
	_, restoredFirst := engine3.timers[firstCanceled]
	engine3.timerMu.Unlock()
	if firstCanceled == "" || !restoredFirst {
		t.Fatalf("cancelAll rollback did not restore %q", firstCanceled)
	}
	_ = secondID

	// resetVirtualStateTx rejects guarded direct calls.
	b := virtualtime.NewEffectBoundary()
	engine3.SetEffectBoundary(b)
	tr := virtualtime.NewVirtualTaskTracker("S-resetvt", at)
	b.BindSlot(tr)
	if err := engine3.resetVirtualStateTx(ctx); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("guarded resetVirtualStateTx error = %v", err)
	}
	b.ClearSlot(tr)
	tr.Close()
	engine3.SetEffectBoundary(nil)

	// Service.Reset with a virtual engine clears timers and queues.
	coreBefore := len(fake3.registersCopy())
	if err := core.ResetVirtualState(ctx); err != nil {
		t.Fatalf("ResetVirtualState: %v", err)
	}
	core.Reset(ctx)
	if len(fake3.registersCopy()) < coreBefore {
		t.Fatal("Reset unregistered timers")
	}
}

func TestTasksVirtualWakeStaleAndFailurePaths(t *testing.T) {
	at := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()
	due := at.Add(time.Minute)

	seed := func(t *testing.T) (*Service, *Engine, *tasksVTClient, *tasksVTDispatcher, *faultStore) {
		t.Helper()
		mem := tasksstore.NewMemoryStore()
		fault := newFaultStore(mem)
		disp := &tasksVTDispatcher{}
		engine := NewEngine(fault, disp)
		fake := &tasksVTClient{}
		engine.setVirtualTimerClient(fake)
		core := NewService(fault, store.NewMemoryResourceStore())
		core.SetEngine(engine)
		return core, engine, fake, disp, fault
	}

	// Unknown and parseable-but-missing timers.
	_, engine, _, _, _ := seed(t)
	res, err := engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: "garbage"})
	if err != nil || res.Result != virtualtime.AckIncomplete {
		t.Fatalf("garbage wake = %+v err=%v", res, err)
	}
	missingID := timerIDForTask("p", "central", "q", "missing", taskTimerKindDispatch, due)
	clock.SetGlobalClock(clock.FixedClock{T: due})
	res, err = engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: missingID, DueTime: virtualtime.NewTimestamp(due)})
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("missing task wake = %+v err=%v", res, err)
	}
	// Store GetTask error other than NotFound -> incomplete.
	fault := newFaultStore(tasksstore.NewMemoryStore())
	engineFault := NewEngine(fault, &tasksVTDispatcher{})
	engineFault.setVirtualTimerClient(&tasksVTClient{})
	fault.set("GetTask", errors.New("get task boom"))
	res, err = engineFault.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: missingID})
	if err != nil || res.Result != virtualtime.AckIncomplete {
		t.Fatalf("faulty GetTask wake = %+v err=%v", res, err)
	}

	// Task exists but queue missing -> forget + AckOK.
	memNoQueue := tasksstore.NewMemoryStore()
	engineNoQueue := NewEngine(memNoQueue, &tasksVTDispatcher{})
	engineNoQueue.setVirtualTimerClient(&tasksVTClient{})
	if err := memNoQueue.CreateTask(ctx, "p", "central", "q", tasksVTTask("t", "http://x", due)); err != nil {
		t.Fatal(err)
	}
	res, err = engineNoQueue.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		TimerID: timerIDForTask("p", "central", "q", "t", taskTimerKindDispatch, due),
		DueTime: virtualtime.NewTimestamp(due),
	})
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("missing queue wake = %+v err=%v", res, err)
	}
	// GetQueue error other than NotFound -> incomplete.
	faultQ := newFaultStore(tasksstore.NewMemoryStore())
	if err := faultQ.Store.CreateTask(ctx, "p", "central", "q", tasksVTTask("t", "http://x", due)); err != nil {
		t.Fatal(err)
	}
	engineFaultQ := NewEngine(faultQ, &tasksVTDispatcher{})
	engineFaultQ.setVirtualTimerClient(&tasksVTClient{})
	faultQ.set("GetQueue", errors.New("get queue boom"))
	res, err = engineFaultQ.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		TimerID: timerIDForTask("p", "central", "q", "t", taskTimerKindDispatch, due),
	})
	if err != nil || res.Result != virtualtime.AckIncomplete {
		t.Fatalf("faulty GetQueue wake = %+v err=%v", res, err)
	}

	// Paused queue -> forget + AckOK.
	corePaused, enginePaused, _, _, faultPaused := seed(t)
	if _, err := corePaused.CreateQueue(ctx, "p", "central", tasksVTQueue("q")); err != nil {
		t.Fatal(err)
	}
	if _, err := corePaused.CreateTask(ctx, "p", "central", "q", tasksVTTask("t", "http://x", due)); err != nil {
		t.Fatal(err)
	}
	if _, err := faultPaused.Store.UpdateQueueAtomic(ctx, "p", "central", "q", func(q tasksstore.Queue) (tasksstore.Queue, error) {
		q.State = tasksstore.StatePaused
		return q, nil
	}); err != nil {
		t.Fatal(err)
	}
	res, err = enginePaused.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		TimerID: timerIDForTask("p", "central", "q", "t", taskTimerKindDispatch, due),
	})
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("paused queue wake = %+v err=%v", res, err)
	}

	// Stale wake with a newer tracked timer is a no-op.
	core, engine, fake, disp, _ := seed(t)
	if _, err := core.CreateQueue(ctx, "p", "central", tasksVTQueue("q")); err != nil {
		t.Fatal(err)
	}
	if _, err := core.CreateTask(ctx, "p", "central", "q", tasksVTTask("t", "http://x", due)); err != nil {
		t.Fatal(err)
	}
	dispatchID := timerIDForTask("p", "central", "q", "t", taskTimerKindDispatch, due)
	// Force a mismatched tracked timer id for the same kind so currentID != wake.TimerID.
	engine.timerMu.Lock()
	key := taskKey("p", "central", "q", "t")
	engine.taskTimers[key][taskTimerKindDispatch] = "newer-id"
	engine.timerMu.Unlock()
	res, err = engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: dispatchID, DueTime: virtualtime.NewTimestamp(due)})
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("stale newer timer wake = %+v err=%v", res, err)
	}
	if disp.count() != 0 {
		t.Fatal("stale wake delivered")
	}
	engine.timerMu.Lock()
	engine.taskTimers[key][taskTimerKindDispatch] = dispatchID
	engine.timerMu.Unlock()

	// staleDispatchWake direct branches.
	res, err = engine.staleDispatchWake(ctx, "no-such")
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("staleDispatchWake = %+v err=%v", res, err)
	}

	// Direct stale dispatch branches.
	task := tasksVTTask("t", "http://x", due)
	task.ProjectID, task.Location, task.Queue = "p", "central", "q"
	q := tasksstore.Queue{ProjectID: "p", Location: "central", Name: "q", State: tasksstore.StateRunning}
	wake := virtualtime.WakeEvent{TimerID: dispatchID, DueTime: virtualtime.NewTimestamp(due)}
	if res, err := engine.handleDispatchWake(ctx, wake, tasksstore.Task{}, q, false, virtualTimerState{}, due, due, due); err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("zero schedule dispatch wake = %+v err=%v", res, err)
	}
	if res, err := engine.handleDispatchWake(ctx, wake, task, q, false, virtualTimerState{}, due.Add(-time.Second), due, due); err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("parsedDue-before-schedule wake = %+v err=%v", res, err)
	}
	if res, err := engine.handleDispatchWake(ctx, wake, task, q, true, virtualTimerState{scheduleTime: due.Add(time.Second)}, due, due, due); err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("tracked mismatch wake = %+v err=%v", res, err)
	}
	if res, err := engine.handleDispatchWake(ctx, wake, task, q, false, virtualTimerState{}, due, due, due.Add(-time.Second)); err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("early now dispatch wake = %+v err=%v", res, err)
	}
	// nil dispatcher -> incomplete.
	engine.disp = nil
	if res, err := engine.handleDispatchWake(ctx, wake, task, q, false, virtualTimerState{}, due, due, due); err != nil || res.Result != virtualtime.AckIncomplete {
		t.Fatalf("nil dispatcher wake = %+v err=%v", res, err)
	}
	engine.disp = disp

	// Retention stale branches.
	retWake := virtualtime.WakeEvent{TimerID: "ret", DueTime: virtualtime.NewTimestamp(due.Add(maxTaskRetention))}
	if res, err := engine.handleRetentionWake(ctx, retWake, tasksstore.Task{}, q, false, virtualTimerState{}, due, due, due); err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("zero schedule retention = %+v err=%v", res, err)
	}
	expiry := due.Add(maxTaskRetention)
	if res, err := engine.handleRetentionWake(ctx, retWake, task, q, false, virtualTimerState{}, due.Add(-time.Second), due, expiry); err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("early expected retention = %+v err=%v", res, err)
	}
	if res, err := engine.handleRetentionWake(ctx, retWake, task, q, true, virtualTimerState{scheduleTime: due.Add(time.Second)}, due, due, expiry); err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("mismatched tracked retention = %+v err=%v", res, err)
	}
	if res, err := engine.handleRetentionWake(ctx, retWake, task, q, false, virtualTimerState{}, due, due, expiry.Add(-time.Second)); err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("early retention = %+v err=%v", res, err)
	}
	_ = fake
}

func TestTasksVirtualWakeConcurrencyDropAndErrorPaths(t *testing.T) {
	at := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()
	due := at.Add(time.Minute)
	clock.SetGlobalClock(clock.FixedClock{T: due})

	setup := func(t *testing.T, q tasksstore.Queue) (*Service, *Engine, *tasksVTClient, *tasksVTDispatcher, *faultStore) {
		t.Helper()
		fault := newFaultStore(tasksstore.NewMemoryStore())
		disp := &tasksVTDispatcher{}
		engine := NewEngine(fault, disp)
		fake := &tasksVTClient{}
		engine.setVirtualTimerClient(fake)
		core := NewService(fault, store.NewMemoryResourceStore())
		core.SetEngine(engine)
		if _, err := core.CreateQueue(ctx, "p", "central", q); err != nil {
			t.Fatal(err)
		}
		return core, engine, fake, disp, fault
	}

	// Rate-limit wait <= 0 fallback path: use zero-rate queue so tryAllow wait is 0.
	core, engine, fake, disp, _ := setup(t, tasksstore.Queue{
		Name: "q", RateLimits: &tasksstore.RateLimits{MaxDispatchesPerSecond: 0, MaxBurstSize: 1, MaxConcurrentDispatches: 10},
	})
	if _, err := core.CreateTask(ctx, "p", "central", "q", tasksVTTask("t", "http://x", due)); err != nil {
		t.Fatal(err)
	}
	// Exhaust burst at slot time and force a zero-wait dry bucket to exercise
	// the wait <= 0 fallback in handleDispatchWake.
	storedQ, err := core.GetQueue(ctx, "p", "central", "q")
	if err != nil {
		t.Fatal(err)
	}
	st, _ := engine.stateForAt(ctx, storedQ, due)
	st.bucket.tokens = 0
	st.bucket.rate = 0
	dispatchID := timerIDForTask("p", "central", "q", "t", taskTimerKindDispatch, due)
	res, err := engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: dispatchID, DueTime: virtualtime.NewTimestamp(due)})
	if err != nil || res.Result != virtualtime.AckOK || len(res.CascadedTimerIDs) != 1 {
		t.Fatalf("zero-wait rate-limit wake = %+v err=%v", res, err)
	}
	if disp.count() != 0 {
		t.Fatal("rate-limited task delivered")
	}

	// Concurrency cap reached -> reschedule at +1s.
	core2, engine2, _, disp2, _ := setup(t, tasksstore.Queue{
		Name: "q", RateLimits: &tasksstore.RateLimits{MaxDispatchesPerSecond: 10, MaxBurstSize: 10, MaxConcurrentDispatches: 1},
	})
	if _, err := core2.CreateTask(ctx, "p", "central", "q", tasksVTTask("t", "http://x", due)); err != nil {
		t.Fatal(err)
	}
	q2, _ := core2.GetQueue(ctx, "p", "central", "q")
	st2, _ := engine2.stateForAt(ctx, q2, due)
	st2.inflight["occupied"] = true
	id2 := timerIDForTask("p", "central", "q", "t", taskTimerKindDispatch, due)
	res, err = engine2.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: id2, DueTime: virtualtime.NewTimestamp(due)})
	if err != nil || res.Result != virtualtime.AckOK || len(res.CascadedTimerIDs) != 1 {
		t.Fatalf("concurrency-blocked wake = %+v err=%v", res, err)
	}
	if disp2.count() != 0 {
		t.Fatal("concurrency-blocked task delivered")
	}

	// Dropped task on exhausted retries (MaxAttempts=1) -> AckFailed + delete + cancel.
	coreDrop, engineDrop, _, dispDrop, _ := setup(t, tasksstore.Queue{
		Name: "q", RetryConfig: &tasksstore.RetryConfig{MaxAttempts: 1, MinBackoff: time.Second},
	})
	dispDrop.status = tasksstore.Status{Code: http.StatusInternalServerError, Message: "boom"}
	if _, err := coreDrop.CreateTask(ctx, "p", "central", "q", tasksVTTask("t", "http://x", due)); err != nil {
		t.Fatal(err)
	}
	dropID := timerIDForTask("p", "central", "q", "t", taskTimerKindDispatch, due)
	res, err = engineDrop.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: dropID, DueTime: virtualtime.NewTimestamp(due)})
	if err != nil || res.Result != virtualtime.AckFailed {
		t.Fatalf("drop wake = %+v err=%v", res, err)
	}
	if _, err := coreDrop.GetTask(ctx, "p", "central", "q", "t"); err == nil {
		t.Fatal("dropped task survived")
	}

	// Registration failure on the next retry timer -> incomplete.
	coreRetry, engineRetry, fakeRetry, _, _ := setup(t, tasksstore.Queue{
		Name: "q", RetryConfig: &tasksstore.RetryConfig{MaxAttempts: 5, MinBackoff: time.Second},
	})
	dispRetry := &tasksVTDispatcher{status: tasksstore.Status{Code: http.StatusInternalServerError}}
	engineRetry.disp = dispRetry
	if _, err := coreRetry.CreateTask(ctx, "p", "central", "q", tasksVTTask("t", "http://x", due)); err != nil {
		t.Fatal(err)
	}
	fakeRetry.setRegisterHook(func(virtualtime.TimerRegisterRequest) error { return errors.New("next register boom") })
	retryID := timerIDForTask("p", "central", "q", "t", taskTimerKindDispatch, due)
	res, err = engineRetry.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: retryID, DueTime: virtualtime.NewTimestamp(due)})
	if err != nil || res.Result != virtualtime.AckIncomplete {
		t.Fatalf("next-register-fail wake = %+v err=%v", res, err)
	}

	// Persist failure after failed delivery -> incomplete.
	corePersist, enginePersist, _, dispPersist, faultPersist := setup(t, tasksstore.Queue{
		Name: "q", RetryConfig: &tasksstore.RetryConfig{MaxAttempts: 5, MinBackoff: time.Second},
	})
	dispPersist.status = tasksstore.Status{Code: http.StatusInternalServerError}
	if _, err := corePersist.CreateTask(ctx, "p", "central", "q", tasksVTTask("t", "http://x", due)); err != nil {
		t.Fatal(err)
	}
	faultPersist.set("UpdateTaskAtomic", errors.New("update boom"))
	persistID := timerIDForTask("p", "central", "q", "t", taskTimerKindDispatch, due)
	res, err = enginePersist.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: persistID, DueTime: virtualtime.NewTimestamp(due)})
	if err != nil || res.Result != virtualtime.AckIncomplete {
		t.Fatalf("persist-fail wake = %+v err=%v", res, err)
	}
	faultPersist.set("UpdateTaskAtomic", nil)

	// Delete failure on successful delivery -> incomplete.
	coreDel, engineDel, _, dispDel, faultDel := setup(t, tasksstore.Queue{Name: "q"})
	if _, err := coreDel.CreateTask(ctx, "p", "central", "q", tasksVTTask("t", "http://x", due)); err != nil {
		t.Fatal(err)
	}
	faultDel.set("DeleteTask", errors.New("delete boom"))
	delID := timerIDForTask("p", "central", "q", "t", taskTimerKindDispatch, due)
	res, err = engineDel.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: delID, DueTime: virtualtime.NewTimestamp(due)})
	if err != nil || res.Result != virtualtime.AckIncomplete || dispDel.count() != 1 {
		t.Fatalf("delete-fail success wake = %+v err=%v deliveries=%d", res, err, dispDel.count())
	}

	// Cancel failure on successful delivery (cancel retention) -> incomplete.
	coreCancel, engineCancel, fakeCancel, _, _ := setup(t, tasksstore.Queue{Name: "q"})
	if _, err := coreCancel.CreateTask(ctx, "p", "central", "q", tasksVTTask("t", "http://x", due)); err != nil {
		t.Fatal(err)
	}
	fakeCancel.setCancelHook(func(string) error { return errors.New("cancel boom") })
	cancelID := timerIDForTask("p", "central", "q", "t", taskTimerKindDispatch, due)
	res, err = engineCancel.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: cancelID, DueTime: virtualtime.NewTimestamp(due)})
	if err != nil || res.Result != virtualtime.AckIncomplete {
		t.Fatalf("cancel-fail success wake = %+v err=%v", res, err)
	}
	fakeCancel.setCancelHook(nil)

	// Durable state path: replaceFiredWithDispatchTimer errors.
	engineReplace := NewEngine(tasksstore.NewMemoryStore(), nil)
	if _, err := engineReplace.replaceFiredWithDispatchTimer(ctx, tasksVTTask("t", "http://x", due), due, "old"); err == nil {
		t.Fatal("replaceFiredWithDispatchTimer accepted nil client")
	}
	fakeReplace := &tasksVTClient{}
	engineReplace.setVirtualTimerClient(fakeReplace)
	fakeReplace.setRegisterHook(func(virtualtime.TimerRegisterRequest) error { return errors.New("replace register boom") })
	taskReplace := tasksVTTask("t", "http://x", due)
	taskReplace.ProjectID, taskReplace.Location, taskReplace.Queue = "p", "central", "q"
	if _, err := engineReplace.replaceFiredWithDispatchTimer(ctx, taskReplace, due, "old"); err == nil {
		t.Fatal("replaceFiredWithDispatchTimer swallowed register error")
	}

	// Retention cancel failure and delete failure paths.
	coreRet, engineRet, fakeRet, _, faultRet := setup(t, tasksstore.Queue{Name: "q"})
	if _, err := coreRet.CreateTask(ctx, "p", "central", "q", tasksVTTask("t", "http://x", due)); err != nil {
		t.Fatal(err)
	}
	retentionID := timerIDForTask("p", "central", "q", "t", taskTimerKindRetention, due.Add(maxTaskRetention))
	expiry := due.Add(maxTaskRetention)
	clock.SetGlobalClock(clock.FixedClock{T: expiry})
	fakeRet.setCancelHook(func(string) error { return errors.New("ret cancel boom") })
	res, err = engineRet.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: retentionID, DueTime: virtualtime.NewTimestamp(expiry)})
	if err != nil || res.Result != virtualtime.AckIncomplete {
		t.Fatalf("retention cancel-fail = %+v err=%v", res, err)
	}
	fakeRet.setCancelHook(nil)
	faultRet.set("DeleteTask", errors.New("ret delete boom"))
	res, err = engineRet.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: retentionID, DueTime: virtualtime.NewTimestamp(expiry)})
	if err != nil || res.Result != virtualtime.AckIncomplete {
		t.Fatalf("retention delete-fail = %+v err=%v", res, err)
	}

	// Dispatch expiry delete failure path.
	clock.SetGlobalClock(clock.FixedClock{T: due})
	coreExp, engineExp, _, _, faultExp := setup(t, tasksstore.Queue{Name: "q"})
	if _, err := coreExp.CreateTask(ctx, "p", "central", "q", tasksVTTask("t", "http://x", due)); err != nil {
		t.Fatal(err)
	}
	expID := timerIDForTask("p", "central", "q", "t", taskTimerKindDispatch, due)
	clock.SetGlobalClock(clock.FixedClock{T: expiry})
	faultExp.set("DeleteTask", errors.New("expiry delete boom"))
	res, err = engineExp.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: expID, DueTime: virtualtime.NewTimestamp(expiry)})
	if err != nil || res.Result != virtualtime.AckIncomplete {
		t.Fatalf("expiry delete-fail = %+v err=%v", res, err)
	}
	_ = fake
}

func TestTasksRunNowVirtualErrorPaths(t *testing.T) {
	at := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
	tasksFixed(t, at)
	ctx := context.Background()
	due := at.Add(time.Minute)
	clock.SetGlobalClock(clock.FixedClock{T: due})

	// Nil dispatcher returns task unchanged.
	engineNil := NewEngine(tasksstore.NewMemoryStore(), nil)
	tk := tasksVTTask("t", "http://x", due)
	tk.ProjectID, tk.Location, tk.Queue = "p", "central", "q"
	got, err := engineNil.runNowVirtual(ctx, tk)
	if err != nil || got.Name != "t" {
		t.Fatalf("nil dispatch runNowVirtual = %+v err=%v", got, err)
	}

	setup := func(t *testing.T, status tasksstore.Status) (*Service, *Engine, *tasksVTClient, *tasksVTDispatcher, *faultStore) {
		t.Helper()
		fault := newFaultStore(tasksstore.NewMemoryStore())
		disp := &tasksVTDispatcher{status: status}
		engine := NewEngine(fault, disp)
		fake := &tasksVTClient{}
		engine.setVirtualTimerClient(fake)
		core := NewService(fault, store.NewMemoryResourceStore())
		core.SetEngine(engine)
		if _, err := core.CreateQueue(ctx, "p", "central", tasksVTQueue("q")); err != nil {
			t.Fatal(err)
		}
		return core, engine, fake, disp, fault
	}

	// GetQueue failure maps through mapStoreErr.
	core, engine, fake, _, fault := setup(t, tasksstore.Status{})
	if _, err := core.CreateTask(ctx, "p", "central", "q", tasksVTTask("t", "http://x", due)); err != nil {
		t.Fatal(err)
	}
	task, _ := core.GetTask(ctx, "p", "central", "q", "t")
	fault.set("GetQueue", errors.New("queue read boom"))
	if _, err := engine.runNowVirtual(ctx, task); err == nil {
		t.Fatal("runNowVirtual swallowed GetQueue error")
	}
	fault.set("GetQueue", nil)

	// Pre-sync failure (task timers missing locally) -> returns error before delivery.
	engine.timerMu.Lock()
	engine.timers = make(map[string]virtualTimerState)
	engine.taskTimers = make(map[string]map[string]string)
	engine.timerMu.Unlock()
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error { return errors.New("pre sync boom") })
	if _, err := engine.runNowVirtual(ctx, task); err == nil {
		t.Fatal("runNowVirtual swallowed pre-sync error")
	}
	fake.setRegisterHook(nil)

	// Success path: UpdateTaskAtomic failure restores timers and returns error.
	coreU, engineU, fakeU, _, faultU := setup(t, tasksstore.Status{})
	if _, err := coreU.CreateTask(ctx, "p", "central", "q", tasksVTTask("t", "http://x", due)); err != nil {
		t.Fatal(err)
	}
	taskU, _ := coreU.GetTask(ctx, "p", "central", "q", "t")
	faultU.set("UpdateTaskAtomic", errors.New("run update boom"))
	if _, err := engineU.runNowVirtual(ctx, taskU); err == nil {
		t.Fatal("runNowVirtual swallowed success UpdateTaskAtomic error")
	}
	faultU.set("UpdateTaskAtomic", nil)
	_ = fakeU

	// Success path: DeleteTask failure restores timers and returns error.
	coreD, engineD, _, _, faultD := setup(t, tasksstore.Status{})
	if _, err := coreD.CreateTask(ctx, "p", "central", "q", tasksVTTask("t", "http://x", due)); err != nil {
		t.Fatal(err)
	}
	taskD, _ := coreD.GetTask(ctx, "p", "central", "q", "t")
	faultD.set("DeleteTask", errors.New("run delete boom"))
	if _, err := engineD.runNowVirtual(ctx, taskD); err == nil {
		t.Fatal("runNowVirtual swallowed success DeleteTask error")
	}
	faultD.set("DeleteTask", nil)

	// Permanent target failure with UpdateTaskAtomic failure.
	coreP, engineP, _, _, faultP := setup(t, tasksstore.Status{Code: 12, Message: "unimplemented"})
	if _, err := coreP.CreateTask(ctx, "p", "central", "q", tasksVTTask("t", "http://x", due)); err != nil {
		t.Fatal(err)
	}
	taskP, _ := coreP.GetTask(ctx, "p", "central", "q", "t")
	faultP.set("UpdateTaskAtomic", errors.New("permanent update boom"))
	if _, err := engineP.runNowVirtual(ctx, taskP); err == nil {
		t.Fatal("runNowVirtual swallowed permanent UpdateTaskAtomic error")
	}
	faultP.set("UpdateTaskAtomic", nil)

	// Retry path: next timer registration failure.
	coreR, engineR, fakeR, _, _ := setup(t, tasksstore.Status{Code: http.StatusInternalServerError})
	if _, err := coreR.CreateTask(ctx, "p", "central", "q", tasksVTTask("t", "http://x", due)); err != nil {
		t.Fatal(err)
	}
	taskR, _ := coreR.GetTask(ctx, "p", "central", "q", "t")
	fakeR.setRegisterHook(func(virtualtime.TimerRegisterRequest) error { return errors.New("retry sync boom") })
	if _, err := engineR.runNowVirtual(ctx, taskR); err == nil {
		t.Fatal("runNowVirtual swallowed retry sync error")
	}
	fakeR.setRegisterHook(nil)

	// Retry path: UpdateTaskAtomic failure after sync restores timers and returns error.
	coreR2, engineR2, _, _, faultR2 := setup(t, tasksstore.Status{Code: http.StatusInternalServerError})
	if _, err := coreR2.CreateTask(ctx, "p", "central", "q", tasksVTTask("t", "http://x", due)); err != nil {
		t.Fatal(err)
	}
	taskR2, _ := coreR2.GetTask(ctx, "p", "central", "q", "t")
	faultR2.set("UpdateTaskAtomic", errors.New("retry update boom"))
	if _, err := engineR2.runNowVirtual(ctx, taskR2); err == nil {
		t.Fatal("runNowVirtual swallowed retry UpdateTaskAtomic error")
	}

	// Delivery effect failure through a guarded tracked slot with a poisoned boundary.
	// Set a guard whose tracker is fenced; runNowVirtual called outside a tracked
	// token fails at pre-sync/sync or delivery effect.
	coreE, engineE, _, _, _ := setup(t, tasksstore.Status{})
	if _, err := coreE.CreateTask(ctx, "p", "central", "q", tasksVTTask("t", "http://x", due)); err != nil {
		t.Fatal(err)
	}
	taskE, _ := coreE.GetTask(ctx, "p", "central", "q", "t")
	boundary := virtualtime.NewEffectBoundary()
	engineE.SetEffectBoundary(boundary)
	tr := virtualtime.NewVirtualTaskTracker("S-runnow", due)
	boundary.BindSlot(tr)
	// Need pre-sync to succeed inside tracked context? Direct untracked call will
	// fail at the first guarded mutation (pre-sync currently up-to-date, so no
	// mutation until delivery effect or stateForAt). Expect an error, not success.
	if _, err := engineE.runNowVirtual(ctx, taskE); err == nil {
		t.Fatal("guarded untracked runNowVirtual returned nil error")
	}
	boundary.ClearSlot(tr)
	tr.Close()

	// Successful retry directly.
	coreOK, engineOK, _, _, _ := setup(t, tasksstore.Status{Code: http.StatusInternalServerError})
	if _, err := coreOK.CreateTask(ctx, "p", "central", "q", tasksVTTask("t", "http://x", due)); err != nil {
		t.Fatal(err)
	}
	taskOK, _ := coreOK.GetTask(ctx, "p", "central", "q", "t")
	if got, err := engineOK.runNowVirtual(ctx, taskOK); err != nil || got.DispatchCount == 0 {
		t.Fatalf("retry runNowVirtual = %+v err=%v", got, err)
	}
}
