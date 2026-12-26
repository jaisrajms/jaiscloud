package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	schedstore "jaiscloud/internal/gcp/store/scheduler"
	"jaiscloud/internal/virtualtime"
)

type fakeVirtualTimerClient struct {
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

func (f *fakeVirtualTimerClient) RegisterTimer(_ context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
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

func (f *fakeVirtualTimerClient) CancelTimer(_ context.Context, timerID string) (*virtualtime.TimerCancelResponse, error) {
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

func (f *fakeVirtualTimerClient) Boundary() *virtualtime.EffectBoundary {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.boundary
}

func (f *fakeVirtualTimerClient) EffectiveLimits() virtualtime.Limits {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.limits
}

func (f *fakeVirtualTimerClient) setLimits(l virtualtime.Limits) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.limits = l
}

func (f *fakeVirtualTimerClient) setRegisterHook(fn func(virtualtime.TimerRegisterRequest) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.registerHook = fn
}

func (f *fakeVirtualTimerClient) setCancelHook(fn func(string) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancelHook = fn
}

func (f *fakeVirtualTimerClient) setBoundary(b *virtualtime.EffectBoundary) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.boundary = b
}

func (f *fakeVirtualTimerClient) setRegisterErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.registerErr = err
}

func (f *fakeVirtualTimerClient) registersCopy() []virtualtime.TimerRegisterRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]virtualtime.TimerRegisterRequest, len(f.registers))
	copy(out, f.registers)
	return out
}

func (f *fakeVirtualTimerClient) cancelsCopy() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.cancels))
	copy(out, f.cancels)
	return out
}

func newVirtualCore(t *testing.T) (*Service, *Engine, *fakeVirtualTimerClient) {
	t.Helper()
	mem := schedstore.NewMemoryStore()
	engine := NewEngine(mem, NewRunner(nil))
	fake := &fakeVirtualTimerClient{}
	engine.setVirtualTimerClient(fake)
	core := NewService(mem)
	core.SetEngine(engine)
	return core, engine, fake
}

func httpJob(name string) schedstore.Job {
	return schedstore.Job{
		Name:     name,
		Schedule: "*/5 * * * *",
		TimeZone: "UTC",
		Target:   schedstore.TargetHTTP,
		HTTP:     &schedstore.HttpTarget{URI: "http://example.test/hook", HTTPMethod: "POST", Body: []byte("hi")},
	}
}

func TestVirtualCreateRegistersDeterministicTimer(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	core, _, fake := newVirtualCore(t)
	ctx := context.Background()

	created, err := core.CreateJob(ctx, "proj", "us-central1", httpJob("job-a"))
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	regs := fake.registersCopy()
	if len(regs) != 1 {
		t.Fatalf("registers = %d, want 1", len(regs))
	}
	req := regs[0]
	wantID := timerIDFor("proj", "us-central1", "job-a", created.ScheduleTime)
	if req.TimerID != wantID {
		t.Fatalf("timer_id = %q, want %q", req.TimerID, wantID)
	}
	if !strings.HasPrefix(req.TimerID, "gcp-scheduler/proj/us-central1/job-a/") {
		t.Fatalf("timer_id = %q, want deterministic scheduler prefix", req.TimerID)
	}
	if req.OwnerID != "gcp-cloud-scheduler" {
		t.Fatalf("owner_id = %q, want gcp-cloud-scheduler", req.OwnerID)
	}
	if req.Kind != "scheduler-job" {
		t.Fatalf("kind = %q, want scheduler-job", req.Kind)
	}
	if !req.DueTime.Time.Equal(created.ScheduleTime) {
		t.Fatalf("due_time = %v, want %v", req.DueTime.Time, created.ScheduleTime)
	}
	if req.IdempotencyKey == "" {
		t.Fatalf("idempotency key is empty")
	}
	var payload virtualTimerPayload
	if err := json.Unmarshal(req.Payload, &payload); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if payload.ProjectID != "proj" || payload.Location != "us-central1" || payload.Name != "job-a" {
		t.Fatalf("payload identity = %+v", payload)
	}
	if !payload.ScheduleTime.Equal(created.ScheduleTime) {
		t.Fatalf("payload scheduleTime = %v, want %v", payload.ScheduleTime, created.ScheduleTime)
	}
	if got := fake.cancelsCopy(); len(got) != 0 {
		t.Fatalf("unexpected cancels: %v", got)
	}

	// A second job at the same instant gets its own deterministic id.
	if _, err := core.CreateJob(ctx, "proj", "us-central1", httpJob("job-b")); err != nil {
		t.Fatalf("CreateJob second: %v", err)
	}
	regs = fake.registersCopy()
	if len(regs) != 2 || regs[0].TimerID == regs[1].TimerID {
		t.Fatalf("timer ids not distinct: %v", regs)
	}
}

func TestVirtualUpdateResumePauseDeleteCancelAndReplace(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	core, _, fake := newVirtualCore(t)
	ctx := context.Background()

	created, err := core.CreateJob(ctx, "proj", "us-central1", httpJob("job-a"))
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	first := fake.registersCopy()[0]

	// A no-op update that keeps the same schedule does not churn the timer.
	if _, err := core.UpdateJob(ctx, "proj", "us-central1", created.Name,
		schedstore.Job{Description: "changed"}, []string{"description"}); err != nil {
		t.Fatalf("UpdateJob description: %v", err)
	}
	if regs, cancels := fake.registersCopy(), fake.cancelsCopy(); len(regs) != 1 || len(cancels) != 0 {
		t.Fatalf("no-op update churned timer: regs=%d cancels=%v", len(regs), cancels)
	}

	// Changing the schedule cancels the old timer and registers the new due.
	updated, err := core.UpdateJob(ctx, "proj", "us-central1", created.Name,
		schedstore.Job{Schedule: "*/10 * * * *"}, []string{"schedule"})
	if err != nil {
		t.Fatalf("UpdateJob schedule: %v", err)
	}
	cancels := fake.cancelsCopy()
	if len(cancels) != 1 || cancels[0] != first.TimerID {
		t.Fatalf("cancels after schedule update = %v, want [%s]", cancels, first.TimerID)
	}
	regs := fake.registersCopy()
	if len(regs) != 2 {
		t.Fatalf("registers after schedule update = %d, want 2", len(regs))
	}
	second := regs[1]
	if !second.DueTime.Time.Equal(updated.ScheduleTime) || second.TimerID == first.TimerID {
		t.Fatalf("replacement timer = %+v, scheduleTime = %v", second, updated.ScheduleTime)
	}

	// Pause cancels the active timer; repeated pause does not cancel again.
	paused, err := core.PauseJob(ctx, "proj", "us-central1", created.Name)
	if err != nil || paused.State != schedstore.StatePaused {
		t.Fatalf("PauseJob state=%q err=%v", paused.State, err)
	}
	cancels = fake.cancelsCopy()
	if len(cancels) != 2 || cancels[1] != second.TimerID {
		t.Fatalf("cancels after pause = %v, want second timer canceled", cancels)
	}
	if _, err := core.PauseJob(ctx, "proj", "us-central1", created.Name); err != nil {
		t.Fatalf("repeated PauseJob: %v", err)
	}
	if len(fake.cancelsCopy()) != 2 {
		t.Fatalf("repeated pause issued another cancel: %v", fake.cancelsCopy())
	}

	// Resume recomputes the same due at this frozen instant; the re-registered
	// timer must use a fresh idempotency key after the cancellation.
	resumed, err := core.ResumeJob(ctx, "proj", "us-central1", created.Name)
	if err != nil || resumed.State != schedstore.StateEnabled {
		t.Fatalf("ResumeJob state=%q err=%v", resumed.State, err)
	}
	regs = fake.registersCopy()
	if len(regs) != 3 {
		t.Fatalf("registers after resume = %d, want 3", len(regs))
	}
	third := regs[2]
	if !third.DueTime.Time.Equal(resumed.ScheduleTime) {
		t.Fatalf("resumed timer due = %v, want %v", third.DueTime.Time, resumed.ScheduleTime)
	}
	if third.IdempotencyKey == second.IdempotencyKey {
		t.Fatalf("resume reused idempotency key %q after cancel", third.IdempotencyKey)
	}

	// Delete cancels the resumed timer.
	if err := core.DeleteJob(ctx, "proj", "us-central1", created.Name); err != nil {
		t.Fatalf("DeleteJob: %v", err)
	}
	cancels = fake.cancelsCopy()
	if len(cancels) != 3 || cancels[2] != third.TimerID {
		t.Fatalf("cancels after delete = %v, want third timer canceled", cancels)
	}
}

func TestVirtualDisabledJobDoesNotRegisterTimer(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	core, _, fake := newVirtualCore(t)
	ctx := context.Background()
	mem := schedstore.NewMemoryStore()
	disabled := httpJob("disabled")
	disabled.State = schedstore.StateDisabled
	disabled.ScheduleTime = at.Add(5 * time.Minute)
	if err := mem.CreateJob(ctx, "proj", "us-central1", disabled); err != nil {
		t.Fatalf("seed disabled job: %v", err)
	}
	// Point the core at the seeded store.
	core = NewService(mem)
	core.SetEngine(newEngineWithVT(mem, fake))
	if _, err := core.UpdateJob(ctx, "proj", "us-central1", "disabled",
		schedstore.Job{Description: "still disabled"}, []string{"description"}); err != nil {
		t.Fatalf("UpdateJob disabled: %v", err)
	}
	if regs := fake.registersCopy(); len(regs) != 0 {
		t.Fatalf("disabled job registered %d timers", len(regs))
	}
}

func newEngineWithVT(store schedstore.Store, fake *fakeVirtualTimerClient) *Engine {
	e := NewEngine(store, NewRunner(nil))
	e.setVirtualTimerClient(fake)
	return e
}

func TestVirtualWakeFiresOnceSchedulesNextAndUsesSlotTime(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	ctx := context.Background()
	mem := schedstore.NewMemoryStore()
	var mu sync.Mutex
	var headers []http.Header
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		headers = append(headers, r.Header.Clone())
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	engine := NewEngine(mem, NewRunner(nil))
	fake := &fakeVirtualTimerClient{}
	engine.setVirtualTimerClient(fake)
	core := NewService(mem)
	core.SetEngine(engine)

	job := httpJob("job-a")
	job.HTTP.URI = server.URL
	created, err := core.CreateJob(ctx, "proj", "us-central1", job)
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	due := created.ScheduleTime
	first := fake.registersCopy()[0]

	// Slot time T is the due instant; clock.Now() returns T during the wake.
	clock.SetGlobalClock(clockFixed(due))
	wake := virtualtime.WakeEvent{
		WakeID:     "W1",
		SlotID:     "S1",
		TimerID:    first.TimerID,
		LeaseToken: "lease-1",
		DueTime:    virtualtime.NewTimestamp(due),
		SlotTime:   virtualtime.NewTimestamp(due),
	}
	res, err := engine.HandleVirtualWake(ctx, wake)
	if err != nil {
		t.Fatalf("HandleVirtualWake: %v", err)
	}
	if res.Result != virtualtime.AckOK {
		t.Fatalf("result = %q, want ok (%+v)", res.Result, res.Error)
	}
	mu.Lock()
	if len(headers) != 1 {
		mu.Unlock()
		t.Fatalf("deliveries = %d, want 1", len(headers))
	}
	h := headers[0]
	mu.Unlock()
	if got := h.Get("X-CloudScheduler-ScheduleTime"); got != due.UTC().Format(time.RFC3339) {
		t.Fatalf("X-CloudScheduler-ScheduleTime = %q, want %q", got, due.UTC().Format(time.RFC3339))
	}
	if h.Get("X-CloudScheduler") != "true" || h.Get("X-CloudScheduler-JobName") != JobName("proj", "us-central1", "job-a") {
		t.Fatalf("scheduler headers = %v", h)
	}

	got, err := core.GetJob(ctx, "proj", "us-central1", "job-a")
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if !got.LastAttemptTime.Equal(due) {
		t.Fatalf("lastAttemptTime = %v, want slot time %v", got.LastAttemptTime, due)
	}
	if !got.ScheduleTime.Equal(due.Add(5 * time.Minute)) {
		t.Fatalf("next scheduleTime = %v, want %v", got.ScheduleTime, due.Add(5*time.Minute))
	}
	regs := fake.registersCopy()
	if len(regs) != 2 {
		t.Fatalf("registers = %d, want 2 (create + next)", len(regs))
	}
	next := regs[1]
	if !next.DueTime.Time.Equal(due.Add(5 * time.Minute)) {
		t.Fatalf("next timer due = %v, want %v", next.DueTime.Time, due.Add(5*time.Minute))
	}
	if next.TimerID == first.TimerID {
		t.Fatalf("next timer reused active timer id %q", first.TimerID)
	}
	if len(res.CascadedTimerIDs) != 1 || res.CascadedTimerIDs[0] != next.TimerID {
		t.Fatalf("cascaded timer ids = %v, want [%s]", res.CascadedTimerIDs, next.TimerID)
	}

	// Duplicate wake for the same occurrence is an idempotent no-op.
	dup, err := engine.HandleVirtualWake(ctx, wake)
	if err != nil {
		t.Fatalf("duplicate HandleVirtualWake: %v", err)
	}
	if dup.Result != virtualtime.AckOK {
		t.Fatalf("duplicate result = %q, want ok", dup.Result)
	}
	mu.Lock()
	if len(headers) != 1 {
		mu.Unlock()
		t.Fatalf("duplicate wake delivered again: deliveries = %d", len(headers))
	}
	mu.Unlock()
	if len(fake.registersCopy()) != 2 {
		t.Fatalf("duplicate wake registered an extra timer: %d", len(fake.registersCopy()))
	}
	got, _ = core.GetJob(ctx, "proj", "us-central1", "job-a")
	if !got.ScheduleTime.Equal(due.Add(5 * time.Minute)) {
		t.Fatalf("duplicate wake advanced scheduleTime: %v", got.ScheduleTime)
	}
}

func TestVirtualWakeRetryRegistersFutureTimerAndKeepsHeaderSlot(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	ctx := context.Background()
	mem := schedstore.NewMemoryStore()
	var mu sync.Mutex
	var headers []http.Header
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		headers = append(headers, r.Header.Clone())
		mu.Unlock()
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()
	engine := NewEngine(mem, NewRunner(nil))
	fake := &fakeVirtualTimerClient{}
	engine.setVirtualTimerClient(fake)
	core := NewService(mem)
	core.SetEngine(engine)

	job := schedstore.Job{
		Name:        "retry-job",
		Schedule:    "0 * * * *",
		TimeZone:    "UTC",
		Target:      schedstore.TargetHTTP,
		HTTP:        &schedstore.HttpTarget{URI: server.URL},
		RetryConfig: &schedstore.RetryConfig{RetryCount: 1, MinBackoffDuration: 30 * time.Second},
	}
	created, err := core.CreateJob(ctx, "proj", "us-central1", job)
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	due := created.ScheduleTime
	first := fake.registersCopy()[0]

	clock.SetGlobalClock(clockFixed(due))
	res, err := engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		WakeID:     "W1",
		SlotID:     "S1",
		TimerID:    first.TimerID,
		LeaseToken: "lease-1",
		DueTime:    virtualtime.NewTimestamp(due),
		SlotTime:   virtualtime.NewTimestamp(due),
	})
	if err != nil {
		t.Fatalf("first wake: %v", err)
	}
	if res.Result != virtualtime.AckRetry {
		t.Fatalf("first wake result = %q, want retry (%+v)", res.Result, res.Error)
	}
	regs := fake.registersCopy()
	if len(regs) != 2 {
		t.Fatalf("registers = %d, want 2", len(regs))
	}
	retry := regs[1]
	retryDue := due.Add(30 * time.Second)
	if !retry.DueTime.Time.Equal(retryDue) {
		t.Fatalf("retry timer due = %v, want %v", retry.DueTime.Time, retryDue)
	}
	if len(res.CascadedTimerIDs) != 1 || res.CascadedTimerIDs[0] != retry.TimerID {
		t.Fatalf("retry cascaded ids = %v, want [%s]", res.CascadedTimerIDs, retry.TimerID)
	}
	got, _ := core.GetJob(ctx, "proj", "us-central1", "retry-job")
	if got.Status == nil || got.Status.Code != http.StatusInternalServerError {
		t.Fatalf("status = %+v, want 500", got.Status)
	}
	if !got.ScheduleTime.Equal(retryDue) {
		t.Fatalf("retry scheduleTime = %v, want %v", got.ScheduleTime, retryDue)
	}

	// A duplicate of the first occurrence does not re-deliver or consume the
	// retry attempt.
	clock.SetGlobalClock(clockFixed(due))
	dup, err := engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		WakeID:     "W1-dup",
		SlotID:     "S1",
		TimerID:    first.TimerID,
		LeaseToken: "lease-1",
		DueTime:    virtualtime.NewTimestamp(due),
		SlotTime:   virtualtime.NewTimestamp(due),
	})
	if err != nil || dup.Result != virtualtime.AckOK {
		t.Fatalf("duplicate result=%q err=%v, want ok", dup.Result, err)
	}

	// The retry fires at the retry slot; after retryCount is exhausted the
	// job schedules its next cron slot and reports a failed (non-retry) ack.
	clock.SetGlobalClock(clockFixed(retryDue))
	res2, err := engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		WakeID:     "W2",
		SlotID:     "S2",
		TimerID:    retry.TimerID,
		LeaseToken: "lease-2",
		DueTime:    virtualtime.NewTimestamp(retryDue),
		SlotTime:   virtualtime.NewTimestamp(retryDue),
	})
	if err != nil {
		t.Fatalf("retry wake: %v", err)
	}
	if res2.Result != virtualtime.AckFailed {
		t.Fatalf("retry wake result = %q, want failed (%+v)", res2.Result, res2.Error)
	}
	regs = fake.registersCopy()
	if len(regs) != 3 {
		t.Fatalf("registers = %d, want 3", len(regs))
	}
	if want := due.Add(time.Hour); !regs[2].DueTime.Time.Equal(want) {
		t.Fatalf("post-retry timer due = %v, want %v", regs[2].DueTime.Time, want)
	}
	mu.Lock()
	if len(headers) != 2 {
		mu.Unlock()
		t.Fatalf("deliveries = %d, want 2", len(headers))
	}
	wantSlot := due.UTC().Format(time.RFC3339)
	for i, h := range headers {
		if got := h.Get("X-CloudScheduler-ScheduleTime"); got != wantSlot {
			t.Errorf("attempt %d X-CloudScheduler-ScheduleTime = %q, want %q", i, got, wantSlot)
		}
	}
	mu.Unlock()
}

func TestVirtualPermanentFailureAcksFailedWithoutRetry(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	ctx := context.Background()
	mem := schedstore.NewMemoryStore()
	disp := &countingSchedDispatcher{status: schedstore.Status{Code: 12, Message: "unimplemented"}}
	engine := NewEngine(mem, disp)
	fake := &fakeVirtualTimerClient{}
	engine.setVirtualTimerClient(fake)
	core := NewService(mem)
	core.SetEngine(engine)

	created, err := core.CreateJob(ctx, "proj", "us-central1", schedstore.Job{
		Name:        "appengine-job",
		Schedule:    "* * * * *",
		TimeZone:    "UTC",
		Target:      schedstore.TargetAppEngine,
		AppEngine:   &schedstore.AppEngineTarget{RelativeURI: "/hook"},
		RetryConfig: &schedstore.RetryConfig{RetryCount: 3, MinBackoffDuration: 5 * time.Second},
	})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	due := created.ScheduleTime
	first := fake.registersCopy()[0]
	clock.SetGlobalClock(clockFixed(due))
	res, err := engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		WakeID:     "W1",
		SlotID:     "S1",
		TimerID:    first.TimerID,
		LeaseToken: "lease-1",
		DueTime:    virtualtime.NewTimestamp(due),
		SlotTime:   virtualtime.NewTimestamp(due),
	})
	if err != nil {
		t.Fatalf("wake: %v", err)
	}
	if res.Result != virtualtime.AckFailed {
		t.Fatalf("result = %q, want failed", res.Result)
	}
	if disp.count() != 1 {
		t.Fatalf("deliveries = %d, want 1", disp.count())
	}
	regs := fake.registersCopy()
	if len(regs) != 2 {
		t.Fatalf("registers = %d, want 2", len(regs))
	}
	if want := due.Add(time.Minute); !regs[1].DueTime.Time.Equal(want) {
		t.Fatalf("next timer due = %v, want next cron %v", regs[1].DueTime.Time, want)
	}
}

func TestVirtualWakeIncompleteWhenNextTimerRegistrationFails(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	ctx := context.Background()
	mem := schedstore.NewMemoryStore()
	disp := &countingSchedDispatcher{}
	engine := NewEngine(mem, disp)
	fake := &fakeVirtualTimerClient{}
	engine.setVirtualTimerClient(fake)
	core := NewService(mem)
	core.SetEngine(engine)

	created, err := core.CreateJob(ctx, "proj", "us-central1", httpJob("fail-register"))
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	first := fake.registersCopy()[0]
	fake.setRegisterErr(virtualtime.NewError(virtualtime.CodeUnavailable, "authority unavailable"))
	clock.SetGlobalClock(clockFixed(created.ScheduleTime))
	res, err := engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		WakeID:     "W1",
		SlotID:     "S1",
		TimerID:    first.TimerID,
		LeaseToken: "lease-1",
		DueTime:    virtualtime.NewTimestamp(created.ScheduleTime),
		SlotTime:   virtualtime.NewTimestamp(created.ScheduleTime),
	})
	if err != nil {
		t.Fatalf("HandleVirtualWake: %v", err)
	}
	if res.Result != virtualtime.AckIncomplete || res.Error == nil {
		t.Fatalf("result = %+v, want incomplete with error", res)
	}
	if disp.count() != 1 {
		t.Fatalf("deliveries = %d, want 1", disp.count())
	}
}

func TestVirtualWakeDeliveryIsTrackedEffectAndUntrackedPoisons(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	ctx := context.Background()
	mem := schedstore.NewMemoryStore()
	disp := &countingSchedDispatcher{}
	engine := NewEngine(mem, disp)
	fake := &fakeVirtualTimerClient{}
	engine.setVirtualTimerClient(fake)
	core := NewService(mem)
	core.SetEngine(engine)

	created, err := core.CreateJob(ctx, "proj", "us-central1", httpJob("tracked"))
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	due := created.ScheduleTime
	first := fake.registersCopy()[0]
	clock.SetGlobalClock(clockFixed(due))

	// An untracked delivery attempt while the effect boundary is fenced is
	// rejected as incomplete and does not reach the dispatcher.
	boundary := virtualtime.NewEffectBoundary()
	tracker := virtualtime.NewVirtualTaskTracker("S-poison", due)
	boundary.BindSlot(tracker)
	fake.setBoundary(boundary)
	res, err := engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		WakeID:     "W1",
		SlotID:     "S-poison",
		TimerID:    first.TimerID,
		LeaseToken: "lease-1",
		DueTime:    virtualtime.NewTimestamp(due),
		SlotTime:   virtualtime.NewTimestamp(due),
	})
	if err != nil {
		t.Fatalf("HandleVirtualWake untracked: %v", err)
	}
	if res.Result != virtualtime.AckIncomplete || !tracker.Poisoned() {
		t.Fatalf("untracked wake result=%+v poisoned=%v, want incomplete + poison", res, tracker.Poisoned())
	}
	if disp.count() != 0 {
		t.Fatalf("untracked wake reached dispatcher %d times", disp.count())
	}
	boundary.ClearSlot(tracker)
	tracker.Close()

	// The same wake in a tracked slot context settles (quiescent) and ack ok.
	tracker2 := virtualtime.NewVirtualTaskTracker("S-ok", due)
	boundary2 := virtualtime.NewEffectBoundary()
	boundary2.BindSlot(tracker2)
	fake.setBoundary(boundary2)
	var trackedRes virtualtime.WakeResult
	if err := tracker2.TrackKind(ctx, virtualtime.TaskWake, "wake:W2", func(tctx context.Context) error {
		var herr error
		trackedRes, herr = engine.HandleVirtualWake(tctx, virtualtime.WakeEvent{
			WakeID:     "W2",
			SlotID:     "S-ok",
			TimerID:    first.TimerID,
			LeaseToken: "lease-2",
			DueTime:    virtualtime.NewTimestamp(due),
			SlotTime:   virtualtime.NewTimestamp(due),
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
	boundary2.ClearSlot(tracker2)
	tracker2.Close()
}

func TestVirtualRunDoesNotTickAndNilSwitchesBackToWall(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	ctx := context.Background()
	mem := schedstore.NewMemoryStore()
	disp := &countingSchedDispatcher{}
	engine := NewEngine(mem, disp)
	fake := &fakeVirtualTimerClient{}
	engine.setVirtualTimerClient(fake)
	core := NewService(mem)
	core.SetEngine(engine)

	created, err := core.CreateJob(ctx, "proj", "us-central1", httpJob("wall-fallback"))
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	due := created.ScheduleTime
	first := fake.registersCopy()[0]
	clock.SetGlobalClock(clockFixed(due))

	// Run returns without starting a ticker; TickNow is a no-op.
	engine.Run(ctx)
	engine.TickNow(ctx)
	if disp.count() != 0 {
		t.Fatalf("virtual mode ticked %d times via wall path", disp.count())
	}

	// The wake is the only path that fires in virtual mode.
	res, err := engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		WakeID:     "W1",
		SlotID:     "S1",
		TimerID:    first.TimerID,
		LeaseToken: "lease-1",
		DueTime:    virtualtime.NewTimestamp(due),
		SlotTime:   virtualtime.NewTimestamp(due),
	})
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("wake result=%+v err=%v, want ok", res, err)
	}
	if disp.count() != 1 {
		t.Fatalf("wake deliveries = %d, want 1", disp.count())
	}

	// Clearing the virtual timer restores wall behavior: tick fires the job
	// at its next due time and does not register authority timers.
	engine.SetVirtualTimer(nil)
	clock.SetGlobalClock(clockFixed(due.Add(5 * time.Minute)))
	engine.TickNow(ctx)
	if disp.count() != 2 {
		t.Fatalf("after SetVirtualTimer(nil) TickNow deliveries = %d, want 2", disp.count())
	}
	regsBefore := len(fake.registersCopy())
	clock.SetGlobalClock(clockFixed(due.Add(10 * time.Minute)))
	if _, err := core.CreateJob(ctx, "proj", "us-central1", httpJob("wall-only")); err != nil {
		t.Fatalf("CreateJob wall: %v", err)
	}
	if len(fake.registersCopy()) != regsBefore {
		t.Fatalf("wall mode registered virtual timers")
	}
}

// clockFixed is a tiny adapter so tests can use clock.SetGlobalClock without
// importing clock.FixedClock repeatedly.
type clockFixed time.Time

func (c clockFixed) Now() time.Time { return time.Time(c).UTC() }

func (c clockFixed) String() string { return time.Time(c).UTC().Format(time.RFC3339) }

func TestEngineGuardRejectsUntrackedTimerAndRetryMutations(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	ctx := context.Background()
	mem := schedstore.NewMemoryStore()
	engine := NewEngine(mem, &countingSchedDispatcher{})
	fake := &fakeVirtualTimerClient{}
	engine.setVirtualTimerClient(fake)
	core := NewService(mem)
	core.SetEngine(engine)

	created, err := core.CreateJob(ctx, "proj", "us-central1", httpJob("guard-job"))
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	key := jobTimerKeyOf(created)
	firstID := timerIDFor("proj", "us-central1", "guard-job", created.ScheduleTime)
	regsBefore := len(fake.registersCopy())

	boundary := virtualtime.NewEffectBoundary()
	engine.SetEffectBoundary(boundary)
	if boundary != engine.guard {
		t.Fatal("engine did not install explicit effect boundary")
	}

	// Untracked timer state mutation during a bound slot fence: rejected,
	// poisons the tracker automatically, and leaves engine timer maps untouched.
	tracker := virtualtime.NewVirtualTaskTracker("S-timer", created.ScheduleTime)
	boundary.BindSlot(tracker)
	err = engine.removeFiredTimerLocalLocked(ctx, firstID)
	if !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked timer state mutation error = %v, want VirtualTimeIncomplete", err)
	}
	if !tracker.Poisoned() || tracker.Quiescent() || tracker.UntrackedMutations() != 1 {
		t.Fatalf("timer mutation tracker = %+v, want poisoned/non-quiescent with 1 untracked mutation", tracker.Snapshot())
	}
	if got := len(fake.registersCopy()); got != regsBefore {
		t.Fatalf("rejected timer mutation reached authority: registers %d -> %d", regsBefore, got)
	}
	engine.timerMu.Lock()
	gotID := engine.jobTimers[key]
	_, stillTracked := engine.timers[firstID]
	engine.timerMu.Unlock()
	if gotID != firstID || !stillTracked {
		t.Fatalf("rejected timer mutation changed engine timer state: id=%q tracked=%v", gotID, stillTracked)
	}
	boundary.ClearSlot(tracker)
	tracker.Close()

	// Untracked retry state mutation during a bound slot fence: rejected and
	// poisons without touching retry counters.
	tracker2 := virtualtime.NewVirtualTaskTracker("S-retry", created.ScheduleTime)
	boundary.BindSlot(tracker2)
	_, _, rerr := engine.nextScheduleTime(ctx, created, created.ScheduleTime, schedstore.Status{Code: http.StatusInternalServerError})
	if !virtualtime.IsCode(rerr, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked nextScheduleTime error = %v, want VirtualTimeIncomplete", rerr)
	}
	if !tracker2.Poisoned() || tracker2.Quiescent() || tracker2.UntrackedMutations() != 1 {
		t.Fatalf("retry mutation tracker = %+v, want poisoned/non-quiescent with 1 untracked mutation", tracker2.Snapshot())
	}
	engine.mu.Lock()
	retryLen := len(engine.retry)
	engine.mu.Unlock()
	if retryLen != 0 {
		t.Fatalf("rejected retry mutation changed retry map: len=%d", retryLen)
	}
	boundary.ClearSlot(tracker2)
	tracker2.Close()
}

func TestEngineGuardAcceptsTrackedTimerAndRetryMutations(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	ctx := context.Background()
	mem := schedstore.NewMemoryStore()
	engine := NewEngine(mem, &countingSchedDispatcher{})
	fake := &fakeVirtualTimerClient{}
	engine.setVirtualTimerClient(fake)
	core := NewService(mem)
	core.SetEngine(engine)

	created, err := core.CreateJob(ctx, "proj", "us-central1", schedstore.Job{
		Name:        "tracked-guard",
		Schedule:    "*/5 * * * *",
		TimeZone:    "UTC",
		Target:      schedstore.TargetHTTP,
		HTTP:        &schedstore.HttpTarget{URI: "http://example.test/hook", HTTPMethod: "POST"},
		RetryConfig: &schedstore.RetryConfig{RetryCount: 1, MinBackoffDuration: 30 * time.Second},
	})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	firstID := timerIDFor("proj", "us-central1", "tracked-guard", created.ScheduleTime)
	newDue := created.ScheduleTime.Add(5 * time.Minute)
	updated := created
	updated.ScheduleTime = newDue
	newID := timerIDFor("proj", "us-central1", "tracked-guard", newDue)

	boundary := virtualtime.NewEffectBoundary()
	engine.SetEffectBoundary(boundary)
	tracker := virtualtime.NewVirtualTaskTracker("S-ok", created.ScheduleTime)
	boundary.BindSlot(tracker)
	var next time.Time
	var retried bool
	err = tracker.TrackKind(ctx, virtualtime.TaskWake, "wake:tracked", func(tctx context.Context) error {
		if err := engine.registerVirtualTimer(tctx, updated); err != nil {
			return err
		}
		var nerr error
		next, retried, nerr = engine.nextScheduleTime(tctx, created, created.ScheduleTime, schedstore.Status{Code: http.StatusInternalServerError})
		return nerr
	})
	if err != nil {
		t.Fatalf("tracked timer/retry mutations: %v", err)
	}
	if tracker.Poisoned() || !tracker.Quiescent() || tracker.UntrackedMutations() != 0 {
		t.Fatalf("tracked mutation tracker = %+v, want clean quiescent", tracker.Snapshot())
	}
	if !retried || !next.Equal(created.ScheduleTime.Add(30*time.Second)) {
		t.Fatalf("retry schedule = %v retried=%v, want +30s retried", next, retried)
	}
	engine.timerMu.Lock()
	gotID := engine.jobTimers[jobTimerKeyOf(created)]
	_, hasOld := engine.timers[firstID]
	_, hasNew := engine.timers[newID]
	engine.timerMu.Unlock()
	if gotID != newID || hasOld || !hasNew {
		t.Fatalf("tracked timer state: jobTimer=%q old=%v new=%v", gotID, hasOld, hasNew)
	}
	engine.mu.Lock()
	state, ok := engine.retry[jobTimerKeyOf(created)]
	engine.mu.Unlock()
	if !ok || state.attempts != 1 || !state.scheduledAt.Equal(created.ScheduleTime) {
		t.Fatalf("tracked retry state = %+v ok=%v", state, ok)
	}
	boundary.ClearSlot(tracker)
	tracker.Close()
}

func TestEngineDefaultNilGuardPreservesStateMutations(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	ctx := context.Background()
	mem := schedstore.NewMemoryStore()
	engine := NewEngine(mem, &countingSchedDispatcher{})
	fake := &fakeVirtualTimerClient{}
	engine.setVirtualTimerClient(fake)
	core := NewService(mem)
	core.SetEngine(engine)

	created, err := core.CreateJob(ctx, "proj", "us-central1", schedstore.Job{
		Name:        "nil-guard",
		Schedule:    "*/5 * * * *",
		TimeZone:    "UTC",
		Target:      schedstore.TargetHTTP,
		HTTP:        &schedstore.HttpTarget{URI: "http://example.test/hook", HTTPMethod: "POST"},
		RetryConfig: &schedstore.RetryConfig{RetryCount: 1, MinBackoffDuration: 30 * time.Second},
	})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	if engine.guard != nil {
		t.Fatal("default engine unexpectedly has a guard boundary")
	}
	next, retried, err := engine.nextScheduleTime(ctx, created, created.ScheduleTime, schedstore.Status{Code: http.StatusInternalServerError})
	if err != nil {
		t.Fatalf("nil-guard nextScheduleTime: %v", err)
	}
	if !retried || !next.Equal(created.ScheduleTime.Add(30*time.Second)) {
		t.Fatalf("nil-guard retry schedule = %v retried=%v", next, retried)
	}
	engine.mu.Lock()
	_, ok := engine.retry[jobTimerKeyOf(created)]
	engine.mu.Unlock()
	if !ok {
		t.Fatal("nil-guard retry state not recorded")
	}
}

func TestVirtualCreateTimerFailureRollsBack(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	ctx := context.Background()
	core, engine, fake := newVirtualCore(t)
	inject := errors.New("injected create register failure")
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error { return inject })

	if _, err := core.CreateJob(ctx, "proj", "us-central1", httpJob("create-fail")); !errors.Is(err, inject) {
		t.Fatalf("CreateJob error = %v, want injected failure", err)
	}
	if _, err := core.GetJob(ctx, "proj", "us-central1", "create-fail"); !IsNotFound(err) {
		t.Fatalf("CreateJob failure left job in store: err=%v", err)
	}
	engine.timerMu.Lock()
	timers, jobTimers := len(engine.timers), len(engine.jobTimers)
	engine.timerMu.Unlock()
	if timers != 0 || jobTimers != 0 {
		t.Fatalf("CreateJob failure left timer state: timers=%d jobTimers=%d", timers, jobTimers)
	}
	if len(fake.registersCopy()) != 0 {
		t.Fatalf("failed create recorded registers: %d", len(fake.registersCopy()))
	}
}

func TestVirtualUpdateTimerFailureRollsBackStoreAndTimer(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	ctx := context.Background()
	core, engine, fake := newVirtualCore(t)
	created, err := core.CreateJob(ctx, "proj", "us-central1", httpJob("update-fail"))
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	firstID := timerIDFor("proj", "us-central1", "update-fail", created.ScheduleTime)
	inject := errors.New("injected update register failure")
	newDue := at.Add(10 * time.Minute)
	newID := timerIDFor("proj", "us-central1", "update-fail", newDue)
	fake.setRegisterHook(func(req virtualtime.TimerRegisterRequest) error {
		if req.TimerID == newID {
			return inject
		}
		return nil
	})
	if _, err := core.UpdateJob(ctx, "proj", "us-central1", "update-fail",
		schedstore.Job{Schedule: "*/10 * * * *"}, []string{"schedule"}); !errors.Is(err, inject) {
		t.Fatalf("UpdateJob error = %v, want injected failure", err)
	}
	got, err := core.GetJob(ctx, "proj", "us-central1", "update-fail")
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if got.Schedule != "*/5 * * * *" || !got.ScheduleTime.Equal(created.ScheduleTime) {
		t.Fatalf("UpdateJob failure left store changed: %+v", got)
	}
	engine.timerMu.Lock()
	gotID := engine.jobTimers[jobTimerKeyOf(created)]
	_, oldTracked := engine.timers[firstID]
	_, newTracked := engine.timers[newID]
	engine.timerMu.Unlock()
	if gotID != firstID || !oldTracked || newTracked {
		t.Fatalf("UpdateJob failure changed timer map: id=%q old=%v new=%v", gotID, oldTracked, newTracked)
	}
	if len(fake.cancelsCopy()) != 0 {
		t.Fatalf("register failure canceled previous timer: %v", fake.cancelsCopy())
	}
	// After the failed replacement, the original timer still owns the job and
	// fires normally.
	fake.setRegisterHook(nil)
	disp := &countingSchedDispatcher{}
	engine.SetDispatcher(disp)
	clock.SetGlobalClock(clockFixed(created.ScheduleTime))
	res, err := engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		WakeID:     "W1",
		SlotID:     "S1",
		TimerID:    firstID,
		LeaseToken: "lease-1",
		DueTime:    virtualtime.NewTimestamp(created.ScheduleTime),
		SlotTime:   virtualtime.NewTimestamp(created.ScheduleTime),
	})
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("original timer wake after failed replacement: result=%+v err=%v", res, err)
	}
	if disp.count() != 1 {
		t.Fatalf("original timer deliveries after failed replacement = %d, want 1", disp.count())
	}
}

func TestVirtualUpdateSameTimerIDIgnoresGenerationAndRegisterFailure(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	ctx := context.Background()
	core, engine, fake := newVirtualCore(t)
	created, err := core.CreateJob(ctx, "proj", "us-central1", httpJob("same-id-update"))
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	firstID := timerIDFor("proj", "us-central1", "same-id-update", created.ScheduleTime)
	key := jobTimerKeyOf(created)

	// Simulate a prior compensation having advanced the local generation while
	// the original authority timer remains the active occurrence.
	engine.timerMu.Lock()
	engine.timerGen[key]++
	engine.timerMu.Unlock()

	inject := errors.New("injected register failure")
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error { return inject })
	if _, err := core.UpdateJob(ctx, "proj", "us-central1", created.Name,
		schedstore.Job{Description: "new description"}, []string{"description"}); err != nil {
		t.Fatalf("description-only UpdateJob with same timer id: %v", err)
	}
	if _, err := core.UpdateJob(ctx, "proj", "us-central1", created.Name,
		schedstore.Job{Target: schedstore.TargetHTTP, HTTP: &schedstore.HttpTarget{
			URI: "http://example.test/other", HTTPMethod: "POST",
		}}, []string{"httpTarget"}); err != nil {
		t.Fatalf("target-only UpdateJob with same timer id: %v", err)
	}
	if len(fake.registersCopy()) != 1 {
		t.Fatalf("same-timer-id updates registered timers: %d", len(fake.registersCopy()))
	}
	if len(fake.cancelsCopy()) != 0 {
		t.Fatalf("same-timer-id updates canceled timers: %v", fake.cancelsCopy())
	}
	engine.timerMu.Lock()
	gotID := engine.jobTimers[key]
	_, tracked := engine.timers[firstID]
	engine.timerMu.Unlock()
	if gotID != firstID || !tracked {
		t.Fatalf("same-timer-id update changed timer state: id=%q tracked=%v", gotID, tracked)
	}

	// The old timer still fires the job.
	fake.setRegisterHook(nil)
	disp := &countingSchedDispatcher{}
	engine.SetDispatcher(disp)
	clock.SetGlobalClock(clockFixed(created.ScheduleTime))
	res, err := engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		WakeID:     "W1",
		SlotID:     "S1",
		TimerID:    firstID,
		LeaseToken: "lease-1",
		DueTime:    virtualtime.NewTimestamp(created.ScheduleTime),
		SlotTime:   virtualtime.NewTimestamp(created.ScheduleTime),
	})
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("wake old timer after same-id updates: result=%+v err=%v", res, err)
	}
	if disp.count() != 1 {
		t.Fatalf("same-id update deliveries = %d, want 1", disp.count())
	}
	got, _ := core.GetJob(ctx, "proj", "us-central1", created.Name)
	if !got.ScheduleTime.Equal(created.ScheduleTime.Add(5 * time.Minute)) {
		t.Fatalf("next scheduleTime = %v, want %v", got.ScheduleTime, created.ScheduleTime.Add(5*time.Minute))
	}
}

func TestVirtualUpdateCancelFailureCompensatesAndRollsBack(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	ctx := context.Background()
	core, engine, fake := newVirtualCore(t)
	created, err := core.CreateJob(ctx, "proj", "us-central1", httpJob("update-cancel-fail"))
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	firstID := timerIDFor("proj", "us-central1", "update-cancel-fail", created.ScheduleTime)
	newDue := at.Add(10 * time.Minute)
	newID := timerIDFor("proj", "us-central1", "update-cancel-fail", newDue)
	inject := errors.New("injected cancel failure")
	fake.setCancelHook(func(timerID string) error {
		if timerID == firstID {
			return inject
		}
		return nil
	})
	if _, err := core.UpdateJob(ctx, "proj", "us-central1", "update-cancel-fail",
		schedstore.Job{Schedule: "*/10 * * * *"}, []string{"schedule"}); !errors.Is(err, inject) {
		t.Fatalf("UpdateJob cancel failure error = %v, want injected failure", err)
	}
	got, err := core.GetJob(ctx, "proj", "us-central1", "update-cancel-fail")
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if got.Schedule != "*/5 * * * *" || !got.ScheduleTime.Equal(created.ScheduleTime) {
		t.Fatalf("UpdateJob cancel failure left store changed: %+v", got)
	}
	engine.timerMu.Lock()
	gotID := engine.jobTimers[jobTimerKeyOf(created)]
	_, oldTracked := engine.timers[firstID]
	_, newTracked := engine.timers[newID]
	engine.timerMu.Unlock()
	if gotID != firstID || !oldTracked || newTracked {
		t.Fatalf("UpdateJob cancel failure changed timer map: id=%q old=%v new=%v", gotID, oldTracked, newTracked)
	}
	// The newly registered timer was compensated (canceled) when canceling the
	// old timer failed.
	cancels := fake.cancelsCopy()
	if len(cancels) != 1 || cancels[0] != newID {
		t.Fatalf("compensation cancels = %v, want [%s]", cancels, newID)
	}
	firstNewKey := fake.registersCopy()[1].IdempotencyKey
	fake.setCancelHook(nil)
	if _, err := core.UpdateJob(ctx, "proj", "us-central1", "update-cancel-fail",
		schedstore.Job{Schedule: "*/10 * * * *"}, []string{"schedule"}); err != nil {
		t.Fatalf("UpdateJob retry after compensation: %v", err)
	}
	regs := fake.registersCopy()
	if len(regs) != 3 {
		t.Fatalf("registers after retried update = %d, want 3", len(regs))
	}
	if regs[2].TimerID != newID || regs[2].IdempotencyKey == firstNewKey {
		t.Fatalf("retried update timer = %+v, want new idempotency key than %q", regs[2], firstNewKey)
	}
}

func TestVirtualPauseCancelFailureRollsBackStore(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	ctx := context.Background()
	core, engine, fake := newVirtualCore(t)
	created, err := core.CreateJob(ctx, "proj", "us-central1", httpJob("pause-fail"))
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	firstID := timerIDFor("proj", "us-central1", "pause-fail", created.ScheduleTime)
	inject := errors.New("injected pause cancel failure")
	fake.setCancelHook(func(string) error { return inject })
	if _, err := core.PauseJob(ctx, "proj", "us-central1", "pause-fail"); !errors.Is(err, inject) {
		t.Fatalf("PauseJob error = %v, want injected failure", err)
	}
	got, err := core.GetJob(ctx, "proj", "us-central1", "pause-fail")
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if got.State != schedstore.StateEnabled || !got.ScheduleTime.Equal(created.ScheduleTime) {
		t.Fatalf("PauseJob failure left store changed: state=%q scheduleTime=%v", got.State, got.ScheduleTime)
	}
	engine.timerMu.Lock()
	gotID := engine.jobTimers[jobTimerKeyOf(created)]
	engine.timerMu.Unlock()
	if gotID != firstID {
		t.Fatalf("PauseJob failure changed timer map: id=%q want %q", gotID, firstID)
	}
	if len(fake.cancelsCopy()) != 0 {
		t.Fatalf("failed cancel was recorded: %v", fake.cancelsCopy())
	}
	fake.setCancelHook(nil)
	paused, err := core.PauseJob(ctx, "proj", "us-central1", "pause-fail")
	if err != nil || paused.State != schedstore.StatePaused {
		t.Fatalf("PauseJob after clearing failure: state=%q err=%v", paused.State, err)
	}
}

func TestVirtualResumeRegisterFailureRollsBackStore(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	ctx := context.Background()
	core, engine, fake := newVirtualCore(t)
	created, err := core.CreateJob(ctx, "proj", "us-central1", httpJob("resume-fail"))
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	if _, err := core.PauseJob(ctx, "proj", "us-central1", created.Name); err != nil {
		t.Fatalf("PauseJob: %v", err)
	}
	inject := errors.New("injected resume register failure")
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error { return inject })
	if _, err := core.ResumeJob(ctx, "proj", "us-central1", created.Name); !errors.Is(err, inject) {
		t.Fatalf("ResumeJob error = %v, want injected failure", err)
	}
	got, err := core.GetJob(ctx, "proj", "us-central1", created.Name)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if got.State != schedstore.StatePaused || !got.ScheduleTime.IsZero() || got.Status != nil || !got.LastAttemptTime.IsZero() {
		t.Fatalf("ResumeJob failure left store changed: %+v", got)
	}
	engine.timerMu.Lock()
	_, hasTimer := engine.jobTimers[jobTimerKeyOf(created)]
	engine.timerMu.Unlock()
	if hasTimer {
		t.Fatal("ResumeJob failure left tracked timer")
	}
	fake.setRegisterHook(nil)
	resumed, err := core.ResumeJob(ctx, "proj", "us-central1", created.Name)
	if err != nil || resumed.State != schedstore.StateEnabled || resumed.ScheduleTime.IsZero() {
		t.Fatalf("ResumeJob after clearing failure: state=%q schedule=%v err=%v", resumed.State, resumed.ScheduleTime, err)
	}
}

func TestVirtualDeleteCancelFailureLeavesJobAndTimer(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	ctx := context.Background()
	core, engine, fake := newVirtualCore(t)
	created, err := core.CreateJob(ctx, "proj", "us-central1", httpJob("delete-fail"))
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	firstID := timerIDFor("proj", "us-central1", "delete-fail", created.ScheduleTime)
	inject := errors.New("injected delete cancel failure")
	fake.setCancelHook(func(string) error { return inject })
	if err := core.DeleteJob(ctx, "proj", "us-central1", created.Name); !errors.Is(err, inject) {
		t.Fatalf("DeleteJob error = %v, want injected failure", err)
	}
	got, err := core.GetJob(ctx, "proj", "us-central1", created.Name)
	if err != nil {
		t.Fatalf("DeleteJob failure removed job: %v", err)
	}
	if got.State != schedstore.StateEnabled || !got.ScheduleTime.Equal(created.ScheduleTime) {
		t.Fatalf("DeleteJob failure left store changed: %+v", got)
	}
	engine.timerMu.Lock()
	gotID := engine.jobTimers[jobTimerKeyOf(created)]
	engine.timerMu.Unlock()
	if gotID != firstID {
		t.Fatalf("DeleteJob failure changed timer map: id=%q want %q", gotID, firstID)
	}
	fake.setCancelHook(nil)
	if err := core.DeleteJob(ctx, "proj", "us-central1", created.Name); err != nil {
		t.Fatalf("DeleteJob after clearing failure: %v", err)
	}
	if _, err := core.GetJob(ctx, "proj", "us-central1", created.Name); !IsNotFound(err) {
		t.Fatalf("DeleteJob after clearing failure left job: err=%v", err)
	}
}

func TestVirtualRunTimerFailurePreventsDeliveryAndStateChange(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	ctx := context.Background()
	mem := schedstore.NewMemoryStore()
	disp := &countingSchedDispatcher{}
	engine := NewEngine(mem, disp)
	fake := &fakeVirtualTimerClient{}
	engine.setVirtualTimerClient(fake)
	core := NewService(mem)
	core.SetEngine(engine)

	job := httpJob("run-fail")
	job.ScheduleTime = at.Add(5 * time.Minute)
	job.State = schedstore.StateEnabled
	if err := mem.CreateJob(ctx, "proj", "us-central1", job); err != nil {
		t.Fatalf("seed job: %v", err)
	}
	inject := errors.New("injected run register failure")
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error { return inject })
	if _, err := core.RunJob(ctx, "proj", "us-central1", "run-fail"); !errors.Is(err, inject) {
		t.Fatalf("RunJob error = %v, want injected failure", err)
	}
	got, err := core.GetJob(ctx, "proj", "us-central1", "run-fail")
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if !got.LastAttemptTime.IsZero() || got.Status != nil {
		t.Fatalf("RunJob failure changed job run state: %+v", got)
	}
	if disp.count() != 0 {
		t.Fatalf("RunJob failure delivered %d times", disp.count())
	}
	if len(fake.registersCopy()) != 0 {
		t.Fatalf("RunJob failure registered %d timers", len(fake.registersCopy()))
	}
	fake.setRegisterHook(nil)
	ran, err := core.RunJob(ctx, "proj", "us-central1", "run-fail")
	if err != nil {
		t.Fatalf("RunJob after clearing failure: %v", err)
	}
	if !ran.LastAttemptTime.Equal(at) || disp.count() != 1 || len(fake.registersCopy()) != 1 {
		t.Fatalf("RunJob after clearing failure: attempt=%v deliveries=%d registers=%d",
			ran.LastAttemptTime, disp.count(), len(fake.registersCopy()))
	}
}

func TestVirtualSlowHTTPDeliveryBoundedBelowAckTimeout(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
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

	mem := schedstore.NewMemoryStore()
	engine := NewEngine(mem, NewRunner(nil))
	fake := &fakeVirtualTimerClient{}
	fake.setLimits(virtualtime.Limits{AckTimeoutMS: int(ackTimeout / time.Millisecond)})
	engine.setVirtualTimerClient(fake)
	core := NewService(mem)
	core.SetEngine(engine)

	job := httpJob("slow-target")
	job.HTTP.URI = server.URL
	created, err := core.CreateJob(ctx, "proj", "us-central1", job)
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	due := created.ScheduleTime
	first := fake.registersCopy()[0]
	clock.SetGlobalClock(clockFixed(due))
	start := time.Now()
	res, err := engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		WakeID:     "W1",
		SlotID:     "S1",
		TimerID:    first.TimerID,
		LeaseToken: "lease-1",
		DueTime:    virtualtime.NewTimestamp(due),
		SlotTime:   virtualtime.NewTimestamp(due),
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
		t.Fatalf("slow target blocked %v, want bounded below the %v ack timeout (bound %v)", elapsed, ackTimeout, bound)
	}
	got, _ := core.GetJob(ctx, "proj", "us-central1", "slow-target")
	if got.Status == nil {
		t.Fatal("slow target failure status not recorded")
	}
	if len(fake.registersCopy()) != 2 {
		t.Fatalf("slow target next timer registers = %d, want 2", len(fake.registersCopy()))
	}
}

func TestVirtualReconcilePreExistingEnabledJobFiresWithoutCRUD(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	ctx := context.Background()
	mem := schedstore.NewMemoryStore()
	seeded := httpJob("pre-existing")
	seeded.State = schedstore.StateEnabled
	seeded.ScheduleTime = at.Add(5 * time.Minute)
	if err := mem.CreateJob(ctx, "proj", "us-central1", seeded); err != nil {
		t.Fatalf("seed job: %v", err)
	}
	disp := &countingSchedDispatcher{}
	engine := NewEngine(mem, disp)
	fake := &fakeVirtualTimerClient{}
	engine.setVirtualTimerClient(fake)

	regs := fake.registersCopy()
	if len(regs) != 1 {
		t.Fatalf("startup reconcile registers = %d, want 1", len(regs))
	}
	wantID := timerIDFor("proj", "us-central1", "pre-existing", seeded.ScheduleTime)
	if regs[0].TimerID != wantID || !regs[0].DueTime.Time.Equal(seeded.ScheduleTime) {
		t.Fatalf("reconciled timer = %+v, want id=%s due=%v", regs[0], wantID, seeded.ScheduleTime)
	}
	if err := engine.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatalf("second ReconcileVirtualTimers: %v", err)
	}
	if len(fake.registersCopy()) != 1 {
		t.Fatalf("idempotent reconcile registered extra timers: %d", len(fake.registersCopy()))
	}

	clock.SetGlobalClock(clockFixed(seeded.ScheduleTime))
	res, err := engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		WakeID:     "W1",
		SlotID:     "S1",
		TimerID:    wantID,
		LeaseToken: "lease-1",
		DueTime:    virtualtime.NewTimestamp(seeded.ScheduleTime),
		SlotTime:   virtualtime.NewTimestamp(seeded.ScheduleTime),
	})
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("pre-existing job wake result=%+v err=%v, want ok", res, err)
	}
	if disp.count() != 1 {
		t.Fatalf("pre-existing job deliveries = %d, want 1", disp.count())
	}
	got, _ := mem.GetJob(ctx, "proj", "us-central1", "pre-existing")
	if !got.ScheduleTime.Equal(seeded.ScheduleTime.Add(5 * time.Minute)) {
		t.Fatalf("pre-existing job next scheduleTime = %v, want %v", got.ScheduleTime, seeded.ScheduleTime.Add(5*time.Minute))
	}
}

func TestVirtualWakeRejectsUnknownForeignTimerIDs(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	ctx := context.Background()
	mem := schedstore.NewMemoryStore()
	disp := &countingSchedDispatcher{}
	engine := NewEngine(mem, disp)
	fake := &fakeVirtualTimerClient{}
	engine.setVirtualTimerClient(fake)
	core := NewService(mem)
	core.SetEngine(engine)

	created, err := core.CreateJob(ctx, "proj", "us-central1", httpJob("stale-job"))
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	due := created.ScheduleTime

	for _, id := range []string{"other-owner/timer", "gcp-scheduler/proj/loc/job"} {
		res, err := engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{
			WakeID:     "W-" + id,
			SlotID:     "S1",
			TimerID:    id,
			LeaseToken: "lease",
			DueTime:    virtualtime.NewTimestamp(due),
			SlotTime:   virtualtime.NewTimestamp(due),
		})
		if err != nil {
			t.Fatalf("HandleVirtualWake(%q): %v", id, err)
		}
		if res.Result != virtualtime.AckIncomplete || res.Error == nil {
			t.Fatalf("HandleVirtualWake(%q) result=%+v, want incomplete with error", id, res)
		}
	}

	// A valid scheduler id for a missing job is stale work: no-op ok.
	missingID := timerIDFor("proj", "us-central1", "missing", due)
	res, err := engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		WakeID:     "W-missing",
		SlotID:     "S1",
		TimerID:    missingID,
		LeaseToken: "lease",
		DueTime:    virtualtime.NewTimestamp(due),
		SlotTime:   virtualtime.NewTimestamp(due),
	})
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("missing-job valid scheduler id result=%+v err=%v, want ok", res, err)
	}

	// A valid scheduler id whose due no longer matches the job's current
	// schedule is stale: no-op ok without delivery.
	staleDue := due.Add(-5 * time.Minute)
	staleID := timerIDFor("proj", "us-central1", created.Name, staleDue)
	res, err = engine.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		WakeID:     "W-stale",
		SlotID:     "S1",
		TimerID:    staleID,
		LeaseToken: "lease",
		DueTime:    virtualtime.NewTimestamp(staleDue),
		SlotTime:   virtualtime.NewTimestamp(due),
	})
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("stale valid scheduler id result=%+v err=%v, want ok", res, err)
	}
	if disp.count() != 0 {
		t.Fatalf("unknown/stale wakes delivered %d times", disp.count())
	}
}

func TestVirtualAttachAndReconcileFencedBehavior(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	ctx := context.Background()
	mem := schedstore.NewMemoryStore()
	engine := NewEngine(mem, &countingSchedDispatcher{})
	fake1 := &fakeVirtualTimerClient{}
	engine.setVirtualTimerClient(fake1)

	seeded := httpJob("fenced-reconcile")
	seeded.State = schedstore.StateEnabled
	seeded.ScheduleTime = at.Add(5 * time.Minute)
	if err := mem.CreateJob(ctx, "proj", "us-central1", seeded); err != nil {
		t.Fatalf("seed job: %v", err)
	}

	boundary := virtualtime.NewEffectBoundary()
	engine.SetEffectBoundary(boundary)
	tracker := virtualtime.NewVirtualTaskTracker("S-fence", at)
	boundary.BindSlot(tracker)

	fake2 := &fakeVirtualTimerClient{}
	err := engine.setVirtualTimerClientContext(ctx, fake2)
	if !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced attach error = %v, want VirtualTimeAdvanceInProgress", err)
	}
	if tracker.Poisoned() || tracker.UntrackedMutations() != 0 {
		t.Fatalf("fenced attach tracker state = %+v, want unpoisoned with no untracked mutations", tracker.Snapshot())
	}
	if engine.virtualClient() != fake1 {
		t.Fatal("fenced attach replaced the previous virtual client")
	}
	if len(fake2.registersCopy()) != 0 {
		t.Fatalf("fenced attach registered timers: %d", len(fake2.registersCopy()))
	}

	err = engine.ReconcileVirtualTimers(ctx)
	if !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced reconcile error = %v, want VirtualTimeAdvanceInProgress", err)
	}
	if tracker.Poisoned() {
		t.Fatalf("fenced reconcile poisoned tracker: %+v", tracker.Snapshot())
	}
	if len(fake1.registersCopy()) != 0 {
		t.Fatalf("fenced reconcile mutated timers: %d", len(fake1.registersCopy()))
	}

	// Legacy contextless SetVirtualTimer/SetVirtualTimerContext(nil) must also
	// reject without poisoning or clearing the attached client.
	engine.SetVirtualTimer(nil)
	if err := engine.SetVirtualTimerContext(ctx, nil); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced SetVirtualTimerContext(nil) error = %v, want VirtualTimeAdvanceInProgress", err)
	}
	if tracker.Poisoned() {
		t.Fatalf("fenced contextless attach poisoned tracker: %+v", tracker.Snapshot())
	}
	if engine.virtualClient() != fake1 {
		t.Fatal("fenced contextless attach cleared the existing virtual client")
	}

	boundary.ClearSlot(tracker)
	tracker.Close()

	// A first attach whose new client boundary is already fenced is also
	// rejected without poisoning, leaving the engine unconfigured.
	freshEngine := NewEngine(mem, &countingSchedDispatcher{})
	fake3 := &fakeVirtualTimerClient{}
	fencedBoundary := virtualtime.NewEffectBoundary()
	firstTracker := virtualtime.NewVirtualTaskTracker("S-first-attach", at)
	fencedBoundary.BindSlot(firstTracker)
	fake3.setBoundary(fencedBoundary)
	if err := freshEngine.setVirtualTimerClientContext(ctx, fake3); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced first attach error = %v, want VirtualTimeAdvanceInProgress", err)
	}
	if firstTracker.Poisoned() || firstTracker.UntrackedMutations() != 0 {
		t.Fatalf("fenced first attach poisoned tracker: %+v", firstTracker.Snapshot())
	}
	if freshEngine.virtualClient() != nil || len(fake3.registersCopy()) != 0 {
		t.Fatalf("fenced first attach left state: client=%v registers=%d", freshEngine.virtualClient(), len(fake3.registersCopy()))
	}
	fencedBoundary.ClearSlot(firstTracker)
	firstTracker.Close()

	// Once idle, explicit context-aware attach succeeds and reconciles the
	// pre-existing enabled job's missing timer.
	if err := engine.setVirtualTimerClientContext(ctx, fake2); err != nil {
		t.Fatalf("idle attach after fence: %v", err)
	}
	if engine.virtualClient() != fake2 {
		t.Fatal("idle attach did not install new virtual client")
	}
	regs := fake2.registersCopy()
	if len(regs) != 1 || regs[0].TimerID != timerIDFor("proj", "us-central1", "fenced-reconcile", seeded.ScheduleTime) {
		t.Fatalf("idle attach reconcile registers = %+v", regs)
	}
}

func TestVirtualResetCancellationFailureRestoresAndAborts(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	ctx := context.Background()
	core, engine, fake := newVirtualCore(t)
	a, err := core.CreateJob(ctx, "proj", "us-central1", httpJob("reset-a"))
	if err != nil {
		t.Fatalf("CreateJob a: %v", err)
	}
	b, err := core.CreateJob(ctx, "proj", "us-central1", httpJob("reset-b"))
	if err != nil {
		t.Fatalf("CreateJob b: %v", err)
	}
	firstA := timerIDFor("proj", "us-central1", "reset-a", a.ScheduleTime)
	firstB := timerIDFor("proj", "us-central1", "reset-b", b.ScheduleTime)
	inject := errors.New("injected reset cancel failure")
	fake.setCancelHook(func(timerID string) error {
		if timerID == firstB {
			return inject
		}
		return nil
	})
	core.Reset(ctx)

	// Reset aborted: jobs remain, canceled timer was restored, failed timer was
	// left intact and still tracked.
	if _, err := core.GetJob(ctx, "proj", "us-central1", "reset-a"); err != nil {
		t.Fatalf("reset aborted but job a missing: %v", err)
	}
	if _, err := core.GetJob(ctx, "proj", "us-central1", "reset-b"); err != nil {
		t.Fatalf("reset aborted but job b missing: %v", err)
	}
	cancels := fake.cancelsCopy()
	if len(cancels) != 1 || cancels[0] != firstA {
		t.Fatalf("reset cancels = %v, want only [%s]", cancels, firstA)
	}
	regs := fake.registersCopy()
	if len(regs) != 3 {
		t.Fatalf("reset registers = %d, want 2 creates + 1 restore", len(regs))
	}
	if regs[2].TimerID != firstA || regs[2].IdempotencyKey == regs[0].IdempotencyKey {
		t.Fatalf("restored timer = %+v, want timer %s with fresh key than %q", regs[2], firstA, regs[0].IdempotencyKey)
	}
	engine.timerMu.Lock()
	gotA := engine.jobTimers[jobTimerKeyOf(a)]
	gotB := engine.jobTimers[jobTimerKeyOf(b)]
	_, trackedA := engine.timers[firstA]
	_, trackedB := engine.timers[firstB]
	engine.timerMu.Unlock()
	if gotA != firstA || gotB != firstB || !trackedA || !trackedB {
		t.Fatalf("timer maps after aborted reset: A=%q(%v) B=%q(%v)", gotA, trackedA, gotB, trackedB)
	}

	// Clearing the injected failure lets Reset complete cleanly.
	fake.setCancelHook(nil)
	core.Reset(ctx)
	if _, err := core.GetJob(ctx, "proj", "us-central1", "reset-a"); !IsNotFound(err) {
		t.Fatalf("successful reset left job a: %v", err)
	}
	engine.timerMu.Lock()
	timers, jobTimers := len(engine.timers), len(engine.jobTimers)
	engine.timerMu.Unlock()
	if timers != 0 || jobTimers != 0 {
		t.Fatalf("successful reset left timer state: timers=%d jobTimers=%d", timers, jobTimers)
	}
}

func TestVirtualReconcileAtomicWithConcurrentSlotFence(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	ctx := context.Background()
	mem := schedstore.NewMemoryStore()
	first := httpJob("atomic-a")
	first.State = schedstore.StateEnabled
	first.ScheduleTime = at.Add(5 * time.Minute)
	second := httpJob("atomic-b")
	second.State = schedstore.StateEnabled
	second.ScheduleTime = at.Add(10 * time.Minute)
	if err := mem.CreateJob(ctx, "proj", "us-central1", first); err != nil {
		t.Fatalf("seed first job: %v", err)
	}
	if err := mem.CreateJob(ctx, "proj", "us-central1", second); err != nil {
		t.Fatalf("seed second job: %v", err)
	}

	engine := NewEngine(mem, &countingSchedDispatcher{})
	boundary := virtualtime.NewEffectBoundary()
	engine.SetEffectBoundary(boundary)
	tracker := virtualtime.NewVirtualTaskTracker("S-atomic", at)

	fake := &fakeVirtualTimerClient{}
	var hookOnce sync.Once
	var bindCompletedDuringIdle atomic.Bool
	bindDone := make(chan struct{})
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
		hookOnce.Do(func() {
			go func() {
				boundary.BindSlot(tracker)
				close(bindDone)
			}()
			// Give BindSlot a chance to acquire; with the idle reservation held
			// it must wait until the entire multi-job reconcile completes.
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
	regs := fake.registersCopy()
	if len(regs) != 2 {
		t.Fatalf("atomic reconcile registers = %d, want both jobs (2)", len(regs))
	}
	if want := timerIDFor("proj", "us-central1", "atomic-a", first.ScheduleTime); regs[0].TimerID != want {
		t.Fatalf("first reconciled timer = %q, want %q", regs[0].TimerID, want)
	}
	if want := timerIDFor("proj", "us-central1", "atomic-b", second.ScheduleTime); regs[1].TimerID != want {
		t.Fatalf("second reconciled timer = %q, want %q", regs[1].TimerID, want)
	}

	boundary.ClearSlot(tracker)
	tracker.Close()

	// Retrying reconciliation after the fence clears is an idempotent no-op.
	if err := engine.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatalf("reconcile retry after fence clear: %v", err)
	}
	if got := len(fake.registersCopy()); got != 2 {
		t.Fatalf("reconcile retry after fence clear registered %d timers, want 2", got)
	}
}

func TestVirtualIdleTimerSyncFencedReturnsAdvanceWithoutPoison(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	ctx := context.Background()
	core, engine, fake := newVirtualCore(t)
	created, err := core.CreateJob(ctx, "proj", "us-central1", httpJob("fenced-sync"))
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	firstID := timerIDFor("proj", "us-central1", "fenced-sync", created.ScheduleTime)
	regsBefore := len(fake.registersCopy())

	boundary := virtualtime.NewEffectBoundary()
	engine.SetEffectBoundary(boundary)
	tracker := virtualtime.NewVirtualTaskTracker("S-sync", created.ScheduleTime)
	boundary.BindSlot(tracker)

	updated := created
	updated.ScheduleTime = created.ScheduleTime.Add(5 * time.Minute)
	if err := engine.registerVirtualTimer(ctx, updated); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced idle registerVirtualTimer error = %v, want VirtualTimeAdvanceInProgress", err)
	}
	if err := engine.cancelVirtualTimer(ctx, "proj", "us-central1", "fenced-sync"); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced idle cancelVirtualTimer error = %v, want VirtualTimeAdvanceInProgress", err)
	}
	if tracker.Poisoned() || tracker.UntrackedMutations() != 0 {
		t.Fatalf("fenced idle sync poisoned tracker: %+v", tracker.Snapshot())
	}
	if len(fake.registersCopy()) != regsBefore || len(fake.cancelsCopy()) != 0 {
		t.Fatalf("fenced idle sync reached authority: registers=%d cancels=%v",
			len(fake.registersCopy()), fake.cancelsCopy())
	}
	engine.timerMu.Lock()
	gotID := engine.jobTimers[jobTimerKeyOf(created)]
	_, tracked := engine.timers[firstID]
	engine.timerMu.Unlock()
	if gotID != firstID || !tracked {
		t.Fatalf("fenced idle sync changed timer state: id=%q tracked=%v", gotID, tracked)
	}

	boundary.ClearSlot(tracker)
	tracker.Close()
	if err := engine.cancelVirtualTimer(ctx, "proj", "us-central1", "fenced-sync"); err != nil {
		t.Fatalf("idle cancel after fence clear: %v", err)
	}
}

func TestResetVirtualStateCancelsClearsAndAllowsFreshTimer(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixedClock(t, at)
	ctx := context.Background()
	core, engine, fake := newVirtualCore(t)
	created, err := core.CreateJob(ctx, "proj", "us-central1", httpJob("reset-job"))
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("initial registers = %d, want 1", got)
	}
	firstKey := fake.registersCopy()[0].IdempotencyKey
	fake.cancelErr = errors.New("injected cancel failure")
	if err := engine.ResetVirtualState(ctx); err == nil {
		t.Fatal("ResetVirtualState with cancel failure returned nil")
	}
	if got := len(fake.cancelsCopy()); got != 0 {
		t.Fatalf("partial cancels = %v, want none", fake.cancelsCopy())
	}
	engine.timerMu.Lock()
	remaining := len(engine.jobTimers)
	engine.timerMu.Unlock()
	if remaining != 1 {
		t.Fatalf("failed reset dropped local timer tracking: %d", remaining)
	}
	fake.cancelErr = nil
	if err := core.ResetVirtualState(ctx); err != nil {
		t.Fatalf("ResetVirtualState: %v", err)
	}
	if got := len(fake.cancelsCopy()); got != 1 {
		t.Fatalf("cancels = %v, want one", fake.cancelsCopy())
	}
	engine.timerMu.Lock()
	jt, tm := len(engine.jobTimers), len(engine.timers)
	engine.timerMu.Unlock()
	engine.mu.Lock()
	retries := len(engine.retry)
	engine.mu.Unlock()
	if jt != 0 || tm != 0 || retries != 0 {
		t.Fatalf("reset left state jobTimers=%d timers=%d retries=%d", jt, tm, retries)
	}
	if err := core.DeleteJob(ctx, "proj", "us-central1", created.Name); err != nil {
		t.Fatalf("DeleteJob after reset: %v", err)
	}
	if _, err := core.CreateJob(ctx, "proj", "us-central1", httpJob("reset-job")); err != nil {
		t.Fatalf("recreate job: %v", err)
	}
	regs := fake.registersCopy()
	if len(regs) != 2 || regs[1].IdempotencyKey == firstKey {
		t.Fatalf("recreated timer = %+v, want fresh idempotency key != %q", regs, firstKey)
	}
}
