package scheduler

import (
	"context"
	"net/http"
	"sync"
	"time"

	"google.golang.org/grpc/codes"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/httptarget"
	schedstore "jaiscloud/internal/gcp/store/scheduler"
	"jaiscloud/internal/virtualtime"
)

// Dispatcher delivers one attempt of a job and reports its outcome. scheduledFor
// is the run's scheduled time — the cron slot this attempt serves. Real Cloud
// Scheduler exposes it to an HTTP target as X-CloudScheduler-ScheduleTime and
// holds it constant across the run's retries so the target can dedupe them. A
// zero Status{Code: 0} means the attempt succeeded.
type Dispatcher interface {
	Deliver(ctx context.Context, j schedstore.Job, scheduledFor time.Time) schedstore.Status
}

// Publisher publishes a Pub/Sub message for a pubsubTarget. It is injected by
// the binary so this package does not depend on the Pub/Sub store.
type Publisher interface {
	Publish(ctx context.Context, topic string, data []byte, attributes map[string]string) error
}

// Runner is the default Dispatcher: it performs the HTTP request for an
// httpTarget, publishes through the injected Publisher for a pubsubTarget, and
// records a terminal Unimplemented failure for an appEngineHttpTarget (the
// emulator has no App Engine router).
type Runner struct {
	client    *http.Client
	publisher Publisher
}

// NewRunner returns a Runner. publisher may be nil when no Pub/Sub target is
// ever delivered.
func NewRunner(publisher Publisher) *Runner {
	return &Runner{client: &http.Client{}, publisher: publisher}
}

// Deliver implements Dispatcher.
func (r *Runner) Deliver(ctx context.Context, j schedstore.Job, scheduledFor time.Time) schedstore.Status {
	switch j.Target {
	case schedstore.TargetHTTP:
		return r.deliverHTTP(ctx, j, scheduledFor)
	case schedstore.TargetPubSub:
		return r.deliverPubSub(ctx, j)
	default:
		return schedstore.Status{
			Code:    int32(codes.Unimplemented),
			Message: "appEngineHttpTarget is not delivered by the emulator (no App Engine router)",
		}
	}
}

func (r *Runner) deliverHTTP(ctx context.Context, j schedstore.Job, scheduledFor time.Time) schedstore.Status {
	t := j.HTTP
	if t == nil {
		return schedstore.Status{Code: int32(codes.InvalidArgument), Message: "httpTarget is missing"}
	}
	headers := make(map[string]string, len(t.Headers)+3)
	for k, v := range t.Headers {
		headers[k] = v
	}
	// Headers real Cloud Scheduler attaches to every delivery. It computes and
	// replaces these, so they are set after the user's headers and win.
	headers["User-Agent"] = "Google-Cloud-Scheduler"
	headers["X-CloudScheduler"] = "true"
	headers["X-CloudScheduler-JobName"] = JobName(j.ProjectID, j.Location, j.Name)
	if !scheduledFor.IsZero() {
		// RFC3339; constant across a run's retries (the engine passes the same
		// run slot on every attempt) so the target can dedupe.
		headers["X-CloudScheduler-ScheduleTime"] = scheduledFor.UTC().Format(time.RFC3339)
	}
	if t.OAuthToken != nil || t.OidcToken != nil {
		// Real Cloud Scheduler mints a Google token; the emulator attaches a
		// synthetic emulator-local bearer token so a target that only checks the
		// header is present still works. Documented limitation.
		headers["Authorization"] = "Bearer emulator-cloud-scheduler-token"
	}
	res := httptarget.Deliver(ctx, r.client, httptarget.Request{
		Method:   t.HTTPMethod,
		URL:      t.URI,
		Headers:  headers,
		Body:     t.Body,
		Deadline: j.AttemptDeadline,
	})
	return schedstore.Status{Code: res.Code, Message: res.Message}
}

func (r *Runner) deliverPubSub(ctx context.Context, j schedstore.Job) schedstore.Status {
	if r.publisher == nil {
		return schedstore.Status{Code: int32(codes.FailedPrecondition), Message: "no Pub/Sub publisher configured"}
	}
	t := j.PubSub
	if t == nil || t.TopicName == "" {
		return schedstore.Status{Code: int32(codes.InvalidArgument), Message: "pubsubTarget is missing topicName"}
	}
	if err := r.publisher.Publish(ctx, t.TopicName, t.Data, t.Attributes); err != nil {
		return schedstore.Status{Code: int32(codes.Internal), Message: err.Error()}
	}
	return schedstore.Status{}
}

// Engine is the Cloud Scheduler cron engine. It polls the store on a wall-time
// ticker and fires every ENABLED job whose ScheduleTime is due; TickNow runs the
// same evaluation synchronously for deterministic tests (POST
// /_jaiscloud/scheduler-tick). Business time comes from clock.Now().
type Engine struct {
	store schedstore.Store
	disp  Dispatcher

	mu    sync.Mutex
	retry map[string]retryState

	// wakeMu serializes virtual-time wake execution. The virtual-time client
	// already dispatches one wake at a time; the lock also protects direct
	// HandleVirtualWake calls from duplicate/replayed delivery races.
	wakeMu sync.Mutex
	// timerMu guards the virtual-time client and scheduled-timer tracking.
	// The zero values mean wall-clock mode (nil client, empty maps).
	timerMu   sync.Mutex
	vt        virtualTimerClient
	timers    map[string]virtualTimerState
	jobTimers map[string]string
	timerGen  map[string]uint64

	// guard routes every Engine state mutation (retry state and virtual timer
	// tracking) through the virtual-time EffectBoundary. Nil preserves default
	// wall-clock behavior. SetVirtualTimer derives it from the client boundary
	// when not explicitly installed via SetEffectBoundary.
	guard *virtualtime.EffectBoundary
}

type retryState struct {
	attempts int
	// scheduledAt is the cron slot the run is serving. It is captured on the
	// run's first failed attempt and reused for every retry so the
	// X-CloudScheduler-ScheduleTime header stays constant across the run.
	scheduledAt time.Time
}

// NewEngine returns an Engine over the store and dispatcher.
func NewEngine(store schedstore.Store, disp Dispatcher) *Engine {
	return &Engine{
		store:     store,
		disp:      disp,
		retry:     make(map[string]retryState),
		timers:    make(map[string]virtualTimerState),
		jobTimers: make(map[string]string),
		timerGen:  make(map[string]uint64),
	}
}

// mutate runs fn through the configured virtual-time effect boundary. It is
// the validated guard wrapper required for every Engine state mutation; with a
// nil guard fn runs directly so default wall-clock behavior is unchanged.
func (e *Engine) mutate(ctx context.Context, name string, fn func() error) error {
	if e.guard == nil {
		return fn()
	}
	return e.guard.Mutate(ctx, name, fn)
}

// idleBoundary is the idle-reservation subset of virtualtime.EffectBoundary.
// It is declared as an interface so the scheduler can run against the core
// Idle implementation when present and degrade to the previous Mutate wrapper
// only in the transitional window before that method lands (outer reservations
// below still propagate idleCtx to inner Mutate calls).
type idleBoundary interface {
	Idle(ctx context.Context, name string, fn func(context.Context) error) error
}

// withIdle reserves the current effect boundary for an idle transaction so a
// slot_begin/BindSlot waits for the whole authority+local sync to finish (or
// fails with typed AdvanceInProgress before any mutation if already fenced).
func (e *Engine) withIdle(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return e.withIdleBoundary(ctx, e.currentBoundary(), name, fn)
}

func (e *Engine) withIdleBoundary(ctx context.Context, b *virtualtime.EffectBoundary, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return nil
	}
	if b == nil {
		return fn(ctx)
	}
	if ig, ok := any(b).(idleBoundary); ok {
		return ig.Idle(ctx, name, fn)
	}
	// Transitional fallback for a boundary without Idle.
	return b.Mutate(ctx, name, func() error { return fn(ctx) })
}

// SetEffectBoundary attaches or clears the virtual-time guard. Call it before
// serving concurrent traffic; SetVirtualTimer derives the client boundary
// automatically when no explicit guard is installed.
func (e *Engine) SetEffectBoundary(guard *virtualtime.EffectBoundary) {
	if ctxErr := e.mutate(context.Background(), "scheduler.Engine.SetEffectBoundary", func() error {
		e.guard = guard
		return nil
	}); ctxErr != nil {
		// Guard wiring is a pre-serving setter; a rejection here means it was
		// called untracked inside an active slot fence and poisoned the slot.
		return
	}
}

// SetDispatcher replaces the dispatcher (used by tests).
func (e *Engine) SetDispatcher(d Dispatcher) {
	_ = e.mutate(context.Background(), "scheduler.Engine.SetDispatcher", func() error {
		e.disp = d
		return nil
	})
}

// Run implements workers.Worker: it evaluates due jobs once per second until the
// context is cancelled.
func (e *Engine) Run(ctx context.Context) {
	if e.isVirtualMode() {
		// In virtual mode the authority drives every fire through
		// HandleVirtualWake; there must be no wall-time ticker.
		return
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			e.TickNow(ctx)
		}
	}
}

// TickNow synchronously evaluates every job against clock.Now() and fires the
// due ones. Used by POST /_jaiscloud/scheduler-tick.
func (e *Engine) TickNow(ctx context.Context) {
	if e.isVirtualMode() {
		// Virtual-mode work executes only through authority-dispatched wakes;
		// the admin tick endpoint is also rejected by the slot guard.
		return
	}
	if e.disp == nil {
		return
	}
	jobs, err := e.store.ListAllJobs(ctx)
	if err != nil {
		return
	}
	now := clock.Now()
	for _, j := range jobs {
		if j.State != schedstore.StateEnabled || j.ScheduleTime.IsZero() || j.ScheduleTime.After(now) {
			continue
		}
		e.fire(ctx, j, now)
	}
}

// ResetRetries clears the in-memory retry counters (called on store reset).
func (e *Engine) ResetRetries() {
	_ = e.resetRetries(context.Background())
}

func (e *Engine) resetRetries(ctx context.Context) error {
	return e.mutate(ctx, "scheduler.Engine.ResetRetries", func() error {
		e.mu.Lock()
		defer e.mu.Unlock()
		e.retry = make(map[string]retryState)
		return nil
	})
}

func retryKey(j schedstore.Job) string {
	return j.ProjectID + "/" + j.Location + "/" + j.Name
}

// permanentTargetFailure reports whether a failed attempt can never succeed
// because this emulator lacks the capability the target needs (an App Engine
// router), as opposed to the target answering with an error. It describes the
// emulator, not the target's response, and it is the one place that decides a
// target failure is terminal. The Cloud Tasks engine has the same predicate over
// its own status type (appEngineHttpRequest has the same contract); keep the two
// in step.
func permanentTargetFailure(status schedstore.Status) bool {
	return codes.Code(status.Code) == codes.Unimplemented
}

// fire delivers one attempt and persists the updated output-only fields.
func (e *Engine) fire(ctx context.Context, j schedstore.Job, now time.Time) {
	status := e.disp.Deliver(ctx, j, e.scheduledFor(j))
	next, _, err := e.nextScheduleTime(ctx, j, now, status)
	if err != nil {
		return
	}
	_, _ = e.store.UpdateJobAtomic(ctx, j.ProjectID, j.Location, j.Name, func(cur schedstore.Job) (schedstore.Job, error) {
		cur.LastAttemptTime = now
		if status.Code == 0 {
			cur.Status = nil
		} else {
			s := status
			cur.Status = &s
		}
		cur.ScheduleTime = next
		return cur, nil
	})
}

// scheduledFor returns the cron slot the current attempt serves. While a run is
// being retried it is the slot recorded on the first failure (so the retry
// carries the same X-CloudScheduler-ScheduleTime); otherwise it is the job's
// due schedule time.
func (e *Engine) scheduledFor(j schedstore.Job) time.Time {
	e.mu.Lock()
	defer e.mu.Unlock()
	if st, ok := e.retry[retryKey(j)]; ok && !st.scheduledAt.IsZero() {
		return st.scheduledAt
	}
	return j.ScheduleTime
}

// nextScheduleTime picks the next fire time after an attempt: a retry with
// exponential backoff while attempts remain, otherwise the next cron time. A
// permanent target failure (see permanentTargetFailure) skips retrying entirely:
// the failure is recorded, no retry is consumed, and the job waits for its next
// cron slot.
func (e *Engine) nextScheduleTime(ctx context.Context, j schedstore.Job, now time.Time, status schedstore.Status) (time.Time, bool, error) {
	// The documented RetryConfig defaults (min_backoff_duration 5s,
	// max_backoff_duration 1h, retry_count 0) come from the same helper the
	// wire adapters render, so a job with no stored config schedules its retries
	// exactly as it reads back (TF3-4-2).
	rc := EffectiveRetryConfig(j)
	retryCount := rc.RetryCount
	minBackoff := rc.MinBackoffDuration
	maxBackoff := rc.MaxBackoffDuration

	var next time.Time
	var retried bool
	err := e.mutate(ctx, "scheduler.Engine.nextScheduleTime", func() error {
		e.mu.Lock()
		defer e.mu.Unlock()
		key := retryKey(j)
		if status.Code == 0 || permanentTargetFailure(status) {
			// Success or a permanent target failure ends the current run without
			// consuming retryCount; the next attempt waits for the next cron slot.
			delete(e.retry, key)
			next = nextFireFor(j, now)
			retried = false
			return nil
		}
		state := e.retry[key]
		// Record the run's cron slot on its first failed attempt. j.ScheduleTime
		// is the due slot here; later retries see a backoff-rescheduled
		// j.ScheduleTime, so only the first failure captures the slot.
		if state.scheduledAt.IsZero() {
			state.scheduledAt = j.ScheduleTime
		}
		if int32(state.attempts) < retryCount {
			state.attempts++
			e.retry[key] = state
			backoff := minBackoff
			for i := 1; i < state.attempts; i++ {
				backoff *= 2
				if backoff >= maxBackoff {
					backoff = maxBackoff
					break
				}
			}
			next = now.Add(backoff)
			retried = true
			return nil
		}
		delete(e.retry, key)
		next = nextFireFor(j, now)
		retried = false
		return nil
	})
	if err != nil {
		return time.Time{}, false, err
	}
	return next, retried, nil
}
