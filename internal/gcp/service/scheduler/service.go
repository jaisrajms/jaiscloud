package scheduler

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"time"

	"jaiscloud/internal/clock"
	schedstore "jaiscloud/internal/gcp/store/scheduler"
	"jaiscloud/internal/model"
)

var (
	jobIDPattern    = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)
	validMethods    = map[string]bool{"": true, "POST": true, "GET": true, "HEAD": true, "PUT": true, "DELETE": true, "PATCH": true, "OPTIONS": true}
	bodyMethods     = map[string]bool{"POST": true, "PUT": true, "PATCH": true}
	appEngineMethod = map[string]bool{"": true, "POST": true, "GET": true, "HEAD": true, "PUT": true, "DELETE": true}
)

// MaxPageSize is the documented maximum for projects.locations.jobs.list
// ("The maximum page size is 500. If unspecified, the page size will be the
// maximum."), shared by the REST and gRPC adapters.
const MaxPageSize = 500

// The documented RetryConfig defaults. The Cloud Scheduler Discovery/proto
// field descriptions state them explicitly:
//
//   - retryCount: "The default value of retry_count is zero." (0 = a failed
//     attempt is not retried; the job waits for the next scheduled execution)
//   - minBackoffDuration: "The default value of this field is 5 seconds."
//   - maxBackoffDuration: "The default value of this field is 1 hour."
//   - maxDoublings: "The default value of this field is 5."
//   - maxRetryDuration: "The default value for max_retry_duration is zero,
//     which means retry duration is unlimited."
const (
	defaultRetryCount         int32 = 0
	DefaultMinBackoffDuration       = 5 * time.Second
	DefaultMaxBackoffDuration       = time.Hour
	DefaultMaxDoublings       int32 = 5
	defaultMaxRetryDuration         = 0
)

// Service is the transport-neutral Cloud Scheduler core. Both the REST and gRPC
// adapters share one instance (and one store), so the two transports cannot
// drift.
type Service struct {
	store  schedstore.Store
	engine *Engine
}

// NewService returns a Cloud Scheduler core over the store.
func NewService(store schedstore.Store) *Service {
	return &Service{store: store}
}

// SetEngine attaches the cron engine so pause/resume/run and the engine share
// retry state. Optional: a nil engine disables delivery (unit tests).
func (s *Service) SetEngine(e *Engine) { s.engine = e }

// withVirtualIdle reserves the engine boundary for the whole CRUD/timer
// transaction in virtual mode so a slot_begin cannot interleave store and
// authority timer mutations. Default wall mode runs fn with the original ctx.
func (s *Service) withVirtualIdle(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.engine != nil && s.engine.isVirtualMode() {
		return s.engine.withIdle(ctx, name, fn)
	}
	return fn(ctx)
}

// ResetVirtualState cancels every tracked virtual timer and clears the engine
// timer/retry state transactionally, returning cancellation errors instead of
// silently continuing.
func (s *Service) ResetVirtualState(ctx context.Context) error {
	if s.engine == nil {
		return nil
	}
	return s.engine.ResetVirtualState(ctx)
}

// Reset clears all jobs and the engine's retry counters.
func (s *Service) Reset(ctx context.Context) {
	err := s.withVirtualIdle(ctx, "scheduler.Service.Reset", func(idleCtx context.Context) error {
		if s.engine != nil {
			if err := s.engine.resetVirtualStateTx(idleCtx); err != nil {
				return err
			}
		}
		s.store.Reset(idleCtx)
		return nil
	})
	if err != nil {
		// Keep store and timer state consistent: abort the reset and leave
		// jobs/retry state untouched when cancellation or the idle reservation
		// could not complete.
		slog.Warn("scheduler: reset aborted; virtual timer cancellation failed", "err", err)
	}
}

// CreateJob validates and stores a new job. j.Name is the job id; when empty a
// random id is generated. The parent project/location are the request's.
func (s *Service) CreateJob(ctx context.Context, project, location string, j schedstore.Job) (schedstore.Job, error) {
	if project == "" || location == "" {
		return schedstore.Job{}, invalidArgument("project and location are required")
	}
	if j.Name == "" {
		j.Name = newJobID()
	}
	if !jobIDPattern.MatchString(j.Name) || len(j.Name) > 500 {
		return schedstore.Job{}, invalidArgument("invalid job id")
	}
	now := clock.Now()
	j.ProjectID = project
	j.Location = location
	j.State = schedstore.StateEnabled
	j.UserUpdateTime = now
	j.LastAttemptTime = time.Time{}
	j.Status = nil
	if err := validateJob(j); err != nil {
		return schedstore.Job{}, err
	}
	applyServerDefaults(&j)
	// The API answers a RetryConfig even for a create body without one, so the
	// stored job carries the documented defaults; a supplied config is kept
	// verbatim (TF3-4-2).
	j.RetryConfig = EffectiveRetryConfig(j)
	j.ScheduleTime = nextFireFor(j, now)
	err := s.withVirtualIdle(ctx, "scheduler.Service.CreateJob", func(idleCtx context.Context) error {
		if err := s.store.CreateJob(idleCtx, project, location, j); err != nil {
			return mapStoreErr(err)
		}
		if s.engine != nil {
			if err := s.engine.registerVirtualTimerTx(idleCtx, j); err != nil {
				// Keep the store and the authority timer set consistent: the
				// job was created in virtual mode but could not be scheduled.
				if rerr := s.store.DeleteJob(idleCtx, project, location, j.Name); rerr != nil && !errors.Is(rerr, schedstore.ErrNoSuchJob) {
					return errors.Join(err, fmt.Errorf("rollback create job delete: %w", rerr))
				}
				return err
			}
		}
		return nil
	})
	if err != nil {
		return schedstore.Job{}, err
	}
	return j, nil
}

// GetJob returns a job by id.
func (s *Service) GetJob(ctx context.Context, project, location, name string) (schedstore.Job, error) {
	j, err := s.store.GetJob(ctx, project, location, name)
	if err != nil {
		return schedstore.Job{}, mapStoreErr(err)
	}
	return j, nil
}

// ListJobs lists jobs under a location, sorted by id.
func (s *Service) ListJobs(ctx context.Context, project, location string) ([]schedstore.Job, error) {
	jobs, err := s.store.ListJobs(ctx, project, location)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	return jobs, nil
}

// ListJobsByProject lists every job in a project across all locations, sorted
// by location then id. It backs the location-optional console list.
func (s *Service) ListJobsByProject(ctx context.Context, project string) ([]schedstore.Job, error) {
	jobs, err := s.store.ListJobsByProject(ctx, project)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	return jobs, nil
}

// UpdateJob applies a partial update. An empty mask replaces every mutable
// field from upd; otherwise only the named (camelCase Discovery or snake_case
// proto) fields are copied. Nested target fields are replaced as a whole.
func (s *Service) UpdateJob(ctx context.Context, project, location, name string, upd schedstore.Job, mask []string) (schedstore.Job, error) {
	full := len(mask) == 0
	set := make(map[string]bool, len(mask))
	for _, f := range mask {
		set[normalizeField(f)] = true
	}
	var updated schedstore.Job
	err := s.withVirtualIdle(ctx, "scheduler.Service.UpdateJob", func(idleCtx context.Context) error {
		virtual := s.virtualScheduler()
		var previous schedstore.Job
		if virtual {
			prev, err := s.store.GetJob(idleCtx, project, location, name)
			if err != nil {
				return mapStoreErr(err)
			}
			previous = prev
		}
		next, err := s.store.UpdateJobAtomic(idleCtx, project, location, name, func(cur schedstore.Job) (schedstore.Job, error) {
			n := applyUpdate(cur, upd, set, full)
			if err := validateJob(n); err != nil {
				return cur, err
			}
			applyServerDefaults(&n)
			n.RetryConfig = EffectiveRetryConfig(n)
			n.UserUpdateTime = clock.Now()
			if n.State == schedstore.StateEnabled {
				n.ScheduleTime = nextFireFor(n, clock.Now())
			}
			return n, nil
		})
		if err != nil {
			return mapStoreErr(err)
		}
		updated = next
		if s.engine != nil {
			if err := s.engine.registerVirtualTimerTx(idleCtx, updated); err != nil {
				if virtual {
					if rerr := s.restoreJob(idleCtx, project, location, name, previous); rerr != nil {
						return errors.Join(err, fmt.Errorf("rollback scheduler job update: %w", rerr))
					}
				}
				return err
			}
		}
		return nil
	})
	if err != nil {
		return schedstore.Job{}, err
	}
	return updated, nil
}

// DeleteJob removes a job.
func (s *Service) DeleteJob(ctx context.Context, project, location, name string) error {
	return s.withVirtualIdle(ctx, "scheduler.Service.DeleteJob", func(idleCtx context.Context) error {
		virtual := s.virtualScheduler()
		var previous schedstore.Job
		if virtual {
			prev, err := s.store.GetJob(idleCtx, project, location, name)
			if err != nil {
				return mapStoreErr(err)
			}
			previous = prev
			if err := s.engine.cancelVirtualTimerTx(idleCtx, project, location, name); err != nil {
				return err
			}
		}
		if err := s.store.DeleteJob(idleCtx, project, location, name); err != nil {
			mapped := mapStoreErr(err)
			if virtual {
				if rerr := s.engine.registerVirtualTimerTx(idleCtx, previous); rerr != nil {
					return errors.Join(mapped, fmt.Errorf("restore scheduler timer after delete failure: %w", rerr))
				}
			}
			return mapped
		}
		return nil
	})
}

// PauseJob pauses an ENABLED job. Pausing an already-PAUSED job is a no-op that
// answers the unchanged job: real Cloud Scheduler answers a repeated :pause with
// 200 and no change, even though the Discovery description says a job "must be
// in Job.State.ENABLED to be paused". Clients retry :pause like a read (the
// Terraform provider issues it on every update that sets paused), so a 400 here
// would be a wire divergence.
//
// The transition removes the run state: real Cloud Scheduler answers a paused
// job with no scheduleTime (its next run is gone) and with lastAttemptTime and
// status cleared, so a paused job reads as never attempted (measured
// 2026-10-19/20, TF2-12-1).
func (s *Service) PauseJob(ctx context.Context, project, location, name string) (schedstore.Job, error) {
	var out schedstore.Job
	err := s.withVirtualIdle(ctx, "scheduler.Service.PauseJob", func(idleCtx context.Context) error {
		virtual := s.virtualScheduler()
		var previous schedstore.Job
		if virtual {
			prev, err := s.store.GetJob(idleCtx, project, location, name)
			if err != nil {
				return mapStoreErr(err)
			}
			previous = prev
		}
		j, _, err := s.mutateState(idleCtx, project, location, name, func(cur schedstore.Job) (schedstore.Job, bool, error) {
			switch cur.State {
			case schedstore.StatePaused:
				return cur, false, nil
			case schedstore.StateEnabled:
				cur.State = schedstore.StatePaused
				cur.ClearRunState()
				return cur, true, nil
			default:
				return cur, false, failedPrecondition("job must be ENABLED to pause")
			}
		})
		if err != nil {
			return err
		}
		out = j
		if s.engine != nil {
			if err := s.engine.cancelVirtualTimerTx(idleCtx, project, location, name); err != nil {
				if virtual {
					if rerr := s.restoreJob(idleCtx, project, location, name, previous); rerr != nil {
						return errors.Join(err, fmt.Errorf("rollback scheduler job pause: %w", rerr))
					}
				}
				return err
			}
		}
		return nil
	})
	if err != nil {
		return schedstore.Job{}, err
	}
	return out, nil
}

// ResumeJob resumes a PAUSED job and recomputes its next fire time. Resuming an
// already-ENABLED job is a no-op that answers the unchanged job, for the same
// measured reason as PauseJob -- and because the Terraform provider issues
// :resume after every create that leaves `paused` false, so a 400 would make an
// enabled google_cloud_scheduler_job impossible to create (TF2-12).
func (s *Service) ResumeJob(ctx context.Context, project, location, name string) (schedstore.Job, error) {
	var out schedstore.Job
	err := s.withVirtualIdle(ctx, "scheduler.Service.ResumeJob", func(idleCtx context.Context) error {
		virtual := s.virtualScheduler()
		var previous schedstore.Job
		if virtual {
			prev, err := s.store.GetJob(idleCtx, project, location, name)
			if err != nil {
				return mapStoreErr(err)
			}
			previous = prev
		}
		j, _, err := s.mutateState(idleCtx, project, location, name, func(cur schedstore.Job) (schedstore.Job, bool, error) {
			switch cur.State {
			case schedstore.StateEnabled:
				return cur, false, nil
			case schedstore.StatePaused:
				cur.State = schedstore.StateEnabled
				cur.ScheduleTime = nextFireFor(cur, clock.Now())
				return cur, true, nil
			default:
				return cur, false, failedPrecondition("job must be PAUSED to resume")
			}
		})
		if err != nil {
			return err
		}
		out = j
		if s.engine != nil {
			if err := s.engine.registerVirtualTimerTx(idleCtx, j); err != nil {
				if virtual {
					if rerr := s.restoreJob(idleCtx, project, location, name, previous); rerr != nil {
						return errors.Join(err, fmt.Errorf("rollback scheduler job resume: %w", rerr))
					}
				}
				return err
			}
		}
		return nil
	})
	if err != nil {
		return schedstore.Job{}, err
	}
	return out, nil
}

// RunJob forces an immediate delivery attempt and records its outcome.
func (s *Service) RunJob(ctx context.Context, project, location, name string) (schedstore.Job, error) {
	var ran schedstore.Job
	err := s.withVirtualIdle(ctx, "scheduler.Service.RunJob", func(idleCtx context.Context) error {
		cur, err := s.store.GetJob(idleCtx, project, location, name)
		if err != nil {
			return mapStoreErr(err)
		}
		// Real Cloud Scheduler refuses :run on anything but an ENABLED job
		// (400 FAILED_PRECONDITION, measured; TF2-12-2). Guarding here, before
		// the delivery, also covers a job created paused.
		if cur.State != schedstore.StateEnabled {
			return failedPrecondition("Job.state must be ENABLED for RunJob.")
		}
		if s.engine == nil || s.engine.disp == nil {
			ran = cur
			return nil
		}
		if s.virtualScheduler() {
			if err := s.engine.registerVirtualTimerTx(idleCtx, cur); err != nil {
				return err
			}
		}
		now := clock.Now()
		deliveryCtx, cancelDelivery := s.engine.virtualDeliveryContext(idleCtx)
		status := s.engine.disp.Deliver(deliveryCtx, cur, cur.ScheduleTime)
		cancelDelivery()
		updated, err := s.store.UpdateJobAtomic(idleCtx, project, location, name, func(j schedstore.Job) (schedstore.Job, error) {
			j.LastAttemptTime = now
			if status.Code == 0 {
				j.Status = nil
			} else {
				st := status
				j.Status = &st
			}
			return j, nil
		})
		if err != nil {
			return mapStoreErr(err)
		}
		ran = updated
		return nil
	})
	if err != nil {
		return schedstore.Job{}, err
	}
	return ran, nil
}

// virtualScheduler reports whether the engine is driving timers through a
// virtual-time client. Default wall-clock engines take no timer side effects.
func (s *Service) virtualScheduler() bool {
	return s.engine != nil && s.engine.isVirtualMode()
}

// restoreJob rolls a job back to its pre-mutation record after a timer
// registration/cancellation failure so store and timer state stay consistent.
func (s *Service) restoreJob(ctx context.Context, project, location, name string, previous schedstore.Job) error {
	_, err := s.store.UpdateJobAtomic(ctx, project, location, name, func(schedstore.Job) (schedstore.Job, error) {
		return previous, nil
	})
	if err == nil {
		return nil
	}
	if errors.Is(err, schedstore.ErrNoSuchJob) {
		return s.store.CreateJob(ctx, project, location, previous)
	}
	return err
}

// mutateState applies mutate atomically. mutate reports whether it changed the
// job; a no-op leaves userUpdateTime untouched, so a repeated pause/resume
// answers the job exactly as it stood.
func (s *Service) mutateState(ctx context.Context, project, location, name string, mutate func(schedstore.Job) (schedstore.Job, bool, error)) (schedstore.Job, bool, error) {
	var changed bool
	j, err := s.store.UpdateJobAtomic(ctx, project, location, name, func(cur schedstore.Job) (schedstore.Job, error) {
		next, didChange, err := mutate(cur)
		if err != nil {
			return cur, err
		}
		if didChange {
			next.UserUpdateTime = clock.Now()
		}
		changed = didChange
		return next, nil
	})
	if err != nil {
		return schedstore.Job{}, false, mapStoreErr(err)
	}
	return j, changed, nil
}

// --- validation ---

func validateJob(j schedstore.Job) error {
	if _, err := ParseSchedule(j.Schedule, j.TimeZone); err != nil {
		return err
	}
	switch j.Target {
	case schedstore.TargetHTTP:
		if j.HTTP == nil {
			return invalidArgument("httpTarget is required")
		}
		if err := validateHTTP(j.HTTP); err != nil {
			return err
		}
	case schedstore.TargetPubSub:
		if j.PubSub == nil || j.PubSub.TopicName == "" {
			return invalidArgument("pubsubTarget.topicName is required")
		}
	case schedstore.TargetAppEngine:
		if j.AppEngine == nil {
			return invalidArgument("appEngineHttpTarget is required")
		}
		if j.AppEngine.RelativeURI != "" && !strings.HasPrefix(j.AppEngine.RelativeURI, "/") {
			return invalidArgument("appEngineHttpTarget.relativeUri must begin with /")
		}
		if !appEngineMethod[j.AppEngine.HTTPMethod] {
			return invalidArgument("appEngineHttpTarget.httpMethod PATCH/OPTIONS are not permitted")
		}
	default:
		return invalidArgument("exactly one of httpTarget, pubsubTarget, or appEngineHttpTarget is required")
	}
	if j.RetryConfig != nil {
		if j.RetryConfig.RetryCount < 0 || j.RetryConfig.RetryCount > 5 {
			return invalidArgument("retryConfig.retryCount must be between 0 and 5")
		}
		if j.RetryConfig.MaxDoublings < 0 || j.RetryConfig.MaxDoublings > 5 {
			return invalidArgument("retryConfig.maxDoublings must be between 0 and 5")
		}
	}
	if j.AttemptDeadline > 0 && j.Target == schedstore.TargetHTTP {
		if j.AttemptDeadline < 15*time.Second || j.AttemptDeadline > 30*time.Minute {
			return invalidArgument("attemptDeadline must be between 15s and 30m for HTTP targets")
		}
	}
	return nil
}

func validateHTTP(t *schedstore.HttpTarget) error {
	if !strings.HasPrefix(t.URI, "http://") && !strings.HasPrefix(t.URI, "https://") {
		return invalidArgument("httpTarget.uri must begin with http:// or https://")
	}
	if !validMethods[t.HTTPMethod] {
		return invalidArgument("invalid httpTarget.httpMethod")
	}
	if len(t.Body) > 0 && t.HTTPMethod != "" && !bodyMethods[t.HTTPMethod] {
		return invalidArgument("httpTarget.body is only allowed for POST, PUT, or PATCH")
	}
	return nil
}

// EffectiveRetryConfig resolves the RetryConfig Cloud Scheduler answers for a
// job. It is applied on create/update too, so a stored job carries the message
// the API answers, and both wire adapters render it, so REST and gRPC cannot
// drift (TF3-4-2).
//
// A job created without a retryConfig — including the all-zero
// `{ retry_count = 0 }` block the Terraform provider drops from the create body,
// because every expanded field is its zero value — reads back the documented
// defaults rather than an absent message. RetryConfig is proto3 without field
// presence, so an unset field and a zero-valued one are indistinguishable on the
// wire: every zero field resolves to its documented default, and an explicitly
// stored non-default value is echoed verbatim.
//
// The consequence worth knowing: an explicitly stored max_doublings = 0 reads
// back as 5, the documented default, exactly as it would against real Cloud
// Scheduler. That is also why the provider's read can now fill retry_config for
// a dropped all-zero block, so `retry_config = { retry_count = 0 }` stops
// re-planning forever.
func EffectiveRetryConfig(j schedstore.Job) *schedstore.RetryConfig {
	rc := schedstore.RetryConfig{RetryCount: defaultRetryCount, MaxRetryDuration: defaultMaxRetryDuration}
	if j.RetryConfig != nil {
		rc = *j.RetryConfig
	}
	if rc.MinBackoffDuration == 0 {
		rc.MinBackoffDuration = DefaultMinBackoffDuration
	}
	if rc.MaxBackoffDuration == 0 {
		rc.MaxBackoffDuration = DefaultMaxBackoffDuration
	}
	if rc.MaxDoublings == 0 {
		rc.MaxDoublings = DefaultMaxDoublings
	}
	return &rc
}

// applyServerDefaults records the output-only httpTarget headers real Cloud
// Scheduler attaches to every job. The API always answers a `headers` object,
// even when the create body omitted it, and fills in two documented defaults:
//
//   - User-Agent: Google-Cloud-Scheduler, which the service adds unless the
//     caller set one (the response echoes the effective map, not just the
//     caller's entries).
//   - Content-Type: application/octet-stream, only for a job with a body and
//     only when the caller did not set Content-Type (the Discovery doc lets a
//     caller override it).
//
// The provider's flatten (google 6.49.3) asserts the map's type without a nil
// guard, so an omitted map panics it; it strips both default values before
// comparing to the config, so synthesizing them here cannot permadiff (TF3-4-1).
func applyServerDefaults(j *schedstore.Job) {
	if j.HTTP == nil {
		return
	}
	if j.HTTP.Headers == nil {
		j.HTTP.Headers = make(map[string]string, 2)
	}
	setHeaderDefault(j.HTTP.Headers, "User-Agent", "Google-Cloud-Scheduler")
	if len(j.HTTP.Body) > 0 {
		setHeaderDefault(j.HTTP.Headers, "Content-Type", "application/octet-stream")
	}
}

// setHeaderDefault sets name=value unless the caller already supplied the
// header. Header names are case-insensitive, so an existing key in any casing
// suppresses the default.
func setHeaderDefault(headers map[string]string, name, value string) {
	for k := range headers {
		if strings.EqualFold(k, name) {
			return
		}
	}
	headers[name] = value
}

// --- update merge ---

func normalizeField(f string) string {
	f = strings.ToLower(strings.TrimSpace(f))
	if i := strings.IndexByte(f, '.'); i >= 0 {
		f = f[:i]
	}
	return strings.ReplaceAll(f, "_", "")
}

func applyUpdate(cur, upd schedstore.Job, set map[string]bool, full bool) schedstore.Job {
	next := cur
	has := func(f string) bool { return full || set[f] }
	if has("description") {
		next.Description = upd.Description
	}
	if has("schedule") {
		next.Schedule = upd.Schedule
	}
	if has("timezone") {
		next.TimeZone = upd.TimeZone
	}
	if has("httptarget") {
		next.HTTP = upd.HTTP
	}
	if has("pubsubtarget") {
		next.PubSub = upd.PubSub
	}
	if has("appenginehttptarget") {
		next.AppEngine = upd.AppEngine
	}
	if has("retryconfig") {
		next.RetryConfig = upd.RetryConfig
	}
	if has("attemptdeadline") {
		next.AttemptDeadline = upd.AttemptDeadline
	}
	next.Target = targetOf(next)
	return next
}

func targetOf(j schedstore.Job) schedstore.TargetKind {
	switch {
	case j.HTTP != nil:
		return schedstore.TargetHTTP
	case j.PubSub != nil:
		return schedstore.TargetPubSub
	case j.AppEngine != nil:
		return schedstore.TargetAppEngine
	default:
		return ""
	}
}

// --- helpers ---

func newJobID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "job-" + hex.EncodeToString(b[:])
}

func invalidArgument(msg string) error {
	return model.NewProviderError("InvalidArgument", msg, 400)
}

func failedPrecondition(msg string) error {
	return model.NewProviderError("FailedPrecondition", msg, 400)
}

func mapStoreErr(err error) error {
	switch {
	case errors.Is(err, schedstore.ErrNoSuchJob):
		return model.NewProviderError("NotFound", "job not found", 404)
	case errors.Is(err, schedstore.ErrAlreadyExists):
		return model.NewProviderError("AlreadyExists", "job already exists", 409)
	default:
		return err
	}
}

// IsNotFound reports whether err is the core's job-not-found error.
func IsNotFound(err error) bool {
	var perr *model.ProviderError
	if errors.As(err, &perr) {
		return perr.Code == "NotFound"
	}
	return false
}
