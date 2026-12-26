// Package tasks is the transport-neutral Cloud Tasks v2 core
// (google.cloud.tasks.v2.CloudTasks). Both the REST and gRPC adapters share one
// instance (and one store), so the two transports cannot drift.
//
// It implements the control plane (queue CRUD + pause/resume/purge + queue IAM,
// and task CRUD + REST batch) and the HTTP dispatch engine: a created task is
// delivered to its httpRequest target with per-queue rate limits and
// exponential-backoff retries, and RunTask forces a synchronous attempt.
// appEngineHttpRequest targets are stored and echoed but never delivered (no
// App Engine router): the attempt is recorded as an Unimplemented failure and the
// task is deleted immediately, without consuming any retries.
package tasks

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
	"jaiscloud/internal/gcp/policy"
	tasksstore "jaiscloud/internal/gcp/store/tasks"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

const rtQueuePolicy = "gcp_tasks_queue_policy"

// Documented page-size ceilings for the two list methods, shared by the REST
// and gRPC adapters: projects.locations.queues.list documents "The maximum page
// size is 9800" while projects.locations.queues.tasks.list documents 1000.
const (
	MaxQueuesPageSize = 9800
	MaxTasksPageSize  = 1000
)

var (
	queueIDPattern = regexp.MustCompile(`^[A-Za-z0-9-]{1,100}$`)
	taskIDPattern  = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)
)

// Service is the transport-neutral Cloud Tasks core.
type Service struct {
	store     tasksstore.Store
	resources store.ResourceStore
	engine    *Engine
}

// NewService returns a Cloud Tasks core over the store. resources backs queue
// IAM policies (metadata only; authz is not enforced).
func NewService(s tasksstore.Store, resources store.ResourceStore) *Service {
	return &Service{store: s, resources: resources}
}

// Resources exposes the shared resource store for transport-layer policy validation.
func (s *Service) Resources() store.ResourceStore { return s.resources }

// SetEngine attaches the dispatch engine so RunTask shares its dispatcher and
// retry state with the background worker. Optional: a nil engine disables
// delivery (unit tests).
func (s *Service) SetEngine(e *Engine) { s.engine = e }

// virtualTasks reports whether the engine is driving timers through a
// virtual-time client. Default wall-clock engines take no timer side effects.
func (s *Service) virtualTasks() bool {
	return s.engine != nil && s.engine.isVirtualMode()
}

// withVirtualIdle reserves the engine boundary for the whole CRUD/timer
// transaction in virtual mode so a slot_begin cannot interleave store and
// authority timer mutations. Default wall mode runs fn with the original ctx.
func (s *Service) withVirtualIdle(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.virtualTasks() {
		return s.engine.withIdle(ctx, name, fn)
	}
	return fn(ctx)
}

// restoreQueue rolls a queue record back to its pre-mutation value after a
// timer registration/cancellation failure.
func (s *Service) restoreQueue(ctx context.Context, previous tasksstore.Queue) error {
	_, err := s.store.UpdateQueueAtomic(ctx, previous.ProjectID, previous.Location, previous.Name, func(tasksstore.Queue) (tasksstore.Queue, error) {
		return previous, nil
	})
	return err
}

// ResetVirtualState cancels every tracked virtual timer and clears the engine
// timer/queue state transactionally, returning errors instead of continuing.
func (s *Service) ResetVirtualState(ctx context.Context) error {
	if s.engine == nil {
		return nil
	}
	return s.engine.ResetVirtualState(ctx)
}

// Reset clears all queues, tasks, and queue IAM policies.
func (s *Service) Reset(ctx context.Context) {
	err := s.withVirtualIdle(ctx, "tasks.Service.Reset", func(idleCtx context.Context) error {
		if s.engine != nil {
			if err := s.engine.resetVirtualStateTx(idleCtx); err != nil {
				return err
			}
		}
		s.store.Reset(idleCtx)
		if s.resources != nil {
			if err := s.resources.Purge(idleCtx, "", store.GlobalRegion, rtQueuePolicy); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		slog.Warn("tasks: reset aborted; virtual timer cancellation failed", "err", err)
	}
}

// CreateQueue validates and stores a new queue. q.Name is the queue id.
func (s *Service) CreateQueue(ctx context.Context, project, location string, q tasksstore.Queue) (tasksstore.Queue, error) {
	if project == "" || location == "" {
		return tasksstore.Queue{}, invalidArgument("project and location are required")
	}
	if q.Name == "" {
		return tasksstore.Queue{}, invalidArgument("queue name is required")
	}
	if !queueIDPattern.MatchString(q.Name) {
		return tasksstore.Queue{}, invalidArgument("invalid queue id")
	}
	if err := validateQueue(&q); err != nil {
		return tasksstore.Queue{}, err
	}
	applyQueueDefaults(&q)
	q.State = tasksstore.StateRunning
	q.PurgeTime = time.Time{}
	err := s.withVirtualIdle(ctx, "tasks.Service.CreateQueue", func(idleCtx context.Context) error {
		if err := s.store.CreateQueue(idleCtx, project, location, q); err != nil {
			return mapStoreErr(err)
		}
		q.ProjectID = project
		q.Location = location
		return nil
	})
	if err != nil {
		return tasksstore.Queue{}, err
	}
	return q, nil
}

// GetQueue returns a queue by id.
func (s *Service) GetQueue(ctx context.Context, project, location, name string) (tasksstore.Queue, error) {
	q, err := s.store.GetQueue(ctx, project, location, name)
	if err != nil {
		return tasksstore.Queue{}, mapStoreErr(err)
	}
	return q, nil
}

// ListQueues lists queues under a location, sorted by id. filter is the
// documented Cloud Tasks filter expression (Stackdriver/Logging syntax:
// `=` equality, `:` contains); see queueFilter for the accepted keys.
// An empty filter lists every queue.
func (s *Service) ListQueues(ctx context.Context, project, location, filter string) ([]tasksstore.Queue, error) {
	keep, err := queueFilter(project, location, filter)
	if err != nil {
		return nil, err
	}
	queues, err := s.store.ListQueues(ctx, project, location)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	if strings.TrimSpace(filter) == "" {
		return queues, nil
	}
	out := make([]tasksstore.Queue, 0, len(queues))
	for _, q := range queues {
		if keep.Match(q) {
			out = append(out, q)
		}
	}
	return out, nil
}

// ListQueuesByProject lists every queue in a project across all locations,
// sorted by location then id. It backs the location-optional console list.
func (s *Service) ListQueuesByProject(ctx context.Context, project string) ([]tasksstore.Queue, error) {
	queues, err := s.store.ListQueuesByProject(ctx, project)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	return queues, nil
}

// UpdateQueue applies a partial update. An empty mask replaces every mutable
// field from upd; otherwise only the named fields are copied. A queue that does
// not yet exist is created, matching Cloud Tasks' UpsertQueue semantics.
func (s *Service) UpdateQueue(ctx context.Context, project, location, name string, upd tasksstore.Queue, mask []string) (tasksstore.Queue, error) {
	full := len(mask) == 0
	set := make(map[string]bool, len(mask))
	for _, f := range mask {
		set[normalizeField(f)] = true
	}
	var out tasksstore.Queue
	err := s.withVirtualIdle(ctx, "tasks.Service.UpdateQueue", func(idleCtx context.Context) error {
		virtual := s.virtualTasks()
		var previous tasksstore.Queue
		hadPrevious := false
		if virtual {
			prev, err := s.store.GetQueue(idleCtx, project, location, name)
			if err == nil {
				previous = prev
				hadPrevious = true
			} else if !errors.Is(err, tasksstore.ErrNoSuchQueue) {
				return mapStoreErr(err)
			}
		}
		updated, err := s.store.UpdateQueueAtomic(idleCtx, project, location, name, func(cur tasksstore.Queue) (tasksstore.Queue, error) {
			next := applyQueueUpdate(cur, upd, set, full)
			if err := validateQueue(&next); err != nil {
				return cur, err
			}
			applyQueueDefaults(&next)
			return next, nil
		})
		if errors.Is(err, tasksstore.ErrNoSuchQueue) {
			// Create-if-missing, as the proto documents for UpdateQueue.
			created := tasksstore.Queue{}
			created = applyQueueUpdate(created, upd, set, full)
			created.Name = name
			q, cerr := s.CreateQueue(idleCtx, project, location, created)
			if cerr != nil {
				return cerr
			}
			out = q
			return nil
		}
		if err != nil {
			return mapStoreErr(err)
		}
		if virtual && s.engine != nil {
			tasks, lerr := s.store.ListTasks(idleCtx, project, location, name)
			if lerr != nil {
				if hadPrevious {
					if rerr := s.restoreQueue(idleCtx, previous); rerr != nil {
						return errors.Join(mapStoreErr(lerr), fmt.Errorf("rollback queue update: %w", rerr))
					}
				}
				return mapStoreErr(lerr)
			}
			if _, serr := s.engine.syncTasksTimersSnapshotsTx(idleCtx, updated, tasks, clock.Now()); serr != nil {
				if hadPrevious {
					if rerr := s.restoreQueue(idleCtx, previous); rerr != nil {
						return errors.Join(serr, fmt.Errorf("rollback queue update: %w", rerr))
					}
				}
				return serr
			}
		}
		out = updated
		return nil
	})
	if err != nil {
		return tasksstore.Queue{}, err
	}
	return out, nil
}

// DeleteQueue removes a queue and cascades to its tasks.
func (s *Service) DeleteQueue(ctx context.Context, project, location, name string) error {
	err := s.withVirtualIdle(ctx, "tasks.Service.DeleteQueue", func(idleCtx context.Context) error {
		var snaps map[string]map[string]virtualTimerState
		if s.virtualTasks() {
			if _, err := s.store.GetQueue(idleCtx, project, location, name); err != nil {
				return mapStoreErr(err)
			}
			tasks, err := s.store.ListTasks(idleCtx, project, location, name)
			if err != nil {
				return mapStoreErr(err)
			}
			snaps, err = s.engine.cancelTasksTimersWithSnapshotsTx(idleCtx, tasks)
			if err != nil {
				return err
			}
		}
		if derr := s.store.DeleteQueue(idleCtx, project, location, name); derr != nil {
			if snaps != nil {
				if rerr := s.engine.restoreTimerSnapshotsTx(idleCtx, snaps); rerr != nil {
					return errors.Join(mapStoreErr(derr), fmt.Errorf("restore queue timers after delete failure: %w", rerr))
				}
			}
			return mapStoreErr(derr)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if s.resources != nil {
		_ = s.resources.Delete(ctx, project, store.GlobalRegion, rtQueuePolicy, iamID(location, name))
	}
	return nil
}

// PurgeQueue deletes all tasks in a queue and records purgeTime.
func (s *Service) PurgeQueue(ctx context.Context, project, location, name string) (tasksstore.Queue, error) {
	var out tasksstore.Queue
	err := s.withVirtualIdle(ctx, "tasks.Service.PurgeQueue", func(idleCtx context.Context) error {
		if _, err := s.store.GetQueue(idleCtx, project, location, name); err != nil {
			return mapStoreErr(err)
		}
		var (
			tasks []tasksstore.Task
			snaps map[string]map[string]virtualTimerState
			err   error
		)
		if s.virtualTasks() {
			tasks, err = s.store.ListTasks(idleCtx, project, location, name)
			if err != nil {
				return mapStoreErr(err)
			}
			snaps, err = s.engine.cancelTasksTimersWithSnapshotsTx(idleCtx, tasks)
			if err != nil {
				return err
			}
		}
		if _, derr := s.store.DeleteTasks(idleCtx, project, location, name); derr != nil {
			if snaps != nil {
				if rerr := s.engine.restoreTimerSnapshotsTx(idleCtx, snaps); rerr != nil {
					return errors.Join(derr, fmt.Errorf("restore queue timers after purge failure: %w", rerr))
				}
			}
			return derr
		}
		updated, uerr := s.store.UpdateQueueAtomic(idleCtx, project, location, name, func(cur tasksstore.Queue) (tasksstore.Queue, error) {
			cur.PurgeTime = clock.Now()
			return cur, nil
		})
		if uerr != nil {
			if s.virtualTasks() {
				for _, t := range tasks {
					_ = s.store.CreateTask(idleCtx, t.ProjectID, t.Location, t.Queue, t)
				}
				if rerr := s.engine.restoreTimerSnapshotsTx(idleCtx, snaps); rerr != nil {
					return errors.Join(uerr, fmt.Errorf("restore purged tasks/timers: %w", rerr))
				}
			}
			return uerr
		}
		out = updated
		return nil
	})
	if err != nil {
		return tasksstore.Queue{}, err
	}
	return out, nil
}

// PauseQueue pauses a RUNNING queue.
func (s *Service) PauseQueue(ctx context.Context, project, location, name string) (tasksstore.Queue, error) {
	var out tasksstore.Queue
	err := s.withVirtualIdle(ctx, "tasks.Service.PauseQueue", func(idleCtx context.Context) error {
		virtual := s.virtualTasks()
		var previous tasksstore.Queue
		if virtual {
			prev, err := s.store.GetQueue(idleCtx, project, location, name)
			if err != nil {
				return mapStoreErr(err)
			}
			previous = prev
		}
		q, err := s.mutateQueueState(idleCtx, project, location, name, func(cur tasksstore.Queue) (tasksstore.Queue, error) {
			if cur.State != tasksstore.StateRunning {
				return cur, failedPrecondition("queue must be RUNNING to pause")
			}
			cur.State = tasksstore.StatePaused
			return cur, nil
		})
		if err != nil {
			return err
		}
		if s.engine != nil && virtual {
			tasks, lerr := s.store.ListTasks(idleCtx, project, location, name)
			if lerr != nil {
				if rerr := s.restoreQueue(idleCtx, previous); rerr != nil {
					return errors.Join(mapStoreErr(lerr), fmt.Errorf("rollback queue pause: %w", rerr))
				}
				return mapStoreErr(lerr)
			}
			if _, cerr := s.engine.cancelTasksTimersWithSnapshotsTx(idleCtx, tasks); cerr != nil {
				if rerr := s.restoreQueue(idleCtx, previous); rerr != nil {
					return errors.Join(cerr, fmt.Errorf("rollback queue pause: %w", rerr))
				}
				return cerr
			}
		}
		out = q
		return nil
	})
	if err != nil {
		return tasksstore.Queue{}, err
	}
	return out, nil
}

// ResumeQueue resumes a PAUSED or DISABLED queue.
func (s *Service) ResumeQueue(ctx context.Context, project, location, name string) (tasksstore.Queue, error) {
	var out tasksstore.Queue
	err := s.withVirtualIdle(ctx, "tasks.Service.ResumeQueue", func(idleCtx context.Context) error {
		virtual := s.virtualTasks()
		var previous tasksstore.Queue
		if virtual {
			prev, err := s.store.GetQueue(idleCtx, project, location, name)
			if err != nil {
				return mapStoreErr(err)
			}
			previous = prev
		}
		q, err := s.mutateQueueState(idleCtx, project, location, name, func(cur tasksstore.Queue) (tasksstore.Queue, error) {
			if cur.State == tasksstore.StateRunning {
				return cur, failedPrecondition("queue is already RUNNING")
			}
			cur.State = tasksstore.StateRunning
			return cur, nil
		})
		if err != nil {
			return err
		}
		if s.engine != nil && virtual {
			tasks, lerr := s.store.ListTasks(idleCtx, project, location, name)
			if lerr != nil {
				if rerr := s.restoreQueue(idleCtx, previous); rerr != nil {
					return errors.Join(mapStoreErr(lerr), fmt.Errorf("rollback queue resume: %w", rerr))
				}
				return mapStoreErr(lerr)
			}
			if _, serr := s.engine.syncTasksTimersSnapshotsTx(idleCtx, q, tasks, clock.Now()); serr != nil {
				if rerr := s.restoreQueue(idleCtx, previous); rerr != nil {
					return errors.Join(serr, fmt.Errorf("rollback queue resume: %w", rerr))
				}
				return serr
			}
		}
		out = q
		return nil
	})
	if err != nil {
		return tasksstore.Queue{}, err
	}
	return out, nil
}

func (s *Service) mutateQueueState(ctx context.Context, project, location, name string, mutate func(tasksstore.Queue) (tasksstore.Queue, error)) (tasksstore.Queue, error) {
	q, err := s.store.UpdateQueueAtomic(ctx, project, location, name, mutate)
	if err != nil {
		return tasksstore.Queue{}, mapStoreErr(err)
	}
	return q, nil
}

// --- helpers ---

func newTaskID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "task-" + hex.EncodeToString(b[:])
}

func invalidArgument(msg string) error {
	return model.NewProviderError("InvalidArgument", msg, 400)
}

func failedPrecondition(msg string) error {
	return model.NewProviderError("FailedPrecondition", msg, 400)
}

func mapStoreErr(err error) error {
	switch {
	case errors.Is(err, tasksstore.ErrNoSuchQueue):
		return model.NewProviderError("NotFound", "queue not found", 404)
	case errors.Is(err, tasksstore.ErrNoSuchTask):
		return model.NewProviderError("NotFound", "task not found", 404)
	case errors.Is(err, tasksstore.ErrAlreadyExists):
		return model.NewProviderError("AlreadyExists", "resource already exists", 409)
	default:
		return err
	}
}

func iamID(location, queue string) string { return location + "/" + queue }

func (s *Service) loadPolicy(ctx context.Context, project, location, queue string) policy.Policy {
	return policy.Load(ctx, s.resources, project, rtQueuePolicy, iamID(location, queue))
}
