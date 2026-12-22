package scheduler

import (
	"context"
	"sort"
	"strings"
	"sync"

	"jaiscloud/internal/virtualtime"
)

// MemoryStore is an in-memory Store.
type MemoryStore struct {
	mu    sync.RWMutex
	jobs  map[string]map[string]Job // projectID+"/"+location → job name → job
	guard *virtualtime.EffectBoundary
}

// NewMemoryStore returns an empty in-memory store with no virtual-time guard.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{jobs: make(map[string]map[string]Job)}
}

// NewMemoryStoreWithEffectBoundary returns an empty in-memory store whose
// mutating paths run through guard. A nil guard preserves default behavior.
func NewMemoryStoreWithEffectBoundary(guard *virtualtime.EffectBoundary) *MemoryStore {
	return &MemoryStore{jobs: make(map[string]map[string]Job), guard: guard}
}

// SetEffectBoundary attaches or clears the virtual-time guard. Call it before
// serving concurrent traffic.
func (s *MemoryStore) SetEffectBoundary(guard *virtualtime.EffectBoundary) {
	s.guard = guard
}

func (s *MemoryStore) guardMutation(ctx context.Context, name string, fn func() error) error {
	if s.guard == nil {
		return fn()
	}
	return s.guard.Mutate(ctx, name, fn)
}

func jobScope(projectID, location string) string { return projectID + "/" + location }

func (s *MemoryStore) CreateJob(ctx context.Context, projectID, location string, j Job) error {
	return s.guardMutation(ctx, "scheduler.MemoryStore.CreateJob", func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		key := jobScope(projectID, location)
		if s.jobs[key] == nil {
			s.jobs[key] = make(map[string]Job)
		}
		if _, ok := s.jobs[key][j.Name]; ok {
			return ErrAlreadyExists
		}
		j.ProjectID = projectID
		j.Location = location
		s.jobs[key][j.Name] = j
		return nil
	})
}

func (s *MemoryStore) GetJob(_ context.Context, projectID, location, name string) (Job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	j, ok := s.jobs[jobScope(projectID, location)][name]
	if !ok {
		return Job{}, ErrNoSuchJob
	}
	return j, nil
}

func (s *MemoryStore) UpdateJob(ctx context.Context, projectID, location string, j Job) error {
	return s.guardMutation(ctx, "scheduler.MemoryStore.UpdateJob", func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		key := jobScope(projectID, location)
		if _, ok := s.jobs[key][j.Name]; !ok {
			return ErrNoSuchJob
		}
		j.ProjectID = projectID
		j.Location = location
		s.jobs[key][j.Name] = j
		return nil
	})
}

func (s *MemoryStore) UpdateJobAtomic(ctx context.Context, projectID, location, name string, mutate func(Job) (Job, error)) (Job, error) {
	var next Job
	err := s.guardMutation(ctx, "scheduler.MemoryStore.UpdateJobAtomic", func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		key := jobScope(projectID, location)
		current, ok := s.jobs[key][name]
		if !ok {
			return ErrNoSuchJob
		}
		mutated, err := mutate(current)
		if err != nil {
			return err
		}
		mutated.ProjectID = projectID
		mutated.Location = location
		s.jobs[key][name] = mutated
		next = mutated
		return nil
	})
	if err != nil {
		return Job{}, err
	}
	return next, nil
}

func (s *MemoryStore) DeleteJob(ctx context.Context, projectID, location, name string) error {
	return s.guardMutation(ctx, "scheduler.MemoryStore.DeleteJob", func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		key := jobScope(projectID, location)
		if _, ok := s.jobs[key][name]; !ok {
			return ErrNoSuchJob
		}
		delete(s.jobs[key], name)
		return nil
	})
}

func (s *MemoryStore) ListJobs(_ context.Context, projectID, location string) ([]Job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m := s.jobs[jobScope(projectID, location)]
	result := make([]Job, 0, len(m))
	for _, j := range m {
		result = append(result, j)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}

func (s *MemoryStore) ListJobsByProject(_ context.Context, projectID string) ([]Job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	prefix := projectID + "/"
	var result []Job
	for key, m := range s.jobs {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		for _, j := range m {
			result = append(result, j)
		}
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].Location != result[j].Location {
			return result[i].Location < result[j].Location
		}
		return result[i].Name < result[j].Name
	})
	return result, nil
}

func (s *MemoryStore) ListAllJobs(_ context.Context) ([]Job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var result []Job
	for _, m := range s.jobs {
		for _, j := range m {
			result = append(result, j)
		}
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].ProjectID != result[j].ProjectID {
			return result[i].ProjectID < result[j].ProjectID
		}
		if result[i].Location != result[j].Location {
			return result[i].Location < result[j].Location
		}
		return result[i].Name < result[j].Name
	})
	return result, nil
}

func (s *MemoryStore) Reset(ctx context.Context) {
	_ = s.guardMutation(ctx, "scheduler.MemoryStore.Reset", func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.jobs = make(map[string]map[string]Job)
		return nil
	})
}
