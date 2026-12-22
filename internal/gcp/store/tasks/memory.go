package tasks

import (
	"context"
	"sort"
	"strings"
	"sync"

	"jaiscloud/internal/virtualtime"
)

// MemoryStore is an in-memory Store.
type MemoryStore struct {
	mu     sync.RWMutex
	queues map[string]map[string]Queue // projectID+"/"+location → queue name → queue
	tasks  map[string]map[string]Task  // projectID+"/"+location+"/"+queue → task name → task
	cmek   map[string]CmekConfig       // projectID+"/"+location → CMEK config
	guard  *virtualtime.EffectBoundary
}

// NewMemoryStore returns an empty in-memory store with no virtual-time guard.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		queues: make(map[string]map[string]Queue),
		tasks:  make(map[string]map[string]Task),
		cmek:   make(map[string]CmekConfig),
	}
}

// NewMemoryStoreWithEffectBoundary returns an empty in-memory store whose
// mutating paths run through guard. A nil guard preserves default behavior.
func NewMemoryStoreWithEffectBoundary(guard *virtualtime.EffectBoundary) *MemoryStore {
	return &MemoryStore{
		queues: make(map[string]map[string]Queue),
		tasks:  make(map[string]map[string]Task),
		cmek:   make(map[string]CmekConfig),
		guard:  guard,
	}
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

func queueScope(projectID, location string) string { return projectID + "/" + location }
func taskScope(projectID, location, queue string) string {
	return projectID + "/" + location + "/" + queue
}

func (s *MemoryStore) CreateQueue(ctx context.Context, projectID, location string, q Queue) error {
	return s.guardMutation(ctx, "tasks.MemoryStore.CreateQueue", func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		key := queueScope(projectID, location)
		if s.queues[key] == nil {
			s.queues[key] = make(map[string]Queue)
		}
		if _, ok := s.queues[key][q.Name]; ok {
			return ErrAlreadyExists
		}
		q.ProjectID = projectID
		q.Location = location
		s.queues[key][q.Name] = q
		return nil
	})
}

func (s *MemoryStore) GetQueue(_ context.Context, projectID, location, name string) (Queue, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	q, ok := s.queues[queueScope(projectID, location)][name]
	if !ok {
		return Queue{}, ErrNoSuchQueue
	}
	return q, nil
}

func (s *MemoryStore) UpdateQueue(ctx context.Context, projectID, location string, q Queue) error {
	return s.guardMutation(ctx, "tasks.MemoryStore.UpdateQueue", func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		key := queueScope(projectID, location)
		if _, ok := s.queues[key][q.Name]; !ok {
			return ErrNoSuchQueue
		}
		q.ProjectID = projectID
		q.Location = location
		s.queues[key][q.Name] = q
		return nil
	})
}

func (s *MemoryStore) UpdateQueueAtomic(ctx context.Context, projectID, location, name string, mutate func(Queue) (Queue, error)) (Queue, error) {
	var next Queue
	err := s.guardMutation(ctx, "tasks.MemoryStore.UpdateQueueAtomic", func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		key := queueScope(projectID, location)
		current, ok := s.queues[key][name]
		if !ok {
			return ErrNoSuchQueue
		}
		mutated, err := mutate(current)
		if err != nil {
			return err
		}
		mutated.ProjectID = projectID
		mutated.Location = location
		mutated.Name = name
		s.queues[key][name] = mutated
		next = mutated
		return nil
	})
	if err != nil {
		return Queue{}, err
	}
	return next, nil
}

func (s *MemoryStore) DeleteQueue(ctx context.Context, projectID, location, name string) error {
	return s.guardMutation(ctx, "tasks.MemoryStore.DeleteQueue", func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		key := queueScope(projectID, location)
		if _, ok := s.queues[key][name]; !ok {
			return ErrNoSuchQueue
		}
		delete(s.queues[key], name)
		delete(s.tasks, taskScope(projectID, location, name))
		return nil
	})
}

func (s *MemoryStore) ListQueues(_ context.Context, projectID, location string) ([]Queue, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m := s.queues[queueScope(projectID, location)]
	result := make([]Queue, 0, len(m))
	for _, q := range m {
		result = append(result, q)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}

func (s *MemoryStore) ListQueuesByProject(_ context.Context, projectID string) ([]Queue, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	prefix := projectID + "/"
	var result []Queue
	for key, byName := range s.queues {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		for _, q := range byName {
			result = append(result, q)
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

func (s *MemoryStore) ListAllQueues(_ context.Context) ([]Queue, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make([]Queue, 0)
	for _, byName := range s.queues {
		for _, q := range byName {
			result = append(result, q)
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

func (s *MemoryStore) CreateTask(ctx context.Context, projectID, location, queue string, t Task) error {
	return s.guardMutation(ctx, "tasks.MemoryStore.CreateTask", func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		key := taskScope(projectID, location, queue)
		if s.tasks[key] == nil {
			s.tasks[key] = make(map[string]Task)
		}
		if _, ok := s.tasks[key][t.Name]; ok {
			return ErrAlreadyExists
		}
		t.ProjectID = projectID
		t.Location = location
		t.Queue = queue
		s.tasks[key][t.Name] = t
		return nil
	})
}

func (s *MemoryStore) GetTask(_ context.Context, projectID, location, queue, name string) (Task, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.tasks[taskScope(projectID, location, queue)][name]
	if !ok {
		return Task{}, ErrNoSuchTask
	}
	return t, nil
}

func (s *MemoryStore) UpdateTaskAtomic(ctx context.Context, projectID, location, queue, name string, mutate func(Task) (Task, error)) (Task, error) {
	var next Task
	err := s.guardMutation(ctx, "tasks.MemoryStore.UpdateTaskAtomic", func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		key := taskScope(projectID, location, queue)
		current, ok := s.tasks[key][name]
		if !ok {
			return ErrNoSuchTask
		}
		mutated, err := mutate(current)
		if err != nil {
			return err
		}
		mutated.ProjectID = projectID
		mutated.Location = location
		mutated.Queue = queue
		mutated.Name = name
		s.tasks[key][name] = mutated
		next = mutated
		return nil
	})
	if err != nil {
		return Task{}, err
	}
	return next, nil
}

func (s *MemoryStore) DeleteTask(ctx context.Context, projectID, location, queue, name string) error {
	return s.guardMutation(ctx, "tasks.MemoryStore.DeleteTask", func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		key := taskScope(projectID, location, queue)
		if _, ok := s.tasks[key][name]; !ok {
			return ErrNoSuchTask
		}
		delete(s.tasks[key], name)
		return nil
	})
}

func (s *MemoryStore) ListTasks(_ context.Context, projectID, location, queue string) ([]Task, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m := s.tasks[taskScope(projectID, location, queue)]
	result := make([]Task, 0, len(m))
	for _, t := range m {
		result = append(result, t)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}

func (s *MemoryStore) DeleteTasks(ctx context.Context, projectID, location, queue string) (int, error) {
	var n int
	err := s.guardMutation(ctx, "tasks.MemoryStore.DeleteTasks", func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		key := taskScope(projectID, location, queue)
		n = len(s.tasks[key])
		delete(s.tasks, key)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

func (s *MemoryStore) GetCmekConfig(_ context.Context, projectID, location string) (CmekConfig, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cfg, ok := s.cmek[queueScope(projectID, location)]
	if !ok {
		return CmekConfig{ProjectID: projectID, Location: location}, nil
	}
	return cfg, nil
}

func (s *MemoryStore) SetCmekConfig(ctx context.Context, projectID, location string, cfg CmekConfig) error {
	return s.guardMutation(ctx, "tasks.MemoryStore.SetCmekConfig", func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		cfg.ProjectID = projectID
		cfg.Location = location
		s.cmek[queueScope(projectID, location)] = cfg
		return nil
	})
}

func (s *MemoryStore) DeleteCmekConfig(ctx context.Context, projectID, location string) error {
	return s.guardMutation(ctx, "tasks.MemoryStore.DeleteCmekConfig", func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.cmek, queueScope(projectID, location))
		return nil
	})
}

func (s *MemoryStore) Reset(ctx context.Context) {
	_ = s.guardMutation(ctx, "tasks.MemoryStore.Reset", func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.queues = make(map[string]map[string]Queue)
		s.tasks = make(map[string]map[string]Task)
		s.cmek = make(map[string]CmekConfig)
		return nil
	})
}
