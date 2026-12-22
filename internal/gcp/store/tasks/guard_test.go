package tasks

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/virtualtime"
)

func tasksStoreTestSlot(t *testing.T) (*virtualtime.VirtualTaskTracker, *virtualtime.EffectBoundary) {
	t.Helper()
	tr := virtualtime.NewVirtualTaskTracker("S-tasks", time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC))
	b := virtualtime.NewEffectBoundary()
	t.Cleanup(func() {
		b.ClearSlot(tr)
		tr.Close()
	})
	return tr, b
}

func TestTasksMemoryStoreGuardRejectsUntrackedMutationAndPoisonsSlot(t *testing.T) {
	tr, b := tasksStoreTestSlot(t)
	store := NewMemoryStoreWithEffectBoundary(b)
	ctx := context.Background()
	if err := store.CreateQueue(ctx, "p", "l", Queue{Name: "q1"}); err != nil {
		t.Fatalf("seed CreateQueue: %v", err)
	}
	if err := store.CreateTask(ctx, "p", "l", "q1", Task{Name: "t1"}); err != nil {
		t.Fatalf("seed CreateTask: %v", err)
	}

	b.BindSlot(tr)

	if err := store.CreateQueue(ctx, "p", "l", Queue{Name: "new"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked CreateQueue = %v, want VirtualTimeIncomplete", err)
	}
	if _, err := store.GetQueue(ctx, "p", "l", "new"); !errors.Is(err, ErrNoSuchQueue) {
		t.Fatalf("rejected CreateQueue mutated state: %v", err)
	}
	if err := store.UpdateQueue(ctx, "p", "l", Queue{Name: "q1"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked UpdateQueue = %v, want VirtualTimeIncomplete", err)
	}
	mutateCalled := false
	if _, err := store.UpdateQueueAtomic(ctx, "p", "l", "q1", func(q Queue) (Queue, error) {
		mutateCalled = true
		q.PurgeTime = time.Now()
		return q, nil
	}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked UpdateQueueAtomic = %v, want VirtualTimeIncomplete", err)
	}
	if mutateCalled {
		t.Fatal("untracked UpdateQueueAtomic invoked callback")
	}
	if err := store.DeleteQueue(ctx, "p", "l", "q1"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked DeleteQueue = %v, want VirtualTimeIncomplete", err)
	}
	if _, err := store.GetQueue(ctx, "p", "l", "q1"); err != nil {
		t.Fatalf("rejected DeleteQueue removed queue: %v", err)
	}

	if err := store.CreateTask(ctx, "p", "l", "q1", Task{Name: "t2"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked CreateTask = %v, want VirtualTimeIncomplete", err)
	}
	if _, err := store.GetTask(ctx, "p", "l", "q1", "t2"); !errors.Is(err, ErrNoSuchTask) {
		t.Fatalf("rejected CreateTask mutated state: %v", err)
	}
	taskMutateCalled := false
	if _, err := store.UpdateTaskAtomic(ctx, "p", "l", "q1", "t1", func(tk Task) (Task, error) {
		taskMutateCalled = true
		tk.DispatchCount = 9
		return tk, nil
	}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked UpdateTaskAtomic = %v, want VirtualTimeIncomplete", err)
	}
	if taskMutateCalled {
		t.Fatal("untracked UpdateTaskAtomic invoked callback")
	}
	if err := store.DeleteTask(ctx, "p", "l", "q1", "t1"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked DeleteTask = %v, want VirtualTimeIncomplete", err)
	}
	if _, err := store.DeleteTasks(ctx, "p", "l", "q1"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked DeleteTasks = %v, want VirtualTimeIncomplete", err)
	}
	if err := store.SetCmekConfig(ctx, "p", "l", CmekConfig{KmsKey: "k"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked SetCmekConfig = %v, want VirtualTimeIncomplete", err)
	}
	if err := store.DeleteCmekConfig(ctx, "p", "l"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked DeleteCmekConfig = %v, want VirtualTimeIncomplete", err)
	}
	store.Reset(ctx)
	if _, err := store.GetQueue(ctx, "p", "l", "q1"); err != nil {
		t.Fatalf("rejected Reset changed state: %v", err)
	}
	if err := store.Restore(ctx, strings.NewReader(`{"queues":{}}`)); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Restore = %v, want VirtualTimeIncomplete", err)
	}

	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("tracker state = %+v, want poisoned/non-quiescent", tr.Snapshot())
	}
	if tr.UntrackedMutations() != 12 {
		t.Fatalf("untracked mutations = %d, want 12", tr.UntrackedMutations())
	}
}

func TestTasksMemoryStoreGuardAcceptsTrackedMutations(t *testing.T) {
	tr, b := tasksStoreTestSlot(t)
	store := NewMemoryStoreWithEffectBoundary(b)
	ctx := context.Background()
	if err := store.CreateQueue(ctx, "p", "l", Queue{Name: "q1"}); err != nil {
		t.Fatalf("seed queue: %v", err)
	}
	b.BindSlot(tr)
	err := tr.Track(ctx, "handler", func(tctx context.Context) error {
		if err := store.CreateQueue(tctx, "p", "l", Queue{Name: "q2"}); err != nil {
			return err
		}
		if err := store.CreateTask(tctx, "p", "l", "q1", Task{Name: "t1"}); err != nil {
			return err
		}
		if _, err := store.UpdateTaskAtomic(tctx, "p", "l", "q1", "t1", func(tk Task) (Task, error) {
			tk.DispatchCount = 2
			return tk, nil
		}); err != nil {
			return err
		}
		if err := store.DeleteTask(tctx, "p", "l", "q1", "t1"); err != nil {
			return err
		}
		if _, err := store.DeleteTasks(tctx, "p", "l", "q1"); err != nil {
			return err
		}
		if err := store.DeleteQueue(tctx, "p", "l", "q2"); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatalf("tracked mutations: %v", err)
	}
	if tr.Poisoned() || !tr.Quiescent() || tr.UntrackedMutations() != 0 {
		t.Fatalf("tracker state = %+v, want clean quiescent", tr.Snapshot())
	}
}

func TestTasksMemoryStoreDefaultNilGuardPreservesBehavior(t *testing.T) {
	ctx := context.Background()
	for name, store := range map[string]*MemoryStore{
		"default": NewMemoryStore(),
		"nil":     NewMemoryStoreWithEffectBoundary(nil),
	} {
		t.Run(name, func(t *testing.T) {
			if err := store.CreateQueue(ctx, "p", "l", Queue{Name: "q1"}); err != nil {
				t.Fatalf("CreateQueue: %v", err)
			}
			if err := store.CreateTask(ctx, "p", "l", "q1", Task{Name: "t1"}); err != nil {
				t.Fatalf("CreateTask: %v", err)
			}
			if _, err := store.UpdateTaskAtomic(ctx, "p", "l", "q1", "t1", func(tk Task) (Task, error) {
				tk.DispatchCount = 1
				return tk, nil
			}); err != nil {
				t.Fatalf("UpdateTaskAtomic: %v", err)
			}
			if err := store.DeleteTask(ctx, "p", "l", "q1", "t1"); err != nil {
				t.Fatalf("DeleteTask: %v", err)
			}
			store.Reset(ctx)
		})
	}
}

func TestTasksMemoryStoreSetEffectBoundaryEnforcesGuard(t *testing.T) {
	tr, b := tasksStoreTestSlot(t)
	store := NewMemoryStore()
	store.SetEffectBoundary(b)
	b.BindSlot(tr)
	err := store.CreateQueue(context.Background(), "p", "l", Queue{Name: "q1"})
	if !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked CreateQueue after SetEffectBoundary = %v, want VirtualTimeIncomplete", err)
	}
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("tracker state = %+v, want poisoned/non-quiescent", tr.Snapshot())
	}
}

// TestTasksPostgresStoreGuardRejectsUntrackedMutationBeforeDB proves every
// Postgres write path enters the guard before touching the pool (a nil pool
// would panic on a missed guard).
func TestTasksPostgresStoreGuardRejectsUntrackedMutationBeforeDB(t *testing.T) {
	tr, b := tasksStoreTestSlot(t)
	store := NewPostgresStoreWithEffectBoundary(nil, b)
	b.BindSlot(tr)
	ctx := context.Background()

	if err := store.CreateQueue(ctx, "p", "l", Queue{Name: "q1"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres CreateQueue = %v, want VirtualTimeIncomplete", err)
	}
	if err := store.UpdateQueue(ctx, "p", "l", Queue{Name: "q1"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres UpdateQueue = %v, want VirtualTimeIncomplete", err)
	}
	mutateCalled := false
	if _, err := store.UpdateQueueAtomic(ctx, "p", "l", "q1", func(q Queue) (Queue, error) {
		mutateCalled = true
		return q, nil
	}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres UpdateQueueAtomic = %v, want VirtualTimeIncomplete", err)
	}
	if mutateCalled {
		t.Fatal("untracked Postgres UpdateQueueAtomic invoked callback")
	}
	if err := store.DeleteQueue(ctx, "p", "l", "q1"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres DeleteQueue = %v, want VirtualTimeIncomplete", err)
	}
	if err := store.CreateTask(ctx, "p", "l", "q1", Task{Name: "t1"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres CreateTask = %v, want VirtualTimeIncomplete", err)
	}
	taskMutateCalled := false
	if _, err := store.UpdateTaskAtomic(ctx, "p", "l", "q1", "t1", func(tk Task) (Task, error) {
		taskMutateCalled = true
		return tk, nil
	}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres UpdateTaskAtomic = %v, want VirtualTimeIncomplete", err)
	}
	if taskMutateCalled {
		t.Fatal("untracked Postgres UpdateTaskAtomic invoked callback")
	}
	if err := store.DeleteTask(ctx, "p", "l", "q1", "t1"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres DeleteTask = %v, want VirtualTimeIncomplete", err)
	}
	if _, err := store.DeleteTasks(ctx, "p", "l", "q1"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres DeleteTasks = %v, want VirtualTimeIncomplete", err)
	}
	if err := store.SetCmekConfig(ctx, "p", "l", CmekConfig{KmsKey: "k"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres SetCmekConfig = %v, want VirtualTimeIncomplete", err)
	}
	if err := store.DeleteCmekConfig(ctx, "p", "l"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres DeleteCmekConfig = %v, want VirtualTimeIncomplete", err)
	}
	store.Reset(ctx)
	if err := store.Restore(ctx, strings.NewReader(`{"queues":[]}`)); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres Restore = %v, want VirtualTimeIncomplete", err)
	}

	if !tr.Poisoned() || tr.Quiescent() || tr.UntrackedMutations() != 12 {
		t.Fatalf("tracker state after Postgres untracked writes: %+v", tr.Snapshot())
	}
}
