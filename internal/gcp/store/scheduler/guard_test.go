package scheduler

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/virtualtime"
)

func schedulerTestSlot(t *testing.T) (*virtualtime.VirtualTaskTracker, *virtualtime.EffectBoundary) {
	t.Helper()
	tr := virtualtime.NewVirtualTaskTracker("S1", time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC))
	b := virtualtime.NewEffectBoundary()
	t.Cleanup(func() {
		b.ClearSlot(tr)
		tr.Close()
	})
	return tr, b
}

// TestMemoryStoreGuardRejectsUntrackedMutationAndPoisonsSlot is the M1 H4/Q2
// negative test against a real production store path: the guard must reject
// untracked writes itself (without the test hand-poisoning the tracker), leave
// state unchanged, and poison the slot so quiescence fails.
func TestMemoryStoreGuardRejectsUntrackedMutationAndPoisonsSlot(t *testing.T) {
	tr, b := schedulerTestSlot(t)
	store := NewMemoryStoreWithEffectBoundary(b)

	// Seed an accepted idle mutation before the slot fence is acquired.
	seed := Job{Name: "j1", Description: "orig", Schedule: "* * * * *", TimeZone: "UTC", Target: TargetHTTP}
	if err := store.CreateJob(context.Background(), "p", "l", seed); err != nil {
		t.Fatalf("idle seed CreateJob: %v", err)
	}

	b.BindSlot(tr)

	// Create: rejected, nothing persisted.
	err := store.CreateJob(context.Background(), "p", "l", Job{Name: "new"})
	if !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked CreateJob error = %v, want VirtualTimeIncomplete", err)
	}
	if _, getErr := store.GetJob(context.Background(), "p", "l", "new"); !errors.Is(getErr, ErrNoSuchJob) {
		t.Fatalf("rejected CreateJob mutated state: GetJob err = %v", getErr)
	}

	// Update: rejected, original job unchanged.
	err = store.UpdateJob(context.Background(), "p", "l", Job{Name: "j1", Description: "changed"})
	if !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked UpdateJob error = %v, want VirtualTimeIncomplete", err)
	}
	if got, getErr := store.GetJob(context.Background(), "p", "l", "j1"); getErr != nil || got.Description != "orig" {
		t.Fatalf("rejected UpdateJob changed state: got=%+v err=%v", got, getErr)
	}

	// UpdateJobAtomic: rejected before the callback runs, job unchanged.
	mutateCalled := false
	_, err = store.UpdateJobAtomic(context.Background(), "p", "l", "j1", func(j Job) (Job, error) {
		mutateCalled = true
		j.Description = "atomic"
		return j, nil
	})
	if !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked UpdateJobAtomic error = %v, want VirtualTimeIncomplete", err)
	}
	if mutateCalled {
		t.Fatal("untracked UpdateJobAtomic invoked its mutation callback")
	}
	if got, getErr := store.GetJob(context.Background(), "p", "l", "j1"); getErr != nil || got.Description != "orig" {
		t.Fatalf("rejected UpdateJobAtomic changed state: got=%+v err=%v", got, getErr)
	}

	// Delete: rejected, job still present.
	err = store.DeleteJob(context.Background(), "p", "l", "j1")
	if !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked DeleteJob error = %v, want VirtualTimeIncomplete", err)
	}
	if _, getErr := store.GetJob(context.Background(), "p", "l", "j1"); getErr != nil {
		t.Fatalf("rejected DeleteJob removed job: GetJob err = %v", getErr)
	}

	// Reset has no error return in the Store interface, but it must still be
	// rejected and leave state intact.
	store.Reset(context.Background())
	if got, getErr := store.GetJob(context.Background(), "p", "l", "j1"); getErr != nil || got.Description != "orig" {
		t.Fatalf("rejected Reset changed state: got=%+v err=%v", got, getErr)
	}

	if !tr.Poisoned() {
		t.Fatalf("tracker not poisoned by untracked mutations: %+v", tr.Snapshot())
	}
	if tr.Quiescent() {
		t.Fatalf("poisoned tracker reported quiescent: %+v", tr.Snapshot())
	}
	if got := tr.UntrackedMutations(); got != 5 {
		t.Fatalf("untracked mutations = %d, want 5", got)
	}
	if !b.Poisoned() || b.Quiescent() {
		t.Fatalf("boundary state after untracked mutations: poisoned=%v quiescent=%v", b.Poisoned(), b.Quiescent())
	}
	if !strings.Contains(tr.PoisonReason(), "untracked mutation") {
		t.Fatalf("poison reason = %q, want untracked mutation detail", tr.PoisonReason())
	}
}

func TestMemoryStoreGuardAcceptsTrackedSlotMutations(t *testing.T) {
	tr, b := schedulerTestSlot(t)
	store := NewMemoryStoreWithEffectBoundary(b)
	seed := Job{Name: "j1", Description: "orig", Schedule: "* * * * *", TimeZone: "UTC", Target: TargetHTTP}
	if err := store.CreateJob(context.Background(), "p", "l", seed); err != nil {
		t.Fatalf("idle seed CreateJob: %v", err)
	}
	b.BindSlot(tr)

	err := tr.Track(context.Background(), "handler", func(ctx context.Context) error {
		if err := store.CreateJob(ctx, "p", "l", Job{Name: "j2"}); err != nil {
			return err
		}
		updated := seed
		updated.Description = "tracked"
		if err := store.UpdateJob(ctx, "p", "l", updated); err != nil {
			return err
		}
		next, err := store.UpdateJobAtomic(ctx, "p", "l", "j1", func(j Job) (Job, error) {
			j.Description = "atomic"
			return j, nil
		})
		if err != nil {
			return err
		}
		if next.Description != "atomic" {
			t.Fatalf("tracked UpdateJobAtomic result = %+v", next)
		}
		return store.DeleteJob(ctx, "p", "l", "j2")
	})
	if err != nil {
		t.Fatalf("tracked mutations: %v", err)
	}
	if tr.Poisoned() || !tr.Quiescent() || tr.UntrackedMutations() != 0 {
		t.Fatalf("tracker state after tracked mutations: %+v", tr.Snapshot())
	}
	if got, getErr := store.GetJob(context.Background(), "p", "l", "j1"); getErr != nil || got.Description != "atomic" {
		t.Fatalf("tracked update not persisted: got=%+v err=%v", got, getErr)
	}
	if _, getErr := store.GetJob(context.Background(), "p", "l", "j2"); !errors.Is(getErr, ErrNoSuchJob) {
		t.Fatalf("tracked delete left job: err=%v", getErr)
	}

	if err := tr.Track(context.Background(), "reset", func(ctx context.Context) error {
		store.Reset(ctx)
		return nil
	}); err != nil {
		t.Fatalf("tracked reset: %v", err)
	}
	if all, listErr := store.ListAllJobs(context.Background()); listErr != nil || len(all) != 0 {
		t.Fatalf("tracked Reset left %d jobs (err=%v)", len(all), listErr)
	}
	if !tr.Quiescent() || tr.Poisoned() {
		t.Fatalf("tracker state after tracked reset: %+v", tr.Snapshot())
	}
}

func TestMemoryStoreDefaultNilGuardPreservesBehavior(t *testing.T) {
	ctx := context.Background()
	for name, store := range map[string]*MemoryStore{
		"default": NewMemoryStore(),
		"nil":     NewMemoryStoreWithEffectBoundary(nil),
	} {
		t.Run(name, func(t *testing.T) {
			if err := store.CreateJob(ctx, "p", "l", Job{Name: "j1", Description: "a"}); err != nil {
				t.Fatalf("CreateJob: %v", err)
			}
			if err := store.UpdateJob(ctx, "p", "l", Job{Name: "j1", Description: "b"}); err != nil {
				t.Fatalf("UpdateJob: %v", err)
			}
			if _, err := store.UpdateJobAtomic(ctx, "p", "l", "j1", func(j Job) (Job, error) {
				j.Description = "c"
				return j, nil
			}); err != nil {
				t.Fatalf("UpdateJobAtomic: %v", err)
			}
			if got, err := store.GetJob(ctx, "p", "l", "j1"); err != nil || got.Description != "c" {
				t.Fatalf("GetJob = %+v, %v", got, err)
			}
			if err := store.Restore(ctx, strings.NewReader(`{"jobs":{"p/l":{"j1":{"name":"j1"}}}}`)); err != nil {
				t.Fatalf("Restore: %v", err)
			}
			if err := store.DeleteJob(ctx, "p", "l", "j1"); err != nil {
				t.Fatalf("DeleteJob: %v", err)
			}
			store.Reset(ctx)
			if all, err := store.ListAllJobs(ctx); err != nil || len(all) != 0 {
				t.Fatalf("ListAllJobs = %d, %v", len(all), err)
			}
		})
	}
}

func TestMemoryStoreSetEffectBoundaryEnforcesGuard(t *testing.T) {
	tr, b := schedulerTestSlot(t)
	store := NewMemoryStore()
	store.SetEffectBoundary(b)
	b.BindSlot(tr)

	err := store.CreateJob(context.Background(), "p", "l", Job{Name: "j1"})
	if !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked CreateJob after SetEffectBoundary = %v, want VirtualTimeIncomplete", err)
	}
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("tracker state = %+v, want poisoned/non-quiescent", tr.Snapshot())
	}
}

// TestPostgresStoreGuardRejectsUntrackedMutationBeforeDB proves every Postgres
// write path enters the guard before touching the database: the pool is nil,
// so a missed guard would panic rather than return VirtualTimeIncomplete.
func TestPostgresStoreGuardRejectsUntrackedMutationBeforeDB(t *testing.T) {
	tr, b := schedulerTestSlot(t)
	store := NewPostgresStoreWithEffectBoundary(nil, b)
	b.BindSlot(tr)
	ctx := context.Background()

	if err := store.CreateJob(ctx, "p", "l", Job{Name: "j1"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres CreateJob = %v, want VirtualTimeIncomplete", err)
	}
	if err := store.UpdateJob(ctx, "p", "l", Job{Name: "j1"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres UpdateJob = %v, want VirtualTimeIncomplete", err)
	}
	mutateCalled := false
	if _, err := store.UpdateJobAtomic(ctx, "p", "l", "j1", func(j Job) (Job, error) {
		mutateCalled = true
		return j, nil
	}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres UpdateJobAtomic = %v, want VirtualTimeIncomplete", err)
	}
	if mutateCalled {
		t.Fatal("untracked Postgres UpdateJobAtomic invoked its mutation callback")
	}
	if err := store.DeleteJob(ctx, "p", "l", "j1"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres DeleteJob = %v, want VirtualTimeIncomplete", err)
	}
	store.Reset(ctx)
	if err := store.Restore(ctx, strings.NewReader(`{"jobs":[]}`)); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres Restore = %v, want VirtualTimeIncomplete", err)
	}

	if !tr.Poisoned() || tr.Quiescent() || tr.UntrackedMutations() != 6 {
		t.Fatalf("tracker state after Postgres untracked writes: %+v", tr.Snapshot())
	}
}
