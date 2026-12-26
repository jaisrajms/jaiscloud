package pubsub

import (
	"context"
	"errors"
	"testing"
	"time"

	"jaiscloud/internal/virtualtime"
)

func pubsubStoreTestSlot(t *testing.T) (*virtualtime.VirtualTaskTracker, *virtualtime.EffectBoundary) {
	t.Helper()
	tr := virtualtime.NewVirtualTaskTracker("S1", time.Date(2026, 3, 1, 1, 0, 0, 0, time.UTC))
	b := virtualtime.NewEffectBoundary()
	t.Cleanup(func() { b.ClearSlot(tr); tr.Close() })
	return tr, b
}

func TestMemoryMessagesGuardRejectsUntrackedMutationAndPoisonsSlot(t *testing.T) {
	tr, b := pubsubStoreTestSlot(t)
	s := NewMemoryMessagesWithEffectBoundary(b)
	ctx := context.Background()
	now := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	if err := s.Put(ctx, Message{Subscription: "sub", MessageID: "m1", PublishTime: now}); err != nil {
		t.Fatal(err)
	}
	// A read remains allowed during the fence and must not mutate cache state.
	seed := virtualtime.NewVirtualTaskTracker("seed", now)
	seed.Close()
	b.BindSlot(tr)

	if _, err := s.NextID(ctx); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked NextID = %v, want Incomplete", err)
	}
	if err := s.Put(ctx, Message{Subscription: "sub", MessageID: "m2"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Put = %v, want Incomplete", err)
	}
	if _, err := s.Pull(ctx, "sub", 10, 10, 0, now); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Pull = %v, want Incomplete", err)
	}
	if err := s.Acknowledge(ctx, "sub", "m1"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Acknowledge = %v, want Incomplete", err)
	}
	if err := s.ModifyAckDeadline(ctx, "sub", []string{"sub/m1"}, 30, now); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked ModifyAckDeadline = %v, want Incomplete", err)
	}
	if err := s.UpdateDeliveryAttempt(ctx, "sub", "m1", 2); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked UpdateDeliveryAttempt = %v, want Incomplete", err)
	}
	if err := s.BumpDeliveryVersions(ctx, "sub", []string{"m1"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked BumpDeliveryVersions = %v, want Incomplete", err)
	}
	if err := s.Delete(ctx, "sub", "m1"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Delete = %v, want Incomplete", err)
	}
	s.Reset(ctx)
	// A read is allowed and unchanged.
	if msgs, err := s.List(ctx, "sub"); err != nil || len(msgs) != 1 || msgs[0].MessageID != "m1" || msgs[0].DeliveryAttempt != 0 {
		t.Fatalf("state changed by rejected mutations: %+v, %v", msgs, err)
	}
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("tracker state = %+v, want poisoned/non-quiescent", tr.Snapshot())
	}
	if got := tr.UntrackedMutations(); got != 9 {
		t.Fatalf("untracked mutations = %d, want 9", got)
	}
	if !b.Poisoned() || b.Quiescent() {
		t.Fatalf("boundary state poisoned=%v quiescent=%v", b.Poisoned(), b.Quiescent())
	}
}

func TestMemoryMessagesGuardAcceptsTrackedSlotMutations(t *testing.T) {
	tr, b := pubsubStoreTestSlot(t)
	s := NewMemoryMessagesWithEffectBoundary(b)
	ctx := context.Background()
	now := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	if err := s.Put(ctx, Message{Subscription: "sub", MessageID: "m1", PublishTime: now}); err != nil {
		t.Fatal(err)
	}
	b.BindSlot(tr)
	err := tr.Track(ctx, "handler", func(tctx context.Context) error {
		if _, err := s.NextID(tctx); err != nil {
			return err
		}
		msgs, err := s.Pull(tctx, "sub", 1, 10, 0, now)
		if err != nil || len(msgs) != 1 {
			return errors.Join(err, errors.New("pull did not claim"))
		}
		if err := s.ModifyAckDeadline(tctx, "sub", []string{"sub/m1"}, 30, now); err != nil {
			return err
		}
		if err := s.Acknowledge(tctx, "sub", "m1"); err != nil {
			return err
		}
		if err := s.Put(tctx, Message{Subscription: "sub", MessageID: "m2", PublishTime: now}); err != nil {
			return err
		}
		if err := s.Delete(tctx, "sub", "m2"); err != nil {
			return err
		}
		s.Reset(tctx)
		return nil
	})
	if err != nil {
		t.Fatalf("tracked mutations: %v", err)
	}
	if tr.Poisoned() || !tr.Quiescent() || tr.UntrackedMutations() != 0 {
		t.Fatalf("tracker after tracked mutations = %+v", tr.Snapshot())
	}
	if all, err := s.List(ctx, "sub"); err != nil || len(all) != 0 {
		t.Fatalf("tracked Reset left %d messages, err=%v", len(all), err)
	}
}

func TestMemoryMessagesDefaultNilGuardPreservesBehavior(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	for name, s := range map[string]*MemoryMessages{
		"default": NewMemoryMessages(),
		"nil":     NewMemoryMessagesWithEffectBoundary(nil),
	} {
		t.Run(name, func(t *testing.T) {
			if err := s.Put(ctx, Message{Subscription: "s", MessageID: "1", PublishTime: now}); err != nil {
				t.Fatal(err)
			}
			if msgs, err := s.Pull(ctx, "s", 1, 10, 0, now); err != nil || len(msgs) != 1 {
				t.Fatalf("Pull = %d, %v", len(msgs), err)
			}
			if err := s.Acknowledge(ctx, "s", "1"); err != nil {
				t.Fatal(err)
			}
			s.Reset(ctx)
		})
	}
}

func TestPostgresMessagesGuardRejectsUntrackedBeforeDB(t *testing.T) {
	tr, b := pubsubStoreTestSlot(t)
	s := NewPostgresMessagesWithEffectBoundary(nil, b)
	b.BindSlot(tr)
	ctx := context.Background()
	now := time.Now()
	if _, err := s.NextID(ctx); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked NextID = %v", err)
	}
	if err := s.Put(ctx, Message{}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Put = %v", err)
	}
	if _, err := s.Pull(ctx, "s", 1, 1, 0, now); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Pull = %v", err)
	}
	if err := s.Acknowledge(ctx, "s", "1"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Acknowledge = %v", err)
	}
	if err := s.Delete(ctx, "s", "1"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Delete = %v", err)
	}
	if err := s.UpdateDeliveryAttempt(ctx, "s", "1", 1); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked UpdateDeliveryAttempt = %v", err)
	}
	if err := s.BumpDeliveryVersions(ctx, "s", []string{"1"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked BumpDeliveryVersions = %v", err)
	}
	if err := s.ModifyAckDeadline(ctx, "s", []string{"s/1"}, 10, now); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked ModifyAckDeadline = %v", err)
	}
	s.Reset(ctx)
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("tracker = %+v", tr.Snapshot())
	}
}
