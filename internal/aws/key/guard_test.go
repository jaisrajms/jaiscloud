package key

import (
	"context"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/virtualtime"
)

func keyGuardSlot(t *testing.T) (*virtualtime.VirtualTaskTracker, *virtualtime.EffectBoundary) {
	t.Helper()
	tr := virtualtime.NewVirtualTaskTracker("S-key-guard", time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC))
	b := virtualtime.NewEffectBoundary()
	t.Cleanup(func() {
		b.ClearSlot(tr)
		tr.Close()
	})
	return tr, b
}

// TestPostgresKeyStoreGuardRejectsUntrackedMutationBeforeDB proves every
// PostgresKeyStore mutation enters the guard before touching the pool (a nil
// pool would panic on a missed guard).
func TestPostgresKeyStoreGuardRejectsUntrackedMutationBeforeDB(t *testing.T) {
	tr, b := keyGuardSlot(t)
	s := NewPostgresKeyStore(nil, nil)
	s.SetEffectBoundary(b)
	b.BindSlot(tr)
	ctx := context.Background()

	if err := s.CreateKey(ctx, KeyEntry{KeyID: "k1"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres CreateKey = %v, want VirtualTimeIncomplete", err)
	}
	if err := s.UpdateKey(ctx, KeyEntry{KeyID: "k1"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres UpdateKey = %v, want VirtualTimeIncomplete", err)
	}
	if err := s.DeleteKey(ctx, "k1"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres DeleteKey = %v, want VirtualTimeIncomplete", err)
	}
	if err := s.CreateAlias(ctx, AliasEntry{AliasName: "alias/a"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres CreateAlias = %v, want VirtualTimeIncomplete", err)
	}
	if err := s.DeleteAlias(ctx, "a", "r", "alias/a"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres DeleteAlias = %v, want VirtualTimeIncomplete", err)
	}
	if err := s.CreateGrant(ctx, GrantEntry{GrantID: "g1"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres CreateGrant = %v, want VirtualTimeIncomplete", err)
	}
	if err := s.RevokeGrant(ctx, "g1"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres RevokeGrant = %v, want VirtualTimeIncomplete", err)
	}
	if err := s.StoreDEK(ctx, []byte("dek")); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres StoreDEK = %v, want VirtualTimeIncomplete", err)
	}
	if err := s.Restore(ctx, strings.NewReader(`{}`)); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres Restore = %v, want VirtualTimeIncomplete", err)
	}
	s.Reset(ctx)
	s.ResetScope("a", "r")
	s.ResetAccount("a")

	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("tracker state = %+v, want poisoned/non-quiescent", tr.Snapshot())
	}
	if tr.UntrackedMutations() != 12 {
		t.Fatalf("untracked mutations = %d, want 12", tr.UntrackedMutations())
	}
}

func TestKeyMemoryStoreGuardAcceptsTrackedMutations(t *testing.T) {
	tr, b := keyGuardSlot(t)
	store := NewMemoryKeyStore()
	store.SetEffectBoundary(b)
	ctx := context.Background()
	if err := store.CreateKey(ctx, KeyEntry{KeyID: "seed", Enabled: true}); err != nil {
		t.Fatalf("seed CreateKey: %v", err)
	}
	b.BindSlot(tr)
	err := tr.Track(ctx, "handler", func(tctx context.Context) error {
		if err := store.CreateKey(tctx, KeyEntry{KeyID: "k1", Enabled: true}); err != nil {
			return err
		}
		e, err := store.GetKey(tctx, "k1")
		if err != nil {
			return err
		}
		e.Description = "updated"
		if err := store.UpdateKey(tctx, e); err != nil {
			return err
		}
		if err := store.DeleteKey(tctx, "k1"); err != nil {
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

func TestKeyProviderPropagatesGuardToStore(t *testing.T) {
	tr, b := keyGuardSlot(t)
	dek, _ := Generate32()
	store := NewMemoryKeyStore()
	p := New(store, nil, dek)
	p.SetEffectBoundary(b)
	b.BindSlot(tr)
	err := store.CreateKey(context.Background(), KeyEntry{KeyID: "blocked"})
	if !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("provider SetEffectBoundary did not propagate to store: err=%v", err)
	}
	if !tr.Poisoned() {
		t.Fatalf("tracker not poisoned: %+v", tr.Snapshot())
	}
}
