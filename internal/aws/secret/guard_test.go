package secret

import (
	"context"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/model"
	"jaiscloud/internal/virtualtime"
)

func secretGuardSlot(t *testing.T) (*virtualtime.VirtualTaskTracker, *virtualtime.EffectBoundary) {
	t.Helper()
	tr := virtualtime.NewVirtualTaskTracker("S-secret-guard", time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC))
	b := virtualtime.NewEffectBoundary()
	t.Cleanup(func() {
		b.ClearSlot(tr)
		tr.Close()
	})
	return tr, b
}

// TestPostgresSecretStoreGuardRejectsUntrackedMutationBeforeDB proves every
// PostgresSecretStore mutation enters the guard before touching the pool (a nil
// pool would panic on a missed guard).
func TestPostgresSecretStoreGuardRejectsUntrackedMutationBeforeDB(t *testing.T) {
	tr, b := secretGuardSlot(t)
	s := NewPostgresSecretStore(nil)
	s.SetEffectBoundary(b)
	b.BindSlot(tr)
	ctx := context.Background()

	if err := s.CreateSecret(ctx, SecretEntry{SecretID: "s1", Name: "s1"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres CreateSecret = %v, want VirtualTimeIncomplete", err)
	}
	if err := s.UpdateSecret(ctx, SecretEntry{SecretID: "s1"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres UpdateSecret = %v, want VirtualTimeIncomplete", err)
	}
	if err := s.DeleteSecret(ctx, "s1"); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres DeleteSecret = %v, want VirtualTimeIncomplete", err)
	}
	if err := s.PutVersion(ctx, VersionEntry{SecretID: "s1", VersionID: "v1"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres PutVersion = %v, want VirtualTimeIncomplete", err)
	}
	if err := s.UpdateVersionStages(ctx, "s1", "v1", nil); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres UpdateVersionStages = %v, want VirtualTimeIncomplete", err)
	}
	if err := s.DeleteVersionsByIDs(ctx, "s1", []string{"v1"}); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked Postgres DeleteVersionsByIDs = %v, want VirtualTimeIncomplete", err)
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
	if tr.UntrackedMutations() != 10 {
		t.Fatalf("untracked mutations = %d, want 10", tr.UntrackedMutations())
	}
}

func TestSecretMemoryStoreGuardAcceptsTrackedMutations(t *testing.T) {
	tr, b := secretGuardSlot(t)
	store := NewMemorySecretStore()
	store.SetEffectBoundary(b)
	ctx := context.Background()
	if err := store.CreateSecret(ctx, SecretEntry{SecretID: "seed", Name: "seed"}); err != nil {
		t.Fatalf("seed CreateSecret: %v", err)
	}
	b.BindSlot(tr)
	err := tr.Track(ctx, "handler", func(tctx context.Context) error {
		if err := store.CreateSecret(tctx, SecretEntry{SecretID: "s1", Name: "s1", AccountID: "a", Region: "r"}); err != nil {
			return err
		}
		e, err := store.GetSecret(tctx, "s1")
		if err != nil {
			return err
		}
		e.Description = "updated"
		if err := store.UpdateSecret(tctx, e); err != nil {
			return err
		}
		if err := store.DeleteSecret(tctx, "s1"); err != nil {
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

func TestSecretProviderPropagatesGuardToStore(t *testing.T) {
	tr, b := secretGuardSlot(t)
	store := NewMemorySecretStore()
	p := New(store, &model.NoopKeyEncryptor{})
	p.SetEffectBoundary(b)
	b.BindSlot(tr)
	err := store.CreateSecret(context.Background(), SecretEntry{SecretID: "blocked", Name: "blocked"})
	if !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("provider SetEffectBoundary did not propagate to store: err=%v", err)
	}
	if !tr.Poisoned() {
		t.Fatalf("tracker not poisoned: %+v", tr.Snapshot())
	}
}
