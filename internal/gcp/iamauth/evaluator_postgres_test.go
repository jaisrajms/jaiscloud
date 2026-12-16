//go:build gcp_persistence

package iamauth

import (
	"context"
	"encoding/json"
	"os"
	"testing"

	"jaiscloud/internal/gcp/policy"
	gcpstore "jaiscloud/internal/gcp/store"
	"jaiscloud/internal/store"
)

func putPolicyOnStore(t *testing.T, s store.ResourceStore, account, typ, id string, bindings []any) {
	t.Helper()
	raw, _ := json.Marshal(policy.Policy{Version: 1, Etag: "e", Bindings: bindings})
	if err := s.Upsert(context.Background(), account, store.GlobalRegion, store.ResourceEntry{Type: typ, ID: id, Data: raw}); err != nil {
		t.Fatal(err)
	}
}

func TestEvaluatorPostgresParity(t *testing.T) {
	dsn := os.Getenv("JAISCLOUD_DSN")
	if dsn == "" {
		t.Skip("JAISCLOUD_DSN not set — skipping Postgres store test")
	}
	ctx := context.Background()
	pg, err := store.NewPostgresResourceStore(ctx, dsn, "gcp")
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer pg.Close()
	if err := store.RunMigrations(ctx, pg.Pool(), "gcp", gcpstore.MigrationFS, "gcp"); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	var res store.ResourceStore = pg
	res.Reset(ctx)
	defer res.Reset(ctx)
	ev := NewEvaluator(res)
	putPolicyOnStore(t, res, "proj", GCSPolicyTypeBucket, "bkt", []any{binding("roles/storage.objectViewer", "allUsers")})
	obj := GCSObjectResource("proj", "bkt", "obj")
	if ok, err := ev.Allowed(ctx, AnonymousPrincipal(), "storage.objects.get", obj); err != nil || !ok {
		t.Fatalf("postgres allow = (%v,%v), want true", ok, err)
	}
	if ok, _ := ev.Allowed(ctx, AnonymousPrincipal(), "storage.objects.delete", obj); ok {
		t.Fatal("postgres ungranted permission allowed")
	}
}
