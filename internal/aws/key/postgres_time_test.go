package key_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"jaiscloud/internal/aws/key"
	awsstore "jaiscloud/internal/aws/store"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/store"
)

func openKeyPostgres(t *testing.T) *key.PostgresKeyStore {
	t.Helper()
	dsn := os.Getenv("JAISCLOUD_DSN")
	if dsn == "" {
		t.Skip("JAISCLOUD_DSN not set — skipping Postgres KMS clock test")
	}
	ctx := context.Background()
	pg, err := store.NewPostgresResourceStore(ctx, dsn, "aws")
	require.NoError(t, err)
	t.Cleanup(pg.Close)
	require.NoError(t, store.RunMigrations(ctx, pg.Pool(), "aws", awsstore.MigrationFS, "aws"))
	ks := key.NewPostgresKeyStore(pg.Pool(), nil)
	ks.Reset(ctx)
	t.Cleanup(func() { ks.Reset(context.Background()) })
	return ks
}

func TestPostgresKeyStoreCommittedUpdatedAtFixedAndVirtual(t *testing.T) {
	ctx := context.Background()
	ks := openKeyPostgres(t)
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(func() {
		clock.UninstallVirtualClockForTesting()
		clock.SetGlobalClock(clock.RealClock{})
	})
	base := time.Date(2026, 12, 21, 3, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})

	entry := key.KeyEntry{
		AccountID:   "000000000000",
		Region:      "us-east-1",
		KeyID:       "pg-time-key",
		Enabled:     true,
		Description: "v1",
		KeySpec:     "SYMMETRIC_DEFAULT",
		KeyUsage:    "ENCRYPT_DECRYPT",
		Origin:      "AWS_KMS",
		CreatedAt:   base,
	}
	require.NoError(t, ks.CreateKey(ctx, entry))
	got, err := ks.GetKey(ctx, entry.KeyID)
	require.NoError(t, err)
	require.Equal(t, base, got.UpdatedAt.UTC())

	// Fixed-clock update must persist the committed instant, not SQL now().
	fixedUpdate := base.Add(2 * time.Hour)
	clock.SetGlobalClock(clock.FixedClock{T: fixedUpdate})
	got.Description = "v2"
	require.NoError(t, ks.UpdateKey(ctx, got))
	got2, err := ks.GetKey(ctx, entry.KeyID)
	require.NoError(t, err)
	require.Equal(t, "v2", got2.Description)
	require.Equal(t, fixedUpdate, got2.UpdatedAt.UTC())

	// Virtual-clock update must persist the cached virtual committed instant.
	clock.UninstallVirtualClockForTesting()
	vbase := base.Add(5 * time.Hour)
	_, writer, err := clock.InstallOwnerVirtualClock(vbase)
	require.NoError(t, err)
	got2.Description = "v3"
	require.NoError(t, ks.UpdateKey(ctx, got2))
	got3, err := ks.GetKey(ctx, entry.KeyID)
	require.NoError(t, err)
	require.Equal(t, vbase, got3.UpdatedAt.UTC())

	require.NoError(t, writer.Set(vbase.Add(time.Hour)))
	got3.Description = "v4"
	require.NoError(t, ks.UpdateKey(ctx, got3))
	got4, err := ks.GetKey(ctx, entry.KeyID)
	require.NoError(t, err)
	require.Equal(t, vbase.Add(time.Hour), got4.UpdatedAt.UTC())
}
