package secret

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	awsstore "jaiscloud/internal/aws/store"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/store"
)

func openSecretPostgres(t *testing.T) *PostgresSecretStore {
	t.Helper()
	dsn := os.Getenv("JAISCLOUD_DSN")
	if dsn == "" {
		t.Skip("JAISCLOUD_DSN not set — skipping Postgres SecretsManager clock test")
	}
	ctx := context.Background()
	pg, err := store.NewPostgresResourceStore(ctx, dsn, "aws")
	require.NoError(t, err)
	t.Cleanup(pg.Close)
	require.NoError(t, store.RunMigrations(ctx, pg.Pool(), "aws", awsstore.MigrationFS, "aws"))
	ss := NewPostgresSecretStore(pg.Pool())
	ss.Reset(ctx)
	t.Cleanup(func() { ss.Reset(context.Background()) })
	return ss
}

func TestPostgresSecretStoreCommittedUpdatedAtFixedAndVirtual(t *testing.T) {
	ctx := context.Background()
	ss := openSecretPostgres(t)
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(func() {
		clock.UninstallVirtualClockForTesting()
		clock.SetGlobalClock(clock.RealClock{})
	})
	base := time.Date(2026, 12, 21, 3, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})

	entry := SecretEntry{
		AccountID:    "000000000000",
		Region:       "us-east-1",
		SecretID:     "pg-time-secret",
		Name:         "pg-time-secret",
		Description:  "v1",
		RandomSuffix: "AaBbCc",
	}
	require.NoError(t, ss.CreateSecret(ctx, entry))
	got, err := ss.GetSecret(ctx, entry.SecretID)
	require.NoError(t, err)
	require.Equal(t, base, got.CreatedAt.UTC())
	require.Equal(t, base, got.UpdatedAt.UTC())

	// Fixed-clock update must persist the committed instant, not SQL now().
	fixedUpdate := base.Add(2 * time.Hour)
	clock.SetGlobalClock(clock.FixedClock{T: fixedUpdate})
	got.Description = "v2"
	require.NoError(t, ss.UpdateSecret(ctx, got))
	got2, err := ss.GetSecret(ctx, entry.SecretID)
	require.NoError(t, err)
	require.Equal(t, "v2", got2.Description)
	require.Equal(t, fixedUpdate, got2.UpdatedAt.UTC())
	require.Equal(t, base, got2.CreatedAt.UTC())

	// Version creation also uses the committed clock rather than SQL now().
	clock.SetGlobalClock(clock.FixedClock{T: base.Add(3 * time.Hour)})
	require.NoError(t, ss.PutVersion(ctx, VersionEntry{
		AccountID:    entry.AccountID,
		Region:       entry.Region,
		SecretID:     entry.SecretID,
		VersionID:    "v1",
		SecretBinary: []byte("value"),
		Stages:       []string{"AWSCURRENT"},
	}))
	v, err := ss.GetVersion(ctx, entry.SecretID, "v1")
	require.NoError(t, err)
	require.Equal(t, base.Add(3*time.Hour), v.CreatedAt.UTC())

	// Virtual-clock update must persist the cached virtual committed instant.
	clock.UninstallVirtualClockForTesting()
	vbase := base.Add(5 * time.Hour)
	_, writer, err := clock.InstallOwnerVirtualClock(vbase)
	require.NoError(t, err)
	got2.Description = "v3"
	require.NoError(t, ss.UpdateSecret(ctx, got2))
	got3, err := ss.GetSecret(ctx, entry.SecretID)
	require.NoError(t, err)
	require.Equal(t, vbase, got3.UpdatedAt.UTC())

	require.NoError(t, writer.Set(vbase.Add(time.Hour)))
	got3.Description = "v4"
	require.NoError(t, ss.UpdateSecret(ctx, got3))
	got4, err := ss.GetSecret(ctx, entry.SecretID)
	require.NoError(t, err)
	require.Equal(t, vbase.Add(time.Hour), got4.UpdatedAt.UTC())
}
