package key_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"jaiscloud/internal/aws/key"
	awsstore "jaiscloud/internal/aws/store"
	"jaiscloud/internal/store"
)

// TestPostgresKeyStoreSnapshotRestoresDEK verifies that a Postgres KMS snapshot
// carries jc_kms_dek and that Restore + OnRestore on a fresh provider/DEK keeps
// imported key material decryptable. It restores the original DEK row on
// cleanup so the shared test database is left as found.
func TestPostgresKeyStoreSnapshotRestoresDEK(t *testing.T) {
	dsn := os.Getenv("JAISCLOUD_DSN")
	if dsn == "" {
		t.Skip("JAISCLOUD_DSN not set — skipping Postgres KMS snapshot test")
	}
	ctx := context.Background()
	pg, err := store.NewPostgresResourceStore(ctx, dsn, "aws")
	require.NoError(t, err)
	defer pg.Close()
	require.NoError(t, store.RunMigrations(ctx, pg.Pool(), "aws", awsstore.MigrationFS, "aws"))

	ks := key.NewPostgresKeyStore(pg.Pool(), nil)
	originalDEK, originalErr := ks.LoadDEK(ctx)
	ks.Reset(ctx)
	t.Cleanup(func() {
		ks.Reset(ctx)
		if originalErr == nil {
			_ = ks.StoreDEK(ctx, originalDEK)
		} else if errors.Is(originalErr, key.ErrKeyNotFound) {
			_, _ = pg.Pool().Exec(ctx, `DELETE FROM jc_kms_dek WHERE id = 1`)
		}
	})

	dek1, err := key.Generate32()
	require.NoError(t, err)
	blob1, err := key.EncodeDEKBlob(dek1, "")
	require.NoError(t, err)
	require.NoError(t, ks.StoreDEK(ctx, blob1))

	p1 := key.New(ks, nil, dek1)
	created := callKey(t, p1.Routes(), "CreateKey", map[string]any{"Description": "pg snapshot key"})
	keyID := created["KeyMetadata"].(map[string]any)["KeyId"].(string)
	plaintext := []byte("pg-kms-snapshot-roundtrip")
	enc := callKey(t, p1.Routes(), "Encrypt", map[string]any{
		"KeyId": keyID, "Plaintext": base64.StdEncoding.EncodeToString(plaintext),
	})
	ciphertext := enc["CiphertextBlob"].(string)

	var snap bytes.Buffer
	require.NoError(t, ks.Snapshot(ctx, &snap))

	// Simulate a fresh destination database: replace the DEK, drop the keys,
	// restore the snapshot, then load the destination provider with its own
	// DEK and run the post-restore hook.
	dek2, err := key.Generate32()
	require.NoError(t, err)
	require.NotEqual(t, dek1, dek2)
	blob2, err := key.EncodeDEKBlob(dek2, "")
	require.NoError(t, err)
	require.NoError(t, ks.StoreDEK(ctx, blob2))
	ks.Reset(ctx)

	require.NoError(t, ks.Restore(ctx, bytes.NewReader(snap.Bytes())))
	gotBlob, err := ks.LoadDEK(ctx)
	require.NoError(t, err)
	require.Equal(t, blob1, gotBlob)
	gotKey, err := ks.GetKey(ctx, keyID)
	require.NoError(t, err)
	require.Equal(t, "pg snapshot key", gotKey.Description)

	p2 := key.New(ks, nil, dek2)
	require.NoError(t, p2.OnRestore(ctx))
	dec := callKey(t, p2.Routes(), "Decrypt", map[string]any{"CiphertextBlob": ciphertext})
	got, err := base64.StdEncoding.DecodeString(dec["Plaintext"].(string))
	require.NoError(t, err)
	require.Equal(t, plaintext, got)
}
