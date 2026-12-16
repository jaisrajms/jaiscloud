package key_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"jaiscloud/internal/aws/key"
)

func TestKeyProviderSnapshotRestoresDEKAcrossInstances(t *testing.T) {
	for _, tc := range []struct {
		name   string
		kekHex string
	}{
		{name: "plaintext-dek", kekHex: ""},
		{name: "wrapped-dek", kekHex: hex.EncodeToString(bytes.Repeat([]byte{0x42}, 32))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dek1, err := key.Generate32()
			require.NoError(t, err)
			store1 := key.NewMemoryKeyStore()
			blob1, err := key.EncodeDEKBlob(dek1, tc.kekHex)
			require.NoError(t, err)
			require.NoError(t, store1.StoreDEK(ctx, blob1))
			p1 := key.New(store1, nil, dek1)
			p1.SetKEK(tc.kekHex)

			created := callKey(t, p1.Routes(), "CreateKey", map[string]any{"Description": "snapshot key"})
			keyID := created["KeyMetadata"].(map[string]any)["KeyId"].(string)
			plaintext := []byte("kms-snapshot-roundtrip")
			enc := callKey(t, p1.Routes(), "Encrypt", map[string]any{
				"KeyId": keyID, "Plaintext": base64.StdEncoding.EncodeToString(plaintext),
			})
			ciphertext := enc["CiphertextBlob"].(string)

			var snap bytes.Buffer
			require.NoError(t, store1.Snapshot(ctx, &snap))

			// Fresh instance with a different generated DEK, then import the
			// snapshot and refresh the provider from the restored store.
			dek2, err := key.Generate32()
			require.NoError(t, err)
			require.NotEqual(t, dek1, dek2)
			store2 := key.NewMemoryKeyStore()
			blob2, err := key.EncodeDEKBlob(dek2, tc.kekHex)
			require.NoError(t, err)
			require.NoError(t, store2.StoreDEK(ctx, blob2))
			p2 := key.New(store2, nil, dek2)
			p2.SetKEK(tc.kekHex)
			require.NoError(t, store2.Restore(ctx, bytes.NewReader(snap.Bytes())))

			// Before reloading the DEK the restored key material is unreadable.
			_, err = p2.Routes()["Key.Decrypt"](ctx, nr(map[string]any{"CiphertextBlob": ciphertext}))
			assert.Error(t, err, "expected decrypt to fail with the stale server DEK")

			// OnRestore is the hook admin import runs; it must refresh the DEK.
			require.NoError(t, p2.OnRestore(ctx))
			dec := callKey(t, p2.Routes(), "Decrypt", map[string]any{"CiphertextBlob": ciphertext})
			got, err := base64.StdEncoding.DecodeString(dec["Plaintext"].(string))
			require.NoError(t, err)
			require.Equal(t, plaintext, got)
		})
	}
}
