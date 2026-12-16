package key_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"jaiscloud/internal/aws/key"
)

func TestEncodeDecodeDEKValidation(t *testing.T) {
	ctx := context.Background()
	dek, err := key.Generate32()
	require.NoError(t, err)
	kek := testHexKey(0x42)
	wrapped, err := key.EncodeDEKBlob(dek, kek)
	require.NoError(t, err)

	// Encode rejects wrong DEK lengths.
	_, err = key.EncodeDEKBlob(nil, "")
	assert.Error(t, err)
	_, err = key.EncodeDEKBlob(make([]byte, 31), "")
	assert.Error(t, err)
	_, err = key.EncodeDEKBlob(make([]byte, 33), "")
	assert.Error(t, err)

	for _, tc := range []struct {
		name    string
		blob    []byte
		kek     string
		wantErr string
	}{
		{name: "empty", blob: nil, wantErr: "empty"},
		{name: "wrapped-without-kek", blob: wrapped, kek: "", wantErr: "wrapped"},
		{name: "wrapped-wrong-kek", blob: wrapped, kek: testHexKey(0x43), wantErr: "decrypt"},
		{name: "truncated-wrapped", blob: wrapped[:8], kek: kek, wantErr: ""},
		{name: "unknown-version", blob: append([]byte{0x05}, make([]byte, 32)...), wantErr: "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := key.NewMemoryKeyStore()
			require.NoError(t, s.StoreDEK(ctx, tc.blob))
			someDEK, err := key.Generate32()
			require.NoError(t, err)
			p := key.New(s, nil, someDEK)
			p.SetKEK(tc.kek)
			err = p.ReloadDEK(ctx)
			require.Error(t, err)
			if tc.wantErr != "" {
				assert.Contains(t, strings.ToLower(err.Error()), tc.wantErr)
			}
			// The failed reload must not replace the working in-memory DEK.
			dec := callKey(t, p.Routes(), "CreateKey", map[string]any{"Description": "still usable"})
			keyID := dec["KeyMetadata"].(map[string]any)["KeyId"].(string)
			enc := callKey(t, p.Routes(), "Encrypt", map[string]any{
				"KeyId": keyID, "Plaintext": base64.StdEncoding.EncodeToString([]byte("ok")),
			})
			out := callKey(t, p.Routes(), "Decrypt", map[string]any{"CiphertextBlob": enc["CiphertextBlob"]})
			pt, _ := base64.StdEncoding.DecodeString(out["Plaintext"].(string))
			assert.Equal(t, "ok", string(pt))
		})
	}
}

func TestLegacyKeysSnapshotWithoutDEKKeepsStoreDEKConsistent(t *testing.T) {
	ctx := context.Background()
	dek, err := key.Generate32()
	require.NoError(t, err)
	blob, err := key.EncodeDEKBlob(dek, "")
	require.NoError(t, err)
	store := key.NewMemoryKeyStore()
	require.NoError(t, store.StoreDEK(ctx, blob))

	// Build a legacy snapshot missing the top-level "dek" field.
	var snapBuf bytes.Buffer
	require.NoError(t, store.Snapshot(ctx, &snapBuf))
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(snapBuf.Bytes(), &fields))
	delete(fields, "dek")
	legacy, err := json.Marshal(fields)
	require.NoError(t, err)

	require.NoError(t, store.Restore(ctx, bytes.NewReader(legacy)))
	gotBlob, err := store.LoadDEK(ctx)
	require.NoError(t, err)
	require.Equal(t, blob, gotBlob, "legacy snapshot without dek must not wipe the startup DEK")

	p := key.New(store, nil, dek)
	require.NoError(t, p.OnRestore(ctx))
	created := callKey(t, p.Routes(), "CreateKey", map[string]any{"Description": "after legacy restore"})
	keyID := created["KeyMetadata"].(map[string]any)["KeyId"].(string)
	enc := callKey(t, p.Routes(), "Encrypt", map[string]any{
		"KeyId": keyID, "Plaintext": base64.StdEncoding.EncodeToString([]byte("still-ok")),
	})
	dec := callKey(t, p.Routes(), "Decrypt", map[string]any{"CiphertextBlob": enc["CiphertextBlob"]})
	pt, _ := base64.StdEncoding.DecodeString(dec["Plaintext"].(string))
	require.Equal(t, "still-ok", string(pt))

	// New snapshots must carry the preserved DEK.
	var after bytes.Buffer
	require.NoError(t, store.Snapshot(ctx, &after))
	require.NoError(t, json.Unmarshal(after.Bytes(), &fields))
	require.NotEmpty(t, fields["dek"])
}

func TestKeyProviderResetRepersistsDEK(t *testing.T) {
	ctx := context.Background()
	dek, err := key.Generate32()
	require.NoError(t, err)
	blob, err := key.EncodeDEKBlob(dek, testHexKey(0x44))
	require.NoError(t, err)
	store := key.NewMemoryKeyStore()
	require.NoError(t, store.StoreDEK(ctx, blob))
	p := key.New(store, nil, dek)
	p.SetKEK(testHexKey(0x44))

	store.Reset(ctx) // memory KeyStore.Reset clears the DEK; KeyProvider.Reset must restore it
	p.Reset(ctx)
	got, err := store.LoadDEK(ctx)
	require.NoError(t, err)
	kekBytes, err := key.ParseHexKey(testHexKey(0x44))
	require.NoError(t, err)
	raw, err := key.UnwrapDEK(kekBytes, got)
	require.NoError(t, err)
	require.Equal(t, dek, raw)
}

func testHexKey(b byte) string {
	return strings.Repeat(string([]byte{"0123456789abcdef"[b>>4], "0123456789abcdef"[b&0x0f]}), 32)
}
