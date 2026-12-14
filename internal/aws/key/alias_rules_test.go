package key_test

import (
	"context"
	"path/filepath"
	"testing"

	"jaiscloud/internal/aws/key"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func callKeyErr(t *testing.T, routes map[string]provider.HandlerFunc, action string, params map[string]any) *model.ProviderError {
	t.Helper()
	_, err := routes["Key."+action](context.Background(), nr(params))
	require.Error(t, err)
	var perr *model.ProviderError
	require.ErrorAs(t, err, &perr)
	return perr
}

// TestUpdateAliasRequiresExistingAlias pins AWS's UpdateAlias contract: the
// alias must already exist, and AliasName must carry the "alias/" prefix on
// every alias operation.
func TestUpdateAliasRequiresExistingAlias(t *testing.T) {
	p, _ := newKeyProvider(t)
	routes := p.Routes()

	created := callKey(t, routes, "CreateKey", map[string]any{})
	keyID := created["KeyMetadata"].(map[string]any)["KeyId"].(string)

	perr := callKeyErr(t, routes, "UpdateAlias", map[string]any{
		"AliasName":   "alias/missing",
		"TargetKeyId": keyID,
	})
	assert.Equal(t, "NotFoundException", perr.Code)
	assert.Equal(t, 400, perr.HTTPStatus)

	perr = callKeyErr(t, routes, "UpdateAlias", map[string]any{
		"AliasName":   "no-prefix",
		"TargetKeyId": keyID,
	})
	assert.Equal(t, "ValidationException", perr.Code)

	perr = callKeyErr(t, routes, "DeleteAlias", map[string]any{"AliasName": "no-prefix"})
	assert.Equal(t, "ValidationException", perr.Code)

	callKey(t, routes, "CreateAlias", map[string]any{"AliasName": "alias/live", "TargetKeyId": keyID})
	second := callKey(t, routes, "CreateKey", map[string]any{})
	secondID := second["KeyMetadata"].(map[string]any)["KeyId"].(string)
	callKey(t, routes, "UpdateAlias", map[string]any{"AliasName": "alias/live", "TargetKeyId": secondID})

	listed := callKey(t, routes, "ListAliases", map[string]any{})
	var target string
	for _, raw := range listed["Aliases"].([]map[string]any) {
		if raw["AliasName"] == "alias/live" {
			target = raw["TargetKeyId"].(string)
		}
	}
	assert.Equal(t, secondID, target)
}

// TestEncrypt2ResolvesKeyARN pins the internal-caller path: Secrets Manager
// stores the KmsKeyId a client supplied (usually the key ARN) and later asks
// KMS to encrypt with it. The ARN must resolve to the key UUID.
func TestEncrypt2ResolvesKeyARN(t *testing.T) {
	p, _ := newKeyProvider(t)
	routes := p.Routes()
	ctx := context.Background()

	created := callKey(t, routes, "CreateKey", map[string]any{})
	keyID := created["KeyMetadata"].(map[string]any)["KeyId"].(string)
	keyARN := "arn:aws:kms:us-east-1:000000000000:key/" + keyID

	ct, err := p.Encrypt2(ctx, keyARN, []byte("plaintext"), map[string]string{"SecretARN": "s"})
	require.NoError(t, err)
	pt, err := p.Decrypt2(ctx, "", ct, map[string]string{"SecretARN": "s"})
	require.NoError(t, err)
	assert.Equal(t, "plaintext", string(pt))

	// A bare key UUID still works.
	ct2, err := p.Encrypt2(ctx, keyID, []byte("plaintext2"), nil)
	require.NoError(t, err)
	pt2, err := p.Decrypt2(ctx, "", ct2, nil)
	require.NoError(t, err)
	assert.Equal(t, "plaintext2", string(pt2))
}

// TestFileDEKStoreSurvivesRestart pins the memory+state.json DEK persistence:
// a second boot from the same file loads the same DEK, so restored key
// material can still be decrypted.
func TestFileDEKStoreSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "kms-dek")
	first, err := key.LoadOrCreateDEK(ctx, &key.FileDEKStore{Path: path}, "")
	require.NoError(t, err)
	second, err := key.LoadOrCreateDEK(ctx, &key.FileDEKStore{Path: path}, "")
	require.NoError(t, err)
	assert.Equal(t, first, second)

	// Wrapped with a master key the file is still reloaded identically.
	hexKey := "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
	path2 := filepath.Join(t.TempDir(), "kms-dek-wrapped")
	w1, err := key.LoadOrCreateDEK(ctx, &key.FileDEKStore{Path: path2}, hexKey)
	require.NoError(t, err)
	w2, err := key.LoadOrCreateDEK(ctx, &key.FileDEKStore{Path: path2}, hexKey)
	require.NoError(t, err)
	assert.Equal(t, w1, w2)
}
