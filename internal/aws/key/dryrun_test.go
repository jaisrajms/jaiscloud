package key_test

import (
	"context"
	"encoding/base64"
	"net/http"
	"testing"

	"jaiscloud/internal/model"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestKMSDryRunDoesNotCreateGrantOrReturnCiphertext(t *testing.T) {
	p, _ := newKeyProvider(t)
	routes := p.Routes()
	created := callKey(t, routes, "CreateKey", map[string]any{"Description": "dry run key"})
	keyID := created["KeyMetadata"].(map[string]any)["KeyId"].(string)

	_, err := routes["Key.CreateGrant"](context.Background(), nr(map[string]any{
		"DryRun":           true,
		"KeyId":            keyID,
		"GranteePrincipal": "arn:aws:iam::000000000000:role/test",
		"Operations":       []string{"Encrypt"},
	}))
	pe := requireProviderError(t, err)
	assert.Equal(t, "DryRunOperation", pe.Code)
	assert.Equal(t, "Request would have succeeded, but DryRun flag is set.", pe.Message)
	assert.Equal(t, http.StatusPreconditionFailed, pe.HTTPStatus)

	grants := callKey(t, routes, "ListGrants", map[string]any{"KeyId": keyID})
	assert.Empty(t, grants["Grants"])

	_, err = routes["Key.Encrypt"](context.Background(), nr(map[string]any{
		"DryRun":    true,
		"KeyId":     keyID,
		"Plaintext": base64.StdEncoding.EncodeToString([]byte("secret")),
	}))
	pe = requireProviderError(t, err)
	assert.Equal(t, "DryRunOperation", pe.Code)

	_, err = routes["Key.CreateGrant"](context.Background(), nr(map[string]any{
		"DryRun":           true,
		"KeyId":            "missing-key",
		"GranteePrincipal": "arn:aws:iam::000000000000:role/test",
		"Operations":       []string{"Encrypt"},
	}))
	pe = requireProviderError(t, err)
	assert.NotEqual(t, "DryRunOperation", pe.Code)

	keys := callKey(t, routes, "ListKeys", map[string]any{})
	before := len(keys["Keys"].([]map[string]any))
	_, err = routes["Key.CreateKey"](context.Background(), nr(map[string]any{
		"DryRun":      true,
		"Description": "unsupported mutation",
	}))
	pe = requireProviderError(t, err)
	assert.Equal(t, "ValidationException", pe.Code)
	keys = callKey(t, routes, "ListKeys", map[string]any{})
	require.Len(t, keys["Keys"], before)
}

func requireProviderError(t *testing.T, err error) *model.ProviderError {
	t.Helper()
	require.Error(t, err)
	pe, ok := err.(*model.ProviderError)
	require.True(t, ok, "expected ProviderError, got %T", err)
	return pe
}
