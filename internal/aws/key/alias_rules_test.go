package key_test

import (
	"context"
	"testing"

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
