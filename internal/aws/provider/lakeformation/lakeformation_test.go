package lakeformation_test

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/provider/lakeformation"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func nr(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "lakeformation",
		AccountID: "000000000000",
		Region:    "us-east-1",
		Params:    params,
	}
}

func TestDataLakeSettingsPutGetReplaceAndCatalogs(t *testing.T) {
	p := lakeformation.New(store.NewMemoryResourceStore())
	routes := p.Routes()

	get := func(params map[string]any) map[string]any {
		resp, err := routes["LakeFormation.GetDataLakeSettings"](context.Background(), nr(params))
		require.NoError(t, err)
		return resp.Data["DataLakeSettings"].(map[string]any)
	}
	put := func(params map[string]any) {
		_, err := routes["LakeFormation.PutDataLakeSettings"](context.Background(), nr(params))
		require.NoError(t, err)
	}

	// Unconfigured catalog returns empty defaults, not an error.
	empty := get(nil)
	assert.Equal(t, []any{}, empty["DataLakeAdmins"])
	assert.Equal(t, []any{}, empty["ReadOnlyAdmins"])
	assert.Equal(t, []any{}, empty["CreateDatabaseDefaultPermissions"])
	assert.Equal(t, []any{}, empty["TrustedResourceOwners"])
	assert.Equal(t, false, empty["AllowExternalDataFiltering"])
	assert.Equal(t, map[string]any{}, empty["Parameters"])

	admins := []any{map[string]any{"DataLakePrincipalIdentifier": "arn:aws:iam::000000000000:role/r"}}
	put(map[string]any{
		"DataLakeSettings": map[string]any{
			"DataLakeAdmins":             admins,
			"TrustedResourceOwners":      []any{"111111111111"},
			"AllowExternalDataFiltering": true,
			"Parameters":                 map[string]any{"CROSS_ACCOUNT_VERSION": "3"},
		},
	})
	got := get(nil)
	assert.Equal(t, admins, got["DataLakeAdmins"])
	assert.Equal(t, []any{"111111111111"}, got["TrustedResourceOwners"])
	assert.Equal(t, true, got["AllowExternalDataFiltering"])
	assert.Equal(t, map[string]any{"CROSS_ACCOUNT_VERSION": "3"}, got["Parameters"])

	// Put replaces the whole object: omitted fields reset.
	put(map[string]any{
		"DataLakeSettings": map[string]any{
			"ReadOnlyAdmins": admins,
		},
	})
	got = get(nil)
	assert.Equal(t, []any{}, got["DataLakeAdmins"])
	assert.Equal(t, admins, got["ReadOnlyAdmins"])
	assert.Equal(t, map[string]any{}, got["Parameters"])

	// Explicit CatalogId is independent from default catalog.
	put(map[string]any{
		"CatalogId": "222222222222",
		"DataLakeSettings": map[string]any{
			"DataLakeAdmins": admins,
		},
	})
	assert.Empty(t, get(nil)["DataLakeAdmins"])
	assert.Equal(t, admins, get(map[string]any{"CatalogId": "222222222222"})["DataLakeAdmins"])
}
