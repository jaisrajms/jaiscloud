package redshiftserverless_test

import (
	"context"
	"encoding/json"
	"testing"

	"jaiscloud/internal/aws/provider/redshiftserverless"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setupRSS(t *testing.T) *redshiftserverless.Provider {
	t.Helper()
	return redshiftserverless.New(store.NewMemoryResourceStore())
}

func rssNR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "redshift-serverless",
		Region:    "us-east-1",
		AccountID: "000000000000",
		Params:    params,
		ResourceID: func(resourceType, name string) string {
			return "arn:aws:redshift-serverless:us-east-1:000000000000:" + resourceType + "/" + name
		},
	}
}

func rssCall(t *testing.T, routes map[string]provider.HandlerFunc, action string, params map[string]any) map[string]any {
	t.Helper()
	resp, err := routes["RedshiftServerless."+action](context.Background(), rssNR(params))
	require.NoError(t, err)
	return resp.Data
}

func workgroupData(t *testing.T, routes map[string]provider.HandlerFunc, name string) map[string]any {
	t.Helper()
	raw, err := json.Marshal(rssCall(t, routes, "GetWorkgroup", map[string]any{"workgroupName": name})["workgroup"])
	require.NoError(t, err)
	var out map[string]any
	require.NoError(t, json.Unmarshal(raw, &out))
	return out
}

// A second CreateWorkgroup with the same name is the AWS ConflictException and
// leaves the held workgroup untouched.
func TestCreateWorkgroup_DuplicateNameRejectedWithoutMutation(t *testing.T) {
	p := setupRSS(t)
	routes := p.Routes()

	rssCall(t, routes, "CreateNamespace", map[string]any{"namespaceName": "ns-1", "dbName": "dev"})
	rssCall(t, routes, "CreateWorkgroup", map[string]any{
		"workgroupName": "wg-1", "namespaceName": "ns-1", "baseCapacity": 8,
	})

	_, err := routes["RedshiftServerless.CreateWorkgroup"](context.Background(), rssNR(map[string]any{
		"workgroupName": "wg-1", "namespaceName": "ns-1", "baseCapacity": 32,
	}))
	require.Error(t, err)
	var perr *model.ProviderError
	require.ErrorAs(t, err, &perr)
	assert.Equal(t, "ConflictException", perr.Code)
	assert.Equal(t, 409, perr.HTTPStatus)
	assert.Equal(t, "The workgroup with name wg-1 already exists.", perr.Message)

	held := workgroupData(t, routes, "wg-1")
	assert.Equal(t, float64(8), held["baseCapacity"], "a refused duplicate must not mutate the workgroup")
}

func TestCreateWorkgroup_MissingNamespaceNotFound(t *testing.T) {
	p := setupRSS(t)

	_, err := p.Routes()["RedshiftServerless.CreateWorkgroup"](context.Background(), rssNR(map[string]any{
		"workgroupName": "wg-1", "namespaceName": "absent", "baseCapacity": 8,
	}))
	require.Error(t, err)
	var perr *model.ProviderError
	require.ErrorAs(t, err, &perr)
	assert.Equal(t, "ResourceNotFoundException", perr.Code)
	assert.Equal(t, 404, perr.HTTPStatus)
}

func TestCreateWorkgroup_RequiresNamespaceName(t *testing.T) {
	p := setupRSS(t)

	_, err := p.Routes()["RedshiftServerless.CreateWorkgroup"](context.Background(), rssNR(map[string]any{
		"workgroupName": "wg-1", "baseCapacity": 8,
	}))
	require.Error(t, err)
	var perr *model.ProviderError
	require.ErrorAs(t, err, &perr)
	assert.Equal(t, "ValidationException", perr.Code)
	assert.Equal(t, 400, perr.HTTPStatus)
}

// A namespace holds at most one workgroup, so a second workgroup under a
// different name for the same namespace is ConflictException.
func TestCreateWorkgroup_OneWorkgroupPerNamespace(t *testing.T) {
	p := setupRSS(t)
	routes := p.Routes()

	rssCall(t, routes, "CreateNamespace", map[string]any{"namespaceName": "ns-one", "dbName": "dev"})
	rssCall(t, routes, "CreateWorkgroup", map[string]any{
		"workgroupName": "wg-first", "namespaceName": "ns-one", "baseCapacity": 8,
	})

	_, err := routes["RedshiftServerless.CreateWorkgroup"](context.Background(), rssNR(map[string]any{
		"workgroupName": "wg-second", "namespaceName": "ns-one", "baseCapacity": 8,
	}))
	require.Error(t, err)
	var perr *model.ProviderError
	require.ErrorAs(t, err, &perr)
	assert.Equal(t, "ConflictException", perr.Code)
	assert.Equal(t, 409, perr.HTTPStatus)

	// A second namespace may still have its own workgroup.
	rssCall(t, routes, "CreateNamespace", map[string]any{"namespaceName": "ns-two", "dbName": "dev"})
	rssCall(t, routes, "CreateWorkgroup", map[string]any{
		"workgroupName": "wg-second", "namespaceName": "ns-two", "baseCapacity": 8,
	})
}
