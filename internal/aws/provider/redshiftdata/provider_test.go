package redshiftdata

import (
	"context"
	"testing"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func rdNR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "redshift-data",
		Region:    "us-east-1",
		AccountID: "000000000000",
		Params:    params,
	}
}

func call(t *testing.T, routes map[string]provider.HandlerFunc, action string, params map[string]any) map[string]any {
	t.Helper()
	resp, err := routes["RedshiftData."+action](context.Background(), rdNR(params))
	require.NoError(t, err)
	return resp.Data
}

func TestExecuteDescribeAndResultShapes(t *testing.T) {
	p := New(store.NewMemoryResourceStore())
	routes := p.Routes()

	out := call(t, routes, "ExecuteStatement", map[string]any{
		"Sql":           "select 1",
		"Database":      "dev",
		"WorkgroupName": "wg",
		"SecretArn":     "arn:aws:secretsmanager:us-east-1:000000000000:secret:redshift",
		"StatementName": "adhoc",
		"WithEvent":     true,
		"ResultFormat":  "JSON",
	})
	id := out["Id"].(string)
	require.NotEmpty(t, id)
	assert.Equal(t, "FINISHED", out["Status"])
	assert.Equal(t, "dev", out["Database"])
	assert.Equal(t, "wg", out["WorkgroupName"])
	assert.Greater(t, out["CreatedAt"].(int64), int64(0))

	desc := call(t, routes, "DescribeStatement", map[string]any{"Id": id})
	assert.Equal(t, id, desc["Id"])
	assert.Equal(t, "FINISHED", desc["Status"])
	assert.Equal(t, false, desc["HasResultSet"])
	assert.Equal(t, int64(0), desc["ResultRows"])
	assert.Equal(t, int64(0), desc["ResultSize"])
	assert.Equal(t, "select 1", desc["QueryString"])
	assert.Equal(t, "dev", desc["Database"])

	result := call(t, routes, "GetStatementResult", map[string]any{"Id": id})
	assert.Empty(t, result["Records"].([]any))
	assert.Empty(t, result["ColumnMetadata"].([]any))
	assert.Equal(t, int64(0), result["TotalNumRows"])

	list := call(t, routes, "ListStatements", map[string]any{})
	require.Len(t, list["Statements"].([]map[string]any), 1)

	cancelled := call(t, routes, "CancelStatement", map[string]any{"Id": id})
	assert.Equal(t, true, cancelled["Status"])
	desc = call(t, routes, "DescribeStatement", map[string]any{"Id": id})
	assert.Equal(t, "ABORTED", desc["Status"])
}

func TestBatchExecuteStatementAndErrors(t *testing.T) {
	p := New(store.NewMemoryResourceStore())
	routes := p.Routes()

	out := call(t, routes, "BatchExecuteStatement", map[string]any{
		"Sqls":              []any{"insert into t values (1)", "insert into t values (2)"},
		"Database":          "dev",
		"ClusterIdentifier": "warehouse",
		"DbUser":            "admin",
	})
	assert.Equal(t, "FINISHED", out["Status"])
	assert.Equal(t, "warehouse", out["ClusterIdentifier"])
	assert.Equal(t, "admin", out["DbUser"])

	_, err := routes["RedshiftData.ExecuteStatement"](context.Background(), rdNR(map[string]any{}))
	require.Error(t, err)
	perr, ok := err.(*model.ProviderError)
	require.True(t, ok)
	assert.Equal(t, "ValidationException", perr.Code)

	_, err = routes["RedshiftData.DescribeStatement"](context.Background(), rdNR(map[string]any{"Id": "missing"}))
	require.Error(t, err)
	perr, ok = err.(*model.ProviderError)
	require.True(t, ok)
	assert.Equal(t, "ResourceNotFoundException", perr.Code)
}
