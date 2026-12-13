package integration_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func redshiftDataCall(t *testing.T, action string, payload map[string]any) (int, map[string]any) {
	t.Helper()
	body, _ := json.Marshal(payload)
	req, err := http.NewRequest(http.MethodPost, jaiscloudEndpoint+"/", bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/x-amz-json-1.1")
	req.Header.Set("X-Amz-Target", "RedshiftData."+action)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var out map[string]any
	require.NoError(t, json.Unmarshal(raw, &out), string(raw))
	return resp.StatusCode, out
}

func TestBatch4_RedshiftDataStatements(t *testing.T) {
	resetState(t)

	status, out := redshiftDataCall(t, "ExecuteStatement", map[string]any{
		"Sql":           "select 1",
		"Database":      "dev",
		"WorkgroupName": "batch4-wg",
		"DbUser":        "admin",
	})
	require.Equal(t, http.StatusOK, status)
	id, _ := out["Id"].(string)
	require.NotEmpty(t, id)
	assert.Equal(t, "FINISHED", out["Status"])
	assert.Equal(t, "dev", out["Database"])
	assert.Equal(t, "batch4-wg", out["WorkgroupName"])
	assert.Greater(t, out["CreatedAt"].(float64), float64(0))

	status, desc := redshiftDataCall(t, "DescribeStatement", map[string]any{"Id": id})
	require.Equal(t, http.StatusOK, status)
	assert.Equal(t, id, desc["Id"])
	assert.Equal(t, "FINISHED", desc["Status"])
	assert.Equal(t, false, desc["HasResultSet"])
	assert.Equal(t, float64(0), desc["ResultRows"])
	assert.Equal(t, float64(0), desc["ResultSize"])
	assert.Equal(t, "select 1", desc["QueryString"])

	status, result := redshiftDataCall(t, "GetStatementResult", map[string]any{"Id": id})
	require.Equal(t, http.StatusOK, status)
	assert.Empty(t, result["Records"].([]any))
	assert.Empty(t, result["ColumnMetadata"].([]any))
	assert.Equal(t, float64(0), result["TotalNumRows"])

	status, list := redshiftDataCall(t, "ListStatements", map[string]any{})
	require.Equal(t, http.StatusOK, status)
	statements := list["Statements"].([]any)
	require.NotEmpty(t, statements)
	assert.Equal(t, id, statements[0].(map[string]any)["Id"])

	status, batch := redshiftDataCall(t, "BatchExecuteStatement", map[string]any{
		"Sqls":              []string{"insert into t values (1)", "insert into t values (2)"},
		"Database":          "dev",
		"ClusterIdentifier": "warehouse",
	})
	require.Equal(t, http.StatusOK, status)
	assert.NotEmpty(t, batch["Id"])
	assert.Equal(t, "FINISHED", batch["Status"])
	assert.Equal(t, "warehouse", batch["ClusterIdentifier"])

	status, cancelled := redshiftDataCall(t, "CancelStatement", map[string]any{"Id": id})
	require.Equal(t, http.StatusOK, status)
	assert.Equal(t, true, cancelled["Status"])

	status, missing := redshiftDataCall(t, "DescribeStatement", map[string]any{"Id": "does-not-exist"})
	assert.Equal(t, http.StatusBadRequest, status)
	assert.Equal(t, "ResourceNotFoundException", missing["__type"])
}
