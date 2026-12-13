package athena

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/provider/catalog"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func athNR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "athena",
		Region:    "us-east-1",
		AccountID: "000000000000",
		Params:    params,
	}
}

func runQuery(t *testing.T, p *Provider, sql string) string {
	t.Helper()
	out, err := p.StartQueryExecution(context.Background(), athNR(map[string]any{"QueryString": sql}))
	require.NoError(t, err)
	return out.Data["QueryExecutionId"].(string)
}

func queryState(t *testing.T, p *Provider, id string) (string, string) {
	t.Helper()
	out, err := p.GetQueryExecution(context.Background(), athNR(map[string]any{"QueryExecutionId": id}))
	require.NoError(t, err)
	exec := out.Data["QueryExecution"].(map[string]any)
	status := exec["Status"].(map[string]any)
	reason, _ := status["StateChangeReason"].(string)
	return status["State"].(string), reason
}

func TestAthenaDDLCreatesGlueDatabase(t *testing.T) {
	res := store.NewMemoryResourceStore()
	p := New(res)

	id := runQuery(t, p, "CREATE DATABASE `Sales` COMMENT 'sales data' LOCATION 's3://bucket/sales' WITH DBPROPERTIES ('owner'='analytics')")
	state, reason := queryState(t, p, id)
	assert.Equal(t, "SUCCEEDED", state, reason)

	out, err := p.GetDatabase(context.Background(), athNR(map[string]any{"DatabaseName": "sales"}))
	require.NoError(t, err)
	db := out.Data["Database"].(map[string]any)
	assert.Equal(t, "Sales", db["Name"])
	assert.Equal(t, "sales data", db["Description"])

	// The same row is visible through the Glue catalog provider.
	glue := catalog.New(res)
	glueOut, err := glue.GetDatabase(context.Background(), &model.NormalizedRequest{
		AccountID:  "000000000000",
		Region:     "us-east-1",
		Params:     map[string]any{"Name": "sales"},
		ResourceID: func(string, string) string { return "" },
	})
	require.NoError(t, err)
	assert.Equal(t, "Sales", glueOut.Data["Database"].(map[string]any)["Name"])

	// Duplicate without IF NOT EXISTS fails the query with a reason.
	id = runQuery(t, p, "CREATE DATABASE sales")
	state, reason = queryState(t, p, id)
	assert.Equal(t, "FAILED", state)
	assert.Contains(t, reason, "already exists")

	id = runQuery(t, p, "CREATE DATABASE IF NOT EXISTS sales")
	state, _ = queryState(t, p, id)
	assert.Equal(t, "SUCCEEDED", state)
}

func TestAthenaDropDatabaseRules(t *testing.T) {
	res := store.NewMemoryResourceStore()
	p := New(res)
	ctx := context.Background()

	runQuery(t, p, "CREATE DATABASE analytics")

	id := runQuery(t, p, "DROP DATABASE missing")
	state, reason := queryState(t, p, id)
	assert.Equal(t, "FAILED", state)
	assert.Contains(t, reason, "does not exist")

	id = runQuery(t, p, "DROP DATABASE IF EXISTS missing")
	state, _ = queryState(t, p, id)
	assert.Equal(t, "SUCCEEDED", state)

	// A table created through Glue makes the database non-empty.
	glue := catalog.New(res)
	_, err := glue.CreateTable(ctx, &model.NormalizedRequest{
		AccountID:  "000000000000",
		Region:     "us-east-1",
		Params:     map[string]any{"DatabaseName": "analytics", "TableInput": map[string]any{"Name": "events"}},
		ResourceID: func(string, string) string { return "" },
	})
	require.NoError(t, err)

	id = runQuery(t, p, "DROP DATABASE analytics")
	state, reason = queryState(t, p, id)
	assert.Equal(t, "FAILED", state)
	assert.Contains(t, reason, "not empty")

	id = runQuery(t, p, "DROP DATABASE analytics CASCADE")
	state, _ = queryState(t, p, id)
	assert.Equal(t, "SUCCEEDED", state)

	_, err = p.GetDatabase(ctx, athNR(map[string]any{"DatabaseName": "analytics"}))
	require.Error(t, err)
}

func TestAthenaTableMetadataFromGlue(t *testing.T) {
	res := store.NewMemoryResourceStore()
	p := New(res)
	ctx := context.Background()

	runQuery(t, p, "CREATE DATABASE analytics")
	glue := catalog.New(res)
	_, err := glue.CreateTable(ctx, &model.NormalizedRequest{
		AccountID:  "000000000000",
		Region:     "us-east-1",
		Params:     map[string]any{"DatabaseName": "analytics", "TableInput": map[string]any{"Name": "events", "TableType": "EXTERNAL_TABLE"}},
		ResourceID: func(string, string) string { return "" },
	})
	require.NoError(t, err)

	out, err := p.GetTableMetadata(ctx, athNR(map[string]any{"DatabaseName": "analytics", "TableName": "events"}))
	require.NoError(t, err)
	meta := out.Data["TableMetadata"].(map[string]any)
	assert.Equal(t, "events", meta["Name"])
	assert.Equal(t, "EXTERNAL_TABLE", meta["TableType"])

	list, err := p.ListTableMetadata(ctx, athNR(map[string]any{"DatabaseName": "analytics"}))
	require.NoError(t, err)
	assert.Len(t, list.Data["TableMetadataList"].([]map[string]any), 1)

	_, err = p.GetTableMetadata(ctx, athNR(map[string]any{"DatabaseName": "analytics", "TableName": "nope"}))
	require.Error(t, err)
	_, err = p.GetTableMetadata(ctx, athNR(map[string]any{"DatabaseName": "missing", "TableName": "events"}))
	require.Error(t, err)

	catalogs, err := p.ListDataCatalogs(ctx, athNR(nil))
	require.NoError(t, err)
	require.Len(t, catalogs.Data["DataCatalogsSummary"].([]map[string]any), 1)
	assert.Equal(t, "AwsDataCatalog", catalogs.Data["DataCatalogsSummary"].([]map[string]any)[0]["CatalogName"])

	cat, err := p.GetDataCatalog(ctx, athNR(map[string]any{"Name": "AwsDataCatalog"}))
	require.NoError(t, err)
	assert.Equal(t, "GLUE", cat.Data["DataCatalog"].(map[string]any)["Type"])
}
