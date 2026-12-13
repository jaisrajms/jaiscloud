package athena

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseDDLCreateDatabase(t *testing.T) {
	ddl, ok := parseDDL("CREATE DATABASE analytics COMMENT 'analytics db' LOCATION 's3://bucket/analytics' WITH DBPROPERTIES ('owner'='data', 'env'='prod')")
	require.True(t, ok)
	assert.Equal(t, ddlCreateDatabase, ddl.Kind)
	assert.Equal(t, "analytics", ddl.Name)
	assert.False(t, ddl.IfNotExists)
	assert.Equal(t, "analytics db", ddl.Comment)
	assert.Equal(t, "s3://bucket/analytics", ddl.Location)
	assert.Equal(t, map[string]string{"owner": "data", "env": "prod"}, ddl.Properties)
}

func TestParseDDLCreateDatabaseIfNotExistsAndBackticks(t *testing.T) {
	ddl, ok := parseDDL("CREATE DATABASE IF NOT EXISTS `my-db`;")
	require.True(t, ok)
	assert.Equal(t, ddlCreateDatabase, ddl.Kind)
	assert.True(t, ddl.IfNotExists)
	assert.Equal(t, "my-db", ddl.Name)
}

func TestParseDDLDropDatabase(t *testing.T) {
	ddl, ok := parseDDL("DROP DATABASE IF EXISTS analytics CASCADE")
	require.True(t, ok)
	assert.Equal(t, ddlDropDatabase, ddl.Kind)
	assert.True(t, ddl.IfExists)
	assert.True(t, ddl.Cascade)
	assert.Equal(t, "analytics", ddl.Name)

	ddl, ok = parseDDL("drop database analytics")
	require.True(t, ok)
	assert.False(t, ddl.IfExists)
	assert.False(t, ddl.Cascade)
}

func TestParseDDLCreateTableIsNoOp(t *testing.T) {
	ddl, ok := parseDDL("CREATE EXTERNAL TABLE IF NOT EXISTS analytics.events (id bigint) STORED AS PARQUET LOCATION 's3://bucket/events'")
	require.True(t, ok)
	assert.Equal(t, ddlCreateTable, ddl.Kind)

	_, ok = parseDDL("SELECT 1")
	assert.False(t, ok)
}
