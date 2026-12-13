package integration_test

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsathena "github.com/aws/aws-sdk-go-v2/service/athena"
	athenatypes "github.com/aws/aws-sdk-go-v2/service/athena/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBatch4_AthenaCatalogDDL(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newAthenaClient(t)

	start, err := client.StartQueryExecution(ctx, &awsathena.StartQueryExecutionInput{
		QueryString: aws.String("CREATE DATABASE `Sales` COMMENT 'sales data' LOCATION 's3://bucket/sales' WITH DBPROPERTIES ('owner'='analytics')"),
	})
	require.NoError(t, err)
	exec, err := client.GetQueryExecution(ctx, &awsathena.GetQueryExecutionInput{
		QueryExecutionId: start.QueryExecutionId,
	})
	require.NoError(t, err)
	require.NotNil(t, exec.QueryExecution.Status)
	assert.Equal(t, athenatypes.QueryExecutionStateSucceeded, exec.QueryExecution.Status.State)

	// Case-insensitive lookup, original display name preserved.
	db, err := client.GetDatabase(ctx, &awsathena.GetDatabaseInput{CatalogName: aws.String("AwsDataCatalog"), DatabaseName: aws.String("sales")})
	require.NoError(t, err)
	assert.Equal(t, "Sales", aws.ToString(db.Database.Name))
	assert.Equal(t, "sales data", aws.ToString(db.Database.Description))

	dbs, err := client.ListDatabases(ctx, &awsathena.ListDatabasesInput{CatalogName: aws.String("AwsDataCatalog")})
	require.NoError(t, err)
	require.NotEmpty(t, dbs.DatabaseList)
	assert.Equal(t, "Sales", aws.ToString(dbs.DatabaseList[0].Name))

	// CREATE TABLE is accepted as a no-op; metadata for a known database is
	// still a valid (empty) list.
	start, err = client.StartQueryExecution(ctx, &awsathena.StartQueryExecutionInput{
		QueryString: aws.String("CREATE EXTERNAL TABLE sales.events (id bigint) STORED AS PARQUET LOCATION 's3://bucket/events'"),
	})
	require.NoError(t, err)
	exec, err = client.GetQueryExecution(ctx, &awsathena.GetQueryExecutionInput{QueryExecutionId: start.QueryExecutionId})
	require.NoError(t, err)
	assert.Equal(t, athenatypes.QueryExecutionStateSucceeded, exec.QueryExecution.Status.State)

	tables, err := client.ListTableMetadata(ctx, &awsathena.ListTableMetadataInput{CatalogName: aws.String("AwsDataCatalog"), DatabaseName: aws.String("sales")})
	require.NoError(t, err)
	assert.Empty(t, tables.TableMetadataList)

	_, err = client.GetTableMetadata(ctx, &awsathena.GetTableMetadataInput{
		CatalogName:  aws.String("AwsDataCatalog"),
		DatabaseName: aws.String("sales"),
		TableName:    aws.String("events"),
	})
	assertAWSError(t, err, "MetadataException")

	_, err = client.GetDatabase(ctx, &awsathena.GetDatabaseInput{CatalogName: aws.String("AwsDataCatalog"), DatabaseName: aws.String("missing")})
	assertAWSError(t, err, "MetadataException")

	catalogs, err := client.ListDataCatalogs(ctx, &awsathena.ListDataCatalogsInput{})
	require.NoError(t, err)
	require.Len(t, catalogs.DataCatalogsSummary, 1)
	assert.Equal(t, "AwsDataCatalog", aws.ToString(catalogs.DataCatalogsSummary[0].CatalogName))
	assert.Equal(t, athenatypes.DataCatalogTypeGlue, catalogs.DataCatalogsSummary[0].Type)

	catalog, err := client.GetDataCatalog(ctx, &awsathena.GetDataCatalogInput{Name: aws.String("AwsDataCatalog")})
	require.NoError(t, err)
	assert.Equal(t, "AwsDataCatalog", aws.ToString(catalog.DataCatalog.Name))
	assert.Equal(t, athenatypes.DataCatalogTypeGlue, catalog.DataCatalog.Type)

	// Duplicate creation and dropping a missing database fail the query
	// asynchronously with a reason.
	for _, query := range []string{"CREATE DATABASE sales", "DROP DATABASE missing"} {
		start, err = client.StartQueryExecution(ctx, &awsathena.StartQueryExecutionInput{QueryString: aws.String(query)})
		require.NoError(t, err)
		exec, err = client.GetQueryExecution(ctx, &awsathena.GetQueryExecutionInput{QueryExecutionId: start.QueryExecutionId})
		require.NoError(t, err)
		assert.Equal(t, athenatypes.QueryExecutionStateFailed, exec.QueryExecution.Status.State)
		assert.NotEmpty(t, aws.ToString(exec.QueryExecution.Status.StateChangeReason))
	}

	start, err = client.StartQueryExecution(ctx, &awsathena.StartQueryExecutionInput{
		QueryString: aws.String("DROP DATABASE IF EXISTS missing"),
	})
	require.NoError(t, err)
	exec, err = client.GetQueryExecution(ctx, &awsathena.GetQueryExecutionInput{QueryExecutionId: start.QueryExecutionId})
	require.NoError(t, err)
	assert.Equal(t, athenatypes.QueryExecutionStateSucceeded, exec.QueryExecution.Status.State)

	start, err = client.StartQueryExecution(ctx, &awsathena.StartQueryExecutionInput{
		QueryString: aws.String("DROP DATABASE sales CASCADE"),
	})
	require.NoError(t, err)
	exec, err = client.GetQueryExecution(ctx, &awsathena.GetQueryExecutionInput{QueryExecutionId: start.QueryExecutionId})
	require.NoError(t, err)
	assert.Equal(t, athenatypes.QueryExecutionStateSucceeded, exec.QueryExecution.Status.State)

	_, err = client.GetDatabase(ctx, &awsathena.GetDatabaseInput{CatalogName: aws.String("AwsDataCatalog"), DatabaseName: aws.String("sales")})
	assertAWSError(t, err, "MetadataException")
}
