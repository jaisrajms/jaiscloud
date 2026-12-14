package integration_test

// A3 — update and clear-to-empty semantics through the SDK.

import (
	"context"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	lambdasvc "github.com/aws/aws-sdk-go-v2/service/lambda"
	lambdatypes "github.com/aws/aws-sdk-go-v2/service/lambda/types"
	rdssvc "github.com/aws/aws-sdk-go-v2/service/rds"
	rdstypes "github.com/aws/aws-sdk-go-v2/service/rds/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestA3_RDSClusterLogExportsCanBeCleared(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newRDSClient(t)

	_, err := c.CreateDBCluster(ctx, &rdssvc.CreateDBClusterInput{
		DBClusterIdentifier:         aws.String("a3-logs"),
		Engine:                      aws.String("aurora-postgresql"),
		EnableCloudwatchLogsExports: []string{"error", "slowquery", "postgresql"},
	})
	require.NoError(t, err)

	out, err := c.ModifyDBCluster(ctx, &rdssvc.ModifyDBClusterInput{
		DBClusterIdentifier: aws.String("a3-logs"),
		CloudwatchLogsExportConfiguration: &rdstypes.CloudwatchLogsExportConfiguration{
			DisableLogTypes: []string{"slowquery", "postgresql"},
		},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"error"}, out.DBCluster.EnabledCloudwatchLogsExports)

	got, err := c.DescribeDBClusters(ctx, &rdssvc.DescribeDBClustersInput{
		DBClusterIdentifier: aws.String("a3-logs"),
	})
	require.NoError(t, err)
	require.Len(t, got.DBClusters, 1)
	assert.Equal(t, []string{"error"}, got.DBClusters[0].EnabledCloudwatchLogsExports)

	// Disabling the last type leaves an empty list, not a stale one.
	_, err = c.ModifyDBCluster(ctx, &rdssvc.ModifyDBClusterInput{
		DBClusterIdentifier: aws.String("a3-logs"),
		CloudwatchLogsExportConfiguration: &rdstypes.CloudwatchLogsExportConfiguration{
			DisableLogTypes: []string{"error"},
		},
	})
	require.NoError(t, err)
	got, err = c.DescribeDBClusters(ctx, &rdssvc.DescribeDBClustersInput{
		DBClusterIdentifier: aws.String("a3-logs"),
	})
	require.NoError(t, err)
	assert.Empty(t, got.DBClusters[0].EnabledCloudwatchLogsExports)
}

func TestA3_LambdaDescriptionCanBeCleared(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newLambdaClient(t)

	_, err := c.CreateFunction(ctx, &lambdasvc.CreateFunctionInput{
		FunctionName: aws.String("a3-clear-fn"),
		Runtime:      lambdatypes.RuntimePython312,
		Role:         aws.String("arn:aws:iam::000000000000:role/a3"),
		Handler:      aws.String("index.handler"),
		Code:         &lambdatypes.FunctionCode{ZipFile: []byte("zip")},
		Description:  aws.String("before"),
	})
	require.NoError(t, err)

	_, err = c.UpdateFunctionConfiguration(ctx, &lambdasvc.UpdateFunctionConfigurationInput{
		FunctionName: aws.String("a3-clear-fn"),
		Description:  aws.String(""),
	})
	require.NoError(t, err)

	got, err := c.GetFunctionConfiguration(ctx, &lambdasvc.GetFunctionConfigurationInput{
		FunctionName: aws.String("a3-clear-fn"),
	})
	require.NoError(t, err)
	assert.Equal(t, "", aws.ToString(got.Description))

	// The update settles to Successful shortly after it is accepted; AWS also
	// reports InProgress briefly, so poll rather than assume the first read.
	var status lambdatypes.LastUpdateStatus
	waitFor(t, 5*time.Second, func() bool {
		out, err := c.GetFunctionConfiguration(ctx, &lambdasvc.GetFunctionConfigurationInput{
			FunctionName: aws.String("a3-clear-fn"),
		})
		if err != nil {
			return false
		}
		status = out.LastUpdateStatus
		return status == lambdatypes.LastUpdateStatusSuccessful
	})
	assert.Equal(t, lambdatypes.LastUpdateStatusSuccessful, status)
}
