package integration_test

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsrds "github.com/aws/aws-sdk-go-v2/service/rds"
	"github.com/aws/aws-sdk-go-v2/service/rds/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRDSParameterGroupLifecycle(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newRDSClient(t)

	_, err := client.CreateDBParameterGroup(ctx, &awsrds.CreateDBParameterGroupInput{
		DBParameterGroupName:   aws.String("app-pg"),
		DBParameterGroupFamily: aws.String("postgres15"),
		Description:            aws.String("application parameters"),
	})
	require.NoError(t, err)

	groups, err := client.DescribeDBParameterGroups(ctx, &awsrds.DescribeDBParameterGroupsInput{
		DBParameterGroupName: aws.String("app-pg"),
	})
	require.NoError(t, err)
	require.Len(t, groups.DBParameterGroups, 1)
	assert.Equal(t, "postgres15", aws.ToString(groups.DBParameterGroups[0].DBParameterGroupFamily))

	_, err = client.ModifyDBParameterGroup(ctx, &awsrds.ModifyDBParameterGroupInput{
		DBParameterGroupName: aws.String("app-pg"),
		Parameters: []types.Parameter{
			{
				ParameterName:  aws.String("max_connections"),
				ParameterValue: aws.String("100"),
				ApplyMethod:    types.ApplyMethodImmediate,
			},
			{
				ParameterName:  aws.String("work_mem"),
				ParameterValue: aws.String("4MB"),
				ApplyMethod:    types.ApplyMethodPendingReboot,
			},
		},
	})
	require.NoError(t, err)

	params, err := client.DescribeDBParameters(ctx, &awsrds.DescribeDBParametersInput{
		DBParameterGroupName: aws.String("app-pg"),
		Source:               aws.String("user"),
	})
	require.NoError(t, err)
	require.Len(t, params.Parameters, 2)
	byName := map[string]types.Parameter{}
	for _, p := range params.Parameters {
		byName[aws.ToString(p.ParameterName)] = p
	}
	assert.Equal(t, "100", aws.ToString(byName["max_connections"].ParameterValue))
	assert.Equal(t, "user", aws.ToString(byName["max_connections"].Source))
	assert.Equal(t, types.ApplyMethodImmediate, byName["max_connections"].ApplyMethod)
	assert.Equal(t, types.ApplyMethodPendingReboot, byName["work_mem"].ApplyMethod)

	// Modify one, then reset the other by name.
	_, err = client.ModifyDBParameterGroup(ctx, &awsrds.ModifyDBParameterGroupInput{
		DBParameterGroupName: aws.String("app-pg"),
		Parameters: []types.Parameter{{
			ParameterName:  aws.String("max_connections"),
			ParameterValue: aws.String("200"),
			ApplyMethod:    types.ApplyMethodImmediate,
		}},
	})
	require.NoError(t, err)
	_, err = client.ResetDBParameterGroup(ctx, &awsrds.ResetDBParameterGroupInput{
		DBParameterGroupName: aws.String("app-pg"),
		ResetAllParameters:   aws.Bool(false),
		Parameters: []types.Parameter{{
			ParameterName: aws.String("work_mem"),
		}},
	})
	require.NoError(t, err)
	params, err = client.DescribeDBParameters(ctx, &awsrds.DescribeDBParametersInput{
		DBParameterGroupName: aws.String("app-pg"),
	})
	require.NoError(t, err)
	require.Len(t, params.Parameters, 1)
	assert.Equal(t, "max_connections", aws.ToString(params.Parameters[0].ParameterName))
	assert.Equal(t, "200", aws.ToString(params.Parameters[0].ParameterValue))

	// A group in use cannot be deleted.
	_, err = client.CreateDBInstance(ctx, &awsrds.CreateDBInstanceInput{
		DBInstanceIdentifier: aws.String("pg-instance"),
		DBInstanceClass:      aws.String("db.t3.micro"),
		Engine:               aws.String("postgres"),
		MasterUsername:       aws.String("admin"),
		MasterUserPassword:   aws.String("password123"),
		DBParameterGroupName: aws.String("app-pg"),
	})
	require.NoError(t, err)
	_, err = client.DeleteDBParameterGroup(ctx, &awsrds.DeleteDBParameterGroupInput{
		DBParameterGroupName: aws.String("app-pg"),
	})
	assertAWSError(t, err, "InvalidDBParameterGroupState")

	_, err = client.DeleteDBInstance(ctx, &awsrds.DeleteDBInstanceInput{
		DBInstanceIdentifier: aws.String("pg-instance"),
		SkipFinalSnapshot:    aws.Bool(true),
	})
	require.NoError(t, err)
	_, err = client.DeleteDBParameterGroup(ctx, &awsrds.DeleteDBParameterGroupInput{
		DBParameterGroupName: aws.String("app-pg"),
	})
	require.NoError(t, err)

	// Reset-all clears the remaining parameter.
	_, err = client.CreateDBParameterGroup(ctx, &awsrds.CreateDBParameterGroupInput{
		DBParameterGroupName:   aws.String("reset-pg"),
		DBParameterGroupFamily: aws.String("postgres15"),
		Description:            aws.String("reset test"),
	})
	require.NoError(t, err)
	_, err = client.ModifyDBParameterGroup(ctx, &awsrds.ModifyDBParameterGroupInput{
		DBParameterGroupName: aws.String("reset-pg"),
		Parameters: []types.Parameter{{
			ParameterName:  aws.String("max_connections"),
			ParameterValue: aws.String("50"),
		}},
	})
	require.NoError(t, err)
	_, err = client.ResetDBParameterGroup(ctx, &awsrds.ResetDBParameterGroupInput{
		DBParameterGroupName: aws.String("reset-pg"),
		ResetAllParameters:   aws.Bool(true),
	})
	require.NoError(t, err)
	params, err = client.DescribeDBParameters(ctx, &awsrds.DescribeDBParametersInput{
		DBParameterGroupName: aws.String("reset-pg"),
	})
	require.NoError(t, err)
	assert.Empty(t, params.Parameters)
}

func TestRDSClusterParameterGroupLifecycle(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newRDSClient(t)

	_, err := client.CreateDBClusterParameterGroup(ctx, &awsrds.CreateDBClusterParameterGroupInput{
		DBClusterParameterGroupName: aws.String("cluster-pg"),
		DBParameterGroupFamily:      aws.String("aurora-postgresql15"),
		Description:                 aws.String("cluster parameters"),
	})
	require.NoError(t, err)

	_, err = client.ModifyDBClusterParameterGroup(ctx, &awsrds.ModifyDBClusterParameterGroupInput{
		DBClusterParameterGroupName: aws.String("cluster-pg"),
		Parameters: []types.Parameter{{
			ParameterName:  aws.String("statement_timeout"),
			ParameterValue: aws.String("5000"),
			ApplyMethod:    types.ApplyMethodImmediate,
		}},
	})
	require.NoError(t, err)

	params, err := client.DescribeDBClusterParameters(ctx, &awsrds.DescribeDBClusterParametersInput{
		DBClusterParameterGroupName: aws.String("cluster-pg"),
		Source:                      aws.String("user"),
	})
	require.NoError(t, err)
	require.Len(t, params.Parameters, 1)
	assert.Equal(t, "statement_timeout", aws.ToString(params.Parameters[0].ParameterName))
	assert.Equal(t, "5000", aws.ToString(params.Parameters[0].ParameterValue))

	_, err = client.CreateDBCluster(ctx, &awsrds.CreateDBClusterInput{
		DBClusterIdentifier:         aws.String("pg-cluster"),
		Engine:                      aws.String("aurora-postgresql"),
		MasterUsername:              aws.String("admin"),
		MasterUserPassword:          aws.String("password123"),
		DBClusterParameterGroupName: aws.String("cluster-pg"),
	})
	require.NoError(t, err)
	_, err = client.DeleteDBClusterParameterGroup(ctx, &awsrds.DeleteDBClusterParameterGroupInput{
		DBClusterParameterGroupName: aws.String("cluster-pg"),
	})
	assertAWSError(t, err, "InvalidDBClusterParameterGroupState")

	_, err = client.DeleteDBCluster(ctx, &awsrds.DeleteDBClusterInput{
		DBClusterIdentifier: aws.String("pg-cluster"),
		SkipFinalSnapshot:   aws.Bool(true),
	})
	require.NoError(t, err)
	_, err = client.ResetDBClusterParameterGroup(ctx, &awsrds.ResetDBClusterParameterGroupInput{
		DBClusterParameterGroupName: aws.String("cluster-pg"),
		ResetAllParameters:          aws.Bool(true),
	})
	require.NoError(t, err)
	_, err = client.DeleteDBClusterParameterGroup(ctx, &awsrds.DeleteDBClusterParameterGroupInput{
		DBClusterParameterGroupName: aws.String("cluster-pg"),
	})
	require.NoError(t, err)
}
