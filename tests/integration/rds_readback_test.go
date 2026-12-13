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

func TestRDSInstanceAttributeRoundTrip(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newRDSClient(t)

	out, err := client.CreateDBInstance(ctx, &awsrds.CreateDBInstanceInput{
		DBInstanceIdentifier:               aws.String("attr-db"),
		DBInstanceClass:                    aws.String("db.t3.medium"),
		Engine:                             aws.String("postgres"),
		EngineVersion:                      aws.String("15.4"),
		AllocatedStorage:                   aws.Int32(100),
		StorageType:                        aws.String("gp3"),
		Iops:                               aws.Int32(3000),
		StorageEncrypted:                   aws.Bool(true),
		KmsKeyId:                           aws.String("arn:aws:kms:us-east-1:000000000000:key/1234"),
		CACertificateIdentifier:            aws.String("rds-ca-2019"),
		MasterUsername:                     aws.String("admin"),
		MasterUserPassword:                 aws.String("password123"),
		DBName:                             aws.String("appdb"),
		Port:                               aws.Int32(5432),
		AvailabilityZone:                   aws.String("us-east-1b"),
		MultiAZ:                            aws.Bool(true),
		PubliclyAccessible:                 aws.Bool(true),
		BackupRetentionPeriod:              aws.Int32(7),
		PreferredBackupWindow:              aws.String("04:00-04:30"),
		PreferredMaintenanceWindow:         aws.String("sun:05:00-sun:05:30"),
		MonitoringInterval:                 aws.Int32(60),
		MonitoringRoleArn:                  aws.String("arn:aws:iam::000000000000:role/rds-monitoring"),
		EnablePerformanceInsights:          aws.Bool(true),
		PerformanceInsightsKMSKeyId:        aws.String("arn:aws:kms:us-east-1:000000000000:key/5678"),
		PerformanceInsightsRetentionPeriod: aws.Int32(465),
		EnableIAMDatabaseAuthentication:    aws.Bool(true),
		AutoMinorVersionUpgrade:            aws.Bool(false),
		EnableCloudwatchLogsExports:        []string{"postgresql", "upgrade"},
		CopyTagsToSnapshot:                 aws.Bool(true),
		DeletionProtection:                 aws.Bool(true),
		DBParameterGroupName:               aws.String("attr-pg"),
		OptionGroupName:                    aws.String("attr-og"),
		DBSubnetGroupName:                  aws.String("attr-subnets"),
		VpcSecurityGroupIds:                []string{"sg-1234"},
		Tags: []types.Tag{
			{Key: aws.String("env"), Value: aws.String("test")},
		},
	})
	require.NoError(t, err)
	require.NotNil(t, out.DBInstance)
	require.NotEmpty(t, aws.ToString(out.DBInstance.DbiResourceId))
	assert.NotEmpty(t, aws.ToString(out.DBInstance.DBInstanceArn))

	desc, err := client.DescribeDBInstances(ctx, &awsrds.DescribeDBInstancesInput{
		DBInstanceIdentifier: aws.String("attr-db"),
	})
	require.NoError(t, err)
	require.Len(t, desc.DBInstances, 1)
	inst := desc.DBInstances[0]
	assert.Equal(t, "gp3", aws.ToString(inst.StorageType))
	assert.Equal(t, int32(3000), aws.ToInt32(inst.Iops))
	assert.True(t, aws.ToBool(inst.StorageEncrypted))
	assert.Equal(t, "arn:aws:kms:us-east-1:000000000000:key/1234", aws.ToString(inst.KmsKeyId))
	assert.Equal(t, "rds-ca-2019", aws.ToString(inst.CACertificateIdentifier))
	assert.Equal(t, int32(60), aws.ToInt32(inst.MonitoringInterval))
	assert.Equal(t, "arn:aws:iam::000000000000:role/rds-monitoring", aws.ToString(inst.MonitoringRoleArn))
	assert.True(t, aws.ToBool(inst.PerformanceInsightsEnabled))
	assert.Equal(t, "arn:aws:kms:us-east-1:000000000000:key/5678", aws.ToString(inst.PerformanceInsightsKMSKeyId))
	assert.Equal(t, int32(465), aws.ToInt32(inst.PerformanceInsightsRetentionPeriod))
	assert.True(t, aws.ToBool(inst.IAMDatabaseAuthenticationEnabled))
	assert.False(t, aws.ToBool(inst.AutoMinorVersionUpgrade))
	assert.Equal(t, []string{"postgresql", "upgrade"}, inst.EnabledCloudwatchLogsExports)
	assert.True(t, aws.ToBool(inst.CopyTagsToSnapshot))
	assert.True(t, aws.ToBool(inst.DeletionProtection))
	assert.Equal(t, "04:00-04:30", aws.ToString(inst.PreferredBackupWindow))
	assert.Equal(t, "sun:05:00-sun:05:30", aws.ToString(inst.PreferredMaintenanceWindow))
	assert.Equal(t, "us-east-1b", aws.ToString(inst.AvailabilityZone))
	assert.Equal(t, "attr-og", aws.ToString(inst.OptionGroupMemberships[0].OptionGroupName))
	require.Len(t, inst.DBParameterGroups, 1)
	assert.Equal(t, "attr-pg", aws.ToString(inst.DBParameterGroups[0].DBParameterGroupName))
	require.Len(t, inst.VpcSecurityGroups, 1)
	assert.Equal(t, "sg-1234", aws.ToString(inst.VpcSecurityGroups[0].VpcSecurityGroupId))
	require.Len(t, inst.TagList, 1)
	assert.Equal(t, "env", aws.ToString(inst.TagList[0].Key))

	// DbiResourceId is the Terraform resource ID and must be filterable.
	byResourceID, err := client.DescribeDBInstances(ctx, &awsrds.DescribeDBInstancesInput{
		Filters: []types.Filter{{
			Name:   aws.String("dbi-resource-id"),
			Values: []string{aws.ToString(inst.DbiResourceId)},
		}},
	})
	require.NoError(t, err)
	require.Len(t, byResourceID.DBInstances, 1)

	_, err = client.ModifyDBInstance(ctx, &awsrds.ModifyDBInstanceInput{
		DBInstanceIdentifier:            aws.String("attr-db"),
		AllocatedStorage:                aws.Int32(200),
		BackupRetentionPeriod:           aws.Int32(14),
		Iops:                            aws.Int32(4000),
		AutoMinorVersionUpgrade:         aws.Bool(true),
		DeletionProtection:              aws.Bool(false),
		EnableIAMDatabaseAuthentication: aws.Bool(false),
		CloudwatchLogsExportConfiguration: &types.CloudwatchLogsExportConfiguration{
			EnableLogTypes: []string{"postgresql"},
		},
		VpcSecurityGroupIds:   []string{"sg-5678"},
		PreferredBackupWindow: aws.String("05:00-05:30"),
	})
	require.NoError(t, err)

	desc, err = client.DescribeDBInstances(ctx, &awsrds.DescribeDBInstancesInput{
		DBInstanceIdentifier: aws.String("attr-db"),
	})
	require.NoError(t, err)
	inst = desc.DBInstances[0]
	assert.Equal(t, int32(200), aws.ToInt32(inst.AllocatedStorage))
	assert.Equal(t, int32(14), aws.ToInt32(inst.BackupRetentionPeriod))
	assert.Equal(t, int32(4000), aws.ToInt32(inst.Iops))
	assert.True(t, aws.ToBool(inst.AutoMinorVersionUpgrade))
	assert.False(t, aws.ToBool(inst.DeletionProtection))
	assert.False(t, aws.ToBool(inst.IAMDatabaseAuthenticationEnabled))
	assert.Equal(t, []string{"postgresql"}, inst.EnabledCloudwatchLogsExports)
	require.Len(t, inst.VpcSecurityGroups, 1)
	assert.Equal(t, "sg-5678", aws.ToString(inst.VpcSecurityGroups[0].VpcSecurityGroupId))
	assert.Equal(t, "05:00-05:30", aws.ToString(inst.PreferredBackupWindow))

	_, err = client.DeleteDBInstance(ctx, &awsrds.DeleteDBInstanceInput{
		DBInstanceIdentifier: aws.String("attr-db"),
		SkipFinalSnapshot:    aws.Bool(true),
	})
	require.NoError(t, err)
	gone, err := client.DescribeDBInstances(ctx, &awsrds.DescribeDBInstancesInput{
		Filters: []types.Filter{{
			Name:   aws.String("dbi-resource-id"),
			Values: []string{aws.ToString(inst.DbiResourceId)},
		}},
	})
	require.NoError(t, err)
	assert.Empty(t, gone.DBInstances)
}

func TestRDSClusterAttributeRoundTrip(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newRDSClient(t)

	_, err := client.CreateDBCluster(ctx, &awsrds.CreateDBClusterInput{
		DBClusterIdentifier:                aws.String("attr-cluster"),
		Engine:                             aws.String("aurora-postgresql"),
		EngineVersion:                      aws.String("15.4"),
		EngineMode:                         aws.String("provisioned"),
		MasterUsername:                     aws.String("admin"),
		MasterUserPassword:                 aws.String("password123"),
		DatabaseName:                       aws.String("appdb"),
		Port:                               aws.Int32(5432),
		BackupRetentionPeriod:              aws.Int32(7),
		PreferredBackupWindow:              aws.String("04:00-04:30"),
		PreferredMaintenanceWindow:         aws.String("sun:05:00-sun:05:30"),
		StorageEncrypted:                   aws.Bool(true),
		KmsKeyId:                           aws.String("arn:aws:kms:us-east-1:000000000000:key/1234"),
		DeletionProtection:                 aws.Bool(true),
		CopyTagsToSnapshot:                 aws.Bool(true),
		EnableCloudwatchLogsExports:        []string{"postgresql"},
		DBClusterParameterGroupName:        aws.String("attr-cluster-pg"),
		DBSubnetGroupName:                  aws.String("attr-subnets"),
		VpcSecurityGroupIds:                []string{"sg-1234"},
		AllocatedStorage:                   aws.Int32(100),
		StorageType:                        aws.String("aurora"),
		EnablePerformanceInsights:          aws.Bool(true),
		PerformanceInsightsKMSKeyId:        aws.String("arn:aws:kms:us-east-1:000000000000:key/5678"),
		PerformanceInsightsRetentionPeriod: aws.Int32(465),
		EnableIAMDatabaseAuthentication:    aws.Bool(true),
		AutoMinorVersionUpgrade:            aws.Bool(false),
		MonitoringInterval:                 aws.Int32(60),
		MonitoringRoleArn:                  aws.String("arn:aws:iam::000000000000:role/rds-monitoring"),
		Tags: []types.Tag{
			{Key: aws.String("env"), Value: aws.String("test")},
		},
	})
	require.NoError(t, err)

	desc, err := client.DescribeDBClusters(ctx, &awsrds.DescribeDBClustersInput{
		DBClusterIdentifier: aws.String("attr-cluster"),
	})
	require.NoError(t, err)
	require.Len(t, desc.DBClusters, 1)
	cluster := desc.DBClusters[0]
	assert.Equal(t, "arn:aws:rds:us-east-1:000000000000:cluster:attr-cluster", aws.ToString(cluster.DBClusterArn))
	assert.NotEmpty(t, aws.ToString(cluster.DbClusterResourceId))
	assert.True(t, aws.ToBool(cluster.StorageEncrypted))
	assert.Equal(t, "arn:aws:kms:us-east-1:000000000000:key/1234", aws.ToString(cluster.KmsKeyId))
	assert.True(t, aws.ToBool(cluster.DeletionProtection))
	assert.True(t, aws.ToBool(cluster.CopyTagsToSnapshot))
	assert.Equal(t, []string{"postgresql"}, cluster.EnabledCloudwatchLogsExports)
	assert.Equal(t, "04:00-04:30", aws.ToString(cluster.PreferredBackupWindow))
	assert.Equal(t, "sun:05:00-sun:05:30", aws.ToString(cluster.PreferredMaintenanceWindow))
	assert.Equal(t, "attr-cluster-pg", aws.ToString(cluster.DBClusterParameterGroup))
	assert.Equal(t, "sg-1234", aws.ToString(cluster.VpcSecurityGroups[0].VpcSecurityGroupId))
	assert.Equal(t, "attr-subnets", aws.ToString(cluster.DBSubnetGroup))
	require.Len(t, cluster.TagList, 1)
	assert.Equal(t, "env", aws.ToString(cluster.TagList[0].Key))
	assert.Contains(t, aws.ToString(cluster.Endpoint), "attr-cluster")
	assert.Contains(t, aws.ToString(cluster.ReaderEndpoint), "attr-cluster")

	_, err = client.ModifyDBCluster(ctx, &awsrds.ModifyDBClusterInput{
		DBClusterIdentifier:   aws.String("attr-cluster"),
		BackupRetentionPeriod: aws.Int32(14),
		DeletionProtection:    aws.Bool(false),
		CloudwatchLogsExportConfiguration: &types.CloudwatchLogsExportConfiguration{
			EnableLogTypes: []string{"postgresql", "upgrade"},
		},
		VpcSecurityGroupIds:   []string{"sg-5678"},
		PreferredBackupWindow: aws.String("05:00-05:30"),
	})
	require.NoError(t, err)
	desc, err = client.DescribeDBClusters(ctx, &awsrds.DescribeDBClustersInput{
		DBClusterIdentifier: aws.String("attr-cluster"),
	})
	require.NoError(t, err)
	cluster = desc.DBClusters[0]
	assert.Equal(t, int32(14), aws.ToInt32(cluster.BackupRetentionPeriod))
	assert.False(t, aws.ToBool(cluster.DeletionProtection))
	assert.Equal(t, []string{"postgresql", "upgrade"}, cluster.EnabledCloudwatchLogsExports)
	assert.Equal(t, "sg-5678", aws.ToString(cluster.VpcSecurityGroups[0].VpcSecurityGroupId))

	_, err = client.DeleteDBCluster(ctx, &awsrds.DeleteDBClusterInput{
		DBClusterIdentifier: aws.String("attr-cluster"),
		SkipFinalSnapshot:   aws.Bool(true),
	})
	require.NoError(t, err)
	_, err = client.DescribeDBClusters(ctx, &awsrds.DescribeDBClustersInput{
		DBClusterIdentifier: aws.String("attr-cluster"),
	})
	require.Error(t, err)
}
