package integration_test

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscwl "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	awsec2 "github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	kinesistypes "github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	"github.com/aws/aws-sdk-go-v2/service/kms"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBatch4_KinesisStreamEncryption(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newKinesisClient(t)

	_, err := client.CreateStream(ctx, &kinesis.CreateStreamInput{
		StreamName: aws.String("batch4-encrypted"),
		ShardCount: aws.Int32(1),
	})
	require.NoError(t, err)

	keyARN := "arn:aws:kms:us-east-1:000000000000:key/1234abcd-12ab-34cd-56ef-1234567890ab"
	_, err = client.StartStreamEncryption(ctx, &kinesis.StartStreamEncryptionInput{
		StreamName:     aws.String("batch4-encrypted"),
		EncryptionType: kinesistypes.EncryptionTypeKms,
		KeyId:          aws.String(keyARN),
	})
	require.NoError(t, err)

	desc, err := client.DescribeStream(ctx, &kinesis.DescribeStreamInput{StreamName: aws.String("batch4-encrypted")})
	require.NoError(t, err)
	assert.Equal(t, kinesistypes.EncryptionTypeKms, desc.StreamDescription.EncryptionType)
	assert.Equal(t, keyARN, aws.ToString(desc.StreamDescription.KeyId))

	summary, err := client.DescribeStreamSummary(ctx, &kinesis.DescribeStreamSummaryInput{StreamName: aws.String("batch4-encrypted")})
	require.NoError(t, err)
	assert.Equal(t, kinesistypes.EncryptionTypeKms, summary.StreamDescriptionSummary.EncryptionType)
	assert.Equal(t, keyARN, aws.ToString(summary.StreamDescriptionSummary.KeyId))

	_, err = client.StopStreamEncryption(ctx, &kinesis.StopStreamEncryptionInput{
		StreamName:     aws.String("batch4-encrypted"),
		EncryptionType: kinesistypes.EncryptionTypeKms,
		KeyId:          aws.String(keyARN),
	})
	require.NoError(t, err)
	desc, err = client.DescribeStream(ctx, &kinesis.DescribeStreamInput{StreamName: aws.String("batch4-encrypted")})
	require.NoError(t, err)
	assert.Equal(t, kinesistypes.EncryptionTypeNone, desc.StreamDescription.EncryptionType)
	assert.Empty(t, aws.ToString(desc.StreamDescription.KeyId))

	_, err = client.StartStreamEncryption(ctx, &kinesis.StartStreamEncryptionInput{
		StreamName:     aws.String("batch4-encrypted"),
		EncryptionType: kinesistypes.EncryptionTypeKms,
		KeyId:          aws.String("not-a-key"),
	})
	assertAWSError(t, err, "InvalidArgumentException")
}

func TestBatch4_LogsKMSAndResourcePolicy(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newCWLClient(t)

	kmsClient := newKMSClient(t)
	key, err := kmsClient.CreateKey(ctx, &kms.CreateKeyInput{Description: aws.String("batch4-logs")})
	require.NoError(t, err)
	keyARN := aws.ToString(key.KeyMetadata.Arn)

	_, err = client.CreateLogGroup(ctx, &awscwl.CreateLogGroupInput{
		LogGroupName: aws.String("/batch4/encrypted"),
		KmsKeyId:     aws.String(keyARN),
		Tags:         map[string]string{"env": "prod"},
	})
	require.NoError(t, err)

	groups, err := client.DescribeLogGroups(ctx, &awscwl.DescribeLogGroupsInput{LogGroupNamePrefix: aws.String("/batch4/encrypted")})
	require.NoError(t, err)
	require.Len(t, groups.LogGroups, 1)
	assert.Equal(t, keyARN, aws.ToString(groups.LogGroups[0].KmsKeyId))

	_, err = client.CreateLogGroup(ctx, &awscwl.CreateLogGroupInput{LogGroupName: aws.String("/batch4/assoc")})
	require.NoError(t, err)
	_, err = client.AssociateKmsKey(ctx, &awscwl.AssociateKmsKeyInput{
		LogGroupName: aws.String("/batch4/assoc"),
		KmsKeyId:     aws.String(keyARN),
	})
	require.NoError(t, err)
	groups, err = client.DescribeLogGroups(ctx, &awscwl.DescribeLogGroupsInput{LogGroupNamePrefix: aws.String("/batch4/assoc")})
	require.NoError(t, err)
	assert.Equal(t, keyARN, aws.ToString(groups.LogGroups[0].KmsKeyId))

	_, err = client.DisassociateKmsKey(ctx, &awscwl.DisassociateKmsKeyInput{LogGroupName: aws.String("/batch4/assoc")})
	require.NoError(t, err)
	groups, err = client.DescribeLogGroups(ctx, &awscwl.DescribeLogGroupsInput{LogGroupNamePrefix: aws.String("/batch4/assoc")})
	require.NoError(t, err)
	assert.Empty(t, aws.ToString(groups.LogGroups[0].KmsKeyId))

	_, err = client.AssociateKmsKey(ctx, &awscwl.AssociateKmsKeyInput{
		LogGroupName: aws.String("/batch4/assoc"),
		KmsKeyId:     aws.String("arn:aws:kms:us-east-1:000000000000:key/00000000-0000-0000-0000-000000000000"),
	})
	assertAWSError(t, err, "ResourceNotFoundException")

	doc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"logs.amazonaws.com"},"Action":"logs:PutLogEvents","Resource":"*"}]}`
	_, err = client.PutResourcePolicy(ctx, &awscwl.PutResourcePolicyInput{
		PolicyName:     aws.String("batch4-policy"),
		PolicyDocument: aws.String(doc),
	})
	require.NoError(t, err)
	policies, err := client.DescribeResourcePolicies(ctx, &awscwl.DescribeResourcePoliciesInput{})
	require.NoError(t, err)
	require.Len(t, policies.ResourcePolicies, 1)
	assert.Equal(t, "batch4-policy", aws.ToString(policies.ResourcePolicies[0].PolicyName))
	assert.Equal(t, doc, aws.ToString(policies.ResourcePolicies[0].PolicyDocument))
	require.NotNil(t, policies.ResourcePolicies[0].LastUpdatedTime)

	_, err = client.PutResourcePolicy(ctx, &awscwl.PutResourcePolicyInput{
		PolicyName:     aws.String("batch4-bad"),
		PolicyDocument: aws.String("{not json"),
	})
	assertAWSError(t, err, "InvalidParameterException")

	_, err = client.DeleteResourcePolicy(ctx, &awscwl.DeleteResourcePolicyInput{PolicyName: aws.String("batch4-policy")})
	require.NoError(t, err)
	policies, err = client.DescribeResourcePolicies(ctx, &awscwl.DescribeResourcePoliciesInput{})
	require.NoError(t, err)
	assert.Empty(t, policies.ResourcePolicies)
}

func TestBatch4_VpcEndpointServiceCatalog(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	ec2Client := newEC2Client(t)

	names := []string{
		"com.amazonaws.us-east-1.datasync",
		"com.amazonaws.us-east-1.ecs",
		"com.amazonaws.us-east-1.ecs-agent",
		"com.amazonaws.us-east-1.ecs-telemetry",
		"com.amazonaws.us-east-1.elasticmapreduce",
		"com.amazonaws.us-east-1.autoscaling",
		"com.amazonaws.us-east-1.backup",
		"com.amazonaws.us-east-1.redshift",
		"com.amazonaws.us-east-1.redshift-data",
		"com.amazonaws.us-east-1.sagemaker.api",
		"com.amazonaws.us-east-1.sagemaker.runtime",
		"com.amazonaws.us-east-1.bedrock-runtime",
		"com.amazonaws.us-east-1.kinesis-firehose",
		"com.amazonaws.us-east-1.cloudformation",
		"com.amazonaws.us-east-1.codebuild",
		"com.amazonaws.us-east-1.config",
		"com.amazonaws.us-east-1.eks",
		"com.amazonaws.us-east-1.elasticfilesystem",
		"com.amazonaws.us-east-1.states",
		"com.amazonaws.us-east-1.sync-states",
	}
	services, err := ec2Client.DescribeVpcEndpointServices(ctx, &awsec2.DescribeVpcEndpointServicesInput{ServiceNames: names})
	require.NoError(t, err)
	assert.Len(t, services.ServiceDetails, len(names))

	// The datasync service is usable for CreateVpcEndpoint.
	vpcs, err := ec2Client.DescribeVpcs(ctx, &awsec2.DescribeVpcsInput{})
	require.NoError(t, err)
	require.NotEmpty(t, vpcs.Vpcs)
	vpcID := vpcs.Vpcs[0].VpcId

	created, err := ec2Client.CreateVpcEndpoint(ctx, &awsec2.CreateVpcEndpointInput{
		VpcId:             vpcID,
		ServiceName:       aws.String("com.amazonaws.us-east-1.datasync"),
		VpcEndpointType:   "Interface",
		PrivateDnsEnabled: aws.Bool(true),
	})
	require.NoError(t, err)
	assert.Equal(t, "com.amazonaws.us-east-1.datasync", aws.ToString(created.VpcEndpoint.ServiceName))
}
