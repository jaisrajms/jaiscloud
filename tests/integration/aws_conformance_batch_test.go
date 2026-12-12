package integration_test

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsdynamo "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamotypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	awsec2 "github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	awsiam "github.com/aws/aws-sdk-go-v2/service/iam"
	awskms "github.com/aws/aws-sdk-go-v2/service/kms"
	awssns "github.com/aws/aws-sdk-go-v2/service/sns"
	snstypes "github.com/aws/aws-sdk-go-v2/service/sns/types"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSQS_QueueURL_AlternateHost(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newSQSClient(t)

	out, err := client.CreateQueue(ctx, &awssqs.CreateQueueInput{QueueName: aws.String("conf-alt-host")})
	require.NoError(t, err)

	alternate := strings.Replace(*out.QueueUrl, "localhost", "sqs.us-east-1.amazonaws.com", 1)
	_, err = client.GetQueueAttributes(ctx, &awssqs.GetQueueAttributesInput{QueueUrl: aws.String(alternate)})
	require.NoError(t, err)
}

func TestSQS_QueueURL_BareNameRejected(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newSQSClient(t)

	_, err := client.GetQueueAttributes(ctx, &awssqs.GetQueueAttributesInput{QueueUrl: aws.String("bare-name")})
	assertAWSError(t, err, "InvalidAddress")
}

func TestSQS_CreateQueue_TagsFromJSON(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newSQSClient(t)

	out, err := client.CreateQueue(ctx, &awssqs.CreateQueueInput{
		QueueName: aws.String("conf-tags"),
		Tags:      map[string]string{"a": "b"},
	})
	require.NoError(t, err)

	tags, err := client.ListQueueTags(ctx, &awssqs.ListQueueTagsInput{QueueUrl: out.QueueUrl})
	require.NoError(t, err)
	assert.Equal(t, "b", tags.Tags["a"])
}

func TestSQS_GetQueueAttributes_DefaultsAndOneMiB(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newSQSClient(t)

	out, err := client.CreateQueue(ctx, &awssqs.CreateQueueInput{QueueName: aws.String("conf-defaults")})
	require.NoError(t, err)

	attrs, err := client.GetQueueAttributes(ctx, &awssqs.GetQueueAttributesInput{
		QueueUrl:       out.QueueUrl,
		AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameAll},
	})
	require.NoError(t, err)
	assert.Equal(t, "1048576", attrs.Attributes["MaximumMessageSize"])
	assert.Equal(t, "true", attrs.Attributes["SqsManagedSseEnabled"])
	assert.Equal(t, "300", attrs.Attributes["KmsDataKeyReusePeriodSeconds"])

	body := strings.Repeat("x", 300*1024)
	bodyCopy := body
	_, err = client.SendMessage(ctx, &awssqs.SendMessageInput{
		QueueUrl:    out.QueueUrl,
		MessageBody: &bodyCopy,
	})
	require.NoError(t, err)

	msg, err := client.ReceiveMessage(ctx, &awssqs.ReceiveMessageInput{QueueUrl: out.QueueUrl})
	require.NoError(t, err)
	require.Len(t, msg.Messages, 1)
	assert.Len(t, *msg.Messages[0].Body, 300*1024)
}

func TestSNS_CreateTopic_AttributesAndTags(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newSNSClient(t)

	out, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{
		Name: aws.String("conf-topic.fifo"),
		Attributes: map[string]string{
			"FifoTopic":                 "true",
			"ContentBasedDeduplication": "true",
		},
		Tags: []snstypes.Tag{{Key: aws.String("a"), Value: aws.String("b")}},
	})
	require.NoError(t, err)

	attrs, err := client.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: out.TopicArn})
	require.NoError(t, err)
	assert.Equal(t, "true", attrs.Attributes["ContentBasedDeduplication"])

	tags, err := client.ListTagsForResource(ctx, &awssns.ListTagsForResourceInput{ResourceArn: out.TopicArn})
	require.NoError(t, err)
	assert.Len(t, tags.Tags, 1)
	assert.Equal(t, "a", *tags.Tags[0].Key)
	assert.Equal(t, "b", *tags.Tags[0].Value)
}

func TestDynamoDB_CreateTable_Tags(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newDynamoClient(t)

	out, err := client.CreateTable(ctx, &awsdynamo.CreateTableInput{
		TableName: aws.String("conf-tags"),
		KeySchema: []dynamotypes.KeySchemaElement{
			{AttributeName: aws.String("id"), KeyType: dynamotypes.KeyTypeHash},
		},
		AttributeDefinitions: []dynamotypes.AttributeDefinition{
			{AttributeName: aws.String("id"), AttributeType: dynamotypes.ScalarAttributeTypeS},
		},
		BillingMode: dynamotypes.BillingModePayPerRequest,
		Tags:        []dynamotypes.Tag{{Key: aws.String("a"), Value: aws.String("b")}},
	})
	require.NoError(t, err)

	tags, err := client.ListTagsOfResource(ctx, &awsdynamo.ListTagsOfResourceInput{
		ResourceArn: out.TableDescription.TableArn,
	})
	require.NoError(t, err)
	assert.Len(t, tags.Tags, 1)
	assert.Equal(t, "a", *tags.Tags[0].Key)
	assert.Equal(t, "b", *tags.Tags[0].Value)
}

func TestKMS_CreateKey_StoresAndEnforcesPolicy(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newKMSClient(t)

	policy := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"kms:*","Resource":"*"}]}`
	out, err := client.CreateKey(ctx, &awskms.CreateKeyInput{Policy: aws.String(policy)})
	require.NoError(t, err)

	got, err := client.GetKeyPolicy(ctx, &awskms.GetKeyPolicyInput{
		KeyId:      out.KeyMetadata.KeyId,
		PolicyName: aws.String("default"),
	})
	require.NoError(t, err)
	assert.Equal(t, policy, *got.Policy)

	_, err = client.Encrypt(ctx, &awskms.EncryptInput{
		KeyId:     out.KeyMetadata.KeyId,
		Plaintext: []byte("hello"),
	})
	assertAWSError(t, err, "AccessDeniedException")
}

func TestIAM_CreatePolicy_DefaultVersion(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newIAMClient(t)

	doc := `{"Version":"2012-10-17","Statement":[]}`
	created, err := client.CreatePolicy(ctx, &awsiam.CreatePolicyInput{
		PolicyName:     aws.String("conf-policy"),
		PolicyDocument: aws.String(doc),
	})
	require.NoError(t, err)
	assert.Equal(t, "v1", *created.Policy.DefaultVersionId)

	got, err := client.GetPolicy(ctx, &awsiam.GetPolicyInput{PolicyArn: created.Policy.Arn})
	require.NoError(t, err)
	assert.Equal(t, "v1", *got.Policy.DefaultVersionId)

	version, err := client.GetPolicyVersion(ctx, &awsiam.GetPolicyVersionInput{
		PolicyArn: created.Policy.Arn,
		VersionId: aws.String("v1"),
	})
	require.NoError(t, err)
	assert.Equal(t, doc, *version.PolicyVersion.Document)

	versions, err := client.ListPolicyVersions(ctx, &awsiam.ListPolicyVersionsInput{PolicyArn: created.Policy.Arn})
	require.NoError(t, err)
	require.Len(t, versions.Versions, 1)
	assert.Equal(t, "v1", *versions.Versions[0].VersionId)

	next, err := client.CreatePolicyVersion(ctx, &awsiam.CreatePolicyVersionInput{
		PolicyArn:      created.Policy.Arn,
		PolicyDocument: aws.String(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`),
		SetAsDefault:   true,
	})
	require.NoError(t, err)
	assert.Equal(t, "v2", *next.PolicyVersion.VersionId)
}

func TestEC2_DescribeSubnets_Filters(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newEC2Client(t)

	vpc, err := client.CreateVpc(ctx, &awsec2.CreateVpcInput{CidrBlock: aws.String("10.0.0.0/16")})
	require.NoError(t, err)

	one, err := client.CreateSubnet(ctx, &awsec2.CreateSubnetInput{
		VpcId:            vpc.Vpc.VpcId,
		CidrBlock:        aws.String("10.0.1.0/24"),
		AvailabilityZone: aws.String("us-east-1a"),
	})
	require.NoError(t, err)
	_, err = client.CreateSubnet(ctx, &awsec2.CreateSubnetInput{
		VpcId:            vpc.Vpc.VpcId,
		CidrBlock:        aws.String("10.0.2.0/24"),
		AvailabilityZone: aws.String("us-east-1b"),
	})
	require.NoError(t, err)

	out, err := client.DescribeSubnets(ctx, &awsec2.DescribeSubnetsInput{
		Filters: []ec2types.Filter{{
			Name:   aws.String("cidr-block"),
			Values: []string{"10.0.1.0/24"},
		}},
	})
	require.NoError(t, err)
	require.Len(t, out.Subnets, 1)
	assert.Equal(t, *one.Subnet.SubnetId, *out.Subnets[0].SubnetId)
}
