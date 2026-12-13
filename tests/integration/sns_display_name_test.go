package integration_test

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssns "github.com/aws/aws-sdk-go-v2/service/sns"
	snstypes "github.com/aws/aws-sdk-go-v2/service/sns/types"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A topic created without a DisplayName must read back an empty DisplayName,
// never the topic name. Real SNS returns the key with an empty value.
func TestSNS_CreateTopic_DisplayNameDefaultsToEmpty(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newSNSClient(t)

	out, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{Name: aws.String("dn-empty-topic")})
	require.NoError(t, err)

	attrs, err := client.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: out.TopicArn})
	require.NoError(t, err)
	got, ok := attrs.Attributes["DisplayName"]
	assert.True(t, ok, "real SNS returns DisplayName even when it is unset")
	assert.Equal(t, "", got)
}

func TestSNS_CreateTopic_KeepsExplicitDisplayName(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newSNSClient(t)

	out, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{
		Name:       aws.String("dn-explicit-topic"),
		Attributes: map[string]string{"DisplayName": "hello"},
	})
	require.NoError(t, err)

	attrs, err := client.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: out.TopicArn})
	require.NoError(t, err)
	assert.Equal(t, "hello", attrs.Attributes["DisplayName"])
}

func TestSNS_SetTopicAttributes_DisplayNameToEmpty(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newSNSClient(t)

	out, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{
		Name:       aws.String("dn-clear-topic"),
		Attributes: map[string]string{"DisplayName": "temporary"},
	})
	require.NoError(t, err)

	_, err = client.SetTopicAttributes(ctx, &awssns.SetTopicAttributesInput{
		TopicArn:       out.TopicArn,
		AttributeName:  aws.String("DisplayName"),
		AttributeValue: aws.String(""),
	})
	require.NoError(t, err)

	attrs, err := client.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: out.TopicArn})
	require.NoError(t, err)
	assert.Equal(t, "", attrs.Attributes["DisplayName"])
}

// CreateTopic is idempotent and must not rewrite an existing topic: a
// DisplayName set after creation survives a re-create.
func TestSNS_CreateTopic_IdempotentPreservesAttributes(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newSNSClient(t)

	first, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{Name: aws.String("dn-idem-topic")})
	require.NoError(t, err)

	_, err = client.SetTopicAttributes(ctx, &awssns.SetTopicAttributesInput{
		TopicArn:       first.TopicArn,
		AttributeName:  aws.String("DisplayName"),
		AttributeValue: aws.String("kept"),
	})
	require.NoError(t, err)

	again, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{Name: aws.String("dn-idem-topic")})
	require.NoError(t, err)
	assert.Equal(t, aws.ToString(first.TopicArn), aws.ToString(again.TopicArn))

	attrs, err := client.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: first.TopicArn})
	require.NoError(t, err)
	assert.Equal(t, "kept", attrs.Attributes["DisplayName"])
}

func TestSNS_CreateTopic_RecreateKeepsTags(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newSNSClient(t)

	out, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{
		Name: aws.String("dn-tagged-topic"),
		Tags: []snstypes.Tag{{Key: aws.String("env"), Value: aws.String("prod")}},
	})
	require.NoError(t, err)

	_, err = client.CreateTopic(ctx, &awssns.CreateTopicInput{Name: aws.String("dn-tagged-topic")})
	require.NoError(t, err)

	tags, err := client.ListTagsForResource(ctx, &awssns.ListTagsForResourceInput{ResourceArn: out.TopicArn})
	require.NoError(t, err)
	require.Len(t, tags.Tags, 1)
	assert.Equal(t, "env", aws.ToString(tags.Tags[0].Key))
	assert.Equal(t, "prod", aws.ToString(tags.Tags[0].Value))
}

func TestSNS_CreateTopic_RejectsConflictingDisplayName(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newSNSClient(t)

	_, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{
		Name:       aws.String("dn-conflict-topic"),
		Attributes: map[string]string{"DisplayName": "hello"},
	})
	require.NoError(t, err)

	_, err = client.CreateTopic(ctx, &awssns.CreateTopicInput{
		Name:       aws.String("dn-conflict-topic"),
		Attributes: map[string]string{"DisplayName": "other"},
	})
	require.Error(t, err)
	assertAWSError(t, err, "InvalidParameter")
	var invalid *snstypes.InvalidParameterException
	require.ErrorAs(t, err, &invalid)
	assert.Contains(t, aws.ToString(invalid.Message), "already exists with different attributes")
}

func TestSNS_CreateTopic_FIFODisplayNameDefaultsToEmpty(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newSNSClient(t)

	out, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{
		Name:       aws.String("dn-fifo-topic.fifo"),
		Attributes: map[string]string{"FifoTopic": "true"},
	})
	require.NoError(t, err)

	attrs, err := client.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: out.TopicArn})
	require.NoError(t, err)
	assert.Equal(t, "", attrs.Attributes["DisplayName"])
	assert.Equal(t, "true", attrs.Attributes["FifoTopic"])
}

// FIFO topics created through Terraform may be re-created without FifoTopic
// stored; a supplied false is not a conflict.
func TestSNS_CreateTopic_FifoTopicFalseIsNotAConflict(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newSNSClient(t)

	first, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{Name: aws.String("dn-standard-topic")})
	require.NoError(t, err)

	again, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{
		Name:       aws.String("dn-standard-topic"),
		Attributes: map[string]string{"FifoTopic": "false"},
	})
	require.NoError(t, err)
	assert.Equal(t, aws.ToString(first.TopicArn), aws.ToString(again.TopicArn))
}

// A re-create must not wipe the FIFO deduplication cache, or a duplicate
// message would be delivered again.
func TestSNS_RecreateKeepsFIFODedupCache(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	snsClient := newSNSClient(t)
	sqsClient := newSQSClient(t)

	q, err := sqsClient.CreateQueue(ctx, &awssqs.CreateQueueInput{QueueName: aws.String("dn-dedup-q")})
	require.NoError(t, err)

	topic, err := snsClient.CreateTopic(ctx, &awssns.CreateTopicInput{
		Name: aws.String("dn-dedup-topic.fifo"),
		Attributes: map[string]string{
			"FifoTopic":                 "true",
			"ContentBasedDeduplication": "true",
		},
	})
	require.NoError(t, err)
	topicARN := aws.ToString(topic.TopicArn)

	_, err = snsClient.Subscribe(ctx, &awssns.SubscribeInput{
		TopicArn: aws.String(topicARN),
		Protocol: aws.String("sqs"),
		Endpoint: q.QueueUrl,
	})
	require.NoError(t, err)

	publish := func() {
		t.Helper()
		_, err := snsClient.Publish(ctx, &awssns.PublishInput{
			TopicArn:               aws.String(topicARN),
			Message:                aws.String("deduped"),
			MessageGroupId:         aws.String("g1"),
			MessageDeduplicationId: aws.String("dup-1"),
		})
		require.NoError(t, err)
	}

	publish()
	require.Len(t, pollSQS(ctx, sqsClient, aws.ToString(q.QueueUrl)), 1)

	_, err = snsClient.CreateTopic(ctx, &awssns.CreateTopicInput{Name: aws.String("dn-dedup-topic.fifo")})
	require.NoError(t, err)

	publish()
	out, err := sqsClient.ReceiveMessage(ctx, &awssqs.ReceiveMessageInput{
		QueueUrl:            q.QueueUrl,
		MaxNumberOfMessages: 1,
		WaitTimeSeconds:     1,
	})
	require.NoError(t, err)
	assert.Empty(t, out.Messages, "a re-created FIFO topic must keep its dedup cache")
}
