package integration_test

import (
	"context"
	"encoding/json"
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

// A re-create that supplies an AWS default value is not a conflict with a
// topic that never stored it.
func TestSNS_CreateTopic_AWSDefaultValuesAreNotAConflict(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newSNSClient(t)

	first, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{Name: aws.String("dn-defaults-topic")})
	require.NoError(t, err)

	again, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{
		Name: aws.String("dn-defaults-topic"),
		Attributes: map[string]string{
			"TracingConfig":      "PassThrough",
			"SignatureVersion":   "1",
			"MaximumMessageSize": "262144",
		},
	})
	require.NoError(t, err)
	assert.Equal(t, aws.ToString(first.TopicArn), aws.ToString(again.TopicArn))
}

func TestSNS_AddPermission_EmitsIAMPolicy(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newSNSClient(t)

	out, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{Name: aws.String("dn-policy-topic")})
	require.NoError(t, err)

	_, err = client.AddPermission(ctx, &awssns.AddPermissionInput{
		TopicArn:     out.TopicArn,
		Label:        aws.String("publish"),
		AWSAccountId: []string{"111122223333"},
		ActionName:   []string{"Publish"},
	})
	require.NoError(t, err)

	attrs, err := client.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: out.TopicArn})
	require.NoError(t, err)

	var doc struct {
		Statement []struct {
			Sid       string `json:"Sid"`
			Principal struct {
				AWS any `json:"AWS"`
			} `json:"Principal"`
			Action   []string `json:"Action"`
			Resource string   `json:"Resource"`
		} `json:"Statement"`
	}
	require.NoError(t, json.Unmarshal([]byte(attrs.Attributes["Policy"]), &doc))
	require.Len(t, doc.Statement, 2)
	stmt := doc.Statement[1]
	assert.Equal(t, "publish", stmt.Sid)
	assert.Equal(t, []any{"111122223333"}, stmt.Principal.AWS)
	assert.Equal(t, []string{"SNS:Publish"}, stmt.Action)
	assert.Equal(t, aws.ToString(out.TopicArn), stmt.Resource)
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
