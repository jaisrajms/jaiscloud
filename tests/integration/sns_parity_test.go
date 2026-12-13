package integration_test

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssns "github.com/aws/aws-sdk-go-v2/service/sns"
	snstypes "github.com/aws/aws-sdk-go-v2/service/sns/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSNS_SubscriptionCounters(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newSNSClient(t)

	topic, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{Name: aws.String("counter-topic")})
	require.NoError(t, err)

	sub, err := client.Subscribe(ctx, &awssns.SubscribeInput{
		TopicArn: topic.TopicArn,
		Protocol: aws.String("sqs"),
		Endpoint: aws.String("arn:aws:sqs:us-east-1:000000000000:counter-q"),
	})
	require.NoError(t, err)

	attrs, err := client.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: topic.TopicArn})
	require.NoError(t, err)
	assert.Equal(t, "1", attrs.Attributes["SubscriptionsConfirmed"])
	assert.Equal(t, "0", attrs.Attributes["SubscriptionsPending"])
	assert.Equal(t, "0", attrs.Attributes["SubscriptionsDeleted"])

	_, err = client.Unsubscribe(ctx, &awssns.UnsubscribeInput{SubscriptionArn: sub.SubscriptionArn})
	require.NoError(t, err)

	attrs, err = client.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: topic.TopicArn})
	require.NoError(t, err)
	assert.Equal(t, "0", attrs.Attributes["SubscriptionsConfirmed"])
	assert.Equal(t, "1", attrs.Attributes["SubscriptionsDeleted"])
}

func TestSNS_CreateTopic_RejectsConflictingTags(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newSNSClient(t)

	_, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{
		Name: aws.String("tag-conflict-topic"),
		Tags: []snstypes.Tag{{Key: aws.String("env"), Value: aws.String("prod")}},
	})
	require.NoError(t, err)

	_, err = client.CreateTopic(ctx, &awssns.CreateTopicInput{
		Name: aws.String("tag-conflict-topic"),
		Tags: []snstypes.Tag{{Key: aws.String("env"), Value: aws.String("dev")}},
	})
	require.Error(t, err)
	assertAWSError(t, err, "InvalidParameter")
	var invalid *snstypes.InvalidParameterException
	require.ErrorAs(t, err, &invalid)
	assert.Contains(t, aws.ToString(invalid.Message), "different tags")

	// Re-supplying the same tags is idempotent.
	_, err = client.CreateTopic(ctx, &awssns.CreateTopicInput{
		Name: aws.String("tag-conflict-topic"),
		Tags: []snstypes.Tag{{Key: aws.String("env"), Value: aws.String("prod")}},
	})
	require.NoError(t, err)
}

func TestSNS_CreateTopic_Validation(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newSNSClient(t)

	cases := []struct {
		name  string
		topic string
		attrs map[string]string
	}{
		{name: "invalid name", topic: "bad.name"},
		{name: "fifo attribute on standard", topic: "standard-topic", attrs: map[string]string{"FifoTopic": "true"}},
		{name: "dedup on standard", topic: "dedup-standard", attrs: map[string]string{"ContentBasedDeduplication": "true"}},
		{name: "unknown attribute", topic: "unknown-attribute", attrs: map[string]string{"NotAnAttribute": "x"}},
		{name: "reserved attribute", topic: "reserved-attribute", attrs: map[string]string{"TopicArn": "arn:aws:sns:us-east-1:000000000000:x"}},
		{name: "invalid tracing", topic: "invalid-tracing", attrs: map[string]string{"TracingConfig": "Sometimes"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{
				Name:       aws.String(tc.topic),
				Attributes: tc.attrs,
			})
			require.Error(t, err)
			assertAWSError(t, err, "InvalidParameter")
		})
	}
}

func TestSNS_SetTopicAttributes_Validation(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newSNSClient(t)

	topic, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{Name: aws.String("set-validation-topic")})
	require.NoError(t, err)

	for _, attr := range []string{"NotAnAttribute", "FifoTopic"} {
		_, err := client.SetTopicAttributes(ctx, &awssns.SetTopicAttributesInput{
			TopicArn:       topic.TopicArn,
			AttributeName:  aws.String(attr),
			AttributeValue: aws.String("x"),
		})
		require.Error(t, err, "attribute %q should be rejected", attr)
		assertAWSError(t, err, "InvalidParameter")
	}
}

func TestSNS_GetTopicAttributes_Defaults(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newSNSClient(t)

	topic, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{Name: aws.String("defaults-topic")})
	require.NoError(t, err)

	attrs, err := client.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: topic.TopicArn})
	require.NoError(t, err)
	assert.Equal(t, "PassThrough", attrs.Attributes["TracingConfig"])
	assert.Contains(t, attrs.Attributes["EffectiveDeliveryPolicy"], `"numRetries":3`)

	fifo, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{
		Name:       aws.String("defaults-fifo.fifo"),
		Attributes: map[string]string{"FifoTopic": "true"},
	})
	require.NoError(t, err)
	fifoAttrs, err := client.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: fifo.TopicArn})
	require.NoError(t, err)
	_, ok := fifoAttrs.Attributes["TracingConfig"]
	assert.False(t, ok, "TracingConfig is only supported on standard topics")
}

func TestSNS_ConfirmSubscription_DoesNotDoubleCount(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	client := newSNSClient(t)

	topic, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{Name: aws.String("confirm-counter-topic")})
	require.NoError(t, err)

	_, err = client.Subscribe(ctx, &awssns.SubscribeInput{
		TopicArn: topic.TopicArn,
		Protocol: aws.String("http"),
		Endpoint: aws.String("http://example.test/hook"),
	})
	require.NoError(t, err)

	_, err = client.ConfirmSubscription(ctx, &awssns.ConfirmSubscriptionInput{
		TopicArn: topic.TopicArn,
		Token:    aws.String(""),
	})
	require.NoError(t, err)

	attrs, err := client.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: topic.TopicArn})
	require.NoError(t, err)
	assert.Equal(t, "1", attrs.Attributes["SubscriptionsConfirmed"])
	assert.Equal(t, "0", attrs.Attributes["SubscriptionsPending"])
}
