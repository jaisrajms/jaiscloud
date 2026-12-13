//go:build aws_live

package aws_live_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	awssns "github.com/aws/aws-sdk-go-v2/service/sns"
	snstypes "github.com/aws/aws-sdk-go-v2/service/sns/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// liveSNS returns a real-AWS SNS client. The suite is opt-in because it creates
// (and deletes) real topics:
//
//	AWS_PROFILE=... AWS_REGION=us-east-1 JAISCLOUD_AWS_LIVE=1 \
//	  go test -tags aws_live ./tests/aws_live/ -run TestSNSLive -v
func liveSNS(t *testing.T) *awssns.Client {
	t.Helper()
	if os.Getenv("JAISCLOUD_AWS_LIVE") != "1" {
		t.Skip("set JAISCLOUD_AWS_LIVE=1 to run against real AWS")
	}
	cfg, err := config.LoadDefaultConfig(context.Background())
	require.NoError(t, err)
	return awssns.NewFromConfig(cfg)
}

func liveTopicName(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
}

func deleteOnCleanup(t *testing.T, client *awssns.Client, arn *string) {
	t.Helper()
	t.Cleanup(func() {
		_, _ = client.DeleteTopic(context.Background(), &awssns.DeleteTopicInput{TopicArn: arn})
	})
}

// The emulator stores an empty DisplayName when the caller supplies none; this
// pins the wire behavior and the default Policy/Owner that every topic has.
func TestSNSLive_DefaultAttributes(t *testing.T) {
	client := liveSNS(t)
	ctx := context.Background()
	name := liveTopicName("jaiscloud-live-defaults")

	topic, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{Name: aws.String(name)})
	require.NoError(t, err)
	deleteOnCleanup(t, client, topic.TopicArn)

	attrs, err := client.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: topic.TopicArn})
	require.NoError(t, err)

	display, ok := attrs.Attributes["DisplayName"]
	require.True(t, ok, "real AWS returns DisplayName")
	assert.Equal(t, "", display)
	assert.NotEmpty(t, attrs.Attributes["Policy"], "real AWS returns a default topic policy")
	assert.NotEmpty(t, attrs.Attributes["Owner"], "real AWS returns the topic owner")
}

// Idempotency and the exact conflict error the emulator encodes.
func TestSNSLive_CreateTopicIdempotency(t *testing.T) {
	client := liveSNS(t)
	ctx := context.Background()
	name := liveTopicName("jaiscloud-live-idempotent")

	topic, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{Name: aws.String(name)})
	require.NoError(t, err)
	deleteOnCleanup(t, client, topic.TopicArn)

	again, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{Name: aws.String(name)})
	require.NoError(t, err)
	assert.Equal(t, aws.ToString(topic.TopicArn), aws.ToString(again.TopicArn))

	_, err = client.CreateTopic(ctx, &awssns.CreateTopicInput{
		Name:       aws.String(name),
		Attributes: map[string]string{"DisplayName": "different"},
	})
	require.Error(t, err)
	var invalid *snstypes.InvalidParameterException
	require.ErrorAs(t, err, &invalid)
	assert.Contains(t, aws.ToString(invalid.Message), "already exists with different attributes")
}

// The emulator treats documented AWS defaults as non-conflicting on re-create.
func TestSNSLive_AWSDefaultValuesAreNotAConflict(t *testing.T) {
	client := liveSNS(t)
	ctx := context.Background()
	name := liveTopicName("jaiscloud-live-defaults-value")

	topic, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{Name: aws.String(name)})
	require.NoError(t, err)
	deleteOnCleanup(t, client, topic.TopicArn)

	_, err = client.CreateTopic(ctx, &awssns.CreateTopicInput{
		Name: aws.String(name),
		Attributes: map[string]string{
			"TracingConfig":      "PassThrough",
			"SignatureVersion":   "1",
			"MaximumMessageSize": "262144",
		},
	})
	require.NoError(t, err)
}

// The emulator rejects a re-create with different tags using this message.
func TestSNSLive_ConflictingTags(t *testing.T) {
	client := liveSNS(t)
	ctx := context.Background()
	name := liveTopicName("jaiscloud-live-tags")

	topic, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{
		Name: aws.String(name),
		Tags: []snstypes.Tag{{Key: aws.String("env"), Value: aws.String("prod")}},
	})
	require.NoError(t, err)
	deleteOnCleanup(t, client, topic.TopicArn)

	_, err = client.CreateTopic(ctx, &awssns.CreateTopicInput{
		Name: aws.String(name),
		Tags: []snstypes.Tag{{Key: aws.String("env"), Value: aws.String("dev")}},
	})
	require.Error(t, err)
	var invalid *snstypes.InvalidParameterException
	require.ErrorAs(t, err, &invalid)
	assert.Contains(t, aws.ToString(invalid.Message), "already exists with different tags")
}

// Explicit DisplayName values round-trip and can be cleared.
func TestSNSLive_DisplayNameRoundTrip(t *testing.T) {
	client := liveSNS(t)
	ctx := context.Background()
	name := liveTopicName("jaiscloud-live-display")

	topic, err := client.CreateTopic(ctx, &awssns.CreateTopicInput{
		Name:       aws.String(name),
		Attributes: map[string]string{"DisplayName": "hello"},
	})
	require.NoError(t, err)
	deleteOnCleanup(t, client, topic.TopicArn)

	attrs, err := client.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: topic.TopicArn})
	require.NoError(t, err)
	assert.Equal(t, "hello", attrs.Attributes["DisplayName"])

	_, err = client.SetTopicAttributes(ctx, &awssns.SetTopicAttributesInput{
		TopicArn:       topic.TopicArn,
		AttributeName:  aws.String("DisplayName"),
		AttributeValue: aws.String(""),
	})
	require.NoError(t, err)

	attrs, err = client.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: topic.TopicArn})
	require.NoError(t, err)
	assert.Equal(t, "", attrs.Attributes["DisplayName"])
}
