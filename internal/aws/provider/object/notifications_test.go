package object

import (
	"bytes"
	"context"
	"testing"

	s3impl "jaiscloud/internal/aws/store/s3"
	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/model"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func notificationConfigFixture() map[string]any {
	filter := func(prefix, suffix string) map[string]any {
		rules := []any{}
		if prefix != "" {
			rules = append(rules, map[string]any{"Name": "prefix", "Value": prefix})
		}
		if suffix != "" {
			rules = append(rules, map[string]any{"Name": "suffix", "Value": suffix})
		}
		return map[string]any{"S3Key": map[string]any{"FilterRules": rules}}
	}
	return map[string]any{
		"QueueConfigurations": []any{map[string]any{
			"Id": "q1", "QueueArn": "arn:aws:sqs:us-east-1:000000000000:queue",
			"Events": []string{"s3:ObjectCreated:Put"},
			"Filter": filter("dev-", ".json"),
		}},
		"TopicConfigurations": []any{map[string]any{
			"Id": "t1", "TopicArn": "arn:aws:sns:us-east-1:000000000000:topic",
			"Events": []string{"s3:ObjectRemoved:*"},
		}},
		"LambdaConfigurations": []any{map[string]any{
			"Id": "l1", "LambdaFunctionArn": "arn:aws:lambda:us-east-1:000000000000:function:fn",
			"Events": []string{"s3:ObjectCreated:*"},
			"Filter": filter("", ".txt"),
		}},
		"EventBridgeConfiguration": map[string]any{},
	}
}

func TestBucketNotificationConfigurationRoundTripAndPersistence(t *testing.T) {
	ctx := context.Background()
	meta := s3impl.NewMemoryS3ObjectMetaStore()
	require.NoError(t, meta.CreateBucket(ctx, "bucket", nil))
	p := New(meta, blobfs.NewMemoryBlobStore())

	put := func(provider *ObjectProvider, cfg map[string]any) {
		t.Helper()
		_, err := provider.PutBucketNotificationConfiguration(ctx, &model.NormalizedRequest{
			Params: map[string]any{"_bucket": "bucket", "_notification_config": cfg},
		})
		require.NoError(t, err)
	}
	get := func(provider *ObjectProvider) map[string]any {
		t.Helper()
		resp, err := provider.GetBucketNotificationConfiguration(ctx, &model.NormalizedRequest{
			Params: map[string]any{"_bucket": "bucket"},
		})
		require.NoError(t, err)
		return resp.Data
	}

	put(p, notificationConfigFixture())
	data := get(p)

	queues, ok := data["QueueConfigurations"].([]map[string]any)
	require.True(t, ok)
	require.Len(t, queues, 1)
	assert.Equal(t, "q1", queues[0]["Id"])
	assert.Equal(t, "arn:aws:sqs:us-east-1:000000000000:queue", queues[0]["QueueArn"])
	assert.Equal(t, []string{"s3:ObjectCreated:Put"}, queues[0]["Events"])

	filter, ok := queues[0]["Filter"].(map[string]any)
	require.True(t, ok)
	s3key, ok := filter["S3Key"].(map[string]any)
	require.True(t, ok)
	rules, ok := s3key["FilterRules"].([]map[string]any)
	require.True(t, ok)
	require.Len(t, rules, 2)
	assert.Equal(t, "prefix", rules[0]["Name"])
	assert.Equal(t, "dev-", rules[0]["Value"])
	assert.Equal(t, "suffix", rules[1]["Name"])
	assert.Equal(t, ".json", rules[1]["Value"])

	topics, ok := data["TopicConfigurations"].([]map[string]any)
	require.True(t, ok)
	require.Len(t, topics, 1)
	assert.Equal(t, "t1", topics[0]["Id"])

	lambdas, ok := data["LambdaConfigurations"].([]map[string]any)
	require.True(t, ok)
	require.Len(t, lambdas, 1)
	assert.Equal(t, "l1", lambdas[0]["Id"])
	_, hasEventBridge := data["EventBridgeConfiguration"]
	assert.True(t, hasEventBridge)

	// The configuration lives in bucket metadata, which is what the memory
	// snapshot and PostgreSQL bucket row persist.
	var snap bytes.Buffer
	require.NoError(t, meta.Snapshot(ctx, &snap))
	restored := s3impl.NewMemoryS3ObjectMetaStore()
	require.NoError(t, restored.Restore(ctx, &snap))
	afterRestart := New(restored, blobfs.NewMemoryBlobStore())
	restoredData := get(afterRestart)
	require.Len(t, restoredData["QueueConfigurations"].([]map[string]any), 1)
	require.Len(t, restoredData["TopicConfigurations"].([]map[string]any), 1)
	require.Len(t, restoredData["LambdaConfigurations"].([]map[string]any), 1)
	_, hasEventBridge = restoredData["EventBridgeConfiguration"]
	assert.True(t, hasEventBridge)

	// An empty put replaces the whole configuration with none.
	put(p, map[string]any{})
	data = get(p)
	assert.Empty(t, data["QueueConfigurations"])
	assert.Empty(t, data["TopicConfigurations"])
	assert.Empty(t, data["LambdaConfigurations"])
	_, hasEventBridge = data["EventBridgeConfiguration"]
	assert.False(t, hasEventBridge)
}

func TestBucketNotificationConfigurationMissingBucket(t *testing.T) {
	p := New(newStubMeta(), newStubBlob())

	_, err := p.PutBucketNotificationConfiguration(context.Background(), &model.NormalizedRequest{
		Params: map[string]any{"_bucket": "missing", "_notification_config": notificationConfigFixture()},
	})
	require.Error(t, err)
	var perr *model.ProviderError
	require.ErrorAs(t, err, &perr)
	assert.Equal(t, "NoSuchBucket", perr.Code)
	assert.Equal(t, 404, perr.HTTPStatus)

	_, err = p.GetBucketNotificationConfiguration(context.Background(), &model.NormalizedRequest{
		Params: map[string]any{"_bucket": "missing"},
	})
	require.Error(t, err)
	require.ErrorAs(t, err, &perr)
	assert.Equal(t, "NoSuchBucket", perr.Code)
}
