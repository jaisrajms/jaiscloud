package kinesis_test

import (
	"context"
	"testing"

	kinesisprovider "jaiscloud/internal/aws/provider/kinesis"
	kinesisstore "jaiscloud/internal/aws/store/kinesis"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestKinesisStatePersistsThroughResourceStore(t *testing.T) {
	ctx := context.Background()
	rs := store.NewMemoryResourceStore()
	first := kinesisprovider.New(kinesisstore.NewMemoryKinesisStore()).WithResourceStore(rs)
	routes := first.Routes()

	_, err := routes["Kinesis.CreateStream"](ctx, kinesisNR(map[string]any{
		"StreamName": "persist-stream",
		"ShardCount": float64(1),
	}))
	require.NoError(t, err)
	_, err = routes["Kinesis.AddTagsToStream"](ctx, kinesisNR(map[string]any{
		"StreamName": "persist-stream",
		"Tags":       map[string]any{"env": "prod"},
	}))
	require.NoError(t, err)
	_, err = routes["Kinesis.IncreaseStreamRetentionPeriod"](ctx, kinesisNR(map[string]any{
		"StreamName":           "persist-stream",
		"RetentionPeriodHours": float64(48),
	}))
	require.NoError(t, err)
	_, err = routes["Kinesis.EnableEnhancedMonitoring"](ctx, kinesisNR(map[string]any{
		"StreamName":        "persist-stream",
		"ShardLevelMetrics": []any{"IncomingBytes", "IncomingRecords"},
	}))
	require.NoError(t, err)
	_, err = routes["Kinesis.PutRecord"](ctx, kinesisNR(map[string]any{
		"StreamName":   "persist-stream",
		"PartitionKey": "pk",
		"Data":         "aGVsbG8=",
	}))
	require.NoError(t, err)
	shard := kinesisNR(map[string]any{"StreamName": "persist-stream"})
	desc, err := routes["Kinesis.DescribeStream"](ctx, shard)
	require.NoError(t, err)
	shardID := desc.Data["StreamDescription"].(map[string]any)["Shards"].([]map[string]any)[0]["ShardId"].(string)
	iter, err := routes["Kinesis.GetShardIterator"](ctx, kinesisNR(map[string]any{
		"StreamName":        "persist-stream",
		"ShardId":           shardID,
		"ShardIteratorType": "TRIM_HORIZON",
	}))
	require.NoError(t, err)
	iterator := iter.Data["ShardIterator"].(string)

	// A fresh store + provider over the same ResourceStore simulates a restart.
	second := kinesisprovider.New(kinesisstore.NewMemoryKinesisStore()).WithResourceStore(rs)
	routes2 := second.Routes()
	summary, err := routes2["Kinesis.DescribeStreamSummary"](ctx, kinesisNR(map[string]any{"StreamName": "persist-stream"}))
	require.NoError(t, err)
	s := summary.Data["StreamDescriptionSummary"].(map[string]any)
	assert.Equal(t, 48, s["RetentionPeriodHours"])
	assert.Equal(t, 1, s["OpenShardCount"])
	monitoring := s["EnhancedMonitoring"].([]map[string]any)
	require.Len(t, monitoring, 1)
	assert.ElementsMatch(t, []string{"IncomingBytes", "IncomingRecords"}, monitoring[0]["ShardLevelMetrics"])

	tags, err := routes2["Kinesis.ListTagsForStream"](ctx, kinesisNR(map[string]any{"StreamName": "persist-stream"}))
	require.NoError(t, err)
	list := tags.Data["Tags"].([]map[string]any)
	require.Len(t, list, 1)
	assert.Equal(t, "env", list[0]["Key"])
	assert.Equal(t, "prod", list[0]["Value"])

	records, err := routes2["Kinesis.GetRecords"](ctx, kinesisNR(map[string]any{
		"ShardIterator": iterator,
		"Limit":         float64(10),
	}))
	require.NoError(t, err)
	require.Len(t, records.Data["Records"].([]map[string]any), 1)
}

func TestKinesisResetClearsPersistedState(t *testing.T) {
	ctx := context.Background()
	rs := store.NewMemoryResourceStore()
	p := kinesisprovider.New(kinesisstore.NewMemoryKinesisStore()).WithResourceStore(rs)
	_, err := p.Routes()["Kinesis.CreateStream"](ctx, kinesisNR(map[string]any{
		"StreamName": "persist-reset",
		"ShardCount": float64(1),
	}))
	require.NoError(t, err)
	p.Reset(ctx)

	restarted := kinesisprovider.New(kinesisstore.NewMemoryKinesisStore()).WithResourceStore(rs)
	list, err := restarted.Routes()["Kinesis.ListStreams"](ctx, kinesisNR(nil))
	require.NoError(t, err)
	assert.Empty(t, list.Data["StreamNames"].([]string))
}
