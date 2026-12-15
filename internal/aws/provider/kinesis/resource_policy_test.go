package kinesis_test

import (
	"context"
	"errors"
	"testing"

	kinesisprovider "jaiscloud/internal/aws/provider/kinesis"
	kinesisstore "jaiscloud/internal/aws/store/kinesis"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestKinesisProvider_ResourcePolicyAndTagsLookup(t *testing.T) {
	store := kinesisstore.NewMemoryKinesisStore()
	p := kinesisprovider.New(store)
	routes := p.Routes()
	ctx := context.Background()
	_, err := routes["Kinesis.CreateStream"](ctx, kinesisNR(map[string]any{
		"StreamName": "events", "ShardCount": 1,
	}))
	require.NoError(t, err)
	arn := "arn:aws:kinesis:us-east-1:000000000000:stream/events"
	policy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"kinesis:PutRecord","Resource":"` + arn + `"}]}`
	_, err = routes["Kinesis.PutResourcePolicy"](ctx, kinesisNR(map[string]any{"ResourceARN": arn, "Policy": policy}))
	require.NoError(t, err)
	doc, err := p.ResourcePolicyDocument(ctx, arn)
	require.NoError(t, err)
	assert.Equal(t, policy, doc)

	_, err = routes["Kinesis.AddTagsToStream"](ctx, kinesisNR(map[string]any{
		"StreamName": "events", "Tags": map[string]any{"team": "data"},
	}))
	require.NoError(t, err)
	tags, err := p.ResourceTagsForARN(ctx, arn)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"team": "data"}, tags)
}

type failingGetStore struct {
	store.ResourceStore
	err error
}

func (s failingGetStore) Get(context.Context, string, string, string, string) (store.ResourceEntry, error) {
	return store.ResourceEntry{}, s.err
}

func TestKinesisProvider_ResourcePolicyAndIteratorSurviveRestart(t *testing.T) {
	ctx := context.Background()
	rs := store.NewMemoryResourceStore()
	first := kinesisprovider.New(kinesisstore.NewMemoryKinesisStore()).WithResourceStore(rs)
	routes := first.Routes()
	_, err := routes["Kinesis.CreateStream"](ctx, kinesisNR(map[string]any{
		"StreamName": "events", "ShardCount": 1,
	}))
	require.NoError(t, err)
	arn := "arn:aws:kinesis:us-east-1:000000000000:stream/events"
	policy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"kinesis:PutRecord","Resource":"` + arn + `"}]}`
	_, err = routes["Kinesis.PutResourcePolicy"](ctx, kinesisNR(map[string]any{"ResourceARN": arn, "Policy": policy}))
	require.NoError(t, err)
	_, err = routes["Kinesis.AddTagsToStream"](ctx, kinesisNR(map[string]any{
		"StreamName": "events", "Tags": map[string]any{"team": "data"},
	}))
	require.NoError(t, err)
	_, err = routes["Kinesis.PutRecord"](ctx, kinesisNR(map[string]any{
		"StreamName": "events", "PartitionKey": "pk", "Data": "aGVsbG8=",
	}))
	require.NoError(t, err)
	desc, err := routes["Kinesis.DescribeStream"](ctx, kinesisNR(map[string]any{"StreamName": "events"}))
	require.NoError(t, err)
	shardID := desc.Data["StreamDescription"].(map[string]any)["Shards"].([]map[string]any)[0]["ShardId"].(string)
	iterResp, err := routes["Kinesis.GetShardIterator"](ctx, kinesisNR(map[string]any{
		"StreamName": "events", "ShardId": shardID, "ShardIteratorType": "TRIM_HORIZON",
	}))
	require.NoError(t, err)
	iter := iterResp.Data["ShardIterator"].(string)

	// Fresh provider over the same ResourceStore; policy/tag/iterator lookups
	// happen before any wire DescribeStream call, so they must load the snapshot.
	second := kinesisprovider.New(kinesisstore.NewMemoryKinesisStore()).WithResourceStore(rs)
	doc, err := second.ResourcePolicyDocument(ctx, arn)
	require.NoError(t, err)
	assert.Equal(t, policy, doc)
	tags, err := second.ResourceTagsForARN(ctx, arn)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"team": "data"}, tags)
	streamARN, err := second.ResolveStreamARNForIterator(ctx, iter, "000000000000", "us-east-1")
	require.NoError(t, err)
	assert.Equal(t, arn, streamARN)
}

func TestKinesisProvider_ResourcePolicyLookupPropagatesStoreErrors(t *testing.T) {
	rs := failingGetStore{ResourceStore: store.NewMemoryResourceStore(), err: errors.New("store offline")}
	p := kinesisprovider.New(kinesisstore.NewMemoryKinesisStore()).WithResourceStore(rs)
	arn := "arn:aws:kinesis:us-east-1:000000000000:stream/events"
	if _, err := p.ResourcePolicyDocument(context.Background(), arn); err == nil {
		t.Fatal("ResourcePolicyDocument should propagate store errors")
	}
	if _, err := p.ResourceTagsForARN(context.Background(), arn); err == nil {
		t.Fatal("ResourceTagsForARN should propagate store errors")
	}
}
