package kinesis_test

import (
	"context"
	"testing"

	kinesisprovider "jaiscloud/internal/aws/provider/kinesis"
	kinesisstore "jaiscloud/internal/aws/store/kinesis"
	"jaiscloud/internal/model"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func kinesisNR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "kinesis",
		Region:    "us-east-1",
		AccountID: "000000000000",
		Params:    params,
		ResourceID: func(_, name string) string {
			return "arn:aws:kinesis:us-east-1:000000000000:stream/" + name
		},
	}
}

func TestDescribeLimitsCountsOpenShardsAndOnDemandStreams(t *testing.T) {
	store := kinesisstore.NewMemoryKinesisStore()
	p := kinesisprovider.New(store)
	routes := p.Routes()
	ctx := context.Background()

	limits := func() map[string]any {
		resp, err := routes["Kinesis.DescribeLimits"](ctx, kinesisNR(nil))
		require.NoError(t, err)
		return resp.Data
	}

	data := limits()
	assert.Equal(t, 500, data["ShardLimit"])
	assert.Equal(t, 50, data["OnDemandStreamCountLimit"])
	assert.Equal(t, 0, data["OpenShardCount"])
	assert.Equal(t, 0, data["OnDemandStreamCount"])

	_, err := routes["Kinesis.CreateStream"](ctx, kinesisNR(map[string]any{
		"StreamName": "provisioned",
		"ShardCount": 3,
	}))
	require.NoError(t, err)
	_, err = routes["Kinesis.CreateStream"](ctx, kinesisNR(map[string]any{
		"StreamName":        "on-demand",
		"StreamModeDetails": map[string]any{"StreamMode": "ON_DEMAND"},
		"ShardCount":        1,
	}))
	require.NoError(t, err)

	data = limits()
	assert.Equal(t, 4, data["OpenShardCount"])
	assert.Equal(t, 1, data["OnDemandStreamCount"])
}
