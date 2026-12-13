package kinesis_test

import (
	"context"
	"testing"

	kinesisprovider "jaiscloud/internal/aws/provider/kinesis"
	kinesisstore "jaiscloud/internal/aws/store/kinesis"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStreamEncryptionRoundTrip(t *testing.T) {
	store := kinesisstore.NewMemoryKinesisStore()
	p := kinesisprovider.New(store)
	routes := p.Routes()
	ctx := context.Background()
	nr := kinesisNR(nil)

	_, err := routes["Kinesis.CreateStream"](ctx, kinesisNR(map[string]any{"StreamName": "enc", "ShardCount": float64(1)}))
	require.NoError(t, err)

	_, err = routes["Kinesis.StartStreamEncryption"](ctx, kinesisNR(map[string]any{
		"StreamName":     "enc",
		"EncryptionType": "KMS",
		"KeyId":          "arn:aws:kms:us-east-1:000000000000:key/1234abcd-12ab-34cd-56ef-1234567890ab",
	}))
	require.NoError(t, err)

	desc, err := routes["Kinesis.DescribeStream"](ctx, kinesisNR(map[string]any{"StreamName": "enc"}))
	require.NoError(t, err)
	stream := desc.Data["StreamDescription"].(map[string]any)
	assert.Equal(t, "KMS", stream["EncryptionType"])
	assert.Equal(t, "arn:aws:kms:us-east-1:000000000000:key/1234abcd-12ab-34cd-56ef-1234567890ab", stream["KeyId"])

	summary, err := routes["Kinesis.DescribeStreamSummary"](ctx, kinesisNR(map[string]any{"StreamName": "enc"}))
	require.NoError(t, err)
	assert.Equal(t, "KMS", summary.Data["StreamDescriptionSummary"].(map[string]any)["EncryptionType"])

	// ARN addressing and alias syntax are accepted.
	_, err = routes["Kinesis.StartStreamEncryption"](ctx, kinesisNR(map[string]any{
		"StreamARN":      nr.ResourceID("kinesis-stream", "enc"),
		"EncryptionType": "KMS",
		"KeyId":          "alias/aws/kinesis",
	}))
	require.NoError(t, err)
	desc, err = routes["Kinesis.DescribeStream"](ctx, kinesisNR(map[string]any{"StreamName": "enc"}))
	require.NoError(t, err)
	assert.Equal(t, "alias/aws/kinesis", desc.Data["StreamDescription"].(map[string]any)["KeyId"])

	_, err = routes["Kinesis.StopStreamEncryption"](ctx, kinesisNR(map[string]any{
		"StreamName":     "enc",
		"EncryptionType": "KMS",
		"KeyId":          "alias/aws/kinesis",
	}))
	require.NoError(t, err)
	desc, err = routes["Kinesis.DescribeStream"](ctx, kinesisNR(map[string]any{"StreamName": "enc"}))
	require.NoError(t, err)
	stream = desc.Data["StreamDescription"].(map[string]any)
	assert.Equal(t, "NONE", stream["EncryptionType"])
	_, hasKey := stream["KeyId"]
	assert.False(t, hasKey)

	// Invalid inputs.
	_, err = routes["Kinesis.StartStreamEncryption"](ctx, kinesisNR(map[string]any{
		"StreamName":     "enc",
		"EncryptionType": "NONE",
		"KeyId":          "alias/aws/kinesis",
	}))
	require.Error(t, err)

	_, err = routes["Kinesis.StartStreamEncryption"](ctx, kinesisNR(map[string]any{
		"StreamName":     "enc",
		"EncryptionType": "KMS",
		"KeyId":          "not-a-key",
	}))
	require.Error(t, err)

	_, err = routes["Kinesis.StartStreamEncryption"](ctx, kinesisNR(map[string]any{
		"StreamName":     "missing",
		"EncryptionType": "KMS",
		"KeyId":          "alias/aws/kinesis",
	}))

	require.Error(t, err)
}

func TestCreateStreamInlineTags(t *testing.T) {
	store := kinesisstore.NewMemoryKinesisStore()
	p := kinesisprovider.New(store)
	routes := p.Routes()
	ctx := context.Background()

	_, err := routes["Kinesis.CreateStream"](ctx, kinesisNR(map[string]any{
		"StreamName": "tagged",
		"ShardCount": float64(1),
		"Tags":       map[string]any{"env": "prod"},
	}))
	require.NoError(t, err)

	tags, err := routes["Kinesis.ListTagsForStream"](ctx, kinesisNR(map[string]any{"StreamName": "tagged"}))
	require.NoError(t, err)
	list := tags.Data["Tags"].([]map[string]any)
	require.Len(t, list, 1)
	assert.Equal(t, "env", list[0]["Key"])
	assert.Equal(t, "prod", list[0]["Value"])
}
