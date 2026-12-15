package object

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"jaiscloud/internal/aws/provider/queue"
	s3impl "jaiscloud/internal/aws/store/s3"
	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/model"

	"github.com/stretchr/testify/require"
)

type captureS3SQSSend struct {
	src  queue.SourceContext
	body string
	ch   chan struct{}
}

func (c *captureS3SQSSend) InternalSend(_ context.Context, _ string, body string, _ map[string]queue.MessageAttribute, src queue.SourceContext) error {
	c.src = src
	c.body = body
	select {
	case c.ch <- struct{}{}:
	default:
	}
	return nil
}

func TestPutObjectNotificationCarriesCallerRegionAndAccount(t *testing.T) {
	ctx := context.Background()
	meta := s3impl.NewMemoryS3ObjectMetaStore()
	require.NoError(t, meta.CreateBucket(ctx, "uploads", nil))
	blob := blobfs.NewMemoryBlobStore()
	p := New(meta, blob)
	capture := &captureS3SQSSend{ch: make(chan struct{}, 1)}
	p.SetFanout(S3FanoutConfig{SQS: capture})
	_, err := p.PutBucketNotificationConfiguration(ctx, &model.NormalizedRequest{
		Params: map[string]any{
			"_bucket": "uploads",
			"_notification_config": map[string]any{
				"QueueConfigurations": []any{map[string]any{
					"Id":       "q1",
					"QueueArn": "arn:aws:sqs:eu-west-1:111122223333:events",
					"Events":   []string{"s3:ObjectCreated:*"},
				}},
			},
		},
	})
	require.NoError(t, err)

	nr := &model.NormalizedRequest{
		Service:   "s3",
		Region:    "eu-west-1",
		AccountID: "111122223333",
		Params: map[string]any{
			"_bucket": "uploads",
			"_key":    "dir/file.txt",
			"_body":   []byte("hello"),
		},
	}
	_, err = p.PutObject(ctx, nr)
	require.NoError(t, err)

	select {
	case <-capture.ch:
	case <-time.After(2 * time.Second): //nolint:clock test deadline is real elapsed time
		t.Fatal("timed out waiting for S3 notification delivery")
	}
	if capture.src.SourceArn != "arn:aws:s3:::uploads" ||
		capture.src.SourceAccount != "111122223333" ||
		capture.src.ServicePrincipal != "s3.amazonaws.com" {
		t.Fatalf("source context = %+v", capture.src)
	}
	var payload struct {
		Records []struct {
			AWSRegion string `json:"awsRegion"`
			S3        struct {
				Bucket struct {
					OwnerIdentity struct {
						PrincipalID string `json:"principalId"`
					} `json:"ownerIdentity"`
				} `json:"bucket"`
			} `json:"s3"`
		} `json:"Records"`
	}
	require.NoError(t, json.Unmarshal([]byte(capture.body), &payload))
	require.Len(t, payload.Records, 1)
	if payload.Records[0].AWSRegion != "eu-west-1" ||
		payload.Records[0].S3.Bucket.OwnerIdentity.PrincipalID != "111122223333" {
		t.Fatalf("payload = %s", capture.body)
	}
}
