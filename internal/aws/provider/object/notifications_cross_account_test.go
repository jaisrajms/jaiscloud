package object

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/aws/provider/queue"
	"jaiscloud/internal/aws/servicecall"
	s3impl "jaiscloud/internal/aws/store/s3"
	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/model"
)

type captureCrossSQS struct {
	src  queue.SourceContext
	body string
	ch   chan struct{}
}

func (c *captureCrossSQS) InternalSend(ctx context.Context, _ string, body string, _ map[string]queue.MessageAttribute, src queue.SourceContext) error {
	c.src = src
	c.body = body
	select {
	case c.ch <- struct{}{}:
	default:
	}
	return nil
}

type captureCrossEB struct {
	src     servicecall.Source
	entries []map[string]any
	ch      chan struct{}
	err     error
}

func (c *captureCrossEB) InternalPutEvents(ctx context.Context, entries []map[string]any) error {
	c.src, _ = servicecall.FromContext(ctx)
	c.entries = append(c.entries, entries...)
	select {
	case c.ch <- struct{}{}:
	default:
	}
	return c.err
}

func TestS3NotificationsUseBucketOwnerAndRegionForCrossAccountWrites(t *testing.T) {
	ctx := context.Background()
	meta := s3impl.NewMemoryS3ObjectMetaStore()
	p := New(meta, blobfs.NewMemoryBlobStore())
	// Bucket owned by 111111111111 in eu-west-1.
	if _, err := p.CreateBucket(ctx, &model.NormalizedRequest{
		Service: "s3", AccountID: "111111111111", Region: "eu-west-1",
		Params: map[string]any{"_bucket": "owned"},
	}); err != nil {
		t.Fatal(err)
	}
	sqsCap := &captureCrossSQS{ch: make(chan struct{}, 1)}
	ebCap := &captureCrossEB{ch: make(chan struct{}, 1)}
	p.SetFanout(S3FanoutConfig{SQS: sqsCap, EventBridge: ebCap})
	if _, err := p.PutBucketNotificationConfiguration(ctx, &model.NormalizedRequest{
		Params: map[string]any{
			"_bucket": "owned",
			"_notification_config": map[string]any{
				"QueueConfigurations": []any{map[string]any{
					"Id": "q1", "QueueArn": "arn:aws:sqs:eu-west-1:111111111111:notify",
					"Events": []string{"s3:ObjectCreated:*"},
				}},
				"EventBridgeConfiguration": map[string]any{},
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	// Write as a different caller account/region.
	if _, err := p.PutObject(ctx, &model.NormalizedRequest{
		Service: "s3", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{"_bucket": "owned", "_key": "k", "_body": []byte("x")},
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-sqsCap.ch:
	case <-time.After(2 * time.Second): //nolint:clock test deadline is real elapsed time
		t.Fatal("SQS notification not delivered")
	}
	select {
	case <-ebCap.ch:
	case <-time.After(2 * time.Second): //nolint:clock test deadline is real elapsed time
		t.Fatal("EventBridge notification not delivered")
	}
	if sqsCap.src.SourceArn != "arn:aws:s3:::owned" || sqsCap.src.SourceAccount != "111111111111" || sqsCap.src.ServicePrincipal != "s3.amazonaws.com" {
		t.Fatalf("SQS source context = %+v", sqsCap.src)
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
	if err := json.Unmarshal([]byte(sqsCap.body), &payload); err != nil {
		t.Fatal(err)
	}
	if len(payload.Records) != 1 || payload.Records[0].AWSRegion != "eu-west-1" || payload.Records[0].S3.Bucket.OwnerIdentity.PrincipalID != "111111111111" {
		t.Fatalf("notification payload = %s", sqsCap.body)
	}
	if ebCap.src.SourceAccount != "111111111111" || ebCap.src.Region != "eu-west-1" || ebCap.src.ServicePrincipal != "s3.amazonaws.com" {
		t.Fatalf("EventBridge source context = %+v", ebCap.src)
	}
	if len(ebCap.entries) != 1 || ebCap.entries[0]["Account"] != "111111111111" || ebCap.entries[0]["Region"] != "eu-west-1" {
		t.Fatalf("EventBridge entry = %+v", ebCap.entries)
	}
}

func TestS3EventBridgeFanoutLogsDeliveryErrors(t *testing.T) {
	ctx := context.Background()
	meta := s3impl.NewMemoryS3ObjectMetaStore()
	p := New(meta, blobfs.NewMemoryBlobStore())
	if err := meta.CreateBucket(ctx, "errbucket", map[string]any{"AccountID": "111111111111", "Region": "us-east-1"}); err != nil {
		t.Fatal(err)
	}
	ebCap := &captureCrossEB{ch: make(chan struct{}, 1), err: errors.New("policy denied")}
	p.SetFanout(S3FanoutConfig{EventBridge: ebCap})
	putNotifConfig(t, p, "errbucket", map[string]any{"EventBridgeConfiguration": map[string]any{}})

	buf := &lockedLogBuffer{}
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(old) })
	p.dispatchS3Notification(ctx, "errbucket", "k", "s3:ObjectCreated:Put", "e", 1, "us-east-1", "000000000000")
	select {
	case <-ebCap.ch:
	case <-time.After(2 * time.Second): //nolint:clock test deadline is real elapsed time
		t.Fatal("EventBridge notification handler not called")
	}
	deadline := time.Now().Add(time.Second) //nolint:clock test deadline is real elapsed time
	for time.Now().Before(deadline) {       //nolint:clock
		if strings.Contains(buf.String(), "EventBridge notification delivery failed") {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("delivery error not logged: %s", buf.String())
}

type lockedLogBuffer struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *lockedLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
