package object

import (
	"context"
	"testing"
	"time"

	"jaiscloud/internal/aws/servicecall"
	s3impl "jaiscloud/internal/aws/store/s3"
	"jaiscloud/internal/blobfs"
)

type captureS3Lambda struct {
	src servicecall.Source
	ch  chan struct{}
}

func (c *captureS3Lambda) InternalInvokeRaw(ctx context.Context, _ string, _ []byte) error {
	src, _ := servicecall.FromContext(ctx)
	c.src = src
	select {
	case c.ch <- struct{}{}:
	default:
	}
	return nil
}

type captureS3EventBridge struct {
	src servicecall.Source
	ch  chan struct{}
}

func (c *captureS3EventBridge) InternalPutEvents(ctx context.Context, _ []map[string]any) error {
	src, _ := servicecall.FromContext(ctx)
	c.src = src
	select {
	case c.ch <- struct{}{}:
	default:
	}
	return nil
}

func TestS3NotificationFanoutCarriesServiceSourceContext(t *testing.T) {
	ctx := context.Background()
	meta := s3impl.NewMemoryS3ObjectMetaStore()
	p := New(meta, blobfs.NewMemoryBlobStore())
	lambda := &captureS3Lambda{ch: make(chan struct{}, 1)}
	eb := &captureS3EventBridge{ch: make(chan struct{}, 1)}
	p.SetFanout(S3FanoutConfig{Lambda: lambda, EventBridge: eb})
	putNotifConfig(t, p, "uploads", map[string]any{
		"LambdaConfigurations": []any{map[string]any{
			"Id": "l1", "LambdaFunctionArn": "arn:aws:lambda:us-east-1:111122223333:function:worker",
			"Events": []string{"s3:ObjectCreated:*"},
		}},
		"EventBridgeConfiguration": map[string]any{},
	})
	p.dispatchS3Notification(ctx, "uploads", "k", "s3:ObjectCreated:Put", "e", 1, "us-east-1", "111122223333")
	wantARN := "arn:aws:s3:::uploads"
	for name, ch := range map[string]chan struct{}{"lambda": lambda.ch, "eventbridge": eb.ch} {
		select {
		case <-ch:
		case <-time.After(2 * time.Second): //nolint:clock test deadline is real elapsed time
			t.Fatalf("%s notification not delivered", name)
		}
	}
	if lambda.src.SourceArn != wantARN || lambda.src.SourceAccount != "111122223333" || lambda.src.ServicePrincipal != "s3.amazonaws.com" {
		t.Fatalf("lambda source = %+v", lambda.src)
	}
	if eb.src.SourceArn != wantARN || eb.src.SourceAccount != "111122223333" || eb.src.ServicePrincipal != "s3.amazonaws.com" {
		t.Fatalf("eventbridge source = %+v", eb.src)
	}
}
