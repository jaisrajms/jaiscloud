package cloudwatch

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/servicecall"
)

type captureCWSNSPublisher struct {
	src servicecall.Source
	ch  chan struct{}
}

func (c *captureCWSNSPublisher) InternalPublishRaw(ctx context.Context, _, _ string) error {
	src, _ := servicecall.FromContext(ctx)
	c.src = src
	select {
	case c.ch <- struct{}{}:
	default:
	}
	return nil
}

func TestDispatchActionPropagatesCloudWatchSourceContext(t *testing.T) {
	pub := &captureCWSNSPublisher{ch: make(chan struct{}, 1)}
	p := &Provider{}
	p.SetSNSPublisher(pub)
	alarmARN := "arn:aws:cloudwatch:us-east-1:111122223333:alarm:high-cpu"
	topicARN := "arn:aws:sns:us-east-1:111122223333:alerts"
	p.dispatchAction(context.Background(), topicARN, []byte(`{"AlarmName":"high-cpu"}`), alarmARN)
	select {
	case <-pub.ch:
	default:
		t.Fatal("SNS publisher was not called")
	}
	if pub.src.SourceArn != alarmARN || pub.src.SourceAccount != "111122223333" || pub.src.ServicePrincipal != "cloudwatch.amazonaws.com" {
		t.Fatalf("source context = %+v", pub.src)
	}
}
