package esm

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"jaiscloud/internal/aws/servicecall"
)

type captureESMSender struct {
	src  SQSSourceContext
	body string
	ch   chan struct{}
}

func (c *captureESMSender) InternalSend(_ context.Context, _, body string, _ map[string]SQSMessageAttribute, src SQSSourceContext) error {
	c.src = src
	c.body = body
	select {
	case c.ch <- struct{}{}:
	default:
	}
	return nil
}

func TestESMFailureDestinationUsesMappingARNAsSource(t *testing.T) {
	sender := &captureESMSender{ch: make(chan struct{}, 1)}
	p := &Provider{sqsSender: sender, logger: slog.Default()}
	mapping := EventSourceMapping{
		UUID:           "11111111-1111-1111-1111-111111111111",
		Region:         "us-east-1",
		AccountID:      "111122223333",
		FunctionArn:    "arn:aws:lambda:us-east-1:111122223333:function:worker",
		EventSourceArn: "arn:aws:sqs:us-east-1:111122223333:source",
		DestinationConfig: DestinationConfig{OnFailure: DestinationDetail{
			Destination: "arn:aws:sqs:us-east-1:111122223333:dlq",
		}},
	}
	p.sendToFailureDestination(context.Background(), mapping,
		[]InternalMessage{{MessageID: "m1", ReceiptHandle: "rh1", Body: "body"}}, errors.New("invoke failed"))
	select {
	case <-sender.ch:
	default:
		t.Fatal("DLQ sender was not called")
	}
	wantARN := "arn:aws:lambda:us-east-1:111122223333:event-source-mapping:11111111-1111-1111-1111-111111111111"
	if sender.src.SourceArn != wantARN || sender.src.SourceAccount != "111122223333" || sender.src.ServicePrincipal != "lambda.amazonaws.com" {
		t.Fatalf("source context = %+v, want SourceArn=%s", sender.src, wantARN)
	}
}

type captureESMSNSPublisher struct {
	src servicecall.Source
	ch  chan struct{}
}

func (c *captureESMSNSPublisher) InternalPublishRaw(ctx context.Context, _ string, _ string) error {
	src, _ := servicecall.FromContext(ctx)
	c.src = src
	select {
	case c.ch <- struct{}{}:
	default:
	}
	return nil
}

func TestESMFailureDestinationSNSPropagatesMappingSource(t *testing.T) {
	pub := &captureESMSNSPublisher{ch: make(chan struct{}, 1)}
	p := &Provider{snsPublisher: pub, logger: slog.Default()}
	mapping := EventSourceMapping{
		UUID:           "11111111-1111-1111-1111-111111111111",
		Region:         "us-east-1",
		AccountID:      "111122223333",
		FunctionArn:    "arn:aws:lambda:us-east-1:111122223333:function:worker",
		EventSourceArn: "arn:aws:sqs:us-east-1:111122223333:source",
		DestinationConfig: DestinationConfig{OnFailure: DestinationDetail{
			Destination: "arn:aws:sns:us-east-1:111122223333:failures",
		}},
	}
	p.sendToFailureDestination(context.Background(), mapping,
		[]InternalMessage{{MessageID: "m1", ReceiptHandle: "rh1", Body: "body"}}, errors.New("invoke failed"))
	select {
	case <-pub.ch:
	default:
		t.Fatal("SNS failure destination was not called")
	}
	wantARN := "arn:aws:lambda:us-east-1:111122223333:event-source-mapping:11111111-1111-1111-1111-111111111111"
	if pub.src.SourceArn != wantARN || pub.src.SourceAccount != "111122223333" || pub.src.ServicePrincipal != "lambda.amazonaws.com" {
		t.Fatalf("source context = %+v, want SourceArn=%s", pub.src, wantARN)
	}
}

func TestESMSuccessDestinationUsesSuccessConditionAndResponsePayload(t *testing.T) {
	sender := &captureESMSender{ch: make(chan struct{}, 1)}
	p := &Provider{sqsSender: sender, logger: slog.Default()}
	mapping := EventSourceMapping{
		UUID: "11111111-1111-1111-1111-111111111111", Region: "us-east-1", AccountID: "111122223333",
		FunctionArn:    "arn:aws:lambda:us-east-1:111122223333:function:worker",
		EventSourceArn: "arn:aws:sqs:us-east-1:111122223333:source",
		DestinationConfig: DestinationConfig{
			OnSuccess: DestinationDetail{Destination: "arn:aws:sqs:us-east-1:111122223333:ok"},
			OnFailure: DestinationDetail{Destination: "arn:aws:sqs:us-east-1:111122223333:fail"},
		},
	}
	p.sendToSuccessDestination(context.Background(), mapping, []InternalMessage{{MessageID: "m1", Body: "body"}}, []byte(`{"ok":true}`))
	select {
	case <-sender.ch:
	default:
		t.Fatal("success destination not called")
	}
	if !strings.Contains(sender.body, `"condition":"Success"`) || strings.Contains(sender.body, "RetryAttemptsExhausted") {
		t.Fatalf("success body = %s", sender.body)
	}
	if !strings.Contains(sender.body, `"payload":"{\"ok\":true}"`) && !strings.Contains(sender.body, `"payload":"{"ok":true}"`) {
		t.Fatalf("success response payload missing: %s", sender.body)
	}
	sender.body = ""
	p.sendToFailureDestination(context.Background(), mapping, []InternalMessage{{MessageID: "m1", Body: "body"}}, errors.New("boom"))
	select {
	case <-sender.ch:
	default:
		t.Fatal("failure destination not called")
	}
	if !strings.Contains(sender.body, "RetryAttemptsExhausted") || strings.Contains(sender.body, `"condition":"Success"`) {
		t.Fatalf("failure body = %s", sender.body)
	}
}
