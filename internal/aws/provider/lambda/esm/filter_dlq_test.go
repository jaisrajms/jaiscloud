package esm

import (
	"context"
	"errors"
	"log/slog"
	"testing"
)

type captureESMSender struct {
	src SQSSourceContext
	ch  chan struct{}
}

func (c *captureESMSender) InternalSend(_ context.Context, _, _ string, _ map[string]SQSMessageAttribute, src SQSSourceContext) error {
	c.src = src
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
