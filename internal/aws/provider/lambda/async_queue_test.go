package lambda

import (
	"context"
	"errors"
	"testing"
)

func TestAsyncQueueDLQPropagatesFunctionARNAsSource(t *testing.T) {
	var gotDest, gotSource string
	q := NewAsyncQueue(nil, func(_ context.Context, arn, _ string, sourceARN string) error {
		gotDest = arn
		gotSource = sourceARN
		return nil
	})
	job := asyncInvokeJob{
		funcARN:     "arn:aws:lambda:us-east-1:111122223333:function:worker",
		dlqARN:      "arn:aws:sqs:us-east-1:111122223333:dlq",
		payload:     []byte(`{"x":1}`),
		maxAttempts: 2,
	}
	q.sendDLQ(context.Background(), job, errors.New("invoke failed"))
	if gotDest != job.dlqARN {
		t.Fatalf("destination = %q, want %q", gotDest, job.dlqARN)
	}
	if gotSource != job.funcARN {
		t.Fatalf("source ARN = %q, want function ARN %q", gotSource, job.funcARN)
	}
}
