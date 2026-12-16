package lambda

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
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

type asyncInvokerStub struct {
	payload []byte
	err     error
}

func (a *asyncInvokerStub) InvokeInternal(context.Context, string, []byte) ([]byte, error) {
	return a.payload, a.err
}

func TestAsyncQueueDistinguishesSuccessAndFailureDestinations(t *testing.T) {
	ctx := context.Background()
	var successBody, failureBody, successDest, failureDest string
	q := NewAsyncQueue(&asyncInvokerStub{payload: []byte(`{"ok":true}`)}, func(_ context.Context, arn, body, _ string) error {
		failureDest, failureBody = arn, body
		return nil
	})
	q.successSend = func(_ context.Context, arn, body, _ string) error {
		successDest, successBody = arn, body
		return nil
	}
	job := asyncInvokeJob{
		funcARN:     "arn:aws:lambda:us-east-1:111122223333:function:worker",
		dlqARN:      "arn:aws:sqs:us-east-1:111122223333:dlq",
		successARN:  "arn:aws:sns:us-east-1:111122223333:ok",
		payload:     []byte(`{"x":1}`),
		maxAttempts: 1,
	}
	q.processJob(ctx, job)
	if successDest != job.successARN || failureDest != "" {
		t.Fatalf("success routing dest=%q failureDest=%q", successDest, failureDest)
	}
	var okRec map[string]any
	if err := json.Unmarshal([]byte(successBody), &okRec); err != nil {
		t.Fatal(err)
	}
	reqCtx := okRec["requestContext"].(map[string]any)
	if reqCtx["condition"] != "Success" || okRec["responsePayload"] != `{"ok":true}` || okRec["requestPayload"] != `{"x":1}` {
		t.Fatalf("success record = %s", successBody)
	}
	if strings.Contains(successBody, "RetryAttemptsExhausted") || strings.Contains(successBody, "RetriesExhausted") {
		t.Fatalf("success record reused failure condition: %s", successBody)
	}

	q.invoker = &asyncInvokerStub{err: errors.New("boom")}
	q.processJob(ctx, job)
	if failureDest != job.dlqARN || !strings.Contains(failureBody, "RetriesExhausted") {
		t.Fatalf("failure delivery dest=%q body=%s", failureDest, failureBody)
	}
	if strings.Contains(failureBody, `"condition":"Success"`) {
		t.Fatalf("failure record reused success condition: %s", failureBody)
	}
}

type sizeAwareInvoker struct {
	err  error
	size int
}

func (a *sizeAwareInvoker) InvokeInternal(context.Context, string, []byte) ([]byte, error) {
	return nil, a.err
}

func (a *sizeAwareInvoker) functionRegistrySize(context.Context) int { return a.size }

func TestAsyncQueueLogsRegistrySizeOnFailure(t *testing.T) {
	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	defer slog.SetDefault(old)

	q := NewAsyncQueue(&sizeAwareInvoker{err: errors.New("function \"missing\" not found"), size: 7}, nil)
	job := asyncInvokeJob{
		funcARN:     "arn:aws:lambda:us-east-1:111122223333:function:worker",
		payload:     []byte(`{}`),
		maxAttempts: 1,
	}
	q.processJob(context.Background(), job)
	logged := buf.String()
	if !strings.Contains(logged, "registry_size=7") {
		t.Fatalf("failure log missing registry size: %s", logged)
	}
}
