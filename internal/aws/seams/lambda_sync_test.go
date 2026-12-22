package seams_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	lambda "jaiscloud/internal/aws/provider/lambda"
	"jaiscloud/internal/aws/seams"
	"jaiscloud/internal/clock"
	lambdaexec "jaiscloud/internal/executor/awslambda"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

type gateLambdaExecutor struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	mu      sync.Mutex
	calls   int
	err     error
}

func (e *gateLambdaExecutor) Invoke(ctx context.Context, req lambdaexec.InvokeRequest) (lambdaexec.InvokeResult, error) {
	e.once.Do(func() { close(e.entered) })
	select {
	case <-e.release:
	case <-ctx.Done():
		return lambdaexec.InvokeResult{}, ctx.Err()
	}
	e.mu.Lock()
	e.calls++
	e.mu.Unlock()
	if e.err != nil {
		return lambdaexec.InvokeResult{}, e.err
	}
	return lambdaexec.InvokeResult{Payload: append([]byte(nil), req.Payload...)}, nil
}

func (e *gateLambdaExecutor) DeleteFunction(_ context.Context, _ string) {}
func (e *gateLambdaExecutor) Reset(_ context.Context)                    {}
func (e *gateLambdaExecutor) Close() error                               { return nil }

func (e *gateLambdaExecutor) count() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls
}

func newLambdaSeamFixture(t *testing.T, exec lambdaexec.LambdaExecutor) (*seams.Lambda, *lambda.FunctionProvider) {
	t.Helper()
	rs := store.NewMemoryResourceStore()
	funcP := lambda.NewWithExecutor(rs, exec)
	reg := provider.NewRegistry().Register(funcP)
	prefixOf := func(service string) string {
		if service == "lambda" {
			return "Function"
		}
		return service
	}
	set := seams.NewSet(reg, prefixOf,
		seams.Scope{Account: "000000000000", Region: "us-east-1", Clock: clock.RealClock{}, Port: 4566})
	rid := func(_, name string) string { return "arn:aws:lambda:us-east-1:000000000000:function:" + name }
	if _, err := funcP.Routes()["Function.CreateFunction"](context.Background(), &model.NormalizedRequest{
		Service: "lambda", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{
			"FunctionName": "worker", "Runtime": "provided", "Role": "arn:aws:iam::000000000000:role/r",
			"Handler": "x", "Timeout": float64(5),
		},
		ResourceID: rid,
	}); err != nil {
		t.Fatal(err)
	}
	return set.Lambda(), funcP
}

func TestLambdaSeamInternalInvokeRawSyncWaitsForHandler(t *testing.T) {
	exec := &gateLambdaExecutor{entered: make(chan struct{}), release: make(chan struct{})}
	seamLambda, _ := newLambdaSeamFixture(t, exec)
	const fnARN = "arn:aws:lambda:us-east-1:000000000000:function:worker"

	done := make(chan error, 1)
	go func() {
		done <- seamLambda.InternalInvokeRawSync(context.Background(), fnARN, []byte(`{"sync":true}`))
	}()

	select {
	case <-exec.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("handler never started")
	}
	select {
	case err := <-done:
		t.Fatalf("seam InternalInvokeRawSync returned before handler completed (err=%v)", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(exec.release)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("seam InternalInvokeRawSync: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("seam InternalInvokeRawSync did not return after handler completed")
	}
	if exec.count() != 1 {
		t.Fatalf("handler calls = %d, want 1", exec.count())
	}
}

func TestLambdaSeamInternalInvokeRawDefaultRemainsAsync(t *testing.T) {
	exec := &gateLambdaExecutor{entered: make(chan struct{}), release: make(chan struct{})}
	seamLambda, funcP := newLambdaSeamFixture(t, exec)
	ctx, cancel := context.WithCancel(context.Background())
	doneQueue := make(chan struct{})
	go func() {
		defer close(doneQueue)
		funcP.AsyncQueue().Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-doneQueue
	})
	const fnARN = "arn:aws:lambda:us-east-1:000000000000:function:worker"

	done := make(chan error, 1)
	go func() {
		done <- seamLambda.InternalInvokeRaw(context.Background(), fnARN, []byte(`{"async":true}`))
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("seam InternalInvokeRaw: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("seam InternalInvokeRaw blocked")
	}
	select {
	case <-exec.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("async handler never started")
	}
	close(exec.release)
	requireEventually(t, func() bool { return exec.count() == 1 }, 2*time.Second)
}

func TestLambdaSeamInternalInvokeRawSyncReturnsHandlerError(t *testing.T) {
	wantErr := errors.New("handler boom")
	exec := &gateLambdaExecutor{entered: make(chan struct{}), release: make(chan struct{}), err: wantErr}
	close(exec.release)
	seamLambda, _ := newLambdaSeamFixture(t, exec)
	const fnARN = "arn:aws:lambda:us-east-1:000000000000:function:worker"

	err := seamLambda.InternalInvokeRawSync(context.Background(), fnARN, []byte(`{}`))
	if err == nil || !strings.Contains(err.Error(), wantErr.Error()) {
		t.Fatalf("err = %v, want handler error", err)
	}
}

func requireEventually(t *testing.T, cond func() bool, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition not met before timeout")
}
