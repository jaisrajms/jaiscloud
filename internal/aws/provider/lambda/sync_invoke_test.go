package lambda_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/aws/provider/lambda"
	lambdaexec "jaiscloud/internal/executor/awslambda"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/require"
)

type gateExecutor struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	mu      sync.Mutex
	calls   []lambdaexec.InvokeRequest
	err     error
}

func (e *gateExecutor) Invoke(ctx context.Context, req lambdaexec.InvokeRequest) (lambdaexec.InvokeResult, error) {
	e.once.Do(func() { close(e.entered) })
	select {
	case <-e.release:
	case <-ctx.Done():
		return lambdaexec.InvokeResult{}, ctx.Err()
	}
	e.mu.Lock()
	e.calls = append(e.calls, req)
	e.mu.Unlock()
	if e.err != nil {
		return lambdaexec.InvokeResult{}, e.err
	}
	return lambdaexec.InvokeResult{Payload: append([]byte(nil), req.Payload...)}, nil
}

func (e *gateExecutor) DeleteFunction(_ context.Context, _ string) {}
func (e *gateExecutor) Reset(_ context.Context)                    {}
func (e *gateExecutor) Close() error                               { return nil }

func (e *gateExecutor) count() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.calls)
}

func TestInternalInvokeRawSyncWaitsForHandlerCompletion(t *testing.T) {
	exec := &gateExecutor{entered: make(chan struct{}), release: make(chan struct{})}
	p := lambda.NewWithExecutor(store.NewMemoryResourceStore(), exec)
	createFn(t, p, "sync-worker", 5)

	done := make(chan error, 1)
	go func() {
		done <- p.InternalInvokeRawSync(context.Background(), "sync-worker", []byte(`{"sync":true}`))
	}()

	select {
	case <-exec.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("handler never started")
	}
	select {
	case err := <-done:
		t.Fatalf("InternalInvokeRawSync returned before handler completed (err=%v)", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(exec.release)

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("InternalInvokeRawSync did not return after handler completed")
	}
	require.Equal(t, 1, exec.count())
}

func TestInternalInvokeRawDefaultReturnsBeforeHandlerCompletes(t *testing.T) {
	exec := &gateExecutor{entered: make(chan struct{}), release: make(chan struct{})}
	p := lambda.NewWithExecutor(store.NewMemoryResourceStore(), exec)
	createFn(t, p, "async-worker", 5)
	startAsyncQueue(t, p)

	done := make(chan error, 1)
	go func() {
		done <- p.InternalInvokeRaw(context.Background(), "async-worker", []byte(`{"async":true}`))
	}()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("async InternalInvokeRaw blocked")
	}
	select {
	case <-exec.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("async handler never started")
	}
	// The raw call has already returned while the handler is still gated.
	select {
	case err := <-done:
		t.Fatalf("duplicate return from InternalInvokeRaw: %v", err)
	default:
	}
	close(exec.release)
	require.Eventually(t, func() bool { return exec.count() == 1 }, 2*time.Second, 10*time.Millisecond)
}

func TestInternalInvokeRawSyncReturnsHandlerError(t *testing.T) {
	wantErr := errors.New("handler failed")
	exec := &gateExecutor{entered: make(chan struct{}), release: make(chan struct{}), err: wantErr}
	close(exec.release)
	p := lambda.NewWithExecutor(store.NewMemoryResourceStore(), exec)
	createFn(t, p, "error-worker", 5)

	err := p.InternalInvokeRawSync(context.Background(), "error-worker", []byte(`{}`))
	require.Error(t, err)
	require.Contains(t, err.Error(), wantErr.Error())
}
