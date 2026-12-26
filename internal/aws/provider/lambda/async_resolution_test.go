package lambda_test

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/aws/provider/lambda"
	lambdaexec "jaiscloud/internal/executor/awslambda"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type recordingExecutor struct {
	mu    sync.Mutex
	calls []lambdaexec.InvokeRequest
	ch    chan lambdaexec.InvokeRequest
}

func newRecordingExecutor() *recordingExecutor {
	return &recordingExecutor{ch: make(chan lambdaexec.InvokeRequest, 128)}
}

func (e *recordingExecutor) Invoke(_ context.Context, req lambdaexec.InvokeRequest) (lambdaexec.InvokeResult, error) {
	e.mu.Lock()
	e.calls = append(e.calls, req)
	e.mu.Unlock()
	select {
	case e.ch <- req:
	default:
	}
	return lambdaexec.InvokeResult{Payload: req.Payload}, nil
}
func (e *recordingExecutor) DeleteFunction(_ context.Context, _ string) {}
func (e *recordingExecutor) Reset(_ context.Context)                    {}
func (e *recordingExecutor) Close() error                               { return nil }

func startAsyncQueue(t *testing.T, p *lambda.FunctionProvider) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.AsyncQueue().Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

func waitForInvoke(t *testing.T, e *recordingExecutor, timeout time.Duration) lambdaexec.InvokeRequest {
	t.Helper()
	select {
	case req := <-e.ch:
		return req
	case <-time.After(timeout):
		t.Fatalf("timed out waiting for async invocation")
		return lambdaexec.InvokeRequest{}
	}
}

func TestAsyncInvokeResolvesFullFunctionARN(t *testing.T) {
	st := store.NewMemoryResourceStore()
	exec := newRecordingExecutor()
	p := lambda.NewWithExecutor(st, exec)
	createFn(t, p, "worker", 3)
	startAsyncQueue(t, p)

	const fnARN = "arn:aws:lambda:us-east-1:000000000000:function:worker"
	res, err := p.InternalInvoke(context.Background(), fnARN, []byte(`{"a":1}`), "Event")
	require.NoError(t, err)
	require.Equal(t, 202, res.StatusCode)

	req := waitForInvoke(t, exec, 2*time.Second)
	assert.Equal(t, "worker", req.FunctionName)
	assert.Equal(t, "$LATEST", req.CodeVersion)
	assert.Equal(t, "000000000000", req.AccountID)
	assert.Equal(t, `{"a":1}`, string(req.Payload))
}

func TestAsyncInvokeResolvesQualifiedARNsAndBareQualifier(t *testing.T) {
	exec := newRecordingExecutor()
	p := lambda.NewWithExecutor(store.NewMemoryResourceStore(), exec)
	createFn(t, p, "qualified", 3)
	_, err := p.PublishVersion(context.Background(), newRequest(map[string]any{"_function_name": "qualified"}))
	require.NoError(t, err)
	_, err = p.CreateAlias(context.Background(), newRequest(map[string]any{
		"_function_name":  "qualified",
		"Name":            "live",
		"FunctionVersion": "1",
	}))
	require.NoError(t, err)
	startAsyncQueue(t, p)

	refs := []string{
		"arn:aws:lambda:us-east-1:000000000000:function:qualified:live",
		"arn:aws:lambda:us-east-1:000000000000:function:qualified:1",
		"qualified:live",
	}
	for _, ref := range refs {
		res, err := p.InternalInvoke(context.Background(), ref, []byte(ref), "Event")
		require.NoError(t, err, "ref %s", ref)
		require.Equal(t, 202, res.StatusCode)
		req := waitForInvoke(t, exec, 2*time.Second)
		assert.Equal(t, "qualified", req.FunctionName)
		assert.Equal(t, "1", req.CodeVersion, "ref %s should resolve version 1", ref)
		assert.Equal(t, "000000000000", req.AccountID)
	}
}

func TestInternalInvokeSyncResolvesQualifiedARN(t *testing.T) {
	exec := newRecordingExecutor()
	p := lambda.NewWithExecutor(store.NewMemoryResourceStore(), exec)
	createFn(t, p, "syncalias", 3)
	_, err := p.PublishVersion(context.Background(), newRequest(map[string]any{"_function_name": "syncalias"}))
	require.NoError(t, err)
	_, err = p.CreateAlias(context.Background(), newRequest(map[string]any{
		"_function_name":  "syncalias",
		"Name":            "prod",
		"FunctionVersion": "1",
	}))
	require.NoError(t, err)

	const ref = "arn:aws:lambda:us-east-1:000000000000:function:syncalias:prod"
	res, err := p.InternalInvoke(context.Background(), ref, []byte(`{"sync":true}`), "RequestResponse")
	require.NoError(t, err)
	require.Equal(t, 200, res.StatusCode)
	assert.Equal(t, `{"sync":true}`, string(res.Payload))
	req := waitForInvoke(t, exec, time.Second)
	assert.Equal(t, "1", req.CodeVersion)
}

func TestInvokeFunctionEventEnqueuesAsyncInvocation(t *testing.T) {
	exec := newRecordingExecutor()
	p := lambda.NewWithExecutor(store.NewMemoryResourceStore(), exec)
	createFn(t, p, "directasync", 3)
	startAsyncQueue(t, p)

	resp, err := p.InvokeFunction(context.Background(), newRequest(map[string]any{
		"_function_name":   "directasync",
		"_invocation_type": "Event",
		"_payload":         []byte(`{"direct":true}`),
	}))
	require.NoError(t, err)
	require.Equal(t, 202, resp.HTTPStatus)

	req := waitForInvoke(t, exec, 2*time.Second)
	assert.Equal(t, "directasync", req.FunctionName)
	assert.Equal(t, `{"direct":true}`, string(req.Payload))
}

func TestAsyncInvokeResolvesAfterSnapshotRestore(t *testing.T) {
	st1 := store.NewMemoryResourceStore()
	p1 := lambda.NewWithExecutor(st1, &lambdaexec.MockExecutor{})
	createFn(t, p1, "persisted", 3)
	_, err := p1.PublishVersion(context.Background(), newRequest(map[string]any{"_function_name": "persisted"}))
	require.NoError(t, err)
	_, err = p1.CreateAlias(context.Background(), newRequest(map[string]any{
		"_function_name":  "persisted",
		"Name":            "blue",
		"FunctionVersion": "1",
	}))
	require.NoError(t, err)

	var snapshot bytes.Buffer
	require.NoError(t, st1.Snapshot(context.Background(), &snapshot))
	st2 := store.NewMemoryResourceStore()
	require.NoError(t, st2.Restore(context.Background(), bytes.NewReader(snapshot.Bytes())))

	exec := newRecordingExecutor()
	p2 := lambda.NewWithExecutor(st2, exec)
	startAsyncQueue(t, p2)

	const ref = "arn:aws:lambda:us-east-1:000000000000:function:persisted:blue"
	res, err := p2.InternalInvoke(context.Background(), ref, []byte(`{"restart":true}`), "Event")
	require.NoError(t, err)
	require.Equal(t, 202, res.StatusCode)

	req := waitForInvoke(t, exec, 2*time.Second)
	assert.Equal(t, "persisted", req.FunctionName)
	assert.Equal(t, "1", req.CodeVersion)
}

func TestAsyncInvokeConcurrentWithOtherFunctionWrites(t *testing.T) {
	exec := newRecordingExecutor()
	p := lambda.NewWithExecutor(store.NewMemoryResourceStore(), exec)
	createFn(t, p, "target", 3)
	for i := 0; i < 4; i++ {
		createFn(t, p, fmt.Sprintf("other-%d", i), 3)
	}
	startAsyncQueue(t, p)

	const invocations = 8
	var wg sync.WaitGroup
	errCh := make(chan error, invocations+8)
	for i := 0; i < invocations; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ref := "arn:aws:lambda:us-east-1:000000000000:function:target"
			if _, err := p.InternalInvoke(context.Background(), ref, []byte(fmt.Sprintf(`{"i":%d}`, i)), "Event"); err != nil {
				errCh <- err
			}
		}(i)
	}
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			name := fmt.Sprintf("other-%d", i)
			_, err := p.UpdateFunctionConfiguration(context.Background(), newRequest(map[string]any{
				"_function_name": name,
				"Description":    fmt.Sprintf("updated-%d", i),
			}))
			if err != nil {
				errCh <- err
			}
		}(i)
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			name := fmt.Sprintf("created-%d", i)
			_, err := p.CreateFunction(context.Background(), newRequest(map[string]any{
				"FunctionName": name,
				"Runtime":      "provided",
				"Role":         "arn:aws:iam::000000000000:role/test",
				"Handler":      "main",
				"Timeout":      float64(3),
				"Code":         testCodeParam(),
			}))
			if err != nil {
				errCh <- err
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}

	seen := make(map[string]bool)
	deadline := time.After(3 * time.Second)
	for len(seen) < invocations {
		select {
		case req := <-exec.ch:
			if req.FunctionName == "target" {
				seen[string(req.Payload)] = true
			}
		case <-deadline:
			t.Fatalf("only %d/%d async invocations reached the executor", len(seen), invocations)
		}
	}
	assert.Len(t, seen, invocations)
}

type transientNotFoundStore struct {
	*store.MemoryResourceStore
	mu          sync.Mutex
	functionGet int
	failOn      int
}

func (s *transientNotFoundStore) Get(ctx context.Context, account, region, resourceType, id string) (store.ResourceEntry, error) {
	if resourceType == "lambda_functions" {
		s.mu.Lock()
		s.functionGet++
		n := s.functionGet
		s.mu.Unlock()
		if s.failOn > 0 && n == s.failOn {
			return store.ResourceEntry{}, store.ErrNotFound
		}
	}
	return s.MemoryResourceStore.Get(ctx, account, region, resourceType, id)
}

func TestAsyncInvokeRetriesTransientLookupMissOnce(t *testing.T) {
	st := &transientNotFoundStore{MemoryResourceStore: store.NewMemoryResourceStore()}
	exec := newRecordingExecutor()
	p := lambda.NewWithExecutor(st, exec)
	createFn(t, p, "flaky", 3)
	startAsyncQueue(t, p)

	// First lookup is the accepting InternalInvoke call; the second is the
	// worker's lookup and is made to miss once.
	st.mu.Lock()
	st.functionGet = 0
	st.failOn = 2
	st.mu.Unlock()

	const ref = "arn:aws:lambda:us-east-1:000000000000:function:flaky"
	res, err := p.InternalInvoke(context.Background(), ref, []byte(`{"retry":true}`), "Event")
	require.NoError(t, err)
	require.Equal(t, 202, res.StatusCode)

	req := waitForInvoke(t, exec, 2*time.Second)
	assert.Equal(t, "flaky", req.FunctionName)
}
