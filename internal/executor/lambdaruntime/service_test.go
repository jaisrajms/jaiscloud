package lambdaruntime

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func runtimeRequest(t *testing.T, base, token, method, path string, body []byte) *http.Response {
	t.Helper()
	req, err := http.NewRequest(method, base+RuntimePrefix+path, bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set(TokenHeader, token)
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Do(req)
	require.NoError(t, err)
	return resp
}

func TestRuntimeAPIRoundTrip(t *testing.T) {
	svc := New(time.Second)
	token := svc.Register(Meta{FunctionName: "f", FunctionARN: "arn:aws:lambda:us-east-1:1:function:f", Timeout: 2 * time.Second})
	srv := httptest.NewServer(svc.Handler())
	defer srv.Close()

	type invokeOut struct {
		res Result
		err error
	}
	invCh := make(chan invokeOut, 1)
	go func() {
		res, err := svc.Invoke(context.Background(), token, []byte(`{"in":1}`))
		invCh <- invokeOut{res, err}
	}()

	resp := runtimeRequest(t, srv.URL, token, http.MethodGet, "invocation/next", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	assert.Equal(t, `{"in":1}`, string(body))
	id := resp.Header.Get("Lambda-Runtime-Aws-Request-Id")
	require.NotEmpty(t, id)
	assert.Equal(t, "arn:aws:lambda:us-east-1:1:function:f", resp.Header.Get("Lambda-Runtime-Invoked-Function-Arn"))
	assert.NotEmpty(t, resp.Header.Get("Lambda-Runtime-Deadline-Ms"))

	resp = runtimeRequest(t, srv.URL, token, http.MethodPost, "invocation/"+id+"/response", []byte(`{"ok":true}`))
	assert.Equal(t, http.StatusAccepted, resp.StatusCode)
	resp.Body.Close()

	out := <-invCh
	require.NoError(t, out.err)
	assert.Equal(t, `{"ok":true}`, string(out.res.Payload))
	assert.Empty(t, out.res.FunctionError)
}

func TestRuntimeAPIHandlerErrorKeepsEnvironmentReusable(t *testing.T) {
	svc := New(time.Second)
	token := svc.Register(Meta{FunctionName: "f", Timeout: 2 * time.Second})
	srv := httptest.NewServer(svc.Handler())
	defer srv.Close()

	errPayload := []byte(`{"errorMessage":"boom","errorType":"RuntimeError"}`)
	go func() {
		time.Sleep(30 * time.Millisecond)
		resp := runtimeRequest(t, srv.URL, token, http.MethodGet, "invocation/next", nil)
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		assert.Equal(t, `{"x":1}`, string(body))
		id := resp.Header.Get("Lambda-Runtime-Aws-Request-Id")
		r2 := runtimeRequest(t, srv.URL, token, http.MethodPost, "invocation/"+id+"/error", errPayload)
		r2.Body.Close()
	}()
	res, err := svc.Invoke(context.Background(), token, []byte(`{"x":1}`))
	require.NoError(t, err)
	assert.Equal(t, errPayload, res.Payload)
	assert.Equal(t, "Unhandled", res.FunctionError)

	// A handler error does not kill the environment: the next poll can receive
	// another invocation.
	go func() {
		time.Sleep(30 * time.Millisecond)
		resp := runtimeRequest(t, srv.URL, token, http.MethodGet, "invocation/next", nil)
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		assert.Equal(t, `{"x":2}`, string(body))
		id := resp.Header.Get("Lambda-Runtime-Aws-Request-Id")
		r2 := runtimeRequest(t, srv.URL, token, http.MethodPost, "invocation/"+id+"/response", []byte(`{"y":2}`))
		r2.Body.Close()
	}()
	res, err = svc.Invoke(context.Background(), token, []byte(`{"x":2}`))
	require.NoError(t, err)
	assert.Equal(t, `{"y":2}`, string(res.Payload))
}

func TestRuntimeAPITimeoutStartsOnDeliveryAndRejectsLateResponse(t *testing.T) {
	svc := New(time.Second)
	token := svc.Register(Meta{FunctionName: "f", Timeout: 80 * time.Millisecond})
	srv := httptest.NewServer(svc.Handler())
	defer srv.Close()

	// Queued without a runtime poll: the startup budget is 1s, much longer than
	// the function timeout, so a timeout here could only have started at invoke.
	done := make(chan struct{})
	go func() {
		defer close(done)
		time.Sleep(150 * time.Millisecond)
		resp := runtimeRequest(t, srv.URL, token, http.MethodGet, "invocation/next", nil)
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			id := resp.Header.Get("Lambda-Runtime-Aws-Request-Id")
			time.Sleep(200 * time.Millisecond)
			late := runtimeRequest(t, srv.URL, token, http.MethodPost, "invocation/"+id+"/response", []byte(`{}`))
			assert.NotEqual(t, http.StatusAccepted, late.StatusCode)
			late.Body.Close()
		}
	}()
	start := time.Now()
	_, err := svc.Invoke(context.Background(), token, []byte(`{}`))
	require.True(t, errors.Is(err, ErrFunctionTimeout), "got %v", err)
	// It was delivered at 150ms and timed out 80ms later.
	assert.GreaterOrEqual(t, time.Since(start), 200*time.Millisecond)
	<-done
}

func TestRuntimeAPIInitErrorFailsPendingInvoke(t *testing.T) {
	svc := New(time.Second)
	token := svc.Register(Meta{FunctionName: "f", Timeout: time.Second})
	srv := httptest.NewServer(svc.Handler())
	defer srv.Close()

	go func() {
		time.Sleep(30 * time.Millisecond)
		resp := runtimeRequest(t, srv.URL, token, http.MethodPost, "init/error", []byte(`{"errorType":"Init"}`))
		resp.Body.Close()
	}()
	res, err := svc.Invoke(context.Background(), token, []byte(`{}`))
	require.NoError(t, err)
	assert.Equal(t, "Unhandled", res.FunctionError)
	assert.JSONEq(t, `{"errorType":"Init"}`, string(res.Payload))
}

func TestRuntimeAPIRejectsBadTokenAndSecondPoll(t *testing.T) {
	svc := New(time.Second)
	token := svc.Register(Meta{FunctionName: "f", Timeout: time.Second})
	srv := httptest.NewServer(svc.Handler())
	defer srv.Close()

	resp := runtimeRequest(t, srv.URL, "wrong", http.MethodGet, "invocation/next", nil)
	assert.Equal(t, http.StatusForbidden, resp.StatusCode)
	resp.Body.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+RuntimePrefix+"invocation/next", nil)
		req.Header.Set(TokenHeader, token)
		_, _ = http.DefaultClient.Do(req)
	}()
	// Let the first poll park, then issue another from the same environment.
	time.Sleep(50 * time.Millisecond)
	second := runtimeRequest(t, srv.URL, token, http.MethodGet, "invocation/next", nil)
	assert.Equal(t, http.StatusConflict, second.StatusCode)
	second.Body.Close()
}

func TestRuntimeAPIStartupTimeoutFailsWhenNoPoll(t *testing.T) {
	svc := New(50 * time.Millisecond)
	token := svc.Register(Meta{FunctionName: "f", Timeout: time.Second})
	_, err := svc.Invoke(context.Background(), token, []byte(`{}`))
	require.True(t, errors.Is(err, ErrStartupTimeout), "got %v", err)
}

func TestRuntimeAPIForwardsInvocationContextHeaders(t *testing.T) {
	svc := New(time.Second)
	token := svc.Register(Meta{FunctionName: "f", Timeout: time.Second})
	srv := httptest.NewServer(svc.Handler())
	defer srv.Close()

	go func() {
		time.Sleep(30 * time.Millisecond)
		resp := runtimeRequest(t, srv.URL, token, http.MethodGet, "invocation/next", nil)
		assert.Equal(t, "Root=1-trace;Parent=parent;Sampled=0", resp.Header.Get("Lambda-Runtime-Trace-Id"))
		assert.Equal(t, "Y2xpZW50", resp.Header.Get("Lambda-Runtime-Client-Context"))
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		assert.Equal(t, `{}`, string(body))
		id := resp.Header.Get("Lambda-Runtime-Aws-Request-Id")
		r2 := runtimeRequest(t, srv.URL, token, http.MethodPost, "invocation/"+id+"/response", []byte(`{}`))
		r2.Body.Close()
	}()
	_, err := svc.InvokeWithContext(context.Background(), token, []byte(`{}`), Context{
		TraceID:       "Root=1-trace;Parent=parent;Sampled=0",
		ClientContext: "Y2xpZW50",
	})
	require.NoError(t, err)
}

func TestRuntimeAPIGeneratesPerInvocationTraceID(t *testing.T) {
	svc := New(time.Second)
	token := svc.Register(Meta{FunctionName: "f", Timeout: time.Second})
	srv := httptest.NewServer(svc.Handler())
	defer srv.Close()
	seen := make(chan string, 1)
	go func() {
		time.Sleep(20 * time.Millisecond)
		resp := runtimeRequest(t, srv.URL, token, http.MethodGet, "invocation/next", nil)
		seen <- resp.Header.Get("Lambda-Runtime-Trace-Id")
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		_ = body
		id := resp.Header.Get("Lambda-Runtime-Aws-Request-Id")
		r2 := runtimeRequest(t, srv.URL, token, http.MethodPost, "invocation/"+id+"/response", []byte(`{}`))
		r2.Body.Close()
	}()
	_, err := svc.Invoke(context.Background(), token, []byte(`{}`))
	require.NoError(t, err)
	trace := <-seen
	assert.NotEmpty(t, trace)
	assert.NotEqual(t, "Root=1-5759e988-bd862e3fe1be46a994272793;Parent=53995c3f42cd8ad8;Sampled=0", trace)
}

func TestFailEnvironmentWakesWaitingInvoke(t *testing.T) {
	svc := New(time.Minute)
	token := svc.Register(Meta{FunctionName: "f", Timeout: time.Minute})
	done := make(chan error, 1)
	go func() {
		_, err := svc.Invoke(context.Background(), token, []byte(`{}`))
		done <- err
	}()
	time.Sleep(30 * time.Millisecond)
	svc.Fail(token, &RuntimeError{ErrorType: "Runtime.ExitError", Message: "exited with code 2"})
	select {
	case err := <-done:
		var rtErr *RuntimeError
		require.ErrorAs(t, err, &rtErr)
		assert.Equal(t, "Runtime.ExitError", rtErr.ErrorType)
	case <-time.After(time.Second):
		t.Fatal("invoke did not return promptly after Fail")
	}
}
