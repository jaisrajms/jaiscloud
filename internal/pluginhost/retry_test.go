package pluginhost

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jaisrajms/jaiscloud/sdk"
)

func TestIsRetryableConnectionError(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"direct EOF", io.EOF, false},
		{"wrapped POST EOF", fmt.Errorf(`Post "http://plugin/handle": %w`, io.EOF), false},
		{"unexpected EOF", io.ErrUnexpectedEOF, false},
		{"dial op error", &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}, true},
		{"closed idle connection", errors.New("http: server closed idle connection"), true},
		{"connection reset", errors.New("read tcp 127.0.0.1:1->127.0.0.1:2: connection reset by peer"), false},
		{"broken pipe", errors.New("write tcp: broken pipe"), false},
		{"http2 connection lost", errors.New("http2: client connection lost"), false},
		{"bad JSON", errors.New("plugin p: bad JSON"), false},
		{"HTTP status", errors.New("plugin p: HTTP 503: unavailable"), false},
		{"protocol error", errors.New("plugin p: unreadable or oversize response"), false},
		{"nil", nil, false},
	} {
		if got := isRetryableConnectionError(tc.err); got != tc.want {
			t.Errorf("%s: isRetryableConnectionError(%v) = %v, want %v", tc.name, tc.err, got, tc.want)
		}
	}
}

func TestPluginDoesNotRetryPostDeliveryEOF(t *testing.T) {
	e := newEnv(t)
	e.deps.CallRetry = 2 * time.Second
	var handles atomic.Int32
	var effects atomic.Int32
	inner := sdk.Serve(muxRoutes("postdelivery", func(m *sdk.Mux) {
		m.Before("aws", "sqs", "SendMessage", func(context.Context, *sdk.Call) (sdk.Result, error) {
			effects.Add(1)
			return sdk.Result{}, nil
		})
	}))
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/handle" {
			inner.ServeHTTP(w, r)
			return
		}
		handles.Add(1)
		// Deliver the request to the plugin (the effect executes), then drop
		// the connection before the response reaches the host. The host must
		// not retry the POST because the effect may already have happened.
		body, _ := io.ReadAll(r.Body)
		req := r.Clone(r.Context())
		req.Body = io.NopCloser(bytes.NewReader(body))
		rec := httptest.NewRecorder()
		inner.ServeHTTP(rec, req)
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Error("test server does not support hijacking")
			return
		}
		conn, _, err := hj.Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		_ = conn.Close()
	}))
	defer s.Close()
	if _, err := e.load(t, s.URL); err != nil {
		t.Fatal(err)
	}
	_, err := send(e, "x", nil)
	if err == nil {
		t.Fatal("post-delivery EOF must surface as an error, not a retried success")
	}
	if got := handles.Load(); got != 1 {
		t.Fatalf("handle attempts = %d, want 1 (post-delivery EOF must not retry)", got)
	}
	if got := effects.Load(); got != 1 {
		t.Fatalf("plugin effects = %d, want 1 (no duplicate effect)", got)
	}
}

// A real plugin error response must never be retried as a stale connection.
func TestPluginNon2xxIsNotRetriedAsStaleConnection(t *testing.T) {
	e := newEnv(t)
	var handles atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/manifest":
			_ = json.NewEncoder(w).Encode(sdk.Manifest{ABI: sdk.ABI, Name: "realerr", Routes: []sdk.Route{
				{Cloud: "aws", Service: "sqs", Actions: []string{"SendMessage"}, Mode: sdk.Before}}})
		case "/init":
			w.WriteHeader(http.StatusNoContent)
		case "/handle":
			handles.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"downstream exploded"}`))
		}
	}))
	defer s.Close()
	if _, err := e.load(t, s.URL); err != nil {
		t.Fatal(err)
	}
	_, err := send(e, "x", nil)
	if err == nil || !strings.Contains(err.Error(), "PluginProtocolError") || !strings.Contains(err.Error(), "HTTP 503") {
		t.Fatalf("err = %v, want PluginProtocolError HTTP 503", err)
	}
	if got := handles.Load(); got != 1 {
		t.Fatalf("handle attempts = %d, want 1 (real plugin errors must not be retried)", got)
	}
}
