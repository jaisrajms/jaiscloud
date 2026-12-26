package notification_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/aws/provider/notification"

	"github.com/stretchr/testify/require"
)

type snsLambdaCall struct {
	function string
	payload  []byte
}

type recordingLambdaInvoker struct {
	mu       sync.Mutex
	calls    []snsLambdaCall
	onInvoke func(ctx context.Context, functionName string, payload []byte) ([]byte, error)
}

func (r *recordingLambdaInvoker) InvokeInternal(ctx context.Context, functionName string, payload []byte) ([]byte, error) {
	var outErr error
	if r.onInvoke != nil {
		_, outErr = r.onInvoke(ctx, functionName, payload)
	}
	r.mu.Lock()
	r.calls = append(r.calls, snsLambdaCall{function: functionName, payload: append([]byte(nil), payload...)})
	r.mu.Unlock()
	return nil, outErr
}

func (r *recordingLambdaInvoker) snapshot() []snsLambdaCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]snsLambdaCall(nil), r.calls...)
}

type snsHTTPCapture struct {
	body   []byte
	header http.Header
}

func subscribeEndpoint(t *testing.T, p *notification.SNSProvider, topicARN, protocol, endpoint string, attrs map[string]string) string {
	t.Helper()
	data := callSNS(t, p.Routes(), "Subscribe", map[string]any{
		"TopicArn":   topicARN,
		"Protocol":   protocol,
		"Endpoint":   endpoint,
		"Attributes": attrs,
	})
	return data["SubscriptionArn"].(string)
}

func waitSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func assertNotReturned(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("publish returned before delivery settled (err=%v)", err)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestInternalPublishRawSyncWaitsForLambdaDelivery(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()
	topicARN := createTopic(t, routes, map[string]any{"Name": "sync-lambda"})

	const fnARN = "arn:aws:lambda:us-east-1:000000000000:function:worker"
	subARN := subscribeEndpoint(t, p, topicARN, "lambda", fnARN, nil)

	entered := make(chan struct{})
	release := make(chan struct{})
	inv := &recordingLambdaInvoker{
		onInvoke: func(context.Context, string, []byte) ([]byte, error) {
			close(entered)
			<-release
			return nil, nil
		},
	}
	p.SetLambdaInvoker(inv)

	done := make(chan error, 1)
	go func() {
		done <- p.InternalPublishRawSync(context.Background(), topicARN, "hello lambda")
	}()

	waitSignal(t, entered, "lambda invocation start")
	assertNotReturned(t, done)
	close(release)

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("sync publish did not return after lambda delivery settled")
	}

	calls := inv.snapshot()
	require.Len(t, calls, 1)
	require.Equal(t, fnARN, calls[0].function)

	var payload struct {
		Records []struct {
			EventSource          string `json:"EventSource"`
			EventSubscriptionArn string `json:"EventSubscriptionArn"`
			Sns                  struct {
				Message   string `json:"Message"`
				TopicArn  string `json:"TopicArn"`
				MessageID string `json:"MessageId"`
			} `json:"Sns"`
		} `json:"Records"`
	}
	require.NoError(t, json.Unmarshal(calls[0].payload, &payload))
	require.Len(t, payload.Records, 1)
	require.Equal(t, "aws:sns", payload.Records[0].EventSource)
	require.Equal(t, subARN, payload.Records[0].EventSubscriptionArn)
	require.Equal(t, "hello lambda", payload.Records[0].Sns.Message)
	require.Equal(t, topicARN, payload.Records[0].Sns.TopicArn)
	require.NotEmpty(t, payload.Records[0].Sns.MessageID)
}

func TestInternalPublishRawSyncWaitsForHTTPDelivery(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()
	topicARN := createTopic(t, routes, map[string]any{"Name": "sync-http"})

	entered := make(chan struct{})
	release := make(chan struct{})
	captured := make(chan snsHTTPCapture, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		close(entered)
		<-release
		captured <- snsHTTPCapture{body: body, header: r.Header.Clone()}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	subscribeEndpoint(t, p, topicARN, "http", srv.URL, nil)

	done := make(chan error, 1)
	go func() {
		done <- p.InternalPublishRawSync(context.Background(), topicARN, "hello http")
	}()

	waitSignal(t, entered, "http delivery start")
	assertNotReturned(t, done)
	close(release)

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("sync publish did not return after http delivery settled")
	}

	got := <-captured
	require.Equal(t, "Notification", got.header.Get("x-amz-sns-message-type"))
	require.Equal(t, topicARN, got.header.Get("x-amz-sns-topic-arn"))
	require.NotEmpty(t, got.header.Get("x-amz-sns-message-id"))

	var envelope map[string]any
	require.NoError(t, json.Unmarshal(got.body, &envelope))
	require.Equal(t, "hello http", envelope["Message"])
	require.Equal(t, topicARN, envelope["TopicArn"])
	require.Equal(t, "Notification", envelope["Type"])
}

func TestInternalPublishDefaultRemainsAsync(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()
	topicARN := createTopic(t, routes, map[string]any{"Name": "async-default"})

	entered := make(chan struct{})
	release := make(chan struct{})
	inv := &recordingLambdaInvoker{
		onInvoke: func(context.Context, string, []byte) ([]byte, error) {
			close(entered)
			<-release
			return nil, nil
		},
	}
	p.SetLambdaInvoker(inv)
	subscribeEndpoint(t, p, topicARN, "lambda", "arn:aws:lambda:us-east-1:000000000000:function:worker", nil)

	returned := make(chan error, 1)
	go func() {
		returned <- p.InternalPublishRaw(context.Background(), topicARN, "async message")
	}()

	select {
	case err := <-returned:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("async InternalPublishRaw blocked")
	}

	waitSignal(t, entered, "background lambda invocation")
	close(release)

	require.Eventually(t, func() bool {
		return len(inv.snapshot()) == 1
	}, 2*time.Second, 10*time.Millisecond)
}

func TestInternalPublishSyncMatchesAsyncPayloads(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()
	topicARN := createTopic(t, routes, map[string]any{"Name": "same-payloads"})

	inv := &recordingLambdaInvoker{}
	p.SetLambdaInvoker(inv)

	httpBodies := make(chan []byte, 2)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		httpBodies <- body
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	subscribeEndpoint(t, p, topicARN, "lambda", "arn:aws:lambda:us-east-1:000000000000:function:worker", nil)
	subscribeEndpoint(t, p, topicARN, "http", srv.URL, nil)

	attrs := map[string]notification.MessageAttribute{
		"env": {DataType: "String", StringValue: "prod"},
	}

	require.NoError(t, p.InternalPublish(context.Background(), topicARN, "same message", attrs))
	require.Eventually(t, func() bool { return len(inv.snapshot()) == 1 }, 2*time.Second, 10*time.Millisecond)
	asyncHTTP := <-httpBodies

	require.NoError(t, p.InternalPublishSync(context.Background(), topicARN, "same message", attrs))
	require.Len(t, inv.snapshot(), 2)
	syncHTTP := <-httpBodies

	asyncLambda, err := normalizeLambdaPayload(inv.snapshot()[0].payload)
	require.NoError(t, err)
	syncLambda, err := normalizeLambdaPayload(inv.snapshot()[1].payload)
	require.NoError(t, err)
	require.Equal(t, asyncLambda, syncLambda)

	asyncHTTPDoc, err := normalizeJSONDoc(asyncHTTP)
	require.NoError(t, err)
	syncHTTPDoc, err := normalizeJSONDoc(syncHTTP)
	require.NoError(t, err)
	require.Equal(t, asyncHTTPDoc, syncHTTPDoc)
}

func normalizeLambdaPayload(payload []byte) (map[string]any, error) {
	var doc map[string]any
	if err := json.Unmarshal(payload, &doc); err != nil {
		return nil, err
	}
	records, _ := doc["Records"].([]any)
	for _, raw := range records {
		rec, _ := raw.(map[string]any)
		sns, _ := rec["Sns"].(map[string]any)
		if sns != nil {
			delete(sns, "MessageId")
			delete(sns, "Timestamp")
		}
	}
	return doc, nil
}

func normalizeJSONDoc(body []byte) (map[string]any, error) {
	var doc map[string]any
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, err
	}
	delete(doc, "MessageId")
	delete(doc, "Timestamp")
	return doc, nil
}

func TestInternalPublishSyncJoinsDeliveryErrorsAndContinues(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()
	topicARN := createTopic(t, routes, map[string]any{"Name": "errors"})

	lambdaErr := errors.New("lambda exploded")
	inv := &recordingLambdaInvoker{
		onInvoke: func(context.Context, string, []byte) ([]byte, error) {
			return nil, lambdaErr
		},
	}
	p.SetLambdaInvoker(inv)
	subscribeEndpoint(t, p, topicARN, "lambda", "arn:aws:lambda:us-east-1:000000000000:function:worker", nil)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	subscribeEndpoint(t, p, topicARN, "http", srv.URL, nil)
	srv.Close() // connection refused -> HTTP delivery error too

	err := p.InternalPublishRawSync(context.Background(), topicARN, "msg")
	require.Error(t, err)
	require.ErrorIs(t, err, lambdaErr)
	require.Contains(t, err.Error(), "lambda delivery")
	require.Contains(t, err.Error(), "http delivery")
	require.Len(t, inv.snapshot(), 1, "lambda delivery must still be attempted")
}

func TestInternalPublishRawSyncRespectsContextCancellation(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()
	topicARN := createTopic(t, routes, map[string]any{"Name": "cancel"})

	entered := make(chan struct{})
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer srv.Close()
	defer close(release)
	subscribeEndpoint(t, p, topicARN, "http", srv.URL, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- p.InternalPublishRawSync(ctx, topicARN, "msg")
	}()

	waitSignal(t, entered, "http delivery start")
	cancel()

	select {
	case err := <-done:
		require.Error(t, err)
		require.True(t, errors.Is(err, context.Canceled), "error = %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("sync publish ignored context cancellation")
	}
}

func TestInternalPublishRawSyncWaitsForDeliveryIgnoringContext(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()
	topicARN := createTopic(t, routes, map[string]any{"Name": "cancel-lambda"})

	deliveryErr := errors.New("lambda delivery failed")
	entered := make(chan struct{})
	release := make(chan struct{})
	released := false
	inv := &recordingLambdaInvoker{
		onInvoke: func(context.Context, string, []byte) ([]byte, error) {
			close(entered)
			<-release
			return nil, deliveryErr
		},
	}
	p.SetLambdaInvoker(inv)
	subscribeEndpoint(t, p, topicARN, "lambda", "arn:aws:lambda:us-east-1:000000000000:function:worker", nil)
	defer func() {
		if !released {
			close(release)
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- p.InternalPublishRawSync(ctx, topicARN, "msg")
	}()

	waitSignal(t, entered, "lambda invocation start")
	cancel()
	assertNotReturned(t, done)

	close(release)
	released = true

	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorIs(t, err, deliveryErr)
		require.Contains(t, err.Error(), "lambda delivery")
	case <-time.After(2 * time.Second):
		t.Fatal("sync publish did not settle after lambda release")
	}
	require.Len(t, inv.snapshot(), 1, "lambda delivery must finish before sync publish returns")
}

func TestInternalPublishRawSyncRespectsAlreadyCanceledContext(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()
	topicARN := createTopic(t, routes, map[string]any{"Name": "precancel"})

	inv := &recordingLambdaInvoker{}
	p.SetLambdaInvoker(inv)
	subscribeEndpoint(t, p, topicARN, "lambda", "arn:aws:lambda:us-east-1:000000000000:function:worker", nil)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := p.InternalPublishRawSync(ctx, topicARN, "msg")
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, inv.snapshot())
}

type recordingSQSSender struct {
	mu      sync.Mutex
	body    string
	queue   string
	attrs   map[string]notification.SQSMessageAttribute
	src     notification.SQSSourceContext
	sendErr error
}

func (r *recordingSQSSender) InternalSend(ctx context.Context, queueARNorURL string, body string, attrs map[string]notification.SQSMessageAttribute, src notification.SQSSourceContext) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.body = body
	r.queue = queueARNorURL
	r.attrs = attrs
	r.src = src
	return r.sendErr
}

func TestInternalPublishSyncDeliversSQSAndReportsError(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()
	topicARN := createTopic(t, routes, map[string]any{"Name": "sync-sqs"})

	const queueARN = "arn:aws:sqs:us-east-1:000000000000:q"
	subscribeEndpoint(t, p, topicARN, "sqs", queueARN, nil)

	sender := &recordingSQSSender{sendErr: errors.New("sqs down")}
	p.SetSQSSender(sender)

	err := p.InternalPublishRawSync(context.Background(), topicARN, "to sqs")
	require.Error(t, err)
	require.Contains(t, err.Error(), "sqs delivery")
	sender.mu.Lock()
	require.Equal(t, queueARN, sender.queue)
	require.Contains(t, sender.body, "to sqs")
	require.Equal(t, "sns.amazonaws.com", sender.src.ServicePrincipal)
	sender.mu.Unlock()
}
