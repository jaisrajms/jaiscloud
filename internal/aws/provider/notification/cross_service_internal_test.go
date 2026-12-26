package notification

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"jaiscloud/internal/aws/store/sqs"
	"jaiscloud/internal/events"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/require"
)

type blockingHTTPTransport struct {
	entered  chan struct{}
	release  chan struct{}
	err      error
	finished atomic.Bool
}

func (b *blockingHTTPTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	close(b.entered)
	<-b.release
	defer b.finished.Store(true)
	if b.err != nil {
		return nil, b.err
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader("")),
		Header:     make(http.Header),
		Request:    req,
	}, nil
}

func TestInternalPublishRawSyncWaitsForHTTPTransportIgnoringContext(t *testing.T) {
	ctx := context.Background()
	rs := store.NewMemoryResourceStore()
	p := New(rs, sqs.NewMemoryMessageStore(), events.NewEventBus())

	deliveryErr := errors.New("http transport failed")
	transport := &blockingHTTPTransport{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		err:     deliveryErr,
	}
	p.httpClient = &http.Client{Transport: transport}

	const (
		account = "000000000000"
		region  = "us-east-1"
		topic   = "arn:aws:sns:us-east-1:000000000000:http-cancel"
		subArn  = "arn:aws:sns:us-east-1:000000000000:http-cancel:sub"
	)
	sd := subscriptionData{
		SubscriptionArn: subArn,
		TopicArn:        topic,
		Protocol:        "http",
		Endpoint:        "http://sns-subscriber.invalid/hook",
		Owner:           account,
		Attributes:      map[string]string{},
		Confirmed:       true,
	}
	require.NoError(t, saveEntry(ctx, rs, account, region, "sns_subscriptions", subArn, sd))

	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- p.InternalPublishRawSync(runCtx, topic, "msg")
	}()

	select {
	case <-transport.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for HTTP delivery start")
	}
	cancel()

	released := false
	defer func() {
		if !released {
			close(transport.release)
		}
	}()
	select {
	case err := <-done:
		t.Fatalf("publish returned before HTTP transport settled (err=%v)", err)
	case <-time.After(50 * time.Millisecond):
	}
	require.False(t, transport.finished.Load(), "HTTP transport still running before release")

	close(transport.release)
	released = true

	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorIs(t, err, deliveryErr)
		require.Contains(t, err.Error(), "http delivery")
	case <-time.After(2 * time.Second):
		t.Fatal("sync publish did not settle after HTTP transport release")
	}
	require.True(t, transport.finished.Load(), "HTTP transport must finish before sync publish returns")
}
