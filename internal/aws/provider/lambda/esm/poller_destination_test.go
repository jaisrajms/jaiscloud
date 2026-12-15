package esm

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/aws/store/stream"
	"jaiscloud/internal/store"
)

type ddbStreamStore struct {
	mu      sync.Mutex
	served  bool
	records []stream.Record
}

func (s *ddbStreamStore) GetStreamInfo(context.Context, string) (stream.StreamInfo, bool, error) {
	return stream.StreamInfo{Enabled: true}, true, nil
}

func (s *ddbStreamStore) GetRecords(context.Context, string, int) ([]stream.Record, int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.served {
		return nil, 0, nil
	}
	s.served = true
	return s.records, len(s.records), nil
}

type destinationCapture struct {
	mu     sync.Mutex
	bodies []string
	ch     chan struct{}
}

func (d *destinationCapture) InternalSend(_ context.Context, _ string, body string, _ map[string]SQSMessageAttribute, _ SQSSourceContext) error {
	d.mu.Lock()
	d.bodies = append(d.bodies, body)
	d.mu.Unlock()
	select {
	case d.ch <- struct{}{}:
	default:
	}
	return nil
}

func (d *destinationCapture) last() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.bodies) == 0 {
		return ""
	}
	return d.bodies[len(d.bodies)-1]
}

type resultInvoker struct {
	payload []byte
	err     error
}

func (r *resultInvoker) InvokeInternal(context.Context, string, []byte) ([]byte, error) {
	return r.payload, r.err
}

func runDDBDestinationTest(t *testing.T, inv *resultInvoker) string {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rs := store.NewMemoryResourceStore()
	streams := &ddbStreamStore{records: []stream.Record{{SequenceNumber: 1, EventID: "e1", EventName: "INSERT"}}}
	dest := &destinationCapture{ch: make(chan struct{}, 2)}
	p := New(ctx, rs, inv, &fakeQueue{}, streams, slog.New(slog.NewTextHandler(discard{}, nil)))
	p.SetSQSSender(dest)
	mapping := EventSourceMapping{
		UUID: "ddb-1", FunctionName: "fn", FunctionArn: "arn:aws:lambda:us-east-1:000000000000:function:fn",
		EventSourceArn: "arn:aws:dynamodb:us-east-1:000000000000:table/tbl/stream/2024", TableName: "tbl",
		State: ESMStateEnabled, Enabled: true, SourceType: ESMSourceDynamoDBStreams, BatchSize: 10,
		Cloud: "aws", Region: "us-east-1", AccountID: "000000000000",
		DestinationConfig: DestinationConfig{
			OnSuccess: DestinationDetail{Destination: "arn:aws:sqs:us-east-1:000000000000:ok"},
			OnFailure: DestinationDetail{Destination: "arn:aws:sqs:us-east-1:000000000000:fail"},
		},
	}
	if err := p.persistESM(ctx, mapping); err != nil {
		t.Fatal(err)
	}
	pollCtx, stop := context.WithCancel(ctx)
	defer stop()
	go p.runDynamoDBStreamsPoller(&esmPoller{uuid: mapping.UUID, ctx: pollCtx, cancel: stop}, mapping)
	select {
	case <-dest.ch:
		return dest.last()
	case <-time.After(3 * time.Second): //nolint:clock test deadline is real elapsed time
		t.Fatal("DynamoDB Streams poller did not deliver destination event")
		return ""
	}
}

func TestDynamoDBStreamsPollerDeliversSuccessAndFailureDestinations(t *testing.T) {
	body := runDDBDestinationTest(t, &resultInvoker{payload: []byte(`{"ok":1}`)})
	if body == "" || !contains(body, `"condition":"Success"`) || contains(body, "RetryAttemptsExhausted") {
		t.Fatalf("DDB success destination body = %s", body)
	}
	body = runDDBDestinationTest(t, &resultInvoker{err: errors.New("boom")})
	if body == "" || !contains(body, "RetryAttemptsExhausted") || contains(body, `"condition":"Success"`) {
		t.Fatalf("DDB failure destination body = %s", body)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
