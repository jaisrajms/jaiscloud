package seams_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/aws/provider/notification"
	"jaiscloud/internal/aws/seams"
	sqsstore "jaiscloud/internal/aws/store/sqs"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/events"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

type blockingSNSLambdaInvoker struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	mu      sync.Mutex
	calls   [][]byte
	err     error
}

func (i *blockingSNSLambdaInvoker) InvokeInternal(ctx context.Context, _ string, payload []byte) ([]byte, error) {
	i.once.Do(func() { close(i.entered) })
	select {
	case <-i.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	i.mu.Lock()
	i.calls = append(i.calls, append([]byte(nil), payload...))
	i.mu.Unlock()
	if i.err != nil {
		return nil, i.err
	}
	return nil, nil
}

func (i *blockingSNSLambdaInvoker) payloads() [][]byte {
	i.mu.Lock()
	defer i.mu.Unlock()
	out := make([][]byte, len(i.calls))
	copy(out, i.calls)
	return out
}

func newSNSSeamFixture(t *testing.T) (*seams.Set, *notification.SNSProvider, string, string) {
	t.Helper()
	clock.SetGlobalClock(clock.FixedClock{T: time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	rs := store.NewMemoryResourceStore()
	messages := sqsstore.NewMemoryMessageStore()
	bus := events.NewEventBus()
	notifP := notification.New(rs, messages, bus)
	reg := provider.NewRegistry().Register(notifP)
	prefixOf := func(service string) string {
		if service == "sns" {
			return "Notification"
		}
		return service
	}
	set := seams.NewSet(reg, prefixOf,
		seams.Scope{Account: "000000000000", Region: "us-east-1", Clock: clock.RealClock{}, Port: 4566})

	nr := func(params map[string]any) *model.NormalizedRequest {
		return &model.NormalizedRequest{
			Service: "sns", AccountID: "000000000000", Region: "us-east-1", Clock: clock.RealClock{},
			Params: params, ResourceID: func(_, name string) string { return "arn:aws:sns:us-east-1:000000000000:" + name },
		}
	}
	createResp, err := notifP.Routes()["Notification.CreateTopic"](context.Background(), nr(map[string]any{"Name": "alerts"}))
	if err != nil {
		t.Fatal(err)
	}
	topicARN, _ := createResp.Data["TopicArn"].(string)
	const fnARN = "arn:aws:lambda:us-east-1:000000000000:function:worker"
	if _, err := notifP.Routes()["Notification.Subscribe"](context.Background(), nr(map[string]any{
		"TopicArn": topicARN, "Protocol": "lambda", "Endpoint": fnARN,
	})); err != nil {
		t.Fatal(err)
	}
	return set, notifP, topicARN, fnARN
}

func TestSNSSeamInternalPublishRawSyncWaitsForSubscriberDelivery(t *testing.T) {
	set, notifP, topicARN, _ := newSNSSeamFixture(t)
	inv := &blockingSNSLambdaInvoker{entered: make(chan struct{}), release: make(chan struct{})}
	notifP.SetLambdaInvoker(inv)

	done := make(chan error, 1)
	go func() {
		done <- set.SNS().InternalPublishRawSync(context.Background(), topicARN, "sync alarm")
	}()

	select {
	case <-inv.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("sync publish never started lambda delivery")
	}
	select {
	case err := <-done:
		t.Fatalf("InternalPublishRawSync returned before delivery settled (err=%v)", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(inv.release)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("InternalPublishRawSync: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("InternalPublishRawSync did not return after delivery settled")
	}
	payloads := inv.payloads()
	if len(payloads) != 1 {
		t.Fatalf("lambda invocations = %d, want 1", len(payloads))
	}
	var doc struct {
		Records []struct {
			Sns struct {
				Message string `json:"Message"`
			} `json:"Sns"`
		} `json:"Records"`
	}
	if err := json.Unmarshal(payloads[0], &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Records) != 1 || doc.Records[0].Sns.Message != "sync alarm" {
		t.Fatalf("lambda payload = %s", payloads[0])
	}
}

func TestSNSSeamInternalPublishSyncWaitsAndPreservesAttributes(t *testing.T) {
	set, notifP, topicARN, _ := newSNSSeamFixture(t)
	inv := &blockingSNSLambdaInvoker{entered: make(chan struct{}), release: make(chan struct{})}
	notifP.SetLambdaInvoker(inv)

	done := make(chan error, 1)
	attrs := map[string]notification.MessageAttribute{"env": {DataType: "String", StringValue: "prod"}}
	go func() {
		done <- set.SNS().InternalPublishSync(context.Background(), topicARN, "with attrs", attrs)
	}()

	select {
	case <-inv.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("sync publish never started lambda delivery")
	}
	select {
	case err := <-done:
		t.Fatalf("InternalPublishSync returned before delivery settled (err=%v)", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(inv.release)
	if err := <-done; err != nil {
		t.Fatalf("InternalPublishSync: %v", err)
	}
	payloads := inv.payloads()
	if len(payloads) != 1 {
		t.Fatalf("lambda invocations = %d, want 1", len(payloads))
	}
	var doc struct {
		Records []struct {
			Sns struct {
				Message           string         `json:"Message"`
				MessageAttributes map[string]any `json:"MessageAttributes"`
			} `json:"Sns"`
		} `json:"Records"`
	}
	if err := json.Unmarshal(payloads[0], &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Records) != 1 || doc.Records[0].Sns.Message != "with attrs" {
		t.Fatalf("lambda payload = %s", payloads[0])
	}
	if got := doc.Records[0].Sns.MessageAttributes["env"]; got == nil {
		t.Fatalf("message attributes missing from payload: %s", payloads[0])
	}
}

func TestSNSSeamInternalPublishRawDefaultRemainsAsync(t *testing.T) {
	set, notifP, topicARN, _ := newSNSSeamFixture(t)
	inv := &blockingSNSLambdaInvoker{entered: make(chan struct{}), release: make(chan struct{})}
	notifP.SetLambdaInvoker(inv)

	done := make(chan error, 1)
	go func() {
		done <- set.SNS().InternalPublishRaw(context.Background(), topicARN, "async alarm")
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("InternalPublishRaw: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("async InternalPublishRaw blocked on delivery")
	}
	select {
	case <-inv.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("async publish never started lambda delivery")
	}
	// The async publish returned above while the handler is still blocked.
	close(inv.release)
}

func TestSNSSeamInternalPublishRawSyncReturnsDeliveryErrors(t *testing.T) {
	set, notifP, topicARN, _ := newSNSSeamFixture(t)
	wantErr := errors.New("subscriber exploded")
	inv := &blockingSNSLambdaInvoker{entered: make(chan struct{}), release: make(chan struct{}), err: wantErr}
	close(inv.release)
	notifP.SetLambdaInvoker(inv)

	err := set.SNS().InternalPublishRawSync(context.Background(), topicARN, "boom")
	if !errors.Is(err, wantErr) {
		t.Fatalf("InternalPublishRawSync err = %v, want %v", err, wantErr)
	}
}
