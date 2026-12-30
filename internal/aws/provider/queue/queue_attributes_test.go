package queue_test

import (
	"context"
	"reflect"
	"testing"
	"time"

	"jaiscloud/internal/aws/provider/queue"
	sqsstore "jaiscloud/internal/aws/store/sqs"
	"jaiscloud/internal/events"
	"jaiscloud/internal/store"
)

// countingMessageStore records how often the queue's messages are counted.
type countingMessageStore struct {
	sqsstore.SQSMessageStore
	counts int
}

func (s *countingMessageStore) GetApproximateCounts(ctx context.Context, account, region, queueURL string, now time.Time) (int, int, int, error) {
	s.counts++
	return s.SQSMessageStore.GetApproximateCounts(ctx, account, region, queueURL, now)
}

func TestGetQueueAttributes_CountsOnlyWhenRequested(t *testing.T) {
	ms := &countingMessageStore{SQSMessageStore: sqsstore.NewMemoryMessageStore()}
	p := queue.New(store.NewMemoryResourceStore(), ms, events.NewEventBus())
	routes := p.Routes()
	ctx := context.Background()
	url := createQueue(t, p, testQueueName)
	if _, err := routes["Queue.SendMessage"](ctx, nr(map[string]any{"QueueUrl": url, "MessageBody": "hi"})); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}

	const arn = "arn:aws:sqs:us-east-1:000000000000:" + testQueueName
	tests := []struct {
		name      string
		requested any // nil omits AttributeNames
		counted   bool
		want      map[string]string // nil skips the exact comparison
		wantErr   bool
	}{
		{name: "omitted", want: map[string]string{}},
		{name: "empty", requested: []any{}, want: map[string]string{}},
		{name: "queue arn", requested: []any{"QueueArn"}, want: map[string]string{"QueueArn": arn}},
		{name: "config only", requested: []string{"QueueArn", "VisibilityTimeout"},
			want: map[string]string{"QueueArn": arn, "VisibilityTimeout": "30"}},
		{name: "unset policy", requested: []any{"Policy"}, want: map[string]string{}},
		{name: "unknown name", requested: []any{"Bogus"}, wantErr: true},
		{name: "all", requested: []any{"All"}, counted: true},
		{name: "visible", requested: []any{"ApproximateNumberOfMessages"}, counted: true,
			want: map[string]string{"ApproximateNumberOfMessages": "1"}},
		{name: "not visible", requested: []any{"ApproximateNumberOfMessagesNotVisible"}, counted: true,
			want: map[string]string{"ApproximateNumberOfMessagesNotVisible": "0"}},
		{name: "delayed", requested: []any{"ApproximateNumberOfMessagesDelayed"}, counted: true,
			want: map[string]string{"ApproximateNumberOfMessagesDelayed": "0"}},
		{name: "config and count", requested: []any{"QueueArn", "ApproximateNumberOfMessages"}, counted: true,
			want: map[string]string{"QueueArn": arn, "ApproximateNumberOfMessages": "1"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			params := map[string]any{"QueueUrl": url}
			if tc.requested != nil {
				params["AttributeNames"] = tc.requested
			}
			ms.counts = 0
			resp, err := routes["Queue.GetQueueAttributes"](ctx, nr(params))

			wantCounts := 0
			if tc.counted {
				wantCounts = 1
			}
			if ms.counts != wantCounts {
				t.Errorf("GetApproximateCounts calls = %d, want %d", ms.counts, wantCounts)
			}
			if tc.wantErr {
				if err == nil {
					t.Fatal("expected an error")
				}
				return
			}
			if err != nil {
				t.Fatalf("GetQueueAttributes: %v", err)
			}
			if tc.want != nil && !reflect.DeepEqual(resp.Data["Attributes"], tc.want) {
				t.Errorf("Attributes = %v, want %v", resp.Data["Attributes"], tc.want)
			}
		})
	}
}

// An empty string clears an optional attribute. Terraform waits for the
// attribute to disappear when it destroys the matching policy resource.
func TestSetQueueAttributes_EmptyValueRemovesAttribute(t *testing.T) {
	values := map[string]string{
		"Policy":             `{"Version":"2012-10-17","Statement":[]}`,
		"RedrivePolicy":      `{"deadLetterTargetArn":"arn:aws:sqs:us-east-1:000000000000:dlq","maxReceiveCount":3}`,
		"RedriveAllowPolicy": `{"redrivePermission":"allowAll"}`,
		"KmsMasterKeyId":     "alias/aws/sqs",
	}
	for attr, value := range values {
		for _, setAt := range []string{"create", "set"} {
			t.Run(attr+"/"+setAt, func(t *testing.T) {
				p, _, _ := setup(t)
				routes := p.Routes()
				ctx := context.Background()
				call := func(action string, params map[string]any) map[string]any {
					t.Helper()
					resp, err := routes[action](ctx, nr(params))
					if err != nil {
						t.Fatalf("%s: %v", action, err)
					}
					return resp.Data
				}
				get := func(name string) map[string]string {
					t.Helper()
					return call("Queue.GetQueueAttributes", map[string]any{
						"QueueUrl": testQueueURL, "AttributeNames": []any{name},
					})["Attributes"].(map[string]string)
				}
				set := func(v string) {
					t.Helper()
					call("Queue.SetQueueAttributes", map[string]any{
						"QueueUrl": testQueueURL, "Attributes": map[string]any{attr: v},
					})
				}

				create := map[string]any{"QueueName": testQueueName}
				if setAt == "create" {
					create["Attributes"] = map[string]any{attr: value}
				}
				call("Queue.CreateQueue", create)
				if setAt == "set" {
					set(value)
				}
				if got := get(attr)[attr]; got != value {
					t.Fatalf("before clearing: %s = %q, want %q", attr, got, value)
				}

				set("")
				for _, name := range []string{attr, "All"} {
					if got, ok := get(name)[attr]; ok {
						t.Errorf("after clearing, %s request still returns %s = %q", name, attr, got)
					}
				}
				if attr == "KmsMasterKeyId" {
					if got := get("SqsManagedSseEnabled")["SqsManagedSseEnabled"]; got != "true" {
						t.Errorf("SqsManagedSseEnabled = %q, want true", got)
					}
				}
			})
		}
	}
}
