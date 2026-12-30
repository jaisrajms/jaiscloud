package sqs_test

import (
	"context"
	"strings"
	"testing"
	"time"

	sqsstore "jaiscloud/internal/aws/store/sqs"
)

func TestMemorySQSStoreRestoresPostgresRowArrays(t *testing.T) {
	body := `{
	  "messages": [{
	    "account_id":"000000000000","region":"us-east-1","queue_url":"http://q/orders",
	    "id":"m1","receipt_handle":"rh","body":"hello","md5_of_body":"md5",
	    "msg_attributes":"e30=","group_id":"g","dedup_id":"d1","sequence_number":"00000000000000000007",
	    "visible_at":"2026-01-01T00:00:10Z","sent_at":"2026-01-01T00:00:00Z","delay_until":"2026-01-01T00:00:05Z",
	    "receive_count":2,"first_received_at":"2026-01-01T00:00:01Z"
	  }],
	  "dedup": [{
	    "account_id":"000000000000","region":"us-east-1",
	    "dedup_key":"000000000000:us-east-1:http://q/orders:g:d1",
	    "message_id":"m1","expires_at":"2099-01-01T00:05:00Z"
	  }]
	}`
	ctx := context.Background()
	now := time.Date(2026, 1, 1, 0, 1, 0, 0, time.UTC)

	// Direct memory store.
	direct := sqsstore.NewMemoryMessageStore()
	if err := direct.Restore(ctx, strings.NewReader(body)); err != nil {
		t.Fatalf("direct Restore: %v", err)
	}
	peeked, _, err := direct.Peek(ctx, "000000000000", "us-east-1", "http://q/orders", 0, 10)
	if err != nil || len(peeked) != 1 {
		t.Fatalf("direct Peek: msgs=%d err=%v", len(peeked), err)
	}
	if peeked[0].MessageID != "m1" || peeked[0].Body != "hello" || peeked[0].GroupID != "g" ||
		peeked[0].DeduplicationID != "d1" || peeked[0].SequenceNumber != "00000000000000000007" ||
		peeked[0].ReceiveCount != 2 || peeked[0].FirstReceivedAt == nil {
		t.Errorf("direct message = %+v", peeked[0])
	}
	msgs, err := direct.Receive(ctx, "000000000000", "us-east-1", "http://q/orders", 10, now)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("direct Receive: msgs=%d err=%v", len(msgs), err)
	}

	// Bundled store, grouped by account/region.
	bundled := sqsstore.NewBundledSQSStore()
	if err := bundled.Restore(ctx, strings.NewReader(body)); err != nil {
		t.Fatalf("bundled Restore: %v", err)
	}
	msgs, err = bundled.Receive(ctx, "000000000000", "us-east-1", "http://q/orders", 10, now)
	if err != nil || len(msgs) != 1 || msgs[0].MessageID != "m1" {
		t.Fatalf("bundled Receive: msgs=%+v err=%v", msgs, err)
	}
	// Restored FIFO dedup entry should reject a duplicate send and return m1.
	_, seq, err := bundled.Send(ctx, "000000000000", "us-east-1", sqsstore.SQSMessage{
		MessageID: "m2", QueueURL: "http://q/orders", Body: "dup",
		GroupID: "g", DeduplicationID: "d1",
	})
	if err != nil {
		t.Fatalf("Send duplicate: %v", err)
	}
	if seq != "" {
		t.Errorf("duplicate send produced sequence %q", seq)
	}
}
