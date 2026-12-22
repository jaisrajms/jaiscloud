package table

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"

	dynamostore "jaiscloud/internal/aws/store/dynamodb"
	streamstore "jaiscloud/internal/aws/store/stream"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

func TestVirtualTTLAuthorityIntegration(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(clock.UninstallVirtualClockForTesting)
	a := authority.New(authority.Config{
		WorldID: "world-ttl", Epoch: "E1", StartTime: base,
		Bindings: map[string]authority.Binding{"tok": {WorldID: "world-ttl", ParticipantID: "p1"}},
		Limits:   authority.Limits{AckTimeoutMs: 5000},
	})
	srv := httptest.NewServer(authority.NewServer(a).Handler())
	t.Cleanup(srv.Close)
	c, err := virtualtime.NewClient(virtualtime.Config{
		SourceURL: srv.URL, WorldID: "world-ttl", ParticipantID: "p1", Token: "tok", AllowInsecureLoopback: true,
	}, virtualtime.WithHTTPClient(srv.Client()),
		virtualtime.WithSleep(func(context.Context, time.Duration) error { return nil }),
		virtualtime.WithRNG(func() float64 { return 0 }))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if _, err := c.Owner().InstallVirtualClock(); err != nil {
		t.Fatalf("InstallVirtualClock: %v", err)
	}
	t.Cleanup(c.Owner().UninstallVirtualClockForTesting)
	if err := c.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	res := store.NewMemoryResourceStore()
	items := dynamostore.NewMemoryDynamoDBItemStore()
	streams := streamstore.NewMemoryStreamStore()
	streams.Enable("orders", "arn:aws:dynamodb:us-east-1:000000000000:table/orders/stream/1")
	ts := tableSchema{TableName: "orders", TableStatus: "ACTIVE", TTLSpec: &TTLSpecification{AttributeName: "expiry", Enabled: true}, StreamEnabled: true}
	data, _ := json.Marshal(ts)
	_ = res.Create(context.Background(), "000000000000", "us-east-1", store.ResourceEntry{Type: "dynamodb_tables", ID: "orders", Data: data})
	item := map[string]any{"id": map[string]any{"S": "a"}, "expiry": map[string]any{"N": formatInt(base.Add(20 * time.Second).Unix())}} // base+20s
	if _, err := items.PutItem(context.Background(), "000000000000", "us-east-1", "orders", dynamostore.MemoryItemPKHash(item), item, dynamostore.ConditionSpec{}); err != nil {
		t.Fatalf("put: %v", err)
	}
	w := NewTTLWorker(res, items, streams, "aws", "us-east-1", "000000000000", time.Hour)
	w.SetVirtualTimer(c)
	pending := c.PendingTimers()
	if len(pending) != 1 || pending[0].OwnerID != "aws-dynamodb-ttl" {
		t.Fatalf("pending timers = %+v", pending)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, w.HandleVirtualWake) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("client Run did not stop")
		}
	})
	slot := base.Add(20 * time.Second)
	adv, aerr := a.ControlAdvance(slot)
	if aerr != nil {
		t.Fatalf("ControlAdvance: %v", aerr)
	}
	if adv.Incomplete || len(adv.Slots) == 0 || adv.Slots[0].Aborted {
		t.Fatalf("advance = %+v", adv)
	}
	left, _, _, _ := items.Scan(context.Background(), "", "", "orders", dynamostore.ScanSpec{})
	if len(left) != 0 {
		t.Fatalf("items left = %d, want 0", len(left))
	}
	records, _ := streams.GetRecords("orders", -1)
	if len(records) != 1 || !records[0].ApproximateCreationDateTime.Equal(slot) {
		t.Fatalf("stream records = %+v, want REMOVE at %v", records, slot)
	}
	if c.Boundary().Poisoned() || !c.Boundary().Quiescent() {
		t.Fatalf("boundary poisoned=%v quiescent=%v", c.Boundary().Poisoned(), c.Boundary().Quiescent())
	}
}
