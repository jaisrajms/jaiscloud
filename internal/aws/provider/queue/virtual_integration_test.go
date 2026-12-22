package queue

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	sqsstore "jaiscloud/internal/aws/store/sqs"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/events"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

var queueVirtualBase = time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)

func newQueueVirtualClient(t *testing.T) (*authority.Authority, *virtualtime.Client) {
	t.Helper()
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(clock.UninstallVirtualClockForTesting)
	a := authority.New(authority.Config{
		WorldID:   "world-q",
		Epoch:     "E1",
		StartTime: queueVirtualBase,
		Bindings: map[string]authority.Binding{
			"test-token": {WorldID: "world-q", ParticipantID: "p1"},
		},
		Limits: authority.Limits{AckTimeoutMs: 5000},
	})
	srv := httptest.NewServer(authority.NewServer(a).Handler())
	t.Cleanup(srv.Close)
	c, err := virtualtime.NewClient(virtualtime.Config{
		SourceURL:             srv.URL,
		WorldID:               "world-q",
		ParticipantID:         "p1",
		Token:                 "test-token",
		AllowInsecureLoopback: true,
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
	return a, c
}

func startQueueVirtualRun(t *testing.T, c *virtualtime.Client, handler virtualtime.WakeHandler) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, handler) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("virtual-time client Run did not stop")
		}
	})
}

func TestVirtualQueueIntegrationPropagatesStoreRetentionAndMoveTimers(t *testing.T) {
	resetMoveTasks()
	t.Cleanup(resetMoveTasks)
	a, c := newQueueVirtualClient(t)
	rs := store.NewMemoryResourceStore()
	ms := sqsstore.NewMemoryMessageStore()
	p := New(rs, ms, events.NewEventBus())
	p.SetVirtualTimer(c)
	srcURL := createMoveQueue(t, p, "src")
	dstURL := createMoveQueue(t, p, "dst")
	srcARN := "arn:aws:sqs:us-east-1:000000000000:src"
	dstARN := "arn:aws:sqs:us-east-1:000000000000:dst"
	sendMoveMessage(t, p, srcURL, "one")

	// Retention timer for the sent message is registered through the store.
	foundRetention := false
	for _, tm := range c.PendingTimers() {
		if tm.OwnerID == "aws-sqs-retention" && tm.Kind == "sqs-retention" {
			foundRetention = true
		}
	}
	if !foundRetention {
		t.Fatalf("no aws-sqs-retention timer pending after Send: %+v", c.PendingTimers())
	}

	handle := startMoveTask(t, p, srcARN, dstARN)
	foundMove := false
	for _, tm := range c.PendingTimers() {
		if tm.OwnerID == "aws-sqs-move" && tm.Kind == queueMoveTimerKind {
			foundMove = true
		}
	}
	if !foundMove {
		t.Fatalf("no aws-sqs-move timer pending after StartMessageMoveTask: %+v", c.PendingTimers())
	}

	startQueueVirtualRun(t, c, p.HandleVirtualWake)
	target := queueVirtualBase.Add(200 * time.Millisecond)
	res, err := a.ControlAdvance(target)
	if err != nil {
		t.Fatalf("ControlAdvance: %v", err)
	}
	if res.Incomplete || len(res.Slots) == 0 || res.Slots[0].Aborted {
		t.Fatalf("advance result = %+v", res)
	}
	if got := messageBodies(t, ms, dstURL); len(got) != 1 || got[0] != "one" {
		t.Fatalf("destination messages = %v, want [one]", got)
	}
	if got := messageBodies(t, ms, srcURL); len(got) != 0 {
		t.Fatalf("source messages = %v, want empty", got)
	}
	if c.Boundary().Poisoned() || !c.Boundary().Quiescent() {
		t.Fatalf("boundary poisoned=%v quiescent=%v", c.Boundary().Poisoned(), c.Boundary().Quiescent())
	}
	_ = handle
}

func TestVirtualQueueIntegrationDelayAndVisibilityWakes(t *testing.T) {
	resetMoveTasks()
	t.Cleanup(resetMoveTasks)
	a, c := newQueueVirtualClient(t)
	rs := store.NewMemoryResourceStore()
	ms := sqsstore.NewMemoryMessageStore()
	p := New(rs, ms, events.NewEventBus())
	p.SetVirtualTimer(c)
	url := createMoveQueue(t, p, "delayed")
	if _, err := p.Routes()["Queue.SendMessage"](context.Background(), moveNR(map[string]any{
		"QueueUrl": url, "MessageBody": "later", "DelaySeconds": 5,
	})); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	startQueueVirtualRun(t, c, p.HandleVirtualWake)

	slot := queueVirtualBase.Add(5 * time.Second)
	res, advErr := a.ControlAdvance(slot)
	if advErr != nil {
		t.Fatalf("ControlAdvance: %v", advErr)
	}
	if res.Incomplete || len(res.Slots) == 0 || res.Slots[0].Aborted {
		t.Fatalf("advance result = %+v", res)
	}
	if c.Boundary().Poisoned() || !c.Boundary().Quiescent() {
		t.Fatalf("boundary after delay wake poisoned=%v quiescent=%v", c.Boundary().Poisoned(), c.Boundary().Quiescent())
	}
	recv, err := p.Routes()["Queue.ReceiveMessage"](context.Background(), moveNR(map[string]any{"QueueUrl": url}))
	if err != nil {
		t.Fatalf("ReceiveMessage: %v", err)
	}
	wire := recv.Data["Messages"].([]map[string]any)
	if len(wire) != 1 || wire[0]["Body"] != "later" {
		t.Fatalf("received = %+v, want one later", wire)
	}
	foundVis := false
	for _, tm := range c.PendingTimers() {
		if tm.OwnerID == "aws-sqs-retention" && tm.Kind == "sqs-visibility" {
			foundVis = true
		}
	}
	if !foundVis {
		t.Fatalf("no visibility timer pending after Receive: %+v", c.PendingTimers())
	}
	res2, advErr2 := a.ControlAdvance(slot.Add(30 * time.Second))
	if advErr2 != nil {
		t.Fatalf("ControlAdvance visibility: %v", advErr2)
	}
	if res2.Incomplete || len(res2.Slots) == 0 || res2.Slots[0].Aborted {
		t.Fatalf("visibility advance result = %+v", res2)
	}
	if c.Boundary().Poisoned() || !c.Boundary().Quiescent() {
		t.Fatalf("boundary after visibility wake poisoned=%v quiescent=%v", c.Boundary().Poisoned(), c.Boundary().Quiescent())
	}
	recv2, err := p.Routes()["Queue.ReceiveMessage"](context.Background(), moveNR(map[string]any{"QueueUrl": url}))
	if err != nil {
		t.Fatalf("ReceiveMessage 2: %v", err)
	}
	if got := recv2.Data["Messages"].([]map[string]any); len(got) != 1 || got[0]["Body"] != "later" {
		t.Fatalf("received after visibility expiry = %+v, want one later", got)
	}
}

func TestRealAuthorityMoveTimerReRegistrationUsesFreshKey(t *testing.T) {
	_, c := newQueueVirtualClient(t)
	ctx := context.Background()
	task := &messageMoveTask{
		taskHandle:         "mmt-roundtrip",
		sourceArn:          "arn:aws:sqs:us-east-1:000000000000:src",
		maxNumberPerSecond: 10,
	}
	due := queueVirtualBase.Add(100 * time.Millisecond)
	first, registered, err := queueMoveRegisterState(ctx, c, task, due)
	if err != nil || !registered {
		t.Fatalf("first queueMoveRegisterState registered=%v err=%v", registered, err)
	}
	if _, err := c.CancelTimer(ctx, first.timerID); err != nil {
		t.Fatalf("cancel move timer: %v", err)
	}
	second, registered, err := queueMoveRegisterState(ctx, c, task, due)
	if err != nil || !registered {
		t.Fatalf("re-register queueMoveRegisterState registered=%v err=%v", registered, err)
	}
	if second.timerID != first.timerID {
		t.Fatalf("timer id = %q, want same %q", second.timerID, first.timerID)
	}
	if second.idempotencyKey == first.idempotencyKey {
		t.Fatalf("re-registration reused canceled idempotency key %q", first.idempotencyKey)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || pending[0].TimerID != first.timerID || !pending[0].DueTime.Time.Equal(due) {
		t.Fatalf("pending move timers after round trip = %+v", pending)
	}
	if pending[0].IdempotencyKey != second.idempotencyKey {
		t.Fatalf("pending key = %q, local key = %q", pending[0].IdempotencyKey, second.idempotencyKey)
	}
}
