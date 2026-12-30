package events

import (
	"context"
	"strings"
	"sync"
	"testing"

	"jaiscloud/internal/aws/provider/events/targets"
	"jaiscloud/internal/aws/provider/queue"
	ev "jaiscloud/internal/events"
	"jaiscloud/internal/store"
)

type captureQueueSend struct {
	mu   sync.Mutex
	srcs []queue.SourceContext
	body string
}

func (c *captureQueueSend) InternalSend(_ context.Context, _, body string, _ map[string]queue.MessageAttribute, src queue.SourceContext) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.srcs = append(c.srcs, src)
	c.body = body
	return nil
}

func (c *captureQueueSend) contexts() []queue.SourceContext {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]queue.SourceContext(nil), c.srcs...)
}

func TestReplayDeliversThroughRuleWithRuleSourceArn(t *testing.T) {
	ctx := context.Background()
	p := New(store.NewMemoryResourceStore(), nil, ev.NewEventBus())
	capture := &captureQueueSend{}
	p.SetTargetDispatcher(targets.New(capture, nil, nil, nil, nil))

	ruleARN := "arn:aws:events:us-east-1:000000000000:rule/replay-rule"
	ruleNR := ebRequest(map[string]any{
		"Name":         "replay-rule",
		"EventPattern": `{"source":["app.orders"]}`,
	})
	ruleNR.ResourceID = func(_, name string) string {
		return "arn:aws:events:us-east-1:000000000000:rule/" + name
	}
	if _, err := p.PutRule(ctx, ruleNR); err != nil {
		t.Fatalf("PutRule: %v", err)
	}
	queueARN := "arn:aws:sqs:us-east-1:000000000000:replay-target"
	if _, err := p.PutTargets(ctx, ebRequest(map[string]any{
		"Rule": "replay-rule",
		"Targets": []any{map[string]any{
			"Id": "t1", "Arn": queueARN,
		}},
	})); err != nil {
		t.Fatalf("PutTargets: %v", err)
	}

	key := archiveKey("000000000000", "us-east-1", "orders-archive")
	p.archiveMu.Lock()
	p.archiveEvents[key] = []map[string]any{{
		"version":     "0",
		"id":          "evt-1",
		"source":      "app.orders",
		"detail-type": "OrderPlaced",
		"detail":      map[string]any{"id": "order-1"},
		"account":     "000000000000",
		"region":      "us-east-1",
		"time":        "2026-12-15T12:00:00Z",
	}}
	p.archiveMu.Unlock()

	p.replayArchive(ctx, "replay-1", key, "arn:aws:events:us-east-1:000000000000:event-bus/default")
	srcs := capture.contexts()
	if len(srcs) != 1 {
		t.Fatalf("target deliveries = %d, want 1", len(srcs))
	}
	if srcs[0].SourceArn != ruleARN || srcs[0].SourceAccount != "000000000000" || srcs[0].ServicePrincipal != "events.amazonaws.com" {
		t.Fatalf("replay target source context = %+v, want rule %s", srcs[0], ruleARN)
	}
	if !strings.Contains(capture.body, `"replay-name":"replay-1"`) {
		t.Fatalf("replayed payload missing replay-name: %s", capture.body)
	}
	p.archiveMu.Lock()
	archiveLen := len(p.archiveEvents[key])
	p.archiveMu.Unlock()
	if archiveLen != 1 {
		t.Fatalf("replayed event was re-archived (%d entries)", archiveLen)
	}
}
