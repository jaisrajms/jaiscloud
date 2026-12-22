package pubsub

import (
	"context"
	"errors"
	"testing"

	"jaiscloud/internal/gcp/eventing"
)

// recordingDispatcher captures events handed to the functions delivery engine.
type recordingDispatcher struct{ events []eventing.Event }

func (r *recordingDispatcher) DispatchEvent(_ context.Context, ev eventing.Event) {
	r.events = append(r.events, ev)
}

func TestTopicPublishDispatchesFunctionEvent(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider()
	rec := &recordingDispatcher{}
	p.SetFunctionDispatcher(rec)

	if _, err := p.TopicCreate(ctx, newNR(map[string]any{"name": "topics/events"})); err != nil {
		t.Fatalf("topic create: %v", err)
	}
	if _, err := p.TopicPublish(ctx, newNR(map[string]any{
		"name": "topics/events",
		"body": map[string]any{"messages": []any{
			map[string]any{"data": "aGVsbG8=", "attributes": map[string]any{"k": "v"}},
		}},
	})); err != nil {
		t.Fatalf("publish: %v", err)
	}

	if len(rec.events) != 1 {
		t.Fatalf("expected 1 dispatched event, got %d", len(rec.events))
	}
	ev := rec.events[0]
	if ev.EventType != eventing.TypePubSubPublish || ev.Source != eventing.SourcePubSub {
		t.Fatalf("event = %+v", ev)
	}
	if ev.Resource != "projects/proj/topics/events" {
		t.Errorf("resource = %q", ev.Resource)
	}
	if string(ev.Data) != "hello" {
		t.Errorf("data = %q, want hello", ev.Data)
	}
	if ev.Attributes["k"] != "v" || ev.EventID == "" {
		t.Errorf("attributes/id = %+v / %q", ev.Attributes, ev.EventID)
	}
}

func TestPublishEventDispatchesFunctionEvent(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider()
	rec := &recordingDispatcher{}
	p.SetFunctionDispatcher(rec)

	if _, err := p.TopicCreate(ctx, newNR(map[string]any{"name": "topics/events"})); err != nil {
		t.Fatalf("topic create: %v", err)
	}
	// No dispatcher nil-ness, no subscriptions required.
	if _, err := p.PublishEvent(ctx, "proj", "projects/proj/topics/events", []byte("payload"), map[string]string{"a": "b"}); err != nil {
		t.Fatalf("publish event: %v", err)
	}
	if len(rec.events) != 1 || string(rec.events[0].Data) != "payload" {
		t.Fatalf("dispatched = %+v", rec.events)
	}
}

// errorDispatcher implements the Eventarc-style DispatchEventErr extension.
type errorDispatcher struct {
	err    error
	events []eventing.Event
}

func (d *errorDispatcher) DispatchEvent(_ context.Context, ev eventing.Event) {
	d.events = append(d.events, ev)
}

func (d *errorDispatcher) DispatchEventErr(_ context.Context, ev eventing.Event) error {
	d.events = append(d.events, ev)
	return d.err
}

func TestTopicPublishPropagatesDispatchError(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider()
	boom := errors.New("delivery timer registration failed")
	disp := &errorDispatcher{err: boom}
	p.SetFunctionDispatcher(disp)

	if _, err := p.TopicCreate(ctx, newNR(map[string]any{"name": "topics/events"})); err != nil {
		t.Fatalf("topic create: %v", err)
	}
	resp, err := p.TopicPublish(ctx, newNR(map[string]any{
		"name": "topics/events",
		"body": map[string]any{"messages": []any{
			map[string]any{"data": "aGVsbG8="},
			map[string]any{"data": "d29ybGQ="},
		}},
	}))
	if !errors.Is(err, boom) {
		t.Fatalf("TopicPublish err = %v, want %v", err, boom)
	}
	if resp != nil {
		t.Fatalf("TopicPublish response = %v, want nil on dispatch failure", resp)
	}
	if len(disp.events) != 2 {
		t.Fatalf("dispatched events = %d, want both messages attempted", len(disp.events))
	}
}

func TestPublishEventPropagatesDispatchError(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider()
	boom := errors.New("delivery failed")
	disp := &errorDispatcher{err: boom}
	p.SetFunctionDispatcher(disp)

	if _, err := p.TopicCreate(ctx, newNR(map[string]any{"name": "topics/events"})); err != nil {
		t.Fatalf("topic create: %v", err)
	}
	id, err := p.PublishEvent(ctx, "proj", "projects/proj/topics/events", []byte("payload"), nil)
	if !errors.Is(err, boom) {
		t.Fatalf("PublishEvent err = %v, want %v", err, boom)
	}
	if id != "" {
		t.Fatalf("PublishEvent id = %q, want empty on error", id)
	}
	if len(disp.events) != 1 || string(disp.events[0].Data) != "payload" {
		t.Fatalf("dispatched = %+v", disp.events)
	}
}
