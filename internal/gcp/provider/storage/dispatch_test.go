package storage

import (
	"context"
	"errors"
	"testing"
	"time"

	"jaiscloud/internal/gcp/eventing"
	"jaiscloud/internal/gcp/store/gcs"
	"jaiscloud/internal/gcp/wire"
)

// recordingStorageDispatcher captures events handed to the functions delivery
// engine.
type recordingStorageDispatcher struct{ events []eventing.Event }

func (r *recordingStorageDispatcher) DispatchEvent(_ context.Context, ev eventing.Event) {
	r.events = append(r.events, ev)
}

func TestPublishObjectEventDispatchesFunctionEvent(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider()
	rec := &recordingStorageDispatcher{}
	p.SetFunctionDispatcher(rec)

	meta := gcs.ObjectMeta{Bucket: "bkt", Name: "obj.txt", Generation: "1"}
	p.publishObjectEvent(ctx, "proj", "bkt", "obj.txt", "OBJECT_FINALIZE", meta, time.Now(), nil)
	p.publishObjectEvent(ctx, "proj", "bkt", "obj.txt", "OBJECT_DELETE", meta, time.Now(), nil)
	// Archive events have no Cloud Functions analogue and must not dispatch.
	p.publishObjectEvent(ctx, "proj", "bkt", "obj.txt", "OBJECT_ARCHIVE", meta, time.Now(), nil)

	if len(rec.events) != 2 {
		t.Fatalf("expected finalize+delete dispatches, got %d: %+v", len(rec.events), rec.events)
	}
	fin := rec.events[0]
	if fin.EventType != eventing.TypeStorageFinalize || fin.Source != eventing.SourceStorage {
		t.Fatalf("finalize event = %+v", fin)
	}
	if fin.Resource != "projects/_/buckets/bkt" {
		t.Errorf("resource = %q", fin.Resource)
	}
	if fin.Attributes["bucketId"] != "bkt" || fin.Attributes["objectId"] != "obj.txt" {
		t.Errorf("attributes = %+v", fin.Attributes)
	}
	if rec.events[1].EventType != eventing.TypeStorageDelete {
		t.Errorf("second event = %+v", rec.events[1])
	}
}

// errorStorageDispatcher implements the DispatchEventErr extension.
type errorStorageDispatcher struct {
	err    error
	events []eventing.Event
}

func (d *errorStorageDispatcher) DispatchEvent(_ context.Context, ev eventing.Event) {
	d.events = append(d.events, ev)
}

func (d *errorStorageDispatcher) DispatchEventErr(_ context.Context, ev eventing.Event) error {
	d.events = append(d.events, ev)
	return d.err
}

func TestObjectsInsertPropagatesDispatchError(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider()
	createBucket(t, p, "bkt")
	boom := errors.New("storage event dispatch failed")
	disp := &errorStorageDispatcher{err: boom}
	p.SetFunctionDispatcher(disp)

	nr := bucketParams()
	nr.Params["bucket"] = "bkt"
	nr.Params["object"] = "obj.txt"
	nr.Params[wire.MediaKey] = []byte("hello")
	resp, err := p.ObjectsInsert(ctx, nr)
	if !errors.Is(err, boom) {
		t.Fatalf("ObjectsInsert err = %v, want %v", err, boom)
	}
	if resp != nil {
		t.Fatalf("ObjectsInsert response = %v, want nil on dispatch failure", resp)
	}
	if len(disp.events) != 1 || disp.events[0].EventType != eventing.TypeStorageFinalize {
		t.Fatalf("dispatched = %+v, want one finalize", disp.events)
	}
	// The object write is durable even though the originating request reports
	// the downstream dispatch failure.
	if _, err := p.objects.GetObjectMeta(ctx, "bkt", "obj.txt"); err != nil {
		t.Fatalf("object not durable after dispatch failure: %v", err)
	}
}

// errorNotifPublisher makes every notification delivery fail.
type errorNotifPublisher struct{ err error }

func (p errorNotifPublisher) PublishEvent(context.Context, string, string, []byte, map[string]string) (string, error) {
	return "", p.err
}

func (p errorNotifPublisher) TopicExists(context.Context, string, string) (bool, error) {
	return true, nil
}

func TestNotificationPublisherErrorPropagates(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider()
	createBucket(t, p, "bkt")
	boom := errors.New("notification publish failed")
	p.SetEventPublisher(errorNotifPublisher{err: boom})
	addNotification(t, p, "bkt", map[string]any{
		"topic":          "projects/proj/topics/events",
		"payload_format": "JSON_API_V1",
	})
	meta := gcs.ObjectMeta{Bucket: "bkt", Name: "obj.txt", Generation: "1"}
	if err := p.publishObjectEvent(ctx, "proj", "bkt", "obj.txt", "OBJECT_FINALIZE", meta, time.Now(), nil); !errors.Is(err, boom) {
		t.Fatalf("publishObjectEvent err = %v, want %v", err, boom)
	}
}
