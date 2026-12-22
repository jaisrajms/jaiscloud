package eventing

import (
	"context"
	"errors"
	"testing"
)

func TestDeterministicEventarcIDs(t *testing.T) {
	if got := EventarcSubscriptionID("us-central1", "trig"); got != "eventarc-us-central1-trig" {
		t.Fatalf("EventarcSubscriptionID = %q", got)
	}
	if got := EventarcTopicID("us-central1", "trig"); got != "eventarc-us-central1-trig" {
		t.Fatalf("EventarcTopicID = %q", got)
	}
}

func TestDispatcherAdaptersAndAliases(t *testing.T) {
	ctx := context.Background()
	ev := Event{Project: "p"}
	errBoom := errors.New("boom")

	// A nil ErrorDispatcherFunc is a no-op for both error entry points.
	var nilFn ErrorDispatcherFunc
	if err := nilFn.DispatchEventErr(ctx, ev); err != nil {
		t.Fatalf("nil ErrorDispatcherFunc.DispatchEventErr = %v", err)
	}
	// Non-nil ErrorDispatcherFunc dispatches through both paths.
	called := 0
	fn := ErrorDispatcherFunc(func(context.Context, Event) error {
		called++
		return errBoom
	})
	if err := fn.DispatchEventContext(ctx, ev); !errors.Is(err, errBoom) {
		t.Fatalf("ErrorDispatcherFunc.DispatchEventContext = %v", err)
	}
	fn.DispatchEvent(ctx, ev)
	if called != 2 {
		t.Fatalf("ErrorDispatcherFunc called %d times, want 2", called)
	}

	// AsErrorDispatcher wraps a context-only dispatcher.
	cd := &contextErrorDispatcher{err: errBoom}
	adapted := AsErrorDispatcher(cd)
	if err := adapted.DispatchEventErr(ctx, ev); !errors.Is(err, errBoom) {
		t.Fatalf("adapted context dispatcher err = %v", err)
	}
	if cd.got != 1 {
		t.Fatalf("context dispatcher calls = %d, want 1", cd.got)
	}

	// DispatchEventContext prefers ContextDispatcher, then ErrorDispatcher,
	// then legacy, and ignores nil.
	if err := DispatchEventContext(ctx, nil, ev); err != nil {
		t.Fatalf("nil DispatchEventContext = %v", err)
	}
	if err := DispatchEventContext(ctx, cd, ev); !errors.Is(err, errBoom) {
		t.Fatalf("DispatchEventContext context err = %v", err)
	}
	if cd.got != 2 {
		t.Fatalf("context dispatcher calls = %d, want 2", cd.got)
	}
	ed := &failingErrorDispatcher{err: errBoom}
	if err := DispatchEventContext(ctx, ed, ev); !errors.Is(err, errBoom) {
		t.Fatalf("DispatchEventContext error err = %v", err)
	}
	legacy := &recordingDispatcher{}
	if err := DispatchEventContext(ctx, legacy, ev); err != nil {
		t.Fatalf("DispatchEventContext legacy err = %v", err)
	}
	if len(legacy.got) != 1 {
		t.Fatalf("legacy calls = %d, want 1", len(legacy.got))
	}
}

func TestFanoutVoidAndContextDispatchAndError(t *testing.T) {
	ctx := context.Background()
	ev := Event{Project: "p"}

	// A nil Fanout's void and context entry points are safe.
	var nilFanout Fanout
	nilFanout.DispatchEvent(ctx, ev)
	if err := nilFanout.DispatchEventContext(ctx, ev); err != nil {
		t.Fatalf("nil Fanout.DispatchEventContext = %v", err)
	}

	// Fanout.DispatchEvent logs and swallows errors while delivering to all.
	errA := errors.New("a failed")
	a := &failingErrorDispatcher{err: errA}
	legacy := &recordingDispatcher{}
	f := Fanout{a, legacy}
	f.DispatchEvent(ctx, ev)
	if len(a.got) != 1 || len(legacy.got) != 1 {
		t.Fatalf("fanout calls = %d/%d, want 1/1", len(a.got), len(legacy.got))
	}

	// Fanout.DispatchEventContext mirrors DispatchEventErr.
	errB := errors.New("b failed")
	b := &failingErrorDispatcher{err: errB}
	f2 := Fanout{a, b}
	if err := f2.DispatchEventContext(ctx, ev); !errors.Is(err, errA) || !errors.Is(err, errB) {
		t.Fatalf("Fanout.DispatchEventContext err = %v", err)
	}
}

func TestEventTypePredicates(t *testing.T) {
	for _, in := range []string{
		TypePubSubPublish,
		"providers/cloud.pubsub/eventTypes/topic.publish",
		TypePubSubPublishCloudEvent,
	} {
		if !IsPubSubEventType(in) {
			t.Errorf("IsPubSubEventType(%q) = false, want true", in)
		}
	}
	if IsPubSubEventType(TypeStorageFinalize) {
		t.Error("IsPubSubEventType(storage) = true, want false")
	}
	for _, in := range []string{
		TypeStorageFinalize,
		"google.storage.object.finalize",
		TypeStorageDelete,
		"google.storage.object.delete",
		"providers/cloud.storage/eventTypes/object.change",
	} {
		if !IsStorageEventType(in) {
			t.Errorf("IsStorageEventType(%q) = false, want true", in)
		}
	}
	if IsStorageEventType(TypePubSubPublish) {
		t.Error("IsStorageEventType(pubsub) = true, want false")
	}
}
