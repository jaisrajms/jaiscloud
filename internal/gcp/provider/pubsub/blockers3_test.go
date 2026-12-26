package pubsub

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"net/http"
	"net/http/httptest"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/crypto"
	"jaiscloud/internal/gcp/eventing"
	kmsstore "jaiscloud/internal/gcp/store/kms"
	pubsubstore "jaiscloud/internal/gcp/store/pubsub"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

type countingDispatcher struct {
	n atomic.Int64
}

func (d *countingDispatcher) DispatchEvent(_ context.Context, _ eventing.Event) {
	d.n.Add(1)
}

func (d *countingDispatcher) DispatchEventErr(_ context.Context, _ eventing.Event) error {
	d.n.Add(1)
	return nil
}

func newPushProviderWithHook(t *testing.T) (*Provider, *publishHookMessages, *providerVTClient) {
	t.Helper()
	resources := store.NewMemoryResourceStore()
	msgs := &publishHookMessages{MemoryMessages: pubsubstore.NewMemoryMessages()}
	enc := crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore())
	p := New(resources, msgs, enc)
	fake := &providerVTClient{}
	p.setVirtualTimerClient(fake)
	return p, msgs, fake
}

func installPushAndPullSubs(t *testing.T, p *Provider, pushURL string) {
	t.Helper()
	ctx := context.Background()
	if _, err := p.TopicCreate(ctx, newNR(map[string]any{"name": "topics/t"})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.SubscriptionCreate(ctx, newNR(map[string]any{
		"name": "subscriptions/pull-sub",
		"body": map[string]any{"topic": "projects/proj/topics/t", "expirationPolicy": map[string]any{}},
	})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.SubscriptionCreate(ctx, newNR(map[string]any{
		"name": "subscriptions/push-sub",
		"body": map[string]any{
			"topic": "projects/proj/topics/t", "expirationPolicy": map[string]any{},
			"pushConfig": map[string]any{"pushEndpoint": pushURL},
		},
	})); err != nil {
		t.Fatal(err)
	}
}

func TestProviderPublishCommittedInterleaveWithPushAndDispatcher(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	defer clock.SetGlobalClock(nil)
	var pushCalls atomic.Int64
	pushSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pushCalls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer pushSrv.Close()
	p, msgs, _ := newPushProviderWithHook(t)
	installPushAndPullSubs(t, p, pushSrv.URL)
	disp := &countingDispatcher{}
	p.SetFunctionDispatcher(disp)
	boundary := virtualtime.NewEffectBoundary()
	p.SetEffectBoundary(boundary)

	run := func(label string, call func() error) {
		t.Helper()
		tr := virtualtime.NewVirtualTaskTracker("S-"+label, base)
		done := make(chan struct{})
		msgs.setHooks(func() {
			go func() {
				boundary.BindSlot(tr)
				close(done)
			}()
			time.Sleep(20 * time.Millisecond)
		}, nil)
		if err := call(); err != nil {
			t.Fatalf("%s publish: %v", label, err)
		}
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatalf("%s BindSlot did not complete after publish", label)
		}
		if tr.Poisoned() {
			t.Fatalf("%s publish poisoned tracker: %+v", label, tr.Snapshot())
		}
		boundary.ClearSlot(tr)
		tr.Close()
	}

	run("rest", func() error {
		_, err := p.TopicPublish(ctx, newNR(map[string]any{
			"name": "topics/t", "body": map[string]any{"messages": []any{map[string]any{"data": "aGk="}}},
		}))
		return err
	})
	if pushCalls.Load() != 1 || disp.n.Load() != 1 {
		t.Fatalf("after REST publish push=%d dispatch=%d, want 1/1", pushCalls.Load(), disp.n.Load())
	}
	if all, _ := msgs.List(ctx, "pull-sub"); len(all) != 1 {
		t.Fatalf("REST publish local fanout = %d, want 1", len(all))
	}
	run("internal", func() error {
		_, err := p.PublishEvent(ctx, "proj", "projects/proj/topics/t", []byte("hello"), map[string]string{"k": "v"})
		return err
	})
	if pushCalls.Load() != 2 || disp.n.Load() != 2 {
		t.Fatalf("after internal publish push=%d dispatch=%d, want 2/2", pushCalls.Load(), disp.n.Load())
	}
	if all, _ := msgs.List(ctx, "pull-sub"); len(all) != 2 {
		t.Fatalf("internal publish local fanout = %d, want 2", len(all))
	}
}

func TestProviderPublishBoundedExternalDispatchIncompleteAndQuiescence(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	defer clock.SetGlobalClock(nil)
	release := make(chan struct{})
	blockingSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Deliberately ignore request context; the client bound must still
		// return bounded incomplete without blocking the slot indefinitely.
		<-release
		w.WriteHeader(http.StatusOK)
	}))
	defer func() { close(release); blockingSrv.Close() }()
	p, _, fake := newPushProviderWithHook(t)
	installPushAndPullSubs(t, p, blockingSrv.URL)

	// Dispatcher that ignores cancellation is tracked as a pending effect;
	// publish returns incomplete while the effect remains non-quiescent.
	dispRelease := make(chan struct{})
	var dispCalls atomic.Int64
	blockingDisp := eventing.ErrorDispatcherFunc(func(ctx context.Context, ev eventing.Event) error {
		dispCalls.Add(1)
		<-dispRelease
		return nil
	})
	p.SetFunctionDispatcher(blockingDisp)
	boundary := virtualtime.NewEffectBoundary()
	p.SetEffectBoundary(boundary)

	// Short AckTimeout so the bound/grace is observable.
	p.SetVirtualTimer(nil)
	fake.setLimits(virtualtime.Limits{AckTimeoutMS: 150})
	p.setVirtualTimerClient(fake)

	tr := virtualtime.NewVirtualTaskTracker("S-bounded", base)
	boundary.BindSlot(tr)
	start := time.Now()
	var pubErr error
	if err := tr.Track(ctx, "publish", func(tctx context.Context) error {
		_, pubErr = p.TopicPublish(tctx, newNR(map[string]any{
			"name": "topics/t", "body": map[string]any{"messages": []any{map[string]any{"data": "aGk="}}},
		}))
		return nil
	}); err != nil {
		t.Fatalf("track publish: %v", err)
	}
	if !virtualtime.IsCode(pubErr, virtualtime.CodeIncomplete) {
		t.Fatalf("blocking publish error = %v, want VirtualTimeIncomplete", pubErr)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("blocking publish took %v; external dispatch not bounded below AckTimeout", elapsed)
	}
	if tr.Poisoned() {
		t.Fatalf("bounded publish poisoned tracker: %+v", tr.Snapshot())
	}
	if tr.Quiescent() {
		t.Fatalf("publish with ignored-context dispatcher reported quiescent: %+v", tr.Snapshot())
	}
	close(dispRelease)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !tr.Quiescent() {
		time.Sleep(10 * time.Millisecond)
	}
	if !tr.Quiescent() {
		t.Fatalf("tracked publish effect did not settle: %+v", tr.Snapshot())
	}
	boundary.ClearSlot(tr)
	tr.Close()

	// HTTP push timeout also returns bounded incomplete (never a post-commit
	// fence error) though the handler ignored cancellation.
	p2, msgs2, fake2 := newPushProviderWithHook(t)
	installPushAndPullSubs(t, p2, blockingSrv.URL)
	fake2.setLimits(virtualtime.Limits{AckTimeoutMS: 150})
	p2.setVirtualTimerClient(fake2)
	_, err := p2.TopicPublish(ctx, newNR(map[string]any{
		"name": "topics/t", "body": map[string]any{"messages": []any{map[string]any{"data": "aGk="}}},
	}))
	if !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("blocking push publish error = %v, want VirtualTimeIncomplete", err)
	}
	if all, _ := msgs2.List(ctx, "pull-sub"); len(all) != 1 {
		t.Fatalf("blocking push local state = %d, want 1", len(all))
	}
}
