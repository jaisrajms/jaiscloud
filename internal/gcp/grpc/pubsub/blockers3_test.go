package pubsub

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	pubsubpb "cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/crypto"
	kmsstore "jaiscloud/internal/gcp/store/kms"
	pubsubstore "jaiscloud/internal/gcp/store/pubsub"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

func grpcInstallPushAndPullSubs(t *testing.T, svc *Service, pushURL string) {
	t.Helper()
	ctx := context.Background()
	const topic = "projects/proj/topics/pub-target"
	if _, err := svc.CreateTopic(ctx, &pubsubpb.Topic{Name: topic}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name: "projects/proj/subscriptions/pub-pull", Topic: topic, ExpirationPolicy: &pubsubpb.ExpirationPolicy{},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name: "projects/proj/subscriptions/pub-push", Topic: topic, ExpirationPolicy: &pubsubpb.ExpirationPolicy{},
		PushConfig: &pubsubpb.PushConfig{PushEndpoint: pushURL},
	}); err != nil {
		t.Fatal(err)
	}
}

func TestGRPCPublishCommittedInterleaveWithPush(t *testing.T) {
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
	resources := store.NewMemoryResourceStore()
	msgs := &grpcPublishHookMessages{MemoryMessages: pubsubstore.NewMemoryMessages()}
	enc := crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore())
	svc := NewService(resources, msgs, enc, "proj")
	fake := &grpcVTClient{}
	if err := svc.SetVirtualTimerClientContext(ctx, fake); err != nil {
		t.Fatal(err)
	}
	grpcInstallPushAndPullSubs(t, svc, pushSrv.URL)
	boundary := virtualtime.NewEffectBoundary()
	svc.SetEffectBoundary(boundary)
	tr := virtualtime.NewVirtualTaskTracker("S-grpc-pub-commit", base)
	done := make(chan struct{})
	msgs.setNextIDHook(func() {
		go func() {
			boundary.BindSlot(tr)
			close(done)
		}()
		time.Sleep(20 * time.Millisecond)
	})
	resp, err := svc.Publish(ctx, &pubsubpb.PublishRequest{
		Topic:    "projects/proj/topics/pub-target",
		Messages: []*pubsubpb.PubsubMessage{{Data: []byte("hi")}},
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if len(resp.GetMessageIds()) != 1 {
		t.Fatalf("ids = %v", resp.GetMessageIds())
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("BindSlot did not complete after publish with push dispatch")
	}
	if tr.Poisoned() {
		t.Fatalf("tracker poisoned: %+v", tr.Snapshot())
	}
	if pushCalls.Load() != 1 {
		t.Fatalf("push calls = %d, want 1", pushCalls.Load())
	}
	if all, _ := msgs.List(ctx, "pub-pull"); len(all) != 1 {
		t.Fatalf("local fanout = %d, want 1", len(all))
	}
	boundary.ClearSlot(tr)
	tr.Close()
}

func TestGRPCPublishBoundedPushIncomplete(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	defer clock.SetGlobalClock(nil)
	release := make(chan struct{})
	blockingSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
		w.WriteHeader(http.StatusOK)
	}))
	defer func() { close(release); blockingSrv.Close() }()
	resources := store.NewMemoryResourceStore()
	msgs := pubsubstore.NewMemoryMessages()
	enc := crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore())
	svc := NewService(resources, msgs, enc, "proj")
	fake := &grpcVTClient{}
	fake.setLimits(virtualtime.Limits{AckTimeoutMS: 150})
	if err := svc.SetVirtualTimerClientContext(ctx, fake); err != nil {
		t.Fatal(err)
	}
	grpcInstallPushAndPullSubs(t, svc, blockingSrv.URL)
	start := time.Now()
	_, err := svc.Publish(ctx, &pubsubpb.PublishRequest{
		Topic:    "projects/proj/topics/pub-target",
		Messages: []*pubsubpb.PubsubMessage{{Data: []byte("hi")}},
	})
	if err == nil {
		t.Fatal("blocking push publish succeeded; want bounded incomplete failure")
	}
	if status.Code(err) != codes.Aborted {
		t.Fatalf("blocking push status = %v (%v), want Aborted", status.Code(err), err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("blocking push publish took %v; not bounded below AckTimeout", elapsed)
	}
	if all, _ := msgs.List(ctx, "pub-pull"); len(all) != 1 {
		t.Fatalf("local fanout after bounded incomplete = %d, want 1", len(all))
	}
}
