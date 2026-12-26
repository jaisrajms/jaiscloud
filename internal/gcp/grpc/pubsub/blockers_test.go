package pubsub

import (
	"context"
	"testing"
	"time"

	pubsubpb "cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"

	"jaiscloud/internal/clock"
	pubsubstore "jaiscloud/internal/gcp/store/pubsub"
)

func TestAckRegistryVirtualModeDoesNotStartWallTicker(t *testing.T) {
	base := pubsubstore.NewMemoryMessages()
	reg := newAckRegistryWithHooks("sub", base, func() bool { return true })
	reg.acquire()
	reg.mu.Lock()
	running, stop, stopped := reg.running, reg.stop, reg.stopped
	reg.mu.Unlock()
	if running || stop != nil || stopped != nil {
		t.Fatalf("virtual-mode acquire started wall ticker: running=%v stop=%v stopped=%v", running, stop != nil, stopped != nil)
	}
	// Mark/reconcile still work deterministically in virtual mode.
	if err := base.Put(context.Background(), pubsubstore.Message{Subscription: "sub", MessageID: "m1"}); err != nil {
		t.Fatal(err)
	}
	reg.markAcked("m1")
	if !reg.isAcked("m1") {
		t.Fatal("markAcked did not record tombstone")
	}
	reg.reconcile(context.Background())
	if reg.isAcked("m1") {
		t.Fatal("deterministic reconcile left tombstone for restored unacked message")
	}
	reg.release()
}

func TestStreamingPullVirtualModeSeekRestoreClearsTombstone(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	base := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	defer clock.SetGlobalClock(nil)

	svc, pub, subc, messages, _ := grpcFencedTestService(t)
	fake := &grpcVTClient{}
	if err := svc.SetVirtualTimerClientContext(ctx, fake); err != nil {
		t.Fatalf("attach virtual timer: %v", err)
	}
	const topic = "projects/proj/topics/seek-restore"
	const sub = "projects/proj/subscriptions/seek-restore"
	if _, err := pub.CreateTopic(ctx, &pubsubpb.Topic{Name: topic}); err != nil {
		t.Fatal(err)
	}
	if _, err := subc.CreateSubscription(ctx, &pubsubpb.Subscription{Name: sub, Topic: topic, AckDeadlineSeconds: 10}); err != nil {
		t.Fatal(err)
	}
	if _, err := pub.Publish(ctx, &pubsubpb.PublishRequest{
		Topic: topic, Messages: []*pubsubpb.PubsubMessage{{Data: []byte("restore-me")}},
	}); err != nil {
		t.Fatal(err)
	}
	const snap = "projects/proj/snapshots/seek-restore-snap"
	if _, err := subc.CreateSnapshot(ctx, &pubsubpb.CreateSnapshotRequest{Name: snap, Subscription: sub}); err != nil {
		t.Fatalf("CreateSnapshot: %v", err)
	}
	stream, err := subc.StreamingPull(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&pubsubpb.StreamingPullRequest{Subscription: sub, StreamAckDeadlineSeconds: 10}); err != nil {
		t.Fatal(err)
	}
	recv := func() *pubsubpb.ReceivedMessage {
		t.Helper()
		resp, rerr := stream.Recv()
		if rerr != nil {
			t.Fatalf("StreamingPull Recv: %v", rerr)
		}
		if len(resp.GetReceivedMessages()) != 1 {
			t.Fatalf("Recv messages = %d, want 1", len(resp.GetReceivedMessages()))
		}
		return resp.GetReceivedMessages()[0]
	}
	first := recv()
	if string(first.GetMessage().GetData()) != "restore-me" {
		t.Fatalf("first data = %q", first.GetMessage().GetData())
	}
	if err := stream.Send(&pubsubpb.StreamingPullRequest{AckIds: []string{first.GetAckId()}}); err != nil {
		t.Fatal(err)
	}
	waitEmpty := func() {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if msgs, lerr := messages.List(ctx, "seek-restore"); lerr == nil && len(msgs) == 0 {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("message was not acked into empty store")
	}
	waitEmpty()

	// While the stream is active, virtual mode must not have started a wall
	// ticker on the subscription's ack registry.
	svc.regMu.Lock()
	reg := svc.regs["seek-restore"]
	svc.regMu.Unlock()
	if reg == nil {
		t.Fatal("stream did not create ack registry")
	}
	reg.mu.Lock()
	running, stop, stopped := reg.running, reg.stop, reg.stopped
	reg.mu.Unlock()
	if running || stop != nil || stopped != nil {
		t.Fatalf("virtual stream started ack wall ticker: running=%v stop=%v stopped=%v", running, stop != nil, stopped != nil)
	}

	// Seek restores the acked message; the stale tombstone must not suppress it
	// forever. The guarded virtual poll path reconciles tombstones and delivers
	// the restored copy.
	if _, err := subc.Seek(ctx, &pubsubpb.SeekRequest{
		Subscription: sub,
		Target:       &pubsubpb.SeekRequest_Snapshot{Snapshot: snap},
	}); err != nil {
		t.Fatalf("Seek: %v", err)
	}
	type result struct {
		rm  *pubsubpb.ReceivedMessage
		err error
	}
	ch := make(chan result, 1)
	go func() {
		resp, rerr := stream.Recv()
		if rerr != nil {
			ch <- result{err: rerr}
			return
		}
		if len(resp.GetReceivedMessages()) != 1 {
			ch <- result{err: context.DeadlineExceeded}
			return
		}
		ch <- result{rm: resp.GetReceivedMessages()[0]}
	}()
	select {
	case r := <-ch:
		if r.err != nil {
			t.Fatalf("restored message recv: %v", r.err)
		}
		if string(r.rm.GetMessage().GetData()) != "restore-me" {
			t.Fatalf("restored data = %q", r.rm.GetMessage().GetData())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Seek-restored message was suppressed by stale ack tombstone")
	}
	stream.CloseSend()
}
