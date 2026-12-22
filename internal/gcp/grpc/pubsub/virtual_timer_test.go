package pubsub

import (
	"context"
	"encoding/json"
	"net"
	"sync"
	"testing"
	"time"

	pubsubpb "cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/crypto"
	restpubsub "jaiscloud/internal/gcp/provider/pubsub"
	pubsubcore "jaiscloud/internal/gcp/service/pubsub"
	kmsstore "jaiscloud/internal/gcp/store/kms"
	pubsubstore "jaiscloud/internal/gcp/store/pubsub"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

type grpcVTClient struct {
	mu          sync.Mutex
	registers   []virtualtime.TimerRegisterRequest
	cancels     []string
	registerErr error
	boundary    *virtualtime.EffectBoundary
	visible     time.Time
	limits      virtualtime.Limits
}

func (f *grpcVTClient) RegisterTimer(_ context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.registerErr != nil {
		return nil, f.registerErr
	}
	cp := req
	cp.Payload = append(json.RawMessage(nil), req.Payload...)
	f.registers = append(f.registers, cp)
	return &virtualtime.TimerRegisterResponse{
		ProtocolVersion: virtualtime.ProtocolVersion, WorldID: "world-a", Epoch: "E1",
		ParticipantID: "p1", Incarnation: "I1",
		Timer: virtualtime.Timer{TimerID: req.TimerID, IdempotencyKey: req.IdempotencyKey, OwnerID: req.OwnerID,
			DueTime: req.DueTime, Kind: req.Kind, Payload: append(json.RawMessage(nil), req.Payload...), State: "pending"},
		State: "pending", LeaseToken: "lease-" + req.TimerID,
	}, nil
}

func (f *grpcVTClient) CancelTimer(_ context.Context, timerID string) (*virtualtime.TimerCancelResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancels = append(f.cancels, timerID)
	return &virtualtime.TimerCancelResponse{ProtocolVersion: virtualtime.ProtocolVersion, WorldID: "world-a", Epoch: "E1",
		ParticipantID: "p1", Incarnation: "I1", TimerID: timerID, State: "canceled"}, nil
}

func (f *grpcVTClient) Boundary() *virtualtime.EffectBoundary {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.boundary
}
func (f *grpcVTClient) EffectiveLimits() virtualtime.Limits {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.limits
}

func (f *grpcVTClient) setLimits(l virtualtime.Limits) { f.mu.Lock(); f.limits = l; f.mu.Unlock() }
func (f *grpcVTClient) VisibleTime() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.visible
}
func (f *grpcVTClient) setRegisterErr(err error) {
	f.mu.Lock()
	f.registerErr = err
	f.mu.Unlock()
}

func (f *grpcVTClient) registersCopy() []virtualtime.TimerRegisterRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]virtualtime.TimerRegisterRequest, len(f.registers))
	copy(out, f.registers)
	return out
}

func TestSharedPubSubExpirationTimersAcrossRESTAndGRPC(t *testing.T) {
	ctx := context.Background()
	resources := store.NewMemoryResourceStore()
	messages := pubsubstore.NewMemoryMessages()
	enc := crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore())
	p := restpubsub.New(resources, messages, enc)
	svc := NewService(resources, messages, enc, "proj")
	if p.ExpirationEngine() == nil || p.ExpirationEngine() != svc.ExpirationEngine() {
		t.Fatal("REST provider and gRPC service do not share one expiration engine")
	}
	if p.ExpirationEngine() != pubsubcore.SharedExpirationEngineForStore(resources) {
		t.Fatal("shared expiration engine not registered for resource store")
	}
	fake := &grpcVTClient{}
	t0 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: t0})
	defer clock.SetGlobalClock(nil)
	if err := p.SetVirtualTimerClientContext(ctx, fake); err != nil {
		t.Fatal(err)
	}
	if err := svc.SetVirtualTimerClientContext(ctx, fake); err != nil {
		t.Fatal(err)
	}
	const topic = "projects/proj/topics/shared"
	const sub = "projects/proj/subscriptions/shared"
	if _, err := svc.CreateTopic(ctx, &pubsubpb.Topic{Name: topic}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name: sub, Topic: topic, ExpirationPolicy: nil,
	}); err != nil {
		t.Fatal(err)
	}
	regs := fake.registersCopy()
	if len(regs) != 1 {
		t.Fatalf("registers = %d, want 1", len(regs))
	}
	due := t0.Add(31 * 24 * time.Hour) // default 31-day policy
	wake := virtualtime.WakeEvent{WakeID: "W1", SlotID: "S1", TimerID: regs[0].TimerID,
		LeaseToken: "lease", DueTime: virtualtime.NewTimestamp(due), SlotTime: virtualtime.NewTimestamp(due)}
	clock.SetGlobalClock(clock.FixedClock{T: due})
	res, err := p.HandleVirtualWake(ctx, wake)
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("REST wake = %+v, %v", res, err)
	}
	res, err = svc.HandleVirtualWake(ctx, wake)
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("gRPC duplicate wake = %+v, %v", res, err)
	}
	if _, err := svc.GetSubscription(ctx, &pubsubpb.GetSubscriptionRequest{Subscription: sub}); err == nil {
		t.Fatal("shared subscription still present after expiry")
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("duplicate wakes registered extra timers: %d", got)
	}
}

func grpcFencedTestService(t *testing.T) (*Service, pubsubpb.PublisherClient, pubsubpb.SubscriberClient, pubsubstore.Messages, func()) {
	t.Helper()
	resources := store.NewMemoryResourceStore()
	messages := pubsubstore.NewMemoryMessages()
	enc := crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore())
	svc := NewService(resources, messages, enc, "proj")
	ln, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	pubsubpb.RegisterPublisherServer(srv, svc)
	pubsubpb.RegisterSubscriberServer(srv, svc)
	go srv.Serve(ln)
	conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		srv.Stop()
		t.Fatal(err)
	}
	cleanup := func() { conn.Close(); srv.Stop() }
	t.Cleanup(cleanup)
	return svc, pubsubpb.NewPublisherClient(conn), pubsubpb.NewSubscriberClient(conn), messages, cleanup
}

func TestStreamingPullFencedByActiveSlotAbortsWithoutMutationOrPoison(t *testing.T) {
	svc, pub, subc, messages, _ := grpcFencedTestService(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	const topic = "projects/proj/topics/fence"
	const sub = "projects/proj/subscriptions/fence"
	if _, err := pub.CreateTopic(ctx, &pubsubpb.Topic{Name: topic}); err != nil {
		t.Fatal(err)
	}
	if _, err := subc.CreateSubscription(ctx, &pubsubpb.Subscription{Name: sub, Topic: topic}); err != nil {
		t.Fatal(err)
	}
	if _, err := pub.Publish(ctx, &pubsubpb.PublishRequest{Topic: topic, Messages: []*pubsubpb.PubsubMessage{{Data: []byte("m")}}}); err != nil {
		t.Fatal(err)
	}
	stream, err := subc.StreamingPull(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&pubsubpb.StreamingPullRequest{Subscription: sub, StreamAckDeadlineSeconds: 10}); err != nil {
		t.Fatal(err)
	}
	// Let the stream start and settle, then fence the service.
	time.Sleep(80 * time.Millisecond)
	boundary := virtualtime.NewEffectBoundary()
	svc.SetEffectBoundary(boundary)
	tr := virtualtime.NewVirtualTaskTracker("S-stream", time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))
	boundary.BindSlot(tr)
	recvErr := make(chan error, 1)
	go func() {
		for {
			if _, err := stream.Recv(); err != nil {
				recvErr <- err
				return
			}
		}
	}()
	select {
	case err := <-recvErr:
		if err == nil {
			t.Fatal("fenced stream returned nil error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked streaming pull did not abort on active slot barrier")
	}
	if tr.Poisoned() {
		t.Fatalf("stream fence poisoned slot tracker: %+v", tr.Snapshot())
	}
	if len(tr.Snapshot().Tasks) != 0 {
		t.Fatalf("stream left tracked tasks at fence: %+v", tr.Snapshot())
	}
	// No mutation occurred during the slot: the message is still in the store.
	if msgs, err := messages.List(context.Background(), "fence"); err != nil || len(msgs) == 0 {
		t.Fatalf("fenced stream lost message: %d, %v", len(msgs), err)
	}
	boundary.ClearSlot(tr)
	tr.Close()
}

func TestAckAndModifyAckDeadlineGuardPoisonAndTrackedAcceptance(t *testing.T) {
	ctx := context.Background()
	resources := store.NewMemoryResourceStore()
	messages := pubsubstore.NewMemoryMessages()
	enc := crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore())
	svc := NewService(resources, messages, enc, "proj")
	const topic = "projects/proj/topics/ack"
	const sub = "projects/proj/subscriptions/ack"
	if _, err := svc.CreateTopic(ctx, &pubsubpb.Topic{Name: topic}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateSubscription(ctx, &pubsubpb.Subscription{Name: sub, Topic: topic}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Publish(ctx, &pubsubpb.PublishRequest{Topic: topic, Messages: []*pubsubpb.PubsubMessage{{Data: []byte("m")}}}); err != nil {
		t.Fatal(err)
	}
	pull, err := svc.Pull(ctx, &pubsubpb.PullRequest{Subscription: sub, MaxMessages: 1, ReturnImmediately: true})
	if err != nil || len(pull.GetReceivedMessages()) != 1 {
		t.Fatalf("pull = %v, %v", pull, err)
	}
	ackID := pull.GetReceivedMessages()[0].GetAckId()

	boundary := virtualtime.NewEffectBoundary()
	svc.SetEffectBoundary(boundary)
	tr := virtualtime.NewVirtualTaskTracker("S-poison", time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))
	boundary.BindSlot(tr)
	if _, err := svc.ModifyAckDeadline(ctx, &pubsubpb.ModifyAckDeadlineRequest{Subscription: sub, AckIds: []string{ackID}, AckDeadlineSeconds: 30}); err == nil {
		t.Fatal("untracked ModifyAckDeadline succeeded during slot")
	}
	if _, err := svc.Acknowledge(ctx, &pubsubpb.AcknowledgeRequest{Subscription: sub, AckIds: []string{ackID}}); err == nil {
		t.Fatal("untracked Acknowledge succeeded during slot")
	}
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("tracker after untracked ack/modify = %+v, want poisoned", tr.Snapshot())
	}
	if msgs, err := messages.List(ctx, "ack"); err != nil || len(msgs) != 1 {
		t.Fatalf("untracked ack/modify mutated store: %d, %v", len(msgs), err)
	}
	boundary.ClearSlot(tr)
	tr.Close()

	// Tracked operations are accepted, tracked, and leave the slot quiescent.
	tr2 := virtualtime.NewVirtualTaskTracker("S-tracked", time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))
	boundary.BindSlot(tr2)
	if err := tr2.Track(ctx, "ack", func(tctx context.Context) error {
		if _, err := svc.ModifyAckDeadline(tctx, &pubsubpb.ModifyAckDeadlineRequest{Subscription: sub, AckIds: []string{ackID}, AckDeadlineSeconds: 30}); err != nil {
			return err
		}
		_, err := svc.Acknowledge(tctx, &pubsubpb.AcknowledgeRequest{Subscription: sub, AckIds: []string{ackID}})
		return err
	}); err != nil {
		t.Fatalf("tracked ack/modify: %v", err)
	}
	if tr2.Poisoned() || !tr2.Quiescent() || tr2.UntrackedMutations() != 0 {
		t.Fatalf("tracked ack/modify tracker = %+v", tr2.Snapshot())
	}
	if msgs, err := messages.List(ctx, "ack"); err != nil || len(msgs) != 0 {
		t.Fatalf("tracked ack did not remove message: %d, %v", len(msgs), err)
	}
	boundary.ClearSlot(tr2)
	tr2.Close()
}

type countingMessages struct {
	pubsubstore.Messages
	mu        sync.Mutex
	listCalls int
}

func (c *countingMessages) List(ctx context.Context, queue string) ([]pubsubstore.Message, error) {
	c.mu.Lock()
	c.listCalls++
	c.mu.Unlock()
	return c.Messages.List(ctx, queue)
}

func (c *countingMessages) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.listCalls
}

func TestAckTombstoneReconcilerVirtualSuppressionAndSlotBarrier(t *testing.T) {
	base := pubsubstore.NewMemoryMessages()
	counting := &countingMessages{Messages: base}
	// Virtual mode: ticker is suppressed, so no List/reconcile calls occur.
	regVirtual := newAckRegistryWithHooks("sub", counting, func() bool { return true })
	regVirtual.acquire()
	time.Sleep(650 * time.Millisecond)
	if got := counting.count(); got != 0 {
		t.Fatalf("virtual-mode ack reconciler called store %d times, want 0", got)
	}
	regVirtual.release()

	// Default mode but slot fence active: reconcile must not run/mutate during
	// the slot and must not poison it; once released, normal cleanup resumes.
	base2 := pubsubstore.NewMemoryMessages()
	counting2 := &countingMessages{Messages: base2}
	reg := newAckRegistryWithHooks("sub", counting2, nil)
	boundary := virtualtime.NewEffectBoundary()
	reg.guard.Set(boundary)
	tr := virtualtime.NewVirtualTaskTracker("S-reconcile", time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))
	boundary.BindSlot(tr)
	reg.mu.Lock()
	reg.acked["stale"] = clock.RealNow().Add(-2 * ackTombstoneTTL)
	reg.mu.Unlock()
	reg.acquire()
	time.Sleep(400 * time.Millisecond)
	if got := counting2.count(); got != 0 {
		t.Fatalf("slot-fenced ack reconciler touched store %d times, want 0", got)
	}
	if tr.Poisoned() {
		t.Fatalf("fenced reconciler poisoned tracker: %+v", tr.Snapshot())
	}
	if reg.ackCount() != 1 {
		t.Fatalf("fenced reconcile pruned tombstone: count=%d", reg.ackCount())
	}
	boundary.ClearSlot(tr)
	deadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if reg.ackCount() == 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if reg.ackCount() != 0 {
		t.Fatal("default-mode ack reconciler did not prune expired tombstone after fence cleared")
	}
	reg.release()
	tr.Close()

	// Untracked local tombstone mutation during a slot fence is guarded and
	// poisons the slot without mutating the map.
	reg2 := newAckRegistry("sub", pubsubstore.NewMemoryMessages())
	tr2 := virtualtime.NewVirtualTaskTracker("S-mark", time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))
	b2 := virtualtime.NewEffectBoundary()
	reg2.guard.Set(b2)
	reg2.acquire()
	b2.BindSlot(tr2)
	reg2.markAcked("m1")
	if reg2.ackCount() != 0 || !tr2.Poisoned() {
		t.Fatalf("untracked markAcked state count=%d poisoned=%v", reg2.ackCount(), tr2.Poisoned())
	}
	b2.ClearSlot(tr2)
	tr2.Close()
	reg2.release()
}
