package pubsub

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	pubsubpb "cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	iampb "cloud.google.com/go/iam/apiv1/iampb"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/crypto"
	kmsstore "jaiscloud/internal/gcp/store/kms"
	pubsubstore "jaiscloud/internal/gcp/store/pubsub"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

type grpcPublishHookMessages struct {
	*pubsubstore.MemoryMessages
	mu       sync.Mutex
	onNextID func()
}

func (m *grpcPublishHookMessages) setNextIDHook(fn func()) {
	m.mu.Lock()
	m.onNextID = fn
	m.mu.Unlock()
}

func (m *grpcPublishHookMessages) NextID(ctx context.Context) (string, error) {
	id, err := m.MemoryMessages.NextID(ctx)
	m.mu.Lock()
	h := m.onNextID
	m.onNextID = nil
	m.mu.Unlock()
	if h != nil {
		h()
	}
	return id, err
}

func TestGRPCPublishFenceRace(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	defer clock.SetGlobalClock(nil)
	resources := store.NewMemoryResourceStore()
	msgs := &grpcPublishHookMessages{MemoryMessages: pubsubstore.NewMemoryMessages()}
	enc := crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore())
	svc := NewService(resources, msgs, enc, "proj")
	fake := &grpcVTClient{}
	if err := svc.SetVirtualTimerClientContext(ctx, fake); err != nil {
		t.Fatal(err)
	}
	const topic = "projects/proj/topics/pub"
	const sub = "projects/proj/subscriptions/pub"
	if _, err := svc.CreateTopic(ctx, &pubsubpb.Topic{Name: topic}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateSubscription(ctx, &pubsubpb.Subscription{Name: sub, Topic: topic, ExpirationPolicy: &pubsubpb.ExpirationPolicy{}}); err != nil {
		t.Fatal(err)
	}
	boundary := virtualtime.NewEffectBoundary()
	svc.SetEffectBoundary(boundary)
	tr := virtualtime.NewVirtualTaskTracker("S-grpc-pub", base)
	done := make(chan struct{})
	msgs.setNextIDHook(func() {
		go func() {
			boundary.BindSlot(tr)
			close(done)
		}()
		time.Sleep(20 * time.Millisecond)
	})
	resp, err := svc.Publish(ctx, &pubsubpb.PublishRequest{Topic: topic, Messages: []*pubsubpb.PubsubMessage{{Data: []byte("hi")}}})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if len(resp.GetMessageIds()) != 1 {
		t.Fatalf("message ids = %v", resp.GetMessageIds())
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("BindSlot did not finish after publish transaction")
	}
	if tr.Poisoned() {
		t.Fatalf("gRPC publish poisoned tracker: %+v", tr.Snapshot())
	}
	if all, _ := msgs.List(ctx, "pub"); len(all) != 1 {
		t.Fatalf("gRPC publish fanout = %d, want 1", len(all))
	}
	boundary.ClearSlot(tr)
	tr.Close()

	tr2 := virtualtime.NewVirtualTaskTracker("S-grpc-pub-fence", base)
	boundary.BindSlot(tr2)
	if _, err := svc.Publish(ctx, &pubsubpb.PublishRequest{Topic: topic, Messages: []*pubsubpb.PubsubMessage{{Data: []byte("hi")}}}); err == nil {
		t.Fatal("fenced gRPC publish succeeded")
	}
	if tr2.Poisoned() {
		t.Fatalf("fenced gRPC publish poisoned tracker: %+v", tr2.Snapshot())
	}
	if all, _ := msgs.List(ctx, "pub"); len(all) != 1 {
		t.Fatalf("fenced gRPC publish mutated store: %d", len(all))
	}
	boundary.ClearSlot(tr2)
	tr2.Close()
}

func TestGRPCControlPlaneMutatorsFenced(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	defer clock.SetGlobalClock(nil)
	resources := store.NewMemoryResourceStore()
	msgs := pubsubstore.NewMemoryMessages()
	enc := crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore())
	svc := NewService(resources, msgs, enc, "proj")
	const topic = "projects/proj/topics/ctrl"
	const sub = "projects/proj/subscriptions/ctrl"
	const snap = "projects/proj/snapshots/ctrl-snap"
	if _, err := svc.CreateTopic(ctx, &pubsubpb.Topic{Name: topic}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateSubscription(ctx, &pubsubpb.Subscription{Name: sub, Topic: topic}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateSnapshot(ctx, &pubsubpb.CreateSnapshotRequest{Name: snap, Subscription: sub}); err != nil {
		t.Fatal(err)
	}
	boundary := virtualtime.NewEffectBoundary()
	svc.SetEffectBoundary(boundary)
	tr := virtualtime.NewVirtualTaskTracker("S-grpc-control", base)
	boundary.BindSlot(tr)
	fenced := func(name string, err error) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s under fence succeeded", name)
		}
	}
	_, err := svc.CreateTopic(ctx, &pubsubpb.Topic{Name: "projects/proj/topics/new"})
	fenced("create topic", err)
	_, err = svc.UpdateTopic(ctx, &pubsubpb.UpdateTopicRequest{
		Topic:      &pubsubpb.Topic{Name: topic, Labels: map[string]string{"a": "b"}},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"labels"}},
	})
	fenced("update topic", err)
	_, err = svc.DeleteTopic(ctx, &pubsubpb.DeleteTopicRequest{Topic: topic})
	fenced("delete topic", err)
	_, err = svc.CreateSnapshot(ctx, &pubsubpb.CreateSnapshotRequest{Name: "projects/proj/snapshots/new-snap", Subscription: sub})
	fenced("create snapshot", err)
	_, err = svc.UpdateSnapshot(ctx, &pubsubpb.UpdateSnapshotRequest{
		Snapshot:   &pubsubpb.Snapshot{Name: snap, Labels: map[string]string{"x": "y"}},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"labels"}},
	})
	fenced("update snapshot", err)
	_, err = svc.DeleteSnapshot(ctx, &pubsubpb.DeleteSnapshotRequest{Snapshot: snap})
	fenced("delete snapshot", err)
	_, err = svc.SetIamPolicy(ctx, &iampb.SetIamPolicyRequest{
		Resource: topic,
		Policy:   &iampb.Policy{Bindings: []*iampb.Binding{{Role: "roles/pubsub.publisher", Members: []string{"user:a@example.com"}}}},
	})
	fenced("set iam", err)
	if tr.Poisoned() {
		t.Fatalf("gRPC control-plane fence poisoned tracker: %+v", tr.Snapshot())
	}
	if _, err := svc.GetTopic(ctx, &pubsubpb.GetTopicRequest{Topic: "projects/proj/topics/new"}); err == nil {
		t.Fatal("fenced create topic persisted")
	}
	if _, err := svc.GetSnapshot(ctx, &pubsubpb.GetSnapshotRequest{Snapshot: "projects/proj/snapshots/new-snap"}); err == nil {
		t.Fatal("fenced create snapshot persisted")
	}
	boundary.ClearSlot(tr)
	tr.Close()
}

type faultMessages struct {
	*pubsubstore.MemoryMessages
	mu         sync.Mutex
	failDelete bool
	failPut    bool
	failAck    bool
	err        error
}

func (f *faultMessages) setFail(delete, put, ack bool, err error) {
	f.mu.Lock()
	f.failDelete, f.failPut, f.failAck, f.err = delete, put, ack, err
	f.mu.Unlock()
}

func (f *faultMessages) Delete(ctx context.Context, queue, messageID string) error {
	f.mu.Lock()
	fail, err := f.failDelete, f.err
	f.mu.Unlock()
	if fail {
		return err
	}
	return f.MemoryMessages.Delete(ctx, queue, messageID)
}

func (f *faultMessages) Put(ctx context.Context, msg pubsubstore.Message) error {
	f.mu.Lock()
	fail, err := f.failPut, f.err
	f.mu.Unlock()
	if fail {
		return err
	}
	return f.MemoryMessages.Put(ctx, msg)
}

func (f *faultMessages) Acknowledge(ctx context.Context, queue, messageID string) error {
	f.mu.Lock()
	fail, err := f.failAck, f.err
	f.mu.Unlock()
	if fail {
		return err
	}
	return f.MemoryMessages.Acknowledge(ctx, queue, messageID)
}

func newDLQFaultService(t *testing.T) (*Service, *faultMessages) {
	t.Helper()
	ctx := context.Background()
	resources := store.NewMemoryResourceStore()
	msgs := &faultMessages{MemoryMessages: pubsubstore.NewMemoryMessages()}
	enc := crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore())
	svc := NewService(resources, msgs, enc, "proj")
	const srcTopic = "projects/proj/topics/src"
	const dlqTopic = "projects/proj/topics/dlq"
	const srcSub = "projects/proj/subscriptions/src-sub"
	const dlqSub = "projects/proj/subscriptions/dlq-sub"
	if _, err := svc.CreateTopic(ctx, &pubsubpb.Topic{Name: srcTopic}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateTopic(ctx, &pubsubpb.Topic{Name: dlqTopic}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateSubscription(ctx, &pubsubpb.Subscription{Name: dlqSub, Topic: dlqTopic}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name: srcSub, Topic: srcTopic,
		DeadLetterPolicy: &pubsubpb.DeadLetterPolicy{DeadLetterTopic: dlqTopic, MaxDeliveryAttempts: 5},
	}); err != nil {
		t.Fatal(err)
	}
	return svc, msgs
}

func seedDLQMessage(t *testing.T, msgs *faultMessages, id string) {
	t.Helper()
	now := clock.Now()
	if err := msgs.MemoryMessages.Put(context.Background(), pubsubstore.Message{
		Topic: "src", Subscription: "src-sub", MessageID: id, DeliveryAttempt: 6, PublishTime: now,
	}); err != nil {
		t.Fatal(err)
	}
}

func TestGRPCPullAndStreamingPullDLQErrorsPropagate(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	defer clock.SetGlobalClock(nil)
	errInjected := errors.New("injected store failure")

	svc, msgs := newDLQFaultService(t)

	// Pull: DLQ Delete failure surfaces.
	msgs.setFail(true, false, false, errInjected)
	seedDLQMessage(t, msgs, "pull-del")
	if _, err := svc.Pull(ctx, &pubsubpb.PullRequest{Subscription: "projects/proj/subscriptions/src-sub", MaxMessages: 1, ReturnImmediately: true}); err == nil {
		t.Fatal("Pull swallowed DLQ Delete failure")
	}
	// Pull: DLQ Put failure surfaces.
	msgs.setFail(false, true, false, errInjected)
	seedDLQMessage(t, msgs, "pull-put")
	if _, err := svc.Pull(ctx, &pubsubpb.PullRequest{Subscription: "projects/proj/subscriptions/src-sub", MaxMessages: 1, ReturnImmediately: true}); err == nil {
		t.Fatal("Pull swallowed DLQ Put failure")
	}
	// Healthy DLQ still succeeds.
	msgs.setFail(false, false, false, nil)
	seedDLQMessage(t, msgs, "pull-ok")
	if _, err := svc.Pull(ctx, &pubsubpb.PullRequest{Subscription: "projects/proj/subscriptions/src-sub", MaxMessages: 1, ReturnImmediately: true}); err != nil {
		t.Fatalf("healthy Pull: %v", err)
	}
	if got, _ := msgs.List(ctx, "dlq-sub"); len(got) != 1 {
		t.Fatalf("healthy DLQ forwarded %d, want 1", len(got))
	}

	// StreamingPull: DLQ Delete and Put failures abort the stream loudly.
	ln, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	pubsubpb.RegisterSubscriberServer(srv, svc)
	go srv.Serve(ln)
	conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		srv.Stop()
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(); srv.Stop() })
	subc := pubsubpb.NewSubscriberClient(conn)
	streamErr := func(mode string) error {
		st, err := subc.StreamingPull(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := st.Send(&pubsubpb.StreamingPullRequest{Subscription: "projects/proj/subscriptions/src-sub", StreamAckDeadlineSeconds: 10}); err != nil {
			t.Fatal(err)
		}
		_, rerr := st.Recv()
		st.CloseSend()
		return rerr
	}
	msgs.setFail(true, false, false, errInjected)
	seedDLQMessage(t, msgs, "stream-del")
	if err := streamErr("delete"); err == nil {
		t.Fatal("StreamingPull swallowed DLQ Delete failure")
	}
	msgs.setFail(false, true, false, errInjected)
	seedDLQMessage(t, msgs, "stream-put")
	if err := streamErr("put"); err == nil {
		t.Fatal("StreamingPull swallowed DLQ Put failure")
	}

	// Ack path failure in StreamingPull propagates too.
	msgs.setFail(false, false, false, nil)
	if _, err := svc.Publish(ctx, &pubsubpb.PublishRequest{
		Topic: "projects/proj/topics/src", Messages: []*pubsubpb.PubsubMessage{{Data: []byte("ack-me")}},
	}); err != nil {
		t.Fatal(err)
	}
	st, err := subc.StreamingPull(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Send(&pubsubpb.StreamingPullRequest{Subscription: "projects/proj/subscriptions/src-sub", StreamAckDeadlineSeconds: 10}); err != nil {
		t.Fatal(err)
	}
	var ackID string
	for ackID == "" {
		resp, rerr := st.Recv()
		if rerr != nil {
			t.Fatalf("recv before ack: %v", rerr)
		}
		if n := len(resp.GetReceivedMessages()); n > 0 {
			ackID = resp.GetReceivedMessages()[0].GetAckId()
		}
	}
	msgs.setFail(false, false, true, errInjected)
	if err := st.Send(&pubsubpb.StreamingPullRequest{AckIds: []string{ackID}}); err != nil {
		t.Fatal(err)
	}
	ackErrCh := make(chan error, 1)
	go func() {
		for {
			if _, rerr := st.Recv(); rerr != nil {
				ackErrCh <- rerr
				return
			}
		}
	}()
	select {
	case rerr := <-ackErrCh:
		if rerr == nil {
			t.Fatal("StreamingPull swallowed Ack failure")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("StreamingPull did not abort on Ack failure")
	}
	st.CloseSend()
}

type grpcFailingDeleteResourceStore struct {
	*store.MemoryResourceStore
	mu     sync.Mutex
	failID string
	err    error
}

func (f *grpcFailingDeleteResourceStore) Delete(ctx context.Context, account, region, resourceType, id string) error {
	f.mu.Lock()
	failID, err := f.failID, f.err
	f.mu.Unlock()
	if resourceType == rtSubscription && id == failID {
		return err
	}
	return f.MemoryResourceStore.Delete(ctx, account, region, resourceType, id)
}

func TestGRPCDeleteCombinedFailureParity(t *testing.T) {
	ctx := context.Background()
	resources := &grpcFailingDeleteResourceStore{MemoryResourceStore: store.NewMemoryResourceStore()}
	msgs := pubsubstore.NewMemoryMessages()
	enc := crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore())
	svc := NewService(resources, msgs, enc, "proj")
	fake := &grpcVTClient{}
	if err := svc.SetVirtualTimerClientContext(ctx, fake); err != nil {
		t.Fatal(err)
	}
	const topic = "projects/proj/topics/parity"
	const sub = "projects/proj/subscriptions/parity"
	if _, err := svc.CreateTopic(ctx, &pubsubpb.Topic{Name: topic}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name: sub, Topic: topic, ExpirationPolicy: &pubsubpb.ExpirationPolicy{Ttl: durationpb.New(24 * time.Hour)},
	}); err != nil {
		t.Fatal(err)
	}
	resDelErr := errors.New("grpc resource delete failed")
	restoreErr := errors.New("grpc timer restore failed")
	resources.mu.Lock()
	resources.failID = "parity"
	resources.err = resDelErr
	resources.mu.Unlock()
	fake.setRegisterErr(restoreErr)
	if _, err := svc.DeleteSubscription(ctx, &pubsubpb.DeleteSubscriptionRequest{Subscription: sub}); err == nil {
		t.Fatal("gRPC Delete succeeded; want combined failure")
	} else if !strings.Contains(err.Error(), resDelErr.Error()) || !strings.Contains(err.Error(), restoreErr.Error()) {
		t.Fatalf("gRPC combined delete error = %v, want both failures", err)
	}
	boundary := virtualtime.NewEffectBoundary()
	svc.SetEffectBoundary(boundary)
	tr := virtualtime.NewVirtualTaskTracker("S-parity", time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))
	boundary.BindSlot(tr)
	if _, err := svc.DeleteTopic(ctx, &pubsubpb.DeleteTopicRequest{Topic: topic}); err == nil {
		t.Fatal("fenced gRPC delete topic succeeded")
	}
	boundary.ClearSlot(tr)
	tr.Close()
}
