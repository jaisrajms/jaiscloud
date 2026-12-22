package pubsub

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/crypto"
	kmsstore "jaiscloud/internal/gcp/store/kms"
	pubsubstore "jaiscloud/internal/gcp/store/pubsub"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

type publishHookMessages struct {
	*pubsubstore.MemoryMessages
	mu       sync.Mutex
	onNextID func()
	onPut    func()
}

func (m *publishHookMessages) setHooks(nextID, put func()) {
	m.mu.Lock()
	m.onNextID, m.onPut = nextID, put
	m.mu.Unlock()
}

func (m *publishHookMessages) NextID(ctx context.Context) (string, error) {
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

func (m *publishHookMessages) Put(ctx context.Context, msg pubsubstore.Message) error {
	err := m.MemoryMessages.Put(ctx, msg)
	m.mu.Lock()
	h := m.onPut
	m.onPut = nil
	m.mu.Unlock()
	if h != nil {
		h()
	}
	return err
}

func newPublishHookProvider(t *testing.T) (*Provider, *publishHookMessages, *providerVTClient) {
	t.Helper()
	resources := store.NewMemoryResourceStore()
	msgs := &publishHookMessages{MemoryMessages: pubsubstore.NewMemoryMessages()}
	enc := crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore())
	p := New(resources, msgs, enc)
	fake := &providerVTClient{}
	p.setVirtualTimerClient(fake)
	return p, msgs, fake
}

func TestProviderPublishFenceRaceRESTAndInternal(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	defer clock.SetGlobalClock(nil)
	p, msgs, _ := newPublishHookProvider(t)
	if _, err := p.TopicCreate(ctx, newNR(map[string]any{"name": "topics/t"})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.SubscriptionCreate(ctx, newNR(map[string]any{
		"name": "subscriptions/s", "body": map[string]any{"topic": "projects/proj/topics/t", "expirationPolicy": map[string]any{}},
	})); err != nil {
		t.Fatal(err)
	}
	boundary := virtualtime.NewEffectBoundary()
	p.SetEffectBoundary(boundary)

	installInterleave := func(tr *virtualtime.VirtualTaskTracker, trigger func(func())) chan struct{} {
		done := make(chan struct{})
		trigger(func() {
			go func() {
				boundary.BindSlot(tr)
				close(done)
			}()
			time.Sleep(20 * time.Millisecond)
		})
		return done
	}
	waitBind := func(done chan struct{}) {
		t.Helper()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("BindSlot did not finish after publish transaction")
		}
	}

	// REST TopicPublish: bind interleaves on NextID; local puts must stay inside
	// the same Idle reservation.
	tr := virtualtime.NewVirtualTaskTracker("S-pub-rest", base)
	bindDone := installInterleave(tr, func(fire func()) { msgs.setHooks(fire, nil) })
	resp, err := p.TopicPublish(ctx, newNR(map[string]any{
		"name": "topics/t", "body": map[string]any{"messages": []any{map[string]any{"data": "aGk="}}},
	}))
	if err != nil {
		t.Fatalf("REST publish: %v", err)
	}
	if ids, _ := resp.Data["messageIds"].([]string); len(ids) != 1 {
		if idsAny, ok := resp.Data["messageIds"].([]any); !ok || len(idsAny) != 1 {
			t.Fatalf("messageIds = %v", resp.Data["messageIds"])
		}
	}
	if tr.Poisoned() {
		t.Fatalf("REST publish poisoned tracker: %+v", tr.Snapshot())
	}
	if all, _ := msgs.List(ctx, "s"); len(all) != 1 {
		t.Fatalf("REST publish fanout = %d, want 1", len(all))
	}
	waitBind(bindDone)
	boundary.ClearSlot(tr)
	tr.Close()

	// Internal PublishEvent / PublishDeadLetter path uses the same transaction.
	tr2 := virtualtime.NewVirtualTaskTracker("S-pub-internal", base)
	bindDone2 := installInterleave(tr2, func(fire func()) { msgs.setHooks(nil, fire) })
	if _, err := p.PublishEvent(ctx, "proj", "projects/proj/topics/t", []byte("hello"), map[string]string{"k": "v"}); err != nil {
		t.Fatalf("internal publish: %v", err)
	}
	if tr2.Poisoned() {
		t.Fatalf("internal publish poisoned tracker: %+v", tr2.Snapshot())
	}
	if all, _ := msgs.List(ctx, "s"); len(all) != 2 {
		t.Fatalf("internal publish fanout = %d, want 2", len(all))
	}
	waitBind(bindDone2)
	boundary.ClearSlot(tr2)
	tr2.Close()

	// Active fence before publish is rejected cleanly with no local writes.
	tr3 := virtualtime.NewVirtualTaskTracker("S-pub-fenced", base)
	boundary.BindSlot(tr3)
	if _, err := p.TopicPublish(ctx, newNR(map[string]any{
		"name": "topics/t", "body": map[string]any{"messages": []any{map[string]any{"data": "aGk="}}},
	})); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced REST publish error = %v, want AdvanceInProgress", err)
	}
	if _, err := p.PublishEvent(ctx, "proj", "projects/proj/topics/t", []byte("hello"), nil); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced internal publish error = %v, want AdvanceInProgress", err)
	}
	if tr3.Poisoned() {
		t.Fatalf("fenced publish poisoned tracker: %+v", tr3.Snapshot())
	}
	if all, _ := msgs.List(ctx, "s"); len(all) != 2 {
		t.Fatalf("fenced publish mutated store: %d, want 2", len(all))
	}
	boundary.ClearSlot(tr3)
	tr3.Close()
}

func TestProviderControlPlaneMutatorsFenced(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	defer clock.SetGlobalClock(nil)
	p, _, _ := newPublishHookProvider(t)
	if _, err := p.TopicCreate(ctx, newNR(map[string]any{"name": "topics/existing"})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.SubscriptionCreate(ctx, newNR(map[string]any{
		"name": "subscriptions/existing", "body": map[string]any{"topic": "projects/proj/topics/existing", "expirationPolicy": map[string]any{}},
	})); err != nil {
		t.Fatal(err)
	}
	boundary := virtualtime.NewEffectBoundary()
	p.SetEffectBoundary(boundary)
	tr := virtualtime.NewVirtualTaskTracker("S-control", base)
	boundary.BindSlot(tr)
	assertFenced := func(name string, err error) {
		t.Helper()
		if !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
			t.Fatalf("%s error = %v, want AdvanceInProgress", name, err)
		}
	}
	_, err := p.TopicCreate(ctx, newNR(map[string]any{"name": "topics/new"}))
	assertFenced("topic create", err)
	_, err = p.TopicUpdate(ctx, newNR(map[string]any{"name": "topics/existing", "body": map[string]any{"updateMask": "labels", "topic": map[string]any{"labels": map[string]any{"a": "b"}}}}))
	assertFenced("topic update", err)
	_, err = p.TopicDelete(ctx, newNR(map[string]any{"name": "topics/existing"}))
	assertFenced("topic delete", err)
	_, err = p.TopicSetIamPolicy(ctx, newNR(map[string]any{"name": "topics/existing", "body": map[string]any{"bindings": []any{map[string]any{"role": "roles/pubsub.publisher", "members": []any{"user:a@example.com"}}}}}))
	assertFenced("topic iam", err)
	_, err = p.SubscriptionSetIamPolicy(ctx, newNR(map[string]any{"name": "subscriptions/existing", "body": map[string]any{"bindings": []any{map[string]any{"role": "roles/pubsub.subscriber", "members": []any{"user:a@example.com"}}}}}))
	assertFenced("subscription iam", err)
	_, err = p.EnsureEventarcTopic(ctx, "proj", "us-central1", "trig")
	assertFenced("eventarc ensure topic", err)
	_, err = p.EnsureEventarcSubscription(ctx, "proj", "us-central1", "trig", "projects/proj/topics/existing")
	assertFenced("eventarc ensure sub", err)
	if tr.Poisoned() {
		t.Fatalf("control-plane fence poisoned tracker: %+v", tr.Snapshot())
	}
	if _, err := p.TopicGet(ctx, newNR(map[string]any{"name": "topics/new"})); err == nil {
		t.Fatal("fenced topic create persisted")
	}
	got, err := p.TopicGet(ctx, newNR(map[string]any{"name": "topics/existing"}))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := got.Data["labels"]; ok {
		t.Fatalf("fenced topic update persisted labels: %v", got.Data)
	}
	boundary.ClearSlot(tr)
	tr.Close()
}

func TestEventarcDeleteCombinedFailureParity(t *testing.T) {
	ctx := context.Background()
	resources := &failingResourceStore{MemoryResourceStore: store.NewMemoryResourceStore()}
	messages := pubsubstore.NewMemoryMessages()
	enc := crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore())
	p := New(resources, messages, enc)
	fake := &providerVTClient{}
	p.setVirtualTimerClient(fake)
	if _, err := p.TopicCreate(ctx, newNR(map[string]any{"name": "topics/t"})); err != nil {
		t.Fatal(err)
	}
	id, err := p.EnsureEventarcSubscription(ctx, "proj", "us-central1", "trig", "projects/proj/topics/t")
	if err != nil {
		t.Fatal(err)
	}
	resDelErr := errors.New("eventarc sub delete failed")
	restoreErr := errors.New("eventarc timer restore failed")
	resources.mu.Lock()
	resources.failSubDel = resDelErr
	resources.mu.Unlock()
	fake.setRegisterErr(restoreErr)
	if err := p.DeleteEventarcSubscription(ctx, "proj", id); err == nil {
		t.Fatal("Eventarc delete succeeded; want combined failure")
	} else if !errors.Is(err, resDelErr) || !errors.Is(err, restoreErr) {
		t.Fatalf("eventarc combined error = %v, want both failures", err)
	}
}
