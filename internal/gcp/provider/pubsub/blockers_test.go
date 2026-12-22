package pubsub

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/crypto"
	pubsubcore "jaiscloud/internal/gcp/service/pubsub"
	kmsstore "jaiscloud/internal/gcp/store/kms"
	pubsubstore "jaiscloud/internal/gcp/store/pubsub"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

type fenceHookMessages struct {
	*pubsubstore.MemoryMessages
	mu     sync.Mutex
	onPull func()
}

func (f *fenceHookMessages) setPullHook(fn func()) {
	f.mu.Lock()
	f.onPull = fn
	f.mu.Unlock()
}

func (f *fenceHookMessages) Pull(ctx context.Context, queue string, maxMessages, ackDeadlineSec, retentionSec int, now time.Time) ([]pubsubstore.Message, error) {
	msgs, err := f.MemoryMessages.Pull(ctx, queue, maxMessages, ackDeadlineSec, retentionSec, now)
	f.mu.Lock()
	hook := f.onPull
	f.onPull = nil
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	return msgs, err
}

type failingDeleteMessages struct {
	*pubsubstore.MemoryMessages
	mu         sync.Mutex
	failDelete bool
	err        error
}

func (f *failingDeleteMessages) setFailDelete(v bool, err error) {
	f.mu.Lock()
	f.failDelete, f.err = v, err
	f.mu.Unlock()
}

func (f *failingDeleteMessages) Delete(ctx context.Context, queue, messageID string) error {
	f.mu.Lock()
	fail, err := f.failDelete, f.err
	f.mu.Unlock()
	if fail {
		return err
	}
	return f.MemoryMessages.Delete(ctx, queue, messageID)
}

type failingResourceStore struct {
	*store.MemoryResourceStore
	mu            sync.Mutex
	failSubDel    error
	failPolicyDel error
}

func (f *failingResourceStore) Delete(ctx context.Context, account, region, resourceType, id string) error {
	f.mu.Lock()
	failSub, failPolicy := f.failSubDel, f.failPolicyDel
	f.mu.Unlock()
	if resourceType == rtSubscription && failSub != nil {
		return failSub
	}
	if resourceType == rtSubscriptionPolicy && failPolicy != nil {
		return failPolicy
	}
	return f.MemoryResourceStore.Delete(ctx, account, region, resourceType, id)
}

func TestProviderSubscriptionPullPostProcessingSingleIdleTransactionFenceInterleave(t *testing.T) {
	ctx := context.Background()
	resources := store.NewMemoryResourceStore()
	baseMsgs := pubsubstore.NewMemoryMessages()
	msgs := &fenceHookMessages{MemoryMessages: baseMsgs}
	enc := crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore())
	p := New(resources, msgs, enc)
	t0 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: t0})
	defer clock.SetGlobalClock(nil)
	if _, err := p.TopicCreate(ctx, newNR(map[string]any{"name": "topics/t"})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.SubscriptionCreate(ctx, newNR(map[string]any{
		"name": "subscriptions/filtered",
		"body": map[string]any{"topic": "projects/proj/topics/t", "filter": `attributes.event_type = "match"`},
	})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.TopicPublish(ctx, newNR(map[string]any{
		"name": "topics/t", "body": map[string]any{"messages": []any{map[string]any{"data": "aGk="}}},
	})); err != nil {
		t.Fatal(err)
	}
	boundary := virtualtime.NewEffectBoundary()
	p.SetEffectBoundary(boundary)
	tr := virtualtime.NewVirtualTaskTracker("S-interleave", t0)

	bindStarted := make(chan struct{})
	bindDone := make(chan struct{})
	msgs.setPullHook(func() {
		go func() {
			close(bindStarted)
			boundary.BindSlot(tr)
			close(bindDone)
		}()
		<-bindStarted
		// Give BindSlot a chance to block on the Idle reservation. If the
		// claim transaction released its reservation before filter/DLQ
		// cleanup, BindSlot would fence the Delete below and poison the slot.
		time.Sleep(20 * time.Millisecond)
	})

	resp, err := p.SubscriptionPull(ctx, newNR(map[string]any{
		"name": "subscriptions/filtered", "body": map[string]any{"returnImmediately": true},
	}))
	if err != nil {
		t.Fatalf("pull with interleaved bind attempt: %v", err)
	}
	if got, _ := resp.Data["receivedMessages"].([]any); len(got) != 0 {
		t.Fatalf("filtered pull returned %d messages", len(got))
	}
	select {
	case <-bindDone:
	case <-time.After(2 * time.Second):
		t.Fatal("BindSlot did not complete after pull transaction")
	}
	if tr.Poisoned() || tr.UntrackedMutations() != 0 {
		t.Fatalf("post-processing escaped Idle transaction: %+v", tr.Snapshot())
	}
	if all, lerr := baseMsgs.List(ctx, "filtered"); lerr != nil || len(all) != 0 {
		t.Fatalf("filtered message not deleted inside transaction: %d, %v", len(all), lerr)
	}
	boundary.ClearSlot(tr)
	tr.Close()

	// Active fence before pull is rejected cleanly with no claim/no poison.
	if _, err := p.TopicPublish(ctx, newNR(map[string]any{
		"name": "topics/t", "body": map[string]any{"messages": []any{map[string]any{"data": "aGk="}}},
	})); err != nil {
		t.Fatal(err)
	}
	tr2 := virtualtime.NewVirtualTaskTracker("S-pre", t0)
	boundary.BindSlot(tr2)
	if _, err := p.SubscriptionPull(ctx, newNR(map[string]any{
		"name": "subscriptions/filtered", "body": map[string]any{"returnImmediately": true},
	})); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced pull error = %v, want AdvanceInProgress", err)
	}
	if tr2.Poisoned() {
		t.Fatalf("fenced pull poisoned tracker: %+v", tr2.Snapshot())
	}
	if all, _ := baseMsgs.List(ctx, "filtered"); len(all) != 1 {
		t.Fatalf("fenced pull mutated store: %d", len(all))
	}
	boundary.ClearSlot(tr2)
	tr2.Close()
}

func TestProviderExpirationCleanupFailureRetryAndOrphanCleanup(t *testing.T) {
	ctx := context.Background()
	resources := &failingResourceStore{MemoryResourceStore: store.NewMemoryResourceStore()}
	baseMsgs := pubsubstore.NewMemoryMessages()
	failMsgs := &failingDeleteMessages{MemoryMessages: baseMsgs}
	enc := crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore())
	p := New(resources, failMsgs, enc)
	fake := &providerVTClient{}
	p.setVirtualTimerClient(fake)
	t0 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: t0})
	defer clock.SetGlobalClock(nil)
	if _, err := p.TopicCreate(ctx, newNR(map[string]any{"name": "topics/t"})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.SubscriptionCreate(ctx, newNR(map[string]any{
		"name": "subscriptions/cleanup",
		"body": map[string]any{"topic": "projects/proj/topics/t", "expirationPolicy": map[string]any{"ttl": "86400s"}},
	})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.TopicPublish(ctx, newNR(map[string]any{
		"name": "topics/t", "body": map[string]any{"messages": []any{map[string]any{"data": "aGk="}}},
	})); err != nil {
		t.Fatal(err)
	}
	// Seed a subscription policy entry so policy cleanup errors are exercised.
	if err := resources.Create(ctx, "proj", store.GlobalRegion, store.ResourceEntry{Type: rtSubscriptionPolicy, ID: "cleanup", Data: []byte(`{}`)}); err != nil {
		t.Fatal(err)
	}
	due := t0.Add(24 * time.Hour)
	regs := fake.registersCopy()
	if len(regs) != 1 {
		t.Fatalf("registers = %d, want 1", len(regs))
	}
	wake := providerVTWake(regs[0].TimerID, due)
	clock.SetGlobalClock(clock.FixedClock{T: due})

	// Backlog delete failure: wake is incomplete, subscription stays, retry
	// succeeds and deletes everything.
	msgErr := errors.New("message delete failed")
	failMsgs.setFailDelete(true, msgErr)
	res, err := p.HandleVirtualWake(ctx, wake)
	if err != nil || res.Result != virtualtime.AckIncomplete {
		t.Fatalf("failing wake = %+v, %v; want AckIncomplete", res, err)
	}
	if _, err := p.SubscriptionGet(ctx, newNR(map[string]any{"name": "subscriptions/cleanup"})); err != nil {
		t.Fatalf("failed cleanup removed subscription identity: %v", err)
	}
	failMsgs.setFailDelete(false, nil)
	res, err = p.HandleVirtualWake(ctx, wake)
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("retry wake = %+v, %v; want AckOK", res, err)
	}
	if _, err := p.SubscriptionGet(ctx, newNR(map[string]any{"name": "subscriptions/cleanup"})); err == nil {
		t.Fatal("subscription survived successful retry")
	}
	if all, _ := baseMsgs.List(ctx, "cleanup"); len(all) != 0 {
		t.Fatalf("backlog survived retry: %d", len(all))
	}
	if _, err := resources.Get(ctx, "proj", store.GlobalRegion, rtSubscriptionPolicy, "cleanup"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("policy survived retry: %v", err)
	}

	// Policy delete failure surfaces and retries without deleting the
	// subscription identity.
	clock.SetGlobalClock(clock.FixedClock{T: t0})
	if _, err := p.SubscriptionCreate(ctx, newNR(map[string]any{
		"name": "subscriptions/policyfail",
		"body": map[string]any{"topic": "projects/proj/topics/t", "expirationPolicy": map[string]any{"ttl": "86400s"}},
	})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.TopicPublish(ctx, newNR(map[string]any{
		"name": "topics/t", "body": map[string]any{"messages": []any{map[string]any{"data": "aGk="}}},
	})); err != nil {
		t.Fatal(err)
	}
	if err := resources.Create(ctx, "proj", store.GlobalRegion, store.ResourceEntry{Type: rtSubscriptionPolicy, ID: "policyfail", Data: []byte(`{}`)}); err != nil {
		t.Fatal(err)
	}
	policyTimer := pubsubcore.SubscriptionExpireTimerID("proj", "policyfail", due)
	policyErr := errors.New("policy delete failed")
	resources.mu.Lock()
	resources.failPolicyDel = policyErr
	resources.mu.Unlock()
	clock.SetGlobalClock(clock.FixedClock{T: due})
	res, _ = p.HandleVirtualWake(ctx, providerVTWake(policyTimer, due))
	if res.Result != virtualtime.AckIncomplete {
		t.Fatalf("policy-failing wake = %+v, want AckIncomplete", res)
	}
	if _, err := p.SubscriptionGet(ctx, newNR(map[string]any{"name": "subscriptions/policyfail"})); err != nil {
		t.Fatalf("policy failure deleted subscription identity: %v", err)
	}
	resources.mu.Lock()
	resources.failPolicyDel = nil
	resources.mu.Unlock()
	res, err = p.HandleVirtualWake(ctx, providerVTWake(policyTimer, due))
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("policy retry wake = %+v, %v", res, err)
	}
	if _, err := resources.Get(ctx, "proj", store.GlobalRegion, rtSubscriptionPolicy, "policyfail"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("policy survived retry: %v", err)
	}

	// Resource already missing (orphan identity): wake still cleans backlog and
	// policy by parsed subscription id.
	clock.SetGlobalClock(clock.FixedClock{T: t0})
	if _, err := p.SubscriptionCreate(ctx, newNR(map[string]any{
		"name": "subscriptions/orphan",
		"body": map[string]any{"topic": "projects/proj/topics/t", "expirationPolicy": map[string]any{"ttl": "86400s"}},
	})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.TopicPublish(ctx, newNR(map[string]any{
		"name": "topics/t", "body": map[string]any{"messages": []any{map[string]any{"data": "aGk="}}},
	})); err != nil {
		t.Fatal(err)
	}
	if err := resources.Create(ctx, "proj", store.GlobalRegion, store.ResourceEntry{Type: rtSubscriptionPolicy, ID: "orphan", Data: []byte(`{}`)}); err != nil {
		t.Fatal(err)
	}
	allRegs := fake.registersCopy()
	orphanWake := providerVTWake(allRegs[len(allRegs)-1].TimerID, due)
	if err := resources.MemoryResourceStore.Delete(ctx, "proj", store.GlobalRegion, rtSubscription, "orphan"); err != nil {
		t.Fatal(err)
	}
	clock.SetGlobalClock(clock.FixedClock{T: due})
	res, err = p.HandleVirtualWake(ctx, orphanWake)
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("orphan wake = %+v, %v; want AckOK", res, err)
	}
	if all, _ := baseMsgs.List(ctx, "orphan"); len(all) != 0 {
		t.Fatalf("orphan backlog survived: %d", len(all))
	}
	if _, err := resources.Get(ctx, "proj", store.GlobalRegion, rtSubscriptionPolicy, "orphan"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("orphan policy survived: %v", err)
	}
}

func TestProviderDeleteCombinedResourceAndTimerRestoreFailure(t *testing.T) {
	ctx := context.Background()
	resources := &failingResourceStore{MemoryResourceStore: store.NewMemoryResourceStore()}
	messages := pubsubstore.NewMemoryMessages()
	enc := crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore())
	p := New(resources, messages, enc)
	fake := &providerVTClient{}
	p.setVirtualTimerClient(fake)
	t0 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: t0})
	defer clock.SetGlobalClock(nil)
	if _, err := p.TopicCreate(ctx, newNR(map[string]any{"name": "topics/t"})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.SubscriptionCreate(ctx, newNR(map[string]any{
		"name": "subscriptions/combined",
		"body": map[string]any{"topic": "projects/proj/topics/t", "expirationPolicy": map[string]any{"ttl": "86400s"}},
	})); err != nil {
		t.Fatal(err)
	}
	resDelErr := errors.New("resource delete failed")
	restoreErr := errors.New("timer restore failed")
	resources.mu.Lock()
	resources.failSubDel = resDelErr
	resources.mu.Unlock()
	fake.setRegisterErr(restoreErr)
	if _, err := p.SubscriptionDelete(ctx, newNR(map[string]any{"name": "subscriptions/combined"})); err == nil {
		t.Fatal("Delete succeeded; want combined failure")
	} else if !errors.Is(err, resDelErr) || !errors.Is(err, restoreErr) {
		t.Fatalf("combined delete error = %v, want both resource and timer-restore errors", err)
	}
	if _, err := p.SubscriptionGet(ctx, newNR(map[string]any{"name": "subscriptions/combined"})); err != nil {
		t.Fatalf("failed delete lost subscription: %v", err)
	}
}
