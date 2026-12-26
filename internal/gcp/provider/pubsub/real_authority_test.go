package pubsub

import (
	"bytes"
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/crypto"
	kmsstore "jaiscloud/internal/gcp/store/kms"
	pubsubstore "jaiscloud/internal/gcp/store/pubsub"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

func TestRealAuthorityPubSubExpirationRestartReconcileAfterUpdates(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	defer clock.SetGlobalClock(nil)

	a := authority.New(authority.Config{
		WorldID:   "world-a",
		Epoch:     "E1",
		StartTime: base,
		Bindings: map[string]authority.Binding{
			"tok": {WorldID: "world-a", ParticipantID: "p1"},
		},
		Limits: authority.Limits{AckTimeoutMs: 2000},
	})
	srv := httptest.NewServer(authority.NewServer(a).Handler())
	t.Cleanup(srv.Close)
	client, err := virtualtime.NewClient(virtualtime.Config{
		SourceURL:             srv.URL,
		WorldID:               "world-a",
		ParticipantID:         "p1",
		Token:                 "tok",
		AllowInsecureLoopback: true,
		InitialConnectTimeout: 3 * time.Second,
	},
		virtualtime.WithHTTPClient(srv.Client()),
		virtualtime.WithRNG(func() float64 { return 0 }),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	connectCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Connect(connectCtx); err != nil {
		t.Fatalf("Connect: %v", err)
	}

	resources := store.NewMemoryResourceStore()
	messages := pubsubstore.NewMemoryMessages()
	enc := crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore())
	p := New(resources, messages, enc)
	if err := p.SetVirtualTimerContext(ctx, client); err != nil {
		t.Fatalf("attach: %v", err)
	}
	if _, err := p.TopicCreate(ctx, newNR(map[string]any{"name": "topics/t"})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.SubscriptionCreate(ctx, newNR(map[string]any{
		"name": "subscriptions/restart",
		"body": map[string]any{"topic": "projects/proj/topics/t", "expirationPolicy": map[string]any{"ttl": "86400s"}},
	})); err != nil {
		t.Fatalf("create: %v", err)
	}
	// Update expirationPolicy: registers a replacement timer with a new due /
	// idempotency key and cancels the old one.
	if _, err := p.SubscriptionUpdate(ctx, newNR(map[string]any{
		"name": "subscriptions/restart",
		"body": map[string]any{"updateMask": "expirationPolicy", "subscription": map[string]any{"expirationPolicy": map[string]any{"ttl": "172800s"}}},
	})); err != nil {
		t.Fatalf("update: %v", err)
	}
	if st := a.ControlStatus(); st.PendingTimers != 1 || st.Metrics.TimersRejected != 0 {
		t.Fatalf("authority after update: pending=%d rejected=%d", st.PendingTimers, st.Metrics.TimersRejected)
	}

	// Simulate a fresh process over restored state: new resource store/new
	// engine (not the shared in-memory engine) attached to the same authority
	// session, whose pending timer was registered after an update.
	var snap bytes.Buffer
	if err := resources.Snapshot(ctx, &snap); err != nil {
		t.Fatal(err)
	}
	restoredResources := store.NewMemoryResourceStore()
	if err := restoredResources.Restore(ctx, bytes.NewReader(snap.Bytes())); err != nil {
		t.Fatal(err)
	}
	restoredMessages := pubsubstore.NewMemoryMessages()
	p2 := New(restoredResources, restoredMessages, enc)
	if p2.ExpirationEngine() == p.ExpirationEngine() {
		t.Fatal("restart test did not construct a fresh expiration engine")
	}
	if err := p2.SetVirtualTimerContext(ctx, client); err != nil {
		t.Fatalf("restart reconcile after update: %v", err)
	}
	if st := a.ControlStatus(); st.PendingTimers != 1 || st.Metrics.TimersRejected != 0 {
		t.Fatalf("authority after restart reconcile: pending=%d rejected=%d", st.PendingTimers, st.Metrics.TimersRejected)
	}

	// The adopted pending timer still fires through the authority.
	runCtx, runCancel := context.WithCancel(context.Background())
	t.Cleanup(runCancel)
	go func() { _ = client.Run(runCtx, p2.HandleVirtualWake) }()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		for _, p := range a.ControlStatus().Participants {
			if p.ParticipantID == "p1" && p.StreamOpen {
				goto streamOpen
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("participant stream did not open")
streamOpen:
	due := base.Add(48 * time.Hour)
	if _, aerr := a.ControlAdvance(due); aerr != nil {
		t.Fatalf("ControlAdvance: %+v", aerr)
	}
	if _, err := p2.SubscriptionGet(ctx, newNR(map[string]any{"name": "subscriptions/restart"})); err == nil {
		t.Fatal("restored subscription still present after adopted timer fired")
	}
}
