package secretmanager

import (
	"context"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/crypto"
	kmsstore "jaiscloud/internal/gcp/store/kms"
	secretmanagerstore "jaiscloud/internal/gcp/store/secretmanager"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

func TestGRPCVirtualWiringNilLifecycleFallbacks(t *testing.T) {
	ctx := context.Background()
	at := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: at})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	secrets := secretmanagerstore.NewMemoryStore()
	svc := newServiceBase(secrets, store.NewMemoryResourceStore(),
		crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore()), "")
	fake := &grpcSMVTClient{}

	// No lifecycle engine: wiring setters and lifecycle calls are safe no-ops.
	svc.SetVirtualTimer(nil)
	if err := svc.SetVirtualTimerContext(ctx, nil); err != nil {
		t.Fatalf("SetVirtualTimerContext without lifecycle = %v", err)
	}
	if err := svc.SetVirtualTimerClient(fake); err != nil {
		t.Fatalf("SetVirtualTimerClient without lifecycle = %v", err)
	}
	svc.setVirtualTimerClient(fake)
	if err := svc.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatalf("ReconcileVirtualTimers without lifecycle = %v", err)
	}
	if err := svc.ResetVirtualState(ctx); err != nil {
		t.Fatalf("ResetVirtualState without lifecycle = %v", err)
	}
	due := at.Add(time.Hour)
	res, err := svc.HandleVirtualWake(ctx, gsmWake("missing", due))
	if err != nil {
		t.Fatalf("HandleVirtualWake without lifecycle err = %v", err)
	}
	if res.Result != virtualtime.AckIncomplete || res.Error == nil || res.Error.Code != string(virtualtime.CodeIncomplete) {
		t.Fatalf("HandleVirtualWake without lifecycle = %+v", res)
	}
	if got := svc.now(); !got.Equal(at) {
		t.Fatalf("now without lifecycle = %v, want %v", got, at)
	}
	// Empty project tracking is ignored.
	svc.trackProjectCtx(ctx, "")

	// The nil-engine constructor attaches the store's shared engine.
	svc2 := NewServiceWithLifecycleEngine(secrets, store.NewMemoryResourceStore(),
		crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore()), "proj", nil)
	if svc2.LifecycleEngine() == nil {
		t.Fatal("NewServiceWithLifecycleEngine(nil) left lifecycle nil")
	}
	svc3 := NewServiceWithLifecycleEngine(secretmanagerstore.NewMemoryStore(), store.NewMemoryResourceStore(),
		crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore()), "", svc2.LifecycleEngine())
	if svc3.LifecycleEngine() != svc2.LifecycleEngine() {
		t.Fatal("NewServiceWithLifecycleEngine did not reuse the supplied engine")
	}

	// SetLifecycleEngine(nil) reattaches an engine and honors an existing guard.
	fresh := newServiceBase(secretmanagerstore.NewMemoryStore(), store.NewMemoryResourceStore(),
		crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore()), "")
	boundary := virtualtime.NewEffectBoundary()
	fresh.guard.Set(boundary)
	fresh.SetLifecycleEngine(nil)
	if fresh.LifecycleEngine() == nil {
		t.Fatal("SetLifecycleEngine(nil) did not attach shared engine")
	}
	if fresh.LifecycleEngine().Guard() != boundary {
		t.Fatal("SetLifecycleEngine(nil) did not propagate guard slot boundary")
	}
	fresh.setVirtualTimerClient(fake)
	fresh.SetVirtualTimer(nil)
}

func TestGRPCVirtualWrapperEdgeBranches(t *testing.T) {
	ctx := context.Background()

	// Null-safe package helpers.
	if serviceGuardValue(nil) != nil || serviceGuardValue(&Service{}) != nil {
		t.Fatal("serviceGuardValue on nil service/guard slot must be nil")
	}
	setServiceGuard(nil, nil)
	setServiceGuard(&Service{}, nil)
	setServiceGuardIfNil(nil, nil)
	setServiceGuardIfNil(&Service{}, nil)

	svc := newServiceBase(secretmanagerstore.NewMemoryStore(), store.NewMemoryResourceStore(),
		crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore()), "")
	setServiceGuardIfNil(svc, virtualtime.NewEffectBoundary())
	first := serviceGuardValue(svc)
	if first == nil {
		t.Fatal("setServiceGuardIfNil did not populate nil slot")
	}
	second := virtualtime.NewEffectBoundary()
	setServiceGuardIfNil(svc, second)
	if serviceGuardValue(svc) != first {
		t.Fatal("setServiceGuardIfNil overwrote an existing boundary")
	}

	// mutate: nil callback and guard-slot mutation.
	if err := svc.mutate(ctx, "nil", nil); err != nil {
		t.Fatalf("mutate(nil) = %v", err)
	}
	ran := false
	if err := svc.mutate(ctx, "no-guard", func() error { ran = true; return nil }); err != nil || !ran {
		t.Fatalf("mutate without guard = %v ran=%v", err, ran)
	}
	boundary := virtualtime.NewEffectBoundary()
	tracker := virtualtime.NewVirtualTaskTracker("S-mutate", time.Now())
	boundary.BindSlot(tracker)
	svc.guard.Set(boundary)
	ran = false
	if err := tracker.TrackKind(ctx, virtualtime.TaskMutation, "wrap", func(tctx context.Context) error {
		return svc.mutate(tctx, "guarded", func() error { ran = true; return nil })
	}); err != nil || !ran {
		t.Fatalf("mutate with guard = %v ran=%v", err, ran)
	}
	if !tracker.Quiescent() {
		t.Fatalf("tracker after mutate = %+v", tracker.Snapshot())
	}
	boundary.ClearSlot(tracker)
	tracker.Close()
	svc.guard.Set(boundary)

	// withIdle: nil callback, nil context, lifecycle-only guard and service guard.
	if err := svc.withIdle(ctx, "nil-fn", nil); err != nil {
		t.Fatalf("withIdle(nil fn) = %v", err)
	}
	called := false
	if err := svc.withIdle(nil, "background", func(context.Context) error { called = true; return nil }); err != nil || !called {
		t.Fatalf("withIdle(nil ctx) = %v called=%v", err, called)
	}

	lifecycleOnly := newServiceBase(secretmanagerstore.NewMemoryStore(), store.NewMemoryResourceStore(),
		crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore()), "")
	svc2 := NewServiceWithLifecycleEngine(secretmanagerstore.NewMemoryStore(), store.NewMemoryResourceStore(),
		crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore()), "", nil)
	lc := svc2.LifecycleEngine()
	boundary2 := virtualtime.NewEffectBoundary()
	lc.SetEffectBoundary(boundary2)
	called = false
	if err := lifecycleOnly.withIdle(ctx, "lc-only", func(context.Context) error { called = true; return nil }); err != nil || !called {
		t.Fatalf("withIdle without guard = %v called=%v", err, called)
	}
	// A service whose only lifecycle guard is set uses the boundary's Idle path.
	svc2.guard.Set(nil)
	lc.SetEffectBoundary(boundary2)
	called = false
	if err := svc2.withIdle(ctx, "lc-boundary", func(context.Context) error { called = true; return nil }); err != nil || !called {
		t.Fatalf("withIdle lifecycle guard = %v called=%v", err, called)
	}

	// effect: nil callback, no guard, lifecycle guard and service guard.
	if err := svc.effect(ctx, "nil-fn", nil); err != nil {
		t.Fatalf("effect(nil fn) = %v", err)
	}
	lifecycleOnly.guard.Set(nil)
	called = false
	if err := lifecycleOnly.effect(ctx, "unguarded", func() error { called = true; return nil }); err != nil || !called {
		t.Fatalf("effect without guard = %v called=%v", err, called)
	}
	lifecycleOnly.guard.Set(boundary2)
	lc.SetEffectBoundary(boundary2)
	called = false
	if err := lifecycleOnly.effect(ctx, "service-guard", func() error { called = true; return nil }); err != nil || !called {
		t.Fatalf("effect service guard = %v called=%v", err, called)
	}
	svc3 := NewServiceWithLifecycleEngine(secretmanagerstore.NewMemoryStore(), store.NewMemoryResourceStore(),
		crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore()), "", nil)
	svc3.guard.Set(nil)
	lc3 := svc3.LifecycleEngine()
	lc3.SetEffectBoundary(boundary2)
	called = false
	if err := svc3.effect(ctx, "lifecycle-guard", func() error { called = true; return nil }); err != nil || !called {
		t.Fatalf("effect lifecycle guard = %v called=%v", err, called)
	}
}

func TestGRPCVirtualHookNotificationsAndSyncGuard(t *testing.T) {
	ctx := context.Background()
	at := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: at})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	secrets := secretmanagerstore.NewMemoryStore()
	svc := NewServiceWithLifecycleEngine(secrets, store.NewMemoryResourceStore(),
		crypto.NewEnvelopeEncryptor(kmsstore.NewMemoryStore()), "", nil)
	pub := &grpcFakePublisher{}
	svc.SetEventPublisher(pub)

	sec := secretmanagerstore.Secret{
		ID: "s", NextVer: 2, CreateTime: at,
		Topics: []string{"projects/proj/topics/t"},
	}
	if err := secrets.CreateSecret(ctx, "proj", "s", sec); err != nil {
		t.Fatal(err)
	}
	if err := secrets.CreateVersion(ctx, "proj", secretmanagerstore.Version{
		SecretID: "s", VersionID: "1", State: "DESTROYED", CreateTime: at,
	}); err != nil {
		t.Fatal(err)
	}
	if err := svc.lifecycleNotifySecretDeleted(ctx, "proj", "s", sec); err != nil {
		t.Fatalf("lifecycleNotifySecretDeleted: %v", err)
	}
	if err := svc.lifecycleNotifySecretRotated(ctx, "proj", "s", sec); err != nil {
		t.Fatalf("lifecycleNotifySecretRotated: %v", err)
	}
	if err := svc.lifecycleNotifyVersionDestroyed(ctx, "proj", "s", storeVersion{
		SecretID: "s", VersionID: "1", State: "DESTROYED", CreateTime: at,
	}); err != nil {
		t.Fatalf("lifecycleNotifyVersionDestroyed: %v", err)
	}
	// Missing parent secret is tolerated (no notification).
	if err := svc.lifecycleNotifyVersionDestroyed(ctx, "proj", "absent", storeVersion{
		SecretID: "absent", VersionID: "1", State: "DESTROYED", CreateTime: at,
	}); err != nil {
		t.Fatalf("lifecycleNotifyVersionDestroyed missing parent: %v", err)
	}

	// A poisoned boundary rejects hook effects before notifying.
	boundary := virtualtime.NewEffectBoundary()
	tracker := virtualtime.NewVirtualTaskTracker("S-hooks", at)
	tracker.Poison("test")
	boundary.BindSlot(tracker)
	svc.SetEffectBoundary(boundary)
	for name, fn := range map[string]func() error{
		"deleted": func() error { return svc.lifecycleNotifySecretDeleted(ctx, "proj", "s", sec) },
		"rotated": func() error { return svc.lifecycleNotifySecretRotated(ctx, "proj", "s", sec) },
		"destroy": func() error {
			return svc.lifecycleNotifyVersionDestroyed(ctx, "proj", "s", storeVersion{SecretID: "s", VersionID: "1"})
		},
	} {
		if err := fn(); err == nil {
			t.Fatalf("poisoned %s hook unexpectedly succeeded", name)
		}
	}
	boundary.ClearSlot(tracker)
	tracker.Close()

	// syncGuardFromLifecycle copies a lifecycle-only boundary into an empty
	// service guard slot and is a no-op once the slot is populated.
	svc.SetEffectBoundary(nil)
	svc.LifecycleEngine().SetEffectBoundary(boundary)
	if err := svc.syncGuardFromLifecycle(ctx); err != nil {
		t.Fatalf("syncGuardFromLifecycle: %v", err)
	}
	if serviceGuardValue(svc) != boundary {
		t.Fatal("syncGuardFromLifecycle did not copy lifecycle boundary")
	}
	if err := svc.syncGuardFromLifecycle(ctx); err != nil {
		t.Fatalf("second syncGuardFromLifecycle: %v", err)
	}
	_ = pub
}

func TestSplitSecretResourceInvalidVariants(t *testing.T) {
	bad := []string{
		"",
		"projects",
		"projects/",
		"projects/p",
		"projects/p/secrets",
		"projects/p/secrets/",
		"projects/p/secrets/s/versions",
		"projects/p/secrets/s/versions/",
		"projects/p/secrets/s/extra/x",
		"projects/p/locations",
		"projects/p/locations//secrets/s",
		"projects/p/locations/l/secrets",
		"projects/p/other/s",
	}
	for _, name := range bad {
		if _, _, _, ok := splitSecretResource(name); ok {
			t.Errorf("splitSecretResource(%q) accepted invalid name", name)
		}
	}
	if project, key, ver, ok := splitSecretResource("projects/p/locations/eu/secrets/s/versions/2"); !ok || project != "p" || key != "locations/eu/secrets/s" || ver != "2" {
		t.Errorf("regional split = %q/%q/%q/%v", project, key, ver, ok)
	}
	if !strings.HasPrefix(secretName("p", "s"), "projects/p/secrets/") {
		t.Error("secretName shape changed")
	}
	if got := versionName("p", "s", "1"); got != "projects/p/secrets/s/versions/1" {
		t.Errorf("versionName = %q", got)
	}
}
