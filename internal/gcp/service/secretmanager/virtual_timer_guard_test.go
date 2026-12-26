package secretmanager

import (
	"context"
	"errors"
	"testing"
	"time"

	secretmanagerstore "jaiscloud/internal/gcp/store/secretmanager"
	"jaiscloud/internal/virtualtime"
)

func TestGuardSlotHelpers(t *testing.T) {
	ctx := context.Background()
	var nilSlot *GuardSlot
	if nilSlot.Get() != nil {
		t.Fatal("nil GuardSlot.Get != nil")
	}
	b1 := virtualtime.NewEffectBoundary()
	b2 := virtualtime.NewEffectBoundary()
	guardSlotSet(nil, b1)
	guardSlotSetIfNil(nil, b1)

	s := NewGuardSlot()
	guardSlotSetIfNil(s, nil)
	if s.Get() != nil {
		t.Fatal("SetIfNil(nil) set a boundary")
	}
	s.SetIfNil(b1)
	if s.Get() != b1 {
		t.Fatal("SetIfNil did not set an empty slot")
	}
	s.SetIfNil(b2)
	if s.Get() != b1 {
		t.Fatal("SetIfNil replaced a non-nil slot")
	}
	s.Set(b2)
	if s.Get() != b2 {
		t.Fatal("Set did not replace the slot")
	}

	// Nil callbacks are no-ops.
	if err := s.Mutate(ctx, "nil-fn", nil); err != nil {
		t.Fatalf("Mutate(nil) = %v", err)
	}
	if err := s.Effect(ctx, "nil-fn", nil); err != nil {
		t.Fatalf("Effect(nil) = %v", err)
	}

	// Without a boundary the slot runs callbacks directly.
	s.Set(nil)
	if err := s.Mutate(ctx, "direct", func() error { return nil }); err != nil {
		t.Fatalf("Mutate direct = %v", err)
	}
	wantErr := errors.New("boom")
	if err := s.Mutate(ctx, "direct-err", func() error { return wantErr }); !errors.Is(err, wantErr) {
		t.Fatalf("Mutate direct err = %v", err)
	}
	if err := s.Effect(ctx, "direct", func() error { return nil }); err != nil {
		t.Fatalf("Effect direct = %v", err)
	}
	if err := s.Effect(ctx, "direct-err", func() error { return wantErr }); !errors.Is(err, wantErr) {
		t.Fatalf("Effect direct err = %v", err)
	}

	// With an unfenced boundary both methods delegate to the boundary.
	s.Set(b1)
	if err := s.Mutate(ctx, "guarded", func() error { return nil }); err != nil {
		t.Fatalf("Mutate guarded = %v", err)
	}
	if err := s.Effect(ctx, "guarded", func() error { return nil }); err != nil {
		t.Fatalf("Effect guarded = %v", err)
	}

	// A fenced boundary rejects untracked calls and accepts slot-token calls.
	tracker := virtualtime.NewVirtualTaskTracker("S-guard", time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC))
	b2.BindSlot(tracker)
	s.Set(b2)
	if err := s.Mutate(ctx, "untracked", func() error { return nil }); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("Mutate untracked = %v, want incomplete", err)
	}
	slotCtx, _ := newSlotCtx(t)
	slotTracker := virtualtime.NewVirtualTaskTracker("S-guard-ok", time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC))
	b3 := virtualtime.NewEffectBoundary()
	b3.BindSlot(slotTracker)
	s.Set(b3)
	if err := s.Mutate(slotCtx, "tracked", func() error { return nil }); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		// token belongs to a different tracker: still rejected
		t.Fatalf("Mutate mismatched token = %v, want incomplete", err)
	}
	ownCtx, ownTracker := newSlotCtx(t)
	b4 := virtualtime.NewEffectBoundary()
	b4.BindSlot(ownTracker)
	s.Set(b4)
	if err := s.Mutate(ownCtx, "tracked-ok", func() error { return nil }); err != nil {
		t.Fatalf("Mutate tracked = %v", err)
	}
	if err := s.Effect(ownCtx, "tracked-ok", func() error { return nil }); err != nil {
		t.Fatalf("Effect tracked = %v", err)
	}
	tracker.Close()
	slotTracker.Close()
}

func TestEngineGuardAndEngineHelpers(t *testing.T) {
	ctx := context.Background()
	if engineGuardValue(nil) != nil {
		t.Fatal("engineGuardValue(nil) != nil")
	}
	setEngineGuard(nil, virtualtime.NewEffectBoundary())
	var nilEngine *LifecycleEngine
	nilEngine.RegisterHooks("x", LifecycleHooks{}, nil)
	nilEngine.SetEffectBoundary(virtualtime.NewEffectBoundary())

	bare := &LifecycleEngine{}
	if engineGuardValue(bare) != nil {
		t.Fatal("bare engine guard != nil")
	}
	setEngineGuard(bare, virtualtime.NewEffectBoundary())
	if len(bare.hookList()) != 0 {
		t.Fatal("bare engine hooks != empty")
	}
	if err := bare.mutate(ctx, "nil-fn", nil); err != nil {
		t.Fatalf("bare mutate(nil) = %v", err)
	}
	if err := bare.mutate(ctx, "direct", func() error { return nil }); err != nil {
		t.Fatalf("bare mutate = %v", err)
	}
	if err := bare.ensureGuard(ctx, "guard"); err != nil {
		t.Fatalf("bare ensureGuard = %v", err)
	}
	if err := bare.withIdle(ctx, "nil-fn", nil); err != nil {
		t.Fatalf("bare withIdle(nil) = %v", err)
	}
	ran := false
	if err := bare.withIdle(nil, "direct", func(c context.Context) error {
		if c == nil {
			t.Fatal("withIdle passed nil ctx")
		}
		ran = true
		return nil
	}); err != nil || !ran {
		t.Fatalf("bare withIdle = %v, ran=%v", err, ran)
	}

	st := secretmanagerstore.NewMemoryStore()
	e := NewLifecycleEngine(st, LifecycleHooks{})
	if engineGuardValue(e) != nil {
		t.Fatal("new engine guard != nil")
	}
	if e.Guard() != nil || e.currentBoundary() != nil {
		t.Fatal("new engine reported a boundary")
	}
	if e.IsVirtualMode() {
		t.Fatal("new engine is virtual")
	}
	// vt boundary is used when no guard is attached.
	b := virtualtime.NewEffectBoundary()
	fake := &smVTClient{}
	fake.setBoundary(b)
	e.SetVirtualTimerClient(fake)
	if !e.IsVirtualMode() {
		t.Fatal("attached engine is not virtual")
	}
	if e.Guard() != b || e.currentBoundary() != b {
		t.Fatal("Guard did not fall back to vt boundary")
	}
	if err := e.withIdle(ctx, "vt-boundary", func(c context.Context) error { return nil }); err != nil {
		t.Fatalf("withIdle vt boundary = %v", err)
	}

	// Guard precedence over vt boundary.
	g := virtualtime.NewEffectBoundary()
	e.SetEffectBoundary(g)
	if e.Guard() != g {
		t.Fatal("SetEffectBoundary did not take precedence")
	}
	e.SetEffectBoundary(nil)
	if e.Guard() != b {
		t.Fatal("clearing guard did not fall back to vt boundary")
	}

	// attachGuard / restoreGuard helpers.
	if err := e.restoreGuard(ctx, nil); err != nil {
		t.Fatalf("restoreGuard(nil) = %v", err)
	}
}

func TestEngineTimeSources(t *testing.T) {
	t0 := time.Date(2026, 2, 1, 3, 4, 5, 0, time.UTC)
	t1 := t0.Add(time.Hour)
	t2 := t0.Add(2 * time.Hour)
	lifecycleClock(t, t0)
	st := secretmanagerstore.NewMemoryStore()
	e := NewLifecycleEngine(st, LifecycleHooks{})

	if got := e.CurrentTime(); !got.Equal(t0) {
		t.Fatalf("CurrentTime(no vt) = %v, want %v", got, t0)
	}
	if got := e.currentTimeFromClient(nil); !got.Equal(t0) {
		t.Fatalf("currentTimeFromClient(nil) = %v, want %v", got, t0)
	}

	// A client without VisibleTime/CommittedTime falls back to clock.Now.
	e.SetVirtualTimerClient(&smVTClient{})
	if got := e.currentTime(); !got.Equal(t0) {
		t.Fatalf("currentTime(plain vt) = %v, want %v", got, t0)
	}

	timed := &smVTTimedClient{smVTClient: &smVTClient{}}
	e.SetVirtualTimerClient(timed)
	timed.setTimes(t1, t2)
	if got := e.currentTime(); !got.Equal(t1) {
		t.Fatalf("currentTime(visible) = %v, want %v", got, t1)
	}
	timed.setTimes(time.Time{}, t2)
	if got := e.currentTime(); !got.Equal(t2) {
		t.Fatalf("currentTime(committed) = %v, want %v", got, t2)
	}
	timed.setTimes(time.Time{}, time.Time{})
	if got := e.currentTime(); !got.Equal(t0) {
		t.Fatalf("currentTime(zero times) = %v, want %v", got, t0)
	}
}

func TestEngineHookRegistrationAndNotifications(t *testing.T) {
	ctx := context.Background()
	st := secretmanagerstore.NewMemoryStore()
	var calls []string
	var returnErr error
	active := false
	e := NewLifecycleEngine(st, LifecycleHooks{})
	e.RegisterHooks("transport", LifecycleHooks{
		NotifySecretDeleted: func(ctx context.Context, project, secretID string, sec secretmanagerstore.Secret) error {
			calls = append(calls, "deleted:"+secretID)
			return returnErr
		},
		NotifySecretRotated: func(ctx context.Context, project, secretID string, sec secretmanagerstore.Secret) error {
			calls = append(calls, "rotated:"+secretID)
			return returnErr
		},
		NotifyVersionDestroyed: func(ctx context.Context, project, secretID string, v secretmanagerstore.Version) error {
			calls = append(calls, "destroyed:"+secretID+"/"+v.VersionID)
			return returnErr
		},
	}, func() bool { return active })

	sec := secretmanagerstore.Secret{ID: "s"}
	ver := secretmanagerstore.Version{SecretID: "s", VersionID: "3"}
	if err := e.notifySecretDeleted(ctx, "p", "s", sec); err != nil {
		t.Fatalf("inactive deleted notify = %v", err)
	}
	if err := e.notifySecretRotated(ctx, "p", "s", sec); err != nil {
		t.Fatalf("inactive rotated notify = %v", err)
	}
	if err := e.notifyVersionDestroyed(ctx, "p", "s", ver); err != nil {
		t.Fatalf("inactive destroyed notify = %v", err)
	}
	if len(calls) != 0 {
		t.Fatalf("inactive hooks ran: %v", calls)
	}

	active = true
	if err := e.notifySecretDeleted(ctx, "p", "s", sec); err != nil {
		t.Fatalf("deleted notify = %v", err)
	}
	if err := e.notifySecretRotated(ctx, "p", "s", sec); err != nil {
		t.Fatalf("rotated notify = %v", err)
	}
	if err := e.notifyVersionDestroyed(ctx, "p", "s", ver); err != nil {
		t.Fatalf("destroyed notify = %v", err)
	}
	if len(calls) != 3 || calls[0] != "deleted:s" || calls[1] != "rotated:s" || calls[2] != "destroyed:s/3" {
		t.Fatalf("hook calls = %v", calls)
	}

	// Errors propagate to the lifecycle engine.
	returnErr = errors.New("publish failed")
	if err := e.notifySecretDeleted(ctx, "p", "s", sec); !errors.Is(err, returnErr) {
		t.Fatalf("deleted notify error = %v", err)
	}
	if err := e.notifySecretRotated(ctx, "p", "s", sec); !errors.Is(err, returnErr) {
		t.Fatalf("rotated notify error = %v", err)
	}
	if err := e.notifyVersionDestroyed(ctx, "p", "s", ver); !errors.Is(err, returnErr) {
		t.Fatalf("destroyed notify error = %v", err)
	}
	returnErr = nil

	// Re-registering the same id replaces its hooks.
	calls = nil
	e.RegisterHooks("transport", LifecycleHooks{
		NotifySecretDeleted: func(ctx context.Context, project, secretID string, sec secretmanagerstore.Secret) error {
			calls = append(calls, "replaced")
			return nil
		},
	}, nil)
	if err := e.notifySecretDeleted(ctx, "p", "s", sec); err != nil {
		t.Fatalf("replaced notify = %v", err)
	}
	if len(calls) != 1 || calls[0] != "replaced" {
		t.Fatalf("replaced hook calls = %v", calls)
	}
	if err := e.notifySecretRotated(ctx, "p", "s", sec); err != nil {
		t.Fatalf("rotated after replace = %v", err)
	}
	if err := e.notifyVersionDestroyed(ctx, "p", "s", ver); err != nil {
		t.Fatalf("destroyed after replace = %v", err)
	}

	// No matching hook returns nil.
	empty := NewLifecycleEngine(st, LifecycleHooks{})
	if err := empty.notifySecretDeleted(ctx, "p", "s", sec); err != nil {
		t.Fatalf("empty deleted = %v", err)
	}
	if err := empty.notifySecretRotated(ctx, "p", "s", sec); err != nil {
		t.Fatalf("empty rotated = %v", err)
	}
	if err := empty.notifyVersionDestroyed(ctx, "p", "s", ver); err != nil {
		t.Fatalf("empty destroyed = %v", err)
	}
}

func TestEngineTrackProject(t *testing.T) {
	ctx := context.Background()
	st := secretmanagerstore.NewMemoryStore()
	e := NewLifecycleEngine(st, LifecycleHooks{})
	e.projects = nil

	e.TrackProject("")
	if got := e.trackedProjects(ctx); len(got) != 0 {
		t.Fatalf("empty project tracked: %v", got)
	}
	e.TrackProject("z-project")
	e.TrackProject("a-project")
	if got := e.trackedProjects(ctx); len(got) != 2 || got[0] != "a-project" || got[1] != "z-project" {
		t.Fatalf("trackedProjects = %v", got)
	}

	if err := e.TrackProjectContext(ctx, ""); err != nil {
		t.Fatalf("TrackProjectContext empty = %v", err)
	}
	if err := e.TrackProjectContext(nil, "b-project"); err != nil {
		t.Fatalf("TrackProjectContext nil ctx = %v", err)
	}
	if err := e.recordProject(ctx, ""); err != nil {
		t.Fatalf("recordProject empty = %v", err)
	}
	slotCtx, _ := newSlotCtx(t)
	if err := e.TrackProjectContext(slotCtx, "slot-project"); err != nil {
		t.Fatalf("TrackProjectContext slot = %v", err)
	}
	if got := e.trackedProjects(ctx); len(got) != 4 {
		t.Fatalf("trackedProjects after additions = %v", got)
	}

	// Idle path with an attached boundary.
	e.SetEffectBoundary(virtualtime.NewEffectBoundary())
	if err := e.TrackProjectContext(ctx, "idle-project"); err != nil {
		t.Fatalf("TrackProjectContext idle = %v", err)
	}
	e.SetEffectBoundary(nil)
}
