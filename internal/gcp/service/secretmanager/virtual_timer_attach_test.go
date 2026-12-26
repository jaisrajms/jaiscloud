package secretmanager

import (
	"context"
	"errors"
	"testing"
	"time"

	secretmanagerstore "jaiscloud/internal/gcp/store/secretmanager"
	"jaiscloud/internal/virtualtime"
)

func TestSetVirtualTimerNilAndSameClient(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	lifecycleClock(t, t0)
	st := secretmanagerstore.NewMemoryStore()
	e := NewLifecycleEngine(st, LifecycleHooks{})

	e.SetVirtualTimer(nil)
	e.SetVirtualTimerContext(ctx, nil)
	e.SetVirtualTimerContext(ctx, &virtualtime.Client{})
	e.SetVirtualTimerClient(nil)
	if err := e.SetVirtualTimerClientContext(nil, nil); err != nil {
		t.Fatalf("SetVirtualTimerClientContext nil = %v", err)
	}
	if err := e.SetVirtualTimerContext(ctx, nil); err != nil {
		t.Fatalf("SetVirtualTimerContext nil = %v", err)
	}

	// Same non-nil client triggers reconciliation.
	e.TrackProject("proj")
	mustSecret(t, st, "proj", "s", secretmanagerstore.Secret{ExpireTime: t0.Add(time.Hour)})
	fake := &smVTClient{}
	if err := e.SetVirtualTimerClientContext(ctx, fake); err != nil {
		t.Fatalf("attach fake: %v", err)
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("registers on first attach = %d, want 1", got)
	}
	if err := e.SetVirtualTimerClientContext(ctx, fake); err != nil {
		t.Fatalf("re-attach same fake: %v", err)
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("unchanged same-client reconcile re-registered: %d", got)
	}
	e.timerMu.Lock()
	e.timers = make(map[string]TimerState)
	e.slots = make(map[string]string)
	e.timerMu.Unlock()
	if err := e.SetVirtualTimerClientContext(ctx, fake); err != nil {
		t.Fatalf("re-attach same fake after clear: %v", err)
	}
	if got := len(fake.registersCopy()); got != 2 {
		t.Fatalf("registers after same-client reconcile = %d, want 2", got)
	}

	// Fenced guard rejects attach without a token; the wrapper logs and ignores.
	boundary := virtualtime.NewEffectBoundary()
	tracker := virtualtime.NewVirtualTaskTracker("S-fence", t0)
	boundary.BindSlot(tracker)
	e.SetEffectBoundary(boundary)
	if err := e.SetVirtualTimerClientContext(ctx, fake); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced attach = %v, want advance-in-progress", err)
	}
	e.SetVirtualTimer(&virtualtime.Client{})
	e.SetVirtualTimerClient(fake)
	if err := e.SetVirtualTimerContext(ctx, nil); err == nil {
		t.Fatal("fenced nil attach succeeded")
	}
	tracker.Close()

	// A fenced client boundary is rejected before any state change.
	e2 := NewLifecycleEngine(st, LifecycleHooks{})
	clientBoundary := virtualtime.NewEffectBoundary()
	clientTracker := virtualtime.NewVirtualTaskTracker("S-client-fence", t0)
	clientBoundary.BindSlot(clientTracker)
	fencedClient := &smVTClient{}
	fencedClient.setBoundary(clientBoundary)
	if err := e2.SetVirtualTimerClientContext(ctx, fencedClient); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced client attach = %v, want advance-in-progress", err)
	}
	clientTracker.Close()
}

func TestSetVirtualTimerAttachReconcileAndObsoleteCancel(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	lifecycleClock(t, t0)
	st := secretmanagerstore.NewMemoryStore()
	e := NewLifecycleEngine(st, LifecycleHooks{})
	e.TrackProject("proj")
	rot := &secretmanagerstore.Rotation{
		NextRotationTime: t0.Add(time.Hour).Format(time.RFC3339Nano),
		RotationPeriod:   "3600s",
	}
	mustSecret(t, st, "proj", "s", secretmanagerstore.Secret{
		ExpireTime: t0.Add(2 * time.Hour),
		Rotation:   rot,
	})

	oldFake := &smVTClient{}
	bOld := virtualtime.NewEffectBoundary()
	oldFake.setBoundary(bOld)
	if err := e.SetVirtualTimerClientContext(ctx, oldFake); err != nil {
		t.Fatalf("attach old: %v", err)
	}
	if len(oldFake.registersCopy()) != 2 {
		t.Fatalf("old registers = %d, want 2", len(oldFake.registersCopy()))
	}
	if e.Guard() != bOld {
		t.Fatal("attach did not seed the guard from the client boundary")
	}

	// Move both schedules so the replacement client registers new timers and
	// the old client's timers become obsolete.
	sec, err := st.GetSecret(ctx, "proj", "s")
	if err != nil {
		t.Fatal(err)
	}
	sec.ExpireTime = t0.Add(3 * time.Hour)
	sec.Rotation = &secretmanagerstore.Rotation{
		NextRotationTime: t0.Add(4 * time.Hour).Format(time.RFC3339Nano),
		RotationPeriod:   "3600s",
	}
	if err := st.UpdateSecret(ctx, "proj", "s", sec); err != nil {
		t.Fatal(err)
	}
	newFake := &smVTClient{}
	if err := e.SetVirtualTimerClientContext(ctx, newFake); err != nil {
		t.Fatalf("attach new: %v", err)
	}
	if len(newFake.registersCopy()) != 2 {
		t.Fatalf("new registers = %d, want 2", len(newFake.registersCopy()))
	}
	if cancels := oldFake.cancelsCopy(); len(cancels) != 2 {
		t.Fatalf("old cancels = %v, want the 2 obsolete timers", cancels)
	}

	// Obsolete cancellation failure stops the attach and returns the error.
	sec.ExpireTime = t0.Add(5 * time.Hour)
	sec.Rotation = &secretmanagerstore.Rotation{
		NextRotationTime: t0.Add(6 * time.Hour).Format(time.RFC3339Nano),
		RotationPeriod:   "3600s",
	}
	if err := st.UpdateSecret(ctx, "proj", "s", sec); err != nil {
		t.Fatal(err)
	}
	newFake.setCancelErr(errors.New("obsolete cancel failed"))
	thirdFake := &smVTClient{}
	if err := e.SetVirtualTimerClientContext(ctx, thirdFake); err == nil {
		t.Fatal("attach with obsolete cancel failure succeeded")
	}
}

func TestSetVirtualTimerDetachClearsTimersAndRestoresGuard(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	lifecycleClock(t, t0)
	st := secretmanagerstore.NewMemoryStore()
	e := NewLifecycleEngine(st, LifecycleHooks{})
	e.TrackProject("proj")
	mustSecret(t, st, "proj", "s", secretmanagerstore.Secret{ExpireTime: t0.Add(time.Hour)})

	fake := &smVTClient{}
	if err := e.SetVirtualTimerClientContext(ctx, fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	if len(fake.registersCopy()) != 1 {
		t.Fatalf("registers = %d, want 1", len(fake.registersCopy()))
	}

	// Cancellation failure aborts detach and leaves state intact.
	fake.setCancelErr(errors.New("cancel failed"))
	if err := e.SetVirtualTimerClientContext(ctx, nil); err == nil {
		t.Fatal("detach with cancel failure succeeded")
	}
	if !e.IsVirtualMode() {
		t.Fatal("failed detach cleared the virtual client")
	}
	fake.setCancelErr(nil)

	// Successful detach cancels tracked timers, clears local state, and
	// restores a guard changed during cancellation.
	oldGuard := virtualtime.NewEffectBoundary()
	newGuard := virtualtime.NewEffectBoundary()
	e.SetEffectBoundary(oldGuard)
	fake.setCancelHook(func(string) error {
		e.SetEffectBoundary(newGuard)
		return nil
	})
	if err := e.SetVirtualTimerClientContext(ctx, nil); err != nil {
		t.Fatalf("detach: %v", err)
	}
	if e.IsVirtualMode() {
		t.Fatal("detach left virtual mode attached")
	}
	if len(fake.cancelsCopy()) != 1 {
		t.Fatalf("detach cancels = %v, want 1", fake.cancelsCopy())
	}
	if e.Guard() != oldGuard {
		t.Fatal("detach did not restore the previous guard")
	}
	if snap := e.snapshotTimers(); len(snap.timers) != 0 || snap.vt != nil {
		t.Fatalf("detach left timer state: %+v", snap)
	}

	// Detaching a client with no tracked timers skips authority cancellation.
	emptyFake := &smVTClient{}
	if err := e.SetVirtualTimerClientContext(ctx, emptyFake); err != nil {
		t.Fatalf("attach empty: %v", err)
	}
	// Remove the secret's tracked timer so the next detach has nothing to cancel.
	e.timerMu.Lock()
	e.timers = make(map[string]TimerState)
	e.slots = make(map[string]string)
	e.timerMu.Unlock()
	if err := e.SetVirtualTimerClientContext(ctx, nil); err != nil {
		t.Fatalf("detach empty: %v", err)
	}
	if len(emptyFake.cancelsCopy()) != 0 {
		t.Fatalf("empty detach canceled %v", emptyFake.cancelsCopy())
	}
}

func TestSetVirtualTimerRollbackCompensation(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	lifecycleClock(t, t0)
	st := secretmanagerstore.NewMemoryStore()
	e := NewLifecycleEngine(st, LifecycleHooks{})
	e.TrackProject("proj")
	mustSecret(t, st, "proj", "s", secretmanagerstore.Secret{
		ExpireTime: t0.Add(time.Hour),
		Rotation: &secretmanagerstore.Rotation{
			NextRotationTime: t0.Add(2 * time.Hour).Format(time.RFC3339Nano),
			RotationPeriod:   "3600s",
		},
	})

	// The second registration fails; the first timer cannot be rolled back by
	// the sync scope, so compensation cancels it at the authority layer.
	fake := &smVTClient{}
	fake.setRegisterHook(func(req virtualtime.TimerRegisterRequest) error {
		if req.Kind == TimerKindSecretRotate {
			return errors.New("rotate register failed")
		}
		return nil
	})
	cancelCalls := 0
	fake.setCancelHook(func(string) error {
		cancelCalls++
		if cancelCalls == 1 {
			return errors.New("first cancel failed")
		}
		return nil
	})
	err := e.SetVirtualTimerClientContext(ctx, fake)
	if err == nil {
		t.Fatal("attach with failing reconcile succeeded")
	}
	if cancelCalls != 2 {
		t.Fatalf("cancel calls = %d, want 2 (rollback + compensation)", cancelCalls)
	}
	if len(fake.cancelsCopy()) != 1 {
		t.Fatalf("successful cancels = %v, want the compensated timer", fake.cancelsCopy())
	}
	if e.IsVirtualMode() {
		t.Fatal("failed attach left the new client attached")
	}

	// Now fail compensation cancellation plus the rollback replace call by
	// fencing the guard from inside the registration hook.
	e2 := NewLifecycleEngine(st, LifecycleHooks{})
	e2.TrackProject("proj")
	fenced := virtualtime.NewEffectBoundary()
	tracker := virtualtime.NewVirtualTaskTracker("S-rollback", t0)
	fenced.BindSlot(tracker)
	fake2 := &smVTClient{}
	fake2.setRegisterHook(func(req virtualtime.TimerRegisterRequest) error {
		if req.Kind == TimerKindSecretRotate {
			e2.SetEffectBoundary(fenced)
			return errors.New("rotate register failed")
		}
		return nil
	})
	c2 := 0
	fake2.setCancelHook(func(string) error {
		c2++
		if c2 == 2 {
			return errors.New("compensate cancel failed")
		}
		return nil
	})
	err = e2.SetVirtualTimerClientContext(ctx, fake2)
	if err == nil {
		t.Fatal("attach with rollback failures succeeded")
	}
	if c2 != 2 {
		t.Fatalf("cancel calls = %d, want 2", c2)
	}
	tracker.Close()
	e2.SetEffectBoundary(nil)
}

func TestSecretFenceContextAllowed(t *testing.T) {
	ctx, _ := newSlotCtx(t)
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	b := virtualtime.NewEffectBoundary()
	if err := secretFenceContextAllowed(ctx, nil, "op"); err != nil {
		t.Fatalf("nil boundary = %v", err)
	}
	if err := secretFenceContextAllowed(ctx, b, "op"); err != nil {
		t.Fatalf("unfenced boundary = %v", err)
	}
	tracker := virtualtime.NewVirtualTaskTracker("S-allowed", t0)
	b.BindSlot(tracker)
	if err := secretFenceContextAllowed(context.Background(), b, "op"); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced without slot = %v", err)
	}
	if err := secretFenceContextAllowed(ctx, b, "op"); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced slot without token = %v", err)
	}
	wakeCtx := vtWithWakeToken(ctx, "wake-1")
	if err := secretFenceContextAllowed(wakeCtx, b, "op"); err != nil {
		t.Fatalf("fenced slot + wake = %v", err)
	}
	drainCtx := vtWithDrainToken(ctx, "drain-1")
	if err := secretFenceContextAllowed(drainCtx, b, "op"); err != nil {
		t.Fatalf("fenced slot + drain = %v", err)
	}
	if err := secretFenceContextAllowed(vtWithDrainToken(context.Background(), "drain"), b, "op"); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced drain without slot = %v", err)
	}
	tracker.Close()
}
