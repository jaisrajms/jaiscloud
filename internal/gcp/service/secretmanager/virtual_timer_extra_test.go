package secretmanager

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	secretmanagerstore "jaiscloud/internal/gcp/store/secretmanager"
	"jaiscloud/internal/virtualtime"
)

func TestReconcileExtraPaths(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	lifecycleClock(t, t0)

	// Due sorting (different due instants) and nil-context reconcile.
	st := secretmanagerstore.NewMemoryStore()
	mustSecret(t, st, "proj", "late", secretmanagerstore.Secret{ExpireTime: t0.Add(-time.Hour)})
	mustSecret(t, st, "proj", "early", secretmanagerstore.Secret{ExpireTime: t0.Add(-2 * time.Hour)})
	e := NewLifecycleEngine(st, LifecycleHooks{})
	fake := &smVTClient{}
	e.timerMu.Lock()
	e.vt = fake
	e.timerMu.Unlock()
	e.TrackProject("proj")
	if err := e.ReconcileVirtualTimers(nil); err != nil {
		t.Fatalf("reconcile nil ctx = %v", err)
	}
	for _, id := range []string{"early", "late"} {
		if _, err := st.GetSecret(ctx, "proj", id); !errors.Is(err, secretmanagerstore.ErrNoSuchSecret) {
			t.Fatalf("secret %s not deleted: %v", id, err)
		}
	}

	// Destroy event mutate failure (guard fenced from GetVersion hook).
	st2 := secretmanagerstore.NewMemoryStore()
	mustSecret(t, st2, "proj", "dest", secretmanagerstore.Secret{},
		secretmanagerstore.Version{VersionID: "1", State: "DISABLED", ScheduledDestroyTime: t0})
	fenced := virtualtime.NewEffectBoundary()
	tracker := virtualtime.NewVirtualTaskTracker("S-rec-destroy-mut", t0)
	fenced.BindSlot(tracker)
	var e2 *LifecycleEngine
	faults := &smStoreFaults{
		getVersion: func(project, secretID, versionID string) error {
			if secretID == "dest" {
				e2.SetEffectBoundary(fenced)
			}
			return nil
		},
	}
	e2 = NewLifecycleEngine(&smFaultStore{Store: st2, faults: faults}, LifecycleHooks{})
	fake2 := &smVTClient{}
	e2.timerMu.Lock()
	e2.vt = fake2
	e2.timerMu.Unlock()
	e2.TrackProject("proj")
	if err := e2.ReconcileVirtualTimers(ctx); err == nil {
		t.Fatal("reconcile destroy mutate failure = nil")
	}
	e2.SetEffectBoundary(nil)
	tracker.Close()

	// Deleted-ref sync failure is returned.
	st3 := secretmanagerstore.NewMemoryStore()
	mustSecret(t, st3, "proj", "del", secretmanagerstore.Secret{ExpireTime: t0})
	e3 := NewLifecycleEngine(st3, LifecycleHooks{})
	fake3 := &smVTClient{}
	e3.timerMu.Lock()
	e3.vt = fake3
	e3.timerMu.Unlock()
	if err := e3.SyncSecretTimers(ctx, "proj", secretmanagerstore.Secret{
		ID: "del", ExpireTime: t0.Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	fake3.setCancelErr(errors.New("cancel deleted failed"))
	e3.TrackProject("proj")
	if err := e3.ReconcileVirtualTimers(ctx); err == nil || !strings.Contains(err.Error(), "cancel deleted failed") {
		t.Fatalf("reconcile deleted sync error = %v", err)
	}
}

func TestAttachCompensateReusedAndDetachReplaceError(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	lifecycleClock(t, t0)

	// Old snapshot contains a timer that the new client re-registers before a
	// second registration fails; compensation skips the reused timer and the
	// rollback restores the old snapshot (copying timers/slots/generations).
	st := secretmanagerstore.NewMemoryStore()
	mustSecret(t, st, "proj", "s", secretmanagerstore.Secret{ExpireTime: t0.Add(2 * time.Hour)})
	e := NewLifecycleEngine(st, LifecycleHooks{})
	e.TrackProject("proj")
	oldFake := &smVTClient{}
	if err := e.SetVirtualTimerClientContext(ctx, oldFake); err != nil {
		t.Fatalf("attach old: %v", err)
	}
	e.timerMu.Lock()
	e.timerGen[expireSlot("proj", "s")] = 5
	e.timerMu.Unlock()
	sec, err := st.GetSecret(ctx, "proj", "s")
	if err != nil {
		t.Fatal(err)
	}
	sec.Rotation = &secretmanagerstore.Rotation{
		NextRotationTime: t0.Add(3 * time.Hour).Format(time.RFC3339Nano),
		RotationPeriod:   "3600s",
	}
	if err := st.UpdateSecret(ctx, "proj", "s", sec); err != nil {
		t.Fatal(err)
	}
	newFake := &smVTClient{}
	newFake.setRegisterHook(func(req virtualtime.TimerRegisterRequest) error {
		if req.Kind == TimerKindSecretRotate {
			return errors.New("rotate register failed")
		}
		return nil
	})
	newFake.setCancelErr(errors.New("rollback cancel failed"))
	if err := e.SetVirtualTimerClientContext(ctx, newFake); err == nil {
		t.Fatal("attach with reused compensation failure succeeded")
	}
	if e.virtualClient() != oldFake {
		t.Fatal("failed attach did not restore the old client")
	}
	e.timerMu.Lock()
	if _, ok := e.timers[SecretExpireTimerID("proj", "s", t0.Add(2*time.Hour))]; !ok {
		e.timerMu.Unlock()
		t.Fatalf("rollback did not restore old timer state: %+v", e.timers)
	}
	if e.timerGen[expireSlot("proj", "s")] != 5 {
		e.timerMu.Unlock()
		t.Fatalf("rollback timerGen = %d, want 5", e.timerGen[expireSlot("proj", "s")])
	}
	e.timerMu.Unlock()

	// Detach cancellation hook fences the guard, making the replace call fail.
	st2 := secretmanagerstore.NewMemoryStore()
	mustSecret(t, st2, "proj", "s", secretmanagerstore.Secret{ExpireTime: t0.Add(time.Hour)})
	e2 := NewLifecycleEngine(st2, LifecycleHooks{})
	e2.TrackProject("proj")
	fake2 := &smVTClient{}
	if err := e2.SetVirtualTimerClientContext(ctx, fake2); err != nil {
		t.Fatal(err)
	}
	fenced := virtualtime.NewEffectBoundary()
	tracker := virtualtime.NewVirtualTaskTracker("S-detach-replace", t0)
	fenced.BindSlot(tracker)
	fake2.setCancelHook(func(string) error {
		e2.SetEffectBoundary(fenced)
		return nil
	})
	if err := e2.SetVirtualTimerClientContext(ctx, nil); err == nil {
		t.Fatal("detach replace failure succeeded")
	}
	e2.SetEffectBoundary(nil)
	tracker.Close()

	// Reconcile guard error and syncTimers guard error and retire guard error.
	e3 := NewLifecycleEngine(secretmanagerstore.NewMemoryStore(), LifecycleHooks{})
	fake3 := &smVTClient{}
	e3.timerMu.Lock()
	e3.vt = fake3
	e3.timerMu.Unlock()
	fenced2 := virtualtime.NewEffectBoundary()
	tracker2 := virtualtime.NewVirtualTaskTracker("S-guard-errors", t0)
	fenced2.BindSlot(tracker2)
	e3.SetEffectBoundary(fenced2)
	if err := e3.syncTimersTx(ctx, func(string) bool { return true }, nil); err == nil {
		t.Fatal("syncTimers guard error swallowed")
	}
	if err := e3.retireSecretTimersAfterExpire(ctx, "proj", "s"); err == nil {
		t.Fatal("retire guard error swallowed")
	}
	e3.SetEffectBoundary(nil)
	tracker2.Close()

	// Rotation with a whitespace-padded google duration reaches the trimmed
	// parser fallback.
	st4 := secretmanagerstore.NewMemoryStore()
	mustSecret(t, st4, "p", "trim", secretmanagerstore.Secret{Rotation: &secretmanagerstore.Rotation{
		NextRotationTime: t0.Format(time.RFC3339Nano),
		RotationPeriod:   " 3600s",
	}})
	got, rotated, err := RotateSecretIfDueAt(ctx, st4, "p", "trim", t0)
	if err != nil || !rotated || got.Rotation.NextRotationTime != t0.Add(time.Hour).Format(time.RFC3339Nano) {
		t.Fatalf("rotated trim = %+v rotated=%v err=%v", got.Rotation, rotated, err)
	}

	// ErrSkipRotation produced inside the atomic mutate (missing rotation and
	// no-longer-due rotation).
	dueRead := secretmanagerstore.Secret{ID: "s", Rotation: &secretmanagerstore.Rotation{
		NextRotationTime: t0.Format(time.RFC3339Nano), RotationPeriod: "3600s",
	}}
	underNil := secretmanagerstore.NewMemoryStore()
	mustSecret(t, underNil, "p", "s", secretmanagerstore.Secret{ID: "s"})
	rsNil := &smReadOverrideStore{Store: underNil, get: func(project, id string) (secretmanagerstore.Secret, error) {
		return dueRead, nil
	}}
	if got, rotated, err := RotateSecretIfDueAt(ctx, rsNil, "p", "s", t0); err != nil || rotated || got.ID != "s" {
		t.Fatalf("callback nil rotation skip = %+v rotated=%v err=%v", got, rotated, err)
	}
	underFuture := secretmanagerstore.NewMemoryStore()
	mustSecret(t, underFuture, "p", "s", secretmanagerstore.Secret{ID: "s", Rotation: &secretmanagerstore.Rotation{
		NextRotationTime: t0.Add(time.Hour).Format(time.RFC3339Nano), RotationPeriod: "3600s",
	}})
	rsFuture := &smReadOverrideStore{Store: underFuture, get: func(project, id string) (secretmanagerstore.Secret, error) {
		return dueRead, nil
	}}
	if got, rotated, err := RotateSecretIfDueAt(ctx, rsFuture, "p", "s", t0); err != nil || rotated || got.ID != "s" {
		t.Fatalf("callback future skip = %+v rotated=%v err=%v", got, rotated, err)
	}
}

type smReadOverrideStore struct {
	secretmanagerstore.Store
	get func(project, id string) (secretmanagerstore.Secret, error)
}

func (s *smReadOverrideStore) GetSecret(ctx context.Context, project, id string) (secretmanagerstore.Secret, error) {
	if s.get != nil {
		return s.get(project, id)
	}
	return s.Store.GetSecret(ctx, project, id)
}

func TestWakeHandlerForgetErrors(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	lifecycleClock(t, t0)

	newEngineWithStore := func(st secretmanagerstore.Store) (*LifecycleEngine, *smVTClient) {
		e := NewLifecycleEngine(st, LifecycleHooks{})
		fake := &smVTClient{}
		e.timerMu.Lock()
		e.vt = fake
		e.timerMu.Unlock()
		return e, fake
	}
	expectIncomplete := func(t *testing.T, res virtualtime.WakeResult, err error, want string) {
		t.Helper()
		if err != nil || res.Result != virtualtime.AckIncomplete || res.Error == nil || !strings.Contains(res.Error.Message, want) {
			t.Fatalf("wake = %+v, %v; want incomplete %q", res, err, want)
		}
	}
	withFencedHook := func(t0 time.Time, setup func(e *LifecycleEngine, fenced *virtualtime.EffectBoundary)) (*LifecycleEngine, *smVTClient, *virtualtime.EffectBoundary, *virtualtime.VirtualTaskTracker) {
		st := secretmanagerstore.NewMemoryStore()
		fenced := virtualtime.NewEffectBoundary()
		tracker := virtualtime.NewVirtualTaskTracker("S-forget", t0)
		fenced.BindSlot(tracker)
		var e *LifecycleEngine
		e, fake := newEngineWithStore(st)
		setup(e, fenced)
		return e, fake, fenced, tracker
	}

	// Expire noSuch + forget error.
	e, _, _, tracker := withFencedHook(t0, func(e *LifecycleEngine, fenced *virtualtime.EffectBoundary) {
		st := secretmanagerstore.NewMemoryStore()
		e.secrets = &smFaultStore{Store: st, faults: &smStoreFaults{getSecret: func(project, id string) error {
			e.SetEffectBoundary(fenced)
			return secretmanagerstore.ErrNoSuchSecret
		}}}
	})
	res, err := e.HandleVirtualWake(ctx, wakeFor(SecretExpireTimerID("proj", "x", t0), t0))
	expectIncomplete(t, res, err, "forget stale secretmanager expire timer")
	e.SetEffectBoundary(nil)
	tracker.Close()

	// Expire noSuch + retire error.
	st := secretmanagerstore.NewMemoryStore()
	e, fake := newEngineWithStore(st)
	e.timerMu.Lock()
	e.timers["dummy"] = TimerState{TimerID: "dummy", SlotKey: rotateSlot("proj", "x")}
	e.slots[rotateSlot("proj", "x")] = "dummy"
	e.timerMu.Unlock()
	fake.setCancelErr(errors.New("retire cancel failed"))
	res, err = e.HandleVirtualWake(ctx, wakeFor(SecretExpireTimerID("proj", "x", t0), t0))
	expectIncomplete(t, res, err, "retire cancel failed")

	// Expire stale + forget error.
	st2 := secretmanagerstore.NewMemoryStore()
	mustSecret(t, st2, "proj", "x", secretmanagerstore.Secret{ID: "x"})
	e2 := NewLifecycleEngine(st2, LifecycleHooks{})
	fake2 := &smVTClient{}
	e2.timerMu.Lock()
	e2.vt = fake2
	e2.timerMu.Unlock()
	fenced2 := virtualtime.NewEffectBoundary()
	tracker2 := virtualtime.NewVirtualTaskTracker("S-exp-stale", t0)
	fenced2.BindSlot(tracker2)
	e2.secrets = &smFaultStore{Store: st2, faults: &smStoreFaults{getSecret: func(project, id string) error {
		e2.SetEffectBoundary(fenced2)
		return nil
	}}}
	res, err = e2.HandleVirtualWake(ctx, wakeFor(SecretExpireTimerID("proj", "x", t0), t0))
	expectIncomplete(t, res, err, "forget stale secretmanager expire timer")
	e2.SetEffectBoundary(nil)
	tracker2.Close()

	// Expire !deleted + forget error, and deleted + forget fired error.
	for _, tc := range []struct {
		name       string
		expireTime time.Time
	}{
		{"not-deleted", t0.Add(time.Hour)},
		{"deleted", t0},
	} {
		st3 := secretmanagerstore.NewMemoryStore()
		mustSecret(t, st3, "proj", "x", secretmanagerstore.Secret{ID: "x", ExpireTime: t0})
		e3 := NewLifecycleEngine(st3, LifecycleHooks{})
		fake3 := &smVTClient{}
		e3.timerMu.Lock()
		e3.vt = fake3
		e3.timerMu.Unlock()
		fenced3 := virtualtime.NewEffectBoundary()
		tracker3 := virtualtime.NewVirtualTaskTracker("S-exp-del", t0)
		fenced3.BindSlot(tracker3)
		expireTime := tc.expireTime
		e3.secrets = &smFaultStore{Store: st3, faults: &smStoreFaults{deleteSecretIf: func(project, id string) error {
			if !expireTime.Equal(t0) {
				cur, err := st3.GetSecret(ctx, project, id)
				if err != nil {
					return err
				}
				cur.ExpireTime = expireTime
				if err := st3.UpdateSecret(ctx, project, id, cur); err != nil {
					return err
				}
			}
			e3.SetEffectBoundary(fenced3)
			return nil
		}}}
		res, err := e3.HandleVirtualWake(ctx, wakeFor(SecretExpireTimerID("proj", "x", t0), t0))
		expectIncomplete(t, res, err, "forget")
		if tc.name == "deleted" && !strings.Contains(res.Error.Message, "forget fired secretmanager expire timer") {
			t.Fatalf("deleted forget error = %+v", res.Error)
		}
		e3.SetEffectBoundary(nil)
		tracker3.Close()
	}

	// Rotate noSuch + forget error.
	st4 := secretmanagerstore.NewMemoryStore()
	e4 := NewLifecycleEngine(st4, LifecycleHooks{})
	fake4 := &smVTClient{}
	e4.timerMu.Lock()
	e4.vt = fake4
	e4.timerMu.Unlock()
	fenced4 := virtualtime.NewEffectBoundary()
	tracker4 := virtualtime.NewVirtualTaskTracker("S-rot-nosuch", t0)
	fenced4.BindSlot(tracker4)
	e4.secrets = &smFaultStore{Store: st4, faults: &smStoreFaults{getSecret: func(project, id string) error {
		e4.SetEffectBoundary(fenced4)
		return secretmanagerstore.ErrNoSuchSecret
	}}}
	res, err = e4.HandleVirtualWake(ctx, wakeFor(SecretRotationTimerID("proj", "x", t0), t0))
	expectIncomplete(t, res, err, "forget stale secretmanager rotate timer")
	e4.SetEffectBoundary(nil)
	tracker4.Close()

	// Rotate stale rotation nil, stale bad time, !rotated, and success forget
	// errors.
	for _, mode := range []string{"nil", "bad", "skip", "success"} {
		st5 := secretmanagerstore.NewMemoryStore()
		stored := secretmanagerstore.Secret{ID: "x"}
		switch mode {
		case "bad":
			stored.Rotation = &secretmanagerstore.Rotation{NextRotationTime: "bad"}
		case "skip", "success":
			stored.Rotation = &secretmanagerstore.Rotation{
				NextRotationTime: t0.Format(time.RFC3339Nano), RotationPeriod: "3600s",
			}
		}
		mustSecret(t, st5, "proj", "x", stored)
		e5 := NewLifecycleEngine(st5, LifecycleHooks{})
		fake5 := &smVTClient{}
		e5.timerMu.Lock()
		e5.vt = fake5
		e5.timerMu.Unlock()
		fenced5 := virtualtime.NewEffectBoundary()
		tracker5 := virtualtime.NewVirtualTaskTracker("S-rot-"+mode, t0)
		fenced5.BindSlot(tracker5)
		faults5 := &smStoreFaults{}
		switch mode {
		case "nil", "bad":
			faults5.getSecret = func(project, id string) error {
				e5.SetEffectBoundary(fenced5)
				return nil
			}
		case "skip":
			faults5.updateSecret = func(project, id string) error {
				e5.SetEffectBoundary(fenced5)
				return ErrSkipRotation
			}
		case "success":
			faults5.updateSecret = func(project, id string) error {
				e5.SetEffectBoundary(fenced5)
				return nil
			}
		}
		e5.secrets = &smFaultStore{Store: st5, faults: faults5}
		res, err := e5.HandleVirtualWake(ctx, wakeFor(SecretRotationTimerID("proj", "x", t0), t0))
		expectIncomplete(t, res, err, "forget")
		if mode == "success" && !strings.Contains(res.Error.Message, "forget fired secretmanager rotate timer") {
			t.Fatalf("rotate success forget error = %+v", res.Error)
		}
		e5.SetEffectBoundary(nil)
		tracker5.Close()
	}

	// Destroy noSuch, stale, and success forget errors.
	for _, mode := range []string{"nosuch", "stale", "success"} {
		st6 := secretmanagerstore.NewMemoryStore()
		v := secretmanagerstore.Version{VersionID: "1", State: "DISABLED", ScheduledDestroyTime: t0}
		if mode == "stale" {
			v.ScheduledDestroyTime = time.Time{}
		}
		mustSecret(t, st6, "proj", "x", secretmanagerstore.Secret{ID: "x"}, v)
		e6 := NewLifecycleEngine(st6, LifecycleHooks{})
		fake6 := &smVTClient{}
		e6.timerMu.Lock()
		e6.vt = fake6
		e6.timerMu.Unlock()
		fenced6 := virtualtime.NewEffectBoundary()
		tracker6 := virtualtime.NewVirtualTaskTracker("S-dest-"+mode, t0)
		fenced6.BindSlot(tracker6)
		faults6 := &smStoreFaults{}
		switch mode {
		case "nosuch":
			faults6.getVersion = func(project, secretID, versionID string) error {
				e6.SetEffectBoundary(fenced6)
				return secretmanagerstore.ErrNoSuchVersion
			}
		case "stale":
			faults6.getVersion = func(project, secretID, versionID string) error {
				e6.SetEffectBoundary(fenced6)
				return nil
			}
		case "success":
			faults6.updateVersionIf = func(project, secretID, versionID string) error {
				e6.SetEffectBoundary(fenced6)
				return nil
			}
		}
		e6.secrets = &smFaultStore{Store: st6, faults: faults6}
		res, err := e6.HandleVirtualWake(ctx, wakeFor(VersionDestroyTimerID("proj", "x", "1", t0), t0))
		expectIncomplete(t, res, err, "forget")
		if mode == "success" && !strings.Contains(res.Error.Message, "forget fired secretmanager destroy timer") {
			t.Fatalf("destroy success forget error = %+v", res.Error)
		}
		e6.SetEffectBoundary(nil)
		tracker6.Close()
	}
}
