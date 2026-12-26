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

func TestRotateSecretIfDueAt(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	lifecycleClock(t, t0)
	st := secretmanagerstore.NewMemoryStore()

	if _, _, err := RotateSecretIfDueAt(ctx, st, "p", "missing", t0); !errors.Is(err, secretmanagerstore.ErrNoSuchSecret) {
		t.Fatalf("missing secret = %v", err)
	}
	mustSecret(t, st, "p", "plain", secretmanagerstore.Secret{})
	if _, rotated, err := RotateSecretIfDueAt(ctx, st, "p", "plain", t0); err != nil || rotated {
		t.Fatalf("plain = rotated %v err %v", rotated, err)
	}
	mustSecret(t, st, "p", "empty", secretmanagerstore.Secret{Rotation: &secretmanagerstore.Rotation{}})
	if _, rotated, err := RotateSecretIfDueAt(ctx, st, "p", "empty", t0); err != nil || rotated {
		t.Fatalf("empty = rotated %v err %v", rotated, err)
	}
	mustSecret(t, st, "p", "badtime", secretmanagerstore.Secret{Rotation: &secretmanagerstore.Rotation{NextRotationTime: "bad"}})
	if _, rotated, err := RotateSecretIfDueAt(ctx, st, "p", "badtime", t0); err != nil || rotated {
		t.Fatalf("badtime = rotated %v err %v", rotated, err)
	}
	mustSecret(t, st, "p", "future", secretmanagerstore.Secret{Rotation: &secretmanagerstore.Rotation{
		NextRotationTime: t0.Add(time.Hour).Format(time.RFC3339Nano),
	}})
	if _, rotated, err := RotateSecretIfDueAt(ctx, st, "p", "future", t0); err != nil || rotated {
		t.Fatalf("future = rotated %v err %v", rotated, err)
	}

	// Google-duration period advances by the period.
	mustSecret(t, st, "p", "due", secretmanagerstore.Secret{Rotation: &secretmanagerstore.Rotation{
		NextRotationTime: t0.Format(time.RFC3339Nano),
		RotationPeriod:   "3600s",
	}})
	got, rotated, err := RotateSecretIfDueAt(ctx, st, "p", "due", t0)
	if err != nil || !rotated || got.Rotation.NextRotationTime != t0.Add(time.Hour).Format(time.RFC3339Nano) {
		t.Fatalf("due = %+v rotated=%v err=%v", got.Rotation, rotated, err)
	}
	// Wrapper uses clock.Now.
	lifecycleClock(t, t0.Add(time.Hour))
	if _, rotated, err := RotateSecretIfDue(ctx, st, "p", "due"); err != nil || !rotated {
		t.Fatalf("wrapper = rotated %v err %v", rotated, err)
	}

	// Go duration form and fractional google duration both advance.
	mustSecret(t, st, "p", "godur", secretmanagerstore.Secret{Rotation: &secretmanagerstore.Rotation{
		NextRotationTime: t0.Format(time.RFC3339Nano),
		RotationPeriod:   "1h0m0s",
	}})
	got, rotated, err = RotateSecretIfDueAt(ctx, st, "p", "godur", t0)
	if err != nil || !rotated || got.Rotation.NextRotationTime != t0.Add(time.Hour).Format(time.RFC3339Nano) {
		t.Fatalf("godur = %+v rotated=%v err=%v", got.Rotation, rotated, err)
	}
	mustSecret(t, st, "p", "frac", secretmanagerstore.Secret{Rotation: &secretmanagerstore.Rotation{
		NextRotationTime: t0.Format(time.RFC3339Nano),
		RotationPeriod:   "3600.5s",
	}})
	got, rotated, err = RotateSecretIfDueAt(ctx, st, "p", "frac", t0)
	if err != nil || !rotated || got.Rotation.NextRotationTime != t0.Add(3600*time.Second+500*time.Millisecond).Format(time.RFC3339Nano) {
		t.Fatalf("frac = %+v rotated=%v err=%v", got.Rotation, rotated, err)
	}

	// Missing or invalid period still reports rotation without changing time.
	for _, id := range []string{"noperiod", "badperiod"} {
		period := ""
		if id == "badperiod" {
			period = "bad"
		}
		mustSecret(t, st, "p", id, secretmanagerstore.Secret{Rotation: &secretmanagerstore.Rotation{
			NextRotationTime: t0.Format(time.RFC3339Nano), RotationPeriod: period,
		}})
		got, rotated, err = RotateSecretIfDueAt(ctx, st, "p", id, t0)
		if err != nil || !rotated || got.Rotation.NextRotationTime != t0.Format(time.RFC3339Nano) {
			t.Fatalf("%s = %+v rotated=%v err=%v", id, got.Rotation, rotated, err)
		}
	}

	// Store errors propagate, while ErrSkipRotation returns the fresh record
	// or the pre-read record if the refresh also fails.
	faults := &smStoreFaults{}
	fs := &smFaultStore{Store: st, faults: faults}
	faults.updateSecret = func(project, id string) error {
		switch id {
		case "due":
			return errors.New("update failed")
		case "skipfresh", "skipfail":
			return ErrSkipRotation
		}
		return nil
	}
	if _, rotated, err := RotateSecretIfDueAt(ctx, fs, "p", "due", t0.Add(2*time.Hour)); err == nil || rotated {
		t.Fatalf("update error = rotated %v err %v", rotated, err)
	}
	mustSecret(t, st, "p", "skipfresh", secretmanagerstore.Secret{Rotation: &secretmanagerstore.Rotation{
		NextRotationTime: t0.Format(time.RFC3339Nano), RotationPeriod: "3600s",
	}})
	got, rotated, err = RotateSecretIfDueAt(ctx, fs, "p", "skipfresh", t0)
	if err != nil || rotated || got.ID != "skipfresh" {
		t.Fatalf("skip fresh = %+v rotated=%v err=%v", got, rotated, err)
	}
	mustSecret(t, st, "p", "skipfail", secretmanagerstore.Secret{Rotation: &secretmanagerstore.Rotation{
		NextRotationTime: t0.Format(time.RFC3339Nano), RotationPeriod: "3600s",
	}})
	getCalls := 0
	faults.getSecret = func(project, id string) error {
		if id == "skipfail" {
			getCalls++
			if getCalls >= 2 {
				return errors.New("refresh failed")
			}
		}
		return nil
	}
	got, rotated, err = RotateSecretIfDueAt(ctx, fs, "p", "skipfail", t0)
	if err != nil || rotated || got.ID != "skipfail" {
		t.Fatalf("skip fallback = %+v rotated=%v err=%v", got, rotated, err)
	}
	faults.getSecret = nil
	if _, _, err := RotateSecretIfDueAt(ctx, fs, "p", "missing", t0); err == nil {
		t.Fatal("missing get error swallowed")
	}
}

func TestReconcileOverdueEventsSuccess(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	lifecycleClock(t, t0)
	st := secretmanagerstore.NewMemoryStore()
	e := NewLifecycleEngine(st, LifecycleHooks{})
	fake := &smVTClient{}
	e.timerMu.Lock()
	e.vt = fake
	e.timerMu.Unlock()
	e.TrackProject("proj")

	var events []string
	e.RegisterHooks("test", LifecycleHooks{
		NotifySecretDeleted: func(ctx context.Context, project, secretID string, sec secretmanagerstore.Secret) error {
			events = append(events, "delete:"+secretID)
			if strings.HasSuffix(secretID, "-nf") {
				return errors.New("delete notify failed")
			}
			return nil
		},
		NotifySecretRotated: func(ctx context.Context, project, secretID string, sec secretmanagerstore.Secret) error {
			events = append(events, "rotate:"+secretID)
			if strings.HasSuffix(secretID, "-nf") {
				return errors.New("rotate notify failed")
			}
			return nil
		},
		NotifyVersionDestroyed: func(ctx context.Context, project, secretID string, v secretmanagerstore.Version) error {
			events = append(events, "destroy:"+secretID+"/"+v.VersionID)
			if strings.HasSuffix(secretID, "-nf") {
				return errors.New("destroy notify failed")
			}
			return nil
		},
	}, nil)

	dueRot := &secretmanagerstore.Rotation{
		NextRotationTime: t0.Format(time.RFC3339Nano),
		RotationPeriod:   "3600s",
	}
	mustSecret(t, st, "proj", "exp", secretmanagerstore.Secret{ExpireTime: t0})
	mustSecret(t, st, "proj", "exp-nf", secretmanagerstore.Secret{ExpireTime: t0})
	mustSecret(t, st, "proj", "rot", secretmanagerstore.Secret{Rotation: dueRot})
	mustSecret(t, st, "proj", "rot-nf", secretmanagerstore.Secret{Rotation: dueRot})
	mustSecret(t, st, "proj", "destroy", secretmanagerstore.Secret{},
		secretmanagerstore.Version{VersionID: "1", State: "DISABLED", ScheduledDestroyTime: t0})
	mustSecret(t, st, "proj", "destroy-nf", secretmanagerstore.Secret{},
		secretmanagerstore.Version{VersionID: "1", State: "DISABLED", ScheduledDestroyTime: t0})
	mustSecret(t, st, "proj", "multi", secretmanagerstore.Secret{ExpireTime: t0, Rotation: dueRot},
		secretmanagerstore.Version{VersionID: "1", State: "DISABLED", ScheduledDestroyTime: t0})
	mustSecret(t, st, "proj", "plain", secretmanagerstore.Secret{ExpireTime: t0.Add(5 * time.Hour)})
	mustSecret(t, st, "proj", "future", secretmanagerstore.Secret{
		Rotation: &secretmanagerstore.Rotation{
			NextRotationTime: t0.Add(6 * time.Hour).Format(time.RFC3339Nano),
			RotationPeriod:   "3600s",
		},
	}, secretmanagerstore.Version{VersionID: "1", State: "DISABLED", ScheduledDestroyTime: t0.Add(7 * time.Hour)})
	mustSecret(t, st, "proj", "deadv", secretmanagerstore.Secret{
		Rotation: &secretmanagerstore.Rotation{NextRotationTime: "invalid", RotationPeriod: "3600s"},
	},
		secretmanagerstore.Version{VersionID: "1", State: "DESTROYED", ScheduledDestroyTime: t0},
		secretmanagerstore.Version{VersionID: "2", State: "DISABLED"},
	)

	// Seed a stale local timer for the deleted multi secret so the deleted-ref
	// sync path cancels it.
	if err := e.SyncSecretTimers(ctx, "proj", secretmanagerstore.Secret{
		ID: "multi", ExpireTime: t0.Add(9 * time.Hour),
	}); err != nil {
		t.Fatal(err)
	}

	err := e.ReconcileVirtualTimers(ctx)
	if err == nil {
		t.Fatal("reconcile with notify failures = nil")
	}
	if !strings.Contains(err.Error(), "notify reconciled secret expiration") ||
		!strings.Contains(err.Error(), "notify reconciled secret rotation") ||
		!strings.Contains(err.Error(), "notify reconciled version destruction") {
		t.Fatalf("reconcile error = %v", err)
	}
	if _, err := st.GetSecret(ctx, "proj", "exp"); !errors.Is(err, secretmanagerstore.ErrNoSuchSecret) {
		t.Fatalf("exp still present: %v", err)
	}
	if _, err := st.GetSecret(ctx, "proj", "multi"); !errors.Is(err, secretmanagerstore.ErrNoSuchSecret) {
		t.Fatalf("multi still present: %v", err)
	}
	rotSec, err := st.GetSecret(ctx, "proj", "rot")
	if err != nil || rotSec.Rotation.NextRotationTime != t0.Add(time.Hour).Format(time.RFC3339Nano) {
		t.Fatalf("rot = %+v, %v", rotSec.Rotation, err)
	}
	v, err := st.GetVersion(ctx, "proj", "destroy", "1")
	if err != nil || v.State != "DESTROYED" || !v.DestroyTime.Equal(t0) {
		t.Fatalf("destroy version = %+v, %v", v, err)
	}
	multiDeletes := 0
	for _, ev := range events {
		if ev == "delete:multi" {
			multiDeletes++
		}
	}
	if multiDeletes != 1 {
		t.Fatalf("multi delete events = %d (%v), want 1", multiDeletes, events)
	}
	// Future timers were armed for the surviving secrets.
	regs := fake.registersCopy()
	foundPlain := false
	for _, r := range regs {
		if r.TimerID == SecretExpireTimerID("proj", "plain", t0.Add(5*time.Hour)) {
			foundPlain = true
		}
	}
	if !foundPlain {
		t.Fatalf("reconcile missing future plain timer: %+v", regs)
	}
}

func TestReconcileErrorPaths(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	lifecycleClock(t, t0)

	// ListSecrets error.
	st := secretmanagerstore.NewMemoryStore()
	faults := &smStoreFaults{
		listSecrets: func(project string) error { return errors.New("list secrets failed") },
	}
	e := NewLifecycleEngine(&smFaultStore{Store: st, faults: faults}, LifecycleHooks{})
	fake := &smVTClient{}
	e.timerMu.Lock()
	e.vt = fake
	e.timerMu.Unlock()
	e.TrackProject("proj")
	if err := e.ReconcileVirtualTimers(ctx); err == nil || !strings.Contains(err.Error(), "list secrets") {
		t.Fatalf("list secrets error = %v", err)
	}

	// Collect ListVersions error; refs still sync secret timers.
	st2 := secretmanagerstore.NewMemoryStore()
	mustSecret(t, st2, "proj", "lv", secretmanagerstore.Secret{ExpireTime: t0.Add(time.Hour)})
	faults2 := &smStoreFaults{
		listVersions: func(project, secretID string) error {
			if secretID == "lv" {
				return errors.New("list versions failed")
			}
			return nil
		},
	}
	e2 := NewLifecycleEngine(&smFaultStore{Store: st2, faults: faults2}, LifecycleHooks{})
	e2.timerMu.Lock()
	e2.vt = &smVTClient{}
	e2.timerMu.Unlock()
	e2.TrackProject("proj")
	if err := e2.ReconcileVirtualTimers(ctx); err == nil || !strings.Contains(err.Error(), "list versions failed") {
		t.Fatalf("collect list versions error = %v", err)
	}

	// Expire store error, rotate GetSecret (missing and generic), rotate update
	// errors (missing and generic), destroy GetVersion (missing version/secret,
	// generic), destroyed false via UpdateVersionIf failure, expire race with
	// didDelete=false, and store errors in refs.
	st3 := secretmanagerstore.NewMemoryStore()
	mustSecret(t, st3, "proj", "exp-err", secretmanagerstore.Secret{ExpireTime: t0})
	mustSecret(t, st3, "proj", "exp-race", secretmanagerstore.Secret{ExpireTime: t0})
	dueRot := &secretmanagerstore.Rotation{NextRotationTime: t0.Format(time.RFC3339Nano), RotationPeriod: "3600s"}
	mustSecret(t, st3, "proj", "rot-missing", secretmanagerstore.Secret{Rotation: dueRot})
	mustSecret(t, st3, "proj", "rot-geterr", secretmanagerstore.Secret{Rotation: dueRot})
	mustSecret(t, st3, "proj", "rot-vanish", secretmanagerstore.Secret{Rotation: dueRot})
	mustSecret(t, st3, "proj", "rot-upfail", secretmanagerstore.Secret{Rotation: dueRot})
	mustSecret(t, st3, "proj", "destroy-missing", secretmanagerstore.Secret{},
		secretmanagerstore.Version{VersionID: "1", State: "DISABLED", ScheduledDestroyTime: t0})
	mustSecret(t, st3, "proj", "destroy-missing-secret", secretmanagerstore.Secret{},
		secretmanagerstore.Version{VersionID: "1", State: "DISABLED", ScheduledDestroyTime: t0})
	mustSecret(t, st3, "proj", "destroy-geterr", secretmanagerstore.Secret{},
		secretmanagerstore.Version{VersionID: "1", State: "DISABLED", ScheduledDestroyTime: t0})
	mustSecret(t, st3, "proj", "destroy-upfail", secretmanagerstore.Secret{},
		secretmanagerstore.Version{VersionID: "1", State: "DISABLED", ScheduledDestroyTime: t0})
	mustSecret(t, st3, "proj", "syncfail", secretmanagerstore.Secret{ExpireTime: t0.Add(time.Hour)})

	faults3 := &smStoreFaults{}
	fs3 := &smFaultStore{Store: st3, faults: faults3}
	faults3.deleteSecretIf = func(project, id string) error {
		switch id {
		case "exp-err":
			return errors.New("delete failed")
		case "exp-race":
			sec, err := st3.GetSecret(ctx, project, id)
			if err != nil {
				return err
			}
			sec.ExpireTime = t0.Add(time.Hour)
			if err := st3.UpdateSecret(ctx, project, id, sec); err != nil {
				return err
			}
		}
		return nil
	}
	faults3.getSecret = func(project, id string) error {
		switch id {
		case "rot-missing":
			return secretmanagerstore.ErrNoSuchSecret
		case "rot-geterr", "syncfail-ref":
			return errors.New("get secret failed")
		}
		return nil
	}
	faults3.updateSecret = func(project, id string) error {
		switch id {
		case "rot-vanish":
			return secretmanagerstore.ErrNoSuchSecret
		case "rot-upfail":
			return errors.New("update secret failed")
		}
		return nil
	}
	faults3.getVersion = func(project, secretID, versionID string) error {
		switch secretID {
		case "destroy-missing":
			return secretmanagerstore.ErrNoSuchVersion
		case "destroy-missing-secret":
			return secretmanagerstore.ErrNoSuchSecret
		case "destroy-geterr":
			return errors.New("get version failed")
		}
		return nil
	}
	faults3.updateVersionIf = func(project, secretID, versionID string) error {
		if secretID == "destroy-upfail" {
			return errors.New("update version failed")
		}
		return nil
	}
	e3 := NewLifecycleEngine(fs3, LifecycleHooks{})
	fake3 := &smVTClient{}
	fake3.setRegisterHook(func(req virtualtime.TimerRegisterRequest) error {
		if strings.Contains(req.TimerID, b64("syncfail")) {
			return errors.New("sync register failed")
		}
		return nil
	})
	e3.timerMu.Lock()
	e3.vt = fake3
	e3.timerMu.Unlock()
	e3.TrackProject("proj")
	// Seed local timers for deleted and missing refs so sync-cancel errors are
	// surfaced from those branches too.
	if err := e3.SyncSecretTimers(ctx, "proj", secretmanagerstore.Secret{ID: "rot-missing", ExpireTime: t0.Add(2 * time.Hour)}); err != nil {
		t.Fatal(err)
	}
	fake3.setCancelHook(func(id string) error {
		if strings.Contains(id, b64("rot-missing")) {
			return errors.New("cancel missing ref failed")
		}
		return nil
	})
	err := e3.ReconcileVirtualTimers(ctx)
	if err == nil {
		t.Fatal("reconcile error paths = nil")
	}
	for _, want := range []string{
		"delete failed",
		"get secret failed",
		"update secret failed",
		"list versions failed",
		"get version failed",
		"sync register failed",
		"cancel missing ref failed",
	} {
		// list versions failed is not triggered in this store; other strings are.
		if want == "list versions failed" {
			continue
		}
		if !strings.Contains(err.Error(), want) {
			t.Errorf("reconcile error = %v, missing %q", err, want)
		}
	}

	// Missing ref GetSecret (noSuch) cancels local timers too.
	faults4 := &smStoreFaults{
		getSecret: func(project, id string) error {
			if id == "gone" {
				return secretmanagerstore.ErrNoSuchSecret
			}
			return nil
		},
	}
	st4 := secretmanagerstore.NewMemoryStore()
	mustSecret(t, st4, "proj", "gone", secretmanagerstore.Secret{ExpireTime: t0.Add(time.Hour)})
	e4 := NewLifecycleEngine(&smFaultStore{Store: st4, faults: faults4}, LifecycleHooks{})
	fake4 := &smVTClient{}
	e4.timerMu.Lock()
	e4.vt = fake4
	e4.timerMu.Unlock()
	e4.TrackProject("proj")
	if err := e4.SyncSecretTimers(ctx, "proj", secretmanagerstore.Secret{ID: "gone", ExpireTime: t0.Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	fake4.setCancelErr(errors.New("cancel gone failed"))
	if err := e4.ReconcileVirtualTimers(ctx); err == nil || !strings.Contains(err.Error(), "cancel gone failed") {
		t.Fatalf("noSuch ref cancel error = %v", err)
	}

	// Fenced reconcile context rejection and guard failure.
	st5 := secretmanagerstore.NewMemoryStore()
	e5 := NewLifecycleEngine(st5, LifecycleHooks{})
	fake5 := &smVTClient{}
	e5.timerMu.Lock()
	e5.vt = fake5
	e5.timerMu.Unlock()
	fenced := virtualtime.NewEffectBoundary()
	tracker := virtualtime.NewVirtualTaskTracker("S-rec-fence", t0)
	fenced.BindSlot(tracker)
	e5.SetEffectBoundary(fenced)
	if err := e5.ReconcileVirtualTimers(ctx); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced reconcile = %v", err)
	}
	// A mismatched slot token reaches reconcileTx and fails ensureGuard.
	slotCtx, _ := newSlotCtx(t)
	if err := e5.ReconcileVirtualTimers(slotCtx); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("mismatched reconcile = %v", err)
	}
	tracker.Close()
	e5.SetEffectBoundary(nil)
}

func TestCollectSecretOverdueEventsEdges(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	lifecycleClock(t, t0)
	st := secretmanagerstore.NewMemoryStore()
	sec := secretmanagerstore.Secret{
		ID:         "s",
		ExpireTime: t0,
		Rotation: &secretmanagerstore.Rotation{
			NextRotationTime: t0.Format(time.RFC3339Nano),
		},
	}
	version := secretmanagerstore.Version{
		SecretID: "s", VersionID: "1", State: "DISABLED", ScheduledDestroyTime: t0,
	}
	mustSecret(t, st, "proj", "s", sec, version)
	e := NewLifecycleEngine(st, LifecycleHooks{})
	events, err := e.collectSecretOverdueEvents(ctx, "proj", sec, t0)
	if err != nil || len(events) != 3 {
		t.Fatalf("events = %+v, err=%v", events, err)
	}
	// Future rotation and zero/future version schedules are skipped.
	sec.Rotation.NextRotationTime = t0.Add(time.Hour).Format(time.RFC3339Nano)
	sec.ExpireTime = t0.Add(time.Hour)
	v2 := version
	v2.ScheduledDestroyTime = time.Time{}
	secStore := secretmanagerstore.NewMemoryStore()
	mustSecret(t, secStore, "proj", "s", sec, v2,
		secretmanagerstore.Version{SecretID: "s", VersionID: "2", State: "DISABLED", ScheduledDestroyTime: t0.Add(time.Hour)})
	e2 := NewLifecycleEngine(secStore, LifecycleHooks{})
	events, err = e2.collectSecretOverdueEvents(ctx, "proj", sec, t0)
	if err != nil || len(events) != 0 {
		t.Fatalf("future events = %+v, err=%v", events, err)
	}
	// ListVersions error propagates along with already-collected events.
	faults := &smStoreFaults{listVersions: func(string, string) error { return errors.New("list versions failed") }}
	e3 := NewLifecycleEngine(&smFaultStore{Store: st, faults: faults}, LifecycleHooks{})
	secAgain := secretmanagerstore.Secret{ID: "s", ExpireTime: t0}
	events, err = e3.collectSecretOverdueEvents(ctx, "proj", secAgain, t0)
	if err == nil || len(events) != 1 {
		t.Fatalf("list error events = %+v, err=%v", events, err)
	}
}
