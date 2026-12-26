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

func TestTimerIdentityAndDesiredHelpers(t *testing.T) {
	due := time.Date(2026, 2, 1, 1, 0, 0, 123, time.UTC)
	if got := timerNanos(due); got == "" || got[0] == '-' {
		t.Fatalf("timerNanos = %q", got)
	}
	if s, ok := unB64("-"); !ok || s != "" {
		t.Fatalf("unB64(-) = %q %v", s, ok)
	}
	if _, ok := unB64("!!!"); ok {
		t.Fatal("unB64 accepted invalid base64")
	}
	sid := b64("my-secret")
	vid := b64("7")
	for _, tc := range []struct {
		id string
		ok bool
	}{
		{"", false},
		{"other/secret-expire/p/x/-/1", false},
		{TimerIDPrefix + "secret-expire/p/x/-", false}, // wrong part count
		{TimerIDPrefix + "bogus/p/x/-/1", false},
		{TimerIDPrefix + "secret-expire/p/!!!/-/1", false},
		{TimerIDPrefix + "version-destroy/p/" + sid + "/!!!/1", false},
		{TimerIDPrefix + "secret-expire//" + sid + "/-/1", false},
		{TimerIDPrefix + "secret-expire/p/-/-/1", false},
		{TimerIDPrefix + "secret-expire/p/" + sid + "/-/abc", false},
		{TimerIDPrefix + "secret-expire/p/" + sid + "/-/0", false},
		{TimerIDPrefix + "secret-expire/p/" + sid + "/-/-5", false},
		{TimerIDPrefix + "secret-expire/p/" + sid + "/" + vid + "/1", false},
		{TimerIDPrefix + "version-destroy/p/" + sid + "/-/1", false},
		{TimerIDPrefix + "secret-rotate/p/" + sid + "/-/1", true},
		{TimerIDPrefix + "version-destroy/p/" + sid + "/" + vid + "/1", true},
	} {
		_, _, _, _, _, ok := ParseTimerID(tc.id)
		if ok != tc.ok {
			t.Errorf("ParseTimerID(%q) ok=%v, want %v", tc.id, ok, tc.ok)
		}
	}

	if slotBelongsToSecret("no-pipe", "p", "s") {
		t.Fatal("slot without pipe matched")
	}
	if !slotBelongsToSecret(expireSlot("p", "s"), "p", "s") {
		t.Fatal("exact slot did not match")
	}
	if !slotBelongsToSecret(destroySlot("p", "s", "1"), "p", "s") {
		t.Fatal("nested destroy slot did not match")
	}
	if slotBelongsToSecret(expireSlot("p", "other"), "p", "s") {
		t.Fatal("other secret slot matched")
	}

	sec := secretmanagerstore.Secret{
		ID:       "s",
		Rotation: &secretmanagerstore.Rotation{NextRotationTime: "not-a-time", RotationPeriod: "3600s"},
	}
	if got := DesiredSecretTimers("p", sec); len(got) != 0 {
		t.Fatalf("invalid rotation produced timers: %+v", got)
	}
	sec.Rotation = &secretmanagerstore.Rotation{NextRotationTime: time.Time{}.Format(time.RFC3339Nano)}
	if got := DesiredSecretTimers("p", sec); len(got) != 0 {
		t.Fatalf("zero rotation produced timers: %+v", got)
	}
	sec.Rotation = nil
	if got := DesiredSecretTimers("p", sec); len(got) != 0 {
		t.Fatalf("plain secret produced timers: %+v", got)
	}

	local := due.In(time.FixedZone("x", 3600))
	if got := timestampCanonical(local); got != due.Format(time.RFC3339Nano) {
		t.Fatalf("timestampCanonical = %q", got)
	}
	res := wakeIncompleteResult("missing client")
	if res.Result != virtualtime.AckIncomplete || res.Error == nil || res.Error.Code != string(virtualtime.CodeIncomplete) || res.Error.Message != "missing client" {
		t.Fatalf("wakeIncompleteResult = %+v", res)
	}
}

func TestSyncEntryPointsAndIdle(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	lifecycleClock(t, t0)
	st := secretmanagerstore.NewMemoryStore()
	e := NewLifecycleEngine(st, LifecycleHooks{})
	fake := &smVTClient{}
	e.timerMu.Lock()
	e.vt = fake
	e.timerMu.Unlock()

	sec := secretmanagerstore.Secret{
		ID:         "s",
		ExpireTime: t0.Add(time.Hour),
		Rotation: &secretmanagerstore.Rotation{
			NextRotationTime: t0.Add(2 * time.Hour).Format(time.RFC3339Nano),
			RotationPeriod:   "3600s",
		},
	}
	mustSecret(t, st, "proj", "s", secretmanagerstore.Secret{
		ExpireTime: sec.ExpireTime, Rotation: sec.Rotation,
	})
	mustSecret(t, st, "proj", "empty", secretmanagerstore.Secret{})

	// Client-nil guards on every entry point.
	noVT := NewLifecycleEngine(st, LifecycleHooks{})
	if err := noVT.SyncSecretTimers(ctx, "proj", sec); err != nil {
		t.Fatalf("no-vt SyncSecretTimers = %v", err)
	}
	if err := noVT.SyncSecretTimersAndVersionsTx(ctx, "proj", sec); err != nil {
		t.Fatalf("no-vt SyncSecretTimersAndVersionsTx = %v", err)
	}
	if err := noVT.SyncSecretAndVersions(ctx, "proj", "s"); err != nil {
		t.Fatalf("no-vt SyncSecretAndVersions = %v", err)
	}
	if err := noVT.SyncVersionTimer(ctx, "proj", "s", secretmanagerstore.Version{VersionID: "1"}); err != nil {
		t.Fatalf("no-vt SyncVersionTimer = %v", err)
	}
	if err := noVT.CancelSecretTimers(ctx, "proj", "s"); err != nil {
		t.Fatalf("no-vt CancelSecretTimers = %v", err)
	}
	if err := noVT.retireSecretTimersAfterExpire(ctx, "proj", "s"); err != nil {
		t.Fatalf("no-vt retire = %v", err)
	}
	if err := noVT.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatalf("no-vt ReconcileVirtualTimers = %v", err)
	}
	if err := noVT.reconcileVirtualTimersTx(ctx); err != nil {
		t.Fatalf("no-vt reconcileTx = %v", err)
	}

	// SyncSecretTimers with nil context and with idle boundary.
	if err := e.SyncSecretTimers(nil, "proj", sec); err != nil {
		t.Fatalf("SyncSecretTimers(nil ctx) = %v", err)
	}
	e.SetEffectBoundary(virtualtime.NewEffectBoundary())
	if err := e.SyncSecretTimers(ctx, "proj", sec); err != nil {
		t.Fatalf("SyncSecretTimers(idle) = %v", err)
	}
	e.SetEffectBoundary(nil)

	// Slot-token path bypasses Idle.
	slotCtx, _ := newSlotCtx(t)
	if err := e.SyncSecretTimers(slotCtx, "proj", sec); err != nil {
		t.Fatalf("SyncSecretTimers(slot) = %v", err)
	}
	if err := e.SyncSecretTimers(slotCtx, "proj", sec); err != nil {
		t.Fatalf("SyncSecretTimers unchanged = %v", err)
	}

	// SyncSecretAndVersions with versions (including destroyed and scheduled),
	// a missing secret, and a store error.
	vDue := t0.Add(3 * time.Hour)
	mustSecret(t, st, "proj", "withver", secretmanagerstore.Secret{},
		secretmanagerstore.Version{VersionID: "1", State: "DISABLED", ScheduledDestroyTime: vDue},
		secretmanagerstore.Version{VersionID: "2", State: "DESTROYED", ScheduledDestroyTime: vDue},
		secretmanagerstore.Version{VersionID: "3", State: "DISABLED"},
	)
	if err := e.SyncSecretAndVersions(nil, "proj", "withver"); err != nil {
		t.Fatalf("SyncSecretAndVersions(nil ctx) = %v", err)
	}
	if err := e.SyncSecretAndVersions(slotCtx, "proj", "withver"); err != nil {
		t.Fatalf("SyncSecretAndVersions(slot) = %v", err)
	}
	if err := e.SyncSecretAndVersions(ctx, "proj", "missing"); err != nil {
		t.Fatalf("SyncSecretAndVersions(missing) = %v", err)
	}
	if err := e.SyncVersionTimer(nil, "proj", "withver", secretmanagerstore.Version{
		VersionID: "1", State: "DISABLED", ScheduledDestroyTime: vDue,
	}); err != nil {
		t.Fatalf("SyncVersionTimer(nil ctx) = %v", err)
	}
	if err := e.SyncVersionTimer(slotCtx, "proj", "withver", secretmanagerstore.Version{
		VersionID: "1", State: "DESTROYED", ScheduledDestroyTime: vDue,
	}); err != nil {
		t.Fatalf("SyncVersionTimer(destroyed) = %v", err)
	}

	// ListVersions failure is ignored by SyncSecretTimersAndVersionsTx.
	faults := &smStoreFaults{
		listVersions: func(string, string) error { return errors.New("list versions failed") },
	}
	fe := NewLifecycleEngine(&smFaultStore{Store: st, faults: faults}, LifecycleHooks{})
	fe.timerMu.Lock()
	fe.vt = fake
	fe.timerMu.Unlock()
	if err := fe.SyncSecretTimersAndVersionsTx(ctx, "proj", sec); err != nil {
		t.Fatalf("SyncSecretTimersAndVersionsTx list error = %v", err)
	}
	// GetSecret failure other than missing propagates.
	faults.getSecret = func(project, id string) error {
		if id == "withver" {
			return errors.New("get failed")
		}
		return nil
	}
	if err := fe.SyncSecretAndVersions(ctx, "proj", "withver"); err == nil {
		t.Fatal("SyncSecretAndVersions store error = nil")
	}
	faults.getSecret = nil

	// CancelSecretTimers with nil ctx and slot token.
	if err := e.CancelSecretTimers(nil, "proj", "s"); err != nil {
		t.Fatalf("CancelSecretTimers(nil) = %v", err)
	}
	if err := e.SyncSecretTimers(ctx, "proj", sec); err != nil {
		t.Fatal(err)
	}
	if err := e.CancelSecretTimers(slotCtx, "proj", "s"); err != nil {
		t.Fatalf("CancelSecretTimers(slot) = %v", err)
	}

	// syncTimersTx with no client after the guard check.
	empty := NewLifecycleEngine(st, LifecycleHooks{})
	if err := empty.syncTimersTx(ctx, func(string) bool { return true }, nil); err != nil {
		t.Fatalf("syncTimersTx no vt = %v", err)
	}
}

func TestSyncTimersBranches(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	lifecycleClock(t, t0)
	e, _, fake := newFakeEngine(t)
	s := expireSlot("p", "s")
	old := DesiredTimer{
		TimerID: SecretExpireTimerID("p", "s", t0.Add(time.Hour)), SlotKey: s,
		Kind: TimerKindSecretExpire, Due: t0.Add(time.Hour), ProjectID: "p", SecretID: "s",
	}
	now := DesiredTimer{
		TimerID: SecretExpireTimerID("p", "s", t0.Add(2*time.Hour)), SlotKey: s,
		Kind: TimerKindSecretExpire, Due: t0.Add(2 * time.Hour), ProjectID: "p", SecretID: "s",
	}
	matchAll := func(string) bool { return true }

	// Register an initial timer.
	if err := e.syncTimersTx(ctx, matchAll, map[string]DesiredTimer{s: old}); err != nil {
		t.Fatalf("initial sync = %v", err)
	}
	if len(fake.registersCopy()) != 1 {
		t.Fatalf("registers = %d, want 1", len(fake.registersCopy()))
	}
	// Same timer is unchanged.
	if err := e.syncTimersTx(ctx, matchAll, map[string]DesiredTimer{s: old}); err != nil {
		t.Fatalf("unchanged sync = %v", err)
	}
	if len(fake.registersCopy()) != 1 {
		t.Fatalf("unchanged sync re-registered: %d", len(fake.registersCopy()))
	}
	// Past-due desired timer is never registered.
	past := DesiredTimer{
		TimerID: SecretExpireTimerID("p", "s", t0.Add(-time.Hour)), SlotKey: s,
		Kind: TimerKindSecretExpire, Due: t0.Add(-time.Hour), ProjectID: "p", SecretID: "s",
	}
	if err := e.syncTimersTx(ctx, matchAll, map[string]DesiredTimer{s: past}); err != nil {
		t.Fatalf("past sync = %v", err)
	}
	if len(fake.cancelsCopy()) != 1 {
		t.Fatalf("past sync cancels = %v, want old timer canceled", fake.cancelsCopy())
	}

	// Replacement registers the new timer before canceling the old one; a
	// cancel failure also ignores the compensating cancel failure.
	if err := e.syncTimersTx(ctx, matchAll, map[string]DesiredTimer{s: old}); err != nil {
		t.Fatal(err)
	}
	fake.setCancelHook(func(id string) error {
		return errors.New("cancel " + id + " failed")
	})
	if err := e.syncTimersTx(ctx, matchAll, map[string]DesiredTimer{s: now}); err == nil {
		t.Fatal("replacement with cancel failure succeeded")
	}
	fake.setCancelHook(nil)

	// recordTimerLocalReplaceLocked failure rolls back after canceling the new
	// authority timer.
	if err := e.syncTimersTx(ctx, matchAll, nil); err != nil {
		t.Fatal(err)
	}
	fenced := virtualtime.NewEffectBoundary()
	tracker := virtualtime.NewVirtualTaskTracker("S-record-fail", t0)
	fenced.BindSlot(tracker)
	fake.setRegisterHook(func(req virtualtime.TimerRegisterRequest) error {
		if req.TimerID == now.TimerID {
			e.SetEffectBoundary(fenced)
		}
		return nil
	})
	if err := e.syncTimersTx(ctx, matchAll, map[string]DesiredTimer{s: now}); err == nil {
		t.Fatal("record local failure succeeded")
	}
	fake.setRegisterHook(nil)
	e.SetEffectBoundary(nil)
	tracker.Close()

	// pending desired with old: cancel old error branch.
	if err := e.syncTimersTx(ctx, matchAll, map[string]DesiredTimer{s: old}); err != nil {
		t.Fatal(err)
	}
	fake.setCancelHook(func(string) error { return errors.New("old cancel failed") })
	if err := e.syncTimersTx(ctx, matchAll, map[string]DesiredTimer{s: now}); err == nil {
		t.Fatal("old cancel failure succeeded")
	}
	fake.setCancelHook(nil)

	// hasOld only: cancel old error, then recordCancel error via fencing hook.
	fake.setCancelHook(func(string) error { return errors.New("cancel old failed") })
	if err := e.syncTimersTx(ctx, matchAll, nil); err == nil {
		t.Fatal("hasOld cancel failure succeeded")
	}
	fake.setCancelHook(nil)
	// ensure a clean old timer exists
	e.timerMu.Lock()
	e.timers = make(map[string]TimerState)
	e.slots = make(map[string]string)
	e.timerMu.Unlock()
	if err := e.syncTimersTx(ctx, matchAll, map[string]DesiredTimer{s: old}); err != nil {
		t.Fatalf("reset old sync = %v", err)
	}
	fenced2 := virtualtime.NewEffectBoundary()
	tracker2 := virtualtime.NewVirtualTaskTracker("S-cancel-record-fail", t0)
	fenced2.BindSlot(tracker2)
	fake.setCancelHook(func(string) error {
		e.SetEffectBoundary(fenced2)
		return nil
	})
	if err := e.syncTimersTx(ctx, matchAll, nil); err == nil {
		t.Fatal("recordCancel failure succeeded")
	}
	fake.setCancelHook(nil)
	e.SetEffectBoundary(nil)
	tracker2.Close()

	// A stateful match covers the hasDes && !match guard.
	e.timerMu.Lock()
	e.timers = make(map[string]TimerState)
	e.slots = make(map[string]string)
	e.timerMu.Unlock()
	calls := 0
	matchFlip := func(slot string) bool {
		if slot == s {
			calls++
			return calls < 2
		}
		return true
	}
	if err := e.syncTimersTx(ctx, matchFlip, map[string]DesiredTimer{s: old}); err != nil {
		t.Fatalf("stateful match sync = %v", err)
	}
}

func TestRestoreScopeSnapshotLocked(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	lifecycleClock(t, t0)
	e, _, fake := newFakeEngine(t)
	slot := expireSlot("p", "s")
	oDue := t0.Add(time.Hour)
	cDue := t0.Add(2 * time.Hour)
	oldState := TimerState{
		TimerID: SecretExpireTimerID("p", "s", oDue), Due: oDue, SlotKey: slot,
		Kind: TimerKindSecretExpire, ProjectID: "p", SecretID: "s",
	}
	curState := TimerState{
		TimerID: SecretExpireTimerID("p", "s", cDue), Due: cDue, SlotKey: slot,
		Kind: TimerKindSecretExpire, ProjectID: "p", SecretID: "s",
	}
	snap := map[string]TimerState{slot: oldState}
	e.slots[slot] = oldState.TimerID
	e.timers[oldState.TimerID] = oldState

	// Unchanged slot is skipped.
	if err := e.restoreScopeSnapshotLocked(ctx, func(string) bool { return true }, snap); err != nil {
		t.Fatalf("unchanged restore = %v", err)
	}
	if len(fake.cancelsCopy()) != 0 {
		t.Fatalf("unchanged restore canceled %v", fake.cancelsCopy())
	}

	// Current timer differs: cancel it, then re-register the snapshot timer.
	e.timers = map[string]TimerState{curState.TimerID: curState}
	e.slots = map[string]string{slot: curState.TimerID}
	if err := e.restoreScopeSnapshotLocked(ctx, func(string) bool { return true }, snap); err != nil {
		t.Fatalf("replace restore = %v", err)
	}
	if len(fake.cancelsCopy()) != 1 || len(fake.registersCopy()) != 1 {
		t.Fatalf("replace restore cancels=%v registers=%v", fake.cancelsCopy(), fake.registersCopy())
	}
	if st, ok := e.timers[oldState.TimerID]; !ok || st.TimerID != oldState.TimerID {
		t.Fatalf("restored state = %+v", e.timers)
	}

	// Cancel error aborts restoring that slot.
	e.timers = map[string]TimerState{curState.TimerID: curState}
	e.slots = map[string]string{slot: curState.TimerID}
	fake.setCancelHook(func(string) error { return errors.New("cancel failed") })
	if err := e.restoreScopeSnapshotLocked(ctx, func(string) bool { return true }, snap); err == nil {
		t.Fatal("restore with cancel failure succeeded")
	}
	fake.setCancelHook(nil)

	// recordCancel error aborts restoring that slot.
	e.timers = map[string]TimerState{curState.TimerID: curState}
	e.slots = map[string]string{slot: curState.TimerID}
	fenced := virtualtime.NewEffectBoundary()
	tracker := virtualtime.NewVirtualTaskTracker("S-restore", t0)
	fenced.BindSlot(tracker)
	e.SetEffectBoundary(fenced)
	if err := e.restoreScopeSnapshotLocked(ctx, func(string) bool { return true }, snap); err == nil {
		t.Fatal("restore with recordCancel failure succeeded")
	}
	e.SetEffectBoundary(nil)
	tracker.Close()

	// Register error when only the snapshot timer exists.
	e.timers = map[string]TimerState{}
	e.slots = map[string]string{}
	fake.setRegisterErr(errors.New("register failed"))
	if err := e.restoreScopeSnapshotLocked(ctx, func(string) bool { return true }, snap); err == nil {
		t.Fatal("restore with register failure succeeded")
	}
	fake.setRegisterErr(nil)

	// recordTimerLocal error when only the snapshot timer exists.
	fenced2 := virtualtime.NewEffectBoundary()
	tracker2 := virtualtime.NewVirtualTaskTracker("S-restore-record", t0)
	fenced2.BindSlot(tracker2)
	e.SetEffectBoundary(fenced2)
	if err := e.restoreScopeSnapshotLocked(ctx, func(string) bool { return true }, snap); err == nil {
		t.Fatal("restore with record failure succeeded")
	}
	e.SetEffectBoundary(nil)
	tracker2.Close()

	// Non-matching slot is ignored.
	if err := e.restoreScopeSnapshotLocked(ctx, func(string) bool { return false }, snap); err != nil {
		t.Fatalf("unmatched restore = %v", err)
	}
}

func TestRetireSecretTimersAfterExpire(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	lifecycleClock(t, t0)
	e, _, fake := newFakeEngine(t)
	sec := secretmanagerstore.Secret{
		ID:         "s",
		ExpireTime: t0.Add(time.Hour),
		Rotation: &secretmanagerstore.Rotation{
			NextRotationTime: t0.Add(2 * time.Hour).Format(time.RFC3339Nano),
			RotationPeriod:   "3600s",
		},
	}
	if err := e.SyncSecretTimers(ctx, "proj", sec); err != nil {
		t.Fatal(err)
	}
	if err := e.SyncVersionTimer(ctx, "proj", "s", secretmanagerstore.Version{
		VersionID: "1", State: "DISABLED", ScheduledDestroyTime: t0.Add(3 * time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	if len(e.slots) != 3 {
		t.Fatalf("seeded slots = %d, want 3", len(e.slots))
	}

	// Non-deferred cancel error is returned and keeps local state.
	fake.setCancelHook(func(string) error { return errors.New("cancel failed") })
	if err := e.retireSecretTimersAfterExpire(ctx, "proj", "s"); err == nil {
		t.Fatal("retire with non-deferred failure succeeded")
	}
	if len(e.slots) != 3 {
		t.Fatalf("failed retire changed slots: %d", len(e.slots))
	}
	// Deferred errors during a slot/wake context are ignored and local state is retired.
	fake.setCancelHook(func(string) error {
		return virtualtime.NewError(virtualtime.CodeTimerLocked, "locked")
	})
	if err := e.retireSecretTimersAfterExpire(slotCtx(t), "proj", "s"); err != nil {
		t.Fatalf("retire deferred via slot = %v", err)
	}
	if len(e.slots) != 0 {
		t.Fatalf("deferred retire left slots: %d", len(e.slots))
	}

	// Re-seed and retire via a wake token with nil ctx handling and success.
	if err := e.SyncSecretTimers(ctx, "proj", sec); err != nil {
		t.Fatal(err)
	}
	fake.setCancelHook(func(string) error {
		return virtualtime.NewError(virtualtime.CodeTimerLocked, "locked")
	})
	wakeCtx := vtWithWakeToken(ctx, "wake-1")
	if err := e.retireSecretTimersAfterExpire(wakeCtx, "proj", "s"); err != nil {
		t.Fatalf("retire deferred via wake = %v", err)
	}
	if len(e.slots) != 0 {
		t.Fatalf("wake deferred retire left slots: %d", len(e.slots))
	}
	// Non-deferred error even with a wake token still fails.
	if err := e.SyncSecretTimers(ctx, "proj", sec); err != nil {
		t.Fatal(err)
	}
	fake.setCancelHook(func(string) error { return errors.New("boom") })
	if err := e.retireSecretTimersAfterExpire(wakeCtx, "proj", "s"); err == nil {
		t.Fatal("non-deferred cancel error succeeded")
	}
	fake.setCancelHook(nil)

	// Successful retire (ctx nil path in the function).
	if err := e.retireSecretTimersAfterExpire(nil, "proj", "s"); err != nil {
		t.Fatalf("retire(nil ctx) = %v", err)
	}
	if len(e.slots) != 0 {
		t.Fatalf("retire left slots: %d", len(e.slots))
	}

	// recordCancelLocalLocked failure is reported.
	if err := e.SyncSecretTimers(ctx, "proj", sec); err != nil {
		t.Fatal(err)
	}
	fenced := virtualtime.NewEffectBoundary()
	tracker := virtualtime.NewVirtualTaskTracker("S-retire-record", t0)
	fenced.BindSlot(tracker)
	fake.setCancelHook(func(string) error {
		e.SetEffectBoundary(fenced)
		return nil
	})
	if err := e.retireSecretTimersAfterExpire(ctx, "proj", "s"); err == nil {
		t.Fatal("retire recordCancel failure succeeded")
	}
	fake.setCancelHook(nil)
	e.SetEffectBoundary(nil)
	tracker.Close()
}

// slotCtx is a tiny test helper returning a slot-token context.
func slotCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, _ := newSlotCtx(t)
	return ctx
}

func TestRetireSecretTimersOnlyMatchingSlots(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	lifecycleClock(t, t0)
	e, _, fake := newFakeEngine(t)
	sec := secretmanagerstore.Secret{ExpireTime: t0.Add(time.Hour)}
	if err := e.SyncSecretTimers(ctx, "proj", secretmanagerstore.Secret{ID: "target", ExpireTime: t0.Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	_ = sec
	// Directly inject a timer for another secret as well.
	otherDue := t0.Add(2 * time.Hour)
	other := TimerState{
		TimerID: SecretExpireTimerID("proj", "other", otherDue), Due: otherDue,
		SlotKey: expireSlot("proj", "other"), Kind: TimerKindSecretExpire,
		ProjectID: "proj", SecretID: "other",
	}
	e.timerMu.Lock()
	e.timers[other.TimerID] = other
	e.slots[other.SlotKey] = other.TimerID
	e.timerMu.Unlock()
	_ = sec
	if err := e.retireSecretTimersAfterExpire(ctx, "proj", "target"); err != nil {
		t.Fatalf("retire target = %v", err)
	}
	e.timerMu.Lock()
	_, kept := e.timers[other.TimerID]
	e.timerMu.Unlock()
	if !kept {
		t.Fatal("retire removed another secret's timer")
	}
	if len(fake.cancelsCopy()) != 1 || !strings.Contains(fake.cancelsCopy()[0], b64("target")) {
		t.Fatalf("retire cancels = %v", fake.cancelsCopy())
	}
}
