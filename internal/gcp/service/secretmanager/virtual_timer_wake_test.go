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

func wakeFor(timerID string, due time.Time) virtualtime.WakeEvent {
	return virtualtime.WakeEvent{
		WakeID: "W-" + timerID, SlotID: "S1", TimerID: timerID, LeaseToken: "lease",
		DueTime: virtualtime.NewTimestamp(due), SlotTime: virtualtime.NewTimestamp(due),
	}
}

func TestRegisterAndCancelAuthorityHelpers(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	st := secretmanagerstore.NewMemoryStore()
	e := NewLifecycleEngine(st, LifecycleHooks{})
	d := DesiredTimer{
		TimerID: SecretExpireTimerID("p", "s", t0), SlotKey: expireSlot("p", "s"),
		Kind: TimerKindSecretExpire, Due: t0, ProjectID: "p", SecretID: "s", VersionID: "v",
	}
	if _, err := e.registerTimerAuthorityLocked(ctx, d); err == nil {
		t.Fatal("register without client succeeded")
	}
	fake := &smVTClient{}
	e.timerMu.Lock()
	e.vt = fake
	e.timerMu.Unlock()
	fake.setRegisterErr(errors.New("register failed"))
	if _, err := e.registerTimerAuthorityLocked(ctx, d); err == nil {
		t.Fatal("register error swallowed")
	}
	fake.setRegisterErr(nil)
	fake.setNilRegisterResponse(true)
	if _, err := e.registerTimerAuthorityLocked(ctx, d); err == nil {
		t.Fatal("nil register response swallowed")
	}
	fake.setNilRegisterResponse(false)
	fake.setRegisterState("fired")
	if _, err := e.registerTimerAuthorityLocked(ctx, d); err == nil {
		t.Fatal("non-pending register swallowed")
	}
	fake.setRegisterState("pending")
	st1, err := e.registerTimerAuthorityLocked(ctx, d)
	if err != nil || !strings.HasSuffix(st1.IdempotencyKey, "/g0") || st1.Due != t0 || st1.VersionID != "v" {
		t.Fatalf("register state = %+v, err=%v", st1, err)
	}
	e.timerGen[d.SlotKey] = 2
	st2, err := e.registerTimerAuthorityLocked(ctx, d)
	if err != nil || !strings.HasSuffix(st2.IdempotencyKey, "/g2") {
		t.Fatalf("register gen = %+v, err=%v", st2, err)
	}

	e.timerMu.Lock()
	e.vt = nil
	e.timerMu.Unlock()
	if err := e.cancelTimerAuthorityLocked(ctx, d.TimerID); err == nil {
		t.Fatal("cancel without client succeeded")
	}
	if err := e.cancelTimerAuthorityIgnore(ctx, d.TimerID); err != nil {
		t.Fatalf("ignore cancel without client = %v", err)
	}
	e.timerMu.Lock()
	e.vt = fake
	e.timerMu.Unlock()
	fake.setCancelErr(errors.New("cancel failed"))
	if err := e.cancelTimerAuthorityLocked(ctx, d.TimerID); err == nil {
		t.Fatal("cancel error swallowed")
	}
	if err := e.cancelTimerAuthorityIgnore(ctx, d.TimerID); err == nil {
		t.Fatal("ignore cancel error swallowed")
	}
	fake.setCancelErr(nil)
	if err := e.cancelTimerAuthorityLocked(ctx, d.TimerID); err != nil {
		t.Fatalf("cancel = %v", err)
	}
	if err := e.cancelTimerAuthorityIgnore(ctx, d.TimerID); err != nil {
		t.Fatalf("ignore cancel = %v", err)
	}
}

func TestLocalTimerRecordingAndForgetHelpers(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	st := secretmanagerstore.NewMemoryStore()
	e := NewLifecycleEngine(st, LifecycleHooks{})
	slot := expireSlot("p", "s")
	otherSlot := rotateSlot("p", "s")
	st1 := TimerState{TimerID: "id1", Due: t0, SlotKey: slot}
	st2 := TimerState{TimerID: "id2", Due: t0, SlotKey: slot}
	st3 := TimerState{TimerID: "id3", Due: t0, SlotKey: otherSlot}

	if err := e.recordTimerLocalLocked(ctx, st1); err != nil {
		t.Fatalf("record local = %v", err)
	}
	if e.currentTimerForSlot(slot) != "id1" || e.currentTimerForSlot("missing") != "" {
		t.Fatalf("currentTimerForSlot = %q", e.currentTimerForSlot(slot))
	}
	// Replace an unknown old id.
	if err := e.recordTimerLocalReplaceLocked(ctx, st2, "unknown"); err != nil {
		t.Fatalf("replace unknown old = %v", err)
	}
	// Replace an old id whose slot points elsewhere.
	e.timerMu.Lock()
	e.timers["id2"] = st2
	e.slots[slot] = "id3"
	e.slots[otherSlot] = "id3"
	e.timerMu.Unlock()
	if err := e.recordTimerLocalReplaceLocked(ctx, st3, "id2"); err != nil {
		t.Fatalf("replace mismatched slot = %v", err)
	}
	if e.currentTimerForSlot(slot) != "id3" {
		t.Fatalf("slot after replace = %q", e.currentTimerForSlot(slot))
	}
	// Replace an old id whose slot still points to it.
	e.timerMu.Lock()
	e.timers["id1"] = TimerState{TimerID: "id1", SlotKey: slot}
	e.slots[slot] = "id1"
	e.timerMu.Unlock()
	if err := e.recordTimerLocalReplaceLocked(ctx, st2, "id1"); err != nil {
		t.Fatalf("replace matching slot = %v", err)
	}
	if _, ok := e.timers["id1"]; ok {
		t.Fatal("replace left old timer")
	}
	if err := e.recordCancelLocalLocked(ctx, slot, "id2"); err != nil {
		t.Fatalf("cancel local = %v", err)
	}
	if _, ok := e.timers["id2"]; ok {
		t.Fatal("cancel local left timer")
	}
	// Mismatched slot cancel still removes the timer and bumps generation.
	e.timerMu.Lock()
	e.timers["id3"] = st3
	e.slots[slot] = "id3"
	e.timerMu.Unlock()
	if err := e.recordCancelLocalLocked(ctx, otherSlot, "id3"); err != nil {
		t.Fatalf("cancel mismatched slot = %v", err)
	}
	if e.currentTimerForSlot(slot) != "id3" {
		t.Fatal("mismatched cancel removed the slot")
	}

	// Mutate errors from a fenced guard propagate.
	fenced := virtualtime.NewEffectBoundary()
	tracker := virtualtime.NewVirtualTaskTracker("S-local", t0)
	fenced.BindSlot(tracker)
	e.SetEffectBoundary(fenced)
	if err := e.recordTimerLocalLocked(ctx, st1); err == nil {
		t.Fatal("recordTimerLocalLocked fenced error swallowed")
	}
	if err := e.recordCancelLocalLocked(ctx, slot, "id3"); err == nil {
		t.Fatal("recordCancelLocalLocked fenced error swallowed")
	}
	if err := e.forgetFiredTimer(ctx, "id3"); err == nil {
		t.Fatal("forgetFiredTimer fenced error swallowed")
	}
	if err := e.removeFiredTimerLocalLocked(ctx, "id3"); err == nil {
		t.Fatal("removeFiredTimerLocalLocked fenced error swallowed")
	}
	e.SetEffectBoundary(nil)
	tracker.Close()

	// Missing timer forget is a no-op.
	if err := e.forgetFiredTimer(ctx, "missing"); err != nil {
		t.Fatalf("forget missing = %v", err)
	}
	// Found timer forget removes timer and matching slot.
	e.timerMu.Lock()
	e.timers = map[string]TimerState{"id4": {TimerID: "id4", SlotKey: slot}}
	e.slots = map[string]string{slot: "id4"}
	e.timerMu.Unlock()
	if err := e.forgetFiredTimer(ctx, "id4"); err != nil {
		t.Fatalf("forget id4 = %v", err)
	}
	if e.currentTimerForSlot(slot) != "" || len(e.timers) != 0 {
		t.Fatalf("forget id4 left state: %+v %+v", e.timers, e.slots)
	}
	// Found timer forget with a slot pointing elsewhere.
	e.timerMu.Lock()
	e.timers = map[string]TimerState{"id5": {TimerID: "id5", SlotKey: slot}}
	e.slots = map[string]string{slot: "other"}
	e.timerMu.Unlock()
	if err := e.forgetFiredTimer(ctx, "id5"); err != nil {
		t.Fatalf("forget id5 = %v", err)
	}
	if e.currentTimerForSlot(slot) != "other" {
		t.Fatal("forget id5 removed mismatched slot")
	}
}

func TestHandleVirtualWakeBasics(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	lifecycleClock(t, t0)
	st := secretmanagerstore.NewMemoryStore()
	e := NewLifecycleEngine(st, LifecycleHooks{})
	wake := wakeFor("unknown", t0)

	res, err := e.HandleVirtualWake(nil, wake)
	if err != nil || res.Result != virtualtime.AckIncomplete {
		t.Fatalf("no client wake = %+v, %v", res, err)
	}

	fake := &smVTClient{}
	e.timerMu.Lock()
	e.vt = fake
	e.timerMu.Unlock()

	// Fenced guard rejects wake processing.
	fenced := virtualtime.NewEffectBoundary()
	tracker := virtualtime.NewVirtualTaskTracker("S-wake-fence", t0)
	fenced.BindSlot(tracker)
	e.SetEffectBoundary(fenced)
	res, err = e.HandleVirtualWake(ctx, wake)
	if err != nil || res.Result != virtualtime.AckIncomplete || !strings.Contains(res.Error.Message, "untracked") {
		t.Fatalf("fenced wake = %+v, %v", res, err)
	}
	e.SetEffectBoundary(nil)
	tracker.Close()

	// Unknown timer id.
	res, err = e.HandleVirtualWake(ctx, wake)
	if err != nil || res.Result != virtualtime.AckIncomplete || !strings.Contains(res.Error.Message, "unknown secretmanager timer id") {
		t.Fatalf("unknown wake = %+v, %v", res, err)
	}

	// Tracked timer that is not yet due is forgotten and acked.
	due := t0.Add(time.Hour)
	e.timerMu.Lock()
	e.timers["tracked-future"] = TimerState{
		TimerID: "tracked-future", Due: due, SlotKey: expireSlot("p", "s"),
		Kind: TimerKindSecretExpire, ProjectID: "p", SecretID: "s",
	}
	e.timerMu.Unlock()
	res, err = e.HandleVirtualWake(ctx, virtualtime.WakeEvent{TimerID: "tracked-future"})
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("future wake = %+v, %v", res, err)
	}
	e.timerMu.Lock()
	_, still := e.timers["tracked-future"]
	e.timerMu.Unlock()
	if still {
		t.Fatal("future wake did not forget the timer")
	}

	// A different current timer for the slot suppresses the wake.
	kind, project, secretID, versionID, parsedDue, ok := ParseTimerID(SecretExpireTimerID("p", "s", t0))
	if !ok {
		t.Fatalf("parse failed: %q %q %q %q %v", kind, project, secretID, versionID, parsedDue)
	}
	_ = kind
	slot := expireSlot("p", "s")
	e.timerMu.Lock()
	e.timers["tracked-current"] = TimerState{
		TimerID: "tracked-current", Due: t0, SlotKey: slot,
		Kind: TimerKindSecretExpire, ProjectID: "p", SecretID: "s",
	}
	e.slots[slot] = "other-timer"
	e.timerMu.Unlock()
	res, err = e.HandleVirtualWake(ctx, wakeFor("tracked-current", t0))
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("superseded wake = %+v, %v", res, err)
	}
	e.timerMu.Lock()
	delete(e.timers, "tracked-current")
	delete(e.slots, slot)
	e.timerMu.Unlock()

	// Tracked timer with an unknown kind reaches the default branch.
	e.timerMu.Lock()
	e.timers["tracked-badkind"] = TimerState{
		TimerID: "tracked-badkind", Due: t0, Kind: "weird", ProjectID: "p", SecretID: "s",
	}
	e.timerMu.Unlock()
	res, err = e.HandleVirtualWake(ctx, wakeFor("tracked-badkind", t0))
	if err != nil || res.Result != virtualtime.AckIncomplete || !strings.Contains(res.Error.Message, "unsupported secretmanager timer kind") {
		t.Fatalf("bad kind wake = %+v, %v", res, err)
	}
	e.timerMu.Lock()
	delete(e.timers, "tracked-badkind")
	e.timerMu.Unlock()
}

func TestHandleExpireWakePaths(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	lifecycleClock(t, t0)

	// Success path, with a sibling rotation timer retired, using nil ctx.
	st := secretmanagerstore.NewMemoryStore()
	e := NewLifecycleEngine(st, LifecycleHooks{})
	fake := &smVTClient{}
	e.timerMu.Lock()
	e.vt = fake
	e.timerMu.Unlock()
	notified := 0
	e.RegisterHooks("test", LifecycleHooks{
		NotifySecretDeleted: func(ctx context.Context, project, secretID string, sec secretmanagerstore.Secret) error {
			notified++
			return nil
		},
	}, nil)
	sec := secretmanagerstore.Secret{
		ID: "exp", ExpireTime: t0,
		Rotation: &secretmanagerstore.Rotation{
			NextRotationTime: t0.Add(time.Hour).Format(time.RFC3339Nano),
			RotationPeriod:   "3600s",
		},
	}
	mustSecret(t, st, "proj", "exp", secretmanagerstore.Secret{
		ExpireTime: sec.ExpireTime, Rotation: sec.Rotation,
	})
	if err := e.SyncSecretTimers(ctx, "proj", sec); err != nil {
		t.Fatal(err)
	}
	id := SecretExpireTimerID("proj", "exp", t0)
	res, err := e.HandleVirtualWake(nil, wakeFor(id, t0))
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("expire wake = %+v, %v", res, err)
	}
	if notified != 1 {
		t.Fatalf("expire notifications = %d, want 1", notified)
	}
	if _, err := st.GetSecret(ctx, "proj", "exp"); !errors.Is(err, secretmanagerstore.ErrNoSuchSecret) {
		t.Fatalf("expired secret still present: %v", err)
	}
	if len(fake.cancelsCopy()) == 0 {
		t.Fatal("expire retire did not cancel sibling rotation timer")
	}

	// Duplicate wake for the missing secret is a stale AckOK.
	res, err = e.HandleVirtualWake(ctx, wakeFor(id, t0))
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("duplicate expire wake = %+v, %v", res, err)
	}
	if notified != 1 {
		t.Fatalf("duplicate expire notified again: %d", notified)
	}

	// Stale secret (no expiration, mismatched expiration, or not yet expired).
	staleCases := []secretmanagerstore.Secret{
		{ID: "noexp"},
		{ID: "noexp", ExpireTime: t0.Add(time.Hour)},
	}
	for _, s := range staleCases {
		st2 := secretmanagerstore.NewMemoryStore()
		e2 := NewLifecycleEngine(st2, LifecycleHooks{})
		fake2 := &smVTClient{}
		e2.timerMu.Lock()
		e2.vt = fake2
		e2.timerMu.Unlock()
		mustSecret(t, st2, "proj", "noexp", s)
		res, err := e2.HandleVirtualWake(ctx, wakeFor(SecretExpireTimerID("proj", "noexp", t0), t0))
		if err != nil || res.Result != virtualtime.AckOK {
			t.Fatalf("stale expire %+v = %+v, %v", s, res, err)
		}
	}

	// Store errors on GetSecret and on the expiration mutation.
	st3 := secretmanagerstore.NewMemoryStore()
	mustSecret(t, st3, "proj", "geterr", secretmanagerstore.Secret{ExpireTime: t0})
	mustSecret(t, st3, "proj", "deleterr", secretmanagerstore.Secret{ExpireTime: t0})
	mustSecret(t, st3, "proj", "race", secretmanagerstore.Secret{ExpireTime: t0})
	faults := &smStoreFaults{}
	faults.getSecret = func(project, id string) error {
		if id == "geterr" {
			return errors.New("get expire secret failed")
		}
		return nil
	}
	faults.deleteSecretIf = func(project, id string) error {
		switch id {
		case "deleterr":
			return errors.New("delete secret failed")
		case "race":
			cur, err := st3.GetSecret(ctx, project, id)
			if err != nil {
				return err
			}
			cur.ExpireTime = t0.Add(time.Hour)
			return st3.UpdateSecret(ctx, project, id, cur)
		}
		return nil
	}
	e3 := NewLifecycleEngine(&smFaultStore{Store: st3, faults: faults}, LifecycleHooks{})
	fake3 := &smVTClient{}
	e3.timerMu.Lock()
	e3.vt = fake3
	e3.timerMu.Unlock()
	res, err = e3.HandleVirtualWake(ctx, wakeFor(SecretExpireTimerID("proj", "geterr", t0), t0))
	if err != nil || res.Result != virtualtime.AckIncomplete || !strings.Contains(res.Error.Message, "get expire secret failed") {
		t.Fatalf("expire get error = %+v, %v", res, err)
	}
	res, err = e3.HandleVirtualWake(ctx, wakeFor(SecretExpireTimerID("proj", "deleterr", t0), t0))
	if err != nil || res.Result != virtualtime.AckIncomplete || !strings.Contains(res.Error.Message, "delete secret failed") {
		t.Fatalf("expire delete error = %+v, %v", res, err)
	}
	res, err = e3.HandleVirtualWake(ctx, wakeFor(SecretExpireTimerID("proj", "race", t0), t0))
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("expire race = %+v, %v", res, err)
	}

	// Notification failure.
	st4 := secretmanagerstore.NewMemoryStore()
	mustSecret(t, st4, "proj", "notifyerr", secretmanagerstore.Secret{ExpireTime: t0})
	e4 := NewLifecycleEngine(st4, LifecycleHooks{})
	fake4 := &smVTClient{}
	e4.timerMu.Lock()
	e4.vt = fake4
	e4.timerMu.Unlock()
	e4.RegisterHooks("test", LifecycleHooks{
		NotifySecretDeleted: func(context.Context, string, string, secretmanagerstore.Secret) error {
			return errors.New("delete notify failed")
		},
	}, nil)
	res, err = e4.HandleVirtualWake(ctx, wakeFor(SecretExpireTimerID("proj", "notifyerr", t0), t0))
	if err != nil || res.Result != virtualtime.AckIncomplete || !strings.Contains(res.Error.Message, "delete notify failed") {
		t.Fatalf("expire notify error = %+v, %v", res, err)
	}

	// Retire failure after a successful expire.
	st5 := secretmanagerstore.NewMemoryStore()
	e5 := NewLifecycleEngine(st5, LifecycleHooks{})
	fake5 := &smVTClient{}
	e5.timerMu.Lock()
	e5.vt = fake5
	e5.timerMu.Unlock()
	sec5 := secretmanagerstore.Secret{
		ID: "retirefail", ExpireTime: t0,
		Rotation: &secretmanagerstore.Rotation{
			NextRotationTime: t0.Add(time.Hour).Format(time.RFC3339Nano),
			RotationPeriod:   "3600s",
		},
	}
	mustSecret(t, st5, "proj", "retirefail", secretmanagerstore.Secret{
		ExpireTime: sec5.ExpireTime, Rotation: sec5.Rotation,
	})
	if err := e5.SyncSecretTimers(ctx, "proj", sec5); err != nil {
		t.Fatal(err)
	}
	fake5.setCancelErr(errors.New("retire cancel failed"))
	res, err = e5.HandleVirtualWake(ctx, wakeFor(SecretExpireTimerID("proj", "retirefail", t0), t0))
	if err != nil || res.Result != virtualtime.AckIncomplete || !strings.Contains(res.Error.Message, "retire cancel failed") {
		t.Fatalf("expire retire error = %+v, %v", res, err)
	}
}

func TestHandleRotateWakePaths(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	lifecycleClock(t, t0)

	st := secretmanagerstore.NewMemoryStore()
	e := NewLifecycleEngine(st, LifecycleHooks{})
	fake := &smVTClient{}
	e.timerMu.Lock()
	e.vt = fake
	e.timerMu.Unlock()
	rotated := 0
	notifyErrID := "notifyerr"
	e.RegisterHooks("test", LifecycleHooks{
		NotifySecretRotated: func(ctx context.Context, project, secretID string, sec secretmanagerstore.Secret) error {
			rotated++
			if secretID == notifyErrID {
				return errors.New("rotate notify failed")
			}
			return nil
		},
	}, nil)
	dueRot := &secretmanagerstore.Rotation{
		NextRotationTime: t0.Format(time.RFC3339Nano),
		RotationPeriod:   "3600s",
	}
	sec := secretmanagerstore.Secret{ID: "rot", Rotation: dueRot}
	mustSecret(t, st, "proj", "rot", secretmanagerstore.Secret{Rotation: dueRot})
	if err := e.SyncSecretTimers(ctx, "proj", sec); err != nil {
		t.Fatal(err)
	}
	id := SecretRotationTimerID("proj", "rot", t0)
	res, err := e.HandleVirtualWake(ctx, wakeFor(id, t0))
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("rotate wake = %+v, %v", res, err)
	}
	nextDue := t0.Add(time.Hour)
	stored, err := st.GetSecret(ctx, "proj", "rot")
	if err != nil || stored.Rotation.NextRotationTime != nextDue.Format(time.RFC3339Nano) {
		t.Fatalf("rotated secret = %+v, %v", stored.Rotation, err)
	}
	if len(res.CascadedTimerIDs) != 1 || res.CascadedTimerIDs[0] != SecretRotationTimerID("proj", "rot", nextDue) {
		t.Fatalf("cascaded = %v", res.CascadedTimerIDs)
	}
	if rotated != 1 {
		t.Fatalf("rotated notifications = %d", rotated)
	}

	// Empty rotation period re-registers the same instant, yielding no cascade.
	noCascade := secretmanagerstore.Secret{
		ID: "rotnc", Rotation: &secretmanagerstore.Rotation{NextRotationTime: t0.Format(time.RFC3339Nano)},
	}
	mustSecret(t, st, "proj", "rotnc", secretmanagerstore.Secret{Rotation: noCascade.Rotation})
	res, err = e.HandleVirtualWake(ctx, wakeFor(SecretRotationTimerID("proj", "rotnc", t0), t0))
	if err != nil || res.Result != virtualtime.AckOK || len(res.CascadedTimerIDs) != 0 {
		t.Fatalf("no-cascade rotate = %+v, %v", res, err)
	}

	// Missing secret, nil rotation, empty next time, invalid time, mismatch.
	mustSecret(t, st, "proj", "rotnil", secretmanagerstore.Secret{})
	mustSecret(t, st, "proj", "rotempty", secretmanagerstore.Secret{Rotation: &secretmanagerstore.Rotation{}})
	mustSecret(t, st, "proj", "rotbad", secretmanagerstore.Secret{Rotation: &secretmanagerstore.Rotation{NextRotationTime: "bad"}})
	mustSecret(t, st, "proj", "rotfuture", secretmanagerstore.Secret{Rotation: &secretmanagerstore.Rotation{
		NextRotationTime: t0.Add(time.Hour).Format(time.RFC3339Nano),
	}})
	for _, tc := range []struct {
		secretID string
		due      time.Time
	}{
		{"missing", t0},
		{"rotnil", t0},
		{"rotempty", t0},
		{"rotbad", t0},
		{"rotfuture", t0},
	} {
		res, err := e.HandleVirtualWake(ctx, wakeFor(SecretRotationTimerID("proj", tc.secretID, tc.due), tc.due))
		if err != nil || res.Result != virtualtime.AckOK {
			t.Fatalf("stale rotate %s = %+v, %v", tc.secretID, res, err)
		}
	}

	// Store/mutation/notification/sync errors.
	mustSecret(t, st, "proj", "geterr", secretmanagerstore.Secret{Rotation: dueRot})
	mustSecret(t, st, "proj", "uperr", secretmanagerstore.Secret{Rotation: dueRot})
	mustSecret(t, st, "proj", "skip", secretmanagerstore.Secret{Rotation: dueRot})
	mustSecret(t, st, "proj", "notifyerr", secretmanagerstore.Secret{Rotation: dueRot})
	mustSecret(t, st, "proj", "syncfail", secretmanagerstore.Secret{Rotation: dueRot})
	faults := &smStoreFaults{}
	faults.getSecret = func(project, id string) error {
		if id == "geterr" {
			return errors.New("rotate get failed")
		}
		return nil
	}
	faults.updateSecret = func(project, id string) error {
		switch id {
		case "uperr":
			return errors.New("rotate update failed")
		case "skip":
			return ErrSkipRotation
		}
		return nil
	}
	fe := NewLifecycleEngine(&smFaultStore{Store: st, faults: faults}, LifecycleHooks{})
	fefake := &smVTClient{}
	fe.timerMu.Lock()
	fe.vt = fefake
	fe.timerMu.Unlock()
	fe.RegisterHooks("test", LifecycleHooks{
		NotifySecretRotated: func(ctx context.Context, project, secretID string, sec secretmanagerstore.Secret) error {
			if secretID == notifyErrID {
				return errors.New("rotate notify failed")
			}
			return nil
		},
	}, nil)
	res, err = fe.HandleVirtualWake(ctx, wakeFor(SecretRotationTimerID("proj", "geterr", t0), t0))
	if err != nil || res.Result != virtualtime.AckIncomplete || !strings.Contains(res.Error.Message, "rotate get failed") {
		t.Fatalf("rotate get error = %+v, %v", res, err)
	}
	res, err = fe.HandleVirtualWake(ctx, wakeFor(SecretRotationTimerID("proj", "uperr", t0), t0))
	if err != nil || res.Result != virtualtime.AckIncomplete || !strings.Contains(res.Error.Message, "rotate update failed") {
		t.Fatalf("rotate update error = %+v, %v", res, err)
	}
	res, err = fe.HandleVirtualWake(ctx, wakeFor(SecretRotationTimerID("proj", "skip", t0), t0))
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("rotate skip = %+v, %v", res, err)
	}
	res, err = fe.HandleVirtualWake(ctx, wakeFor(SecretRotationTimerID("proj", "notifyerr", t0), t0))
	if err != nil || res.Result != virtualtime.AckIncomplete || !strings.Contains(res.Error.Message, "rotate notify failed") {
		t.Fatalf("rotate notify error = %+v, %v", res, err)
	}
	fefake.setRegisterHook(func(req virtualtime.TimerRegisterRequest) error {
		if strings.Contains(req.TimerID, b64("syncfail")) {
			return errors.New("sync rotated timer failed")
		}
		return nil
	})
	res, err = fe.HandleVirtualWake(ctx, wakeFor(SecretRotationTimerID("proj", "syncfail", t0), t0))
	if err != nil || res.Result != virtualtime.AckIncomplete || !strings.Contains(res.Error.Message, "sync rotated timer failed") {
		t.Fatalf("rotate sync error = %+v, %v", res, err)
	}

	// Rotate mutation rejected by a guard fenced from the GetSecret hook.
	st2 := secretmanagerstore.NewMemoryStore()
	mustSecret(t, st2, "proj", "mut", secretmanagerstore.Secret{Rotation: dueRot})
	fenced := virtualtime.NewEffectBoundary()
	tracker := virtualtime.NewVirtualTaskTracker("S-rot-mut", t0)
	fenced.BindSlot(tracker)
	var eMut *LifecycleEngine
	faultsMut := &smStoreFaults{
		getSecret: func(project, id string) error {
			if id == "mut" {
				eMut.SetEffectBoundary(fenced)
			}
			return nil
		},
	}
	eMut = NewLifecycleEngine(&smFaultStore{Store: st2, faults: faultsMut}, LifecycleHooks{})
	fakeMut := &smVTClient{}
	eMut.timerMu.Lock()
	eMut.vt = fakeMut
	eMut.timerMu.Unlock()
	res, err = eMut.HandleVirtualWake(ctx, wakeFor(SecretRotationTimerID("proj", "mut", t0), t0))
	if err != nil || res.Result != virtualtime.AckIncomplete || res.Error == nil || res.Error.Code != string(virtualtime.CodeIncomplete) {
		t.Fatalf("rotate mutate boundary error = %+v, %v", res, err)
	}
	eMut.SetEffectBoundary(nil)
	tracker.Close()
}

func TestHandleDestroyWakePaths(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	lifecycleClock(t, t0)

	st := secretmanagerstore.NewMemoryStore()
	e := NewLifecycleEngine(st, LifecycleHooks{})
	fake := &smVTClient{}
	e.timerMu.Lock()
	e.vt = fake
	e.timerMu.Unlock()
	destroyed := 0
	e.RegisterHooks("test", LifecycleHooks{
		NotifyVersionDestroyed: func(ctx context.Context, project, secretID string, v secretmanagerstore.Version) error {
			destroyed++
			return nil
		},
	}, nil)
	v := secretmanagerstore.Version{VersionID: "1", State: "DISABLED", ScheduledDestroyTime: t0}
	mustSecret(t, st, "proj", "dest", secretmanagerstore.Secret{}, v)
	if err := e.SyncVersionTimer(ctx, "proj", "dest", v); err != nil {
		t.Fatal(err)
	}
	id := VersionDestroyTimerID("proj", "dest", "1", t0)
	res, err := e.HandleVirtualWake(ctx, wakeFor(id, t0))
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("destroy wake = %+v, %v", res, err)
	}
	stored, err := st.GetVersion(ctx, "proj", "dest", "1")
	if err != nil || stored.State != "DESTROYED" || !stored.DestroyTime.Equal(t0) {
		t.Fatalf("destroyed version = %+v, %v", stored, err)
	}
	if destroyed != 1 {
		t.Fatalf("destroy notifications = %d", destroyed)
	}

	// Missing version/secret, stale (future/destroyed), store errors,
	// update failure (destroyed=false), notify error and sync error.
	mustSecret(t, st, "proj", "stale", secretmanagerstore.Secret{},
		secretmanagerstore.Version{VersionID: "1", State: "DISABLED", ScheduledDestroyTime: t0.Add(time.Hour)},
		secretmanagerstore.Version{VersionID: "2", State: "DESTROYED", ScheduledDestroyTime: t0})
	mustSecret(t, st, "proj", "geterr", secretmanagerstore.Secret{},
		secretmanagerstore.Version{VersionID: "1", State: "DISABLED", ScheduledDestroyTime: t0})
	mustSecret(t, st, "proj", "upfail", secretmanagerstore.Secret{},
		secretmanagerstore.Version{VersionID: "1", State: "DISABLED", ScheduledDestroyTime: t0})
	mustSecret(t, st, "proj", "notifyerr", secretmanagerstore.Secret{},
		secretmanagerstore.Version{VersionID: "1", State: "DISABLED", ScheduledDestroyTime: t0})
	mustSecret(t, st, "proj", "syncfail", secretmanagerstore.Secret{},
		secretmanagerstore.Version{VersionID: "1", State: "DISABLED", ScheduledDestroyTime: t0})
	faults := &smStoreFaults{}
	faults.getVersion = func(project, secretID, versionID string) error {
		switch secretID {
		case "geterr":
			return errors.New("destroy get failed")
		case "missing-secret":
			return secretmanagerstore.ErrNoSuchSecret
		}
		return nil
	}
	faults.updateVersionIf = func(project, secretID, versionID string) error {
		if secretID == "upfail" {
			return errors.New("destroy update failed")
		}
		return nil
	}
	fe := NewLifecycleEngine(&smFaultStore{Store: st, faults: faults}, LifecycleHooks{})
	fefake := &smVTClient{}
	fe.timerMu.Lock()
	fe.vt = fefake
	fe.timerMu.Unlock()
	fencedForSync := virtualtime.NewEffectBoundary()
	trackerSync := virtualtime.NewVirtualTaskTracker("S-dest-sync", t0)
	fencedForSync.BindSlot(trackerSync)
	fe.RegisterHooks("test", LifecycleHooks{
		NotifyVersionDestroyed: func(ctx context.Context, project, secretID string, v secretmanagerstore.Version) error {
			if secretID == "notifyerr" {
				return errors.New("destroy notify failed")
			}
			if secretID == "syncfail" {
				fe.SetEffectBoundary(fencedForSync)
			}
			return nil
		},
	}, nil)
	for _, tc := range []struct {
		secretID  string
		versionID string
	}{
		{"missing-secret", "1"},
		{"stale", "404"},
		{"stale", "2"},
		{"stale", "1"}, // future schedule, wake due t0 mismatches
	} {
		res, err := fe.HandleVirtualWake(ctx, wakeFor(VersionDestroyTimerID("proj", tc.secretID, tc.versionID, t0), t0))
		if err != nil || res.Result != virtualtime.AckOK {
			t.Fatalf("stale destroy %s/%s = %+v, %v", tc.secretID, tc.versionID, res, err)
		}
	}
	res, err = fe.HandleVirtualWake(ctx, wakeFor(VersionDestroyTimerID("proj", "geterr", "1", t0), t0))
	if err != nil || res.Result != virtualtime.AckIncomplete || !strings.Contains(res.Error.Message, "destroy get failed") {
		t.Fatalf("destroy get error = %+v, %v", res, err)
	}
	res, err = fe.HandleVirtualWake(ctx, wakeFor(VersionDestroyTimerID("proj", "upfail", "1", t0), t0))
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("destroy update failure = %+v, %v", res, err)
	}
	res, err = fe.HandleVirtualWake(ctx, wakeFor(VersionDestroyTimerID("proj", "notifyerr", "1", t0), t0))
	if err != nil || res.Result != virtualtime.AckIncomplete || !strings.Contains(res.Error.Message, "destroy notify failed") {
		t.Fatalf("destroy notify error = %+v, %v", res, err)
	}
	res, err = fe.HandleVirtualWake(ctx, wakeFor(VersionDestroyTimerID("proj", "syncfail", "1", t0), t0))
	if err != nil || res.Result != virtualtime.AckIncomplete || !strings.Contains(res.Error.Message, "sync secretmanager destroy timer") {
		t.Fatalf("destroy sync error = %+v, %v", res, err)
	}
	fe.SetEffectBoundary(nil)
	trackerSync.Close()

	// Destroy mutation rejected by a guard fenced from the GetVersion hook.
	st2 := secretmanagerstore.NewMemoryStore()
	mustSecret(t, st2, "proj", "mut", secretmanagerstore.Secret{},
		secretmanagerstore.Version{VersionID: "1", State: "DISABLED", ScheduledDestroyTime: t0})
	fenced := virtualtime.NewEffectBoundary()
	tracker := virtualtime.NewVirtualTaskTracker("S-dest-mut", t0)
	fenced.BindSlot(tracker)
	var eMut *LifecycleEngine
	faultsMut := &smStoreFaults{
		getVersion: func(project, secretID, versionID string) error {
			if secretID == "mut" {
				eMut.SetEffectBoundary(fenced)
			}
			return nil
		},
	}
	eMut = NewLifecycleEngine(&smFaultStore{Store: st2, faults: faultsMut}, LifecycleHooks{})
	fakeMut := &smVTClient{}
	eMut.timerMu.Lock()
	eMut.vt = fakeMut
	eMut.timerMu.Unlock()
	res, err = eMut.HandleVirtualWake(ctx, wakeFor(VersionDestroyTimerID("proj", "mut", "1", t0), t0))
	if err != nil || res.Result != virtualtime.AckIncomplete || res.Error == nil || res.Error.Code != string(virtualtime.CodeIncomplete) {
		t.Fatalf("destroy mutate boundary error = %+v, %v", res, err)
	}
	eMut.SetEffectBoundary(nil)
	tracker.Close()
}
