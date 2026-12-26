package secretmanager

import (
	"context"
	"errors"
	"sort"
	"strings"
	"testing"
	"time"

	secretmanagerstore "jaiscloud/internal/gcp/store/secretmanager"
	"jaiscloud/internal/virtualtime"
)

func TestResetVirtualState(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	lifecycleClock(t, t0)
	st := secretmanagerstore.NewMemoryStore()
	e := NewLifecycleEngine(st, LifecycleHooks{})
	fake := &smVTClient{}
	e.timerMu.Lock()
	e.vt = fake
	e.timerMu.Unlock()

	sec1 := secretmanagerstore.Secret{
		ID:         "s1",
		ExpireTime: t0.Add(time.Hour),
		Rotation: &secretmanagerstore.Rotation{
			NextRotationTime: t0.Add(2 * time.Hour).Format(time.RFC3339Nano),
			RotationPeriod:   "3600s",
		},
	}
	sec2 := secretmanagerstore.Secret{ID: "s2", ExpireTime: t0.Add(3 * time.Hour)}
	seed := func() {
		t.Helper()
		e.timerMu.Lock()
		e.timers = make(map[string]TimerState)
		e.slots = make(map[string]string)
		e.timerMu.Unlock()
		if err := e.SyncSecretTimers(ctx, "proj", sec1); err != nil {
			t.Fatal(err)
		}
		if err := e.SyncSecretTimers(ctx, "proj", sec2); err != nil {
			t.Fatal(err)
		}
	}

	// First reset with nil ctx, nil timerGen map, and seeded timers.
	seed()
	e.timerMu.Lock()
	e.timerGen = nil
	e.timerMu.Unlock()
	if err := e.ResetVirtualState(nil); err != nil {
		t.Fatalf("ResetVirtualState(nil) = %v", err)
	}
	if cancels := fake.cancelsCopy(); len(cancels) != 3 {
		t.Fatalf("reset cancels = %d, want 3", len(cancels))
	} else if !sort.StringsAreSorted(cancels) {
		t.Fatalf("reset cancels not sorted: %v", cancels)
	}
	e.timerMu.Lock()
	if len(e.timers) != 0 || len(e.slots) != 0 {
		t.Fatalf("reset left local timers: %d slots %d", len(e.timers), len(e.slots))
	}
	if e.timerGen == nil {
		e.timerMu.Unlock()
		t.Fatal("reset left nil timerGen")
	}
	for slot, gen := range e.timerGen {
		if gen == 0 {
			t.Errorf("slot %q generation not bumped", slot)
		}
	}
	e.timerMu.Unlock()

	// Reset with no timers still bumps existing generations.
	before := len(fake.cancelsCopy())
	if err := e.ResetVirtualState(ctx); err != nil {
		t.Fatalf("empty reset = %v", err)
	}
	if len(fake.cancelsCopy()) != before {
		t.Fatalf("empty reset canceled timers: %v", fake.cancelsCopy())
	}
	e.timerMu.Lock()
	for slot, gen := range e.timerGen {
		if gen < 2 {
			t.Errorf("slot %q generation = %d, want >=2", slot, gen)
		}
	}
	e.timerMu.Unlock()

	// Idle path with a plain unfenced guard boundary.
	seed()
	e.SetEffectBoundary(virtualtime.NewEffectBoundary())
	if err := e.ResetVirtualState(ctx); err != nil {
		t.Fatalf("idle reset = %v", err)
	}
	e.SetEffectBoundary(nil)

	// Direct run path with no guard slot at all.
	seed()
	savedGuard := e.guard
	e.guard = nil
	if err := e.ResetVirtualState(ctx); err != nil {
		t.Fatalf("nil-guard reset = %v", err)
	}
	e.guard = savedGuard

	// Fenced reset rejects contexts without a token.
	seed()
	fenced := virtualtime.NewEffectBoundary()
	tracker := virtualtime.NewVirtualTaskTracker("S-reset-fence", t0)
	fenced.BindSlot(tracker)
	e.SetEffectBoundary(fenced)
	if err := e.ResetVirtualState(ctx); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced reset = %v, want advance-in-progress", err)
	}
	// A mismatched slot token passes the fence context check but fails the
	// guard mutation.
	slotCtx, _ := newSlotCtx(t)
	wakeCtx := vtWithWakeToken(slotCtx, "wake")
	if err := e.ResetVirtualState(wakeCtx); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("mismatched tracked reset = %v, want incomplete", err)
	}
	tracker.Close()
	e.SetEffectBoundary(nil)

	// Matching tracked wake context resets cleanly under a fenced guard.
	ownCtx, ownTracker := newSlotCtx(t)
	ownBoundary := virtualtime.NewEffectBoundary()
	ownBoundary.BindSlot(ownTracker)
	seed()
	e.SetEffectBoundary(ownBoundary)
	ownWake := vtWithWakeToken(ownCtx, "wake")
	if err := e.ResetVirtualState(ownWake); err != nil {
		t.Fatalf("tracked reset = %v", err)
	}
	e.SetEffectBoundary(nil)
	ownTracker.Close()

	// Cancellation failure restores already-canceled timers.
	seed()
	fake.mu.Lock()
	fake.cancels = nil
	fake.mu.Unlock()
	cancelCalls := 0
	fake.setCancelHook(func(string) error {
		cancelCalls++
		if cancelCalls == 2 {
			return errors.New("second cancel failed")
		}
		return nil
	})
	fake.setRegisterHook(nil)
	if err := e.ResetVirtualState(ctx); err == nil {
		t.Fatal("reset with cancel failure succeeded")
	}
	if len(fake.registersCopy()) == 0 {
		t.Fatal("reset did not restore the already-canceled timer")
	} else {
		last := fake.registersCopy()[len(fake.registersCopy())-1]
		if !strings.Contains(last.IdempotencyKey, "/resetrestore/") {
			t.Fatalf("restored idempotency key = %q", last.IdempotencyKey)
		}
	}
	e.timerMu.Lock()
	if len(e.timers) != 3 {
		e.timerMu.Unlock()
		t.Fatalf("failed reset changed local timers: %d", len(e.timers))
	}
	e.timerMu.Unlock()
	fake.setCancelHook(nil)

	// A restore failure is surfaced together with the cancel error.
	seed()
	cancelCalls = 0
	fake.setCancelHook(func(string) error {
		cancelCalls++
		if cancelCalls == 2 {
			return errors.New("cancel failed again")
		}
		return nil
	})
	fake.setRegisterHook(func(req virtualtime.TimerRegisterRequest) error {
		if strings.Contains(req.IdempotencyKey, "/resetrestore/") {
			return errors.New("restore register failed")
		}
		return nil
	})
	if err := e.ResetVirtualState(ctx); err == nil {
		t.Fatal("reset with restore failure succeeded")
	}
	fake.setRegisterHook(nil)
	fake.setCancelHook(nil)

	// Failure to mutate local state after canceling is returned.
	seed()
	fenced2 := virtualtime.NewEffectBoundary()
	tracker2 := virtualtime.NewVirtualTaskTracker("S-reset-state", t0)
	fenced2.BindSlot(tracker2)
	fake.setCancelHook(func(string) error {
		e.SetEffectBoundary(fenced2)
		return nil
	})
	if err := e.ResetVirtualState(ctx); err == nil {
		t.Fatal("reset state mutation failure succeeded")
	}
	fake.setCancelHook(nil)
	e.SetEffectBoundary(nil)
	tracker2.Close()
}

func TestRegisterTimerStateWithClient(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	st := secretmanagerstore.NewMemoryStore()
	e := NewLifecycleEngine(st, LifecycleHooks{})
	fake := &smVTClient{}
	state := TimerState{
		TimerID: "tid", IdempotencyKey: "existing", Due: t0,
		SlotKey: expireSlot("p", "s"), Kind: TimerKindSecretExpire,
		ProjectID: "p", SecretID: "s", VersionID: "v",
	}
	got, err := e.registerTimerStateWithClient(ctx, fake, state, false)
	if err != nil || got.IdempotencyKey != "existing" {
		t.Fatalf("existing idem = %+v, %v", got, err)
	}
	got, err = e.registerTimerStateWithClient(ctx, fake, state, true)
	if err != nil || !strings.Contains(got.IdempotencyKey, "/resetrestore/") || got.IdempotencyKey == "existing" {
		t.Fatalf("fresh idem = %+v, %v", got, err)
	}
	empty := state
	empty.IdempotencyKey = ""
	got, err = e.registerTimerStateWithClient(ctx, fake, empty, false)
	if err != nil || !strings.Contains(got.IdempotencyKey, "/resetrestore/") {
		t.Fatalf("empty idem = %+v, %v", got, err)
	}

	fake.setRegisterErr(errors.New("register failed"))
	if _, err := e.registerTimerStateWithClient(ctx, fake, state, false); err == nil {
		t.Fatal("register error swallowed")
	}
	fake.setRegisterErr(nil)
	fake.setNilRegisterResponse(true)
	if _, err := e.registerTimerStateWithClient(ctx, fake, state, false); err == nil {
		t.Fatal("nil response swallowed")
	}
	fake.setNilRegisterResponse(false)
	fake.setRegisterState("fired")
	if _, err := e.registerTimerStateWithClient(ctx, fake, state, false); err == nil {
		t.Fatal("non-pending response swallowed")
	}
	fake.setRegisterState("pending")
	if _, err := e.registerTimerStateWithClient(ctx, fake, state, false); err != nil {
		t.Fatalf("pending response = %v", err)
	}
}
