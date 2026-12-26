package clock

import (
	"errors"
	"reflect"
	"testing"
	"time"
)

func TestDefaultClocksUnchanged(t *testing.T) {
	t0 := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	// Ensure default mode behaves exactly as before: SetGlobalClock accepts
	// Real, Fixed and Offset clocks and Now reflects them.
	SetGlobalClock(FixedClock{T: t0})
	if got := Now(); !got.Equal(t0) {
		t.Fatalf("fixed global clock Now() = %v, want %v", got, t0)
	}
	offset := NewOffsetClock(t0)
	SetGlobalClock(offset)
	if got := Now(); got.Before(t0) {
		t.Fatalf("offset clock went backwards: %v < %v", got, t0)
	}
	if err := TrySetGlobalClock(nil); err != nil {
		t.Fatalf("TrySetGlobalClock(nil) in default mode: %v", err)
	}
	if got := Now(); RealNow().Sub(got) > time.Minute {
		t.Fatalf("nil clock did not restore real time: %v", got)
	}
	SetGlobalClock(RealClock{})
}

func TestVirtualClockHeld(t *testing.T) {
	t.Cleanup(UninstallVirtualClockForTesting)
	UninstallVirtualClockForTesting()
	t0 := time.Date(2026, 12, 21, 1, 2, 3, 123456789, time.UTC)
	vc, writer, err := InstallOwnerVirtualClock(t0)
	if err != nil {
		t.Fatalf("InstallOwnerVirtualClock: %v", err)
	}
	if !vc.Now().Equal(t0) || !vc.Held().Equal(t0) {
		t.Fatalf("initial virtual time = %v", vc.Now())
	}
	// Give it a non-UTC input; it must normalise to UTC.
	loc := time.FixedZone("X", 3600)
	if err := writer.Set(t0.Add(time.Hour).In(loc)); err != nil {
		t.Fatalf("writer.Set: %v", err)
	}
	if got := vc.Now(); !got.Equal(t0.Add(time.Hour)) || got.Location() != time.UTC {
		t.Fatalf("Set virtual time = %v (%v), want UTC", got, got.Location())
	}
}

func TestVirtualClockGuardPreventsRealFixedOffset(t *testing.T) {
	t.Cleanup(UninstallVirtualClockForTesting)
	UninstallVirtualClockForTesting()
	t0 := time.Date(2026, 12, 21, 2, 0, 0, 0, time.UTC)
	vc, writer, err := InstallOwnerVirtualClock(t0)
	if err != nil {
		t.Fatalf("InstallOwnerVirtualClock: %v", err)
	}
	if !IsVirtualClockInstalled() || CurrentVirtualClock() != vc {
		t.Fatal("virtual clock not reported installed")
	}
	if got := Now(); !got.Equal(t0) {
		t.Fatalf("Now() = %v, want %v", got, t0)
	}

	clocks := []Clock{
		RealClock{},
		FixedClock{T: t0.Add(time.Hour)},
		NewOffsetClock(t0.Add(2 * time.Hour)),
		nil, // nil means RealClock{}, still forbidden in virtual mode
	}
	for _, clk := range clocks {
		if err := TrySetGlobalClock(clk); !errors.Is(err, ErrVirtualTimeManaged) {
			t.Fatalf("TrySetGlobalClock(%T) error = %v, want ErrVirtualTimeManaged", clk, err)
		}
		SetGlobalClock(clk) // legacy call site must be a no-op
		if got := Now(); !got.Equal(t0) {
			t.Fatalf("clock changed after SetGlobalClock(%T): got %v want %v", clk, got, t0)
		}
	}

	// The mode owner updates held time through its install writer capability.
	t1 := t0.Add(5 * time.Minute)
	if err := writer.Set(t1); err != nil {
		t.Fatalf("writer.Set: %v", err)
	}
	if got := Now(); !got.Equal(t1) {
		t.Fatalf("Now() after virtual Set = %v, want %v", got, t1)
	}

	// Once installed, every further install attempt is rejected and never
	// mints a writer capability, even when the caller holds the read-only clock.
	vc2, writer2, err := InstallOwnerVirtualClock(t0.Add(time.Hour))
	if !errors.Is(err, ErrVirtualTimeManaged) || vc2 != nil || writer2 != nil {
		t.Fatalf("reinstall result = (%v, %v, %v), want (nil, nil, ErrVirtualTimeManaged)", vc2, writer2, err)
	}
	if err := writer2.Set(t0); !errors.Is(err, ErrVirtualTimeManaged) {
		t.Fatalf("nil rejected writer Set error = %v, want ErrVirtualTimeManaged", err)
	}
	if CurrentVirtualClock() != vc {
		t.Fatal("failed reinstall changed installed clock")
	}
	// The original owner writer remains the only capability and still works.
	t1 = t1.Add(time.Second)
	if err := writer.Set(t1); err != nil {
		t.Fatalf("original writer.Set: %v", err)
	}
	if got := Now(); !got.Equal(t1) {
		t.Fatalf("Now() after original writer.Set = %v, want %v", got, t1)
	}
	// RealNow always bypasses virtual time.
	if RealNow().Before(t1) {
		t.Fatalf("RealNow() = %v unexpectedly before virtual held time %v", RealNow(), t1)
	}

	UninstallVirtualClockForTesting()
	// A writer from the uninstalled clock is detached and cannot mutate time.
	if err := writer.Set(t0); !errors.Is(err, ErrVirtualTimeManaged) {
		t.Fatalf("detached writer.Set error = %v, want ErrVirtualTimeManaged", err)
	}
	if IsVirtualClockInstalled() || CurrentVirtualClock() != nil {
		t.Fatal("virtual clock still installed after cleanup")
	}
	if err := TrySetGlobalClock(FixedClock{T: t0}); err != nil {
		t.Fatalf("TrySetGlobalClock after uninstall: %v", err)
	}
	if !Now().Equal(t0) {
		t.Fatalf("fixed clock after uninstall = %v", Now())
	}
	SetGlobalClock(RealClock{})
}

func TestPublicReadOnlyClockCannotObtainWriterOrUninstall(t *testing.T) {
	t.Cleanup(UninstallVirtualClockForTesting)
	UninstallVirtualClockForTesting()
	t0 := time.Date(2026, 12, 21, 3, 0, 0, 0, time.UTC)
	vc, writer, err := InstallOwnerVirtualClock(t0)
	if err != nil {
		t.Fatalf("InstallOwnerVirtualClock: %v", err)
	}
	// The public getter exposes the same read-only clock pointer.
	got := CurrentVirtualClock()
	if got != vc {
		t.Fatal("CurrentVirtualClock did not return installed clock")
	}
	// Its exported method set is read-only: no Set/Uninstall/mutation method.
	typ := reflect.TypeOf(got)
	allowed := map[string]bool{"Now": true, "Held": true}
	for i := 0; i < typ.NumMethod(); i++ {
		name := typ.Method(i).Name
		if !allowed[name] {
			t.Fatalf("VirtualClock exposes unexpected exported method %q", name)
		}
	}
	// A read-only clock pointer is not a writer capability and has no exported
	// API accepting it to obtain one.
	var anyClock any = got
	if _, ok := anyClock.(*VirtualClockWriter); ok {
		t.Fatal("read-only VirtualClock unexpectedly implements VirtualClockWriter")
	}
	// Re-calling the owner install API returns no clock/writer and cannot
	// detach or replace the installed clock.
	againClock, againWriter, err := InstallOwnerVirtualClock(t0.Add(time.Hour))
	if !errors.Is(err, ErrVirtualTimeManaged) || againClock != nil || againWriter != nil {
		t.Fatalf("re-install returned (%v,%v,%v)", againClock, againWriter, err)
	}
	// Production clock writers cannot replace/uninstall virtual mode.
	if err := TrySetGlobalClock(RealClock{}); !errors.Is(err, ErrVirtualTimeManaged) {
		t.Fatalf("TrySetGlobalClock = %v, want ErrVirtualTimeManaged", err)
	}
	SetGlobalClock(RealClock{})
	if !IsVirtualClockInstalled() || CurrentVirtualClock() != vc {
		t.Fatal("production clock write uninstalled virtual clock")
	}
	// Only the original owner writer can still mutate held time.
	t1 := t0.Add(time.Minute)
	if err := writer.Set(t1); err != nil {
		t.Fatalf("owner writer.Set: %v", err)
	}
	if clockNow := Now(); !clockNow.Equal(t1) {
		t.Fatalf("Now() = %v, want %v", clockNow, t1)
	}
}
