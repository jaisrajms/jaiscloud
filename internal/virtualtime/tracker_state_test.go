package virtualtime

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jaiscloud/internal/clock"
)

func TestVirtualTaskTrackerTrackAndQuiescence(t *testing.T) {
	slotTime := time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC)
	tr := NewVirtualTaskTracker("S1", slotTime)
	if tr.SlotID() != "S1" || !tr.Quiescent() {
		t.Fatalf("new tracker snapshot = %+v", tr.Snapshot())
	}
	var sawToken bool
	err := tr.Track(context.Background(), "handler", func(ctx context.Context) error {
		tok, ok := SlotTokenFromContext(ctx)
		if !ok || !tok.Valid() {
			t.Errorf("tracked context missing valid slot token")
		}
		sawToken = ok
		if tr.Pending() != 1 {
			t.Errorf("pending during track = %d, want 1", tr.Pending())
		}
		if tr.Quiescent() {
			t.Errorf("tracker quiescent with in-flight task")
		}
		return tr.Track(context.Background(), "nested", func(ctx context.Context) error {
			tok, ok := SlotTokenFromContext(ctx)
			if !ok || !tok.Valid() {
				t.Errorf("nested context missing valid token")
			}
			if tr.Pending() != 2 {
				t.Errorf("nested pending = %d, want 2", tr.Pending())
			}
			return nil
		})
	})
	if err != nil || !sawToken {
		t.Fatalf("Track = %v sawToken=%v", err, sawToken)
	}
	if !tr.Quiescent() || tr.Pending() != 0 {
		t.Fatalf("tracker not quiescent after Track: %+v", tr.Snapshot())
	}

	// Async Begin/End keeps the slot non-quiescent until End.
	task, err := tr.Begin(context.Background(), TaskAsync, "delivery")
	if err != nil {
		t.Fatal(err)
	}
	if tr.Quiescent() || tr.Pending() != 1 {
		t.Fatal("async task not tracked")
	}
	if !task.Token().Valid() {
		t.Fatal("task token invalid")
	}
	task.End()
	task.End() // idempotent
	if !tr.Quiescent() || tr.Pending() != 0 {
		t.Fatal("async task End did not settle")
	}

	// Closed tracker rejects tokens and new work.
	tok := SlotToken{}
	_ = tr.Track(context.Background(), "capture", func(ctx context.Context) error {
		tok, _ = SlotTokenFromContext(ctx)
		return nil
	})
	if !tok.Valid() {
		t.Fatal("token should be valid while tracker active")
	}
	tr.Close()
	if tok.Valid() {
		t.Fatal("token still valid after Close")
	}
	if err := tr.Track(context.Background(), "late", func(context.Context) error { return nil }); !IsCode(err, CodeSlotFenced) {
		t.Fatalf("Track on closed tracker = %v", err)
	}
	if _, err := tr.Begin(context.Background(), TaskAsync, "late"); !IsCode(err, CodeSlotFenced) {
		t.Fatalf("Begin on closed tracker = %v", err)
	}
}

func TestVirtualTaskTrackerPanicPoisons(t *testing.T) {
	tr := NewVirtualTaskTracker("S1", time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC))
	func() {
		defer func() {
			if recover() == nil {
				t.Errorf("panic was swallowed")
			}
		}()
		_ = tr.Track(context.Background(), "panic", func(context.Context) error {
			panic("boom")
		})
	}()
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatalf("panic did not poison tracker: %+v", tr.Snapshot())
	}
	if tr.Pending() != 0 {
		t.Fatalf("panicking task left pending count %d", tr.Pending())
	}
}

func TestGuardedMutationBoundaryAndPoison(t *testing.T) {
	slotTime := time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC)
	tr := NewVirtualTaskTracker("S1", slotTime)
	b := NewEffectBoundary()
	state := NewGuardedState(b, 0)
	b.BindSlot(tr)
	defer func() {
		b.ClearSlot(tr)
		tr.Close()
	}()

	// Tracked mutation inside a tracked context succeeds.
	if err := tr.Track(context.Background(), "wake", func(ctx context.Context) error {
		return state.Mutate(ctx, "increment", func(v *int) error {
			*v++
			return nil
		})
	}); err != nil {
		t.Fatalf("tracked mutation = %v", err)
	}
	if got := state.Read(); got != 1 {
		t.Fatalf("tracked mutation state = %d", got)
	}

	// Untracked mutation during the slot fence poisons the slot and is rejected.
	err := state.Mutate(context.Background(), "untracked", func(v *int) error {
		*v += 100
		return nil
	})
	if !IsCode(err, CodeIncomplete) {
		t.Fatalf("untracked mutation error = %v, want VirtualTimeIncomplete", err)
	}
	if got := state.Read(); got != 1 {
		t.Fatalf("untracked mutation executed: state=%d", got)
	}
	if !tr.Poisoned() || tr.Quiescent() || tr.UntrackedMutations() != 1 {
		t.Fatalf("untracked mutation did not poison tracker: %+v", tr.Snapshot())
	}
	if !b.Poisoned() || b.Quiescent() {
		t.Fatal("boundary not poisoned/quiescent after untracked mutation")
	}

	// Forged token from a different tracker is rejected and poisons.
	other := NewVirtualTaskTracker("S2", slotTime)
	defer other.Close()
	var forged SlotToken
	_ = other.Track(context.Background(), "capture", func(ctx context.Context) error {
		forged, _ = SlotTokenFromContext(ctx)
		return nil
	})
	tr2 := NewVirtualTaskTracker("S3", slotTime)
	b2 := NewEffectBoundary()
	b2.BindSlot(tr2)
	defer func() {
		b2.ClearSlot(tr2)
		tr2.Close()
	}()
	ctxForged := context.WithValue(context.Background(), slotTokenContextKey{}, forged)
	if err := b2.Mutate(ctxForged, "forged", func() error { return nil }); !IsCode(err, CodeIncomplete) {
		t.Fatalf("forged token mutation = %v", err)
	}
	if !tr2.Poisoned() {
		t.Fatal("forged token did not poison slot")
	}
}

func TestGuardedStateBypassDetected(t *testing.T) {
	// Q2 test-only bypass: code inside this package can reach the unexported
	// raw field, but the tracker is poisoned so the slot cannot report ok.
	slotTime := time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC)
	tr := NewVirtualTaskTracker("S1", slotTime)
	b := NewEffectBoundary()
	b.BindSlot(tr)
	defer func() {
		b.ClearSlot(tr)
		tr.Close()
	}()
	gs := NewGuardedState(b, 10)
	// Simulated bypass touches the raw field and records the untracked mutation.
	gs.mu.Lock()
	gs.value = 999
	gs.mu.Unlock()
	tr.NoteUntrackedMutation("test-only bypass of guarded mutation APIs")
	if !tr.Poisoned() || tr.Quiescent() {
		t.Fatal("bypass not detected/poisoned")
	}
	// Any quiescence check fails, forcing incomplete/abort.
	client := &Client{boundary: b}
	if ok, reason := client.checkQuiescence(slotTime, tr); ok || reason == "" {
		t.Fatalf("poisoned slot reported quiescent: ok=%v reason=%q", ok, reason)
	}
}

func TestEffectBoundaryDrainWaitsForAcceptedIdleMutation(t *testing.T) {
	b := NewEffectBoundary()
	started := make(chan struct{})
	release := make(chan struct{})
	var done atomic.Bool
	go func() {
		_ = b.Mutate(context.Background(), "idle-mutation", func() error {
			close(started)
			<-release
			done.Store(true)
			return nil
		})
	}()
	<-started

	// BindSlot must wait for the accepted in-flight idle mutation rather than
	// fencing underneath it (drain-before-ready).
	bound := make(chan struct{})
	tr := NewVirtualTaskTracker("S1", time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC))
	go func() {
		b.BindSlot(tr)
		close(bound)
	}()
	select {
	case <-bound:
		t.Fatal("BindSlot returned before accepted idle mutation drained")
	case <-time.After(20 * time.Millisecond):
	}
	if done.Load() {
		t.Fatal("mutation unexpectedly finished while held")
	}
	close(release)
	select {
	case <-bound:
		if !done.Load() {
			t.Fatal("BindSlot returned before mutation completion")
		}
	case <-time.After(time.Second):
		t.Fatal("BindSlot did not return after mutation released")
	}

	// ClearSlot waits for in-flight tracked mutation too.
	var innerDone atomic.Bool
	innerStarted := make(chan struct{})
	innerRelease := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = tr.Track(context.Background(), "tracked-mutation", func(ctx context.Context) error {
			return b.Mutate(ctx, "slot-mutation", func() error {
				close(innerStarted)
				<-innerRelease
				innerDone.Store(true)
				return nil
			})
		})
	}()
	<-innerStarted
	cleared := make(chan struct{})
	go func() {
		b.ClearSlot(tr)
		close(cleared)
	}()
	select {
	case <-cleared:
		t.Fatal("ClearSlot returned while tracked mutation in flight")
	case <-time.After(20 * time.Millisecond):
	}
	close(innerRelease)
	select {
	case <-cleared:
	case <-time.After(time.Second):
		t.Fatal("ClearSlot did not return")
	}
	wg.Wait()
	if !innerDone.Load() {
		t.Fatal("tracked mutation not completed")
	}
}

func TestOwnerStateMachineAndEndpointMatrix(t *testing.T) {
	t0 := time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC)
	o := NewOwner()
	if o.State() != StateConnecting || o.Mode() != "virtual" {
		t.Fatalf("new owner state=%s mode=%s", o.State(), o.Mode())
	}

	// Endpoint matrix while connecting.
	checkErr := func(name string, err error, code Code, status int) {
		t.Helper()
		if err == nil || !IsCode(err, code) {
			t.Fatalf("%s error = %v, want %s", name, err, code)
		}
		var ve *Error
		if !errors.As(err, &ve) || ve.HTTPStatus() != status {
			t.Fatalf("%s HTTP status = %v, want %d", name, err, status)
		}
	}
	if err := o.CheckStatusRoute(); err != nil {
		t.Fatalf("status route rejected: %v", err)
	}
	checkErr("business connecting", o.CheckBusiness(), CodeUnavailable, http.StatusServiceUnavailable)
	checkErr("ready connecting", o.CheckReady(), CodeUnavailable, http.StatusServiceUnavailable)
	checkErr("admin connecting", o.CheckAdmin(), CodeUnavailable, http.StatusServiceUnavailable)
	checkErr("clock write", o.CheckClockWrite(), CodeManaged, http.StatusConflict)
	checkErr("tick", o.CheckTick(), CodeManaged, http.StatusConflict)

	// Invalid transitions from connecting to itself? idempotent; lost terminal.
	if err := o.MarkHealthy(true, &t0); err != nil {
		t.Fatalf("MarkHealthy active: %v", err)
	}
	if o.State() != StateHealthyActive {
		t.Fatalf("state = %s", o.State())
	}
	checkErr("business active", o.CheckBusiness(), CodeAdvanceInProgress, http.StatusServiceUnavailable)
	checkErr("ready active", o.CheckReady(), CodeAdvanceInProgress, http.StatusServiceUnavailable)
	checkErr("admin active", o.CheckAdmin(), CodeBarrierActive, http.StatusServiceUnavailable)
	checkErr("export active", o.CheckAdminExport(), CodeBarrierActive, http.StatusServiceUnavailable)
	checkErr("reset active", o.CheckReset(), CodeBarrierActive, http.StatusServiceUnavailable)
	checkErr("clock write active", o.CheckClockWrite(), CodeManaged, http.StatusConflict)

	if err := o.MarkHealthy(false, nil); err != nil {
		t.Fatalf("MarkHealthy idle: %v", err)
	}
	if err := o.CheckBusiness(); err != nil {
		t.Fatalf("healthy idle business rejected: %v", err)
	}
	if err := o.CheckAdmin(); err != nil {
		t.Fatalf("healthy idle admin rejected: %v", err)
	}

	// Degraded.
	if err := o.MarkDegraded(NewError(CodeUnavailable, "lost stream")); err != nil {
		t.Fatalf("MarkDegraded: %v", err)
	}
	if o.State() != StateDegraded {
		t.Fatalf("state = %s", o.State())
	}
	checkErr("business degraded", o.CheckBusiness(), CodeUnavailable, http.StatusServiceUnavailable)
	checkErr("admin degraded", o.CheckAdmin(), CodeUnavailable, http.StatusServiceUnavailable)
	if err := o.MarkHealthy(false, nil); err != nil {
		t.Fatalf("recover healthy: %v", err)
	}

	// Lost is terminal and holds time forever.
	t1 := t0.Add(time.Hour)
	if err := o.Hold(t1); err != nil {
		t.Fatal(err)
	}
	if err := o.MarkLost(CodeEpochMismatch, "epoch mismatch"); err != nil {
		t.Fatal(err)
	}
	checkErr("business lost", o.CheckBusiness(), CodeUnavailable, http.StatusServiceUnavailable)
	checkErr("admin lost", o.CheckAdmin(), CodeUnavailable, http.StatusServiceUnavailable)
	if err := o.MarkHealthy(false, nil); err == nil {
		t.Fatal("lost transitioned back to healthy")
	}
	if err := o.MarkDegraded(nil); err == nil {
		t.Fatal("lost transitioned to degraded")
	}
	if err := o.Hold(t1.Add(time.Hour)); err == nil {
		t.Fatal("lost owner accepted new held time")
	}
	if !o.HeldTime().Equal(t1) {
		t.Fatalf("lost held time changed: %v", o.HeldTime())
	}
	st := o.Status()
	if st.Mode != "virtual" || st.State != StateLost || st.Failure == nil || st.Failure.Code != CodeEpochMismatch || st.Recovery == "" {
		t.Fatalf("lost status = %+v", st)
	}

	// Incomplete is distinct from lost.
	o2 := NewOwner()
	_ = o2.MarkHealthy(true, &t0)
	if err := o2.MarkIncomplete(CodeQuiescenceIncomplete, "untracked"); err != nil {
		t.Fatal(err)
	}
	checkErr("business incomplete", o2.CheckBusiness(), CodeIncomplete, http.StatusServiceUnavailable)
	checkErr("ready incomplete", o2.CheckReady(), CodeIncomplete, http.StatusServiceUnavailable)
	checkErr("admin incomplete", o2.CheckAdmin(), CodeIncomplete, http.StatusServiceUnavailable)
	if err := o2.MarkLost(CodeUnavailable, "later"); err == nil {
		t.Fatal("incomplete transitioned to lost")
	}
	if o2.SlotPhase() != SlotPhaseAborted {
		t.Fatalf("incomplete phase = %s", o2.SlotPhase())
	}

	// No transition to real/fixed/offset via the owner.
	for _, mode := range []string{"real", "fixed", "offset", "", "REAL"} {
		if err := o2.SetClockMode(mode); !IsCode(err, CodeManaged) {
			t.Fatalf("SetClockMode(%q) = %v, want VirtualTimeManaged", mode, err)
		}
	}
	if err := o2.SetClockMode("virtual"); err != nil {
		t.Fatalf("SetClockMode(virtual) = %v", err)
	}
}

func TestOwnerVirtualClockIntegrationAndNoRealFallback(t *testing.T) {
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(clock.UninstallVirtualClockForTesting)
	t0 := time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC)
	o := NewOwner()
	vc, err := o.InstallVirtualClock()
	if err != nil {
		t.Fatalf("InstallVirtualClock: %v", err)
	}
	if vc != clock.CurrentVirtualClock() {
		t.Fatal("installed virtual clock mismatch")
	}
	if !clock.IsVirtualClockInstalled() {
		t.Fatal("clock guard not installed")
	}
	if err := o.MarkHealthy(false, &t0); err != nil {
		t.Fatal(err)
	}
	if got := clock.Now(); !got.Equal(t0) {
		t.Fatalf("clock.Now() = %v, want held %v", got, t0)
	}
	active := t0.Add(5 * time.Minute)
	if err := o.MarkHealthy(true, &active); err != nil {
		t.Fatal(err)
	}
	if got := clock.Now(); !got.Equal(active) {
		t.Fatalf("clock.Now() during slot = %v, want %v", got, active)
	}

	// Every legacy clock writer is blocked while virtual mode is installed.
	clock.SetGlobalClock(clock.RealClock{})
	clock.SetGlobalClock(clock.FixedClock{T: time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)})
	clock.SetGlobalClock(clock.NewOffsetClock(active.Add(time.Hour)))
	if err := clock.TrySetGlobalClock(clock.RealClock{}); !errors.Is(err, clock.ErrVirtualTimeManaged) {
		t.Fatalf("TrySetGlobalClock in virtual mode = %v", err)
	}
	if got := clock.Now(); !got.Equal(active) {
		t.Fatalf("clock.Now() changed after blocked writer: %v", got)
	}
	// Owner.SetClockMode rejects real/fixed/offset.
	for _, mode := range []string{"real", "fixed", "offset"} {
		if err := o.SetClockMode(mode); !IsCode(err, CodeManaged) {
			t.Fatalf("SetClockMode(%q) = %v", mode, err)
		}
	}

	// Terminal loss holds the virtual instant forever; clock never falls back.
	if err := o.MarkLost(CodeEpochMismatch, "mismatch"); err != nil {
		t.Fatal(err)
	}
	if err := o.Hold(active.Add(time.Hour)); err == nil {
		t.Fatal("lost owner accepted new time")
	}
	clock.SetGlobalClock(clock.RealClock{})
	if got := clock.Now(); !got.Equal(active) {
		t.Fatalf("clock fell back after loss: %v", got)
	}
	if err := o.SetClockMode("real"); !IsCode(err, CodeManaged) {
		t.Fatalf("SetClockMode(real) after loss = %v", err)
	}
}

func TestOwnerSingleOwnerClockCapability(t *testing.T) {
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(clock.UninstallVirtualClockForTesting)
	t0 := time.Date(2026, 12, 21, 4, 0, 0, 0, time.UTC)
	o1 := NewOwner()
	vc1, err := o1.InstallVirtualClock()
	if err != nil {
		t.Fatalf("o1 InstallVirtualClock: %v", err)
	}
	// Idempotent call by the original owner returns the same read-only clock and
	// does not mint/change a capability.
	vcAgain, err := o1.InstallVirtualClock()
	if err != nil || vcAgain != vc1 {
		t.Fatalf("idempotent owner install = (%v,%v), want same clock", vcAgain, err)
	}
	// A second owner cannot take over or obtain a writer; no re-mint occurs.
	o2 := NewOwner()
	vc2, err := o2.InstallVirtualClock()
	if vc2 != nil || !errors.Is(err, clock.ErrVirtualTimeManaged) {
		t.Fatalf("second owner InstallVirtualClock = (%v,%v), want ErrVirtualTimeManaged", vc2, err)
	}
	if o2.VirtualClock() != nil {
		t.Fatal("second owner recorded a virtual clock")
	}
	// Direct re-install attempts also fail without issuing a writer.
	vc3, writer3, err := clock.InstallOwnerVirtualClock(t0.Add(time.Hour))
	if vc3 != nil || writer3 != nil || !errors.Is(err, clock.ErrVirtualTimeManaged) {
		t.Fatalf("direct re-install = (%v,%v,%v), want no clock/writer", vc3, writer3, err)
	}
	// The only exported uninstall method is the explicitly named test seam.
	otyp := reflect.TypeOf(o1)
	for i := 0; i < otyp.NumMethod(); i++ {
		name := otyp.Method(i).Name
		if strings.Contains(strings.ToLower(name), "uninstall") && !strings.HasSuffix(name, "ForTesting") {
			t.Fatalf("Owner exposes production uninstall method %q", name)
		}
	}
	// The original owner remains the sole mutator.
	if err := o1.Hold(t0.Add(5 * time.Minute)); err != nil {
		t.Fatalf("o1 Hold: %v", err)
	}
	if got := clock.Now(); !got.Equal(t0.Add(5 * time.Minute)) {
		t.Fatalf("clock.Now() = %v, want owner-held time", got)
	}
	// The second owner cannot mutate the global virtual clock through its own
	// Hold or clock-mode API.
	if err := o2.Hold(t0.Add(10 * time.Minute)); err != nil {
		t.Fatalf("o2 Hold (local state only): %v", err)
	}
	if got := clock.Now(); !got.Equal(t0.Add(5 * time.Minute)) {
		t.Fatalf("o2 Hold changed global virtual clock: %v", got)
	}
	if err := o2.SetClockMode("real"); !IsCode(err, CodeManaged) {
		t.Fatalf("o2 SetClockMode(real) = %v", err)
	}
	// Detaching via the test-only seam while the owner still holds its pointer
	// cannot be used to re-mint a writer through the owner.
	clock.UninstallVirtualClockForTesting()
	vc4, err := o1.InstallVirtualClock()
	if vc4 != nil || !errors.Is(err, clock.ErrVirtualTimeManaged) {
		t.Fatalf("reinstall after external test-only uninstall = (%v,%v), want rejected/no writer", vc4, err)
	}
}
