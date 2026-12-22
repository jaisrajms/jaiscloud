package config_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"jaiscloud/internal/config"
	"jaiscloud/internal/virtualtime"
)

type fakeVirtualTimerEngine struct {
	attachCalls    atomic.Int32
	reconcileCalls atomic.Int32
	attachErr      error
	reconcileErr   error
}

func (f *fakeVirtualTimerEngine) SetVirtualTimerContext(_ context.Context, _ *virtualtime.Client) error {
	f.attachCalls.Add(1)
	return f.attachErr
}

func (f *fakeVirtualTimerEngine) ReconcileVirtualTimers(_ context.Context) error {
	f.reconcileCalls.Add(1)
	return f.reconcileErr
}

func TestVirtualEngineWiringAttachesAndReconcilesAtHealthyIdle(t *testing.T) {
	rt, _ := startWakeTestRuntime(t)
	engine := &fakeVirtualTimerEngine{}
	wiring := config.NewVirtualEngineWiring("test-engine")
	var boundaryCalls atomic.Int32
	setBoundaries := func(b *virtualtime.EffectBoundary) {
		if b == nil {
			t.Fatal("setBoundaries got nil boundary")
		}
		boundaryCalls.Add(1)
	}

	if !wiring.NeedsWiring() {
		t.Fatal("fresh wiring should need attach")
	}
	if err := wiring.AttachAtHealthyIdle(context.Background(), rt, engine, setBoundaries); err != nil {
		t.Fatalf("AttachAtHealthyIdle: %v", err)
	}
	if wiring.NeedsWiring() {
		t.Fatal("wiring still pending after successful attach")
	}
	if got := boundaryCalls.Load(); got != 1 {
		t.Fatalf("setBoundaries calls = %d, want 1", got)
	}
	if got := engine.attachCalls.Load(); got != 1 {
		t.Fatalf("SetVirtualTimerContext calls = %d, want 1", got)
	}
	if got := engine.reconcileCalls.Load(); got != 1 {
		t.Fatalf("ReconcileVirtualTimers calls = %d, want 1", got)
	}

	// A second attach (post-restore reconcile) must reconcile again without
	// reconfiguring boundaries or the timer client.
	if err := wiring.AttachAtHealthyIdle(context.Background(), rt, engine, setBoundaries); err != nil {
		t.Fatalf("second AttachAtHealthyIdle: %v", err)
	}
	if got := boundaryCalls.Load(); got != 1 {
		t.Fatalf("setBoundaries calls after reconcile = %d, want 1", got)
	}
	if got := engine.attachCalls.Load(); got != 1 {
		t.Fatalf("SetVirtualTimerContext calls after reconcile = %d, want 1", got)
	}
	if got := engine.reconcileCalls.Load(); got != 2 {
		t.Fatalf("ReconcileVirtualTimers calls after reconcile = %d, want 2", got)
	}
}

func TestVirtualEngineWiringDefersUnderActiveSlotFence(t *testing.T) {
	rt, _ := startWakeTestRuntime(t)
	held := wakeBaseTime.Add(time.Minute)
	if err := rt.Owner.MarkHealthy(true, &held); err != nil {
		t.Fatalf("MarkHealthy(active): %v", err)
	}
	tracker := virtualtime.NewVirtualTaskTracker("S-attach", held)
	rt.Client.Boundary().BindSlot(tracker)
	if rt.MutationsAllowedAtIdle() {
		t.Fatal("fenced runtime reported idle mutations allowed")
	}

	engine := &fakeVirtualTimerEngine{}
	wiring := config.NewVirtualEngineWiring("test-engine")
	var boundaryCalls atomic.Int32
	setBoundaries := func(*virtualtime.EffectBoundary) { boundaryCalls.Add(1) }

	if err := wiring.AttachAtHealthyIdle(context.Background(), rt, engine, setBoundaries); err != nil {
		t.Fatalf("AttachAtHealthyIdle under fence: %v", err)
	}
	if !wiring.NeedsWiring() {
		t.Fatal("fenced wiring was not marked pending")
	}
	if engine.attachCalls.Load() != 0 || engine.reconcileCalls.Load() != 0 || boundaryCalls.Load() != 0 {
		t.Fatal("wiring mutated state while slot fence was active")
	}
	if tracker.Poisoned() {
		t.Fatalf("active-slot tracker poisoned: %s", tracker.PoisonReason())
	}

	done := make(chan error, 1)
	go func() {
		_, err := wiring.ReconcileDeferred(context.Background(), rt, engine, setBoundaries)
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("deferred wiring ran before fence cleared (err=%v)", err)
	case <-time.After(50 * time.Millisecond):
	}
	if tracker.Poisoned() {
		t.Fatalf("tracker poisoned while deferred wiring waited: %s", tracker.PoisonReason())
	}

	rt.Client.Boundary().ClearSlot(tracker)
	tracker.Close()
	if err := rt.Owner.MarkHealthy(false, &held); err != nil {
		t.Fatalf("MarkHealthy(idle): %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ReconcileDeferred: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("deferred wiring did not complete after healthy idle")
	}
	if wiring.NeedsWiring() {
		t.Fatal("wiring still pending after deferred reconcile")
	}
	if engine.attachCalls.Load() != 1 || engine.reconcileCalls.Load() != 1 || boundaryCalls.Load() != 1 {
		t.Fatalf("calls attach=%d reconcile=%d boundaries=%d, want 1/1/1",
			engine.attachCalls.Load(), engine.reconcileCalls.Load(), boundaryCalls.Load())
	}
	if tracker.Poisoned() {
		t.Fatalf("tracker poisoned after deferred wiring: %s", tracker.PoisonReason())
	}
}

func TestVirtualEngineWiringRetriesTransientAdvanceInProgress(t *testing.T) {
	rt, _ := startWakeTestRuntime(t)

	// First attach loses a race with an incoming slot fence: the engine returns
	// VirtualTimeAdvanceInProgress. AttachAtHealthyIdle absorbs it as pending.
	transient := &fakeVirtualTimerEngine{
		attachErr: virtualtime.NewError(virtualtime.CodeAdvanceInProgress, "slot fence raced in"),
	}
	wiring := config.NewVirtualEngineWiring("test-engine")
	var boundaryCalls atomic.Int32
	setBoundaries := func(*virtualtime.EffectBoundary) { boundaryCalls.Add(1) }
	if err := wiring.AttachAtHealthyIdle(context.Background(), rt, transient, setBoundaries); err != nil {
		t.Fatalf("AttachAtHealthyIdle transient error: %v", err)
	}
	if !wiring.NeedsWiring() {
		t.Fatal("transient attach failure did not mark pending")
	}

	// The deferred reconciler retries until the engine succeeds.
	var attempts atomic.Int32
	engine := &retryingVirtualTimerEngine{attempts: &attempts, failFirst: 2}
	attemptsMade, err := wiring.ReconcileDeferred(context.Background(), rt, engine, setBoundaries)
	if err != nil {
		t.Fatalf("ReconcileDeferred: %v", err)
	}
	if attemptsMade < 3 {
		t.Fatalf("attempts = %d, want at least 3 (two transient failures then success)", attemptsMade)
	}
	if wiring.NeedsWiring() {
		t.Fatal("wiring still pending after retry succeeded")
	}
	if got := boundaryCalls.Load(); got != 1 {
		t.Fatalf("setBoundaries calls = %d, want 1 across retries", got)
	}
}

type retryingVirtualTimerEngine struct {
	attempts  *atomic.Int32
	failFirst int32
}

func (r *retryingVirtualTimerEngine) SetVirtualTimerContext(_ context.Context, _ *virtualtime.Client) error {
	if r.attempts.Add(1) <= r.failFirst {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress, "slot fence raced in")
	}
	return nil
}

func (r *retryingVirtualTimerEngine) ReconcileVirtualTimers(_ context.Context) error { return nil }
