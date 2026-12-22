package config_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	schedulercore "jaiscloud/internal/gcp/service/scheduler"
	schedulerstore "jaiscloud/internal/gcp/store/scheduler"
	"jaiscloud/internal/virtualtime"
)

func TestRuntimeMutationsAllowedAtIdleAndDeferredFenceSafety(t *testing.T) {
	rt, _ := startWakeTestRuntime(t)
	if !rt.MutationsAllowedAtIdle() {
		t.Fatal("fresh healthy-idle runtime should allow idle mutations")
	}

	// Simulate an attach snapshot carrying an active-slot fence.
	held := wakeBaseTime.Add(time.Minute)
	if err := rt.Owner.MarkHealthy(true, &held); err != nil {
		t.Fatalf("MarkHealthy(active): %v", err)
	}
	tracker := virtualtime.NewVirtualTaskTracker("S-attach", held)
	rt.Client.Boundary().BindSlot(tracker)
	if rt.MutationsAllowedAtIdle() {
		t.Fatal("fenced runtime must not allow untracked idle mutations")
	}

	called := make(chan struct{}, 1)
	done := make(chan error, 1)
	go func() {
		done <- rt.RunAtHealthyIdle(context.Background(), func(ctx context.Context, client *virtualtime.Client) error {
			called <- struct{}{}
			// Guarded mutation outside a slot must be accepted at healthy idle.
			return client.Boundary().Mutate(ctx, "test.idle.mutation", func() error { return nil })
		})
	}()
	select {
	case <-called:
		t.Fatal("RunAtHealthyIdle invoked callback while active-slot fence was bound")
	case <-time.After(50 * time.Millisecond):
	}
	if tracker.Poisoned() {
		t.Fatalf("tracker poisoned during deferred wait: %s", tracker.PoisonReason())
	}

	rt.Client.Boundary().ClearSlot(tracker)
	tracker.Close()
	if err := rt.Owner.MarkHealthy(false, &held); err != nil {
		t.Fatalf("MarkHealthy(idle): %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("RunAtHealthyIdle: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("RunAtHealthyIdle did not run after fence cleared")
	}
	select {
	case <-called:
	default:
		t.Fatal("callback was not invoked after healthy idle")
	}
	if tracker.Poisoned() {
		t.Fatalf("tracker poisoned after deferred callback: %s", tracker.PoisonReason())
	}
}

func TestRunIdleMutationWithRetryRetriesAdvanceInProgress(t *testing.T) {
	rt, _ := startWakeTestRuntime(t)
	if !rt.MutationsAllowedAtIdle() {
		t.Fatal("runtime should start healthy idle")
	}
	var calls atomic.Int32
	err := rt.RunIdleMutationWithRetry(context.Background(), func(context.Context, *virtualtime.Client) error {
		n := calls.Add(1)
		if n < 3 {
			return virtualtime.NewError(virtualtime.CodeAdvanceInProgress, "slot fence raced in")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("RunIdleMutationWithRetry: %v", err)
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("callback calls = %d, want 3 (two transient fence races then success)", got)
	}
}

func TestRunIdleMutationWithRetryStopsOnContextCancellation(t *testing.T) {
	rt, _ := startWakeTestRuntime(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls atomic.Int32
	started := make(chan struct{}, 1)
	done := make(chan error, 1)
	go func() {
		done <- rt.RunIdleMutationWithRetry(ctx, func(context.Context, *virtualtime.Client) error {
			if calls.Add(1) == 1 {
				started <- struct{}{}
			}
			return virtualtime.NewError(virtualtime.CodeAdvanceInProgress, "slot fence still active")
		})
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("callback never started")
	}
	time.Sleep(25 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("RunIdleMutationWithRetry error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("RunIdleMutationWithRetry did not stop after context cancellation")
	}
	afterCancel := calls.Load()
	if afterCancel < 1 {
		t.Fatalf("callback calls = %d, want at least 1", afterCancel)
	}
	time.Sleep(30 * time.Millisecond)
	if got := calls.Load(); got != afterCancel {
		t.Fatalf("callback retried after cancellation: calls %d -> %d", afterCancel, got)
	}
}

func TestRunIdleMutationWithRetryStopsOnTerminalState(t *testing.T) {
	rt, _ := startWakeTestRuntime(t)
	if err := rt.Owner.MarkLost(virtualtime.CodeConnectFailed, "source lost"); err != nil {
		t.Fatalf("MarkLost: %v", err)
	}
	var calls atomic.Int32
	err := rt.RunIdleMutationWithRetry(context.Background(), func(context.Context, *virtualtime.Client) error {
		calls.Add(1)
		return nil
	})
	if err == nil {
		t.Fatal("expected error in terminal state")
	}
	if got := calls.Load(); got != 0 {
		t.Fatalf("callback calls = %d, want 0 in terminal state", got)
	}
}

func TestSchedulerRestoredEnabledJobReconcilesAtHealthyIdle(t *testing.T) {
	ctx := context.Background()
	rt, _ := startWakeTestRuntime(t)
	mem := schedulerstore.NewMemoryStore()
	engine := schedulercore.NewEngine(mem, schedulercore.NewRunner(nil))

	// Mimic construction before state.json restore: install virtual timer while
	// the store is still empty.
	if err := engine.SetVirtualTimerContext(ctx, rt.Client); err != nil {
		t.Fatalf("SetVirtualTimerContext: %v", err)
	}
	if got := rt.Client.PendingTimers(); len(got) != 0 {
		t.Fatalf("empty store produced timers: %+v", got)
	}

	// Simulate restoring state.json containing an enabled Cloud Scheduler job.
	due := wakeBaseTime.Add(5 * time.Minute)
	src := schedulerstore.NewMemoryStore()
	job := schedulerstore.Job{
		Name:         "restored-job",
		Schedule:     "*/5 * * * *",
		TimeZone:     "UTC",
		Target:       schedulerstore.TargetHTTP,
		HTTP:         &schedulerstore.HttpTarget{URI: "http://example.test/hook", HTTPMethod: "POST"},
		State:        schedulerstore.StateEnabled,
		ScheduleTime: due,
	}
	if err := src.CreateJob(ctx, "proj", "us-central1", job); err != nil {
		t.Fatalf("seed source job: %v", err)
	}
	var snapshot bytes.Buffer
	if err := src.Snapshot(ctx, &snapshot); err != nil {
		t.Fatalf("snapshot source: %v", err)
	}
	if memSetter, ok := any(mem).(interface {
		SetEffectBoundary(*virtualtime.EffectBoundary)
	}); ok {
		memSetter.SetEffectBoundary(rt.Client.Boundary())
	}
	if err := mem.Restore(ctx, bytes.NewReader(snapshot.Bytes())); err != nil {
		t.Fatalf("restore scheduler state: %v", err)
	}

	if err := rt.RunAtHealthyIdle(ctx, func(rctx context.Context, _ *virtualtime.Client) error {
		return engine.ReconcileVirtualTimers(rctx)
	}); err != nil {
		t.Fatalf("reconcile restored job: %v", err)
	}

	timers := rt.Client.PendingTimers()
	if len(timers) != 1 {
		t.Fatalf("pending timers = %d (%+v), want 1 for restored job", len(timers), timers)
	}
	if timers[0].OwnerID != "gcp-cloud-scheduler" ||
		!strings.HasPrefix(timers[0].TimerID, "gcp-scheduler/proj/us-central1/restored-job/") ||
		!timers[0].DueTime.Time.Equal(due) {
		t.Fatalf("restored timer = %+v, want scheduler timer due %v", timers[0], due)
	}
}

func TestSchedulerActiveSlotAttachDefersWiringAndReconcileSafely(t *testing.T) {
	ctx := context.Background()
	rt, _ := startWakeTestRuntime(t)
	due := wakeBaseTime.Add(10 * time.Minute)
	mem := schedulerstore.NewMemoryStore()
	// Seed a restored enabled job before wiring any guard/engine.
	job := schedulerstore.Job{
		Name:         "restored-under-fence",
		Schedule:     "*/5 * * * *",
		TimeZone:     "UTC",
		Target:       schedulerstore.TargetHTTP,
		HTTP:         &schedulerstore.HttpTarget{URI: "http://example.test/hook", HTTPMethod: "POST"},
		State:        schedulerstore.StateEnabled,
		ScheduleTime: due,
	}
	if err := mem.CreateJob(ctx, "proj", "us-central1", job); err != nil {
		t.Fatalf("seed job: %v", err)
	}
	engine := schedulercore.NewEngine(mem, schedulercore.NewRunner(nil))

	// Simulate attach snapshot with an active-slot fence.
	held := wakeBaseTime
	if err := rt.Owner.MarkHealthy(true, &held); err != nil {
		t.Fatalf("MarkHealthy(active): %v", err)
	}
	tracker := virtualtime.NewVirtualTaskTracker("S-attach", held)
	rt.Client.Boundary().BindSlot(tracker)
	if rt.MutationsAllowedAtIdle() {
		t.Fatal("fenced runtime reported idle mutation safe")
	}

	done := make(chan error, 1)
	go func() {
		done <- rt.RunAtHealthyIdle(ctx, func(rctx context.Context, client *virtualtime.Client) error {
			if setter, ok := any(mem).(interface {
				SetEffectBoundary(*virtualtime.EffectBoundary)
			}); ok {
				setter.SetEffectBoundary(client.Boundary())
			}
			if err := engine.SetVirtualTimerContext(rctx, client); err != nil {
				return err
			}
			return engine.ReconcileVirtualTimers(rctx)
		})
	}()

	// While the fence is active no timer may be registered and nothing may poison
	// the slot tracker.
	time.Sleep(50 * time.Millisecond)
	if got := rt.Client.PendingTimers(); len(got) != 0 {
		t.Fatalf("timers registered during active-slot fence: %+v", got)
	}
	if tracker.Poisoned() {
		t.Fatalf("active-slot tracker poisoned before idle: %s", tracker.PoisonReason())
	}

	rt.Client.Boundary().ClearSlot(tracker)
	tracker.Close()
	if err := rt.Owner.MarkHealthy(false, &held); err != nil {
		t.Fatalf("MarkHealthy(idle): %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("deferred scheduler wiring/reconcile: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("deferred scheduler wiring did not complete at healthy idle")
	}
	timers := rt.Client.PendingTimers()
	if len(timers) != 1 {
		t.Fatalf("pending timers = %d (%+v), want 1 after deferred reconcile", len(timers), timers)
	}
	if !strings.HasPrefix(timers[0].TimerID, "gcp-scheduler/proj/us-central1/restored-under-fence/") ||
		!timers[0].DueTime.Time.Equal(due) {
		t.Fatalf("deferred timer = %+v, want due %v", timers[0], due)
	}
	if tracker.Poisoned() {
		t.Fatalf("tracker poisoned after deferred wiring: %s", tracker.PoisonReason())
	}
}
