package config_test

import (
	"context"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/config"
	"jaiscloud/internal/model"
	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

var wakeBaseTime = time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)

func startWakeTestRuntime(t *testing.T) (*config.VirtualTimeRuntime, *authority.Authority) {
	t.Helper()
	t.Cleanup(clock.UninstallVirtualClockForTesting)
	a := authority.New(authority.Config{
		WorldID:   "world-a",
		Epoch:     "E1",
		StartTime: wakeBaseTime,
		Bindings: map[string]authority.Binding{
			"tok-valid-secret": {WorldID: "world-a", ParticipantID: "participant-a"},
		},
	})
	srv := httptest.NewServer(authority.NewServer(a).Handler())
	t.Cleanup(srv.Close)

	resetVirtualTestEnv(t)
	setValidVirtualEnv(t)
	t.Setenv("JAISCLOUD_TIME_SOURCE_URL", srv.URL)
	cfg, err := config.Load(model.CloudAWS)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	rt, err := config.StartVirtualTime(context.Background(), cfg)
	if err != nil {
		t.Fatalf("StartVirtualTime: %v", err)
	}
	return rt, a
}

func startRuntimeStream(t *testing.T, rt *config.VirtualTimeRuntime) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = rt.RunStream(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
		}
	})
}

func waitStreamOpen(t *testing.T, a *authority.Authority, participantID string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		st := a.ControlStatus()
		for _, p := range st.Participants {
			if p.ParticipantID == participantID && p.StreamOpen {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for participant %s stream to open", participantID)
}

func controlAdvance(t *testing.T, a *authority.Authority, to time.Time) (*authority.AdvanceResult, *authority.Error) {
	t.Helper()
	type advanceOut struct {
		res *authority.AdvanceResult
		err *authority.Error
	}
	ch := make(chan advanceOut, 1)
	go func() {
		res, err := a.ControlAdvance(to)
		ch <- advanceOut{res: res, err: err}
	}()
	select {
	case out := <-ch:
		return out.res, out.err
	case <-time.After(8 * time.Second):
		t.Fatal("timed out waiting for ControlAdvance")
		return nil, nil
	}
}

func TestRunStreamDispatchesWakeToRegisteredOwnerHandler(t *testing.T) {
	rt, a := startWakeTestRuntime(t)
	due := wakeBaseTime.Add(time.Minute)
	if _, err := rt.Client.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
		TimerID: "sched/job-a",
		OwnerID: "gcp-cloud-scheduler",
		DueTime: virtualtime.NewTimestamp(due),
	}); err != nil {
		t.Fatalf("RegisterTimer: %v", err)
	}

	type dispatch struct {
		wake  virtualtime.WakeEvent
		token string
		now   time.Time
	}
	got := make(chan dispatch, 1)
	var calls atomic.Int32
	if err := rt.RegisterWakeHandler("gcp-cloud-scheduler", func(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
		calls.Add(1)
		got <- dispatch{
			wake:  wake,
			token: virtualtime.WakeTokenFromContext(ctx),
			now:   clock.Now(),
		}
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}); err != nil {
		t.Fatalf("RegisterWakeHandler: %v", err)
	}
	startRuntimeStream(t, rt)
	waitStreamOpen(t, a, "participant-a")

	res, aerr := controlAdvance(t, a, due)
	if aerr != nil {
		t.Fatalf("ControlAdvance: %v", aerr)
	}
	if res.Incomplete {
		t.Fatalf("advance incomplete: %+v", res)
	}
	select {
	case d := <-got:
		if d.wake.TimerID != "sched/job-a" {
			t.Fatalf("dispatched timer = %q", d.wake.TimerID)
		}
		if d.token != d.wake.LeaseToken || d.token == "" {
			t.Fatalf("wake token = %q, want lease %q", d.token, d.wake.LeaseToken)
		}
		if !d.now.Equal(due) {
			t.Fatalf("handler clock.Now() = %v, want %v", d.now, due)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("registered wake handler was not called")
	}
	if calls.Load() != 1 {
		t.Fatalf("handler calls = %d, want 1", calls.Load())
	}
	if len(res.Slots) == 0 || len(res.Slots[0].Wakes) != 1 || res.Slots[0].Wakes[0].Result != "ok" {
		t.Fatalf("advance result = %+v, want one ok wake", res.Slots)
	}
}

func TestRunStreamUnknownOwnerFailsClosedIncomplete(t *testing.T) {
	rt, a := startWakeTestRuntime(t)
	due := wakeBaseTime.Add(time.Minute)
	if _, err := rt.Client.RegisterTimer(context.Background(), virtualtime.TimerRegisterRequest{
		TimerID: "sched/job-unowned",
		OwnerID: "gcp-cloud-scheduler",
		DueTime: virtualtime.NewTimestamp(due),
	}); err != nil {
		t.Fatalf("RegisterTimer: %v", err)
	}
	var calls atomic.Int32
	if err := rt.RegisterWakeHandler("some-other-owner", func(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
		calls.Add(1)
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}); err != nil {
		t.Fatalf("RegisterWakeHandler: %v", err)
	}
	startRuntimeStream(t, rt)
	waitStreamOpen(t, a, "participant-a")

	res, aerr := controlAdvance(t, a, due)
	if aerr == nil || aerr.Code != "QuiescenceIncomplete" {
		t.Fatalf("ControlAdvance error = %v, want QuiescenceIncomplete (res=%+v)", aerr, res)
	}
	if res == nil || !res.Incomplete {
		t.Fatalf("advance = %+v, want incomplete after unregistered owner wake", res)
	}
	if calls.Load() != 0 {
		t.Fatalf("unrelated handler called %d times", calls.Load())
	}
	if len(res.Slots) == 0 || len(res.Slots[0].Wakes) != 1 || res.Slots[0].Wakes[0].Result != "incomplete" {
		t.Fatalf("advance slots = %+v, want one incomplete wake", res.Slots)
	}
}

func TestRegisterWakeHandlerValidation(t *testing.T) {
	rt, _ := startWakeTestRuntime(t)
	noop := func(context.Context, virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
		return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
	}
	if err := rt.RegisterWakeHandler("", noop); err == nil {
		t.Fatal("empty owner accepted")
	}
	if err := rt.RegisterWakeHandler("owner-a", nil); err == nil {
		t.Fatal("nil handler accepted")
	}
	if err := rt.RegisterWakeHandler("owner-a", noop); err != nil {
		t.Fatalf("first registration: %v", err)
	}
	if err := rt.RegisterWakeHandler("owner-a", noop); err == nil {
		t.Fatal("duplicate owner registration accepted")
	}
}
