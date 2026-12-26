package monitoring

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	monitoringpb "cloud.google.com/go/monitoring/apiv3/v2/monitoringpb"

	"jaiscloud/internal/clock"
	monitoringstore "jaiscloud/internal/gcp/store/monitoring"
	"jaiscloud/internal/virtualtime"
)

type fakeMonitoringTimerClient struct {
	mu           sync.Mutex
	registers    []virtualtime.TimerRegisterRequest
	cancels      []string
	registerErr  error
	cancelErr    error
	registerHook func(virtualtime.TimerRegisterRequest) error
	cancelHook   func(string) error
	boundary     *virtualtime.EffectBoundary
}

func (f *fakeMonitoringTimerClient) RegisterTimer(_ context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.registerHook != nil {
		if err := f.registerHook(req); err != nil {
			return nil, err
		}
	}
	if f.registerErr != nil {
		return nil, f.registerErr
	}
	cp := req
	cp.Payload = append(json.RawMessage(nil), req.Payload...)
	f.registers = append(f.registers, cp)
	return &virtualtime.TimerRegisterResponse{
		ProtocolVersion: virtualtime.ProtocolVersion,
		WorldID:         "world-a",
		Epoch:           "E1",
		ParticipantID:   "p1",
		Incarnation:     "I1",
		Timer: virtualtime.Timer{
			TimerID:        req.TimerID,
			IdempotencyKey: req.IdempotencyKey,
			OwnerID:        req.OwnerID,
			DueTime:        req.DueTime,
			Kind:           req.Kind,
			Payload:        append(json.RawMessage(nil), req.Payload...),
			State:          "pending",
		},
		State:      "pending",
		LeaseToken: "lease-" + req.TimerID,
	}, nil
}

func (f *fakeMonitoringTimerClient) CancelTimer(_ context.Context, timerID string) (*virtualtime.TimerCancelResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cancelHook != nil {
		if err := f.cancelHook(timerID); err != nil {
			return nil, err
		}
	}
	if f.cancelErr != nil {
		return nil, f.cancelErr
	}
	f.cancels = append(f.cancels, timerID)
	return &virtualtime.TimerCancelResponse{
		ProtocolVersion: virtualtime.ProtocolVersion,
		WorldID:         "world-a",
		Epoch:           "E1",
		ParticipantID:   "p1",
		Incarnation:     "I1",
		TimerID:         timerID,
		State:           "canceled",
	}, nil
}

func (f *fakeMonitoringTimerClient) Boundary() *virtualtime.EffectBoundary {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.boundary
}

func (f *fakeMonitoringTimerClient) setBoundary(b *virtualtime.EffectBoundary) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.boundary = b
}

func (f *fakeMonitoringTimerClient) setRegisterErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.registerErr = err
}

func (f *fakeMonitoringTimerClient) setCancelErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancelErr = err
}

func (f *fakeMonitoringTimerClient) setRegisterHook(fn func(virtualtime.TimerRegisterRequest) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.registerHook = fn
}

func (f *fakeMonitoringTimerClient) registersCopy() []virtualtime.TimerRegisterRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]virtualtime.TimerRegisterRequest, len(f.registers))
	for i, r := range f.registers {
		cp := r
		cp.Payload = append(json.RawMessage(nil), r.Payload...)
		out[i] = cp
	}
	return out
}

func (f *fakeMonitoringTimerClient) cancelsCopy() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.cancels...)
}

func fixMonitoringClock(t *testing.T, at time.Time) {
	t.Helper()
	clock.SetGlobalClock(clock.FixedClock{T: at})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
}

func newVirtualEvalFixture(t *testing.T, at time.Time, tick time.Duration) (monitoringstore.Store, *recordingPublisher, *Evaluator, *fakeMonitoringTimerClient) {
	t.Helper()
	store := monitoringstore.NewMemoryStore()
	pub := &recordingPublisher{}
	ev := NewEvaluator(store, pub, WithProjects(func() []string { return []string{"test"} }), WithTick(tick))
	fake := &fakeMonitoringTimerClient{}
	ev.setVirtualTimerClient(fake)
	return store, pub, ev, fake
}

func wakeForTimer(req virtualtime.TimerRegisterRequest, wakeID string) virtualtime.WakeEvent {
	return virtualtime.WakeEvent{
		WakeID:     wakeID,
		SlotID:     "slot-" + wakeID,
		TimerID:    req.TimerID,
		LeaseToken: "lease-" + req.TimerID,
		DueTime:    req.DueTime,
		SlotTime:   req.DueTime,
	}
}

func TestVirtualAttachRegistersCadenceTimerAndReconcileIdempotent(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixMonitoringClock(t, at)
	ctx := context.Background()
	store, _, ev, fake := newVirtualEvalFixture(t, at, 15*time.Second)
	putPolicy(t, store, "test", monitoringpb.AlertPolicy_AND, nil,
		thresholdCondition("cpu high", cpuFilter(), monitoringpb.ComparisonType_COMPARISON_GT, 0.9))

	regs := fake.registersCopy()
	if len(regs) != 1 {
		t.Fatalf("attach registers = %d, want 1", len(regs))
	}
	req := regs[0]
	wantDue := at.Add(15 * time.Second)
	wantID := evaluationTimerIDFor(wantDue)
	if req.TimerID != wantID || !strings.HasPrefix(req.TimerID, monitoringTimerPrefix) {
		t.Fatalf("timer_id = %q, want %q", req.TimerID, wantID)
	}
	if req.OwnerID != "gcp-cloud-monitoring" {
		t.Fatalf("owner_id = %q, want gcp-cloud-monitoring", req.OwnerID)
	}
	if req.Kind != monitoringTimerKind {
		t.Fatalf("kind = %q, want %q", req.Kind, monitoringTimerKind)
	}
	if !req.DueTime.Time.Equal(wantDue) {
		t.Fatalf("due_time = %v, want %v", req.DueTime.Time, wantDue)
	}
	if req.IdempotencyKey == "" {
		t.Fatal("idempotency key is empty")
	}
	var payload evaluationTimerPayload
	if err := json.Unmarshal(req.Payload, &payload); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if payload.Trigger != evaluationTriggerCadence || !payload.DueTime.Equal(wantDue) || payload.IntervalMS != 15000 {
		t.Fatalf("payload = %+v", payload)
	}
	if got := fake.cancelsCopy(); len(got) != 0 {
		t.Fatalf("unexpected cancels at attach: %v", got)
	}

	if err := ev.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatalf("ReconcileVirtualTimers: %v", err)
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("idempotent reconcile registered extra timers: %d", got)
	}

	// Reattaching the same client is idempotent and does not churn the timer.
	if err := ev.setVirtualTimerClientContext(ctx, fake); err != nil {
		t.Fatalf("idempotent reattach: %v", err)
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("reattach registered extra timers: %d", got)
	}
}

func TestVirtualWakeUsesSlotTimeOpensIncidentAndSchedulesNext(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixMonitoringClock(t, t0)
	ctx := context.Background()
	store, pub, ev, fake := newVirtualEvalFixture(t, t0, 30*time.Second)
	putChannel(t, store, "test", "nc1", "pubsub", map[string]string{"topic": "projects/test/topics/alerts"})
	policyID := putPolicy(t, store, "test", monitoringpb.AlertPolicy_AND,
		[]string{"projects/test/notificationChannels/nc1"},
		thresholdCondition("cpu high", cpuFilter(), monitoringpb.ComparisonType_COMPARISON_GT, 0.9))
	first := fake.registersCopy()[0]
	t1 := t0.Add(30 * time.Second)
	// The series point is at the slot instant T1; the process clock remains at
	// T0, proving evaluation uses the wake slot time rather than wall/current time.
	putSeries(t, store, "test", "custom.googleapis.com/cpu", "global", nil, 0.95, t1)

	wake := wakeForTimer(first, "W1")
	res, err := ev.HandleVirtualWake(ctx, wake)
	if err != nil {
		t.Fatalf("HandleVirtualWake: %v", err)
	}
	if res.Result != virtualtime.AckOK {
		t.Fatalf("result = %q, want ok (%+v)", res.Result, res.Error)
	}
	if len(res.CascadedTimerIDs) != 1 {
		t.Fatalf("cascaded timer ids = %v, want one next cadence timer", res.CascadedTimerIDs)
	}
	regs := fake.registersCopy()
	if len(regs) != 2 {
		t.Fatalf("registers = %d, want 2 (attach + next)", len(regs))
	}
	t2 := t1.Add(30 * time.Second)
	if !regs[1].DueTime.Time.Equal(t2) {
		t.Fatalf("next timer due = %v, want %v", regs[1].DueTime.Time, t2)
	}
	if regs[1].TimerID != res.CascadedTimerIDs[0] || regs[1].TimerID == first.TimerID {
		t.Fatalf("next timer id = %q, cascaded=%v, first=%q", regs[1].TimerID, res.CascadedTimerIDs, first.TimerID)
	}

	inc, err := store.FindOpenIncident(ctx, "test", policyID)
	if err != nil {
		t.Fatalf("expected open incident: %v", err)
	}
	if !inc.StartedAt.Equal(t1) {
		t.Fatalf("incident StartedAt = %v, want slot time %v", inc.StartedAt, t1)
	}
	if pub.count() != 1 {
		t.Fatalf("published %d notifications, want 1", pub.count())
	}
	if len(inc.Notifications) != 1 || !inc.Notifications[0].DeliveredAt.Equal(t1) {
		t.Fatalf("incident notifications = %+v, want DeliveredAt=%v", inc.Notifications, t1)
	}

	// Duplicate delivery of the same wake (and the same due instant under a
	// replayed wake id) is an idempotent no-op: no second evaluation, timer,
	// incident, or notification.
	dup, err := ev.HandleVirtualWake(ctx, wake)
	if err != nil || dup.Result != virtualtime.AckOK {
		t.Fatalf("duplicate wake result=%+v err=%v, want ok", dup, err)
	}
	dup2Event := wake
	dup2Event.WakeID = "W1-replayed"
	dup2, err := ev.HandleVirtualWake(ctx, dup2Event)
	if err != nil || dup2.Result != virtualtime.AckOK {
		t.Fatalf("duplicate wake (new id) result=%+v err=%v, want ok", dup2, err)
	}
	if got := len(fake.registersCopy()); got != 2 {
		t.Fatalf("duplicate wake registered extra timers: %d", got)
	}
	if pub.count() != 1 {
		t.Fatalf("duplicate wake published again: %d", pub.count())
	}
	if incidents, _ := store.ListIncidents(ctx, "test"); len(incidents) != 1 {
		t.Fatalf("duplicate wake created extra incidents: %+v", incidents)
	}
}

func TestVirtualWakeResolveClosesIncidentAndOrderingCatchUp(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixMonitoringClock(t, t0)
	ctx := context.Background()
	store, pub, ev, fake := newVirtualEvalFixture(t, t0, 30*time.Second)
	putChannel(t, store, "test", "nc1", "pubsub", map[string]string{"topic": "projects/test/topics/alerts"})
	policyID := putPolicy(t, store, "test", monitoringpb.AlertPolicy_AND,
		[]string{"projects/test/notificationChannels/nc1"},
		thresholdCondition("cpu high", cpuFilter(), monitoringpb.ComparisonType_COMPARISON_GT, 0.9))
	first := fake.registersCopy()[0]
	wake1 := wakeForTimer(first, "W1")
	t1 := t0.Add(30 * time.Second)
	t2 := t1.Add(30 * time.Second)
	t3 := t2.Add(30 * time.Second)

	putSeries(t, store, "test", "custom.googleapis.com/cpu", "global", nil, 0.95, t1)
	res1, err := ev.HandleVirtualWake(ctx, wake1)
	if err != nil || res1.Result != virtualtime.AckOK {
		t.Fatalf("wake1 result=%+v err=%v, want ok", res1, err)
	}
	if _, err := store.FindOpenIncident(ctx, "test", policyID); err != nil {
		t.Fatalf("expected open incident after wake1: %v", err)
	}
	regs := fake.registersCopy()
	if len(regs) != 2 || !regs[1].DueTime.Time.Equal(t2) {
		t.Fatalf("after wake1 registers=%d next=%+v, want next at %v", len(regs), regs, t2)
	}
	wake2 := wakeForTimer(regs[1], "W2")

	// Data below threshold at T2 resolves the incident exactly at slot time T2.
	putSeries(t, store, "test", "custom.googleapis.com/cpu", "global", nil, 0.1, t2)
	res2, err := ev.HandleVirtualWake(ctx, wake2)
	if err != nil || res2.Result != virtualtime.AckOK {
		t.Fatalf("wake2 result=%+v err=%v, want ok", res2, err)
	}
	if _, err := store.FindOpenIncident(ctx, "test", policyID); !errors.Is(err, monitoringstore.ErrIncidentNotFound) {
		t.Fatalf("open incident after resolve err = %v, want ErrIncidentNotFound", err)
	}
	incidents, err := store.ListIncidents(ctx, "test")
	if err != nil || len(incidents) != 1 {
		t.Fatalf("incidents = %+v, %v", incidents, err)
	}
	closed := incidents[0]
	if closed.State != monitoringstore.IncidentClosed || !closed.EndedAt.Equal(t2) || !closed.StartedAt.Equal(t1) {
		t.Fatalf("closed incident = %+v, want StartedAt=%v EndedAt=%v", closed, t1, t2)
	}
	if pub.count() != 2 {
		t.Fatalf("published %d notifications, want 2 (open + close)", pub.count())
	}
	pub.mu.Lock()
	var states []string
	for _, payload := range pub.payloads {
		var packet struct {
			Incident struct {
				State string `json:"state"`
			} `json:"incident"`
		}
		if err := json.Unmarshal(payload, &packet); err != nil {
			pub.mu.Unlock()
			t.Fatalf("decode notification: %v", err)
		}
		states = append(states, packet.Incident.State)
	}
	pub.mu.Unlock()
	if len(states) != 2 || states[0] != "open" || states[1] != "closed" {
		t.Fatalf("notification states = %v, want [open closed]", states)
	}
	if len(closed.Notifications) != 2 {
		t.Fatalf("closed incident notifications = %+v, want 2", closed.Notifications)
	}
	if !closed.Notifications[1].DeliveredAt.Equal(t2) {
		t.Fatalf("close notification DeliveredAt = %v, want %v", closed.Notifications[1].DeliveredAt, t2)
	}

	// Replay the older T1 wake after T2: stale no-op, no new effects or timers.
	stale, err := ev.HandleVirtualWake(ctx, wake1)
	if err != nil || stale.Result != virtualtime.AckOK {
		t.Fatalf("stale wake result=%+v err=%v, want ok", stale, err)
	}
	if got := len(fake.registersCopy()); got != 3 {
		t.Fatalf("stale wake registered extra timers: %d", got)
	}
	if pub.count() != 2 {
		t.Fatalf("stale wake published extra notifications: %d", pub.count())
	}

	// Continue catch-up to T3: still below threshold, no extra notification,
	// next cadence timer at T4.
	regs = fake.registersCopy()
	if !regs[2].DueTime.Time.Equal(t3) {
		t.Fatalf("after wake2 next timer due = %v, want %v", regs[2].DueTime.Time, t3)
	}
	res3, err := ev.HandleVirtualWake(ctx, wakeForTimer(regs[2], "W3"))
	if err != nil || res3.Result != virtualtime.AckOK {
		t.Fatalf("wake3 result=%+v err=%v, want ok", res3, err)
	}
	regs = fake.registersCopy()
	if len(regs) != 4 || !regs[3].DueTime.Time.Equal(t3.Add(30*time.Second)) {
		t.Fatalf("after wake3 registers=%d next=%+v, want next at %v", len(regs), regs, t3.Add(30*time.Second))
	}
	if pub.count() != 2 {
		t.Fatalf("non-firing wake3 published %d notifications, want 2", pub.count())
	}
}

func TestVirtualRunDoesNotTickAndTickNowNoOp(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixMonitoringClock(t, at)
	ctx := context.Background()
	store, pub, ev, fake := newVirtualEvalFixture(t, at, 30*time.Second)
	putChannel(t, store, "test", "nc1", "pubsub", map[string]string{"topic": "projects/test/topics/alerts"})
	policyID := putPolicy(t, store, "test", monitoringpb.AlertPolicy_AND,
		[]string{"projects/test/notificationChannels/nc1"},
		thresholdCondition("cpu high", cpuFilter(), monitoringpb.ComparisonType_COMPARISON_GT, 0.9))
	putSeries(t, store, "test", "custom.googleapis.com/cpu", "global", nil, 0.95, at)

	done := make(chan struct{})
	go func() {
		ev.Run(ctx)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Run did not return immediately in virtual mode (wall ticker started)")
	}
	ev.TickNow(ctx)
	if pub.count() != 0 {
		t.Fatalf("virtual Run/TickNow evaluated %d notifications, want 0", pub.count())
	}
	if _, err := store.FindOpenIncident(ctx, "test", policyID); !errors.Is(err, monitoringstore.ErrIncidentNotFound) {
		t.Fatalf("virtual Run/TickNow opened incident: %v", err)
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("virtual Run/TickNow changed timer registrations: %d", got)
	}
}

func TestDefaultWallRunTickerStillEvaluates(t *testing.T) {
	store := monitoringstore.NewMemoryStore()
	pub := &recordingPublisher{}
	ev := NewEvaluator(store, pub, WithProjects(func() []string { return []string{"test"} }), WithTick(5*time.Millisecond))
	ctx := context.Background()
	putChannel(t, store, "test", "nc1", "pubsub", map[string]string{"topic": "projects/test/topics/alerts"})
	policyID := putPolicy(t, store, "test", monitoringpb.AlertPolicy_AND,
		[]string{"projects/test/notificationChannels/nc1"},
		thresholdCondition("cpu high", cpuFilter(), monitoringpb.ComparisonType_COMPARISON_GT, 0.9))
	putSeries(t, store, "test", "custom.googleapis.com/cpu", "global", nil, 0.95, clock.Now())

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	go func() {
		ev.Run(runCtx)
		close(done)
	}()
	deadline := time.After(2 * time.Second)
	for {
		if pub.count() >= 1 {
			break
		}
		select {
		case <-deadline:
			t.Fatal("default wall ticker did not evaluate alert policy")
		case <-time.After(5 * time.Millisecond):
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("default Run did not stop after context cancellation")
	}
	if _, err := store.FindOpenIncident(ctx, "test", policyID); err != nil {
		t.Fatalf("default wall Run did not open incident: %v", err)
	}
}

func TestVirtualWakeNextTimerRegistrationFailureIsIncompleteAndRetryIdempotent(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixMonitoringClock(t, t0)
	ctx := context.Background()
	store, pub, ev, fake := newVirtualEvalFixture(t, t0, 30*time.Second)
	putChannel(t, store, "test", "nc1", "pubsub", map[string]string{"topic": "projects/test/topics/alerts"})
	putPolicy(t, store, "test", monitoringpb.AlertPolicy_AND,
		[]string{"projects/test/notificationChannels/nc1"},
		thresholdCondition("cpu high", cpuFilter(), monitoringpb.ComparisonType_COMPARISON_GT, 0.9))
	first := fake.registersCopy()[0]
	t1 := t0.Add(30 * time.Second)
	putSeries(t, store, "test", "custom.googleapis.com/cpu", "global", nil, 0.95, t1)

	inject := virtualtime.NewError(virtualtime.CodeUnavailable, "authority unavailable")
	fake.setRegisterErr(inject)
	res, err := ev.HandleVirtualWake(ctx, wakeForTimer(first, "W1"))
	if err != nil {
		t.Fatalf("HandleVirtualWake: %v", err)
	}
	if res.Result != virtualtime.AckIncomplete || res.Error == nil {
		t.Fatalf("result = %+v, want incomplete with error", res)
	}
	if pub.count() != 1 {
		t.Fatalf("evaluation before failed next registration published %d notifications, want 1", pub.count())
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("failed next registration stored a timer: %d", got)
	}

	// Clearing the transient failure and replaying the same wake is idempotent
	// for incident/notification effects and schedules the next cadence timer.
	fake.setRegisterErr(nil)
	retry, err := ev.HandleVirtualWake(ctx, wakeForTimer(first, "W1-retry"))
	if err != nil || retry.Result != virtualtime.AckOK {
		t.Fatalf("retry wake result=%+v err=%v, want ok", retry, err)
	}
	if pub.count() != 1 {
		t.Fatalf("retry wake duplicated notification: %d", pub.count())
	}
	regs := fake.registersCopy()
	if len(regs) != 2 || !regs[1].DueTime.Time.Equal(t1.Add(30*time.Second)) {
		t.Fatalf("retry registers=%d next=%+v, want next at %v", len(regs), regs, t1.Add(30*time.Second))
	}
	if len(retry.CascadedTimerIDs) != 1 || retry.CascadedTimerIDs[0] != regs[1].TimerID {
		t.Fatalf("retry cascaded timer ids = %v, want [%s]", retry.CascadedTimerIDs, regs[1].TimerID)
	}
}

func TestVirtualAttachReconcileFencedIdleSafe(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixMonitoringClock(t, at)
	ctx := context.Background()
	store := monitoringstore.NewMemoryStore()
	putPolicy(t, store, "test", monitoringpb.AlertPolicy_AND, nil,
		thresholdCondition("cpu high", cpuFilter(), monitoringpb.ComparisonType_COMPARISON_GT, 0.9))
	pub := &recordingPublisher{}
	ev := NewEvaluator(store, pub, WithProjects(func() []string { return []string{"test"} }))
	fake1 := &fakeMonitoringTimerClient{}
	ev.setVirtualTimerClient(fake1)

	boundary := virtualtime.NewEffectBoundary()
	ev.SetEffectBoundary(boundary)
	tracker := virtualtime.NewVirtualTaskTracker("S-fence", at)
	boundary.BindSlot(tracker)

	fake2 := &fakeMonitoringTimerClient{}
	err := ev.setVirtualTimerClientContext(ctx, fake2)
	if !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced attach error = %v, want VirtualTimeAdvanceInProgress", err)
	}
	if tracker.Poisoned() || tracker.UntrackedMutations() != 0 {
		t.Fatalf("fenced attach tracker = %+v, want unpoisoned with no untracked mutations", tracker.Snapshot())
	}
	if ev.virtualClient() != fake1 {
		t.Fatal("fenced attach replaced the previous virtual client")
	}
	if len(fake2.registersCopy()) != 0 {
		t.Fatalf("fenced attach registered timers: %d", len(fake2.registersCopy()))
	}

	err = ev.ReconcileVirtualTimers(ctx)
	if !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced reconcile error = %v, want VirtualTimeAdvanceInProgress", err)
	}
	if tracker.Poisoned() || tracker.UntrackedMutations() != 0 {
		t.Fatalf("fenced reconcile tracker = %+v, want unpoisoned", tracker.Snapshot())
	}
	if got := len(fake1.registersCopy()); got != 1 {
		t.Fatalf("fenced reconcile changed registers: %d", got)
	}

	// Contextless/legacy attach APIs must also reject without clearing the
	// attached client or poisoning the slot.
	ev.SetVirtualTimer(nil)
	if err := ev.SetVirtualTimerContext(ctx, nil); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced SetVirtualTimerContext(nil) error = %v, want VirtualTimeAdvanceInProgress", err)
	}
	if tracker.Poisoned() || tracker.UntrackedMutations() != 0 {
		t.Fatalf("fenced contextless attach poisoned tracker: %+v", tracker.Snapshot())
	}
	if ev.virtualClient() != fake1 {
		t.Fatal("fenced contextless attach cleared the existing virtual client")
	}
	boundary.ClearSlot(tracker)
	tracker.Close()

	// A first attach whose new client boundary is already fenced is rejected
	// without poisoning, leaving the evaluator unconfigured.
	freshEv := NewEvaluator(store, pub, WithProjects(func() []string { return []string{"test"} }))
	fake3 := &fakeMonitoringTimerClient{}
	fencedBoundary := virtualtime.NewEffectBoundary()
	firstTracker := virtualtime.NewVirtualTaskTracker("S-first-attach", at)
	fencedBoundary.BindSlot(firstTracker)
	fake3.setBoundary(fencedBoundary)
	err = freshEv.setVirtualTimerClientContext(ctx, fake3)
	if !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced first attach error = %v, want VirtualTimeAdvanceInProgress", err)
	}
	if firstTracker.Poisoned() || firstTracker.UntrackedMutations() != 0 {
		t.Fatalf("fenced first attach poisoned tracker: %+v", firstTracker.Snapshot())
	}
	if freshEv.virtualClient() != nil || len(fake3.registersCopy()) != 0 {
		t.Fatalf("fenced first attach left state: client=%v registers=%d", freshEv.virtualClient(), len(fake3.registersCopy()))
	}
	fencedBoundary.ClearSlot(firstTracker)
	firstTracker.Close()

	// Once idle, attach succeeds and registers the cadence timer; reconcile is
	// idempotent.
	if err := freshEv.setVirtualTimerClientContext(ctx, fake3); err != nil {
		t.Fatalf("idle attach after fence: %v", err)
	}
	if freshEv.virtualClient() != fake3 || len(fake3.registersCopy()) != 1 {
		t.Fatalf("idle attach state: client=%v registers=%d", freshEv.virtualClient(), len(fake3.registersCopy()))
	}
	if err := freshEv.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatalf("idle reconcile after attach: %v", err)
	}
	if got := len(fake3.registersCopy()); got != 1 {
		t.Fatalf("idle reconcile registered extra timers: %d", got)
	}
}

func TestVirtualAttachHoldsIdleReservationAcrossRegister(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixMonitoringClock(t, at)
	ctx := context.Background()
	store := monitoringstore.NewMemoryStore()
	pub := &recordingPublisher{}
	ev := NewEvaluator(store, pub, WithProjects(func() []string { return []string{"test"} }))
	boundary := virtualtime.NewEffectBoundary()
	ev.SetEffectBoundary(boundary)

	fake := &fakeMonitoringTimerClient{}
	entered := make(chan struct{})
	release := make(chan struct{})
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
		close(entered)
		<-release
		return nil
	})
	var bindCompletedDuringIdle atomic.Bool
	attachDone := make(chan error, 1)
	go func() {
		attachDone <- ev.setVirtualTimerClientContext(ctx, fake)
	}()
	<-entered

	bindDone := make(chan struct{})
	tracker := virtualtime.NewVirtualTaskTracker("S-idle-wait", at)
	go func() {
		boundary.BindSlot(tracker)
		bindCompletedDuringIdle.Store(true)
		close(bindDone)
	}()
	select {
	case <-bindDone:
		t.Fatal("BindSlot completed while idle attach registration was still in flight")
	case <-time.After(25 * time.Millisecond):
	}
	close(release)
	if err := <-attachDone; err != nil {
		t.Fatalf("attach: %v", err)
	}
	select {
	case <-bindDone:
	case <-time.After(time.Second):
		t.Fatal("BindSlot did not complete after idle attach returned")
	}
	if bindCompletedDuringIdle.Load() != true {
		t.Fatal("BindSlot did not complete after release")
	}
	boundary.ClearSlot(tracker)
	tracker.Close()
}

func TestEvaluatorGuardRejectsUntrackedMutationsAndPoisons(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixMonitoringClock(t, t0)
	ctx := context.Background()
	store, pub, ev, fake := newVirtualEvalFixture(t, t0, 30*time.Second)
	putChannel(t, store, "test", "nc1", "pubsub", map[string]string{"topic": "projects/test/topics/alerts"})
	policyID := putPolicy(t, store, "test", monitoringpb.AlertPolicy_AND,
		[]string{"projects/test/notificationChannels/nc1"},
		thresholdCondition("cpu high", cpuFilter(), monitoringpb.ComparisonType_COMPARISON_GT, 0.9))
	putSeries(t, store, "test", "custom.googleapis.com/cpu", "global", nil, 0.95, t0)

	first := fake.registersCopy()[0]
	boundary := virtualtime.NewEffectBoundary()
	ev.SetEffectBoundary(boundary)

	// Untracked timer-state mutation during a bound slot fence: rejected,
	// poisons the tracker automatically, and leaves timer tracking untouched.
	tracker := virtualtime.NewVirtualTaskTracker("S-timer", t0)
	boundary.BindSlot(tracker)
	state := virtualTimerState{timerID: "gcp-monitoring/evaluation/1", due: t0, trigger: evaluationTriggerCadence}
	if err := ev.recordTimerLocal(ctx, state, "", false); !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked timer state mutation error = %v, want VirtualTimeIncomplete", err)
	}
	if !tracker.Poisoned() || tracker.Quiescent() || tracker.UntrackedMutations() != 1 {
		t.Fatalf("timer mutation tracker = %+v, want poisoned/non-quiescent with 1 untracked", tracker.Snapshot())
	}
	ev.timerMu.Lock()
	activeID := ev.activeTimerID
	_, hasFirst := ev.timers[first.TimerID]
	ev.timerMu.Unlock()
	if activeID != first.TimerID || !hasFirst {
		t.Fatalf("rejected timer mutation changed state: active=%q hasFirst=%v", activeID, hasFirst)
	}
	boundary.ClearSlot(tracker)
	tracker.Close()

	// Untracked evaluation under a slot fence is rejected before any incident
	// or notification mutation and poisons the slot.
	tracker2 := virtualtime.NewVirtualTaskTracker("S-eval", t0)
	boundary.BindSlot(tracker2)
	ev.EvaluateAll(ctx)
	if !tracker2.Poisoned() || tracker2.UntrackedMutations() != 1 {
		t.Fatalf("untracked evaluation tracker = %+v, want poisoned with 1 untracked", tracker2.Snapshot())
	}
	if pub.count() != 0 {
		t.Fatalf("untracked evaluation published %d notifications, want 0", pub.count())
	}
	if _, err := store.FindOpenIncident(ctx, "test", policyID); !errors.Is(err, monitoringstore.ErrIncidentNotFound) {
		t.Fatalf("untracked evaluation opened incident: %v", err)
	}
	boundary.ClearSlot(tracker2)
	tracker2.Close()

	// The same evaluation with a tracked slot context succeeds and settles
	// quiescently without poisoning.
	tracker3 := virtualtime.NewVirtualTaskTracker("S-ok", t0)
	boundary.BindSlot(tracker3)
	err := tracker3.TrackKind(ctx, virtualtime.TaskWake, "wake:tracked", func(tctx context.Context) error {
		ev.EvaluateAll(tctx)
		return nil
	})
	if err != nil {
		t.Fatalf("tracked evaluation: %v", err)
	}
	if tracker3.Poisoned() || !tracker3.Quiescent() || tracker3.UntrackedMutations() != 0 {
		t.Fatalf("tracked evaluation tracker = %+v, want clean quiescent", tracker3.Snapshot())
	}
	if pub.count() != 1 {
		t.Fatalf("tracked evaluation published %d notifications, want 1", pub.count())
	}
	if _, err := store.FindOpenIncident(ctx, "test", policyID); err != nil {
		t.Fatalf("tracked evaluation did not open incident: %v", err)
	}
	boundary.ClearSlot(tracker3)
	tracker3.Close()
}

func TestVirtualWakeUntrackedPoisonsAndTrackedSettles(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixMonitoringClock(t, t0)
	ctx := context.Background()
	store, pub, ev, fake := newVirtualEvalFixture(t, t0, 30*time.Second)
	putChannel(t, store, "test", "nc1", "pubsub", map[string]string{"topic": "projects/test/topics/alerts"})
	policyID := putPolicy(t, store, "test", monitoringpb.AlertPolicy_AND,
		[]string{"projects/test/notificationChannels/nc1"},
		thresholdCondition("cpu high", cpuFilter(), monitoringpb.ComparisonType_COMPARISON_GT, 0.9))
	first := fake.registersCopy()[0]
	t1 := t0.Add(30 * time.Second)
	putSeries(t, store, "test", "custom.googleapis.com/cpu", "global", nil, 0.95, t1)

	boundary := virtualtime.NewEffectBoundary()
	ev.SetEffectBoundary(boundary)
	tracker := virtualtime.NewVirtualTaskTracker("S-poison-wake", t1)
	boundary.BindSlot(tracker)
	res, err := ev.HandleVirtualWake(ctx, wakeForTimer(first, "W-poison"))
	if err != nil {
		t.Fatalf("HandleVirtualWake untracked: %v", err)
	}
	if res.Result != virtualtime.AckIncomplete || !tracker.Poisoned() {
		t.Fatalf("untracked wake result=%+v poisoned=%v, want incomplete + poison", res, tracker.Poisoned())
	}
	if pub.count() != 0 {
		t.Fatalf("untracked wake published %d notifications, want 0", pub.count())
	}
	if _, err := store.FindOpenIncident(ctx, "test", policyID); !errors.Is(err, monitoringstore.ErrIncidentNotFound) {
		t.Fatalf("untracked wake opened incident: %v", err)
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("untracked wake registered next timer: %d", got)
	}
	boundary.ClearSlot(tracker)
	tracker.Close()

	tracker2 := virtualtime.NewVirtualTaskTracker("S-ok-wake", t1)
	boundary2 := virtualtime.NewEffectBoundary()
	boundary2.BindSlot(tracker2)
	ev.SetEffectBoundary(boundary2)
	var trackedRes virtualtime.WakeResult
	err = tracker2.TrackKind(ctx, virtualtime.TaskWake, "wake:tracked", func(tctx context.Context) error {
		var herr error
		trackedRes, herr = ev.HandleVirtualWake(tctx, wakeForTimer(first, "W-ok"))
		return herr
	})
	if err != nil {
		t.Fatalf("tracked wake: %v", err)
	}
	if trackedRes.Result != virtualtime.AckOK {
		t.Fatalf("tracked wake result = %+v, want ok", trackedRes)
	}
	if tracker2.Poisoned() || !tracker2.Quiescent() || tracker2.UntrackedMutations() != 0 {
		t.Fatalf("tracked wake tracker = %+v, want clean quiescent", tracker2.Snapshot())
	}
	if pub.count() != 1 {
		t.Fatalf("tracked wake published %d notifications, want 1", pub.count())
	}
	if got := len(fake.registersCopy()); got != 2 {
		t.Fatalf("tracked wake registers = %d, want 2", got)
	}
	boundary2.ClearSlot(tracker2)
	tracker2.Close()
}

func TestVirtualAttachFailureRollsBackAndDisableCancelsTransactionally(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixMonitoringClock(t, at)
	ctx := context.Background()
	store := monitoringstore.NewMemoryStore()
	pub := &recordingPublisher{}
	ev := NewEvaluator(store, pub, WithProjects(func() []string { return []string{"test"} }), WithTick(30*time.Second))

	// Initial attach registration failure leaves the evaluator unconfigured,
	// including rolling back a derived effect boundary.
	boundary := virtualtime.NewEffectBoundary()
	failing := &fakeMonitoringTimerClient{}
	failing.setBoundary(boundary)
	inject := virtualtime.NewError(virtualtime.CodeUnavailable, "authority unavailable")
	failing.setRegisterErr(inject)
	if err := ev.setVirtualTimerClientContext(ctx, failing); !errors.Is(err, inject) {
		t.Fatalf("failing attach error = %v, want injected failure", err)
	}
	if ev.virtualClient() != nil || ev.currentGuard() != nil {
		t.Fatalf("failed attach left state: client=%v guard=%v", ev.virtualClient(), ev.currentGuard())
	}
	if len(failing.registersCopy()) != 0 || len(ev.snapshotTimerState().timers) != 0 {
		t.Fatalf("failed attach left timers: regs=%d local=%d", len(failing.registersCopy()), len(ev.snapshotTimerState().timers))
	}

	// Retry succeeds and registers exactly one cadence timer.
	failing.setRegisterErr(nil)
	if err := ev.setVirtualTimerClientContext(ctx, failing); err != nil {
		t.Fatalf("retry attach: %v", err)
	}
	regs := failing.registersCopy()
	if len(regs) != 1 {
		t.Fatalf("retry attach registers = %d, want 1", len(regs))
	}
	firstID := regs[0].TimerID

	// Disable with a cancellation failure keeps the virtual client and tracked
	// timer intact.
	cancelErr := virtualtime.NewError(virtualtime.CodeUnavailable, "cancel unavailable")
	failing.setCancelErr(cancelErr)
	if err := ev.SetVirtualTimerContext(ctx, nil); !errors.Is(err, cancelErr) {
		t.Fatalf("disable cancel-failure error = %v, want injected cancel failure", err)
	}
	if ev.virtualClient() != failing {
		t.Fatal("failed disable cleared the virtual client")
	}
	snap := ev.snapshotTimerState()
	if snap.activeTimerID != firstID || len(snap.timers) != 1 {
		t.Fatalf("failed disable changed timer state: %+v", snap)
	}

	// Clearing the cancellation fault allows disable to cancel the authority
	// timer and restore default wall behavior.
	failing.setCancelErr(nil)
	if err := ev.SetVirtualTimerContext(ctx, nil); err != nil {
		t.Fatalf("disable after clearing cancel fault: %v", err)
	}
	if ev.virtualClient() != nil || len(ev.snapshotTimerState().timers) != 0 {
		t.Fatalf("disable left state: client=%v timers=%d", ev.virtualClient(), len(ev.snapshotTimerState().timers))
	}
	cancels := failing.cancelsCopy()
	if len(cancels) != 1 || cancels[0] != firstID {
		t.Fatalf("disable cancels = %v, want [%s]", cancels, firstID)
	}

	putChannel(t, store, "test", "nc1", "pubsub", map[string]string{"topic": "projects/test/topics/alerts"})
	policyID := putPolicy(t, store, "test", monitoringpb.AlertPolicy_AND,
		[]string{"projects/test/notificationChannels/nc1"},
		thresholdCondition("cpu high", cpuFilter(), monitoringpb.ComparisonType_COMPARISON_GT, 0.9))
	putSeries(t, store, "test", "custom.googleapis.com/cpu", "global", nil, 0.95, at)
	ev.TickNow(ctx)
	if _, err := store.FindOpenIncident(ctx, "test", policyID); err != nil {
		t.Fatalf("default TickNow after disable did not open incident: %v", err)
	}
}

func TestEvaluatorDefaultNilClientAndGuardUnchanged(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixMonitoringClock(t, at)
	ctx := context.Background()
	store, pub, ev := newEvalFixture(t)
	if ev.isVirtualMode() || ev.virtualClient() != nil || ev.currentGuard() != nil {
		t.Fatalf("default evaluator unexpectedly virtual: mode=%v client=%v guard=%v",
			ev.isVirtualMode(), ev.virtualClient(), ev.currentGuard())
	}
	if err := ev.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatalf("default ReconcileVirtualTimers: %v", err)
	}
	putChannel(t, store, "test", "nc1", "pubsub", map[string]string{"topic": "projects/test/topics/alerts"})
	policyID := putPolicy(t, store, "test", monitoringpb.AlertPolicy_AND,
		[]string{"projects/test/notificationChannels/nc1"},
		thresholdCondition("cpu high", cpuFilter(), monitoringpb.ComparisonType_COMPARISON_GT, 0.9))
	putSeries(t, store, "test", "custom.googleapis.com/cpu", "global", nil, 0.95, at)
	ev.TickNow(ctx)
	if _, err := store.FindOpenIncident(ctx, "test", policyID); err != nil {
		t.Fatalf("default TickNow did not open incident: %v", err)
	}
	if pub.count() != 1 {
		t.Fatalf("default TickNow published %d notifications, want 1", pub.count())
	}
}

func TestVirtualWakeUnknownTimerIDIncomplete(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixMonitoringClock(t, at)
	ctx := context.Background()
	_, _, ev, _ := newVirtualEvalFixture(t, at, 30*time.Second)
	for _, id := range []string{"other-owner/timer", "gcp-monitoring/evaluation/not-an-int", "gcp-monitoring/evaluation/1/extra"} {
		res, err := ev.HandleVirtualWake(ctx, virtualtime.WakeEvent{
			WakeID:  "W-unknown",
			SlotID:  "S1",
			TimerID: id,
			DueTime: virtualtime.NewTimestamp(at),
		})
		if err != nil {
			t.Fatalf("HandleVirtualWake(%q): %v", id, err)
		}
		if res.Result != virtualtime.AckIncomplete || res.Error == nil {
			t.Fatalf("HandleVirtualWake(%q) result=%+v, want incomplete with error", id, res)
		}
	}

	// A valid deterministic id for an untracked/restarted timer still evaluates
	// using the wake due instant and schedules the next cadence timer.
	due := at.Add(30 * time.Second)
	res, err := ev.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		WakeID:  "W-restart",
		SlotID:  "S1",
		TimerID: evaluationTimerIDFor(due),
		DueTime: virtualtime.NewTimestamp(due),
	})
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("restart wake result=%+v err=%v, want ok", res, err)
	}
	if len(res.CascadedTimerIDs) != 1 {
		t.Fatalf("restart wake cascaded ids = %v, want next cadence", res.CascadedTimerIDs)
	}
}

func TestVirtualSwapCancelsObsoleteTimerTransactionally(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixMonitoringClock(t, t0)
	ctx := context.Background()
	store := monitoringstore.NewMemoryStore()
	pub := &recordingPublisher{}
	ev := NewEvaluator(store, pub, WithProjects(func() []string { return []string{"test"} }), WithTick(30*time.Second))
	fake1 := &fakeMonitoringTimerClient{}
	ev.setVirtualTimerClient(fake1)
	first := fake1.registersCopy()[0]

	// Advance the visible clock so the switched client computes a new
	// deterministic timer id, making the old timer obsolete.
	later := t0.Add(5 * time.Second)
	clock.SetGlobalClock(clock.FixedClock{T: later})
	fake2 := &fakeMonitoringTimerClient{}
	cancelErr := virtualtime.NewError(virtualtime.CodeUnavailable, "cancel unavailable")
	fake1.setCancelErr(cancelErr)
	if err := ev.setVirtualTimerClientContext(ctx, fake2); !errors.Is(err, cancelErr) {
		t.Fatalf("swap with cancel failure error = %v, want injected failure", err)
	}
	if ev.virtualClient() != fake1 {
		t.Fatal("failed swap did not restore previous client")
	}
	snap := ev.snapshotTimerState()
	if snap.activeTimerID != first.TimerID || len(snap.timers) != 1 {
		t.Fatalf("failed swap changed timer state: %+v", snap)
	}
	fake2Regs := fake2.registersCopy()
	if len(fake2Regs) != 1 {
		t.Fatalf("failed swap fake2 registers = %d, want 1", len(fake2Regs))
	}
	if got := fake2.cancelsCopy(); len(got) != 1 || got[0] != fake2Regs[0].TimerID {
		t.Fatalf("failed swap did not compensate new timer: cancels=%v regs=%v", got, fake2Regs)
	}

	// With cancellation healthy, the swap registers the new cadence timer and
	// cancels the obsolete timer on the old client.
	fake1.setCancelErr(nil)
	if err := ev.setVirtualTimerClientContext(ctx, fake2); err != nil {
		t.Fatalf("swap after clearing cancel fault: %v", err)
	}
	if ev.virtualClient() != fake2 {
		t.Fatal("successful swap did not install new client")
	}
	if got := fake1.cancelsCopy(); len(got) != 1 || got[0] != first.TimerID {
		t.Fatalf("swap obsolete cancels = %v, want [%s]", got, first.TimerID)
	}
	nextDue := later.Add(30 * time.Second)
	if snap := ev.snapshotTimerState(); snap.activeTimerID != evaluationTimerIDFor(nextDue) {
		t.Fatalf("swap active timer = %q, want %q", snap.activeTimerID, evaluationTimerIDFor(nextDue))
	}
}

func TestResetVirtualStateCancelsClearsAndAllowsFreshTimer(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fixMonitoringClock(t, at)
	ctx := context.Background()
	_, _, ev, fake := newVirtualEvalFixture(t, at, 15*time.Second)
	first := fake.registersCopy()
	if len(first) != 1 {
		t.Fatalf("initial registers = %d, want 1", len(first))
	}
	fake.setCancelErr(errors.New("injected cancel failure"))
	if err := ev.ResetVirtualState(ctx); err == nil {
		t.Fatal("ResetVirtualState with cancel failure returned nil")
	}
	if snap := ev.snapshotTimerState(); len(snap.timers) != 1 {
		t.Fatalf("failed reset cleared timers: %+v", snap)
	}
	fake.setCancelErr(nil)
	if err := ev.ResetVirtualState(ctx); err != nil {
		t.Fatalf("ResetVirtualState: %v", err)
	}
	if got := len(fake.cancelsCopy()); got != 1 {
		t.Fatalf("cancels = %d, want 1", got)
	}
	snap := ev.snapshotTimerState()
	if len(snap.timers) != 0 || snap.activeTimerID != "" {
		t.Fatalf("reset left state: %+v", snap)
	}
	if err := ev.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatalf("ReconcileVirtualTimers after reset: %v", err)
	}
	regs := fake.registersCopy()
	if len(regs) != 2 || regs[1].IdempotencyKey == first[0].IdempotencyKey {
		t.Fatalf("recreated timer = %+v, want fresh idempotency key", regs)
	}
}
