package cloudwatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
	"jaiscloud/tests/virtualtime/authority"
)

var cloudwatchVirtualTestBase = time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)

type fakeAlarmVirtualClient struct {
	mu           sync.Mutex
	registers    []virtualtime.TimerRegisterRequest
	cancels      []string
	registerErr  error
	cancelErr    error
	registerHook func(virtualtime.TimerRegisterRequest) error
	cancelHook   func(string) error
	boundary     *virtualtime.EffectBoundary
	pending      map[string]virtualtime.Timer
	limits       virtualtime.Limits
}

func newFakeAlarmVirtualClient(boundary *virtualtime.EffectBoundary) *fakeAlarmVirtualClient {
	return &fakeAlarmVirtualClient{
		boundary: boundary,
		pending:  make(map[string]virtualtime.Timer),
	}
}

func (f *fakeAlarmVirtualClient) RegisterTimer(_ context.Context, req virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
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
	tm := virtualtime.Timer{
		TimerID:        req.TimerID,
		IdempotencyKey: req.IdempotencyKey,
		OwnerID:        req.OwnerID,
		DueTime:        req.DueTime,
		Kind:           req.Kind,
		Payload:        append(json.RawMessage(nil), req.Payload...),
		State:          "pending",
		LeaseToken:     "lease-" + req.TimerID,
	}
	if f.pending != nil {
		f.pending[tm.TimerID] = tm
	}
	return &virtualtime.TimerRegisterResponse{
		ProtocolVersion: virtualtime.ProtocolVersion,
		WorldID:         "world-a",
		Epoch:           "E1",
		ParticipantID:   "p1",
		Incarnation:     "I1",
		Timer:           tm,
		State:           "pending",
		LeaseToken:      tm.LeaseToken,
	}, nil
}

func (f *fakeAlarmVirtualClient) CancelTimer(_ context.Context, timerID string) (*virtualtime.TimerCancelResponse, error) {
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
	if f.pending != nil {
		delete(f.pending, timerID)
	}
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

func (f *fakeAlarmVirtualClient) Boundary() *virtualtime.EffectBoundary {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.boundary
}

func (f *fakeAlarmVirtualClient) EffectiveLimits() virtualtime.Limits {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.limits
}

func (f *fakeAlarmVirtualClient) setLimits(l virtualtime.Limits) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.limits = l
}

func (f *fakeAlarmVirtualClient) PendingTimers() []virtualtime.Timer {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]virtualtime.Timer, 0, len(f.pending))
	for _, t := range f.pending {
		out = append(out, t)
	}
	return out
}

func (f *fakeAlarmVirtualClient) seedPending(tm virtualtime.Timer) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.pending == nil {
		f.pending = make(map[string]virtualtime.Timer)
	}
	f.pending[tm.TimerID] = tm
}

func (f *fakeAlarmVirtualClient) setRegisterErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.registerErr = err
}

func (f *fakeAlarmVirtualClient) setCancelErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancelErr = err
}

func (f *fakeAlarmVirtualClient) setRegisterHook(fn func(virtualtime.TimerRegisterRequest) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.registerHook = fn
}

func (f *fakeAlarmVirtualClient) registersCopy() []virtualtime.TimerRegisterRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]virtualtime.TimerRegisterRequest, len(f.registers))
	copy(out, f.registers)
	return out
}

func (f *fakeAlarmVirtualClient) cancelsCopy() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.cancels...)
}

func fixedCloudWatchClock(t *testing.T, at time.Time) {
	t.Helper()
	clock.SetGlobalClock(clock.FixedClock{T: at})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
}

func newAlarmEvaluatorFixture(t *testing.T) (*Provider, *alarmEvaluator) {
	t.Helper()
	p := New(store.NewMemoryResourceStore(), nil)
	return p, p.Evaluator()
}

func putTestAlarm(t *testing.T, p *Provider, name string, actions ...string) {
	t.Helper()
	params := map[string]any{
		"AlarmName":          name,
		"Namespace":          "Test/NS",
		"MetricName":         "Errors",
		"Statistic":          "Average",
		"Threshold":          10.0,
		"ComparisonOperator": "GreaterThanThreshold",
		"Period":             60.0,
		"EvaluationPeriods":  1.0,
		"ActionsEnabled":     len(actions) > 0,
	}
	for i, arn := range actions {
		params[fmt.Sprintf("AlarmActions.member.%d", i+1)] = arn
	}
	if _, err := p.PutMetricAlarm(context.Background(), cwTestNR("PutMetricAlarm", params)); err != nil {
		t.Fatalf("PutMetricAlarm: %v", err)
	}
}

func putTestMetric(t *testing.T, p *Provider, value float64, at time.Time) {
	t.Helper()
	_, err := p.PutMetricData(context.Background(), cwTestNR("PutMetricData", map[string]any{
		"Namespace":                      "Test/NS",
		"MetricData.member.1.MetricName": "Errors",
		"MetricData.member.1.Value":      value,
		"MetricData.member.1.Timestamp":  at.UTC().Format(time.RFC3339),
	}))
	if err != nil {
		t.Fatalf("PutMetricData: %v", err)
	}
}

func alarmState(t *testing.T, p *Provider, name string) map[string]any {
	t.Helper()
	e, err := p.resources.Get(context.Background(), "123456789012", "us-east-1", "cloudwatch_alarm", name)
	if err != nil {
		t.Fatalf("get alarm %s: %v", name, err)
	}
	var alarm map[string]any
	if err := json.Unmarshal(e.Data, &alarm); err != nil {
		t.Fatalf("decode alarm: %v", err)
	}
	return alarm
}

type trackingAlarmPublisher struct {
	mu     sync.Mutex
	calls  int
	tokens bool
	body   string
	before func(ctx context.Context) error
}

func (p *trackingAlarmPublisher) InternalPublishRaw(ctx context.Context, _ string, message string) error {
	if p.before != nil {
		if err := p.before(ctx); err != nil {
			return err
		}
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); ok {
		p.mu.Lock()
		p.tokens = true
		p.mu.Unlock()
	}
	p.mu.Lock()
	p.calls++
	p.body = message
	p.mu.Unlock()
	return nil
}

func (p *trackingAlarmPublisher) InternalPublishRawSync(ctx context.Context, arn string, message string) error {
	return p.InternalPublishRaw(ctx, arn, message)
}

func (p *trackingAlarmPublisher) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

func (p *trackingAlarmPublisher) sawToken() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.tokens
}

func (p *trackingAlarmPublisher) payload() map[string]any {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out map[string]any
	_ = json.Unmarshal([]byte(p.body), &out)
	return out
}

type boundAlarmTracker struct {
	tracker  *virtualtime.VirtualTaskTracker
	boundary *virtualtime.EffectBoundary
}

func newBoundAlarmTracker(t *testing.T, slot string, at time.Time) *boundAlarmTracker {
	t.Helper()
	tr := virtualtime.NewVirtualTaskTracker(slot, at)
	b := virtualtime.NewEffectBoundary()
	b.BindSlot(tr)
	t.Cleanup(func() {
		b.ClearSlot(tr)
		tr.Close()
	})
	return &boundAlarmTracker{tracker: tr, boundary: b}
}

func (bt *boundAlarmTracker) wake(t *testing.T, ev *alarmEvaluator, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	t.Helper()
	var res virtualtime.WakeResult
	var err error
	trackErr := bt.tracker.TrackKind(context.Background(), virtualtime.TaskWake, "test-wake", func(ctx context.Context) error {
		res, err = ev.HandleVirtualWake(ctx, wake)
		return err
	})
	if trackErr != nil {
		return res, trackErr
	}
	return res, err
}

func firstRegisteredTimer(t *testing.T, fake *fakeAlarmVirtualClient) virtualtime.TimerRegisterRequest {
	t.Helper()
	regs := fake.registersCopy()
	if len(regs) == 0 {
		t.Fatal("no timer registered")
	}
	return regs[0]
}

func TestVirtualEvaluatorAttachRegistersCadenceTimer(t *testing.T) {
	base := cloudwatchVirtualTestBase
	fixedCloudWatchClock(t, base)
	_, ev := newAlarmEvaluatorFixture(t)
	fake := newFakeAlarmVirtualClient(nil)

	if err := ev.setVirtualTimerClient(context.Background(), fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	req := firstRegisteredTimer(t, fake)
	if req.OwnerID != "aws-cloudwatch" {
		t.Fatalf("owner_id = %q, want aws-cloudwatch", req.OwnerID)
	}
	if req.Kind != virtualTimerKind {
		t.Fatalf("kind = %q, want %q", req.Kind, virtualTimerKind)
	}
	wantDue := base.Add(30 * time.Second)
	if !req.DueTime.Time.Equal(wantDue) {
		t.Fatalf("due = %v, want %v", req.DueTime.Time, wantDue)
	}
	if req.TimerID != virtualTimerIDFor(wantDue) {
		t.Fatalf("timer_id = %q, want %q", req.TimerID, virtualTimerIDFor(wantDue))
	}
	if req.IdempotencyKey == "" {
		t.Fatal("idempotency key is empty")
	}
	var payload virtualTimerPayload
	if err := json.Unmarshal(req.Payload, &payload); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if !payload.DueTime.Equal(wantDue) || payload.CadenceSeconds != 30 {
		t.Fatalf("payload = %+v, want due %v cadence 30s", payload, wantDue)
	}
	if !payload.WindowEnd.Equal(wantDue) || !payload.WindowStart.Equal(wantDue.Add(-30*time.Second)) {
		t.Fatalf("payload window = %v..%v, want cadence window", payload.WindowStart, payload.WindowEnd)
	}
	// Reconcile is idempotent while the timer is tracked.
	if err := ev.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("idempotent reconcile registered %d timers, want 1", got)
	}
}

func TestVirtualEvaluationUsesSlotTimeAndActionsAreTracked(t *testing.T) {
	base := cloudwatchVirtualTestBase
	fixedCloudWatchClock(t, base)
	p, ev := newAlarmEvaluatorFixture(t)
	pub := &trackingAlarmPublisher{}
	p.SetSNSPublisher(pub)
	putTestAlarm(t, p, "high-errors", "arn:aws:sns:us-east-1:123456789012:alerts")
	putTestMetric(t, p, 20, base.Add(5*time.Second))

	fake := newFakeAlarmVirtualClient(nil)
	if err := ev.setVirtualTimerClient(context.Background(), fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	first := firstRegisteredTimer(t, fake)
	slot := base.Add(30 * time.Second)
	bt := newBoundAlarmTracker(t, "S1", slot)
	ev.SetEffectBoundary(bt.boundary)

	res, err := bt.wake(t, ev, virtualtime.WakeEvent{
		WakeID:     "W1",
		SlotID:     "S1",
		TimerID:    first.TimerID,
		LeaseToken: "lease-" + first.TimerID,
		DueTime:    virtualtime.NewTimestamp(first.DueTime.Time),
		SlotTime:   virtualtime.NewTimestamp(slot),
	})
	if err != nil {
		t.Fatalf("HandleVirtualWake: %v", err)
	}
	if res.Result != virtualtime.AckOK {
		t.Fatalf("result = %+v, want ok", res)
	}
	alarm := alarmState(t, p, "high-errors")
	if alarm["StateValue"] != "ALARM" {
		t.Fatalf("StateValue = %v, want ALARM", alarm["StateValue"])
	}
	if alarm["StateUpdatedTimestamp"] != slot.Format(time.RFC3339) {
		t.Fatalf("StateUpdatedTimestamp = %v, want slot time %s", alarm["StateUpdatedTimestamp"], slot.Format(time.RFC3339))
	}
	if pub.count() != 1 {
		t.Fatalf("SNS calls = %d, want 1", pub.count())
	}
	if !pub.sawToken() {
		t.Fatal("alarm action publisher did not receive a tracked slot context")
	}
	if got := pub.payload()["StateChangeTime"]; got != slot.Format(time.RFC3339) {
		t.Fatalf("action StateChangeTime = %v, want slot time %s", got, slot.Format(time.RFC3339))
	}
	// StateUpdate history entry timestamp is the slot time too.
	hist := listAlarmHistoryByType(t, p, "StateUpdate")
	if len(hist) != 1 {
		t.Fatalf("StateUpdate history entries = %d, want 1", len(hist))
	}
	if hist[0]["Timestamp"] != slot.Format(time.RFC3339Nano) {
		t.Fatalf("history timestamp = %v, want %s", hist[0]["Timestamp"], slot.Format(time.RFC3339Nano))
	}
	if bt.tracker.Poisoned() || !bt.tracker.Quiescent() {
		t.Fatalf("tracker after wake = %+v, want clean quiescent", bt.tracker.Snapshot())
	}

	// Next cadence timer is registered and reported as cascaded work.
	regs := fake.registersCopy()
	if len(regs) != 2 {
		t.Fatalf("registers = %d, want 2 (initial + next)", len(regs))
	}
	next := regs[1]
	nextDue := slot.Add(30 * time.Second)
	if !next.DueTime.Time.Equal(nextDue) {
		t.Fatalf("next timer due = %v, want %v", next.DueTime.Time, nextDue)
	}
	if len(res.CascadedTimerIDs) != 1 || res.CascadedTimerIDs[0] != next.TimerID {
		t.Fatalf("cascaded timer ids = %v, want [%s]", res.CascadedTimerIDs, next.TimerID)
	}
}

func TestVirtualEvaluationCatchUpOrderingAndWindows(t *testing.T) {
	base := cloudwatchVirtualTestBase
	fixedCloudWatchClock(t, base)
	p, ev := newAlarmEvaluatorFixture(t)
	putTestAlarm(t, p, "catchup")
	putTestMetric(t, p, 25, base.Add(time.Second))

	fake := newFakeAlarmVirtualClient(nil)
	if err := ev.setVirtualTimerClient(context.Background(), fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	req := firstRegisteredTimer(t, fake)
	var states []string
	var timestamps []string
	for i := 0; i < 3; i++ {
		slot := base.Add(time.Duration(i+1) * 30 * time.Second)
		bt := newBoundAlarmTracker(t, fmt.Sprintf("S%d", i+1), slot)
		ev.SetEffectBoundary(bt.boundary)
		lease := ""
		fake.mu.Lock()
		if tm, ok := fake.pending[req.TimerID]; ok {
			lease = tm.LeaseToken
		}
		fake.mu.Unlock()
		res, err := bt.wake(t, ev, virtualtime.WakeEvent{
			WakeID:     fmt.Sprintf("W%d", i+1),
			SlotID:     fmt.Sprintf("S%d", i+1),
			TimerID:    req.TimerID,
			LeaseToken: lease,
			DueTime:    virtualtime.NewTimestamp(req.DueTime.Time),
			SlotTime:   virtualtime.NewTimestamp(slot),
		})
		if err != nil || res.Result != virtualtime.AckOK {
			t.Fatalf("wake %d result=%+v err=%v, want ok", i+1, res, err)
		}
		alarm := alarmState(t, p, "catchup")
		states = append(states, fmt.Sprint(alarm["StateValue"]))
		timestamps = append(timestamps, fmt.Sprint(alarm["StateUpdatedTimestamp"]))
		regs := fake.registersCopy()
		req = regs[len(regs)-1]
		if i < 2 && !req.DueTime.Time.Equal(base.Add(time.Duration(i+2)*30*time.Second)) {
			t.Fatalf("wake %d next due = %v, want +%ds", i+1, req.DueTime.Time, (i+2)*30)
		}
	}
	// At +30 the base+1s datapoint is inside the 60s window -> ALARM.
	// At +60 it is still at the inclusive boundary -> unchanged ALARM (no new history).
	// At +90 it has aged out -> INSUFFICIENT_DATA.
	if states[0] != "ALARM" || states[1] != "ALARM" || states[2] != "INSUFFICIENT_DATA" {
		t.Fatalf("states = %v, want [ALARM ALARM INSUFFICIENT_DATA]", states)
	}
	if timestamps[0] != base.Add(30*time.Second).Format(time.RFC3339) {
		t.Fatalf("first state timestamp = %q, want slot +30s", timestamps[0])
	}
	if timestamps[2] != base.Add(90*time.Second).Format(time.RFC3339) {
		t.Fatalf("third state timestamp = %q, want slot +90s", timestamps[2])
	}
	hist := listAlarmHistoryByType(t, p, "StateUpdate")
	if len(hist) != 2 {
		t.Fatalf("StateUpdate history entries = %d, want 2 ordered transitions", len(hist))
	}
	var histTimes []string
	for _, item := range hist {
		histTimes = append(histTimes, fmt.Sprint(item["Timestamp"]))
	}
	sortStrings(histTimes)
	if histTimes[0] != base.Add(30*time.Second).Format(time.RFC3339Nano) ||
		histTimes[1] != base.Add(90*time.Second).Format(time.RFC3339Nano) {
		t.Fatalf("history timestamps = %v, want ordered slot times", histTimes)
	}
}

func listAlarmHistoryByType(t *testing.T, p *Provider, itemType string) []map[string]any {
	t.Helper()
	entries, err := p.resources.List(context.Background(), "", "", "cloudwatch_alarm_history", "")
	if err != nil {
		t.Fatalf("list history: %v", err)
	}
	var out []map[string]any
	for _, e := range entries {
		var item map[string]any
		if err := json.Unmarshal(e.Data, &item); err != nil {
			t.Fatalf("decode history: %v", err)
		}
		if fmt.Sprint(item["HistoryItemType"]) == itemType {
			out = append(out, item)
		}
	}
	return out
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

func TestVirtualAlarmTransitionUntrackedPublisherActionPoisons(t *testing.T) {
	base := cloudwatchVirtualTestBase
	fixedCloudWatchClock(t, base)
	p, ev := newAlarmEvaluatorFixture(t)
	putTestAlarm(t, p, "poison-action", "arn:aws:sns:us-east-1:123456789012:alerts")
	putTestMetric(t, p, 20, base.Add(time.Second))

	fake := newFakeAlarmVirtualClient(nil)
	if err := ev.setVirtualTimerClient(context.Background(), fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	first := firstRegisteredTimer(t, fake)
	slot := base.Add(30 * time.Second)
	bt := newBoundAlarmTracker(t, "S1", slot)
	ev.SetEffectBoundary(bt.boundary)

	// The publisher intentionally performs an untracked guarded mutation on a
	// background context; the boundary must reject it, poison the slot and
	// propagate an incomplete wake result.
	pub := &trackingAlarmPublisher{before: func(context.Context) error {
		return bt.boundary.Mutate(context.Background(), "untracked-notification", func() error { return nil })
	}}
	p.SetSNSPublisher(pub)

	res, err := bt.wake(t, ev, virtualtime.WakeEvent{
		WakeID:     "W1",
		SlotID:     "S1",
		TimerID:    first.TimerID,
		LeaseToken: "lease-" + first.TimerID,
		DueTime:    virtualtime.NewTimestamp(first.DueTime.Time),
		SlotTime:   virtualtime.NewTimestamp(slot),
	})
	if err != nil {
		t.Fatalf("HandleVirtualWake: %v", err)
	}
	if res.Result != virtualtime.AckIncomplete || res.Error == nil {
		t.Fatalf("result = %+v, want incomplete with error", res)
	}
	if !bt.tracker.Poisoned() || bt.tracker.Quiescent() {
		t.Fatalf("tracker = %+v, want poisoned/non-quiescent", bt.tracker.Snapshot())
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("registers = %d, want only initial after incomplete evaluation", got)
	}
}

func TestVirtualDuplicateWakeDoesNotRepeatActionOrTimer(t *testing.T) {
	base := cloudwatchVirtualTestBase
	fixedCloudWatchClock(t, base)
	p, ev := newAlarmEvaluatorFixture(t)
	putTestAlarm(t, p, "dup-alarm", "arn:aws:sns:us-east-1:123456789012:alerts")
	putTestMetric(t, p, 20, base.Add(time.Second))
	pub := &trackingAlarmPublisher{}
	p.SetSNSPublisher(pub)

	fake := newFakeAlarmVirtualClient(nil)
	if err := ev.setVirtualTimerClient(context.Background(), fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	first := firstRegisteredTimer(t, fake)
	slot := base.Add(30 * time.Second)
	bt := newBoundAlarmTracker(t, "S1", slot)
	ev.SetEffectBoundary(bt.boundary)
	wake := virtualtime.WakeEvent{
		WakeID:     "W1",
		SlotID:     "S1",
		TimerID:    first.TimerID,
		LeaseToken: "lease-" + first.TimerID,
		DueTime:    virtualtime.NewTimestamp(first.DueTime.Time),
		SlotTime:   virtualtime.NewTimestamp(slot),
	}
	res, err := bt.wake(t, ev, wake)
	if err != nil || res.Result != virtualtime.AckOK {
		t.Fatalf("first wake result=%+v err=%v, want ok", res, err)
	}
	if pub.count() != 1 || len(fake.registersCopy()) != 2 {
		t.Fatalf("after first wake actions=%d registers=%d, want 1/2", pub.count(), len(fake.registersCopy()))
	}

	// Direct replay with the same occurrence must return the cached result and
	// perform no second state transition, action or timer registration.
	res2, err := bt.wake(t, ev, wake)
	if err != nil {
		t.Fatalf("duplicate wake: %v", err)
	}
	if res2.Result != virtualtime.AckOK {
		t.Fatalf("duplicate result = %+v, want ok", res2)
	}
	if pub.count() != 1 {
		t.Fatalf("duplicate wake repeated alarm action: calls=%d", pub.count())
	}
	if got := len(fake.registersCopy()); got != 2 {
		t.Fatalf("duplicate wake registered extra timer: registers=%d", got)
	}
	if got := len(fake.cancelsCopy()); got != 0 {
		t.Fatalf("duplicate wake canceled timers: %v", fake.cancelsCopy())
	}
	// A stale replay with a fresh wake id for the old occurrence is also a no-op.
	res3, err := bt.wake(t, ev, virtualtime.WakeEvent{
		WakeID:     "W1-again",
		SlotID:     "S1",
		TimerID:    first.TimerID,
		LeaseToken: "lease-" + first.TimerID,
		DueTime:    virtualtime.NewTimestamp(first.DueTime.Time),
		SlotTime:   virtualtime.NewTimestamp(slot),
	})
	if err != nil || res3.Result != virtualtime.AckOK {
		t.Fatalf("stale replay result=%+v err=%v, want ok", res3, err)
	}
	if pub.count() != 1 || len(fake.registersCopy()) != 2 {
		t.Fatalf("stale replay repeated work: actions=%d registers=%d", pub.count(), len(fake.registersCopy()))
	}
}

func TestVirtualWakeNextTimerRegistrationFailureIsIncompleteAndIdempotent(t *testing.T) {
	base := cloudwatchVirtualTestBase
	fixedCloudWatchClock(t, base)
	p, ev := newAlarmEvaluatorFixture(t)
	putTestAlarm(t, p, "regfail", "arn:aws:sns:us-east-1:123456789012:alerts")
	putTestMetric(t, p, 20, base.Add(time.Second))
	pub := &trackingAlarmPublisher{}
	p.SetSNSPublisher(pub)

	fake := newFakeAlarmVirtualClient(nil)
	if err := ev.setVirtualTimerClient(context.Background(), fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	first := firstRegisteredTimer(t, fake)
	fake.setRegisterErr(errors.New("injected register failure"))
	slot := base.Add(30 * time.Second)
	bt := newBoundAlarmTracker(t, "S1", slot)
	ev.SetEffectBoundary(bt.boundary)
	wake := virtualtime.WakeEvent{
		WakeID:     "W1",
		SlotID:     "S1",
		TimerID:    first.TimerID,
		LeaseToken: "lease-" + first.TimerID,
		DueTime:    virtualtime.NewTimestamp(first.DueTime.Time),
		SlotTime:   virtualtime.NewTimestamp(slot),
	}
	res, err := bt.wake(t, ev, wake)
	if err != nil {
		t.Fatalf("wake: %v", err)
	}
	if res.Result != virtualtime.AckIncomplete || res.Error == nil {
		t.Fatalf("result = %+v, want incomplete with register failure", res)
	}
	if pub.count() != 1 {
		t.Fatalf("actions = %d, want 1 before register failure", pub.count())
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("registers = %d, want only initial (failed next not recorded)", got)
	}
	// Duplicate wake returns the cached incomplete result without repeating the
	// state transition action or registration attempt.
	res2, err := bt.wake(t, ev, wake)
	if err != nil || res2.Result != virtualtime.AckIncomplete {
		t.Fatalf("duplicate result=%+v err=%v, want cached incomplete", res2, err)
	}
	if pub.count() != 1 {
		t.Fatalf("duplicate after register failure repeated action: calls=%d", pub.count())
	}
}

func TestVirtualReconcileRegisterFailureLeavesNoPhantomStateAndRetries(t *testing.T) {
	base := cloudwatchVirtualTestBase
	fixedCloudWatchClock(t, base)
	_, ev := newAlarmEvaluatorFixture(t)
	fake := newFakeAlarmVirtualClient(nil)
	fake.setRegisterErr(errors.New("authority unavailable"))

	err := ev.setVirtualTimerClient(context.Background(), fake)
	if err == nil {
		t.Fatal("attach succeeded despite register failure")
	}
	if ev.virtualClient() == nil {
		t.Fatal("attach did not keep virtual client installed after register failure")
	}
	ev.stateMu.Lock()
	current := ev.currentTimerID
	_, tracked := ev.timers[current]
	ev.stateMu.Unlock()
	if current != "" || tracked {
		t.Fatalf("failed reconcile left local timer state: id=%q tracked=%v", current, tracked)
	}
	if regs := fake.registersCopy(); len(regs) != 0 {
		t.Fatalf("failed register was recorded as registered: %d", len(regs))
	}
	fake.setRegisterErr(nil)
	if err := ev.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("retry reconcile: %v", err)
	}
	regs := fake.registersCopy()
	if len(regs) != 1 || !regs[0].DueTime.Time.Equal(base.Add(30*time.Second)) {
		t.Fatalf("retry registers = %+v, want one due at +30s", regs)
	}
}

func TestVirtualDetachCancelFailureKeepsOldClientAndTimer(t *testing.T) {
	base := cloudwatchVirtualTestBase
	fixedCloudWatchClock(t, base)
	_, ev := newAlarmEvaluatorFixture(t)
	fake := newFakeAlarmVirtualClient(nil)
	if err := ev.setVirtualTimerClient(context.Background(), fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	first := firstRegisteredTimer(t, fake)
	ev.stateMu.Lock()
	trackedID := ev.currentTimerID
	ev.stateMu.Unlock()
	if trackedID != first.TimerID {
		t.Fatalf("tracked id = %q, want %q", trackedID, first.TimerID)
	}

	fake.setCancelErr(errors.New("cancel failed"))
	if err := ev.setVirtualTimerClient(context.Background(), nil); err == nil {
		t.Fatal("detach succeeded despite cancel failure")
	}
	if ev.virtualClient() != fake {
		t.Fatal("cancel failure cleared the virtual client")
	}
	ev.stateMu.Lock()
	stillID := ev.currentTimerID
	_, stillTracked := ev.timers[first.TimerID]
	ev.stateMu.Unlock()
	if stillID != first.TimerID || !stillTracked {
		t.Fatalf("cancel failure changed timer tracking: id=%q tracked=%v", stillID, stillTracked)
	}
	fake.setCancelErr(nil)
	if err := ev.setVirtualTimerClient(context.Background(), nil); err != nil {
		t.Fatalf("detach retry: %v", err)
	}
	if ev.virtualClient() != nil {
		t.Fatal("detach did not clear virtual client")
	}
	if ev.currentBoundary() != nil {
		t.Fatal("derived guard boundary was not cleared on detach")
	}
	if cancels := fake.cancelsCopy(); len(cancels) != 1 || cancels[0] != first.TimerID {
		t.Fatalf("cancels = %v, want [%s]", cancels, first.TimerID)
	}
}

func TestVirtualReconcileAdoptsPendingOwnerTimer(t *testing.T) {
	base := cloudwatchVirtualTestBase
	fixedCloudWatchClock(t, base)
	_, ev := newAlarmEvaluatorFixture(t)
	fake := newFakeAlarmVirtualClient(nil)
	due := base.Add(45 * time.Second)
	tm := virtualtime.Timer{
		TimerID:        virtualTimerIDFor(due),
		IdempotencyKey: "existing",
		OwnerID:        virtualTimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(due),
		Kind:           virtualTimerKind,
		State:          "pending",
		LeaseToken:     "lease-existing",
	}
	fake.seedPending(tm)
	if err := ev.setVirtualTimerClient(context.Background(), fake); err != nil {
		t.Fatalf("attach with pending timer: %v", err)
	}
	if got := len(fake.registersCopy()); got != 0 {
		t.Fatalf("attach registered duplicate timers over pending owner timer: %d", got)
	}
	ev.stateMu.Lock()
	id, tracked := ev.currentTimerID, ev.timers[tm.TimerID]
	ev.stateMu.Unlock()
	if id != tm.TimerID || tracked.timerID != tm.TimerID || !tracked.due.Equal(due) || tracked.leaseToken != "lease-existing" {
		t.Fatalf("adopted timer state = id=%q state=%+v, want pending %s due %v", id, tracked, tm.TimerID, due)
	}
}

func TestVirtualRunDoesNotCreateWallTickerAndDefaultModeUnchanged(t *testing.T) {
	base := cloudwatchVirtualTestBase
	fixedCloudWatchClock(t, base)
	p, ev := newAlarmEvaluatorFixture(t)
	// Zero/unattached concrete client is enough to mark virtual mode; Run must
	// return immediately without starting a 30s wall ticker.
	ev.SetVirtualTimer(&virtualtime.Client{})
	done := make(chan struct{})
	go func() {
		ev.Run(context.Background())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run did not return immediately in virtual mode")
	}

	// Default nil client behavior: synchronous EvaluateAll/TickNow transition
	// alarms and wall-clock Run stays available.
	putTestAlarm(t, p, "default-mode")
	putTestMetric(t, p, 20, base.Add(-time.Second))
	ev.SetVirtualTimer(nil)
	ev.TickNow(context.Background())
	if got := alarmState(t, p, "default-mode")["StateValue"]; got != "ALARM" {
		t.Fatalf("default-mode state = %v, want ALARM", got)
	}
}

func TestVirtualFencedAttachAndReconcileRejectWithoutPoison(t *testing.T) {
	base := cloudwatchVirtualTestBase
	fixedCloudWatchClock(t, base)
	p, ev := newAlarmEvaluatorFixture(t)
	fake1 := newFakeAlarmVirtualClient(nil)
	if err := ev.setVirtualTimerClient(context.Background(), fake1); err != nil {
		t.Fatalf("initial attach: %v", err)
	}
	// Seed an alarm so a reconcile would have real work to do.
	putTestAlarm(t, p, "fenced-reconcile")

	bt := newBoundAlarmTracker(t, "S-fence", base)
	ev.SetEffectBoundary(bt.boundary)
	fake2 := newFakeAlarmVirtualClient(nil)
	if err := ev.setVirtualTimerClient(context.Background(), fake2); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced attach error = %v, want VirtualTimeAdvanceInProgress", err)
	}
	if err := ev.ReconcileVirtualTimers(context.Background()); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced reconcile error = %v, want VirtualTimeAdvanceInProgress", err)
	}
	if err := ev.SetVirtualTimerContext(context.Background(), nil); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced detach error = %v, want VirtualTimeAdvanceInProgress", err)
	}
	if bt.tracker.Poisoned() || bt.tracker.UntrackedMutations() != 0 || bt.tracker.Quiescent() != true {
		t.Fatalf("fenced attach/reconcile tracker = %+v, want unpoisoned clean", bt.tracker.Snapshot())
	}
	if ev.virtualClient() != fake1 {
		t.Fatal("fenced attach/detach replaced previous client")
	}
	if len(fake2.registersCopy()) != 0 || len(fake2.cancelsCopy()) != 0 {
		t.Fatalf("fenced attach reached new authority: registers=%d cancels=%v", len(fake2.registersCopy()), fake2.cancelsCopy())
	}

	// First attach with an already-fenced client boundary is also rejected
	// without mutating state or poisoning.
	_, fresh := newAlarmEvaluatorFixture(t)
	bt2 := newBoundAlarmTracker(t, "S-first", base)
	fake3 := newFakeAlarmVirtualClient(bt2.boundary)
	if err := fresh.setVirtualTimerClient(context.Background(), fake3); !virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
		t.Fatalf("fenced first attach error = %v, want VirtualTimeAdvanceInProgress", err)
	}
	if fresh.virtualClient() != nil || bt2.tracker.Poisoned() || len(fake3.registersCopy()) != 0 {
		t.Fatalf("fenced first attach mutated state/poisoned: client=%v tracker=%+v regs=%d",
			fresh.virtualClient(), bt2.tracker.Snapshot(), len(fake3.registersCopy()))
	}

	// Once idle, attach/reconcile succeeds.
	bt.boundary.ClearSlot(bt.tracker)
	bt.tracker.Close()
	if err := ev.setVirtualTimerClient(context.Background(), fake2); err != nil {
		t.Fatalf("idle attach after fence: %v", err)
	}
	if ev.virtualClient() != fake2 {
		t.Fatal("idle attach did not install new client")
	}
	if got := len(fake2.registersCopy()); got != 1 {
		t.Fatalf("idle attach registers = %d, want 1", got)
	}
}

func TestVirtualAttachUsesIdleReservationAgainstSlotFence(t *testing.T) {
	base := cloudwatchVirtualTestBase
	fixedCloudWatchClock(t, base)
	bt := newBoundAlarmTracker(t, "S-idle", base)
	bt.boundary.ClearSlot(bt.tracker)
	_, ev := newAlarmEvaluatorFixture(t)

	entered := make(chan struct{})
	release := make(chan struct{})
	fake := newFakeAlarmVirtualClient(bt.boundary)
	fake.setRegisterHook(func(virtualtime.TimerRegisterRequest) error {
		close(entered)
		<-release
		return nil
	})

	done := make(chan error, 1)
	go func() {
		done <- ev.setVirtualTimerClient(context.Background(), fake)
	}()
	<-entered
	bound := make(chan struct{})
	go func() {
		bt.boundary.BindSlot(bt.tracker)
		close(bound)
	}()
	select {
	case <-bound:
		t.Fatal("slot fence bound while idle attach transaction was in flight")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("idle attach: %v", err)
	}
	select {
	case <-bound:
	case <-time.After(time.Second):
		t.Fatal("slot fence did not bind after idle attach completed")
	}
}

func TestVirtualTickNowAndEvaluateAllAreNoOp(t *testing.T) {
	base := cloudwatchVirtualTestBase
	fixedCloudWatchClock(t, base)
	p, ev := newAlarmEvaluatorFixture(t)
	pub := &trackingAlarmPublisher{}
	p.SetSNSPublisher(pub)
	putTestAlarm(t, p, "virtual-noop", "arn:aws:sns:us-east-1:123456789012:alerts")
	putTestMetric(t, p, 20, base.Add(-time.Second))

	fake := newFakeAlarmVirtualClient(nil)
	if err := ev.setVirtualTimerClient(context.Background(), fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	ev.TickNow(context.Background())
	ev.EvaluateAll(context.Background())
	if got := alarmState(t, p, "virtual-noop")["StateValue"]; got != "INSUFFICIENT_DATA" {
		t.Fatalf("virtual TickNow/EvaluateAll mutated alarm state to %v", got)
	}
	if pub.count() != 0 {
		t.Fatalf("virtual TickNow/EvaluateAll fired %d actions", pub.count())
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("virtual TickNow/EvaluateAll changed timer registrations: %d, want only initial", got)
	}
	if got := len(fake.cancelsCopy()); got != 0 {
		t.Fatalf("virtual TickNow/EvaluateAll canceled timers: %v", fake.cancelsCopy())
	}
	if hist := listAlarmHistoryByType(t, p, "StateUpdate"); len(hist) != 0 {
		t.Fatalf("virtual TickNow/EvaluateAll wrote %d StateUpdate history entries", len(hist))
	}

	// Detaching restores default wall-clock TickNow behavior.
	if err := ev.setVirtualTimerClient(context.Background(), nil); err != nil {
		t.Fatalf("detach: %v", err)
	}
	ev.TickNow(context.Background())
	if got := alarmState(t, p, "virtual-noop")["StateValue"]; got != "ALARM" {
		t.Fatalf("default-mode TickNow state = %v, want ALARM", got)
	}
	deadline := time.Now().Add(time.Second)
	for pub.count() != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if pub.count() != 1 {
		t.Fatalf("default-mode TickNow actions = %d, want 1", pub.count())
	}
}

type asyncOnlyAlarmPublisher struct {
	mu          sync.Mutex
	legacyCalls int
}

func (p *asyncOnlyAlarmPublisher) InternalPublishRaw(context.Context, string, string) error {
	p.mu.Lock()
	p.legacyCalls++
	p.mu.Unlock()
	return nil
}

func (p *asyncOnlyAlarmPublisher) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.legacyCalls
}

func TestVirtualWakeAsyncOnlySNSPublisherReturnsIncomplete(t *testing.T) {
	base := cloudwatchVirtualTestBase
	fixedCloudWatchClock(t, base)
	p, ev := newAlarmEvaluatorFixture(t)
	pub := &asyncOnlyAlarmPublisher{}
	p.SetSNSPublisher(pub)
	putTestAlarm(t, p, "async-only", "arn:aws:sns:us-east-1:123456789012:alerts")
	putTestMetric(t, p, 20, base.Add(time.Second))

	fake := newFakeAlarmVirtualClient(nil)
	if err := ev.setVirtualTimerClient(context.Background(), fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	first := firstRegisteredTimer(t, fake)
	slot := base.Add(30 * time.Second)
	bt := newBoundAlarmTracker(t, "S-async", slot)
	ev.SetEffectBoundary(bt.boundary)
	res, err := bt.wake(t, ev, virtualtime.WakeEvent{
		WakeID:     "W-async",
		SlotID:     "S-async",
		TimerID:    first.TimerID,
		LeaseToken: "lease-" + first.TimerID,
		DueTime:    virtualtime.NewTimestamp(first.DueTime.Time),
		SlotTime:   virtualtime.NewTimestamp(slot),
	})
	if err != nil {
		t.Fatalf("HandleVirtualWake: %v", err)
	}
	if res.Result != virtualtime.AckIncomplete || res.Error == nil {
		t.Fatalf("result = %+v, want incomplete with typed error", res)
	}
	if pub.count() != 0 {
		t.Fatalf("async-only publisher legacy path was invoked in virtual mode: %d", pub.count())
	}
	if got := alarmState(t, p, "async-only")["StateValue"]; got != "INSUFFICIENT_DATA" {
		t.Fatalf("async-only incomplete wake mutated alarm state to %v", got)
	}
	if hist := listAlarmHistoryByType(t, p, "StateUpdate"); len(hist) != 0 {
		t.Fatalf("async-only incomplete wake wrote %d StateUpdate history entries", len(hist))
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("async-only incomplete wake registered next timer: registrations=%d", got)
	}
	if bt.tracker.Poisoned() || !bt.tracker.Quiescent() {
		t.Fatalf("tracker = %+v, want clean quiescent after incomplete preflight", bt.tracker.Snapshot())
	}
}

type blockingSyncAlarmPublisher struct {
	mu          sync.Mutex
	syncCalls   int
	legacyCalls int
	entered     chan struct{}
	release     chan struct{}
}

func (p *blockingSyncAlarmPublisher) InternalPublishRaw(context.Context, string, string) error {
	p.mu.Lock()
	p.legacyCalls++
	p.mu.Unlock()
	return nil
}

func (p *blockingSyncAlarmPublisher) InternalPublishRawSync(ctx context.Context, _ string, _ string) error {
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return virtualtime.NewError(virtualtime.CodeIncomplete, "sync publish missing tracked slot token")
	}
	p.mu.Lock()
	p.syncCalls++
	p.mu.Unlock()
	if p.entered != nil {
		close(p.entered)
		<-p.release
	}
	return nil
}

func (p *blockingSyncAlarmPublisher) counts() (syncCalls, legacyCalls int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.syncCalls, p.legacyCalls
}

func TestVirtualWakeSyncSNSPublisherSettlesBeforeAck(t *testing.T) {
	base := cloudwatchVirtualTestBase
	fixedCloudWatchClock(t, base)
	p, ev := newAlarmEvaluatorFixture(t)
	pub := &blockingSyncAlarmPublisher{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	p.SetSNSPublisher(pub)
	putTestAlarm(t, p, "sync-settled", "arn:aws:sns:us-east-1:123456789012:alerts")
	putTestMetric(t, p, 20, base.Add(time.Second))

	fake := newFakeAlarmVirtualClient(nil)
	if err := ev.setVirtualTimerClient(context.Background(), fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	first := firstRegisteredTimer(t, fake)
	slot := base.Add(30 * time.Second)
	bt := newBoundAlarmTracker(t, "S-sync", slot)
	ev.SetEffectBoundary(bt.boundary)

	type outcome struct {
		res virtualtime.WakeResult
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		res, err := bt.wake(t, ev, virtualtime.WakeEvent{
			WakeID:     "W-sync",
			SlotID:     "S-sync",
			TimerID:    first.TimerID,
			LeaseToken: "lease-" + first.TimerID,
			DueTime:    virtualtime.NewTimestamp(first.DueTime.Time),
			SlotTime:   virtualtime.NewTimestamp(slot),
		})
		done <- outcome{res: res, err: err}
	}()
	select {
	case <-pub.entered:
	case <-time.After(time.Second):
		t.Fatal("synchronous SNS publish was never invoked")
	}
	select {
	case got := <-done:
		t.Fatalf("wake returned before synchronous SNS publish settled: %+v", got)
	case <-time.After(20 * time.Millisecond):
	}
	close(pub.release)
	var got outcome
	select {
	case got = <-done:
	case <-time.After(time.Second):
		t.Fatal("wake did not finish after synchronous SNS publish released")
	}
	if got.err != nil || got.res.Result != virtualtime.AckOK {
		t.Fatalf("wake result=%+v err=%v, want ok after settled sync publish", got.res, got.err)
	}
	syncCalls, legacyCalls := pub.counts()
	if syncCalls != 1 || legacyCalls != 0 {
		t.Fatalf("publisher calls sync=%d legacy=%d, want 1/0", syncCalls, legacyCalls)
	}
	if alarm := alarmState(t, p, "sync-settled"); alarm["StateValue"] != "ALARM" {
		t.Fatalf("alarm state = %v, want ALARM", alarm["StateValue"])
	}
	if got := len(fake.registersCopy()); got != 2 {
		t.Fatalf("registrations = %d, want initial + next", got)
	}
	if bt.tracker.Poisoned() || !bt.tracker.Quiescent() {
		t.Fatalf("tracker after sync wake = %+v, want clean quiescent", bt.tracker.Snapshot())
	}
}

type asyncOnlyLambdaInvoker struct {
	mu          sync.Mutex
	legacyCalls int
}

func (i *asyncOnlyLambdaInvoker) InternalInvokeRaw(context.Context, string, []byte) error {
	i.mu.Lock()
	i.legacyCalls++
	i.mu.Unlock()
	return nil
}

func (i *asyncOnlyLambdaInvoker) count() int {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.legacyCalls
}

func TestVirtualWakeAsyncOnlyLambdaInvokerReturnsIncomplete(t *testing.T) {
	base := cloudwatchVirtualTestBase
	fixedCloudWatchClock(t, base)
	p, ev := newAlarmEvaluatorFixture(t)
	inv := &asyncOnlyLambdaInvoker{}
	p.SetLambdaInvoker(inv)
	putTestAlarm(t, p, "async-lambda", "arn:aws:lambda:us-east-1:123456789012:function:handler")
	putTestMetric(t, p, 20, base.Add(time.Second))

	fake := newFakeAlarmVirtualClient(nil)
	if err := ev.setVirtualTimerClient(context.Background(), fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	first := firstRegisteredTimer(t, fake)
	slot := base.Add(30 * time.Second)
	bt := newBoundAlarmTracker(t, "S-async-lambda", slot)
	ev.SetEffectBoundary(bt.boundary)
	res, err := bt.wake(t, ev, virtualtime.WakeEvent{
		WakeID:     "W-async-lambda",
		SlotID:     "S-async-lambda",
		TimerID:    first.TimerID,
		LeaseToken: "lease-" + first.TimerID,
		DueTime:    virtualtime.NewTimestamp(first.DueTime.Time),
		SlotTime:   virtualtime.NewTimestamp(slot),
	})
	if err != nil {
		t.Fatalf("HandleVirtualWake: %v", err)
	}
	if res.Result != virtualtime.AckIncomplete || res.Error == nil {
		t.Fatalf("result = %+v, want incomplete with typed error", res)
	}
	if inv.count() != 0 {
		t.Fatalf("async-only Lambda invoker legacy path was invoked in virtual mode: %d", inv.count())
	}
	if got := alarmState(t, p, "async-lambda")["StateValue"]; got != "INSUFFICIENT_DATA" {
		t.Fatalf("async-only incomplete wake mutated alarm state to %v", got)
	}
	if hist := listAlarmHistoryByType(t, p, "StateUpdate"); len(hist) != 0 {
		t.Fatalf("async-only incomplete wake wrote %d StateUpdate history entries", len(hist))
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("async-only incomplete wake registered next timer: registrations=%d", got)
	}
	if bt.tracker.Poisoned() || !bt.tracker.Quiescent() {
		t.Fatalf("tracker = %+v, want clean quiescent after incomplete preflight", bt.tracker.Snapshot())
	}
}

type blockingSyncLambdaInvoker struct {
	mu          sync.Mutex
	syncCalls   int
	legacyCalls int
	entered     chan struct{}
	release     chan struct{}
}

func (i *blockingSyncLambdaInvoker) InternalInvokeRaw(context.Context, string, []byte) error {
	i.mu.Lock()
	i.legacyCalls++
	i.mu.Unlock()
	return nil
}

func (i *blockingSyncLambdaInvoker) InternalInvokeRawSync(ctx context.Context, _ string, _ []byte) error {
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return virtualtime.NewError(virtualtime.CodeIncomplete, "sync lambda invoke missing tracked slot token")
	}
	i.mu.Lock()
	i.syncCalls++
	i.mu.Unlock()
	if i.entered != nil {
		close(i.entered)
		<-i.release
	}
	return nil
}

func (i *blockingSyncLambdaInvoker) counts() (syncCalls, legacyCalls int) {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.syncCalls, i.legacyCalls
}

func TestVirtualWakeSyncLambdaInvokerSettlesBeforeAck(t *testing.T) {
	base := cloudwatchVirtualTestBase
	fixedCloudWatchClock(t, base)
	p, ev := newAlarmEvaluatorFixture(t)
	inv := &blockingSyncLambdaInvoker{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	p.SetLambdaInvoker(inv)
	putTestAlarm(t, p, "sync-lambda", "arn:aws:lambda:us-east-1:123456789012:function:handler")
	putTestMetric(t, p, 20, base.Add(time.Second))

	fake := newFakeAlarmVirtualClient(nil)
	if err := ev.setVirtualTimerClient(context.Background(), fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	first := firstRegisteredTimer(t, fake)
	slot := base.Add(30 * time.Second)
	bt := newBoundAlarmTracker(t, "S-sync-lambda", slot)
	ev.SetEffectBoundary(bt.boundary)

	type outcome struct {
		res virtualtime.WakeResult
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		res, err := bt.wake(t, ev, virtualtime.WakeEvent{
			WakeID:     "W-sync-lambda",
			SlotID:     "S-sync-lambda",
			TimerID:    first.TimerID,
			LeaseToken: "lease-" + first.TimerID,
			DueTime:    virtualtime.NewTimestamp(first.DueTime.Time),
			SlotTime:   virtualtime.NewTimestamp(slot),
		})
		done <- outcome{res: res, err: err}
	}()
	select {
	case <-inv.entered:
	case <-time.After(time.Second):
		t.Fatal("synchronous Lambda invoke was never invoked")
	}
	select {
	case got := <-done:
		t.Fatalf("wake returned before synchronous Lambda invoke settled: %+v", got)
	case <-time.After(20 * time.Millisecond):
	}
	close(inv.release)
	var got outcome
	select {
	case got = <-done:
	case <-time.After(time.Second):
		t.Fatal("wake did not finish after synchronous Lambda invoke released")
	}
	if got.err != nil || got.res.Result != virtualtime.AckOK {
		t.Fatalf("wake result=%+v err=%v, want ok after settled sync Lambda invoke", got.res, got.err)
	}
	syncCalls, legacyCalls := inv.counts()
	if syncCalls != 1 || legacyCalls != 0 {
		t.Fatalf("invoker calls sync=%d legacy=%d, want 1/0", syncCalls, legacyCalls)
	}
	if alarm := alarmState(t, p, "sync-lambda"); alarm["StateValue"] != "ALARM" {
		t.Fatalf("alarm state = %v, want ALARM", alarm["StateValue"])
	}
	if got := len(fake.registersCopy()); got != 2 {
		t.Fatalf("registrations = %d, want initial + next", got)
	}
	if bt.tracker.Poisoned() || !bt.tracker.Quiescent() {
		t.Fatalf("tracker after sync lambda wake = %+v, want clean quiescent", bt.tracker.Snapshot())
	}
}

type deadlineAwareSlowSNS struct {
	mu      sync.Mutex
	calls   int
	ctxErr  error
	started chan struct{}
}

func (p *deadlineAwareSlowSNS) InternalPublishRaw(context.Context, string, string) error {
	return nil
}

func (p *deadlineAwareSlowSNS) InternalPublishRawSync(ctx context.Context, _ string, _ string) error {
	p.mu.Lock()
	p.calls++
	p.mu.Unlock()
	if p.started != nil {
		close(p.started)
	}
	<-ctx.Done()
	p.mu.Lock()
	p.ctxErr = ctx.Err()
	p.mu.Unlock()
	return ctx.Err()
}

func (p *deadlineAwareSlowSNS) snapshot() (calls int, ctxErr error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls, p.ctxErr
}

func TestVirtualSlowSyncSNSPublisherBoundedBelowAckTimeout(t *testing.T) {
	base := cloudwatchVirtualTestBase
	fixedCloudWatchClock(t, base)
	p, ev := newAlarmEvaluatorFixture(t)
	pub := &deadlineAwareSlowSNS{started: make(chan struct{})}
	p.SetSNSPublisher(pub)
	putTestAlarm(t, p, "slow-sns", "arn:aws:sns:us-east-1:123456789012:alerts")
	putTestMetric(t, p, 20, base.Add(time.Second))

	const ackTimeout = 250 * time.Millisecond
	const bound = 200 * time.Millisecond
	if got := ackTimeoutDeliveryBound(ackTimeout); got != bound {
		t.Fatalf("ackTimeoutDeliveryBound(%v) = %v, want %v", ackTimeout, got, bound)
	}
	fake := newFakeAlarmVirtualClient(nil)
	fake.setLimits(virtualtime.Limits{AckTimeoutMS: int(ackTimeout / time.Millisecond)})
	if err := ev.setVirtualTimerClient(context.Background(), fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	first := firstRegisteredTimer(t, fake)
	slot := base.Add(30 * time.Second)
	bt := newBoundAlarmTracker(t, "S-slow-sns", slot)
	ev.SetEffectBoundary(bt.boundary)

	start := time.Now()
	res, err := bt.wake(t, ev, virtualtime.WakeEvent{
		WakeID:     "W-slow-sns",
		SlotID:     "S-slow-sns",
		TimerID:    first.TimerID,
		LeaseToken: "lease-" + first.TimerID,
		DueTime:    virtualtime.NewTimestamp(first.DueTime.Time),
		SlotTime:   virtualtime.NewTimestamp(slot),
	})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("HandleVirtualWake: %v", err)
	}
	if res.Result != virtualtime.AckIncomplete || res.Error == nil {
		t.Fatalf("slow sync SNS result = %+v, want incomplete (timeout is not a settled failure)", res)
	}
	if elapsed >= ackTimeout {
		t.Fatalf("slow sync SNS blocked %v, want bounded below %v ack timeout (bound %v)", elapsed, ackTimeout, bound)
	}
	calls, ctxErr := pub.snapshot()
	if calls != 1 {
		t.Fatalf("slow sync SNS calls = %d, want 1", calls)
	}
	if !errors.Is(ctxErr, context.DeadlineExceeded) {
		t.Fatalf("slow sync SNS context error = %v, want context.DeadlineExceeded", ctxErr)
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("incomplete slow sync SNS registered next timer: registers=%d, want only initial", got)
	}
	if bt.tracker.Poisoned() || !bt.tracker.Quiescent() {
		t.Fatalf("tracker after slow sync SNS = %+v, want clean quiescent", bt.tracker.Snapshot())
	}
}

type cancelIgnoringSNS struct {
	mu       sync.Mutex
	calls    int
	entered  chan struct{}
	release  chan struct{}
	finished chan struct{}
}

func (p *cancelIgnoringSNS) InternalPublishRaw(context.Context, string, string) error {
	return nil
}

func (p *cancelIgnoringSNS) InternalPublishRawSync(context.Context, string, string) error {
	p.mu.Lock()
	p.calls++
	p.mu.Unlock()
	if p.entered != nil {
		close(p.entered)
	}
	<-p.release
	close(p.finished)
	return nil
}

func TestVirtualBlockingSyncSNSPublisherIgnoringCancelIsIncompleteAndTracked(t *testing.T) {
	base := cloudwatchVirtualTestBase
	fixedCloudWatchClock(t, base)
	p, ev := newAlarmEvaluatorFixture(t)
	pub := &cancelIgnoringSNS{
		entered:  make(chan struct{}),
		release:  make(chan struct{}),
		finished: make(chan struct{}),
	}
	p.SetSNSPublisher(pub)
	putTestAlarm(t, p, "ignoring-sns", "arn:aws:sns:us-east-1:123456789012:alerts")
	putTestMetric(t, p, 20, base.Add(time.Second))

	const ackTimeout = 300 * time.Millisecond
	fake := newFakeAlarmVirtualClient(nil)
	fake.setLimits(virtualtime.Limits{AckTimeoutMS: int(ackTimeout / time.Millisecond)})
	if err := ev.setVirtualTimerClient(context.Background(), fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	first := firstRegisteredTimer(t, fake)
	slot := base.Add(30 * time.Second)
	bt := newBoundAlarmTracker(t, "S-ignore-sns", slot)
	ev.SetEffectBoundary(bt.boundary)

	start := time.Now()
	res, err := bt.wake(t, ev, virtualtime.WakeEvent{
		WakeID:     "W-ignore-sns",
		SlotID:     "S-ignore-sns",
		TimerID:    first.TimerID,
		LeaseToken: "lease-" + first.TimerID,
		DueTime:    virtualtime.NewTimestamp(first.DueTime.Time),
		SlotTime:   virtualtime.NewTimestamp(slot),
	})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("HandleVirtualWake: %v", err)
	}
	if res.Result != virtualtime.AckIncomplete || res.Error == nil {
		t.Fatalf("ignoring sync SNS result = %+v, want incomplete", res)
	}
	if elapsed >= ackTimeout {
		t.Fatalf("ignoring sync SNS blocked %v, want bounded below %v ack timeout", elapsed, ackTimeout)
	}
	if bt.tracker.Poisoned() {
		t.Fatalf("ignoring sync SNS poisoned tracker: %+v", bt.tracker.Snapshot())
	}
	if bt.tracker.Quiescent() {
		t.Fatalf("ignoring sync SNS reported quiescent with detached effect: %+v", bt.tracker.Snapshot())
	}
	close(pub.release)
	select {
	case <-pub.finished:
	case <-time.After(time.Second):
		t.Fatal("blocking sync SNS did not finish after release")
	}
	deadline := time.Now().Add(time.Second)
	for !bt.tracker.Quiescent() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if !bt.tracker.Quiescent() || bt.tracker.Pending() != 0 {
		t.Fatalf("tracker after blocked effect finished = %+v, want quiescent", bt.tracker.Snapshot())
	}
}

type fixedErrorSNS struct {
	mu        sync.Mutex
	err       error
	syncCalls int
}

func (p *fixedErrorSNS) InternalPublishRaw(context.Context, string, string) error {
	return nil
}

func (p *fixedErrorSNS) InternalPublishRawSync(context.Context, string, string) error {
	p.mu.Lock()
	p.syncCalls++
	p.mu.Unlock()
	return p.err
}

func (p *fixedErrorSNS) calls() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.syncCalls
}

func TestVirtualSyncSNSPublisherErrorClassification(t *testing.T) {
	cases := []struct {
		name       string
		err        error
		wantResult virtualtime.AckResult
		wantRegs   int
	}{
		{
			name:       "business error remains failed",
			err:        errors.New("subscriber rejected message"),
			wantResult: virtualtime.AckFailed,
			wantRegs:   2,
		},
		{
			name:       "canceled is incomplete",
			err:        context.Canceled,
			wantResult: virtualtime.AckIncomplete,
			wantRegs:   1,
		},
		{
			name:       "deadline exceeded is incomplete",
			err:        context.DeadlineExceeded,
			wantResult: virtualtime.AckIncomplete,
			wantRegs:   1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			base := cloudwatchVirtualTestBase
			fixedCloudWatchClock(t, base)
			p, ev := newAlarmEvaluatorFixture(t)
			pub := &fixedErrorSNS{err: tc.err}
			p.SetSNSPublisher(pub)
			putTestAlarm(t, p, "error-class", "arn:aws:sns:us-east-1:123456789012:alerts")
			putTestMetric(t, p, 20, base.Add(time.Second))

			fake := newFakeAlarmVirtualClient(nil)
			if err := ev.setVirtualTimerClient(context.Background(), fake); err != nil {
				t.Fatalf("attach: %v", err)
			}
			first := firstRegisteredTimer(t, fake)
			slot := base.Add(30 * time.Second)
			bt := newBoundAlarmTracker(t, "S-err", slot)
			ev.SetEffectBoundary(bt.boundary)
			res, err := bt.wake(t, ev, virtualtime.WakeEvent{
				WakeID:     "W-err",
				SlotID:     "S-err",
				TimerID:    first.TimerID,
				LeaseToken: "lease-" + first.TimerID,
				DueTime:    virtualtime.NewTimestamp(first.DueTime.Time),
				SlotTime:   virtualtime.NewTimestamp(slot),
			})
			if err != nil {
				t.Fatalf("HandleVirtualWake: %v", err)
			}
			if res.Result != tc.wantResult {
				t.Fatalf("result = %+v, want %q", res, tc.wantResult)
			}
			if tc.wantResult == virtualtime.AckFailed && (res.Error == nil || res.Error.Code != "AlarmEvaluationFailed") {
				t.Fatalf("failed result error = %+v, want AlarmEvaluationFailed", res.Error)
			}
			if pub.calls() != 1 {
				t.Fatalf("sync publisher calls = %d, want 1", pub.calls())
			}
			if got := len(fake.registersCopy()); got != tc.wantRegs {
				t.Fatalf("timer registrations = %d, want %d", got, tc.wantRegs)
			}
			if bt.tracker.Poisoned() || !bt.tracker.Quiescent() {
				t.Fatalf("tracker = %+v, want clean quiescent", bt.tracker.Snapshot())
			}
			if alarm := alarmState(t, p, "error-class"); alarm["StateValue"] != "ALARM" {
				t.Fatalf("alarm state = %v, want persisted ALARM transition before action outcome", alarm["StateValue"])
			}
		})
	}
}

func TestEvaluatorGuardRejectsUntrackedMutationsAndPoisonsAutomatically(t *testing.T) {
	base := cloudwatchVirtualTestBase
	fixedCloudWatchClock(t, base)
	p, ev := newAlarmEvaluatorFixture(t)
	putTestAlarm(t, p, "untracked", "arn:aws:sns:us-east-1:123456789012:alerts")
	putTestMetric(t, p, 20, base.Add(time.Second))
	pub := &trackingAlarmPublisher{}
	p.SetSNSPublisher(pub)
	fake := newFakeAlarmVirtualClient(nil)
	if err := ev.setVirtualTimerClient(context.Background(), fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	bt := newBoundAlarmTracker(t, "S-untracked", base.Add(30*time.Second))
	ev.SetEffectBoundary(bt.boundary)

	// Untracked evaluation during a bound slot fence: the guard rejects before
	// any alarm state write/action and automatically poisons the tracker.
	_ = ev.evaluateAllAt(context.Background(), base.Add(30*time.Second))
	if !bt.tracker.Poisoned() || bt.tracker.Quiescent() || bt.tracker.UntrackedMutations() == 0 {
		t.Fatalf("untracked EvaluateAll tracker = %+v, want poisoned with untracked mutation", bt.tracker.Snapshot())
	}
	if got := alarmState(t, p, "untracked")["StateValue"]; got != "INSUFFICIENT_DATA" {
		t.Fatalf("untracked evaluation changed alarm state to %v", got)
	}
	if pub.count() != 0 {
		t.Fatalf("untracked evaluation fired %d actions", pub.count())
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("untracked evaluation registered timers: %d", got)
	}

	// Untracked internal timer-map mutation helper also rejects and poisons.
	bt2 := newBoundAlarmTracker(t, "S-map", base)
	ev.SetEffectBoundary(bt2.boundary)
	st := virtualTimerState{timerID: virtualTimerIDFor(base.Add(time.Minute)), due: base.Add(time.Minute)}
	err := ev.recordTimerLocal(context.Background(), st, "", true)
	if !virtualtime.IsCode(err, virtualtime.CodeIncomplete) {
		t.Fatalf("untracked timer map mutation error = %v, want VirtualTimeIncomplete", err)
	}
	if !bt2.tracker.Poisoned() || bt2.tracker.Quiescent() || bt2.tracker.UntrackedMutations() != 1 {
		t.Fatalf("timer map mutation tracker = %+v, want poisoned with 1 untracked mutation", bt2.tracker.Snapshot())
	}
	ev.stateMu.Lock()
	_, recorded := ev.timers[st.timerID]
	ev.stateMu.Unlock()
	if recorded {
		t.Fatal("untracked timer map mutation modified timers map")
	}

	// Untracked wake is rejected/poisoned before registering next timers.
	bt3 := newBoundAlarmTracker(t, "S-wake", base)
	ev.SetEffectBoundary(bt3.boundary)
	first := firstRegisteredTimer(t, fake)
	res, err := ev.HandleVirtualWake(context.Background(), virtualtime.WakeEvent{
		WakeID:     "W-untracked",
		SlotID:     "S-wake",
		TimerID:    first.TimerID,
		LeaseToken: "lease-" + first.TimerID,
		DueTime:    virtualtime.NewTimestamp(first.DueTime.Time),
		SlotTime:   virtualtime.NewTimestamp(base.Add(30 * time.Second)),
	})
	if err != nil {
		t.Fatalf("untracked wake: %v", err)
	}
	if res.Result != virtualtime.AckIncomplete || !bt3.tracker.Poisoned() {
		t.Fatalf("untracked wake result=%+v tracker=%+v, want incomplete/poisoned", res, bt3.tracker.Snapshot())
	}
	if got := len(fake.registersCopy()); got != 1 {
		t.Fatalf("untracked wake registered timers: %d", got)
	}
}

func TestEvaluatorDefaultNilGuardPreservesStateAndActions(t *testing.T) {
	base := cloudwatchVirtualTestBase
	fixedCloudWatchClock(t, base)
	p, ev := newAlarmEvaluatorFixture(t)
	putTestAlarm(t, p, "nil-guard", "arn:aws:sns:us-east-1:123456789012:alerts")
	putTestMetric(t, p, 20, base.Add(-time.Second))
	ch := make(chan struct{}, 1)
	pub := &channelAlarmPublisher{ch: ch}
	p.SetSNSPublisher(pub)
	if ev.guard != nil {
		t.Fatal("default evaluator unexpectedly has a guard boundary")
	}
	ev.EvaluateAll(context.Background())
	if got := alarmState(t, p, "nil-guard")["StateValue"]; got != "ALARM" {
		t.Fatalf("state = %v, want ALARM", got)
	}
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("default mode alarm action was not dispatched")
	}
}

type channelAlarmPublisher struct {
	ch chan struct{}
}

func (p *channelAlarmPublisher) InternalPublishRaw(context.Context, string, string) error {
	select {
	case p.ch <- struct{}{}:
	default:
	}
	return nil
}

func newAlarmAuthorityClient(t *testing.T) (*authority.Authority, *virtualtime.Client) {
	t.Helper()
	clock.UninstallVirtualClockForTesting()
	t.Cleanup(clock.UninstallVirtualClockForTesting)

	a := authority.New(authority.Config{
		WorldID:   "world-a",
		Epoch:     "E1",
		StartTime: cloudwatchVirtualTestBase,
		Bindings: map[string]authority.Binding{
			"test-token": {WorldID: "world-a", ParticipantID: "p1"},
		},
		Limits: authority.Limits{AckTimeoutMs: 5000},
	})
	srv := httptest.NewServer(authority.NewServer(a).Handler())
	t.Cleanup(srv.Close)

	c, err := virtualtime.NewClient(virtualtime.Config{
		SourceURL:             srv.URL,
		WorldID:               "world-a",
		ParticipantID:         "p1",
		Token:                 "test-token",
		AllowInsecureLoopback: true,
	}, virtualtime.WithHTTPClient(srv.Client()),
		virtualtime.WithSleep(func(context.Context, time.Duration) error { return nil }),
		virtualtime.WithRNG(func() float64 { return 0 }))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if _, err := c.Owner().InstallVirtualClock(); err != nil {
		t.Fatalf("InstallVirtualClock: %v", err)
	}
	t.Cleanup(c.Owner().UninstallVirtualClockForTesting)
	if err := c.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return a, c
}

func TestVirtualAlarmEvaluatorAuthorityCatchUpAndQuiescence(t *testing.T) {
	a, c := newAlarmAuthorityClient(t)
	p, ev := newAlarmEvaluatorFixture(t)
	pub := &trackingAlarmPublisher{}
	p.SetSNSPublisher(pub)
	putTestAlarm(t, p, "authority-catchup", "arn:aws:sns:us-east-1:123456789012:alerts")
	putTestMetric(t, p, 20, cloudwatchVirtualTestBase.Add(time.Second))

	ev.SetEffectBoundary(c.Boundary())
	ev.SetVirtualTimer(c)
	if pending := c.PendingTimers(); len(pending) != 1 {
		t.Fatalf("pending timers after attach = %+v, want 1", pending)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- c.Run(ctx, ev.HandleVirtualWake)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("virtual-time client Run did not stop")
		}
	})

	target := cloudwatchVirtualTestBase.Add(90 * time.Second)
	res, aerr := a.ControlAdvance(target)
	if aerr != nil {
		t.Fatalf("ControlAdvance: %v", aerr)
	}
	if res.Incomplete || len(res.Slots) != 3 || a.ControlMetrics().SlotsAborted != 0 {
		t.Fatalf("advance result = %+v aborted=%d, want 3 clean slots", res, a.ControlMetrics().SlotsAborted)
	}
	for i, slot := range res.Slots {
		if slot.Aborted || !slot.Committed || len(slot.Wakes) != 1 {
			t.Fatalf("slot[%d] = %+v, want committed with one wake", i, slot)
		}
	}
	if pub.count() != 1 {
		t.Fatalf("SNS action calls = %d, want 1 (ALARM transition only)", pub.count())
	}
	if got := alarmState(t, p, "authority-catchup")["StateValue"]; got != "INSUFFICIENT_DATA" {
		t.Fatalf("final alarm state = %v, want INSUFFICIENT_DATA after window aged out", got)
	}
	pending := c.PendingTimers()
	if len(pending) != 1 || !pending[0].DueTime.Time.Equal(cloudwatchVirtualTestBase.Add(120*time.Second)) {
		t.Fatalf("pending timers after catch-up = %+v, want one due at +120s", pending)
	}
	if c.Boundary().Poisoned() || !c.Boundary().Quiescent() {
		t.Fatalf("boundary after catch-up: poisoned=%v quiescent=%v", c.Boundary().Poisoned(), c.Boundary().Quiescent())
	}
}

func TestVirtualAlarmResetVirtualStateClearsAndSurfacesCancelFailure(t *testing.T) {
	base := cloudwatchVirtualTestBase
	fixedCloudWatchClock(t, base)
	_, ev := newAlarmEvaluatorFixture(t)
	fake := newFakeAlarmVirtualClient(nil)
	if err := ev.setVirtualTimerClient(context.Background(), fake); err != nil {
		t.Fatalf("attach: %v", err)
	}
	old := firstRegisteredTimer(t, fake)
	fake.setCancelErr(errors.New("injected cancel failure"))
	if err := ev.ResetVirtualState(context.Background()); err == nil {
		t.Fatal("ResetVirtualState succeeded despite cancel failure")
	}
	if len(fake.PendingTimers()) != 1 {
		t.Fatalf("pending after failed reset = %d, want 1", len(fake.PendingTimers()))
	}
	ev.stateMu.Lock()
	localTimers := len(ev.timers)
	ev.stateMu.Unlock()
	if localTimers != 1 {
		t.Fatalf("local timers after failed reset = %d, want 1", localTimers)
	}
	fake.setCancelErr(nil)
	if err := ev.ResetVirtualState(context.Background()); err != nil {
		t.Fatalf("ResetVirtualState retry: %v", err)
	}
	if len(fake.PendingTimers()) != 0 {
		t.Fatalf("pending after reset = %d, want 0", len(fake.PendingTimers()))
	}
	ev.stateMu.Lock()
	localTimers, currentID := len(ev.timers), ev.currentTimerID
	ev.stateMu.Unlock()
	if localTimers != 0 || currentID != "" {
		t.Fatalf("local state after reset timers=%d current=%q", localTimers, currentID)
	}
	if err := ev.ReconcileVirtualTimers(context.Background()); err != nil {
		t.Fatalf("reconcile after reset: %v", err)
	}
	pending := fake.PendingTimers()
	if len(pending) != 1 {
		t.Fatalf("pending after reconcile = %d, want 1", len(pending))
	}
	if pending[0].IdempotencyKey == old.IdempotencyKey {
		t.Fatalf("post-reset timer reused canceled idempotency key %q", pending[0].IdempotencyKey)
	}
}
