package cloudwatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

// alarmEvaluator is a background worker that periodically evaluates metric alarms.
type alarmEvaluator struct {
	p    *Provider
	tick time.Duration

	stateMu sync.Mutex
	wakeMu  sync.Mutex

	// Virtual-time state (nil/empty in default wall-clock mode).
	vt             virtualTimerClient
	guard          *virtualtime.EffectBoundary
	guardDerived   bool
	timers         map[string]virtualTimerState
	currentTimerID string
	nextDue        time.Time
	timerGen       uint64
	handled        map[string]virtualtime.WakeResult
	handledSeq     []string
	changed        chan struct{}
}

// Evaluator returns a workers.Worker that evaluates metric alarms every 30s.
func (p *Provider) Evaluator() *alarmEvaluator {
	return &alarmEvaluator{
		p:       p,
		tick:    30 * time.Second,
		timers:  make(map[string]virtualTimerState),
		handled: make(map[string]virtualtime.WakeResult),
		changed: make(chan struct{}, 1),
	}
}

// Run implements workers.Worker — blocks until ctx is cancelled. In virtual
// mode it returns without creating a wall-clock ticker; evaluation passes run
// only when the authority dispatches a wake to HandleVirtualWake.
func (e *alarmEvaluator) Run(ctx context.Context) {
	if e.virtualClient() != nil {
		return
	}
	t := time.NewTicker(e.effectiveTick())
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-e.changed:
			if e.virtualClient() != nil {
				return
			}
		case <-t.C:
			if e.virtualClient() != nil {
				return
			}
			e.evaluateAll(ctx)
		}
	}
}

// EvaluateAll is the exported entry point for tests that want to trigger
// alarm evaluation synchronously without waiting for the ticker. In virtual
// mode it is a no-op: evaluation passes run only through authority-dispatched
// wakes so direct/admin ticks cannot mutate alarms or fire actions outside a
// tracked slot. Default wall-clock behavior is unchanged.
func (e *alarmEvaluator) EvaluateAll(ctx context.Context) {
	if e.virtualClient() != nil {
		return
	}
	e.evaluateAll(ctx)
}

// TickNow is an alias for EvaluateAll used by the admin tick endpoint and
// deterministic tests. It is a virtual-mode no-op for the same reason.
func (e *alarmEvaluator) TickNow(ctx context.Context) {
	e.EvaluateAll(ctx)
}

func (e *alarmEvaluator) evaluateAll(ctx context.Context) {
	_ = e.evaluateAllAt(ctx, clock.Now())
}

func (e *alarmEvaluator) evaluateAllAt(ctx context.Context, now time.Time) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := e.ensureGuard(ctx, "cloudwatch.AlarmEvaluator.EvaluateAll"); err != nil {
		return err
	}
	entries, err := e.p.resources.List(ctx, "", "", "cloudwatch_alarm", "")
	if err != nil {
		return err
	}
	var errs []error
	for _, entry := range entries {
		var alarm map[string]any
		if err := json.Unmarshal(entry.Data, &alarm); err != nil {
			continue
		}
		if err := e.evaluateAlarmAt(ctx, alarm, entry, entry.Account, entry.Region, now); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (e *alarmEvaluator) evaluateAlarm(ctx context.Context, alarm map[string]any, entry store.ResourceEntry, account, region string) {
	_ = e.evaluateAlarmAt(ctx, alarm, entry, account, region, clock.Now())
}

func (e *alarmEvaluator) evaluateAlarmAt(ctx context.Context, alarm map[string]any, entry store.ResourceEntry, account, region string, now time.Time) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := e.ensureGuard(ctx, "cloudwatch.AlarmEvaluator.evaluateAlarm"); err != nil {
		return err
	}
	name, _ := alarm["AlarmName"].(string)
	ns, _ := alarm["Namespace"].(string)
	metricName, _ := alarm["MetricName"].(string)
	statistic, _ := alarm["Statistic"].(string)
	threshold, _ := alarm["Threshold"].(float64)
	comparison, _ := alarm["ComparisonOperator"].(string)

	periodSecs := 60
	if v, ok := alarm["Period"].(float64); ok && v > 0 {
		periodSecs = int(v)
	}
	evalPeriods := 1
	if v, ok := alarm["EvaluationPeriods"].(float64); ok && v > 0 {
		evalPeriods = int(v)
	}

	if ns == "" || metricName == "" || statistic == "" || comparison == "" {
		return nil
	}

	window := time.Duration(periodSecs*evalPeriods) * time.Second
	startTime := now.Add(-window)

	e.p.mu.Lock()
	dims := extractDimensionsFromAlarm(alarm)
	key := account + "\x00" + ringKey(ns, metricName, dims)
	ring, ok := e.p.metrics[key]
	if !ok {
		e.p.mu.Unlock()
		return e.transitionStateAt(ctx, name, alarm, entry, account, region, "INSUFFICIENT_DATA", now)
	}

	// Collect datapoints within the window.
	var vals []float64
	for _, dp := range ring.points {
		if dp.Timestamp.IsZero() {
			continue
		}
		if !dp.Timestamp.Before(startTime) && !dp.Timestamp.After(now) {
			vals = append(vals, dp.Value)
		}
	}
	e.p.mu.Unlock()

	if len(vals) == 0 {
		return e.transitionStateAt(ctx, name, alarm, entry, account, region, "INSUFFICIENT_DATA", now)
	}

	// Compute the requested statistic.
	stat := computeStat(statistic, vals)

	// Compare to threshold.
	var newState string
	if compareToThreshold(stat, comparison, threshold) {
		newState = "ALARM"
	} else {
		newState = "OK"
	}

	return e.transitionStateAt(ctx, name, alarm, entry, account, region, newState, now)
}

func (e *alarmEvaluator) transitionState(ctx context.Context, name string, alarm map[string]any, entry store.ResourceEntry, account, region, newState string) {
	_ = e.transitionStateAt(ctx, name, alarm, entry, account, region, newState, clock.Now())
}

func (e *alarmEvaluator) transitionStateAt(ctx context.Context, name string, alarm map[string]any, entry store.ResourceEntry, account, region, newState string, now time.Time) error {
	if ctx == nil {
		ctx = context.Background()
	}
	current, _ := alarm["StateValue"].(string)
	if current == newState {
		return nil
	}

	slog.Debug("cloudwatch: alarm state transition", "alarm", name, "old", current, "new", newState)
	now = now.UTC()
	alarm["StateValue"] = newState
	alarm["StateUpdatedTimestamp"] = now.Format(time.RFC3339)

	var reason string
	switch newState {
	case "ALARM":
		reason = "Threshold crossed: metric exceeded threshold"
	case "OK":
		reason = "Threshold not breached"
	case "INSUFFICIENT_DATA":
		reason = "Insufficient data for alarm evaluation"
	}
	alarm["StateReason"] = reason

	data, err := json.Marshal(alarm)
	if err != nil {
		return err
	}
	trackedActions := e.usesTrackedActions()
	if trackedActions {
		// Fail before persisting when configured SNS actions cannot settle
		// synchronously in a tracked virtual-mode wake.
		if err := e.p.validateTrackedAlarmActions(alarm, newState); err != nil {
			return err
		}
	}
	persistErr := e.mutate(ctx, "cloudwatch.AlarmEvaluator.transitionState", func() error {
		if err := e.p.resources.Update(ctx, account, region, store.ResourceEntry{Type: "cloudwatch_alarm", ID: entry.ID, Data: data}); err != nil {
			slog.Warn("cloudwatch: failed to persist alarm state", "alarm", name, "err", err)
			return err
		}
		// Record alarm history entry for this state transition.
		e.p.writeAlarmHistory(ctx, account, region, name, "MetricAlarm", "StateUpdate",
			fmt.Sprintf("Alarm updated from %s to %s", current, newState),
			map[string]any{"version": "1.0", "oldState": map[string]any{"stateValue": current}, "newState": map[string]any{"stateValue": newState, "stateReason": reason}},
			now)
		return nil
	})
	if persistErr != nil {
		return persistErr
	}

	if trackedActions {
		return e.effect(ctx, "cloudwatch.AlarmEvaluator.actions", func() error {
			return e.runBoundedActions(ctx, "alarm-actions", func(deliveryCtx context.Context) error {
				return e.p.fireAlarmActionsSync(deliveryCtx, alarm, newState, now)
			})
		})
	}
	go e.p.fireAlarmActions(ctx, alarm, newState)
	return nil
}

func (e *alarmEvaluator) usesTrackedActions() bool {
	if e.currentBoundary() != nil {
		return true
	}
	e.stateMu.Lock()
	defer e.stateMu.Unlock()
	return e.vt != nil
}

// computeStat computes the requested CloudWatch statistic over a slice of values.
func computeStat(statistic string, vals []float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	switch statistic {
	case "Sum":
		var s float64
		for _, v := range vals {
			s += v
		}
		return s
	case "Average":
		var s float64
		for _, v := range vals {
			s += v
		}
		return s / float64(len(vals))
	case "Maximum":
		m := vals[0]
		for _, v := range vals[1:] {
			if v > m {
				m = v
			}
		}
		return m
	case "Minimum":
		m := vals[0]
		for _, v := range vals[1:] {
			if v < m {
				m = v
			}
		}
		return m
	case "SampleCount":
		return float64(len(vals))
	default:
		return vals[0]
	}
}

// compareToThreshold evaluates stat op threshold.
func compareToThreshold(stat float64, op string, threshold float64) bool {
	switch op {
	case "GreaterThanThreshold":
		return stat > threshold
	case "GreaterThanOrEqualToThreshold":
		return stat >= threshold
	case "LessThanThreshold":
		return stat < threshold
	case "LessThanOrEqualToThreshold":
		return stat <= threshold
	default:
		return false
	}
}

// extractDimensionsFromAlarm extracts the Dimensions map stored in an alarm's params.
func extractDimensionsFromAlarm(alarm map[string]any) map[string]string {
	dims := make(map[string]string)
	for i := 1; ; i++ {
		prefix := "Dimensions.member." + itoa(i) + "."
		k, ok := alarm[prefix+"Name"].(string)
		if !ok || k == "" {
			break
		}
		v, _ := alarm[prefix+"Value"].(string)
		dims[k] = v
	}
	return dims
}

func itoa(n int) string {
	if n < 10 {
		return string(rune('0' + n))
	}
	return string(rune('0'+n/10)) + string(rune('0'+n%10))
}
