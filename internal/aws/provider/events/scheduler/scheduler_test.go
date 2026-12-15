package scheduler

import (
	"context"
	"testing"
	"time"

	"jaiscloud/internal/aws/provider/events/targets"
	"jaiscloud/internal/clock"
)

type captureSchedulerDispatcher struct {
	ch chan targets.Target
}

func (c *captureSchedulerDispatcher) Send(_ context.Context, t targets.Target, _ map[string]any) error {
	c.ch <- t
	return nil
}

func TestScheduledTargetSourceArnIsRuleARN(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	d := &captureSchedulerDispatcher{ch: make(chan targets.Target, 1)}
	s := New(d)
	ruleARN := "arn:aws:events:us-east-1:000000000000:rule/scheduled-rule"
	err := s.Add(ruleARN, "rate(1 minute)",
		HandlerCtx{Region: "us-east-1", AccountID: "000000000000"},
		[]targets.Target{{
			ID:        "t1",
			Arn:       "arn:aws:sqs:us-east-1:000000000000:target",
			SourceArn: "arn:aws:sqs:us-east-1:000000000000:wrong",
		}})
	if err != nil {
		t.Fatalf("Add: %v", err)
	}
	clock.SetGlobalClock(clock.FixedClock{T: base.Add(2 * time.Minute)})
	s.TickNow(context.Background())
	select {
	case got := <-d.ch:
		if got.SourceArn != ruleARN {
			t.Fatalf("scheduled target SourceArn = %q, want rule ARN %q", got.SourceArn, ruleARN)
		}
	case <-time.After(2 * time.Second): //nolint:clock test deadline is real elapsed time
		t.Fatal("timed out waiting for scheduled target delivery")
	}
}
