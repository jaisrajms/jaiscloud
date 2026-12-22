package conformance_test

import (
	"testing"
	"time"

	"jaiscloud/internal/virtualtime"
)

func TestCrossBasicAttachAndIdleAdvance(t *testing.T) {
	f := newFixture(t, nil)
	c := f.client("p1")
	f.connect(t, c)
	if _, inc := c.Identity(); inc == "" {
		t.Fatal("no incarnation")
	}
	h := f.startRun(t, c, nil)
	defer h.stop()
	res, aerr := f.advance(time.Hour)
	if aerr != nil {
		t.Fatalf("advance: %v", aerr)
	}
	if res.CommittedTime != "2026-12-21T01:00:00.000000000Z" {
		t.Fatalf("committed = %s", res.CommittedTime)
	}
	if !c.CommittedTime().Equal(baseTime.Add(time.Hour)) {
		t.Fatalf("client committed = %v", c.CommittedTime())
	}
	if c.Owner().State() != virtualtime.StateHealthyIdle {
		t.Fatalf("state = %s", c.Owner().State())
	}
}
