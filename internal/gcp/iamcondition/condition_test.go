package iamcondition

import (
	"strings"
	"testing"
	"time"
)

func evalOK(t *testing.T, expression string, env Env) bool {
	t.Helper()
	got, err := Evaluate(expression, env)
	if err != nil {
		t.Fatalf("Evaluate(%q) error: %v", expression, err)
	}
	return got
}

func TestEvaluateProfile(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	env := Env{Now: now, Resource: Resource{Service: "storage", Type: "bucket", Name: "projects/_/buckets/bkt", Attributes: map[string]string{"bucket": "bkt"}}}
	cases := []struct {
		expr string
		want bool
	}{
		{`resource.service == "storage"`, true},
		{`resource.service != "pubsub"`, true},
		{`resource.type == "bucket"`, true},
		{`resource.name.startsWith("projects/_/buckets/")`, true},
		{`resource.name.endsWith("/bkt")`, true},
		{`startsWith(resource.name, "projects/")`, true},
		{`endsWith(resource.name, "nope")`, false},
		{`resource.bucket == "bkt"`, true},
		{`resource.service == "storage" && resource.type == "bucket"`, true},
		{`resource.service == "pubsub" || resource.type == "bucket"`, true},
		{`!(resource.service == "pubsub")`, true},
		{`request.time < timestamp("2027-01-01T00:00:00Z")`, true},
		{`request.time >= timestamp("2026-12-15T12:00:00Z")`, true},
		{`request.time > timestamp("2026-12-15T12:00:00Z")`, false},
		{`request.time < timestamp("2026-12-15T12:00:00Z") || resource.type == "bucket"`, true},
		{`true && !false`, true},
		{`resource.name == "projects/_/buckets/\"x\""`, false},
		{`resource.name != "a\\b"`, true},
	}
	for _, tc := range cases {
		if got := evalOK(t, tc.expr, env); got != tc.want {
			t.Errorf("%s = %v, want %v", tc.expr, got, tc.want)
		}
	}
	// missing service-supplied resource attribute fails closed
	if got, err := Evaluate(`resource.region == "us"`, env); err == nil || got {
		t.Fatalf("missing attribute = (%v,%v), want error+fail closed", got, err)
	}
}

func TestValidateRejectsUnsupportedConstructs(t *testing.T) {
	bad := []string{
		"",
		"resource.service =",
		"resource.service = \"storage\"",
		"resource.service == storage",
		"foo.bar == \"x\"",
		"request.other == \"x\"",
		`request.time < timestamp("not-a-time")`,
		`timestamp(123)`,
		`resource.name.matches(".*")`,
		`resource.name.startsWith()`,
		`has(resource.name)`,
		`resource.name.contains("x")`,
		`resource.service == "storage" &&`,
		`(resource.service == "storage"`,
		strings.Repeat(`resource.service == "storage" && `, 70) + `true`,
		`resource.name == "unterminated`,
		`resource.name == "bad\qescape"`,
		`resource.name == "x" garbage`,
	}
	for _, expr := range bad {
		if err := Validate(expr); err == nil {
			t.Errorf("Validate(%q) = nil, want error", expr)
		}
	}
	if err := Validate(`resource.service == "storage" && (request.time < timestamp("2027-01-01T00:00:00Z") || !resource.name.endsWith(".txt"))`); err != nil {
		t.Fatalf("valid composite expression rejected: %v", err)
	}
}

func TestCacheAndDeterminism(t *testing.T) {
	env := Env{Now: time.Unix(100, 0).UTC(), Resource: Resource{Service: "pubsub", Type: "topic", Name: "projects/p/topics/t"}}
	for i := 0; i < 1100; i++ {
		if ok, err := Evaluate(`resource.service == "pubsub"`, env); err != nil || !ok {
			t.Fatalf("cache evaluation failed: %v %v", ok, err)
		}
	}
}
