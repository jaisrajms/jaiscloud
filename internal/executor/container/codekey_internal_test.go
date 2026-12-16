package container

import "testing"

func TestCodeKeyFallsBackToFunctionName(t *testing.T) {
	if got := codeKey(Request{FunctionName: "fn"}); got != "fn" {
		t.Fatalf("codeKey = %q, want fn", got)
	}
}

func TestCodeKeyUsesExplicitKey(t *testing.T) {
	if got := codeKey(Request{FunctionName: "fn", CodeKey: "us-central1.fn"}); got != "us-central1.fn" {
		t.Fatalf("codeKey = %q, want us-central1.fn", got)
	}
}

func TestCodeVersionDefaultsToLatest(t *testing.T) {
	if got := codeVersion(Request{}); got != "$LATEST" {
		t.Fatalf("codeVersion = %q, want $LATEST", got)
	}
	if got := codeVersion(Request{CodeVersion: "2"}); got != "2" {
		t.Fatalf("codeVersion = %q, want 2", got)
	}
	if got := warmKey(Request{FunctionName: "fn"}); got != "fn" {
		t.Fatalf("warmKey = %q, want fn", got)
	}
	if got := warmKey(Request{FunctionName: "fn", CodeVersion: "$LATEST"}); got != "fn" {
		t.Fatalf("warmKey latest = %q, want fn", got)
	}
	if got := warmKey(Request{FunctionName: "fn", CodeVersion: "1"}); got != "fn@1" {
		t.Fatalf("warmKey version = %q, want fn@1", got)
	}
	if !matchesWarmKey("fn@1", "fn") || matchesWarmKey("fn2@1", "fn") {
		t.Fatal("matchesWarmKey prefix mismatch")
	}
}
