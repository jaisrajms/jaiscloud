package gcp

import (
	"testing"

	"jaiscloud/internal/gateway"
)

// The AWS-only RequestAuthorizer hook must not be implemented by the GCP adapter.
func TestGCPAdapterDoesNotImplementRequestAuthorizer(t *testing.T) {
	if _, ok := any(NewAdapter("proj")).(gateway.RequestAuthorizer); ok {
		t.Fatal("GCPAdapter must not implement gateway.RequestAuthorizer")
	}
}
