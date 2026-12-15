package azure

import (
	"testing"

	"jaiscloud/internal/gateway"
)

// The AWS-only RequestAuthorizer hook must not be implemented by the Azure adapter.
func TestAzureAdapterDoesNotImplementRequestAuthorizer(t *testing.T) {
	if _, ok := any(New()).(gateway.RequestAuthorizer); ok {
		t.Fatal("AzureAdapter must not implement gateway.RequestAuthorizer")
	}
}
