package gcp

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"jaiscloud/internal/gateway"
	"jaiscloud/internal/model"
)

// GCPAdapter satisfies the optional gateway RequestAuthorizer capability, but
// the default (unconfigured) authorizer is an explicit no-op so flags-off wire
// behavior is unchanged.
func TestGCPAdapterRequestAuthorizerIsOptInNoOp(t *testing.T) {
	adapter, ok := any(NewAdapter("proj")).(gateway.RequestAuthorizer)
	if !ok {
		t.Fatal("GCPAdapter must implement gateway.RequestAuthorizer for opt-in enforcement")
	}
	req := httptest.NewRequest(http.MethodGet, "/storage/v1/b", nil)
	nr := &model.NormalizedRequest{Service: "storage", Action: "BucketsList"}
	if pe := adapter.AuthorizeRequest(req, nil, nr); pe != nil {
		t.Fatalf("default authorizer must be a no-op, got %+v", pe)
	}
	status, headers, body := adapter.DecorateAuthorizationError(nr, &model.ProviderError{}, 418, http.Header{"X-Test": {"1"}}, []byte("body"))
	if status != 418 || headers.Get("X-Test") != "1" || string(body) != "body" {
		t.Fatal("default DecorateAuthorizationError must pass response through unchanged")
	}
}
