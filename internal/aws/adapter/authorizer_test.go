package aws

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"jaiscloud/internal/gateway"
	"jaiscloud/internal/model"
)

// Compile-time proof the AWS adapter exposes the optional gateway capability.
var _ gateway.RequestAuthorizer = (*AWSAdapter)(nil)

func TestAWSAdapterAuthorizeRequestNoop(t *testing.T) {
	a := NewAdapter(nil)
	req := httptest.NewRequest(http.MethodGet, "http://localhost:4566/", nil)
	nr := &model.NormalizedRequest{Service: "s3", Action: "ListBuckets"}
	if pe := a.AuthorizeRequest(req, []byte("body"), nr); pe != nil {
		t.Fatalf("AuthorizeRequest = %+v, want nil no-op", pe)
	}
	status, headers, body := a.DecorateAuthorizationError(nr, nil, http.StatusTeapot, http.Header{"X-Test": {"1"}}, []byte("hi"))
	if status != http.StatusTeapot || headers.Get("X-Test") != "1" || string(body) != "hi" {
		t.Fatalf("DecorateAuthorizationError mutated response: status=%d headers=%v body=%q", status, headers, body)
	}
}
