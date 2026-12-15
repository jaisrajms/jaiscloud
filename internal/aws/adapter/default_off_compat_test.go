package aws

import (
	"net/http"
	"testing"

	"jaiscloud/internal/model"
)

// TestDefaultOffAdapterHasNoAuthPipeline locks the default-off adapter wiring:
// without a signature verifier or IAM enforcement filter the optional auth
// pipeline must stay completely inert.
func TestDefaultOffAdapterHasNoAuthPipeline(t *testing.T) {
	a := NewAdapter(adapterTestCodecs())
	if a.IAMEnforcementEnabled() {
		t.Fatal("IAM enforcement enabled by default")
	}
	if a.authPipelineEnabled() {
		t.Fatal("auth pipeline enabled by default")
	}
	if a.authResolver() != nil {
		t.Fatal("auth resolver wired without validation or enforcement")
	}
	if a.verifier != nil || a.enforcement != nil {
		t.Fatal("verifier or enforcement state initialized by default")
	}

	req := newRouterReq("http://localhost:4566/")
	req.Header.Set("Authorization",
		"AWS4-HMAC-SHA256 Credential=AKIAUNKNOWN/20260101/us-east-1/iam/aws4_request, SignedHeaders=host, Signature=bad")
	nr := &model.NormalizedRequest{
		Service: "iam", Action: "ListUsers", Cloud: model.CloudAWS,
		AccountID: "000000000000", Region: "us-east-1",
	}
	if pe := a.AuthorizeRequest(req, []byte("Action=ListUsers"), nr); pe != nil {
		t.Fatalf("default-off AuthorizeRequest = %+v, want nil", pe)
	}
}

// TestDefaultOffIgnoresHostilePolicies verifies that with enforcement disabled
// an explicit deny policy does not affect authorization and invalid/stale
// signatures are not authenticated.
func TestDefaultOffIgnoresHostilePolicies(t *testing.T) {
	h := newEnforcementHarness(t, false, false)
	if h.adapter.IAMEnforcementEnabled() {
		t.Fatal("harness with enforce=false enabled IAM enforcement")
	}

	_, key, secret := h.createUser(t, "default-off-denied")
	h.putUserPolicy(t, "default-off-denied", "deny-all",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"*","Resource":"*"}]}`)

	body := []byte("Action=ListUsers")
	cases := []struct {
		name   string
		key    string
		secret string
	}{
		{name: "explicit deny all", key: key, secret: secret},
		{name: "wrong secret not verified", key: key, secret: "wrong-secret"},
		{name: "unknown access key not rejected", key: "AKIAUNKNOWN000000001", secret: "secret"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", body,
				tc.key, tc.secret, "iam",
				map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
				[]string{"content-length", "content-type"})
			if _, _, pe := h.execute(t, req, body); pe != nil {
				t.Fatalf("default-off request denied: %+v", pe)
			}
		})
	}

	// SetIAMEnforcement(nil, nil) and SetIAMEnforcement(resolver, nil) must
	// leave enforcement disabled.
	h.adapter.SetIAMEnforcement(h.resolver, nil)
	if h.adapter.IAMEnforcementEnabled() || h.adapter.authPipelineEnabled() {
		t.Fatal("nil enforcement filter enabled the auth pipeline")
	}
}
