package iamauth

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	gcauth "jaiscloud/internal/gcp/auth"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func testRESTAuthorizer(t *testing.T, mode Mode, token string) (*RESTServerAuthorizer, *store.MemoryResourceStore, *Registry) {
	t.Helper()
	res := store.NewMemoryResourceStore()
	reg := NewRegistry()
	reg.Register(NewTableAdapter("pubsub", map[string]TableSpec{
		"TopicPublish": {
			Operation: Operation{Permissions: []string{"pubsub.topics.publish"}, ResourceType: "topic"},
			Resource: func(_ context.Context, _ *AdapterEnv, nr *model.NormalizedRequest) (Resource, error) {
				p := ProjectOf(nr, nil)
				topic := StringParam(nr, "name")
				return PolicyResource("pubsub", "topic", "projects/"+p+"/topics/"+topic, p, PolicyTypeTopic, topic), nil
			},
		},
		"TopicList": {
			Operation: Operation{Permissions: []string{"pubsub.topics.list"}, ResourceType: "project"},
			Resource: func(_ context.Context, _ *AdapterEnv, nr *model.NormalizedRequest) (Resource, error) {
				return ProjectResource("pubsub", ProjectOf(nr, nil)), nil
			},
		},
		"KnownUnmappedOp": {
			Operation: Operation{KnownUnmapped: true, Reason: "out of scope"},
		},
	}))
	// Provide a second adapter that returns a resolver error to test fail-closed.
	svc := NewAuthorizationService(mode, res, reg, nil)
	v := gcauth.NewVerifier(res, "proj", "default@example.iam.gserviceaccount.com")
	a := NewRESTServerAuthorizer(RESTOptions{Service: svc, Registry: reg, Verifier: v, Mode: mode, Env: &AdapterEnv{Resources: res, DefaultProject: "proj"}, DefaultProject: "proj", DefaultServiceAccount: "default@example.iam.gserviceaccount.com"})
	return a, res, reg
}

func TestRESTAuthorizerDefaultOffAndNoAuth(t *testing.T) {
	a, _, _ := testRESTAuthorizer(t, Mode{}, "")
	req := httptest.NewRequest(http.MethodGet, "/v1/projects/proj/topics", nil)
	nr := &model.NormalizedRequest{Service: "pubsub", Action: "TopicList"}
	if pe := a.AuthorizeRequest(req, nil, nr); pe != nil {
		t.Fatalf("inactive authorizer denied: %+v", pe)
	}
	// no-auth path bypasses even when validation active
	va, _, _ := testRESTAuthorizer(t, Mode{ValidateCredentials: true}, "")
	req = httptest.NewRequest(http.MethodPost, "/token", nil)
	if pe := va.AuthorizeRequest(req, nil, nr); pe != nil {
		t.Fatalf("no-auth path denied: %+v", pe)
	}
}

func TestRESTAuthorizerValidationOnlyAndMalformed(t *testing.T) {
	a, _, _ := testRESTAuthorizer(t, Mode{ValidateCredentials: true}, "")
	req := httptest.NewRequest(http.MethodGet, "/v1/projects/proj/topics", nil)
	req.Header.Set("Authorization", "Bearer not-a-jwt")
	nr := &model.NormalizedRequest{Service: "pubsub", Action: "TopicList", Params: map[string]any{"project": "proj"}}
	pe := a.AuthorizeRequest(req, nil, nr)
	if pe == nil || pe.HTTPStatus != 401 || pe.Status != "UNAUTHENTICATED" {
		t.Fatalf("malformed credential = %+v, want 401 UNAUTHENTICATED", pe)
	}
	// validation-only with a valid signed token does not evaluate policies.
	valid := gcauth.MintAccessToken("default@example.iam.gserviceaccount.com", "proj")
	req2 := httptest.NewRequest(http.MethodPost, "/v1/projects/proj/topics/t:publish", nil)
	req2.Header.Set("Authorization", "Bearer "+valid)
	nr2 := &model.NormalizedRequest{Service: "pubsub", Action: "TopicPublish", Params: map[string]any{"project": "proj", "name": "t"}}
	if pe := a.AuthorizeRequest(req2, nil, nr2); pe != nil {
		t.Fatalf("validate-only evaluated policy or rejected valid token: %+v", pe)
	}
}

func TestRESTAuthorizerEnforcementAllowDenyUnmapped(t *testing.T) {
	a, res, _ := testRESTAuthorizer(t, Mode{Enforcement: true}, "")
	// Seed project policy allowing owner for default SA.
	putPolicy(t, res, "proj", ProjectPolicyType, "proj", []any{binding("roles/owner", "serviceAccount:default@example.iam.gserviceaccount.com")})
	req := httptest.NewRequest(http.MethodPost, "/v1/projects/proj/topics/t:publish", nil)
	req.Header.Set("Authorization", "Bearer "+gcauth.MintAccessToken("default@example.iam.gserviceaccount.com", "proj"))
	nr := &model.NormalizedRequest{Service: "pubsub", Action: "TopicPublish", Params: map[string]any{"project": "proj", "name": "t"}}
	if pe := a.AuthorizeRequest(req, nil, nr); pe != nil {
		t.Fatalf("allow denied: %+v", pe)
	}
	// Anonymous is denied with canonical 403.
	reqDeny := httptest.NewRequest(http.MethodPost, "/v1/projects/proj/topics/t:publish", nil)
	nrDeny := &model.NormalizedRequest{Service: "pubsub", Action: "TopicPublish", Params: map[string]any{"project": "proj", "name": "t"}}
	pe := a.AuthorizeRequest(reqDeny, nil, nrDeny)
	if pe == nil || pe.HTTPStatus != 403 || pe.Status != "PERMISSION_DENIED" {
		t.Fatalf("anonymous deny = %+v", pe)
	}
	// Unknown service/action fails closed.
	reqU := httptest.NewRequest(http.MethodGet, "/v1/projects/proj/unknown", nil)
	nrU := &model.NormalizedRequest{Service: "unknown", Action: "Thing"}
	pe = a.AuthorizeRequest(reqU, nil, nrU)
	if pe == nil || pe.Status != "FAILED_PRECONDITION" {
		t.Fatalf("unknown mapping = %+v, want FAILED_PRECONDITION fail-closed", pe)
	}
	// known-unmapped fails closed FAILED_PRECONDITION.
	reqK := httptest.NewRequest(http.MethodGet, "/v1/projects/proj/known", nil)
	nrK := &model.NormalizedRequest{Service: "pubsub", Action: "KnownUnmappedOp", Params: map[string]any{"project": "proj"}}
	pe = a.AuthorizeRequest(reqK, nil, nrK)
	if pe == nil || pe.Status != "FAILED_PRECONDITION" {
		t.Fatalf("known-unmapped = %+v, want FAILED_PRECONDITION", pe)
	}
}

func TestRESTAuthorizerSoftModeAndAuthHard(t *testing.T) {
	a, _, _ := testRESTAuthorizer(t, Mode{Enforcement: true, SoftMode: true}, "")
	req := httptest.NewRequest(http.MethodPost, "/v1/projects/proj/topics/t:publish", nil)
	nr := &model.NormalizedRequest{Service: "pubsub", Action: "TopicPublish", Params: map[string]any{"project": "proj", "name": "t"}}
	if pe := a.AuthorizeRequest(req, nil, nr); pe != nil {
		t.Fatalf("soft-mode policy denial returned error: %+v", pe)
	}
	ac := AuthContextFromNormalized(nr)
	if ac == nil || !ac.PolicyDenied {
		t.Fatalf("soft mode did not mark policyDenied: %+v", ac)
	}
	va, _, _ := testRESTAuthorizer(t, Mode{ValidateCredentials: true, Enforcement: true, SoftMode: true}, "")
	reqBad := httptest.NewRequest(http.MethodPost, "/v1/projects/proj/topics/t:publish", nil)
	reqBad.Header.Set("Authorization", "Bearer bad")
	if pe := va.AuthorizeRequest(reqBad, nil, nr); pe == nil || pe.HTTPStatus != 401 {
		t.Fatalf("soft mode softened auth failure: %+v", pe)
	}
}
