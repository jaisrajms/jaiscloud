package iamauth

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	gcauth "jaiscloud/internal/gcp/auth"
	"jaiscloud/internal/gcp/serviceaccount"
	"jaiscloud/internal/store"
)

func TestResolveRESTCredentialValidation(t *testing.T) {
	ctx := context.Background()
	res := store.NewMemoryResourceStore()
	v := gcauth.NewVerifier(res, "proj", "default@example.iam.gserviceaccount.com")
	token := gcauth.MintAccessToken("default@example.iam.gserviceaccount.com", "proj")
	req := httptest.NewRequest(http.MethodGet, "/v1/projects/proj/topics", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	p, c, pe := ResolveRESTCredential(ctx, req, v, true)
	if pe != nil {
		t.Fatalf("valid credential rejected: %+v", pe)
	}
	if !p.Authenticated || !p.Validated || p.Email == "" || c == nil {
		t.Fatalf("unexpected principal: %+v", p)
	}
	// malformed credential fails closed with 401
	req.Header.Set("Authorization", "Bearer not-a-jwt")
	if _, _, pe := ResolveRESTCredential(ctx, req, v, true); pe == nil || pe.HTTPStatus != 401 || pe.Status != "UNAUTHENTICATED" {
		t.Fatalf("malformed credential = %+v, want 401 UNAUTHENTICATED", pe)
	}
	// absent credential is anonymous
	an := httptest.NewRequest(http.MethodGet, "/v1/projects/proj/topics", nil)
	p, c, pe = ResolveRESTCredential(ctx, an, v, true)
	if pe != nil || p.Kind != PrincipalAnonymous || p.Authenticated || c != nil {
		t.Fatalf("anonymous = (%+v,%+v,%+v)", p, c, pe)
	}
	// validation off decodes claims unverified
	p, _, pe = ResolveRESTCredential(ctx, req, nil, false)
	if pe != nil {
		t.Fatalf("validation-off error: %+v", pe)
	}
}

func TestDecodeUnverifiedPrincipal(t *testing.T) {
	raw, _ := json.Marshal(map[string]any{
		"email": "sa@proj.iam.gserviceaccount.com", "project_id": "proj",
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	tok := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none"}`)) + "." + base64.RawURLEncoding.EncodeToString(raw) + "."
	p := decodeUnverifiedPrincipal(tok, "rest")
	if !p.Authenticated || p.Validated || p.Email != "sa@proj.iam.gserviceaccount.com" {
		t.Fatalf("unexpected principal: %+v", p)
	}
	if got := decodeUnverifiedPrincipal("opaque", "rest"); got.Kind != PrincipalAnonymous {
		t.Fatalf("opaque token must resolve anonymous, got %+v", got)
	}
}

func TestPrincipalFromVerifiedServiceAccount(t *testing.T) {
	p := PrincipalFromVerified(&gcauth.VerifiedCredential{Email: "a@proj.iam.gserviceaccount.com", ProjectID: "proj"}, "grpc")
	if p.Kind != PrincipalServiceAccount || p.TokenSource != "grpc" || !p.Validated {
		t.Fatalf("unexpected principal: %+v", p)
	}
	_ = serviceaccount.AccountResourceType
}
