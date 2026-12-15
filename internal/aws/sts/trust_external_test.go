package sts_test

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	awsauth "jaiscloud/internal/aws/auth"
	"jaiscloud/internal/aws/authz"
	authzpolicy "jaiscloud/internal/aws/authz/policy"
	iamprovider "jaiscloud/internal/aws/provider/iam"
	"jaiscloud/internal/aws/sts"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

const testAccount = "123456789012"

func integrationNR(account, accessKey string, params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "sts",
		AccountID: account,
		Region:    "us-east-1",
		AccessKey: accessKey,
		Params:    params,
		ResourceID: func(resourceType, name string) string {
			switch resourceType {
			case "iam-role":
				return "arn:aws:iam::" + account + ":role/" + name
			case "iam-user":
				return "arn:aws:iam::" + account + ":user/" + name
			case "sts-assumed-role":
				return "arn:aws:sts::" + account + ":assumed-role/" + name
			case "sts-federated-user":
				return "arn:aws:sts::" + account + ":federated-user/" + name
			case "iam-root":
				return "arn:aws:iam::" + account + ":root"
			}
			return name
		},
	}
}

func seedCredential(t *testing.T, rs store.ResourceStore, account, keyID, secret, userName string) {
	t.Helper()
	ctx := context.Background()
	userARN := "arn:aws:iam::" + account + ":user/" + userName
	userRaw, _ := json.Marshal(map[string]any{
		"UserName": userName, "UserID": "AIDA" + userName, "Arn": userARN, "Path": "/",
	})
	if err := rs.Upsert(ctx, account, store.GlobalRegion, store.ResourceEntry{Type: "iam_users", ID: userARN, Data: userRaw}); err != nil {
		t.Fatalf("seed user: %v", err)
	}
	keyRaw, _ := json.Marshal(map[string]any{
		"AccessKeyId": keyID, "SecretAccessKey": secret, "UserName": userName, "Status": "Active",
	})
	if err := rs.Upsert(ctx, account, store.GlobalRegion, store.ResourceEntry{Type: "iam_access_keys", ID: keyID, Data: keyRaw}); err != nil {
		t.Fatalf("seed access key: %v", err)
	}
}

func createRole(t *testing.T, iamP *iamprovider.IAMProvider, account, name, trust string) {
	t.Helper()
	nr := integrationNR(account, "", map[string]any{
		"RoleName": name, "AssumeRolePolicyDocument": trust,
	})
	if _, err := iamP.Routes()["IAM.CreateRole"](context.Background(), nr); err != nil {
		t.Fatalf("CreateRole(%s): %v", name, err)
	}
}

func jwtToken(claims map[string]any) string {
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","typ":"JWT"}`))
	payload, _ := json.Marshal(claims)
	return header + "." + base64.RawURLEncoding.EncodeToString(payload) + ".sig"
}

func TestAssumeRoleTrustPolicyEnforcement(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	resources := store.NewMemoryResourceStore()
	sessions := sts.NewMemorySessionStore()
	iamP := iamprovider.New(resources)
	createRole(t, iamP, testAccount, "allowed-role", `{
		"Version":"2012-10-17",
		"Statement":[{"Effect":"Allow","Principal":{"AWS":"123456789012"},"Action":"sts:AssumeRole"}]
	}`)
	createRole(t, iamP, testAccount, "other-account-role", `{
		"Version":"2012-10-17",
		"Statement":[{"Effect":"Allow","Principal":{"AWS":"999999999999"},"Action":"sts:AssumeRole"}]
	}`)
	createRole(t, iamP, testAccount, "external-id-role", `{
		"Version":"2012-10-17",
		"Statement":[{"Effect":"Allow","Principal":{"AWS":"123456789012"},"Action":"sts:AssumeRole",
			"Condition":{"StringEquals":{"sts:ExternalId":"ext-123"}}}]
	}`)
	createRole(t, iamP, testAccount, "alice-role", `{
		"Version":"2012-10-17",
		"Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:user/alice"},"Action":"sts:AssumeRole"}]
	}`)

	seedCredential(t, resources, testAccount, "AKIAALICE00000000001", "alice-secret", "alice")
	authResolver := awsauth.NewResolver(resources, sessions, testAccount)

	stsP := sts.New(sessions)
	stsP.SetCallerResolver(authResolver)
	stsP.SetTrustPolicyResolver(iamP)
	stsP.SetEnforceTrustPolicies(true)
	routes := stsP.Routes()

	// Account principal allowed.
	resp, err := routes["STS.AssumeRole"](context.Background(), integrationNR(testAccount, "AKIAALICE00000000001", map[string]any{
		"RoleArn":         "arn:aws:iam::123456789012:role/allowed-role",
		"RoleSessionName": "alice-session",
	}))
	if err != nil {
		t.Fatalf("allowed AssumeRole denied: %v", err)
	}
	if resp.Data["Credentials"] == nil {
		t.Fatalf("allowed AssumeRole returned no credentials: %+v", resp.Data)
	}
	if _, ok := sessions.GetSession(resp.Data["Credentials"].(map[string]any)["AccessKeyId"].(string)); !ok {
		t.Fatal("AssumeRole did not persist session")
	}

	// Other account trust denied.
	_, err = routes["STS.AssumeRole"](context.Background(), integrationNR(testAccount, "AKIAALICE00000000001", map[string]any{
		"RoleArn":         "arn:aws:iam::123456789012:role/other-account-role",
		"RoleSessionName": "alice-session",
	}))
	assertAccessDenied(t, err, "other account principal")

	// Alice-specific trust allows alice, denies bob.
	_, err = routes["STS.AssumeRole"](context.Background(), integrationNR(testAccount, "AKIAALICE00000000001", map[string]any{
		"RoleArn":         "arn:aws:iam::123456789012:role/alice-role",
		"RoleSessionName": "alice-session",
	}))
	if err != nil {
		t.Fatalf("alice trust allowed alice but failed: %v", err)
	}
	seedCredential(t, resources, testAccount, "AKIABOB0000000000001", "bob-secret", "bob")
	_, err = routes["STS.AssumeRole"](context.Background(), integrationNR(testAccount, "AKIABOB0000000000001", map[string]any{
		"RoleArn":         "arn:aws:iam::123456789012:role/alice-role",
		"RoleSessionName": "bob-session",
	}))
	assertAccessDenied(t, err, "bob against alice-only trust")

	// ExternalId condition.
	_, err = routes["STS.AssumeRole"](context.Background(), integrationNR(testAccount, "AKIAALICE00000000001", map[string]any{
		"RoleArn":         "arn:aws:iam::123456789012:role/external-id-role",
		"RoleSessionName": "alice-session",
		"ExternalId":      "ext-123",
	}))
	if err != nil {
		t.Fatalf("ExternalId match denied: %v", err)
	}
	_, err = routes["STS.AssumeRole"](context.Background(), integrationNR(testAccount, "AKIAALICE00000000001", map[string]any{
		"RoleArn":         "arn:aws:iam::123456789012:role/external-id-role",
		"RoleSessionName": "alice-session",
		"ExternalId":      "wrong",
	}))
	assertAccessDenied(t, err, "ExternalId mismatch")

	// Unknown role with enforcement enabled is denied.
	_, err = routes["STS.AssumeRole"](context.Background(), integrationNR(testAccount, "AKIAALICE00000000001", map[string]any{
		"RoleArn":         "arn:aws:iam::123456789012:role/missing-role",
		"RoleSessionName": "alice-session",
	}))
	assertAccessDenied(t, err, "missing role")

	// Anonymous caller is denied without a wildcard principal.
	_, err = routes["STS.AssumeRole"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn":         "arn:aws:iam::123456789012:role/allowed-role",
		"RoleSessionName": "anon",
	}))
	assertAccessDenied(t, err, "anonymous caller")

	// Trust enforcement off preserves permissive behavior even for a missing role.
	permissive := sts.New(sessions)
	if _, err := permissive.Routes()["STS.AssumeRole"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn":         "arn:aws:iam::123456789012:role/not-created",
		"RoleSessionName": "perm",
	})); err != nil {
		t.Fatalf("permissive AssumeRole failed: %v", err)
	}
}

func assertAccessDenied(t *testing.T, err error, label string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected AccessDenied error, got nil", label)
	}
	pe, ok := err.(*model.ProviderError)
	if !ok {
		t.Fatalf("%s: expected ProviderError, got %T: %v", label, err, err)
	}
	if pe.Code != "AccessDenied" || pe.HTTPStatus != 403 {
		t.Fatalf("%s: expected AccessDenied/403, got %s/%d: %s", label, pe.Code, pe.HTTPStatus, pe.Message)
	}
}

func assertErrCode(t *testing.T, err error, code string, status int, label string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected %s error, got nil", label, code)
	}
	pe, ok := err.(*model.ProviderError)
	if !ok {
		t.Fatalf("%s: expected ProviderError, got %T: %v", label, err, err)
	}
	if pe.Code != code || (status != 0 && pe.HTTPStatus != status) {
		t.Fatalf("%s: expected %s/%d, got %s/%d: %s", label, code, status, pe.Code, pe.HTTPStatus, pe.Message)
	}
}

func newOIDCTestServer(t *testing.T) (*rsa.PrivateKey, string) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa key: %v", err)
	}
	n := base64.RawURLEncoding.EncodeToString(key.PublicKey.N.Bytes())
	eBytes := big.NewInt(int64(key.PublicKey.E)).Bytes()
	e := base64.RawURLEncoding.EncodeToString(eBytes)
	jwks := map[string]any{"keys": []any{map[string]any{
		"kid": "k1", "kty": "RSA", "alg": "RS256", "use": "sig", "n": n, "e": e,
	}}}
	body, _ := json.Marshal(jwks)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
	t.Cleanup(srv.Close)
	return key, srv.URL
}

func signedJWT(t *testing.T, key *rsa.PrivateKey, kid string, claims map[string]any) string {
	t.Helper()
	headerJSON, _ := json.Marshal(map[string]any{"alg": "RS256", "typ": "JWT", "kid": kid})
	payloadJSON, _ := json.Marshal(claims)
	signingInput := base64.RawURLEncoding.EncodeToString(headerJSON) + "." + base64.RawURLEncoding.EncodeToString(payloadJSON)
	h := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, h[:])
	if err != nil {
		t.Fatalf("sign jwt: %v", err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func TestWebIdentityTrustPolicyEnforcementSecureOIDC(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	resources := store.NewMemoryResourceStore()
	sessions := sts.NewMemorySessionStore()
	iamP := iamprovider.New(resources)
	issuer := "https://token.actions.githubusercontent.com"
	providerARN := "arn:aws:iam::123456789012:oidc-provider/token.actions.githubusercontent.com"
	createRole(t, iamP, testAccount, "web-role", `{
		"Version":"2012-10-17",
		"Statement":[{"Effect":"Allow","Principal":{"Federated":"`+providerARN+`"},"Action":"sts:AssumeRoleWithWebIdentity",
			"Condition":{"StringEquals":{"token.actions.githubusercontent.com:repository":"acme/repo"}}}]
	}`)
	key, jwksURL := newOIDCTestServer(t)
	stsP := sts.NewWithOIDC(sessions, map[string]string{issuer: jwksURL})
	stsP.SetTrustPolicyResolver(iamP)
	stsP.SetEnforceTrustPolicies(true)
	routes := stsP.Routes()

	claims := map[string]any{
		"iss": issuer, "sub": "repo:acme/repo:ref:refs/heads/main",
		"aud": "sts.amazonaws.com", "repository": "acme/repo",
		"exp": fixed.Add(time.Hour).Unix(),
	}
	token := signedJWT(t, key, "k1", claims)
	resp, err := routes["STS.AssumeRoleWithWebIdentity"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn": "arn:aws:iam::123456789012:role/web-role", "RoleSessionName": "github", "WebIdentityToken": token,
	}))
	if err != nil {
		t.Fatalf("verified web identity allowed but failed: %v", err)
	}
	if resp.Data["SubjectFromWebIdentityToken"] != "repo:acme/repo:ref:refs/heads/main" {
		t.Fatalf("SubjectFromWebIdentityToken = %v", resp.Data["SubjectFromWebIdentityToken"])
	}

	// Valid signature but trust condition mismatch -> AccessDenied.
	badRepo := map[string]any{
		"iss": issuer, "sub": "repo:acme/other", "aud": "sts.amazonaws.com",
		"repository": "acme/other", "exp": fixed.Add(time.Hour).Unix(),
	}
	_, err = routes["STS.AssumeRoleWithWebIdentity"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn": "arn:aws:iam::123456789012:role/web-role", "RoleSessionName": "github",
		"WebIdentityToken": signedJWT(t, key, "k1", badRepo),
	}))
	assertAccessDenied(t, err, "web identity mismatched repository")

	// Untrusted issuer / malformed token / missing exp rejected.
	for _, tc := range []struct {
		name  string
		token string
	}{
		{"untrusted issuer", signedJWT(t, key, "k1", map[string]any{
			"iss": "https://evil.example.com", "sub": "x", "exp": fixed.Add(time.Hour).Unix(),
		})},
		{"malformed token", "not.a.jwt"},
		{"missing exp", signedJWT(t, key, "k1", map[string]any{"iss": issuer, "sub": "x", "repository": "acme/repo"})},
	} {
		_, err = routes["STS.AssumeRoleWithWebIdentity"](context.Background(), integrationNR(testAccount, "", map[string]any{
			"RoleArn": "arn:aws:iam::123456789012:role/web-role", "RoleSessionName": "github", "WebIdentityToken": tc.token,
		}))
		assertErrCode(t, err, "InvalidIdentityToken", 400, tc.name)
	}

	// Enforcement without configured OIDC issuers fails closed even for a
	// syntactically valid token.
	unconfigured := sts.New(sessions)
	unconfigured.SetTrustPolicyResolver(iamP)
	unconfigured.SetEnforceTrustPolicies(true)
	unsigned := jwtToken(map[string]any{
		"iss": issuer, "sub": "repo:acme/repo", "repository": "acme/repo", "exp": fixed.Add(time.Hour).Unix(),
	})
	_, err = unconfigured.Routes()["STS.AssumeRoleWithWebIdentity"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn": "arn:aws:iam::123456789012:role/web-role", "RoleSessionName": "github", "WebIdentityToken": unsigned,
	}))
	assertErrCode(t, err, "InvalidIdentityToken", 400, "unconfigured OIDC issuer")
}

func TestWebIdentityTrustDoesNotMatchAudienceAsProvider(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	resources := store.NewMemoryResourceStore()
	sessions := sts.NewMemorySessionStore()
	iamP := iamprovider.New(resources)
	issuer := "https://token.actions.githubusercontent.com"
	createRole(t, iamP, testAccount, "aud-role", `{
		"Version":"2012-10-17",
		"Statement":[{"Effect":"Allow","Principal":{"Federated":"sts.amazonaws.com"},"Action":"sts:AssumeRoleWithWebIdentity"}]
	}`)
	key, jwksURL := newOIDCTestServer(t)
	stsP := sts.NewWithOIDC(sessions, map[string]string{issuer: jwksURL})
	stsP.SetTrustPolicyResolver(iamP)
	stsP.SetEnforceTrustPolicies(true)
	token := signedJWT(t, key, "k1", map[string]any{
		"iss": issuer, "sub": "repo:acme/repo:ref:refs/heads/main",
		"aud": "sts.amazonaws.com", "repository": "acme/repo", "exp": fixed.Add(time.Hour).Unix(),
	})
	_, err := stsP.Routes()["STS.AssumeRoleWithWebIdentity"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn": "arn:aws:iam::123456789012:role/aud-role", "RoleSessionName": "github", "WebIdentityToken": token,
	}))
	assertAccessDenied(t, err, "audience value must not satisfy federated provider principal")
}

func TestSAMLTrustPolicyEnforcementFailClosed(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	resources := store.NewMemoryResourceStore()
	sessions := sts.NewMemorySessionStore()
	iamP := iamprovider.New(resources)
	samlProvider := "arn:aws:iam::123456789012:saml-provider/corp"
	createRole(t, iamP, testAccount, "saml-role", `{
		"Version":"2012-10-17",
		"Statement":[{"Effect":"Allow","Principal":{"Federated":"`+samlProvider+`"},"Action":"sts:AssumeRoleWithSAML"}]
	}`)
	samlXML := `<samlp:Response xmlns:samlp="urn:oasis:names:tc:SAML:2.0:protocol"><Issuer>https://idp.example.com</Issuer><Assertion><Subject><NameID>alice@example.com</NameID></Subject></Assertion></samlp:Response>`
	assertion := base64.StdEncoding.EncodeToString([]byte(samlXML))

	// Default-off behavior remains compatible.
	permissive := sts.New(sessions)
	if _, err := permissive.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn": "arn:aws:iam::123456789012:role/saml-role", "PrincipalArn": samlProvider, "SAMLAssertion": assertion,
	})); err != nil {
		t.Fatalf("default-off SAML failed: %v", err)
	}

	stsP := sts.New(sessions)
	stsP.SetTrustPolicyResolver(iamP)
	stsP.SetEnforceTrustPolicies(true)
	if _, err := stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn": "arn:aws:iam::123456789012:role/saml-role", "PrincipalArn": samlProvider, "SAMLAssertion": assertion,
	})); err == nil {
		t.Fatal("unsigned SAML assertion must be rejected under trust enforcement")
	}
	_, err := stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn": "arn:aws:iam::123456789012:role/saml-role", "SAMLAssertion": assertion,
	}))
	assertAccessDenied(t, err, "SAML missing PrincipalArn")

	// Soft mode logs/evals but does not hard-deny the trust decision.
	stsSoft := sts.New(sessions)
	stsSoft.SetTrustPolicyResolver(iamP)
	stsSoft.SetEnforceTrustPolicies(true)
	stsSoft.SetTrustPolicySoftMode(true)
	if _, err := stsSoft.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn": "arn:aws:iam::123456789012:role/saml-role", "PrincipalArn": samlProvider, "SAMLAssertion": assertion,
	})); err != nil {
		t.Fatalf("soft-mode SAML trust should allow: %v", err)
	}
}

func TestAssumeRoleTrustCompanionActionsAndSoftMode(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	resources := store.NewMemoryResourceStore()
	sessions := sts.NewMemorySessionStore()
	iamP := iamprovider.New(resources)
	createRole(t, iamP, testAccount, "assume-only", `{
		"Version":"2012-10-17",
		"Statement":[{"Effect":"Allow","Principal":{"AWS":"123456789012"},"Action":"sts:AssumeRole"}]
	}`)
	createRole(t, iamP, testAccount, "assume-and-tag", `{
		"Version":"2012-10-17",
		"Statement":[{"Effect":"Allow","Principal":{"AWS":"123456789012"},"Action":["sts:AssumeRole","sts:TagSession","sts:SetSourceIdentity"]}]
	}`)
	createRole(t, iamP, testAccount, "deny-account", `{
		"Version":"2012-10-17",
		"Statement":[{"Effect":"Allow","Principal":{"AWS":"999999999999"},"Action":"sts:AssumeRole"}]
	}`)
	seedCredential(t, resources, testAccount, "AKIAALICE00000000001", "alice-secret", "alice")
	authResolver := awsauth.NewResolver(resources, sessions, testAccount)

	stsP := sts.New(sessions)
	stsP.SetCallerResolver(authResolver)
	stsP.SetTrustPolicyResolver(iamP)
	stsP.SetEnforceTrustPolicies(true)
	routes := stsP.Routes()

	_, err := routes["STS.AssumeRole"](context.Background(), integrationNR(testAccount, "AKIAALICE00000000001", map[string]any{
		"RoleArn": "arn:aws:iam::123456789012:role/assume-only", "RoleSessionName": "s",
		"Tags": []any{map[string]any{"Key": "env", "Value": "prod"}},
	}))
	assertAccessDenied(t, err, "TagSession not allowed by trust")

	_, err = routes["STS.AssumeRole"](context.Background(), integrationNR(testAccount, "AKIAALICE00000000001", map[string]any{
		"RoleArn": "arn:aws:iam::123456789012:role/assume-only", "RoleSessionName": "s",
		"SourceIdentity": "alice",
	}))
	assertAccessDenied(t, err, "SetSourceIdentity not allowed by trust")

	if _, err := routes["STS.AssumeRole"](context.Background(), integrationNR(testAccount, "AKIAALICE00000000001", map[string]any{
		"RoleArn": "arn:aws:iam::123456789012:role/assume-and-tag", "RoleSessionName": "s",
		"SourceIdentity": "alice",
		"Tags":           []any{map[string]any{"Key": "env", "Value": "prod"}},
	})); err != nil {
		t.Fatalf("trust allowing TagSession/SetSourceIdentity denied: %v", err)
	}

	// Soft mode allows role assumption even when trust denies.
	stsSoft := sts.New(sessions)
	stsSoft.SetCallerResolver(authResolver)
	stsSoft.SetTrustPolicyResolver(iamP)
	stsSoft.SetEnforceTrustPolicies(true)
	stsSoft.SetTrustPolicySoftMode(true)
	if _, err := stsSoft.Routes()["STS.AssumeRole"](context.Background(), integrationNR(testAccount, "AKIAALICE00000000001", map[string]any{
		"RoleArn": "arn:aws:iam::123456789012:role/deny-account", "RoleSessionName": "soft",
	})); err != nil {
		t.Fatalf("soft mode trust denial must not hard-deny: %v", err)
	}
}

func TestMFARequestsFailClosed(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	sessions := sts.NewMemorySessionStore()
	stsP := sts.New(sessions)
	routes := stsP.Routes()

	for _, params := range []map[string]any{
		{"DurationSeconds": float64(900), "TokenCode": "123456"},
		{"DurationSeconds": float64(900), "TokenCode": "123456", "SerialNumber": "arn:aws:iam::123456789012:mfa/alice"},
		{"DurationSeconds": float64(900), "SerialNumber": "arn:aws:iam::123456789012:mfa/alice"},
	} {
		_, err := routes["STS.GetSessionToken"](context.Background(), integrationNR(testAccount, "", params))
		assertErrCode(t, err, "ValidationError", 400, "MFA GetSessionToken")
	}
	empty, err := sessions.IsEmpty(context.Background())
	if err != nil || !empty {
		t.Fatalf("failed MFA request persisted a session: empty=%v err=%v", empty, err)
	}
	_, err = routes["STS.AssumeRole"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn": "arn:aws:iam::123456789012:role/r", "RoleSessionName": "s", "TokenCode": "123456",
	}))
	assertErrCode(t, err, "ValidationError", 400, "MFA AssumeRole")
}

func TestAssumeRoleSessionCredentialAuthorizationIntegration(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	resources := store.NewMemoryResourceStore()
	sessions := sts.NewMemorySessionStore()
	iamP := iamprovider.New(resources)
	createRole(t, iamP, testAccount, "AppRole", `{
		"Version":"2012-10-17",
		"Statement":[{"Effect":"Allow","Principal":{"AWS":"123456789012"},"Action":"sts:AssumeRole"}]
	}`)
	roleArn := "arn:aws:iam::123456789012:role/AppRole"
	if _, err := iamP.Routes()["IAM.PutRolePolicy"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleName": "AppRole", "PolicyName": "read-bucket",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*"}]}`,
	})); err != nil {
		t.Fatalf("PutRolePolicy: %v", err)
	}
	seedCredential(t, resources, testAccount, "AKIAALICE00000000001", "alice-secret", "alice")
	authResolver := awsauth.NewResolver(resources, sessions, testAccount)

	stsP := sts.New(sessions)
	stsP.SetCallerResolver(authResolver)
	stsP.SetTrustPolicyResolver(iamP)
	stsP.SetEnforceTrustPolicies(true)
	resp, err := stsP.Routes()["STS.AssumeRole"](context.Background(), integrationNR(testAccount, "AKIAALICE00000000001", map[string]any{
		"RoleArn": roleArn, "RoleSessionName": "target",
	}))
	if err != nil {
		t.Fatalf("AssumeRole: %v", err)
	}
	creds := resp.Data["Credentials"].(map[string]any)
	cred, rerr := authResolver.Resolve(context.Background(), creds["AccessKeyId"].(string), creds["SessionToken"].(string))
	if rerr != nil {
		t.Fatalf("Resolve session credential: %+v", rerr)
	}
	if cred.Kind != awsauth.PrincipalAssumedRole || cred.ARN != "arn:aws:sts::123456789012:assumed-role/AppRole/target" || cred.RoleARN != roleArn {
		t.Fatalf("session credential = %+v", cred)
	}
	identities, err := iamP.CollectIdentityPolicies(context.Background(), testAccount, roleArn)
	if err != nil {
		t.Fatalf("CollectIdentityPolicies: %v", err)
	}
	req := authz.Request{
		Service: "s3", Action: "GetObject", Method: "GET", Path: "/bucket/key",
		Headers: http.Header{}, Params: map[string]any{"_bucket": "bucket", "_key": "key"},
		Region: "us-east-1", AccountID: testAccount,
	}
	resolver, err := authz.NewResolver(nil)
	if err != nil {
		t.Fatal(err)
	}
	res := resolver.Resolve(req)
	if len(res.Actions) == 0 || res.Actions[0].Action != "s3:GetObject" || res.Actions[0].Resource != "arn:aws:s3:::bucket/key" {
		t.Fatalf("resolved actions = %+v", res.Actions)
	}
	conditionCtx, err := authz.BuildConditionContext(req, authz.ConditionOptions{
		Action: "s3:GetObject", Principal: awsauth.PrincipalFromCredential(&cred),
	})
	if err != nil {
		t.Fatal(err)
	}
	if cv, ok := conditionCtx.Get("aws:PrincipalArn"); !ok || cv.Values[0] != roleArn {
		t.Fatalf("aws:PrincipalArn = %+v, ok=%v; want role ARN", cv, ok)
	}
	eval := &authzpolicy.Evaluator{}
	d := eval.Evaluate(authzpolicy.EvaluationInput{
		Request: authzpolicy.Request{
			Action: res.Actions[0].Action, Resource: res.Actions[0].Resource,
			Principal: awsauth.PrincipalFromCredential(&cred).ToPolicyContext(), Context: conditionCtx,
		},
		Identity: identities,
	})
	if !d.Allowed {
		t.Fatalf("allowed target call denied: %+v", d)
	}
	d = eval.Evaluate(authzpolicy.EvaluationInput{
		Request: authzpolicy.Request{
			Action: "s3:PutObject", Resource: res.Actions[0].Resource,
			Principal: awsauth.PrincipalFromCredential(&cred).ToPolicyContext(), Context: conditionCtx,
		},
		Identity: identities,
	})
	if d.Allowed {
		t.Fatalf("denied target call allowed: %+v", d)
	}
}
