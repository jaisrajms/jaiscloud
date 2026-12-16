package auth

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/serviceaccount"
	"jaiscloud/internal/store"
)

func testStore(t *testing.T) *store.MemoryResourceStore {
	t.Helper()
	return store.NewMemoryResourceStore()
}

func putAccount(t *testing.T, s *store.MemoryResourceStore, project, email string, disabled bool) {
	t.Helper()
	raw, _ := json.Marshal(map[string]any{"email": email, "projectId": project, "disabled": disabled})
	if err := s.Upsert(context.Background(), project, store.GlobalRegion, store.ResourceEntry{
		Type: serviceaccount.AccountResourceType, ID: email, Data: raw,
	}); err != nil {
		t.Fatal(err)
	}
}

func TestVerifyAccessTokenHS256(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	email := "sa@proj.iam.gserviceaccount.com"
	putAccount(t, s, "proj", email, false)
	v := NewVerifier(s, "proj", "default@example.iam.gserviceaccount.com")

	valid := MintAccessToken(email, "proj")
	cred, err := v.VerifyAccessToken(ctx, valid)
	if err != nil {
		t.Fatalf("valid token rejected: %v", err)
	}
	if cred.Email != email || cred.ProjectID != "proj" || cred.Algorithm != "HS256" {
		t.Fatalf("unexpected credential: %+v", cred)
	}

	if _, err := v.VerifyAccessToken(ctx, valid+"x"); err == nil {
		t.Fatal("tampered signature accepted")
	}
	if _, err := v.VerifyAccessToken(ctx, "opaque"); err == nil {
		t.Fatal("opaque token accepted")
	}
	none := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","typ":"JWT"}`)) + "." +
		base64.RawURLEncoding.EncodeToString([]byte(`{"email":"x@y","project_id":"proj","exp":9999999999}`)) + "."
	if _, err := v.VerifyAccessToken(ctx, none); err == nil {
		t.Fatal("alg:none accepted")
	}

	// Missing required claims.
	missing := signJWTForTest(t, map[string]any{"email": email, "exp": clock.RealNow().Add(time.Hour).Unix()})
	if _, err := v.VerifyAccessToken(ctx, missing); err == nil {
		t.Fatal("token without project_id accepted")
	}
	// Expired.
	expired := signJWTForTest(t, map[string]any{"email": email, "project_id": "proj", "exp": clock.RealNow().Add(-time.Hour).Unix()})
	if _, err := v.VerifyAccessToken(ctx, expired); err == nil {
		t.Fatal("expired token accepted")
	}
	// Disabled account.
	putAccount(t, s, "proj", email, true)
	if _, err := v.VerifyAccessToken(ctx, valid); err == nil {
		t.Fatal("token for disabled account accepted")
	}
}

func signJWTForTest(t *testing.T, claims map[string]any) string {
	t.Helper()
	// MintAccessToken signs the emulator secret; re-sign an arbitrary payload
	// with the same primitive by constructing it directly here.
	hdr := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))
	raw, _ := json.Marshal(claims)
	payload := hdr + "." + base64.RawURLEncoding.EncodeToString(raw)
	// Reuse HMAC via hmac/sha256 from the production implementation semantics.
	return payload + "." + base64.RawURLEncoding.EncodeToString(hmacSHA256([]byte(emulatorJWTSecret), []byte(payload)))
}

func hmacSHA256(key, data []byte) []byte {
	return hmacSum(key, data)
}

func TestVerifyAccessTokenRS256(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	email := "signer@proj.iam.gserviceaccount.com"
	putAccount(t, s, "proj", email, false)
	k, err := serviceaccount.CreateKey(ctx, s, "proj", email)
	if err != nil {
		t.Fatal(err)
	}
	priv, err := k.PrivDER()
	if err != nil {
		t.Fatal(err)
	}
	claims := map[string]any{
		"email": email, "sub": email, "project_id": "proj",
		"iat": clock.RealNow().Unix(), "exp": clock.RealNow().Add(time.Hour).Unix(),
	}
	token, err := serviceaccount.SignClaims(priv, k.KeyID, claims)
	if err != nil {
		t.Fatal(err)
	}
	v := NewVerifier(s, "proj", "")
	cred, err := v.VerifyAccessToken(ctx, token)
	if err != nil {
		t.Fatalf("RS256 token rejected: %v", err)
	}
	if cred.Email != email || cred.KeyID != k.KeyID {
		t.Fatalf("unexpected credential: %+v", cred)
	}

	// Disabled key rejects.
	k.Disabled = true
	raw, _ := json.Marshal(k)
	if err := s.Upsert(ctx, "proj", store.GlobalRegion, store.ResourceEntry{Type: serviceaccount.ResourceType, ID: k.KeyID, Data: raw}); err != nil {
		t.Fatal(err)
	}
	if _, err := v.VerifyAccessToken(ctx, token); err == nil {
		t.Fatal("disabled key accepted")
	}

	// Wrong key / unknown account.
	otherKey, err := serviceaccount.CreateKey(ctx, s, "other", "other@other.iam.gserviceaccount.com")
	if err != nil {
		t.Fatal(err)
	}
	otherPriv, _ := otherKey.PrivDER()
	bad, _ := serviceaccount.SignClaims(otherPriv, otherKey.KeyID, claims)
	if _, err := v.VerifyAccessToken(ctx, bad); err == nil {
		t.Fatal("wrong key accepted")
	}

	// Deleted account.
	del, _ := json.Marshal(map[string]any{"email": email})
	_ = s.Upsert(ctx, "proj", store.GlobalRegion, store.ResourceEntry{Type: serviceaccount.DeletedAccountResourceType, ID: email, Data: del})
	if _, err := v.VerifyAccessToken(ctx, token); err == nil {
		t.Fatal("token for deleted account accepted")
	}
}

func TestVerifyAssertion(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	email := "assert@proj.iam.gserviceaccount.com"
	putAccount(t, s, "proj", email, false)
	k, err := serviceaccount.CreateKey(ctx, s, "proj", email)
	if err != nil {
		t.Fatal(err)
	}
	priv, _ := k.PrivDER()
	signAssertion := func(claims map[string]any) string {
		t.Helper()
		tok, err := serviceaccount.SignClaims(priv, k.KeyID, claims)
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}
	validClaims := map[string]any{
		"iss": email, "sub": email, "project_id": "proj",
		"aud":   "https://oauth2.googleapis.com/token",
		"scope": "https://www.googleapis.com/auth/cloud-platform",
		"iat":   clock.RealNow().Unix(), "exp": clock.RealNow().Add(time.Hour).Unix(),
	}
	v := NewVerifier(s, "proj", "")
	got, err := v.VerifyAssertion(ctx, signAssertion(validClaims))
	if err != nil {
		t.Fatalf("valid assertion rejected: %v", err)
	}
	if got.Email != email || got.ProjectID != "proj" || len(got.Scopes) != 1 {
		t.Fatalf("unexpected claims: %+v", got)
	}

	badAud := map[string]any{"iss": email, "aud": "https://evil.example/token", "iat": clock.RealNow().Unix(), "exp": clock.RealNow().Add(time.Hour).Unix()}
	if _, err := v.VerifyAssertion(ctx, signAssertion(badAud)); err == nil {
		t.Fatal("bad audience accepted")
	}
	expired := map[string]any{"iss": email, "aud": "https://oauth2.googleapis.com/token", "iat": clock.RealNow().Add(-2 * time.Hour).Unix(), "exp": clock.RealNow().Add(-time.Hour).Unix()}
	if _, err := v.VerifyAssertion(ctx, signAssertion(expired)); err == nil {
		t.Fatal("expired assertion accepted")
	}
	// Wrong key: another account's key.
	otherEmail := "other@proj.iam.gserviceaccount.com"
	putAccount(t, s, "proj", otherEmail, false)
	ok2, err := serviceaccount.CreateKey(ctx, s, "proj", otherEmail)
	if err != nil {
		t.Fatal(err)
	}
	priv2, _ := ok2.PrivDER()
	forged, _ := serviceaccount.SignClaims(priv2, ok2.KeyID, map[string]any{
		"iss": email, "aud": "https://oauth2.googleapis.com/token",
		"iat": clock.RealNow().Unix(), "exp": clock.RealNow().Add(time.Hour).Unix(),
	})
	if _, err := v.VerifyAssertion(ctx, forged); err == nil {
		t.Fatal("forged assertion accepted")
	}
	// Missing audience.
	if _, err := v.VerifyAssertion(ctx, signAssertion(map[string]any{"iss": email, "iat": clock.RealNow().Unix(), "exp": clock.RealNow().Add(time.Hour).Unix()})); err == nil {
		t.Fatal("assertion without audience accepted")
	}
	_ = strings.TrimSpace("")
}

func TestServiceValidationAssertionAndExchange(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	email := "svc@proj.iam.gserviceaccount.com"
	putAccount(t, s, "proj", email, false)
	k, err := serviceaccount.CreateKey(ctx, s, "proj", email)
	if err != nil {
		t.Fatal(err)
	}
	priv, _ := k.PrivDER()
	assertionText, err := serviceaccount.SignClaims(priv, k.KeyID, map[string]any{
		"iss": email, "sub": email, "project_id": "proj",
		"aud": "https://oauth2.googleapis.com/token",
		"iat": clock.RealNow().Unix(), "exp": clock.RealNow().Add(time.Hour).Unix(),
	})
	if err != nil {
		t.Fatal(err)
	}
	svc := NewService(Config{ProjectID: "proj", ServiceAccount: "default@example.iam.gserviceaccount.com"})
	svc.SetVerifier(NewVerifier(s, "proj", "default@example.iam.gserviceaccount.com"))
	r := newRouter(svc)
	rec := postForm(t, r, "/token", urlValues("grant_type", GrantTypeJWTBearer, "assertion", assertionText))
	if rec.Code != 200 {
		t.Fatalf("verified assertion exchange failed: %d %s", rec.Code, rec.Body.String())
	}
	// Tampered assertion rejected when validation is on.
	rec = postForm(t, r, "/token", urlValues("grant_type", GrantTypeJWTBearer, "assertion", assertionText+"x"))
	if rec.Code != 400 {
		t.Fatalf("tampered assertion accepted: %d %s", rec.Code, rec.Body.String())
	}
	// Default-off remains permissive for structurally valid assertions.
	off := NewService(Config{ProjectID: "proj", ServiceAccount: "default@example.iam.gserviceaccount.com"})
	permissive := assertion(t, map[string]any{"iss": email, "exp": clock.RealNow().Add(time.Hour).Unix()})
	rec = postForm(t, newRouter(off), "/token", urlValues("grant_type", GrantTypeJWTBearer, "assertion", permissive))
	if rec.Code != 200 {
		t.Fatalf("default-off assertion failed: %d %s", rec.Code, rec.Body.String())
	}
	_ = ctx
}

func TestCredentialLifecycleHardening(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	email := "lifecycle@proj.iam.gserviceaccount.com"
	putAccount(t, s, "proj", email, false)
	k, err := serviceaccount.CreateKey(ctx, s, "proj", email)
	if err != nil {
		t.Fatal(err)
	}
	priv, _ := k.PrivDER()
	v := NewVerifier(s, "proj", "")
	sign := func() string {
		t.Helper()
		tok, err := serviceaccount.SignClaims(priv, k.KeyID, map[string]any{
			"email": email, "sub": email, "project_id": "proj",
			"iat": clock.RealNow().Unix(), "exp": clock.RealNow().Add(time.Hour).Unix(),
		})
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}
	token := sign()
	if _, err := v.VerifyAccessToken(ctx, token); err != nil {
		t.Fatalf("initial token rejected: %v", err)
	}
	// Disable account -> reject; re-enable -> accept again.
	putAccount(t, s, "proj", email, true)
	if _, err := v.VerifyAccessToken(ctx, token); err == nil {
		t.Fatal("disabled account token accepted")
	}
	putAccount(t, s, "proj", email, false)
	if _, err := v.VerifyAccessToken(ctx, token); err != nil {
		t.Fatalf("re-enabled account token rejected: %v", err)
	}
	// Key delete -> reject; new key rotation issues a fresh token; old token stays invalid.
	if err := s.Delete(ctx, "proj", store.GlobalRegion, serviceaccount.ResourceType, k.KeyID); err != nil {
		t.Fatal(err)
	}
	if _, err := v.VerifyAccessToken(ctx, token); err == nil {
		t.Fatal("token signed by deleted key accepted")
	}
	k2, err := serviceaccount.CreateKey(ctx, s, "proj", email)
	if err != nil {
		t.Fatal(err)
	}
	priv2, _ := k2.PrivDER()
	token2, err := serviceaccount.SignClaims(priv2, k2.KeyID, map[string]any{
		"email": email, "sub": email, "project_id": "proj",
		"iat": clock.RealNow().Unix(), "exp": clock.RealNow().Add(time.Hour).Unix(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := v.VerifyAccessToken(ctx, token2); err != nil {
		t.Fatalf("rotated key token rejected: %v", err)
	}
	// Delete + recreate account under same email invalidates the old key/token.
	tomb, _ := json.Marshal(map[string]any{"email": email})
	_ = s.Upsert(ctx, "proj", store.GlobalRegion, store.ResourceEntry{Type: serviceaccount.DeletedAccountResourceType, ID: email, Data: tomb})
	_ = s.Delete(ctx, "proj", store.GlobalRegion, serviceaccount.AccountResourceType, email)
	if _, err := v.VerifyAccessToken(ctx, token2); err == nil {
		t.Fatal("deleted account token accepted")
	}
	// Undelete: old key removed by account deletion is not resurrected; new tokens work.
	_ = s.Delete(ctx, "proj", store.GlobalRegion, serviceaccount.DeletedAccountResourceType, email)
	if _, err := v.VerifyAccessToken(ctx, token2); err == nil {
		t.Fatal("token with deleted key accepted after undelete")
	}
	// OAuth assertion signed by deleted key rejected.
	assertion, _ := serviceaccount.SignClaims(priv2, k2.KeyID, map[string]any{
		"iss": email, "sub": email, "project_id": "proj", "aud": "https://oauth2.googleapis.com/token",
		"iat": clock.RealNow().Unix(), "exp": clock.RealNow().Add(time.Hour).Unix(),
	})
	if _, err := v.VerifyAssertion(ctx, assertion); err == nil {
		t.Fatal("assertion with deleted key accepted")
	}
}

func TestCredentialHeaderAndClockHardening(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	v := NewVerifier(s, "proj", "default@example.iam.gserviceaccount.com")
	valid := MintAccessToken("default@example.iam.gserviceaccount.com", "proj")
	// Wrong typ.
	parts := strings.Split(valid, ".")
	badTypHdr := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWE"}`))
	payloadRaw, _ := base64.RawURLEncoding.DecodeString(parts[1])
	badTyp := badTypHdr + "." + base64.RawURLEncoding.EncodeToString(payloadRaw) + "." + parts[2]
	if _, err := v.VerifyAccessToken(ctx, badTyp); err == nil {
		t.Fatal("wrong typ accepted")
	}
	// Critical header.
	critHdr := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT","crit":["exp"]}`))
	critTok := signRawHS256(critHdr, parts[1])
	if _, err := v.VerifyAccessToken(ctx, critTok); err == nil {
		t.Fatal("critical header accepted")
	}
	// HS256 with kid is ambiguous/rejected.
	kidHdr := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT","kid":"k"}`))
	if _, err := v.VerifyAccessToken(ctx, signRawHS256(kidHdr, parts[1])); err == nil {
		t.Fatal("HS256 kid header accepted")
	}
	// Future nbf rejected beyond skew; expired strictly rejected.
	futureNBF := signJWTForTest(t, map[string]any{"email": "default@example.iam.gserviceaccount.com", "project_id": "proj", "exp": clock.RealNow().Add(time.Hour).Unix(), "nbf": clock.RealNow().Add(10 * time.Minute).Unix()})
	if _, err := v.VerifyAccessToken(ctx, futureNBF); err == nil {
		t.Fatal("future nbf accepted")
	}
	expiredNow := signJWTForTest(t, map[string]any{"email": "default@example.iam.gserviceaccount.com", "project_id": "proj", "exp": clock.RealNow().Add(-time.Second).Unix()})
	if _, err := v.VerifyAccessToken(ctx, expiredNow); err == nil {
		t.Fatal("expired token accepted")
	}
	// Oversized token.
	if _, err := v.VerifyAccessToken(ctx, strings.Repeat("a", maxCredentialTokenBytes+10)); err == nil {
		t.Fatal("oversized token accepted")
	}
}

func signRawHS256(headerB64, payloadB64 string) string {
	input := headerB64 + "." + payloadB64
	return input + "." + base64.RawURLEncoding.EncodeToString(hmacSHA256([]byte(emulatorJWTSecret), []byte(input)))
}
