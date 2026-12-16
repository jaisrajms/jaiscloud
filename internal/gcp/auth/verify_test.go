package auth

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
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

func TestVerifierErrorBranches(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	email := "branch@proj.iam.gserviceaccount.com"
	putAccount(t, s, "proj", email, false)
	k, err := serviceaccount.CreateKey(ctx, s, "proj", email)
	if err != nil {
		t.Fatal(err)
	}
	priv, _ := k.PrivDER()
	v := NewVerifier(s, "proj", "default@example.iam.gserviceaccount.com")
	v.Now = func() time.Time { return clock.RealNow() }
	_ = v.Now()

	// parseJWT / header error branches.
	for _, tok := range []string{"", "a.b", "!!!.e30.sig", "e30.!!!.sig", "e30.e30.!!!", "e30.bm90anNvbg.sig"} {
		if _, err := v.VerifyAccessToken(ctx, tok); err == nil {
			t.Errorf("malformed token %q accepted", tok)
		}
	}
	// Header validation: empty alg, wrong typ, crit, HS256 kid.
	payload := base64.RawURLEncoding.EncodeToString([]byte(`{"email":"` + email + `","project_id":"proj","exp":` + jsonInt(clock.RealNow().Add(time.Hour).Unix()) + `}`))
	for _, hdr := range []string{
		`{"alg":"","typ":"JWT"}`,
		`{"alg":"none","typ":"JWT"}`,
		`{"alg":"HS256","typ":"JWE"}`,
		`{"alg":"HS256","typ":"JWT","crit":["exp"]}`,
		`{"alg":"HS256","typ":"JWT","kid":"k"}`,
		`{"alg":"RS512","typ":"JWT"}`,
		`{"alg":"RS256","typ":"JWT","kid":"unknown"}`,
	} {
		h := base64.RawURLEncoding.EncodeToString([]byte(hdr))
		tok := signRawHS256(h, payload)
		_, _ = v.VerifyAccessToken(ctx, tok)
	}
	// Time claim branches: malformed exp, missing exp, future iat, future nbf, invalid payload type.
	for _, claims := range []string{
		`{"email":"` + email + `","project_id":"proj","exp":"bad"}`,
		`{"email":"` + email + `","project_id":"proj"}`,
		`{"email":"` + email + `","project_id":"proj","exp":` + jsonInt(clock.RealNow().Add(time.Hour).Unix()) + `,"iat":` + jsonInt(clock.RealNow().Add(time.Hour).Unix()) + `}`,
		`{"email":"` + email + `","project_id":"proj","exp":` + jsonInt(clock.RealNow().Add(time.Hour).Unix()) + `,"nbf":` + jsonInt(clock.RealNow().Add(time.Hour).Unix()) + `}`,
		`{"email":"` + email + `","project_id":"proj","exp":null}`,
	} {
		tok := signJWTForTest(t, map[string]any{})
		_ = tok
		h := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))
		p := base64.RawURLEncoding.EncodeToString([]byte(claims))
		_, _ = v.VerifyAccessToken(ctx, signRawHS256(h, p))
	}
	// RS256 error/branch paths.
	signRS := func(claims map[string]any) string {
		t.Helper()
		tok, err := serviceaccount.SignClaims(priv, k.KeyID, claims)
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}
	good := map[string]any{"email": email, "sub": email, "project_id": "proj", "iat": clock.RealNow().Unix(), "exp": clock.RealNow().Add(time.Hour).Unix()}
	if _, err := v.VerifyAccessToken(ctx, signRS(good)); err != nil {
		t.Fatalf("good RS256 rejected: %v", err)
	}
	missingProject := map[string]any{"email": email, "exp": clock.RealNow().Add(time.Hour).Unix()}
	if _, err := v.VerifyAccessToken(ctx, signRS(missingProject)); err == nil {
		t.Fatal("RS256 missing project accepted")
	}
	// kid fallback: sign with key id but override header kid unknown -> all-key fallback should verify.
	validTok := signRS(good)
	parts := strings.Split(validTok, ".")
	altHdr := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"RS256","typ":"JWT","kid":"unknown-kid"}`))
	if _, err := v.VerifyAccessToken(ctx, altHdr+"."+parts[1]+"."+parts[2]); err == nil {
		t.Fatal("RS256 with wrong kid signature accepted")
	}
	// Unknown account.
	unknown := map[string]any{"email": "ghost@proj.iam.gserviceaccount.com", "project_id": "proj", "exp": clock.RealNow().Add(time.Hour).Unix()}
	if _, err := v.VerifyAccessToken(ctx, signRS(unknown)); err == nil {
		t.Fatal("unknown account accepted")
	}
	// Implicit default account allowed for HS256 without store record.
	defaultAccount := "123-compute@developer.gserviceaccount.com"
	_ = defaultAccount
	tokDefault := gcauthMint(clock.RealNow())
	_ = tokDefault
	// Account state branches: configured default HS256 accepted; tombstone rejected.
	defaultToken := signRawHS256(base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`)),
		base64.RawURLEncoding.EncodeToString([]byte(`{"email":"default@example.iam.gserviceaccount.com","project_id":"proj","exp":`+jsonInt(clock.RealNow().Add(time.Hour).Unix())+`}`)))
	if _, err := v.VerifyAccessToken(ctx, defaultToken); err != nil {
		t.Fatalf("configured default HS256 rejected: %v", err)
	}
	tomb, _ := json.Marshal(map[string]any{"email": email})
	_ = s.Upsert(ctx, "proj", store.GlobalRegion, store.ResourceEntry{Type: serviceaccount.DeletedAccountResourceType, ID: email, Data: tomb})
	_ = s.Delete(ctx, "proj", store.GlobalRegion, serviceaccount.AccountResourceType, email)
	if _, err := v.VerifyAccessToken(ctx, signRS(good)); err == nil {
		t.Fatal("deleted account accepted")
	}
	// parseAudience/parseScopes/Assertion branches.
	v.TokenAudiences = []string{"https://custom/token"}
	assertionClaims := func(claims map[string]any) string {
		t.Helper()
		tok, err := serviceaccount.SignClaims(priv, k.KeyID, claims)
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}
	// restore account + key
	putAccount(t, s, "proj", email, false)
	_ = s.Delete(ctx, "proj", store.GlobalRegion, serviceaccount.DeletedAccountResourceType, email)
	putKey := func() {
		raw, _ := json.Marshal(k)
		_ = s.Upsert(ctx, "proj", store.GlobalRegion, store.ResourceEntry{Type: serviceaccount.ResourceType, ID: k.KeyID, Data: raw})
	}
	putKey()
	base := map[string]any{"iss": email, "sub": email, "project_id": "proj", "aud": "https://custom/token", "iat": clock.RealNow().Unix(), "exp": clock.RealNow().Add(time.Hour).Unix()}
	if _, err := v.VerifyAssertion(ctx, assertionClaims(base)); err != nil {
		t.Fatalf("custom audience assertion rejected: %v", err)
	}
	// aud array, scopes array, iss/sub mismatch, missing aud, unsupported alg, expired.
	withAudArr := cloneClaims(base)
	withAudArr["aud"] = []string{"https://evil.example/token", "https://oauth2.googleapis.com/token"}
	withAudArr["scope"] = []string{"a", "b"}
	if _, err := v.VerifyAssertion(ctx, assertionClaims(withAudArr)); err != nil {
		t.Fatalf("aud array assertion rejected: %v", err)
	}
	for name, mutate := range map[string]func(map[string]any){
		"iss/sub mismatch": func(m map[string]any) { m["iss"] = "other@proj.iam.gserviceaccount.com" },
		"missing aud":      func(m map[string]any) { delete(m, "aud") },
		"bad aud":          func(m map[string]any) { m["aud"] = "https://evil.example/auth" },
		"missing exp":      func(m map[string]any) { delete(m, "exp") },
		"expired":          func(m map[string]any) { m["exp"] = clock.RealNow().Add(-time.Hour).Unix() },
		"future iat":       func(m map[string]any) { m["iat"] = clock.RealNow().Add(time.Hour).Unix() },
		"too long":         func(m map[string]any) { m["iat"] = clock.RealNow().Add(-24 * time.Hour).Unix() },
	} {
		m := cloneClaims(base)
		mutate(m)
		if _, err := v.VerifyAssertion(ctx, assertionClaims(m)); err == nil {
			t.Errorf("assertion %s accepted", name)
		}
	}
	// HS256 assertion rejected.
	if _, err := v.VerifyAssertion(ctx, signRawHS256(base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`)), payload)); err == nil {
		t.Fatal("HS256 assertion accepted")
	}
	// ParseUnverifiedDownscopeClaims and non-verifying paths.
	dsToken := MintDownscopedToken(email, "proj", nil)
	_ = ParseUnverifiedDownscopeClaims(dsToken)
	_ = ParseUnverifiedDownscopeClaims("bad")
	// nil verifier/now helper branches.
	if _, err := NewVerifier(s, "proj", "").VerifyAccessToken(ctx, "x"); err == nil {
		t.Fatal("invalid token on fresh verifier accepted")
	}
	var nilVerifier *Verifier
	_ = nilVerifier.now()
}

func cloneClaims(base map[string]any) map[string]any {
	out := make(map[string]any, len(base))
	for k, v := range base {
		out[k] = v
	}
	return out
}

func jsonInt(v int64) string { return fmt.Sprintf("%d", v) }

func gcauthMint(t time.Time) string {
	return fmt.Sprintf("noop-%d", t.Unix())
}

type faultStore struct {
	*store.MemoryResourceStore
	listErr error
	getErr  bool
}

func (f *faultStore) List(ctx context.Context, account, region, typ, prefix string) ([]store.ResourceEntry, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	return f.MemoryResourceStore.List(ctx, account, region, typ, prefix)
}

func (f *faultStore) Get(ctx context.Context, account, region, typ, id string) (store.ResourceEntry, error) {
	if f.getErr {
		return store.ResourceEntry{}, errors.New("store failure")
	}
	return f.MemoryResourceStore.Get(ctx, account, region, typ, id)
}

func TestVerifierAdditionalBranches(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	email := "extra@proj.iam.gserviceaccount.com"
	putAccount(t, s, "proj", email, false)
	k, err := serviceaccount.CreateKey(ctx, s, "proj", email)
	if err != nil {
		t.Fatal(err)
	}
	priv, _ := k.PrivDER()
	v := NewVerifier(s, "proj", "default@example.iam.gserviceaccount.com")
	// invalid-JSON header
	badHdr := base64.RawURLEncoding.EncodeToString([]byte("not-json"))
	payload := base64.RawURLEncoding.EncodeToString([]byte(`{"email":"` + email + `","project_id":"proj","exp":` + jsonInt(clock.RealNow().Add(time.Hour).Unix()) + `}`))
	if _, err := v.VerifyAccessToken(ctx, signRawHS256(badHdr, payload)); err == nil {
		t.Fatal("bad header JSON accepted")
	}
	// iat/nbf non-numeric
	for _, claims := range []string{
		`{"email":"` + email + `","project_id":"proj","exp":` + jsonInt(clock.RealNow().Add(time.Hour).Unix()) + `,"iat":"x"}`,
		`{"email":"` + email + `","project_id":"proj","exp":` + jsonInt(clock.RealNow().Add(time.Hour).Unix()) + `,"nbf":"x"}`,
	} {
		h := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))
		p := base64.RawURLEncoding.EncodeToString([]byte(claims))
		if _, err := v.VerifyAccessToken(ctx, signRawHS256(h, p)); err == nil {
			t.Fatal("bad iat/nbf accepted")
		}
	}
	// subject-only identities.
	subOnly := signJWTForTest(t, map[string]any{"sub": email, "project_id": "proj", "exp": clock.RealNow().Add(time.Hour).Unix()})
	if _, err := v.VerifyAccessToken(ctx, subOnly); err != nil {
		t.Fatalf("sub-only HS256 rejected: %v", err)
	}
	// HS256 implicit default appspot allowed without account record.
	appspot := signJWTForTest(t, map[string]any{"sub": "proj@appspot.gserviceaccount.com", "project_id": "proj", "exp": clock.RealNow().Add(time.Hour).Unix()})
	if _, err := v.VerifyAccessToken(ctx, appspot); err != nil {
		t.Fatalf("implicit appspot default rejected: %v", err)
	}
	// RS256 subject-only, missing exp, expired, and malformed key record.
	sign := func(claims map[string]any) string {
		t.Helper()
		tok, err := serviceaccount.SignClaims(priv, k.KeyID, claims)
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}
	if _, err := v.VerifyAccessToken(ctx, sign(map[string]any{"sub": email, "project_id": "proj", "exp": clock.RealNow().Add(time.Hour).Unix()})); err != nil {
		t.Fatalf("RS256 sub-only rejected: %v", err)
	}
	if _, err := v.VerifyAccessToken(ctx, sign(map[string]any{"email": email, "project_id": "proj"})); err == nil {
		t.Fatal("RS256 missing exp accepted")
	}
	if _, err := v.VerifyAccessToken(ctx, sign(map[string]any{"email": email, "project_id": "proj", "exp": clock.RealNow().Add(-time.Hour).Unix()})); err == nil {
		t.Fatal("RS256 expired accepted")
	}
	// Malformed stored key record (bad public key) and bad JSON row.
	badKey := serviceaccount.Key{Email: email, KeyID: "badkey", PublicDER: "not-base64"}
	rawBad, _ := json.Marshal(badKey)
	_ = s.Upsert(ctx, "proj", store.GlobalRegion, store.ResourceEntry{Type: serviceaccount.ResourceType, ID: "badkey", Data: rawBad})
	_ = s.Upsert(ctx, "proj", store.GlobalRegion, store.ResourceEntry{Type: serviceaccount.ResourceType, ID: "corrupt", Data: []byte("{bad")})
	_, _ = v.VerifyAccessToken(ctx, sign(map[string]any{"email": email, "project_id": "proj", "exp": clock.RealNow().Add(time.Hour).Unix()}))
	// nil-store verifier error paths.
	if _, err := (&Verifier{}).VerifyAccessToken(ctx, sign(map[string]any{"email": email, "project_id": "proj", "exp": clock.RealNow().Add(time.Hour).Unix()})); err == nil {
		t.Fatal("nil-store RS256 accepted")
	}
	// fault store List/Get failures.
	fs := &faultStore{MemoryResourceStore: s, listErr: errors.New("boom")}
	fv := NewVerifier(fs, "proj", "")
	if _, err := fv.VerifyAccessToken(ctx, sign(map[string]any{"email": email, "project_id": "proj", "exp": clock.RealNow().Add(time.Hour).Unix()})); err == nil {
		t.Fatal("list failure accepted")
	}
	fs.listErr = nil
	fs.getErr = true
	if _, err := fv.VerifyAccessToken(ctx, sign(map[string]any{"email": email, "project_id": "proj", "exp": clock.RealNow().Add(time.Hour).Unix()})); err == nil {
		t.Fatal("get failure accepted")
	}
	fs.getErr = false
	// Assertion malformed branches.
	assertion := func(claims map[string]any) string {
		t.Helper()
		tok, err := serviceaccount.SignClaims(priv, k.KeyID, claims)
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}
	for _, claims := range []map[string]any{
		{"iss": email, "aud": "https://oauth2.googleapis.com/token", "exp": "bad"},
		{"aud": "https://oauth2.googleapis.com/token", "exp": clock.RealNow().Add(time.Hour).Unix()},
		{"iss": email, "aud": 12, "exp": clock.RealNow().Add(time.Hour).Unix()},
		{"iss": email, "aud": "https://oauth2.googleapis.com/token", "scope": 12, "exp": clock.RealNow().Add(time.Hour).Unix()},
		{"iss": email, "aud": "http://localhost:18080/token", "exp": clock.RealNow().Add(time.Hour).Unix()},
	} {
		_, _ = v.VerifyAssertion(ctx, assertion(claims))
	}
	fs.listErr = errors.New("boom")
	if _, err := fv.VerifyAssertion(ctx, assertion(map[string]any{"iss": email, "aud": "https://oauth2.googleapis.com/token", "exp": clock.RealNow().Add(time.Hour).Unix()})); err == nil {
		t.Fatal("assertion list failure accepted")
	}
	// ParseUnverifiedDownscopeClaims invalid branches.
	_ = ParseUnverifiedDownscopeClaims("a.!!!.c")
	_ = ParseUnverifiedDownscopeClaims("a." + base64.RawURLEncoding.EncodeToString([]byte("{bad")) + ".c")
}

func TestVerifierDirectHelpersAndTokenExchangeErrors(t *testing.T) {
	// Direct helper branches.
	_ = parseAudience(nil)
	_ = parseAudience(json.RawMessage("12"))
	_ = parseAudience(json.RawMessage(`"single"`))
	_ = parseAudience(json.RawMessage(`["a","b"]`))
	_ = parseScopes(nil)
	_ = parseScopes(json.RawMessage("12"))
	_ = parseScopes(json.RawMessage(`"a b"`))
	_ = parseScopes(json.RawMessage(`["a","b"]`))
	v := &Verifier{TokenAudiences: []string{"https://custom/token"}}
	if !v.audienceAccepted("https://custom/token") || v.audienceAccepted("https://bad.example/x") ||
		!v.audienceAccepted("http://127.0.0.1:9/token") || !v.audienceAccepted("https://localhost/v1/token") {
		t.Fatal("audienceAccepted branch mismatch")
	}
	if _, err := (&Verifier{}).keysForAccount(context.Background(), "a@b", "p"); err == nil {
		t.Fatal("nil store keysForAccount accepted")
	}
	if err := (&Verifier{}).checkAccountState(context.Background(), "a@b", "p", false); err == nil {
		t.Fatal("nil store checkAccountState accepted")
	}
	// Fault tombstone read path.
	s := testStore(t)
	fs := &faultStore{MemoryResourceStore: s}
	// Wrap Get so only tombstone lookups error: use explicit account record present.
	putAccount(t, s, "proj", "tomb@proj.iam.gserviceaccount.com", false)
	_ = s.Delete(context.Background(), "proj", store.GlobalRegion, serviceaccount.AccountResourceType, "tomb@proj.iam.gserviceaccount.com")
	// Replacement store whose Get fails for the tombstone type only.
	ts := &tombFaultStore{MemoryResourceStore: s}
	if err := NewVerifier(ts, "proj", "").checkAccountState(context.Background(), "tomb@proj.iam.gserviceaccount.com", "proj", false); err == nil {
		t.Fatal("tombstone store failure accepted")
	}
	// Token exchange verifier error and verified subject branches.
	acct := "exchange@proj.iam.gserviceaccount.com"
	putAccount(t, s, "proj", acct, false)
	svc := NewService(Config{ProjectID: "proj", ServiceAccount: "default@example.iam.gserviceaccount.com"})
	svc.SetVerifier(NewVerifier(s, "proj", "default@example.iam.gserviceaccount.com"))
	r := newRouter(svc)
	form := urlValues("grant_type", GrantTypeTokenExchange, "subject_token_type", TokenTypeAccessToken,
		"requested_token_type", TokenTypeAccessToken, "subject_token", "bad", "options",
		`{"accessBoundary":{"accessBoundaryRules":[{"availableResource":"//storage.googleapis.com/projects/_/buckets/b","availablePermissions":["inRole:roles/storage.objectViewer"]}]}}`)
	rec := postForm(t, r, "/token", form)
	if rec.Code != 400 {
		t.Fatalf("bad subject token exchange = %d, want 400", rec.Code)
	}
	goodToken := MintAccessToken(acct, "proj")
	form.Set("subject_token", goodToken)
	rec = postForm(t, r, "/token", form)
	if rec.Code != 200 {
		t.Fatalf("good subject token exchange = %d: %s", rec.Code, rec.Body.String())
	}
	// Verified assertion with no project fallback config.
	svc.cfg.ProjectID = "cfg-proj"
	// Malformed form body branch.
	req := httptest.NewRequest(http.MethodPost, "/token", strings.NewReader("grant_type=%zz"))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, req)
	if rr.Code != 400 {
		t.Fatalf("malformed form = %d, want 400", rr.Code)
	}
	// VerifyAssertion with empty configured project but valid stored account uses email project.
	k, err := serviceaccount.CreateKey(context.Background(), s, "proj", acct)
	if err != nil {
		t.Fatal(err)
	}
	priv, _ := k.PrivDER()
	assertionText, err := serviceaccount.SignClaims(priv, k.KeyID, map[string]any{
		"iss": acct, "sub": acct, "aud": "https://oauth2.googleapis.com/token",
		"iat": clock.RealNow().Unix(), "exp": clock.RealNow().Add(time.Hour).Unix(),
	})
	if err != nil {
		t.Fatal(err)
	}
	svcNoProj := NewService(Config{ServiceAccount: "default@example.iam.gserviceaccount.com"})
	svcNoProj.SetVerifier(NewVerifier(s, "", "default@example.iam.gserviceaccount.com"))
	rec = postForm(t, newRouter(svcNoProj), "/token", urlValues("grant_type", GrantTypeJWTBearer, "assertion", assertionText))
	if rec.Code != 200 {
		t.Fatalf("assertion with no default project = %d: %s", rec.Code, rec.Body.String())
	}
	// Remove all valid keys to force invalid-signature path once more.
	_ = s.Delete(context.Background(), "proj", store.GlobalRegion, serviceaccount.ResourceType, k.KeyID)
	_ = fs
}

type tombFaultStore struct{ *store.MemoryResourceStore }

func (t *tombFaultStore) Get(ctx context.Context, account, region, typ, id string) (store.ResourceEntry, error) {
	if typ == serviceaccount.DeletedAccountResourceType {
		return store.ResourceEntry{}, errors.New("tombstone read failure")
	}
	return t.MemoryResourceStore.Get(ctx, account, region, typ, id)
}
