package auth

import (
	"context"
	"crypto"
	"crypto/hmac"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/gcp/downscope"
	"jaiscloud/internal/gcp/identity"
	"jaiscloud/internal/gcp/serviceaccount"
	"jaiscloud/internal/store"
)

// emulatorJWTSecret is the fixed development secret that signs emulator-minted
// HS256 access/downscoped/metadata tokens. Credential validation verifies the
// HMAC with this secret; default-off decoding still does not verify it.
const emulatorJWTSecret = "jaiscloud-dev"

const (
	// maxCredentialTokenBytes bounds presented credentials to avoid unbounded
	// base64/JSON decoding work.
	maxCredentialTokenBytes = 64 * 1024
	// clockSkew is the tolerated future iat/nbf skew.
	clockSkew = 60 * time.Second
	// maxAssertionLifetime bounds JWT assertions at the documented service
	// account token lifetime (one hour, with slack up to 12 hours).
	maxAssertionLifetime = serviceaccount.MaxJWTLifetime
)

// VerificationError classifies a credential verification failure.
type VerificationError struct {
	Kind    string
	Message string
}

func (e *VerificationError) Error() string { return e.Message }

func verr(kind, format string, args ...any) *VerificationError {
	return &VerificationError{Kind: kind, Message: fmt.Sprintf(format, args...)}
}

// VerifiedCredential is the validated identity extracted from a bearer token.
type VerifiedCredential struct {
	Email          string
	Subject        string
	ProjectID      string
	Algorithm      string
	KeyID          string
	AccessBoundary []map[string]any
	ExpiresAt      time.Time
	IssuedAt       time.Time
	Token          string
}

// joseHeader is the parsed JWT header subset used for algorithm/key checks.
type joseHeader struct {
	Alg  string `json:"alg"`
	Typ  string `json:"typ"`
	Kid  string `json:"kid"`
	Crit any    `json:"crit"`
}

// jwtClaims is the union of emulator token and service-account assertion
// claims. Numeric dates may be integers or floats in the wire JSON.
type jwtClaims struct {
	Email          string           `json:"email"`
	Subject        string           `json:"sub"`
	Issuer         string           `json:"iss"`
	Audience       json.RawMessage  `json:"aud"`
	ProjectID      string           `json:"project_id"`
	Scope          json.RawMessage  `json:"scope"`
	IssuedAt       json.RawMessage  `json:"iat"`
	NotBefore      json.RawMessage  `json:"nbf"`
	ExpiresAt      json.RawMessage  `json:"exp"`
	AccessBoundary []map[string]any `json:"access_boundary"`
}

// Verifier validates GCP bearer tokens and JWT assertions against the emulator
// secret and stored service-account keys/account state.
type Verifier struct {
	Resources store.ResourceStore
	// DefaultProject is used when a token carries no project claim.
	DefaultProject string
	// DefaultServiceAccount is the configured emulator default identity, which
	// may not have a stored account record.
	DefaultServiceAccount string
	// TokenAudiences are the accepted OAuth assertion audience values in
	// addition to the canonical Google token endpoint.
	TokenAudiences []string
	// Now returns the verification wall time; nil uses clock.RealNow.
	Now func() time.Time
}

func (v *Verifier) now() time.Time {
	if v != nil && v.Now != nil {
		return v.Now().UTC()
	}
	return clock.RealNow().UTC()
}

// NewVerifier returns a token verifier over the given resource store.
func NewVerifier(resources store.ResourceStore, defaultProject, defaultServiceAccount string) *Verifier {
	return &Verifier{Resources: resources, DefaultProject: defaultProject, DefaultServiceAccount: defaultServiceAccount}
}

func validateHeader(hdr joseHeader) error {
	if strings.TrimSpace(hdr.Alg) == "" || strings.EqualFold(strings.TrimSpace(hdr.Alg), "none") {
		return verr("unsupported", "unsigned credentials are not accepted")
	}
	if hdr.Typ != "" && !strings.EqualFold(hdr.Typ, "JWT") && !strings.EqualFold(hdr.Typ, "at+jwt") {
		return verr("unsupported", "unsupported credential typ %q", hdr.Typ)
	}
	if hdr.Crit != nil {
		return verr("unsupported", "credential uses an unsupported critical header")
	}
	return nil
}

func parseJWT(token string) (joseHeader, jwtClaims, string, string, error) {
	if token == "" {
		return joseHeader{}, jwtClaims{}, "", "", verr("missing", "bearer token is required")
	}
	if len(token) > maxCredentialTokenBytes {
		return joseHeader{}, jwtClaims{}, "", "", verr("invalid", "bearer token is too large")
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return joseHeader{}, jwtClaims{}, "", "", verr("malformed", "credential is not a well-formed JWT")
	}
	hdrBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return joseHeader{}, jwtClaims{}, "", "", verr("malformed", "credential header is not valid base64url")
	}
	var hdr joseHeader
	if err := json.Unmarshal(hdrBytes, &hdr); err != nil {
		return joseHeader{}, jwtClaims{}, "", "", verr("malformed", "credential header is not valid JSON")
	}
	if hdr.Crit != nil {
		return joseHeader{}, jwtClaims{}, "", "", verr("unsupported", "credential uses an unsupported critical header")
	}
	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return joseHeader{}, jwtClaims{}, "", "", verr("malformed", "credential payload is not valid base64url")
	}
	var claims jwtClaims
	if err := json.Unmarshal(payloadBytes, &claims); err != nil {
		return joseHeader{}, jwtClaims{}, "", "", verr("malformed", "credential payload is not valid JSON")
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return joseHeader{}, jwtClaims{}, "", "", verr("malformed", "credential signature is not valid base64url")
	}
	return hdr, claims, parts[0] + "." + parts[1], string(sig), nil
}

func unixClaim(raw json.RawMessage) (int64, bool, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return 0, false, nil
	}
	var f float64
	if err := json.Unmarshal(raw, &f); err != nil {
		return 0, false, verr("malformed", "credential timestamp claim is not a number")
	}
	return int64(f), true, nil
}

func (v *Verifier) validateTimes(c jwtClaims, requireExp bool) (time.Time, time.Time, error) {
	now := v.now()
	expUnix, hasExp, err := unixClaim(c.ExpiresAt)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	if requireExp && !hasExp {
		return time.Time{}, time.Time{}, verr("malformed", "credential is missing the exp claim")
	}
	if hasExp && now.Unix() >= expUnix {
		return time.Time{}, time.Time{}, verr("expired", "credential has expired")
	}
	iatUnix, hasIat, err := unixClaim(c.IssuedAt)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	if hasIat && time.Unix(iatUnix, 0).After(now.Add(clockSkew)) {
		return time.Time{}, time.Time{}, verr("invalid", "credential iat is in the future")
	}
	nbfUnix, hasNbf, err := unixClaim(c.NotBefore)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	if hasNbf && time.Unix(nbfUnix, 0).After(now.Add(clockSkew)) {
		return time.Time{}, time.Time{}, verr("invalid", "credential is not yet valid")
	}
	var exp, iat time.Time
	if hasExp {
		exp = time.Unix(expUnix, 0).UTC()
	}
	if hasIat {
		iat = time.Unix(iatUnix, 0).UTC()
	}
	return exp, iat, nil
}

// VerifyAccessToken validates an emulator-issued bearer token (HS256) or an
// IAM Credentials RS256 access token. It enforces signature, expiry, required
// identity claims, and service-account/key lifecycle state.
func (v *Verifier) VerifyAccessToken(ctx context.Context, token string) (*VerifiedCredential, error) {
	hdr, claims, signingInput, sigStr, err := parseJWT(token)
	if err != nil {
		return nil, err
	}
	if err := validateHeader(hdr); err != nil {
		return nil, err
	}
	alg := strings.ToUpper(strings.TrimSpace(hdr.Alg))
	switch alg {
	case "HS256":
		if hdr.Kid != "" {
			return nil, verr("invalid", "HS256 credentials must not carry a kid header")
		}
		return v.verifyHS256(ctx, claims, signingInput, sigStr, token)
	case "RS256":
		return v.verifyRS256(ctx, hdr, claims, signingInput, sigStr, token)
	case "NONE", "":
		return nil, verr("unsupported", "unsigned credentials are not accepted")
	default:
		return nil, verr("unsupported", "unsupported credential algorithm %q", hdr.Alg)
	}
}

func (v *Verifier) verifyHS256(ctx context.Context, c jwtClaims, signingInput, sigStr, token string) (*VerifiedCredential, error) {
	mac := hmac.New(sha256.New, []byte(emulatorJWTSecret))
	mac.Write([]byte(signingInput))
	if !hmac.Equal([]byte(sigStr), mac.Sum(nil)) {
		return nil, verr("invalid", "credential signature is invalid")
	}
	email := c.Email
	if email == "" {
		email = c.Subject
	}
	if email == "" || c.ProjectID == "" {
		return nil, verr("malformed", "credential is missing required identity claims")
	}
	exp, iat, err := v.validateTimes(c, true)
	if err != nil {
		return nil, err
	}
	if err := v.checkAccountState(ctx, email, c.ProjectID, true); err != nil {
		return nil, err
	}
	return &VerifiedCredential{
		Email: email, Subject: c.Subject, ProjectID: c.ProjectID, Algorithm: "HS256",
		AccessBoundary: c.AccessBoundary, ExpiresAt: exp, IssuedAt: iat, Token: token,
	}, nil
}

func (v *Verifier) verifyRS256(ctx context.Context, hdr joseHeader, c jwtClaims, signingInput, sigStr, token string) (*VerifiedCredential, error) {
	email := c.Email
	if email == "" {
		email = c.Subject
	}
	if email == "" || c.ProjectID == "" {
		return nil, verr("malformed", "credential is missing required identity claims")
	}
	exp, iat, err := v.validateTimes(c, true)
	if err != nil {
		return nil, err
	}
	if err := v.checkAccountState(ctx, email, c.ProjectID, false); err != nil {
		return nil, err
	}
	keys, err := v.keysForAccount(ctx, email, c.ProjectID)
	if err != nil {
		return nil, err
	}
	if err := verifyRS256WithKeys(keys, hdr.Kid, signingInput, []byte(sigStr)); err != nil {
		return nil, err
	}
	return &VerifiedCredential{
		Email: email, Subject: c.Subject, ProjectID: c.ProjectID, Algorithm: "RS256",
		KeyID: hdr.Kid, AccessBoundary: c.AccessBoundary, ExpiresAt: exp, IssuedAt: iat, Token: token,
	}, nil
}

func verifyRS256WithKeys(keys []*serviceaccount.Key, kid, signingInput string, sig []byte) error {
	if len(keys) == 0 {
		return verr("unknown", "no signing keys exist for the credential identity")
	}
	digest := sha256.Sum256([]byte(signingInput))
	var candidates []*serviceaccount.Key
	kidMatched := false
	for _, k := range keys {
		if kid != "" && k.KeyID == kid {
			kidMatched = true
			if k.Disabled {
				return verr("disabled", "the credential signing key is disabled")
			}
			candidates = append(candidates, k)
		}
	}
	if !kidMatched {
		for _, k := range keys {
			if !k.Disabled {
				candidates = append(candidates, k)
			}
		}
	}
	for _, k := range candidates {
		pub, err := k.PublicKey()
		if err != nil {
			continue
		}
		if rsa.VerifyPKCS1v15(pub, crypto.SHA256, digest[:], sig) == nil {
			return nil
		}
	}
	return verr("invalid", "credential signature is invalid")
}

// keysForAccount loads all key records for email across the project claim and
// the email-embedded project.
func (v *Verifier) keysForAccount(ctx context.Context, email, project string) ([]*serviceaccount.Key, error) {
	if v == nil || v.Resources == nil {
		return nil, verr("invalid", "credential validation is not configured with a store")
	}
	var out []*serviceaccount.Key
	seen := map[string]bool{}
	for _, acc := range accountCandidates(project, email) {
		if seen[acc] {
			continue
		}
		seen[acc] = true
		entries, err := v.Resources.List(ctx, acc, store.GlobalRegion, serviceaccount.ResourceType, "")
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			var k serviceaccount.Key
			if json.Unmarshal(e.Data, &k) != nil {
				continue
			}
			if k.Email == email {
				kc := k
				out = append(out, &kc)
			}
		}
	}
	return out, nil
}

func accountCandidates(project, email string) []string {
	var out []string
	if project != "" && project != "-" {
		out = append(out, project)
	}
	if p := serviceaccount.ProjectFromEmail(email); p != "" {
		out = append(out, p)
	}
	return out
}

// checkAccountState rejects disabled and deleted service accounts. Missing
// accounts are rejected unless allowConfiguredDefault is true and the identity
// is the emulator's configured default (or a Google-managed implicit default).
func (v *Verifier) checkAccountState(ctx context.Context, email, project string, allowConfiguredDefault bool) error {
	if v == nil || v.Resources == nil {
		return verr("invalid", "credential validation is not configured with a store")
	}
	seen := map[string]bool{}
	for _, acc := range accountCandidates(project, email) {
		if seen[acc] {
			continue
		}
		seen[acc] = true
		e, err := v.Resources.Get(ctx, acc, store.GlobalRegion, serviceaccount.AccountResourceType, email)
		if err == nil {
			var rec struct {
				Disabled bool `json:"disabled"`
			}
			if json.Unmarshal(e.Data, &rec) == nil && rec.Disabled {
				return verr("disabled", "service account %s is disabled", email)
			}
			return nil
		}
		if !errors.Is(err, store.ErrNotFound) {
			return err
		}
		if _, terr := v.Resources.Get(ctx, acc, store.GlobalRegion, serviceaccount.DeletedAccountResourceType, email); terr == nil {
			return verr("deleted", "service account %s has been deleted", email)
		} else if !errors.Is(terr, store.ErrNotFound) {
			return terr
		}
	}
	if serviceaccount.ImplicitDefault(project, email) ||
		(allowConfiguredDefault && v.DefaultServiceAccount != "" && email == v.DefaultServiceAccount) {
		return nil
	}
	if allowConfiguredDefault && project == "" && email == identity.DefaultServiceAccount {
		return nil
	}
	return verr("unknown", "service account %s does not exist", email)
}

// AssertionClaims is the verified service-account OAuth JWT-bearer assertion.
type AssertionClaims struct {
	Email     string
	Subject   string
	Issuer    string
	ProjectID string
	Audience  []string
	Scopes    []string
	ExpiresAt time.Time
	IssuedAt  time.Time
}

func parseAudience(raw json.RawMessage) []string {
	if len(raw) == 0 {
		return nil
	}
	var one string
	if json.Unmarshal(raw, &one) == nil && one != "" {
		return []string{one}
	}
	var many []string
	if json.Unmarshal(raw, &many) == nil {
		return many
	}
	return nil
}

func parseScopes(raw json.RawMessage) []string {
	if len(raw) == 0 {
		return nil
	}
	var one string
	if json.Unmarshal(raw, &one) == nil {
		return strings.Fields(one)
	}
	var many []string
	if json.Unmarshal(raw, &many) == nil {
		return many
	}
	return nil
}

func (v *Verifier) audienceAccepted(aud string) bool {
	switch aud {
	case "https://oauth2.googleapis.com/token", "https://accounts.google.com/o/oauth2/token", "https://www.googleapis.com/oauth2/v4/token":
		return true
	}
	if strings.HasSuffix(aud, "/token") || strings.HasSuffix(aud, "/v1/token") || strings.HasSuffix(aud, "/token/") {
		for _, p := range []string{"http://localhost", "http://127.0.0.1", "https://localhost", "https://127.0.0.1", "http://[::1]", "https://[::1]"} {
			if strings.HasPrefix(aud, p) {
				return true
			}
		}
	}
	for _, a := range v.TokenAudiences {
		if a != "" && aud == a {
			return true
		}
	}
	return false
}

// VerifyAssertion validates a service-account JWT-bearer assertion against the
// issuing account's registered/uploaded public keys and OAuth assertion rules.
func (v *Verifier) VerifyAssertion(ctx context.Context, assertion string) (*AssertionClaims, error) {
	hdr, c, signingInput, sigStr, err := parseJWT(assertion)
	if err != nil {
		return nil, err
	}
	if err := validateHeader(hdr); err != nil {
		return nil, err
	}
	if strings.ToUpper(strings.TrimSpace(hdr.Alg)) != "RS256" {
		return nil, verr("unsupported", "assertion must be signed with RS256")
	}
	email := c.Subject
	if email == "" {
		email = c.Issuer
	}
	if email == "" {
		return nil, verr("malformed", "assertion is missing iss/sub")
	}
	if c.Issuer != "" && c.Subject != "" && c.Issuer != c.Subject {
		return nil, verr("invalid", "assertion iss and sub must name the same service account")
	}
	exp, iat, err := v.validateTimes(c, true)
	if err != nil {
		return nil, err
	}
	if !exp.IsZero() && exp.After(iat.Add(maxAssertionLifetime+clockSkew)) {
		return nil, verr("invalid", "assertion lifetime exceeds the maximum allowed")
	}
	auds := parseAudience(c.Audience)
	if len(auds) == 0 {
		return nil, verr("invalid", "assertion is missing the aud claim")
	}
	okAud := false
	for _, a := range auds {
		if v.audienceAccepted(a) {
			okAud = true
			break
		}
	}
	if !okAud {
		return nil, verr("invalid", "assertion audience is not accepted")
	}
	project := c.ProjectID
	if project == "" {
		project = v.DefaultProject
	}
	if err := v.checkAccountState(ctx, email, project, false); err != nil {
		return nil, err
	}
	keys, err := v.keysForAccount(ctx, email, project)
	if err != nil {
		return nil, err
	}
	if err := verifyRS256WithKeys(keys, hdr.Kid, signingInput, []byte(sigStr)); err != nil {
		return nil, err
	}
	return &AssertionClaims{
		Email: email, Subject: c.Subject, Issuer: c.Issuer, ProjectID: project,
		Audience: auds, Scopes: parseScopes(c.Scope), ExpiresAt: exp, IssuedAt: iat,
	}, nil
}

// ParseUnverifiedDownscopeClaims preserves the existing downscope claim shape
// from a decoded token when validation is disabled.
func ParseUnverifiedDownscopeClaims(token string) []downscope.Rule {
	parts := strings.Split(token, ".")
	if len(parts) < 2 {
		return nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil
	}
	var c struct {
		AccessBoundary []downscope.Rule `json:"access_boundary"`
	}
	if json.Unmarshal(raw, &c) != nil {
		return nil
	}
	return c.AccessBoundary
}
