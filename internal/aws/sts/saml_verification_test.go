package sts_test

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	iamprovider "jaiscloud/internal/aws/provider/iam"
	"jaiscloud/internal/aws/sts"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

const (
	testSAMLIssuer   = "https://idp.example.test/saml"
	testSAMLProvider = "arn:aws:iam::123456789012:saml-provider/corp"
	testSAMLAudience = "urn:amazon:webservices"
	testSAMLRecip    = "https://signin.aws.amazon.com/saml"
)

var samlIDSeq atomic.Int64

type samlTestFixture struct {
	key         *rsa.PrivateKey
	cert        *x509.Certificate
	certDER     []byte
	certBase64  string
	providerARN string
	issuer      string
}

func newSAMLTestFixture(t *testing.T, providerARN, issuer string) *samlTestFixture {
	t.Helper()
	return newSAMLTestFixtureWithCert(t, providerARN, issuer,
		time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2035, 1, 1, 0, 0, 0, 0, time.UTC),
		x509.KeyUsageDigitalSignature)
}

func newSAMLTestFixtureWithCert(t *testing.T, providerARN, issuer string, notBefore, notAfter time.Time, keyUsage x509.KeyUsage) *samlTestFixture {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate RSA key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "jaiscloud SAML test IdP"},
		NotBefore:    notBefore,
		NotAfter:     notAfter,
		KeyUsage:     keyUsage,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}
	return &samlTestFixture{
		key:         key,
		cert:        cert,
		certDER:     der,
		certBase64:  base64.StdEncoding.EncodeToString(der),
		providerARN: providerARN,
		issuer:      issuer,
	}
}

func (f *samlTestFixture) metadataXML() string {
	return `<md:EntityDescriptor xmlns:md="urn:oasis:names:tc:SAML:2.0:metadata" entityID="` + xmlAttrEscape(f.issuer) + `">` +
		`<md:IDPSSODescriptor protocolSupportEnumeration="urn:oasis:names:tc:SAML:2.0:protocol">` +
		`<md:KeyDescriptor use="signing"><ds:KeyInfo xmlns:ds="http://www.w3.org/2000/09/xmldsig#">` +
		`<ds:X509Data><ds:X509Certificate>` + f.certBase64 + `</ds:X509Certificate></ds:X509Data>` +
		`</ds:KeyInfo></md:KeyDescriptor></md:IDPSSODescriptor></md:EntityDescriptor>`
}

func (f *samlTestFixture) anchors(t *testing.T) map[string]sts.SAMLTrustAnchor {
	t.Helper()
	anchors, err := sts.ParseSAMLProviderConfigs(map[string]string{
		f.providerARN: f.issuer + "|" + f.certBase64,
	})
	if err != nil {
		t.Fatalf("ParseSAMLProviderConfigs: %v", err)
	}
	return anchors
}

type samlAssertionOptions struct {
	issuer             string
	subject            string
	subjectFormat      string
	audience           string
	recipient          string
	notBefore          time.Time
	notOnOrAfter       time.Time
	confirmationExpiry time.Time
	attributes         map[string][]string
	sign               bool
	signingKey         *rsa.PrivateKey
	tamperXML          func(string) string
}

func defaultSAMLOptions(f *samlTestFixture, now time.Time) samlAssertionOptions {
	return samlAssertionOptions{
		issuer:             f.issuer,
		subject:            "alice@example.com",
		subjectFormat:      "urn:oasis:names:tc:SAML:2.0:nameid-format:persistent",
		audience:           testSAMLAudience,
		recipient:          testSAMLRecip,
		notBefore:          now.Add(-5 * time.Minute),
		notOnOrAfter:       now.Add(5 * time.Minute),
		confirmationExpiry: now.Add(5 * time.Minute),
		attributes: map[string][]string{
			"https://aws.amazon.com/SAML/Attributes/Role": {
				"arn:aws:iam::123456789012:role/saml-role," + testSAMLProvider,
			},
			"mail": {"alice@example.com"},
		},
		sign: true,
	}
}

func buildSAMLAssertion(t *testing.T, f *samlTestFixture, opts samlAssertionOptions) (encoded, xmlDoc string) {
	t.Helper()
	if opts.signingKey == nil {
		opts.signingKey = f.key
	}
	id := fmt.Sprintf("_saml_%d_%s", samlIDSeq.Add(1), randomHex(4))
	now := clock.Now().UTC()
	issueInstant := now.Format(time.RFC3339)

	var children strings.Builder
	if opts.issuer != "" {
		children.WriteString(`<saml:Issuer>` + xmlTextEscape(opts.issuer) + `</saml:Issuer>`)
	}
	if opts.subject != "" {
		format := opts.subjectFormat
		children.WriteString(`<saml:Subject><saml:NameID`)
		if format != "" {
			children.WriteString(` Format="` + xmlAttrEscape(format) + `"`)
		}
		children.WriteString(`>` + xmlTextEscape(opts.subject) + `</saml:NameID>`)
		confExpiry := opts.confirmationExpiry
		if confExpiry.IsZero() {
			confExpiry = opts.notOnOrAfter
		}
		children.WriteString(`<saml:SubjectConfirmation Method="urn:oasis:names:tc:SAML:2.0:cm:bearer">` +
			`<saml:SubjectConfirmationData NotOnOrAfter="` + xmlAttrEscape(confExpiry.UTC().Format(time.RFC3339Nano)) +
			`" Recipient="` + xmlAttrEscape(opts.recipient) + `"></saml:SubjectConfirmationData>` +
			`</saml:SubjectConfirmation></saml:Subject>`)
	}
	children.WriteString(`<saml:Conditions`)
	if !opts.notBefore.IsZero() {
		children.WriteString(` NotBefore="` + xmlAttrEscape(opts.notBefore.UTC().Format(time.RFC3339Nano)) + `"`)
	}
	if !opts.notOnOrAfter.IsZero() {
		children.WriteString(` NotOnOrAfter="` + xmlAttrEscape(opts.notOnOrAfter.UTC().Format(time.RFC3339Nano)) + `"`)
	}
	children.WriteString(`><saml:AudienceRestriction><saml:Audience>` + xmlTextEscape(opts.audience) +
		`</saml:Audience></saml:AudienceRestriction></saml:Conditions>`)
	if len(opts.attributes) > 0 {
		names := make([]string, 0, len(opts.attributes))
		for name := range opts.attributes {
			names = append(names, name)
		}
		sort.Strings(names)
		children.WriteString(`<saml:AttributeStatement>`)
		for _, name := range names {
			children.WriteString(`<saml:Attribute Name="` + xmlAttrEscape(name) + `">`)
			for _, value := range opts.attributes[name] {
				children.WriteString(`<saml:AttributeValue>` + xmlTextEscape(value) + `</saml:AttributeValue>`)
			}
			children.WriteString(`</saml:Attribute>`)
		}
		children.WriteString(`</saml:AttributeStatement>`)
	}

	unsigned := `<saml:Assertion xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion" ID="` + xmlAttrEscape(id) +
		`" IssueInstant="` + xmlAttrEscape(issueInstant) + `" Version="2.0">` + children.String() + `</saml:Assertion>`
	xmlDoc = unsigned
	if opts.sign {
		digest := sha256.Sum256([]byte(unsigned))
		digestB64 := base64.StdEncoding.EncodeToString(digest[:])
		signedInfoInner := `<ds:CanonicalizationMethod Algorithm="http://www.w3.org/2001/10/xml-exc-c14n#"></ds:CanonicalizationMethod>` +
			`<ds:SignatureMethod Algorithm="http://www.w3.org/2001/04/xmldsig-more#rsa-sha256"></ds:SignatureMethod>` +
			`<ds:Reference URI="#` + xmlAttrEscape(id) + `"><ds:Transforms>` +
			`<ds:Transform Algorithm="http://www.w3.org/2000/09/xmldsig#enveloped-signature"></ds:Transform>` +
			`<ds:Transform Algorithm="http://www.w3.org/2001/10/xml-exc-c14n#"></ds:Transform>` +
			`</ds:Transforms>` +
			`<ds:DigestMethod Algorithm="http://www.w3.org/2001/04/xmlenc#sha256"></ds:DigestMethod>` +
			`<ds:DigestValue>` + digestB64 + `</ds:DigestValue></ds:Reference>`
		canonicalSignedInfo := `<ds:SignedInfo xmlns:ds="http://www.w3.org/2000/09/xmldsig#">` + signedInfoInner + `</ds:SignedInfo>`
		signedInfoHash := sha256.Sum256([]byte(canonicalSignedInfo))
		sig, err := rsa.SignPKCS1v15(rand.Reader, opts.signingKey, crypto.SHA256, signedInfoHash[:])
		if err != nil {
			t.Fatalf("sign SignedInfo: %v", err)
		}
		signatureXML := `<ds:Signature xmlns:ds="http://www.w3.org/2000/09/xmldsig#"><ds:SignedInfo>` + signedInfoInner +
			`</ds:SignedInfo><ds:SignatureValue>` + base64.StdEncoding.EncodeToString(sig) + `</ds:SignatureValue></ds:Signature>`
		const issuerClose = `</saml:Issuer>`
		if idx := strings.Index(unsigned, issuerClose); idx >= 0 {
			insertAt := idx + len(issuerClose)
			xmlDoc = unsigned[:insertAt] + signatureXML + unsigned[insertAt:]
		} else {
			xmlDoc = unsigned + signatureXML
		}
	}
	if opts.tamperXML != nil {
		xmlDoc = opts.tamperXML(xmlDoc)
	}
	return base64.StdEncoding.EncodeToString([]byte(xmlDoc)), xmlDoc
}

func randomHex(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func xmlTextEscape(s string) string {
	var sb strings.Builder
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '&':
			sb.WriteString("&amp;")
		case '<':
			sb.WriteString("&lt;")
		case '>':
			sb.WriteString("&gt;")
		case '\r':
			sb.WriteString("&#xD;")
		default:
			sb.WriteByte(s[i])
		}
	}
	return sb.String()
}

func xmlAttrEscape(s string) string {
	var sb strings.Builder
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '&':
			sb.WriteString("&amp;")
		case '<':
			sb.WriteString("&lt;")
		case '"':
			sb.WriteString("&quot;")
		case '\t':
			sb.WriteString("&#x9;")
		case '\n':
			sb.WriteString("&#xA;")
		case '\r':
			sb.WriteString("&#xD;")
		default:
			sb.WriteByte(s[i])
		}
	}
	return sb.String()
}

type samlSTSEnv struct {
	resources store.ResourceStore
	sessions  *sts.MemorySessionStore
	iamP      *iamprovider.IAMProvider
	stsP      *sts.STSProvider
	fixture   *samlTestFixture
}

func newSAMLSTSEnv(t *testing.T, soft bool, trustDoc string) *samlSTSEnv {
	t.Helper()
	resources := store.NewMemoryResourceStore()
	sessions := sts.NewMemorySessionStore()
	iamP := iamprovider.New(resources)
	createRole(t, iamP, testAccount, "saml-role", trustDoc)
	fixture := newSAMLTestFixture(t, testSAMLProvider, testSAMLIssuer)
	stsP := sts.New(sessions)
	stsP.SetTrustPolicyResolver(iamP)
	stsP.SetEnforceTrustPolicies(true)
	stsP.SetTrustPolicySoftMode(soft)
	if err := stsP.SetSAMLProviderConfigs(map[string]string{
		testSAMLProvider: fixture.metadataXML(),
	}); err != nil {
		t.Fatalf("SetSAMLProviderConfigs: %v", err)
	}
	return &samlSTSEnv{resources: resources, sessions: sessions, iamP: iamP, stsP: stsP, fixture: fixture}
}

func samlTrustPolicy(provider string, extra string) string {
	condition := ""
	if extra != "" {
		condition = `,"Condition":` + extra
	}
	return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Federated":"` + provider +
		`"},"Action":"sts:AssumeRoleWithSAML"` + condition + `}]}`
}

func assertInvalidIdentityToken(t *testing.T, err error, label string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected InvalidIdentityToken error, got nil", label)
	}
	var pe *model.ProviderError
	if !errors.As(err, &pe) {
		t.Fatalf("%s: expected ProviderError, got %T %v", label, err, err)
	}
	if pe.Code != "InvalidIdentityToken" {
		t.Fatalf("%s: code = %q, want InvalidIdentityToken (%v)", label, pe.Code, err)
	}
	if pe.HTTPStatus != 400 {
		t.Fatalf("%s: status = %d, want 400", label, pe.HTTPStatus)
	}
}

func TestSAMLVerifiedAssertionAllowDefaultOffAndResponseFields(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	resources := store.NewMemoryResourceStore()
	sessions := sts.NewMemorySessionStore()
	iamP := iamprovider.New(resources)
	createRole(t, iamP, testAccount, "saml-role", samlTrustPolicy(testSAMLProvider, ""))
	f := newSAMLTestFixture(t, testSAMLProvider, testSAMLIssuer)
	assertion, _ := buildSAMLAssertion(t, f, defaultSAMLOptions(f, fixed))

	// Default-off keeps existing permissive behavior and does not need config.
	permissive := sts.New(sessions)
	resp, err := permissive.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn":       "arn:aws:iam::123456789012:role/saml-role",
		"PrincipalArn":  testSAMLProvider,
		"SAMLAssertion": assertion,
	}))
	if err != nil {
		t.Fatalf("default-off AssumeRoleWithSAML failed: %v", err)
	}
	if resp.Data["Credentials"] == nil {
		t.Fatal("default-off response missing credentials")
	}

	// Trust enforcement with a configured provider verifies the signed assertion.
	stsP := sts.New(sts.NewMemorySessionStore())
	stsP.SetTrustPolicyResolver(iamP)
	stsP.SetEnforceTrustPolicies(true)
	if err := stsP.SetSAMLProviderConfigs(map[string]string{
		testSAMLProvider: testSAMLIssuer + "|" + f.certBase64,
	}); err != nil {
		t.Fatalf("SetSAMLProviderConfigs: %v", err)
	}
	resp, err = stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn":       "arn:aws:iam::123456789012:role/saml-role",
		"PrincipalArn":  testSAMLProvider,
		"SAMLAssertion": assertion,
	}))
	if err != nil {
		t.Fatalf("signed SAML assertion rejected: %v", err)
	}
	if resp.Data["Subject"] != "alice@example.com" {
		t.Fatalf("Subject = %v", resp.Data["Subject"])
	}
	if resp.Data["Issuer"] != testSAMLIssuer {
		t.Fatalf("Issuer = %v", resp.Data["Issuer"])
	}
	if resp.Data["Audience"] != testSAMLRecip {
		t.Fatalf("Audience = %v, want recipient %q", resp.Data["Audience"], testSAMLRecip)
	}
	if resp.Data["SubjectType"] != "persistent" {
		t.Fatalf("SubjectType = %v, want persistent", resp.Data["SubjectType"])
	}
	expectedQualifier := samlExpectedNameQualifier(testSAMLIssuer, testAccount, "corp")
	if resp.Data["NameQualifier"] != expectedQualifier {
		t.Fatalf("NameQualifier = %v, want %q", resp.Data["NameQualifier"], expectedQualifier)
	}
	if resp.Data["Credentials"].(map[string]any)["AccessKeyId"] == "" {
		t.Fatal("verified SAML response missing AccessKeyId")
	}
}

func TestSAMLRejectsInvalidAssertionsFailClosed(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	trust := samlTrustPolicy(testSAMLProvider, "")
	env := newSAMLSTSEnv(t, false, trust)
	f := env.fixture
	other := newSAMLTestFixture(t, testSAMLProvider, testSAMLIssuer)

	mutate := func(base samlAssertionOptions, fn func(*samlAssertionOptions)) string {
		opts := base
		fn(&opts)
		if opts.attributes != nil {
			cloned := map[string][]string{}
			for k, v := range opts.attributes {
				cloned[k] = append([]string(nil), v...)
			}
			opts.attributes = cloned
		}
		encoded, _ := buildSAMLAssertion(t, f, opts)
		return encoded
	}
	base := defaultSAMLOptions(f, fixed)

	cases := []struct {
		name      string
		assertion string
	}{
		{"unsigned", mutate(base, func(o *samlAssertionOptions) { o.sign = false })},
		{"malformed XML", base64.StdEncoding.EncodeToString([]byte("<saml:Assertion><unclosed>"))},
		{"not base64 or XML", "not-an-assertion"},
		{"wrong signing key", mutate(base, func(o *samlAssertionOptions) { o.signingKey = other.key })},
		{"tampered signed assertion", mutate(base, func(o *samlAssertionOptions) {
			o.tamperXML = func(xml string) string {
				return strings.Replace(xml, "alice@example.com", "mallory@example.com", 1)
			}
		})},
		{"wrong issuer", mutate(base, func(o *samlAssertionOptions) { o.issuer = "https://wrong-idp.example.test" })},
		{"wrong audience", mutate(base, func(o *samlAssertionOptions) { o.audience = "wrong-audience" })},
		{"wrong recipient", mutate(base, func(o *samlAssertionOptions) { o.recipient = "https://evil.example.test/saml" })},
		{"expired", mutate(base, func(o *samlAssertionOptions) {
			o.notBefore = fixed.Add(-10 * time.Minute)
			o.notOnOrAfter = fixed.Add(-1 * time.Second)
			o.confirmationExpiry = fixed.Add(-1 * time.Second)
		})},
		{"not yet valid", mutate(base, func(o *samlAssertionOptions) {
			o.notBefore = fixed.Add(time.Minute)
			o.notOnOrAfter = fixed.Add(10 * time.Minute)
			o.confirmationExpiry = fixed.Add(10 * time.Minute)
		})},
		{"expired subject confirmation", mutate(base, func(o *samlAssertionOptions) {
			o.confirmationExpiry = fixed.Add(-1 * time.Second)
		})},
		{"missing conditions", base64.StdEncoding.EncodeToString([]byte(
			`<saml:Assertion xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion" ID="_x" Version="2.0">` +
				`<saml:Issuer>` + testSAMLIssuer + `</saml:Issuer></saml:Assertion>`))},
		{"billion laughs DTD", base64.StdEncoding.EncodeToString([]byte(
			`<!DOCTYPE lolz [<!ENTITY lol "lol"><!ENTITY lol2 "&lol;&lol;&lol;&lol;&lol;&lol;&lol;&lol;&lol;&lol;">]>` +
				`<saml:Assertion xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion" ID="_x">&lol2;</saml:Assertion>`))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := env.stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
				"RoleArn":       "arn:aws:iam::123456789012:role/saml-role",
				"PrincipalArn":  testSAMLProvider,
				"SAMLAssertion": tc.assertion,
			}))
			assertInvalidIdentityToken(t, err, tc.name)
		})
	}
	// No session should have been minted by any rejected assertion.
	empty, err := env.sessions.IsEmpty(context.Background())
	if err != nil {
		t.Fatalf("IsEmpty: %v", err)
	}
	if !empty {
		t.Fatal("rejected SAML assertions minted a session")
	}
}

func TestSAMLUnconfiguredProviderAndUnsupportedSignatureCasesFailClosed(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	env := newSAMLSTSEnv(t, false, samlTrustPolicy(testSAMLProvider, ""))
	f := env.fixture
	assertion, _ := buildSAMLAssertion(t, f, defaultSAMLOptions(f, fixed))

	// A valid assertion for an unconfigured provider ARN is not trusted.
	_, err := env.stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn":       "arn:aws:iam::123456789012:role/saml-role",
		"PrincipalArn":  "arn:aws:iam::123456789012:saml-provider/other",
		"SAMLAssertion": assertion,
	}))
	assertInvalidIdentityToken(t, err, "unconfigured provider")

	// A trust policy principal mismatch is denied by trust evaluation.
	createRole(t, env.iamP, testAccount, "other-role", samlTrustPolicy("arn:aws:iam::123456789012:saml-provider/other", ""))
	_, err = env.stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn":       "arn:aws:iam::123456789012:role/other-role",
		"PrincipalArn":  testSAMLProvider,
		"SAMLAssertion": assertion,
	}))
	assertAccessDenied(t, err, "trust principal mismatch")

	// Missing PrincipalArn is denied under enforcement.
	_, err = env.stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn":       "arn:aws:iam::123456789012:role/saml-role",
		"SAMLAssertion": assertion,
	}))
	assertAccessDenied(t, err, "missing PrincipalArn")
}

func TestSAMLSoftModeAllowsVerificationAndTrustDenials(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	env := newSAMLSTSEnv(t, true, samlTrustPolicy(testSAMLProvider, ""))
	f := env.fixture

	// Invalid/unsigned assertion is logged but allowed in soft mode.
	unsignedOpts := defaultSAMLOptions(f, fixed)
	unsignedOpts.sign = false
	unsigned, _ := buildSAMLAssertion(t, f, unsignedOpts)
	if _, err := env.stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn":       "arn:aws:iam::123456789012:role/saml-role",
		"PrincipalArn":  testSAMLProvider,
		"SAMLAssertion": unsigned,
	})); err != nil {
		t.Fatalf("soft mode should allow verification failure: %v", err)
	}

	// Valid signed assertion against a role whose trust policy denies is also allowed in soft mode.
	denyTrust := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":{"Federated":"` +
		testSAMLProvider + `"},"Action":"sts:AssumeRoleWithSAML"}]}`
	createRole(t, env.iamP, testAccount, "deny-saml-role", denyTrust)
	valid, _ := buildSAMLAssertion(t, f, defaultSAMLOptions(f, fixed))
	if _, err := env.stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn":       "arn:aws:iam::123456789012:role/deny-saml-role",
		"PrincipalArn":  testSAMLProvider,
		"SAMLAssertion": valid,
	})); err != nil {
		t.Fatalf("soft mode should allow trust denial: %v", err)
	}
}

func TestSAMLConditionContextAttributesAndSessionTags(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	expectedQualifier := samlExpectedNameQualifier(testSAMLIssuer, testAccount, "corp")
	condition := `{"StringEquals":{"saml:iss":"` + testSAMLIssuer +
		`","saml:aud":"` + testSAMLRecip +
		`","saml:sub_type":"persistent","saml:namequalifier":"` + expectedQualifier +
		`","saml:mail":"alice@example.com","sts:RoleSessionName":"alice-session",` +
		`"aws:RequestTag/team":"platform"}}`
	trust := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Federated":"` + testSAMLProvider +
		`"},"Action":["sts:AssumeRoleWithSAML","sts:TagSession"],"Condition":` + condition + `}]}`
	env := newSAMLSTSEnv(t, false, trust)
	f := env.fixture

	opts := defaultSAMLOptions(f, fixed)
	opts.attributes["https://aws.amazon.com/SAML/Attributes/RoleSessionName"] = []string{"alice-session"}
	opts.attributes["https://aws.amazon.com/SAML/Attributes/PrincipalTag:team"] = []string{"platform"}
	opts.attributes["https://aws.amazon.com/SAML/Attributes/TransitiveTagKeys"] = []string{"team"}
	assertion, _ := buildSAMLAssertion(t, f, opts)

	// Use a session store we can inspect.
	sessions := sts.NewMemorySessionStore()
	stsP := sts.New(sessions)
	stsP.SetTrustPolicyResolver(env.iamP)
	stsP.SetEnforceTrustPolicies(true)
	if err := stsP.SetSAMLProviderConfigs(map[string]string{
		testSAMLProvider: f.metadataXML(),
	}); err != nil {
		t.Fatalf("SetSAMLProviderConfigs: %v", err)
	}
	resp, err := stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn":       "arn:aws:iam::123456789012:role/saml-role",
		"PrincipalArn":  testSAMLProvider,
		"SAMLAssertion": assertion,
	}))
	if err != nil {
		t.Fatalf("valid signed assertion with matching condition context rejected: %v", err)
	}
	cred := resp.Data["Credentials"].(map[string]any)
	sess, ok := sessions.GetSession(cred["AccessKeyId"].(string))
	if !ok {
		t.Fatal("session was not persisted")
	}
	if sess.RoleSessionName != "alice-session" {
		t.Fatalf("session name = %q, want alice-session", sess.RoleSessionName)
	}
	if sess.Tags["team"].Value != "platform" {
		t.Fatalf("session tags = %+v, want team=platform", sess.Tags)
	}
	if len(sess.TransitiveTags) != 1 || sess.TransitiveTags[0] != "team" {
		t.Fatalf("transitive tags = %v, want [team]", sess.TransitiveTags)
	}

	// Matching required tag but omitting TagSession permission must be denied.
	noTagTrust := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Federated":"` + testSAMLProvider +
		`"},"Action":"sts:AssumeRoleWithSAML"}]}`
	createRole(t, env.iamP, testAccount, "no-tag-role", noTagTrust)
	_, err = stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn":       "arn:aws:iam::123456789012:role/no-tag-role",
		"PrincipalArn":  testSAMLProvider,
		"SAMLAssertion": assertion,
	}))
	assertAccessDenied(t, err, "tag session permission required")

	// Attribute value mismatch fails the trust condition.
	badOpts := defaultSAMLOptions(f, fixed)
	badOpts.attributes["mail"] = []string{"bob@example.com"}
	badOpts.attributes["https://aws.amazon.com/SAML/Attributes/RoleSessionName"] = []string{"alice-session"}
	badOpts.attributes["https://aws.amazon.com/SAML/Attributes/PrincipalTag:team"] = []string{"platform"}
	badAssertion, _ := buildSAMLAssertion(t, f, badOpts)
	_, err = stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn":       "arn:aws:iam::123456789012:role/saml-role",
		"PrincipalArn":  testSAMLProvider,
		"SAMLAssertion": badAssertion,
	}))
	assertAccessDenied(t, err, "attribute condition mismatch")
}

func TestSAMLSourceIdentityRequiresTrustPermissionAndPersists(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	trustAllowSource := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Federated":"` +
		testSAMLProvider + `"},"Action":["sts:AssumeRoleWithSAML","sts:SetSourceIdentity"]}]}`
	env := newSAMLSTSEnv(t, false, trustAllowSource)
	f := env.fixture
	opts := defaultSAMLOptions(f, fixed)
	opts.attributes["https://aws.amazon.com/SAML/Attributes/SourceIdentity"] = []string{"Diego"}
	assertion, _ := buildSAMLAssertion(t, f, opts)

	sessions := sts.NewMemorySessionStore()
	stsP := sts.New(sessions)
	stsP.SetTrustPolicyResolver(env.iamP)
	stsP.SetEnforceTrustPolicies(true)
	if err := stsP.SetSAMLProviderConfigs(map[string]string{testSAMLProvider: f.metadataXML()}); err != nil {
		t.Fatalf("SetSAMLProviderConfigs: %v", err)
	}
	resp, err := stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn":       "arn:aws:iam::123456789012:role/saml-role",
		"PrincipalArn":  testSAMLProvider,
		"SAMLAssertion": assertion,
	}))
	if err != nil {
		t.Fatalf("source identity allowed by trust rejected: %v", err)
	}
	cred := resp.Data["Credentials"].(map[string]any)
	sess, ok := sessions.GetSession(cred["AccessKeyId"].(string))
	if !ok || sess.SourceIdentity != "Diego" {
		t.Fatalf("session source identity = %q (ok=%v), want Diego", sess.SourceIdentity, ok)
	}

	// A role without sts:SetSourceIdentity must reject an assertion setting it.
	createRole(t, env.iamP, testAccount, "plain-saml-role", samlTrustPolicy(testSAMLProvider, ""))
	_, err = stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn":       "arn:aws:iam::123456789012:role/plain-saml-role",
		"PrincipalArn":  testSAMLProvider,
		"SAMLAssertion": assertion,
	}))
	assertAccessDenied(t, err, "set source identity permission required")
}

func TestSAMLConfigParsingMetadataAndCertificates(t *testing.T) {
	f := newSAMLTestFixture(t, testSAMLProvider, testSAMLIssuer)
	metadata := f.metadataXML()
	cases := map[string]string{
		"metadata xml":       metadata,
		"metadata base64":    base64.StdEncoding.EncodeToString([]byte(metadata)),
		"issuer cert base64": f.issuer + "|" + f.certBase64,
		"issuer cert pem":    f.issuer + "|" + pemEncodeCert(f.certDER),
	}
	for name, config := range cases {
		t.Run(name, func(t *testing.T) {
			anchors, err := sts.ParseSAMLProviderConfigs(map[string]string{testSAMLProvider: config})
			if err != nil {
				t.Fatalf("ParseSAMLProviderConfigs: %v", err)
			}
			anchor, ok := anchors[testSAMLProvider]
			if !ok || anchor.Issuer != testSAMLIssuer || len(anchor.Certificates) != 1 {
				t.Fatalf("anchor = %+v, ok=%v", anchor, ok)
			}
		})
	}
	for name, config := range map[string]string{
		"empty":        "",
		"no issuer":    "|" + f.certBase64,
		"bad cert":     f.issuer + "|not-a-cert",
		"bare cert":    f.certBase64,
		"bad metadata": "<not-metadata/>",
		"no entity id": `<md:EntityDescriptor xmlns:md="urn:oasis:names:tc:SAML:2.0:metadata"></md:EntityDescriptor>`,
	} {
		t.Run("reject "+name, func(t *testing.T) {
			if _, err := sts.ParseSAMLProviderConfigs(map[string]string{testSAMLProvider: config}); err == nil {
				t.Fatalf("expected error for %s", name)
			}
		})
	}
}

func pemEncodeCert(der []byte) string {
	return "-----BEGIN CERTIFICATE-----\n" + base64.StdEncoding.EncodeToString(der) + "\n-----END CERTIFICATE-----\n"
}

func TestSAMLSignedResponseWrapperAndHiddenSignatureElements(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	env := newSAMLSTSEnv(t, false, samlTrustPolicy(testSAMLProvider, ""))
	f := env.fixture
	_, assertionXML := buildSAMLAssertion(t, f, defaultSAMLOptions(f, fixed))

	wrapped := `<samlp:Response xmlns:samlp="urn:oasis:names:tc:SAML:2.0:protocol" ID="_resp" IssueInstant="` +
		fixed.Format(time.RFC3339) + `" Version="2.0">` +
		`<samlp:Status><samlp:StatusCode Value="urn:oasis:names:tc:SAML:2.0:status:Success"></samlp:StatusCode></samlp:Status>` +
		assertionXML + `</samlp:Response>`
	resp, err := env.stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn":       "arn:aws:iam::123456789012:role/saml-role",
		"PrincipalArn":  testSAMLProvider,
		"SAMLAssertion": base64.StdEncoding.EncodeToString([]byte(wrapped)),
	}))
	if err != nil {
		t.Fatalf("signed assertion inside Response rejected: %v", err)
	}
	if resp.Data["Subject"] != "alice@example.com" {
		t.Fatalf("Subject = %v", resp.Data["Subject"])
	}

	// Elements hidden inside ds:Signature/ds:Object are outside the signed
	// assertion body and must not be read as claims.
	forged := `<ds:Object><saml:AttributeStatement xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion">` +
		`<saml:Attribute Name="mail"><saml:AttributeValue>forged@example.com</saml:AttributeValue></saml:Attribute>` +
		`</saml:AttributeStatement></ds:Object>`
	hiddenXML := strings.Replace(assertionXML, `</ds:Signature>`, forged+`</ds:Signature>`, 1)
	if hiddenXML == assertionXML {
		t.Fatal("failed to inject ds:Object into signature")
	}
	condition := `{"StringEquals":{"saml:mail":"alice@example.com"}}`
	createRole(t, env.iamP, testAccount, "mail-role", samlTrustPolicy(testSAMLProvider, condition))
	if _, err := env.stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn":       "arn:aws:iam::123456789012:role/mail-role",
		"PrincipalArn":  testSAMLProvider,
		"SAMLAssertion": base64.StdEncoding.EncodeToString([]byte(hiddenXML)),
	})); err != nil {
		t.Fatalf("signed assertion with hidden ds:Object rejected: %v", err)
	}
}

func samlExpectedNameQualifier(issuer, accountID, friendlyName string) string {
	sum := sha1.Sum([]byte(issuer + accountID + "/" + friendlyName))
	return base64.StdEncoding.EncodeToString(sum[:])
}

func TestSAMLRawXMLInputAndPartitionBinding(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	env := newSAMLSTSEnv(t, false, samlTrustPolicy(testSAMLProvider, ""))
	f := env.fixture
	_, rawXML := buildSAMLAssertion(t, f, defaultSAMLOptions(f, fixed))
	if _, err := env.stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn":       "arn:aws:iam::123456789012:role/saml-role",
		"PrincipalArn":  testSAMLProvider,
		"SAMLAssertion": rawXML,
	})); err != nil {
		t.Fatalf("raw XML assertion input rejected: %v", err)
	}

	// Mismatched partition audience/recipient rejects even with valid signature.
	opts := defaultSAMLOptions(f, fixed)
	opts.recipient = "https://signin.amazonaws-us-gov.com/saml"
	assertion, _ := buildSAMLAssertion(t, f, opts)
	_, err := env.stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn":       "arn:aws:iam::123456789012:role/saml-role",
		"PrincipalArn":  testSAMLProvider,
		"SAMLAssertion": assertion,
	}))
	assertInvalidIdentityToken(t, err, "wrong partition recipient")

	opts = defaultSAMLOptions(f, fixed)
	opts.audience = "urn:amazon:webservices:govcloud"
	assertion, _ = buildSAMLAssertion(t, f, opts)
	_, err = env.stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn":       "arn:aws:iam::123456789012:role/saml-role",
		"PrincipalArn":  testSAMLProvider,
		"SAMLAssertion": assertion,
	}))
	assertInvalidIdentityToken(t, err, "wrong partition audience")
}

func TestSAMLResponseRootSignatureSuccessAndFailure(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	env := newSAMLSTSEnv(t, false, samlTrustPolicy(testSAMLProvider, ""))
	f := env.fixture
	opts := defaultSAMLOptions(f, fixed)
	opts.sign = false
	_, assertionXML := buildSAMLAssertion(t, f, opts)

	signedResponse, responseID := buildResponseRootSignedXML(t, f, assertionXML, fixed, f.key)
	resp, err := env.stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn":       "arn:aws:iam::123456789012:role/saml-role",
		"PrincipalArn":  testSAMLProvider,
		"SAMLAssertion": base64.StdEncoding.EncodeToString([]byte(signedResponse)),
	}))
	if err != nil {
		t.Fatalf("Response-root signed assertion rejected: %v", err)
	}
	if resp.Data["Subject"] != "alice@example.com" {
		t.Fatalf("Subject = %v", resp.Data["Subject"])
	}

	// Tampering with the covered assertion invalidates the Response signature.
	tampered := strings.Replace(signedResponse, "alice@example.com", "mallory@example.com", 1)
	if tampered == signedResponse {
		t.Fatal("failed to tamper Response assertion")
	}
	_, err = env.stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn":       "arn:aws:iam::123456789012:role/saml-role",
		"PrincipalArn":  testSAMLProvider,
		"SAMLAssertion": base64.StdEncoding.EncodeToString([]byte(tampered)),
	}))
	assertInvalidIdentityToken(t, err, "tampered Response-root signature")
	_ = responseID

	// A Response-root signature with the wrong key must be rejected.
	wrongKey := newSAMLTestFixture(t, testSAMLProvider, testSAMLIssuer)
	badSigned, _ := buildResponseRootSignedXML(t, f, assertionXML, fixed, wrongKey.key)
	_, err = env.stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn":       "arn:aws:iam::123456789012:role/saml-role",
		"PrincipalArn":  testSAMLProvider,
		"SAMLAssertion": base64.StdEncoding.EncodeToString([]byte(badSigned)),
	}))
	assertInvalidIdentityToken(t, err, "Response-root wrong signing key")
}

func buildResponseRootSignedXML(t *testing.T, f *samlTestFixture, assertionXML string, now time.Time, key *rsa.PrivateKey) (string, string) {
	t.Helper()
	responseID := "_resp_" + randomHex(4)
	unsigned := `<samlp:Response xmlns:samlp="urn:oasis:names:tc:SAML:2.0:protocol" ID="` + xmlAttrEscape(responseID) +
		`" IssueInstant="` + now.Format(time.RFC3339) + `" Version="2.0">` +
		`<samlp:Status><samlp:StatusCode Value="urn:oasis:names:tc:SAML:2.0:status:Success"></samlp:StatusCode></samlp:Status>` +
		assertionXML + `</samlp:Response>`
	digest := sha256.Sum256([]byte(unsigned))
	digestB64 := base64.StdEncoding.EncodeToString(digest[:])
	signedInfoInner := `<ds:CanonicalizationMethod Algorithm="http://www.w3.org/2001/10/xml-exc-c14n#"></ds:CanonicalizationMethod>` +
		`<ds:SignatureMethod Algorithm="http://www.w3.org/2001/04/xmldsig-more#rsa-sha256"></ds:SignatureMethod>` +
		`<ds:Reference URI="#` + xmlAttrEscape(responseID) + `"><ds:Transforms>` +
		`<ds:Transform Algorithm="http://www.w3.org/2000/09/xmldsig#enveloped-signature"></ds:Transform>` +
		`<ds:Transform Algorithm="http://www.w3.org/2001/10/xml-exc-c14n#"></ds:Transform>` +
		`</ds:Transforms>` +
		`<ds:DigestMethod Algorithm="http://www.w3.org/2001/04/xmlenc#sha256"></ds:DigestMethod>` +
		`<ds:DigestValue>` + digestB64 + `</ds:DigestValue></ds:Reference>`
	canonicalSignedInfo := `<ds:SignedInfo xmlns:ds="http://www.w3.org/2000/09/xmldsig#">` + signedInfoInner + `</ds:SignedInfo>`
	signedInfoHash := sha256.Sum256([]byte(canonicalSignedInfo))
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, signedInfoHash[:])
	if err != nil {
		t.Fatalf("sign Response SignedInfo: %v", err)
	}
	signatureXML := `<ds:Signature xmlns:ds="http://www.w3.org/2000/09/xmldsig#"><ds:SignedInfo>` + signedInfoInner +
		`</ds:SignedInfo><ds:SignatureValue>` + base64.StdEncoding.EncodeToString(sig) + `</ds:SignatureValue></ds:Signature>`
	insertAt := strings.Index(unsigned, `>`)
	insertAt++
	signed := unsigned[:insertAt] + signatureXML + unsigned[insertAt:]
	return signed, responseID
}

func TestSAMLDuplicateIDRejection(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	env := newSAMLSTSEnv(t, false, samlTrustPolicy(testSAMLProvider, ""))
	f := env.fixture
	_, assertionXML := buildSAMLAssertion(t, f, defaultSAMLOptions(f, fixed))
	idStart := strings.Index(assertionXML, `ID="`)
	if idStart < 0 {
		t.Fatal("assertion ID missing")
	}
	idEnd := strings.Index(assertionXML[idStart+4:], `"`)
	assertionID := assertionXML[idStart+4 : idStart+4+idEnd]
	dup := `<samlp:Response xmlns:samlp="urn:oasis:names:tc:SAML:2.0:protocol" ID="` + xmlAttrEscape(assertionID) +
		`" IssueInstant="` + fixed.Format(time.RFC3339) + `" Version="2.0">` + assertionXML + `</samlp:Response>`
	_, err := env.stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn":       "arn:aws:iam::123456789012:role/saml-role",
		"PrincipalArn":  testSAMLProvider,
		"SAMLAssertion": base64.StdEncoding.EncodeToString([]byte(dup)),
	}))
	assertInvalidIdentityToken(t, err, "duplicate ID")
}

func TestSAMLInvalidSourceIdentityRejected(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	trust := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Federated":"` + testSAMLProvider +
		`"},"Action":["sts:AssumeRoleWithSAML","sts:SetSourceIdentity"]}]}`
	env := newSAMLSTSEnv(t, false, trust)
	f := env.fixture
	for _, value := range []string{"", "D", strings.Repeat("a", 257), "bad identity", "aws:admin", "aws:", "a\tb"} {
		opts := defaultSAMLOptions(f, fixed)
		opts.attributes["https://aws.amazon.com/SAML/Attributes/SourceIdentity"] = []string{value}
		assertion, _ := buildSAMLAssertion(t, f, opts)
		_, err := env.stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
			"RoleArn":       "arn:aws:iam::123456789012:role/saml-role",
			"PrincipalArn":  testSAMLProvider,
			"SAMLAssertion": assertion,
		}))
		assertInvalidIdentityToken(t, err, "invalid SourceIdentity "+value)
	}
}

func TestSAMLCertificateValidityAndKeyUsage(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	cases := []struct {
		name      string
		notBefore time.Time
		notAfter  time.Time
		keyUsage  x509.KeyUsage
	}{
		{"expired", fixed.Add(-48 * time.Hour), fixed.Add(-time.Hour), x509.KeyUsageDigitalSignature},
		{"not yet valid", fixed.Add(time.Hour), fixed.Add(48 * time.Hour), x509.KeyUsageDigitalSignature},
		{"missing digital signature usage", fixed.Add(-48 * time.Hour), fixed.Add(48 * time.Hour), x509.KeyUsageKeyEncipherment},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newSAMLSTSEnv(t, false, samlTrustPolicy(testSAMLProvider, ""))
			f := newSAMLTestFixtureWithCert(t, testSAMLProvider, testSAMLIssuer, tc.notBefore, tc.notAfter, tc.keyUsage)
			if err := env.stsP.SetSAMLProviderConfigs(map[string]string{testSAMLProvider: f.metadataXML()}); err != nil {
				t.Fatalf("SetSAMLProviderConfigs: %v", err)
			}
			assertion, _ := buildSAMLAssertion(t, f, defaultSAMLOptions(f, fixed))
			_, err := env.stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
				"RoleArn":       "arn:aws:iam::123456789012:role/saml-role",
				"PrincipalArn":  testSAMLProvider,
				"SAMLAssertion": assertion,
			}))
			assertInvalidIdentityToken(t, err, tc.name)
		})
	}
}

func TestSAMLPartitionMismatchRejectedForProviderPartitions(t *testing.T) {
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: fixed})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })

	trust := samlTrustPolicy("arn:aws-us-gov:iam::123456789012:saml-provider/corp", "")
	resources := store.NewMemoryResourceStore()
	sessions := sts.NewMemorySessionStore()
	iamP := iamprovider.New(resources)
	createRole(t, iamP, testAccount, "gov-role", trust)
	providerARN := "arn:aws-us-gov:iam::123456789012:saml-provider/corp"
	f := newSAMLTestFixture(t, providerARN, testSAMLIssuer)
	stsP := sts.New(sessions)
	stsP.SetTrustPolicyResolver(iamP)
	stsP.SetEnforceTrustPolicies(true)
	if err := stsP.SetSAMLProviderConfigs(map[string]string{providerARN: f.metadataXML()}); err != nil {
		t.Fatalf("SetSAMLProviderConfigs: %v", err)
	}

	opts := defaultSAMLOptions(f, fixed)
	opts.audience = "urn:amazon:webservices:govcloud"
	opts.recipient = "https://signin.amazonaws-us-gov.com/saml"
	assertion, _ := buildSAMLAssertion(t, f, opts)
	// Role ARN partition must also be gov for realistic request; trust uses gov provider, role exists in aws account key.
	roleArn := "arn:aws:iam::123456789012:role/gov-role"
	if _, err := stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn":       roleArn,
		"PrincipalArn":  providerARN,
		"SAMLAssertion": assertion,
	})); err != nil {
		t.Fatalf("GovCloud assertion rejected: %v", err)
	}

	opts.audience = "urn:amazon:webservices"
	opts.recipient = "https://signin.aws.amazon.com/saml"
	bad, _ := buildSAMLAssertion(t, f, opts)
	_, err := stsP.Routes()["STS.AssumeRoleWithSAML"](context.Background(), integrationNR(testAccount, "", map[string]any{
		"RoleArn":       roleArn,
		"PrincipalArn":  providerARN,
		"SAMLAssertion": bad,
	}))
	assertInvalidIdentityToken(t, err, "commercial audience/recipient under GovCloud provider")
}
