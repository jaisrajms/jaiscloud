package auth

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Known SigV4 canonicalization vectors produced by independent AWS SigV4
// signers for fixed request shapes. The expected signatures pin the canonical
// request, string-to-sign and signing-key derivation.
func TestSigV4KnownVectors(t *testing.T) {
	const (
		secret    = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"
		amzDate   = "20260101T000000Z"
		scopeDate = "20260101"
		region    = "us-east-1"
		host      = "localhost:4566"
	)

	tests := []struct {
		name          string
		method        string
		rawPath       string
		rawQuery      string
		signedHeaders string
		headers       map[string]string
		body          string
		service       string
		signature     string
	}{
		{
			name:          "query request",
			method:        http.MethodPost,
			rawPath:       "/",
			signedHeaders: "content-type;host;x-amz-date",
			headers: map[string]string{
				"content-type": "application/x-www-form-urlencoded; charset=utf-8",
			},
			body:      "Action=GetCallerIdentity&Version=2011-06-15",
			service:   "sts",
			signature: "5df4b2dd1edf5b1846612118237772601820753b9d87d8214afbad7e2d70d522",
		},
		{
			name:          "json target request",
			method:        http.MethodPost,
			rawPath:       "/",
			signedHeaders: "content-type;host;x-amz-date;x-amz-target",
			headers: map[string]string{
				"content-type": "application/x-amz-json-1.0",
				"x-amz-target": "AmazonSQS.ListQueues",
			},
			body:      "{}",
			service:   "sqs",
			signature: "969501491602b1e686863668c36b1049fb733134484fe49487e1f6a8e0b2dc27",
		},
		{
			name:          "escaped rest path",
			method:        http.MethodGet,
			rawPath:       "/2015-03-31/functions/arn%3Aaws%3Alambda%3Aus-east-1%3A000000000000%3Afunction%3Amy-fn/configuration",
			rawQuery:      "Qualifier=v1",
			signedHeaders: "host;x-amz-date",
			service:       "lambda",
			signature:     "52dde5d043128b9bef236aeea1158ab5ee3712d75e436b01fff35b3ed0dbc962",
		},
		{
			name:          "rest query canonicalization",
			method:        http.MethodGet,
			rawPath:       "/schedule-groups",
			rawQuery:      "NamePrefix=a%20b%2Bc&MaxResults=5",
			signedHeaders: "host;x-amz-date",
			service:       "scheduler",
			signature:     "6882cb650943c3c5770a1b6fe60091fa72f5a628948df4c7aae4fa4da5772da8",
		},
		{
			name:          "session token header",
			method:        http.MethodPost,
			rawPath:       "/",
			signedHeaders: "content-type;host;x-amz-date;x-amz-security-token;x-amz-target",
			headers: map[string]string{
				"content-type":         "application/x-amz-json-1.1",
				"x-amz-target":         "TrentService.ListKeys",
				"x-amz-security-token": "session-token-value",
			},
			body:      `{"Limit":10}`,
			service:   "kms",
			signature: "5feaffc90be139e5f4288e442918fb838d1ef12f334d84ab292491f27535e800",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			scope := CredentialScope{
				AccessKeyID: "AKIDEXAMPLE",
				Date:        scopeDate,
				Region:      region,
				Service:     tc.service,
			}
			get := func(name string) string {
				switch name {
				case "host":
					return host
				case "x-amz-date":
					return amzDate
				default:
					return tc.headers[name]
				}
			}
			canonicalHeaders := CanonicalHeaders(tc.signedHeaders, get)
			canonicalQuery := CanonicalQueryString(tc.rawQuery, false)
			canonicalURI := CanonicalURI(tc.service, tc.rawPath)
			if !SignatureMatches(secret, scope, amzDate, tc.method,
				canonicalURI, canonicalQuery, canonicalHeaders, tc.signedHeaders,
				SHA256Hex([]byte(tc.body)), tc.signature) {
				t.Fatalf("known vector did not verify: canonical URI=%q query=%q headers=%q",
					canonicalURI, canonicalQuery, canonicalHeaders)
			}
		})
	}
}

// TestSigV4AWSDocumentationIAMVector pins the worked SigV4 example from the
// AWS IAM documentation (ListUsers, 2015-08-30).
func TestSigV4AWSDocumentationIAMVector(t *testing.T) {
	const (
		secret    = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"
		amzDate   = "20150830T123600Z"
		scopeDate = "20150830"
		region    = "us-east-1"
		service   = "iam"
		signature = "5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7"
	)
	scope := CredentialScope{AccessKeyID: "AKIDEXAMPLE", Date: scopeDate, Region: region, Service: service}
	signedHeaders := "content-type;host;x-amz-date"
	headers := func(name string) string {
		switch name {
		case "content-type":
			return "application/x-www-form-urlencoded; charset=utf-8"
		case "host":
			return "iam.amazonaws.com"
		case "x-amz-date":
			return amzDate
		}
		return ""
	}
	if !SignatureMatches(secret, scope, amzDate, http.MethodGet, "/",
		"Action=ListUsers&Version=2010-05-08",
		CanonicalHeaders(signedHeaders, headers),
		signedHeaders, SHA256Hex(nil), signature) {
		t.Fatal("AWS documentation IAM vector did not verify")
	}
}

func TestSigV4KnownVectorsRejectWrongSecretBodyAndService(t *testing.T) {
	const (
		secret    = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"
		amzDate   = "20260101T000000Z"
		scopeDate = "20260101"
		region    = "us-east-1"
		host      = "localhost:4566"
		signature = "969501491602b1e686863668c36b1049fb733134484fe49487e1f6a8e0b2dc27"
	)
	signedHeaders := "content-type;host;x-amz-date;x-amz-target"
	headers := map[string]string{
		"content-type": "application/x-amz-json-1.0",
		"x-amz-target": "AmazonSQS.ListQueues",
	}
	get := func(name string) string {
		switch name {
		case "host":
			return host
		case "x-amz-date":
			return amzDate
		default:
			return headers[name]
		}
	}
	canonicalHeaders := CanonicalHeaders(signedHeaders, get)
	canonicalQuery := CanonicalQueryString("", false)
	bodyHash := SHA256Hex([]byte("{}"))

	check := func(secretKey, service, payloadHash string) bool {
		scope := CredentialScope{AccessKeyID: "AKIDEXAMPLE", Date: scopeDate, Region: region, Service: service}
		return SignatureMatches(secretKey, scope, amzDate, http.MethodPost, "/", canonicalQuery,
			canonicalHeaders, signedHeaders, payloadHash, signature)
	}
	if check("not-the-secret", "sqs", bodyHash) {
		t.Fatal("wrong secret verified")
	}
	if check(secret, "sqs", SHA256Hex([]byte("{\"tampered\":true}"))) {
		t.Fatal("replaced body verified")
	}
	if check(secret, "kms", bodyHash) {
		t.Fatal("signature for another service verified")
	}
}

func TestCanonicalizationHelpers(t *testing.T) {
	if got := CanonicalURI("lambda", ""); got != "/" {
		t.Fatalf("CanonicalURI(lambda, \"\") = %q", got)
	}
	if got := CanonicalURI("lambda", "/schedule-groups/default"); got != "/schedule-groups/default" {
		t.Fatalf("plain non-S3 canonical URI = %q", got)
	}
	if got := CanonicalURI("lambda", "/functions/a%3Ab"); got != "/functions/a%253Ab" {
		t.Fatalf("escaped non-S3 canonical URI = %q", got)
	}
	if got := CanonicalURI("s3", "/bucket/a%2Fb"); got != "/bucket/a%2Fb" {
		t.Fatalf("S3 canonical URI = %q, want raw wire path", got)
	}

	q := CanonicalQueryString("b=2&a=1&a=0&Empty=&Plus=a%2Bb&Space=a%20b", false)
	want := "Empty=&Plus=a%2Bb&Space=a%20b&a=0&a=1&b=2"
	if q != want {
		t.Fatalf("CanonicalQueryString = %q, want %q", q, want)
	}
	q = CanonicalQueryString("X-Amz-Signature=abc&X-Amz-Date=20150830T123600Z", true)
	if q != "X-Amz-Date=20150830T123600Z" {
		t.Fatalf("presigned canonical query = %q", q)
	}

	h := CanonicalHeaders("Host;X-Amz-Date", func(name string) string {
		switch name {
		case "host":
			return " example.com:4566 "
		case "x-amz-date":
			return "20260101T000000Z"
		}
		return ""
	})
	if h != "Host:example.com:4566\nX-Amz-Date:20260101T000000Z\n" {
		t.Fatalf("canonical headers = %q", h)
	}
}

func newTestVerifier(now time.Time) *Verifier {
	resolver := &Resolver{
		Now:                 func() time.Time { return now },
		DefaultAccountID:    "000000000000",
		RootAccessKeyID:     DefaultRootAccessKeyID,
		RootSecretAccessKey: DefaultRootSecretAccessKey,
	}
	v := NewVerifier(resolver)
	v.Now = func() time.Time { return now }
	return v
}

// signRequest signs a test request with SigV4 using the deterministic
// per-service canonical URI, setting the signed headers on the request.
func signRequest(t *testing.T, r *http.Request, body []byte, accessKey, secretKey, region, service string, signedAt time.Time, extraSigned map[string]string) string {
	t.Helper()
	return signRequestWithPayloadHash(t, r, SHA256Hex(body), accessKey, secretKey, region, service, signedAt, extraSigned)
}

func signRequestWithPayloadHash(t *testing.T, r *http.Request, payloadHash, accessKey, secretKey, region, service string, signedAt time.Time, extraSigned map[string]string) string {
	t.Helper()
	amzDate := signedAt.UTC().Format(amzDateLayout)
	scopeDate := amzDate[:8]
	headers := map[string]string{
		"host":       r.Host,
		"x-amz-date": amzDate,
	}
	r.Header.Set("X-Amz-Date", amzDate)
	for k, v := range extraSigned {
		lk := strings.ToLower(k)
		headers[lk] = v
		if lk != "host" && lk != "x-amz-date" {
			r.Header.Set(k, v)
		}
	}
	names := make([]string, 0, len(headers))
	for k := range headers {
		names = append(names, k)
	}
	sort.Strings(names)
	signedHeaders := strings.Join(names, ";")
	canonicalHeaders := CanonicalHeaders(signedHeaders, func(name string) string {
		if name == "content-length" {
			if v := r.Header.Get("Content-Length"); v != "" {
				return v
			}
			return strconv.FormatInt(r.ContentLength, 10)
		}
		return headers[name]
	})
	canonicalQuery := CanonicalQueryString(r.URL.RawQuery, false)
	scope := CredentialScope{AccessKeyID: accessKey, Date: scopeDate, Region: region, Service: service}
	canonicalURI := CanonicalURI(service, requestRawPath(r))
	canonical := r.Method + "\n" + canonicalURI + "\n" + canonicalQuery + "\n" +
		canonicalHeaders + "\n" + signedHeaders + "\n" + payloadHash
	stringToSign := AlgorithmSigV4 + "\n" + amzDate + "\n" + scope.CredentialScopeString() + "\n" + SHA256Hex([]byte(canonical))
	sig := fmt.Sprintf("%x", HMACSHA256(DeriveSigningKey(secretKey, scopeDate, region, service), []byte(stringToSign)))
	r.Header.Set("Authorization", AlgorithmSigV4+" Credential="+accessKey+"/"+scope.CredentialScopeString()+
		", SignedHeaders="+signedHeaders+", Signature="+sig)
	return sig
}

func TestVerifyRequestHeaderSuccessAndFailures(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	body := []byte(`{"QueueName":"q"}`)
	req := httptest.NewRequest(http.MethodPost, "http://localhost:4566/", strings.NewReader(string(body)))
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "AmazonSQS.CreateQueue")
	req.ContentLength = int64(len(body))
	req.Header.Set("X-Amz-Content-Sha256", SHA256Hex(body))
	signRequest(t, req, body, "test", "test", "us-east-1", "sqs", now, map[string]string{
		"content-type":         "application/x-amz-json-1.0",
		"x-amz-target":         "AmazonSQS.CreateQueue",
		"x-amz-content-sha256": SHA256Hex(body),
	})

	v := newTestVerifier(now)
	cred, err := v.VerifyRequest(context.Background(), req, VerifyOptions{ExpectedService: "sqs", Body: body})
	if err != nil {
		t.Fatalf("VerifyRequest failed: %v", err)
	}
	if cred == nil || cred.Kind != PrincipalRoot || cred.AccountID != "000000000000" {
		t.Fatalf("credential = %+v", cred)
	}

	tampered := req.Clone(req.Context())
	tampered.Header.Set("X-Amz-Target", "AmazonSQS.DeleteQueue")
	if _, err := v.VerifyRequest(context.Background(), tampered, VerifyOptions{ExpectedService: "sqs", Body: body}); err == nil || err.Kind != KindSignatureMismatch {
		t.Fatalf("tampered signed header error = %+v, want signature mismatch", err)
	}

	// Mutating an unsigned X-Amz-* header on an otherwise valid signed request
	// must be refused because all present X-Amz-* headers must be signed.
	unsignedTargetBody := []byte("{}")
	unsignedTarget := httptest.NewRequest(http.MethodPost, "http://localhost:4566/", strings.NewReader(string(unsignedTargetBody)))
	unsignedTarget.Header.Set("Content-Type", "application/x-amz-json-1.0")
	unsignedTarget.ContentLength = int64(len(unsignedTargetBody))
	signRequest(t, unsignedTarget, unsignedTargetBody, "test", "test", "us-east-1", "sqs", now, map[string]string{
		"content-type": "application/x-amz-json-1.0",
	})
	unsignedTarget.Header.Set("X-Amz-Target", "AmazonSQS.DeleteQueue")
	if _, err := v.VerifyRequest(context.Background(), unsignedTarget, VerifyOptions{ExpectedService: "sqs", Body: unsignedTargetBody}); err == nil || err.Kind != KindIncomplete || err.Reason != "headers_not_signed" {
		t.Fatalf("unsigned x-amz header error = %+v, want incomplete headers_not_signed", err)
	}

	if _, err := v.VerifyRequest(context.Background(), req, VerifyOptions{ExpectedService: "sqs", Body: []byte(`{"QueueName":"evil"}`)}); err == nil || err.Kind != KindSignatureMismatch {
		t.Fatalf("tampered body error = %+v, want signature mismatch", err)
	}

	badReq := httptest.NewRequest(http.MethodPost, "http://localhost:4566/", strings.NewReader(string(body)))
	badReq.Header.Set("Content-Type", "application/x-amz-json-1.0")
	badReq.Header.Set("X-Amz-Target", "AmazonSQS.CreateQueue")
	signRequest(t, badReq, body, "test", "not-the-secret", "us-east-1", "sqs", now, map[string]string{
		"content-type": "application/x-amz-json-1.0",
		"x-amz-target": "AmazonSQS.CreateQueue",
	})
	if _, err := v.VerifyRequest(context.Background(), badReq, VerifyOptions{ExpectedService: "sqs", Body: body}); err == nil || err.Kind != KindSignatureMismatch {
		t.Fatalf("wrong secret error = %+v", err)
	}
	if _, err := v.VerifyRequest(context.Background(), req, VerifyOptions{ExpectedService: "kms", Body: body}); err == nil || err.Kind != KindScopeMismatch {
		t.Fatalf("wrong service error = %+v", err)
	}

	// Configured-region mismatch from Verifier.ExpectedRegion and per-request
	// VerifyOptions.ExpectedRegion.
	v.ExpectedRegion = "eu-west-1"
	if _, err := v.VerifyRequest(context.Background(), req, VerifyOptions{ExpectedService: "sqs", Body: body}); err == nil || err.Kind != KindScopeMismatch || err.Reason != "scope_region_mismatch" {
		t.Fatalf("region mismatch error = %+v, want scope_region_mismatch", err)
	}
	v.ExpectedRegion = "us-east-1"
	if _, err := v.VerifyRequest(context.Background(), req, VerifyOptions{ExpectedService: "sqs", Body: body, ExpectedRegion: "ap-south-1"}); err == nil || err.Kind != KindScopeMismatch {
		t.Fatalf("per-request region mismatch error = %+v", err)
	}

	unsigned := httptest.NewRequest(http.MethodPost, "http://localhost:4566/", strings.NewReader("{}"))
	if cred, err := v.VerifyRequest(context.Background(), unsigned, VerifyOptions{ExpectedService: "sqs", Body: []byte("{}")}); cred != nil || err != nil {
		t.Fatalf("unsigned request = (%+v, %+v), want pass-through", cred, err)
	}
}

func TestVerifyRequestClockSkewAndPresignExpiry(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	v := newTestVerifier(now)

	signedReq := func(at time.Time) *http.Request {
		r := httptest.NewRequest(http.MethodPost, "http://localhost:4566/", strings.NewReader("{}"))
		r.Header.Set("Content-Type", "application/x-amz-json-1.0")
		r.Header.Set("X-Amz-Target", "AmazonSQS.ListQueues")
		signRequest(t, r, []byte("{}"), "test", "test", "us-east-1", "sqs", at, map[string]string{
			"content-type": "application/x-amz-json-1.0",
			"x-amz-target": "AmazonSQS.ListQueues",
		})
		return r
	}
	if _, err := v.VerifyRequest(context.Background(), signedReq(now.Add(-14*time.Minute)), VerifyOptions{ExpectedService: "sqs", Body: []byte("{}")}); err != nil {
		t.Fatalf("14m old header rejected: %v", err)
	}
	if _, err := v.VerifyRequest(context.Background(), signedReq(now.Add(14*time.Minute)), VerifyOptions{ExpectedService: "sqs", Body: []byte("{}")}); err != nil {
		t.Fatalf("14m future header rejected: %v", err)
	}
	if _, err := v.VerifyRequest(context.Background(), signedReq(now.Add(-16*time.Minute)), VerifyOptions{ExpectedService: "sqs", Body: []byte("{}")}); err == nil || err.Kind != KindExpiredSignature {
		t.Fatalf("16m old header error = %+v, want expired signature", err)
	}
	if _, err := v.VerifyRequest(context.Background(), signedReq(now.Add(16*time.Minute)), VerifyOptions{ExpectedService: "sqs", Body: []byte("{}")}); err == nil || err.Kind != KindNotYetValid {
		t.Fatalf("16m future header error = %+v, want not yet valid", err)
	}

	presign := func(signedAt time.Time, expires string) *http.Request {
		scope := CredentialScope{AccessKeyID: "test", Date: signedAt.UTC().Format(amzDateLayout)[:8], Region: "us-east-1", Service: "sqs"}
		amzDate := signedAt.UTC().Format(amzDateLayout)
		r := httptest.NewRequest(http.MethodGet, "http://localhost:4566/", nil)
		q := "Action=ListQueues&Version=2012-11-05&X-Amz-Algorithm=" + AlgorithmSigV4 +
			"&X-Amz-Credential=test%2F" + strings.ReplaceAll(scope.CredentialScopeString(), "/", "%2F") +
			"&X-Amz-Date=" + amzDate + "&X-Amz-Expires=" + expires + "&X-Amz-SignedHeaders=host"
		r.URL.RawQuery = q
		canonicalQuery := CanonicalQueryString(q, true)
		canonicalHeaders := CanonicalHeaders("host", func(string) string { return r.Host })
		payloadHash := SHA256Hex(nil)
		canonical := "GET\n/\n" + canonicalQuery + "\n" + canonicalHeaders + "\nhost\n" + payloadHash
		toSign := AlgorithmSigV4 + "\n" + amzDate + "\n" + scope.CredentialScopeString() + "\n" + SHA256Hex([]byte(canonical))
		sig := fmt.Sprintf("%x", HMACSHA256(DeriveSigningKey("test", scope.Date, scope.Region, scope.Service), []byte(toSign)))
		r.URL.RawQuery = q + "&X-Amz-Signature=" + sig
		return r
	}
	valid := presign(now.Add(-30*time.Second), "60")
	if _, err := v.VerifyRequest(context.Background(), valid, VerifyOptions{ExpectedService: "sqs"}); err != nil {
		t.Fatalf("valid presigned query failed: %v", err)
	}
	expired := presign(now.Add(-2*time.Minute), "60")
	if _, err := v.VerifyRequest(context.Background(), expired, VerifyOptions{ExpectedService: "sqs"}); err == nil || err.Kind != KindExpiredSignature {
		t.Fatalf("expired presigned query error = %+v, want expired", err)
	}
	future := presign(now.Add(16*time.Minute), "60")
	if _, err := v.VerifyRequest(context.Background(), future, VerifyOptions{ExpectedService: "sqs"}); err == nil || err.Kind != KindNotYetValid {
		t.Fatalf("future presigned query error = %+v, want not yet valid", err)
	}
	for _, badExpires := range []string{"0", "604801", "nope"} {
		if _, err := v.VerifyRequest(context.Background(), presign(now, badExpires), VerifyOptions{ExpectedService: "sqs"}); err == nil || err.Kind != KindIncomplete {
			t.Fatalf("X-Amz-Expires=%q error = %+v, want incomplete", badExpires, err)
		}
	}
}

func TestVerifyRequestMalformedQueryAndMixedAuth(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	v := newTestVerifier(now)

	scope := CredentialScope{AccessKeyID: "test", Date: "20261214", Region: "us-east-1", Service: "sqs"}
	amzDate := now.Format(amzDateLayout)
	presignReq := func() *http.Request {
		r := httptest.NewRequest(http.MethodGet, "http://localhost:4566/", nil)
		q := "Action=ListQueues&Version=2012-11-05&X-Amz-Algorithm=" + AlgorithmSigV4 +
			"&X-Amz-Credential=test%2F" + strings.ReplaceAll(scope.CredentialScopeString(), "/", "%2F") +
			"&X-Amz-Date=" + amzDate + "&X-Amz-Expires=60&X-Amz-SignedHeaders=host"
		r.URL.RawQuery = q
		canonicalQuery := CanonicalQueryString(q, true)
		canonicalHeaders := CanonicalHeaders("host", func(string) string { return r.Host })
		canonical := "GET\n/\n" + canonicalQuery + "\n" + canonicalHeaders + "\nhost\n" + SHA256Hex(nil)
		toSign := AlgorithmSigV4 + "\n" + amzDate + "\n" + scope.CredentialScopeString() + "\n" + SHA256Hex([]byte(canonical))
		sig := fmt.Sprintf("%x", HMACSHA256(DeriveSigningKey("test", scope.Date, scope.Region, scope.Service), []byte(toSign)))
		r.URL.RawQuery = q + "&X-Amz-Signature=" + sig
		return r
	}

	malformed := presignReq()
	malformed.URL.RawQuery += "&bad=%ZZ"
	if _, err := v.VerifyRequest(context.Background(), malformed, VerifyOptions{ExpectedService: "sqs"}); err == nil || err.Kind != KindIncomplete || err.Reason != "malformed_presign_query" {
		t.Fatalf("malformed presign query error = %+v, want incomplete malformed_presign_query", err)
	}

	mixed := presignReq()
	mixed.Header.Set("Authorization", "Bearer not-a-sigv4-header")
	if _, err := v.VerifyRequest(context.Background(), mixed, VerifyOptions{ExpectedService: "sqs"}); err == nil || err.Kind != KindIncomplete || err.Reason != "mixed_authorization" {
		t.Fatalf("mixed auth error = %+v, want incomplete mixed_authorization", err)
	}

	// A non-SigV4 Authorization header without presign markers still passes.
	bearerOnly := httptest.NewRequest(http.MethodGet, "http://localhost:4566/", nil)
	bearerOnly.Header.Set("Authorization", "Bearer token")
	if cred, err := v.VerifyRequest(context.Background(), bearerOnly, VerifyOptions{ExpectedService: "sqs"}); cred != nil || err != nil {
		t.Fatalf("bearer-only request = (%+v, %+v), want pass-through", cred, err)
	}
}

func TestVerifyRequestIncompleteAndSigV4a(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	v := newTestVerifier(now)

	cases := []struct {
		name string
		req  func() *http.Request
		kind ErrorKind
	}{
		{
			name: "missing signature",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodPost, "http://localhost:4566/", nil)
				r.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=test/20261214/us-east-1/sqs/aws4_request, SignedHeaders=host")
				return r
			},
			kind: KindIncomplete,
		},
		{
			name: "missing signed host",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodPost, "http://localhost:4566/", nil)
				r.Header.Set("X-Amz-Date", now.Format(amzDateLayout))
				r.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=test/20261214/us-east-1/sqs/aws4_request, SignedHeaders=x-amz-date, Signature=deadbeef")
				return r
			},
			kind: KindIncomplete,
		},
		{
			name: "missing date",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodPost, "http://localhost:4566/", nil)
				r.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=test/20261214/us-east-1/sqs/aws4_request, SignedHeaders=host, Signature=deadbeef")
				return r
			},
			kind: KindIncomplete,
		},
		{
			name: "sigv4a header missing date",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodPost, "http://localhost:4566/", nil)
				r.Header.Set("Authorization", "AWS4-ECDSA-P256-SHA256 Credential=test/20261214/sqs/aws4_request, SignedHeaders=host, Signature=deadbeef")
				return r
			},
			kind: KindIncomplete,
		},
		{
			name: "sigv4a presigned query incomplete",
			req: func() *http.Request {
				return httptest.NewRequest(http.MethodGet, "http://localhost:4566/?X-Amz-Algorithm=AWS4-ECDSA-P256-SHA256&X-Amz-Credential=test%2F20261214%2Fsqs%2Faws4_request", nil)
			},
			kind: KindIncomplete,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := v.VerifyRequest(context.Background(), tc.req(), VerifyOptions{ExpectedService: "sqs"}); err == nil || err.Kind != tc.kind {
				t.Fatalf("error = %+v, want kind %v", err, tc.kind)
			}
		})
	}
}

func TestPayloadHashSentinels(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	v := newTestVerifier(now)

	signedWithDeclared := func(value string) *http.Request {
		r := httptest.NewRequest(http.MethodPost, "http://localhost:4566/", nil)
		r.Header.Set("X-Amz-Content-Sha256", value)
		signRequestWithPayloadHash(t, r, value, "test", "test", "us-east-1", "sqs", now, map[string]string{
			"x-amz-content-sha256": value,
		})
		return r
	}
	for _, sentinel := range []string{
		"UNSIGNED-PAYLOAD",
		"STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
		"STREAMING-UNSIGNED-PAYLOAD-TRAILER",
	} {
		if _, err := v.VerifyRequest(context.Background(), signedWithDeclared(sentinel), VerifyOptions{ExpectedService: "sqs"}); err != nil {
			t.Fatalf("valid sentinel %q rejected: %v", sentinel, err)
		}
	}
	if _, err := v.VerifyRequest(context.Background(), signedWithDeclared("foo"), VerifyOptions{ExpectedService: "sqs"}); err == nil || err.Kind != KindIncomplete || err.Reason != "invalid_payload_hash" {
		t.Fatalf("invalid sentinel error = %+v, want incomplete invalid_payload_hash", err)
	}

	// A body-bearing request with a valid hex digest is verified against the
	// actual body; a tampered body must not verify.
	body := []byte("{}")
	req := httptest.NewRequest(http.MethodPost, "http://localhost:4566/", strings.NewReader(string(body)))
	req.Header.Set("X-Amz-Content-Sha256", SHA256Hex(body))
	signRequestWithPayloadHash(t, req, SHA256Hex(body), "test", "test", "us-east-1", "sqs", now, map[string]string{
		"x-amz-content-sha256": SHA256Hex(body),
	})
	if _, err := v.VerifyRequest(context.Background(), req, VerifyOptions{ExpectedService: "sqs", Body: body}); err != nil {
		t.Fatalf("hex payload request rejected: %v", err)
	}
	if _, err := v.VerifyRequest(context.Background(), req, VerifyOptions{ExpectedService: "sqs", Body: []byte("tampered")}); err == nil {
		t.Fatal("tampered body verified")
	}

	// VerifyOptions.BodyHash is held to the same validity rule.
	if _, err := v.VerifyRequest(context.Background(), req, VerifyOptions{ExpectedService: "sqs", BodyHash: "foo"}); err == nil || err.Kind != KindIncomplete {
		t.Fatalf("invalid BodyHash error = %+v", err)
	}
}

func TestVerifyRequestCanonicalURIPathBindingCollision(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	v := newTestVerifier(now)

	// Non-S3 signers double-encode the wire path; a signature over `%2F` must
	// not verify on `%252F`.
	encoded := httptest.NewRequest(http.MethodGet, "http://localhost:4566/a%2Fb", nil)
	if got := requestRawPath(encoded); got != "/a%2Fb" {
		t.Fatalf("test request raw path = %q, want /a%%2Fb", got)
	}
	signRequest(t, encoded, nil, "test", "test", "us-east-1", "lambda", now, nil)
	if _, err := v.VerifyRequest(context.Background(), encoded, VerifyOptions{ExpectedService: "lambda"}); err != nil {
		t.Fatalf("signed escaped path rejected: %v", err)
	}
	doubleEncoded := httptest.NewRequest(http.MethodGet, "http://localhost:4566/a%252Fb", nil)
	if got := requestRawPath(doubleEncoded); got != "/a%252Fb" {
		t.Fatalf("double-encoded test raw path = %q", got)
	}
	doubleEncoded.Header = encoded.Header.Clone()
	if _, err := v.VerifyRequest(context.Background(), doubleEncoded, VerifyOptions{ExpectedService: "lambda"}); err == nil || err.Kind != KindSignatureMismatch {
		t.Fatalf("collision replay error = %+v, want signature mismatch", err)
	}

	// S3 signs the raw wire path without re-encoding; the same collision rule
	// applies in the other direction.
	s3Encoded := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/a%2Fb", nil)
	signRequest(t, s3Encoded, nil, "test", "test", "us-east-1", "s3", now, nil)
	if _, err := v.VerifyRequest(context.Background(), s3Encoded, VerifyOptions{ExpectedService: "s3"}); err != nil {
		t.Fatalf("signed S3 escaped path rejected: %v", err)
	}
	s3Double := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/a%252Fb", nil)
	s3Double.Header = s3Encoded.Header.Clone()
	if _, err := v.VerifyRequest(context.Background(), s3Double, VerifyOptions{ExpectedService: "s3"}); err == nil || err.Kind != KindSignatureMismatch {
		t.Fatalf("S3 collision replay error = %+v, want signature mismatch", err)
	}
}

func TestVerifyRequestDoesNotReadStreamingBody(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	v := newTestVerifier(now)
	bodyReader := io.NopCloser(strings.NewReader("streamed object body"))
	r := httptest.NewRequest(http.MethodPut, "http://localhost:4566/bucket/key", bodyReader)
	r.Host = "localhost:4566"
	r.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=test/20261214/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=deadbeef")
	r.Header.Set("X-Amz-Date", now.Format(amzDateLayout))
	if _, err := v.VerifyRequest(context.Background(), r, VerifyOptions{ExpectedService: "s3"}); err == nil {
		t.Fatal("expected signature mismatch")
	}
	data, _ := io.ReadAll(bodyReader)
	if string(data) != "streamed object body" {
		t.Fatalf("verifier consumed request body: %q", data)
	}
}
