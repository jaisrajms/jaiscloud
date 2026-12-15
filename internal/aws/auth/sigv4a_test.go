package auth

import (
	"context"
	"crypto/ecdsa"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/aws/sts"
)

const (
	sigV4aVectorAccessKey = "AKISORANDOMAASORANDOM"
	sigV4aVectorSecretKey = "q+jcrXGc+0zWN6uzclKVhvMmUsIfRPa4rlRandom"

	// Cross-checked against the official AWS SDK SigV4a signer for the fixed
	// requests below (same access key/secret, 2026-12-14T12:00:00Z).
	sdkSigV4aS3HeaderAuth  = "AWS4-ECDSA-P256-SHA256 Credential=AKISORANDOMAASORANDOM/20261214/s3/aws4_request, SignedHeaders=host;x-amz-date;x-amz-region-set, Signature=3045022100a78e2f5f9e3e21144ad3697c9c783749027cf5ece3a493be7d13f7f2195066b8022038e1172fbaf4f44db89d34a85b724ba38a0f23f11e522d6a23d231a5aef293fd"
	sdkSigV4aS3PresignURL  = "http://localhost:4566/bucket/key?X-Amz-Algorithm=AWS4-ECDSA-P256-SHA256&X-Amz-Credential=AKISORANDOMAASORANDOM%2F20261214%2Fs3%2Faws4_request&X-Amz-Date=20261214T120000Z&X-Amz-Expires=60&X-Amz-Region-Set=us-east-1&X-Amz-SignedHeaders=host&X-Amz-Signature=304502201b0cae89425848331839e215b15fdd0013e7d6ee800168b7d6774cec98c939240221008ee4767f75bf9d1ce57a11b0eaba1648722d8aa6a2049f1a383a0425bbfe4292"
	sdkSigV4aSQSHeaderAuth = "AWS4-ECDSA-P256-SHA256 Credential=AKISORANDOMAASORANDOM/20261214/sqs/aws4_request, SignedHeaders=content-length;content-type;host;x-amz-date;x-amz-region-set;x-amz-target, Signature=30450220431df9594f7e126959d26745904725d898a67635a84a7de6bf8dcc2db05adb6f022100cbd2cc2c002109e379ab05b99d731f46ebf44268be3e410baee12d6b6a169d67"
	sdkSigV4aSQSPresignURL = "http://localhost:4566/?Action=ListQueues&X-Amz-Algorithm=AWS4-ECDSA-P256-SHA256&X-Amz-Credential=AKISORANDOMAASORANDOM%2F20261214%2Fsqs%2Faws4_request&X-Amz-Date=20261214T120000Z&X-Amz-Expires=60&X-Amz-Region-Set=us-east-1&X-Amz-SignedHeaders=host&X-Amz-Signature=304502205c4244ef2981d77dd0450ef5974c7d044be7c9863bedcbbd855cec76087d4129022100da79f630855f19523a85c1f6d53a38932f3750ab61c197beb2c04a85670cca41"
)

func newSigV4aTestVerifier(now time.Time) *Verifier {
	resolver := &Resolver{
		Now:                 func() time.Time { return now },
		DefaultAccountID:    "000000000000",
		RootAccessKeyID:     sigV4aVectorAccessKey,
		RootSecretAccessKey: sigV4aVectorSecretKey,
	}
	v := NewVerifier(resolver)
	v.Now = func() time.Time { return now }
	v.ExpectedRegion = "us-east-1"
	return v
}

func sigV4aSign(t *testing.T, accessKey, secretKey, service, amzDate string, scope4 SigV4aCredentialScope,
	method, canonicalURI, canonicalQuery, canonicalHeaders, signedHeaders, payloadHash string) string {
	t.Helper()
	canonical := method + "\n" + canonicalURI + "\n" + canonicalQuery + "\n" +
		canonicalHeaders + "\n" + signedHeaders + "\n" + payloadHash
	stringToSign := AlgorithmSigV4a + "\n" + amzDate + "\n" + scope4.CredentialScopeString() + "\n" + SHA256Hex([]byte(canonical))
	key, err := DeriveSigV4aPrivateKey(accessKey, secretKey)
	if err != nil {
		t.Fatalf("derive key: %v", err)
	}
	digest := sha256.Sum256([]byte(stringToSign))
	sig, err := ecdsa.SignASN1(rand.Reader, key, digest[:])
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	return hex.EncodeToString(sig)
}

func signSigV4aHeaderPayload(t *testing.T, r *http.Request, payloadHash, accessKey, secretKey, regionSet, service string,
	signedAt time.Time, extraSigned map[string]string) string {
	t.Helper()
	amzDate := signedAt.UTC().Format(amzDateLayout)
	headers := map[string]string{
		"host":             r.Host,
		"x-amz-date":       amzDate,
		"x-amz-region-set": regionSet,
	}
	r.Header.Set("X-Amz-Date", amzDate)
	r.Header.Set("X-Amz-Region-Set", regionSet)
	for k, v := range extraSigned {
		lk := strings.ToLower(k)
		headers[lk] = v
		if lk != "host" {
			r.Header.Set(k, v)
		}
	}
	names := make([]string, 0, len(headers))
	for name := range headers {
		names = append(names, name)
	}
	sort.Strings(names)
	signedHeaders := strings.Join(names, ";")
	get := func(name string) string {
		if name == "content-length" {
			if v := r.Header.Get("Content-Length"); v != "" {
				return v
			}
			if r.ContentLength >= 0 {
				return strconv.FormatInt(r.ContentLength, 10)
			}
		}
		if v, ok := headers[name]; ok {
			return v
		}
		return requestHeaderValue(r, name)
	}
	canonicalHeaders := CanonicalHeaders(signedHeaders, get)
	canonicalQuery := CanonicalQueryString(r.URL.RawQuery, false)
	canonicalURI := CanonicalURI(service, requestRawPath(r))
	scope4 := SigV4aCredentialScope{AccessKeyID: accessKey, Date: amzDate[:8], Service: service}
	sig := sigV4aSign(t, accessKey, secretKey, service, amzDate, scope4, r.Method,
		canonicalURI, canonicalQuery, canonicalHeaders, signedHeaders, payloadHash)
	r.Header.Set("Authorization", AlgorithmSigV4a+" Credential="+accessKey+"/"+scope4.CredentialScopeString()+
		", SignedHeaders="+signedHeaders+", Signature="+sig)
	return sig
}

func signSigV4aHeader(t *testing.T, r *http.Request, body []byte, accessKey, secretKey, regionSet, service string,
	signedAt time.Time, extraSigned map[string]string) string {
	t.Helper()
	return signSigV4aHeaderPayload(t, r, SHA256Hex(body), accessKey, secretKey, regionSet, service, signedAt, extraSigned)
}

func signSigV4aPresign(t *testing.T, rawPath, existingQuery, payloadHash, accessKey, secretKey, regionSet, service string,
	signedAt time.Time, expires, sessionToken string) *http.Request {
	t.Helper()
	return signSigV4aPresignWithHeaders(t, rawPath, existingQuery, payloadHash, accessKey, secretKey, regionSet, service,
		signedAt, expires, sessionToken, nil)
}

func signSigV4aPresignWithHeaders(t *testing.T, rawPath, existingQuery, payloadHash, accessKey, secretKey, regionSet, service string,
	signedAt time.Time, expires, sessionToken string, extraHeaders map[string]string) *http.Request {
	t.Helper()
	r := httptest.NewRequest(http.MethodGet, "http://localhost:4566"+rawPath, nil)
	for k, v := range extraHeaders {
		r.Header.Set(k, v)
	}
	q := r.URL.Query()
	for k, values := range parseQueryForTest(t, existingQuery) {
		for _, v := range values {
			q.Add(k, v)
		}
	}
	signedNames := []string{"host"}
	for k := range extraHeaders {
		name := strings.ToLower(k)
		if name != "host" {
			signedNames = append(signedNames, name)
		}
	}
	sort.Strings(signedNames)
	signedHeaders := strings.Join(signedNames, ";")
	amzDate := signedAt.UTC().Format(amzDateLayout)
	scope4 := SigV4aCredentialScope{AccessKeyID: accessKey, Date: amzDate[:8], Service: service}
	q.Set("X-Amz-Algorithm", AlgorithmSigV4a)
	q.Set("X-Amz-Credential", accessKey+"/"+scope4.CredentialScopeString())
	q.Set("X-Amz-Date", amzDate)
	q.Set("X-Amz-Expires", expires)
	q.Set("X-Amz-Region-Set", regionSet)
	q.Set("X-Amz-SignedHeaders", signedHeaders)
	if sessionToken != "" {
		q.Set("X-Amz-Security-Token", sessionToken)
	}
	r.URL.RawQuery = q.Encode()
	canonicalQuery := CanonicalQueryString(r.URL.RawQuery, true)
	canonicalHeaders := CanonicalHeaders(signedHeaders, func(name string) string {
		if name == "host" {
			return r.Host
		}
		return r.Header.Get(name)
	})
	canonicalURI := CanonicalURI(service, requestRawPath(r))
	sig := sigV4aSign(t, accessKey, secretKey, service, amzDate, scope4, r.Method,
		canonicalURI, canonicalQuery, canonicalHeaders, signedHeaders, payloadHash)
	r.URL.RawQuery += "&X-Amz-Signature=" + sig
	return r
}

func parseQueryForTest(t *testing.T, raw string) map[string][]string {
	t.Helper()
	out := map[string][]string{}
	if raw == "" {
		return out
	}
	for _, pair := range strings.Split(raw, "&") {
		if pair == "" {
			continue
		}
		k, v, _ := strings.Cut(pair, "=")
		out[k] = append(out[k], v)
	}
	return out
}

func TestDeriveSigV4aPrivateKeyKnownVector(t *testing.T) {
	key, err := DeriveSigV4aPrivateKey(sigV4aVectorAccessKey, sigV4aVectorSecretKey)
	if err != nil {
		t.Fatalf("derive: %v", err)
	}
	expectedX, ok := new(big.Int).SetString("15D242CEEBF8D8169FD6A8B5A746C41140414C3B07579038DA06AF89190FFFCB", 16)
	if !ok {
		t.Fatal("bad expected X")
	}
	expectedY, ok := new(big.Int).SetString("515242CEDD82E94799482E4C0514B505AFCCF2C0C98D6A553BF539F424C5EC0", 16)
	if !ok {
		t.Fatal("bad expected Y")
	}
	if key.X.Cmp(expectedX) != 0 {
		t.Fatalf("public X = %X, want %X", key.X, expectedX)
	}
	if key.Y.Cmp(expectedY) != 0 {
		t.Fatalf("public Y = %X, want %X", key.Y, expectedY)
	}
	if key.D == nil || key.D.Sign() <= 0 || key.D.Cmp(key.Curve.Params().N) >= 0 {
		t.Fatalf("private scalar out of range: %v", key.D)
	}
	if !key.Curve.IsOnCurve(key.X, key.Y) {
		t.Fatal("derived public key is not on P-256")
	}

	// Both halves of the key pair participate in derivation.
	otherSecret, err := DeriveSigV4aPrivateKey(sigV4aVectorAccessKey, sigV4aVectorSecretKey+"x")
	if err != nil {
		t.Fatalf("derive other secret: %v", err)
	}
	otherAccess, err := DeriveSigV4aPrivateKey(sigV4aVectorAccessKey+"x", sigV4aVectorSecretKey)
	if err != nil {
		t.Fatalf("derive other access key: %v", err)
	}
	if otherSecret.X.Cmp(expectedX) == 0 || otherAccess.X.Cmp(expectedX) == 0 {
		t.Fatal("derived key did not depend on both access key and secret")
	}
}

func TestVerifySigV4aSDKCrossCheckedVectors(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	v := newSigV4aTestVerifier(now)

	t.Run("s3 header", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key", nil)
		r.Header.Set("X-Amz-Date", "20261214T120000Z")
		r.Header.Set("X-Amz-Region-Set", "us-east-1")
		r.Header.Set("Authorization", sdkSigV4aS3HeaderAuth)
		cred, err := v.VerifyRequest(context.Background(), r, VerifyOptions{ExpectedService: "s3"})
		if err != nil || cred == nil || cred.Kind != PrincipalRoot {
			t.Fatalf("s3 header vector = (%+v, %+v)", cred, err)
		}
	})

	t.Run("s3 presigned", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, sdkSigV4aS3PresignURL, nil)
		cred, err := v.VerifyRequest(context.Background(), r, VerifyOptions{ExpectedService: "s3"})
		if err != nil || cred == nil || cred.Kind != PrincipalRoot {
			t.Fatalf("s3 presign vector = (%+v, %+v)", cred, err)
		}
	})

	t.Run("sqs header", func(t *testing.T) {
		body := []byte("{}")
		r := httptest.NewRequest(http.MethodPost, "http://localhost:4566/", strings.NewReader(string(body)))
		r.Header.Set("Content-Type", "application/x-amz-json-1.0")
		r.Header.Set("X-Amz-Target", "AmazonSQS.ListQueues")
		r.Header.Set("X-Amz-Date", "20261214T120000Z")
		r.Header.Set("X-Amz-Region-Set", "us-east-1")
		r.Header.Set("Authorization", sdkSigV4aSQSHeaderAuth)
		cred, err := v.VerifyRequest(context.Background(), r, VerifyOptions{ExpectedService: "sqs", Body: body})
		if err != nil || cred == nil || cred.Kind != PrincipalRoot {
			t.Fatalf("sqs header vector = (%+v, %+v)", cred, err)
		}
	})

	t.Run("sqs presigned", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, sdkSigV4aSQSPresignURL, nil)
		cred, err := v.VerifyRequest(context.Background(), r, VerifyOptions{ExpectedService: "sqs"})
		if err != nil || cred == nil || cred.Kind != PrincipalRoot {
			t.Fatalf("sqs presign vector = (%+v, %+v)", cred, err)
		}
	})
}

func TestVerifySigV4aHeaderS3AndGeneric(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	v := newSigV4aTestVerifier(now)

	body := []byte("hello world")
	req := httptest.NewRequest(http.MethodPut, "http://localhost:4566/bucket/key", strings.NewReader(string(body)))
	req.Header.Set("Content-Type", "text/plain")
	req.Header.Set("X-Amz-Content-Sha256", SHA256Hex(body))
	signSigV4aHeader(t, req, body, sigV4aVectorAccessKey, sigV4aVectorSecretKey, "us-east-1", "s3", now, map[string]string{
		"content-type":         "text/plain",
		"x-amz-content-sha256": SHA256Hex(body),
	})
	cred, err := v.VerifyRequest(context.Background(), req, VerifyOptions{ExpectedService: "s3", Body: body})
	if err != nil || cred == nil || cred.AccessKeyID != sigV4aVectorAccessKey {
		t.Fatalf("s3 header request = (%+v, %+v)", cred, err)
	}

	// Generic JSON request with body hashing.
	gbody := []byte(`{"QueueName":"q"}`)
	generic := httptest.NewRequest(http.MethodPost, "http://localhost:4566/", strings.NewReader(string(gbody)))
	generic.Header.Set("Content-Type", "application/x-amz-json-1.0")
	generic.Header.Set("X-Amz-Target", "AmazonSQS.CreateQueue")
	signSigV4aHeader(t, generic, gbody, sigV4aVectorAccessKey, sigV4aVectorSecretKey, "us-east-1", "sqs", now, map[string]string{
		"content-type": "application/x-amz-json-1.0",
		"x-amz-target": "AmazonSQS.CreateQueue",
	})
	cred, err = v.VerifyRequest(context.Background(), generic, VerifyOptions{ExpectedService: "sqs", Body: gbody})
	if err != nil || cred == nil {
		t.Fatalf("generic header request = (%+v, %+v)", cred, err)
	}
	// Body tamper fails.
	if _, err := v.VerifyRequest(context.Background(), generic, VerifyOptions{ExpectedService: "sqs", Body: []byte(`{"QueueName":"evil"}`)}); err == nil || err.Kind != KindSignatureMismatch {
		t.Fatalf("generic tampered body error = %+v, want signature mismatch", err)
	}
	// Wrong expected service fails scope check.
	if _, err := v.VerifyRequest(context.Background(), generic, VerifyOptions{ExpectedService: "kms", Body: gbody}); err == nil || err.Kind != KindScopeMismatch {
		t.Fatalf("wrong service error = %+v, want scope mismatch", err)
	}
	// Unsigned x-amz-* header fails.
	tampered := req.Clone(req.Context())
	tampered.Header.Set("X-Amz-Meta-Added", "1")
	if _, err := v.VerifyRequest(context.Background(), tampered, VerifyOptions{ExpectedService: "s3", Body: body}); err == nil || err.Kind != KindIncomplete || err.Reason != "headers_not_signed" {
		t.Fatalf("unsigned x-amz header error = %+v, want headers_not_signed", err)
	}
}

func TestVerifySigV4aPresignedS3AndGeneric(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	v := newSigV4aTestVerifier(now)

	s3req := signSigV4aPresign(t, "/bucket/key", "", "UNSIGNED-PAYLOAD",
		sigV4aVectorAccessKey, sigV4aVectorSecretKey, "us-east-1", "s3", now, "60", "")
	cred, err := v.VerifyRequest(context.Background(), s3req, VerifyOptions{ExpectedService: "s3"})
	if err != nil || cred == nil {
		t.Fatalf("s3 presigned request = (%+v, %+v)", cred, err)
	}

	// S3 presigned query path binding: replay on another path fails.
	otherPath := httptest.NewRequest(http.MethodGet, strings.Replace(s3req.URL.String(), "/bucket/key", "/bucket/other", 1), nil)
	if _, err := v.VerifyRequest(context.Background(), otherPath, VerifyOptions{ExpectedService: "s3"}); err == nil || err.Kind != KindSignatureMismatch {
		t.Fatalf("s3 presigned path replay error = %+v, want signature mismatch", err)
	}

	// Generic presigned request with an additional query parameter.
	generic := signSigV4aPresign(t, "/", "Action=ListQueues&Version=2012-11-05", SHA256Hex(nil),
		sigV4aVectorAccessKey, sigV4aVectorSecretKey, "us-east-1", "sqs", now, "60", "")
	if _, err := v.VerifyRequest(context.Background(), generic, VerifyOptions{ExpectedService: "sqs"}); err != nil {
		t.Fatalf("generic presigned request rejected: %v", err)
	}
	// Presigned query tampering fails.
	q := generic.URL.Query()
	q.Set("Action", "DeleteQueue")
	badGeneric := httptest.NewRequest(http.MethodGet, generic.URL.Scheme+"://"+generic.URL.Host+generic.URL.Path+"?"+q.Encode(), nil)
	if _, err := v.VerifyRequest(context.Background(), badGeneric, VerifyOptions{ExpectedService: "sqs"}); err == nil || err.Kind != KindSignatureMismatch {
		t.Fatalf("presign query tamper error = %+v, want signature mismatch", err)
	}

	// Non-S3 canonical URI double-encoding binding.
	escaped := httptest.NewRequest(http.MethodGet, "http://localhost:4566/a%2Fb", nil)
	signSigV4aHeader(t, escaped, nil, sigV4aVectorAccessKey, sigV4aVectorSecretKey, "us-east-1", "lambda", now, nil)
	if _, err := v.VerifyRequest(context.Background(), escaped, VerifyOptions{ExpectedService: "lambda"}); err != nil {
		t.Fatalf("signed escaped generic path rejected: %v", err)
	}
	double := httptest.NewRequest(http.MethodGet, "http://localhost:4566/a%252Fb", nil)
	double.Header = escaped.Header.Clone()
	if _, err := v.VerifyRequest(context.Background(), double, VerifyOptions{ExpectedService: "lambda"}); err == nil || err.Kind != KindSignatureMismatch {
		t.Fatalf("generic path collision error = %+v, want signature mismatch", err)
	}
	s3escaped := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/a%2Fb", nil)
	signSigV4aHeader(t, s3escaped, nil, sigV4aVectorAccessKey, sigV4aVectorSecretKey, "us-east-1", "s3", now, nil)
	if _, err := v.VerifyRequest(context.Background(), s3escaped, VerifyOptions{ExpectedService: "s3"}); err != nil {
		t.Fatalf("signed escaped S3 path rejected: %v", err)
	}
	s3double := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/a%252Fb", nil)
	s3double.Header = s3escaped.Header.Clone()
	if _, err := v.VerifyRequest(context.Background(), s3double, VerifyOptions{ExpectedService: "s3"}); err == nil || err.Kind != KindSignatureMismatch {
		t.Fatalf("S3 path collision error = %+v, want signature mismatch", err)
	}
}

func TestVerifySigV4aRegionSetValidation(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	v := newSigV4aTestVerifier(now)

	signed := func(regionSet string, expectedRegion string) *http.Request {
		r := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key", nil)
		signSigV4aHeader(t, r, nil, sigV4aVectorAccessKey, sigV4aVectorSecretKey, regionSet, "s3", now, nil)
		return r
	}

	for _, tc := range []struct {
		name           string
		regionSet      string
		expectedRegion string
		credsExpected  bool
	}{
		{"single matching", "us-east-1", "us-east-1", true},
		{"list contains", "us-west-2, us-east-1", "us-east-1", true},
		{"wildcard suffix", "us-east-*", "us-east-1", true},
		{"global wildcard", "*", "ap-south-1", true},
		{"mismatch", "us-west-2", "us-east-1", false},
		{"wildcard mismatch", "eu-*", "us-east-1", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := signed(tc.regionSet, tc.expectedRegion)
			cred, err := v.VerifyRequest(context.Background(), r, VerifyOptions{ExpectedService: "s3", ExpectedRegion: tc.expectedRegion})
			if tc.credsExpected {
				if err != nil || cred == nil {
					t.Fatalf("region set %q rejected: %v", tc.regionSet, err)
				}
			} else if err == nil || err.Kind != KindScopeMismatch || err.Reason != "scope_region_mismatch" {
				t.Fatalf("region set %q error = %+v, want scope_region_mismatch", tc.regionSet, err)
			}
		})
	}

	// Missing, empty, and malformed region-set header values.
	for _, tc := range []struct {
		name       string
		regionSet  string
		mutate     func(*http.Request)
		wantReason string
	}{
		{"missing header", "us-east-1", func(r *http.Request) { r.Header.Del("X-Amz-Region-Set") }, "missing_region_set"},
		{"empty header", "us-east-1", func(r *http.Request) { r.Header.Set("X-Amz-Region-Set", " ") }, "missing_region_set"},
		{"empty list entry", "us-east-1,,us-west-2", nil, "invalid_region_set"},
		{"bad separator", "us-east-1/us-west-2", nil, "invalid_region_set"},
		{"space inside region", "us east 1", nil, "invalid_region_set"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := signed(tc.regionSet, "us-east-1")
			if tc.mutate != nil {
				tc.mutate(r)
			}
			if _, err := v.VerifyRequest(context.Background(), r, VerifyOptions{ExpectedService: "s3", ExpectedRegion: "us-east-1"}); err == nil || err.Kind != KindIncomplete || err.Reason != tc.wantReason {
				t.Fatalf("error = %+v, want incomplete %s", err, tc.wantReason)
			}
		})
	}

	// Region set header must be signed.
	r := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key", nil)
	amzDate := now.Format(amzDateLayout)
	r.Header.Set("X-Amz-Date", amzDate)
	r.Header.Set("X-Amz-Region-Set", "us-east-1")
	scope4 := SigV4aCredentialScope{AccessKeyID: sigV4aVectorAccessKey, Date: "20261214", Service: "s3"}
	canonicalHeaders := CanonicalHeaders("host;x-amz-date", func(name string) string {
		if name == "host" {
			return r.Host
		}
		return r.Header.Get("X-Amz-Date")
	})
	sig := sigV4aSign(t, sigV4aVectorAccessKey, sigV4aVectorSecretKey, "s3", amzDate, scope4, r.Method,
		CanonicalURI("s3", requestRawPath(r)), "", canonicalHeaders, "host;x-amz-date", SHA256Hex(nil))
	r.Header.Set("Authorization", AlgorithmSigV4a+" Credential="+sigV4aVectorAccessKey+"/"+scope4.CredentialScopeString()+
		", SignedHeaders=host;x-amz-date, Signature="+sig)
	if _, err := v.VerifyRequest(context.Background(), r, VerifyOptions{ExpectedService: "s3"}); err == nil || err.Kind != KindIncomplete || err.Reason != "headers_not_signed" {
		t.Fatalf("unsigned region-set error = %+v, want headers_not_signed", err)
	}

	// Tampering the signed region-set header invalidates the signature.
	tampered := signed("us-east-1", "us-east-1")
	tampered.Header.Set("X-Amz-Region-Set", "us-west-2")
	if _, err := v.VerifyRequest(context.Background(), tampered, VerifyOptions{ExpectedService: "s3", ExpectedRegion: "us-west-2"}); err == nil || err.Kind != KindSignatureMismatch {
		t.Fatalf("tampered region-set error = %+v, want signature mismatch", err)
	}

	// Presigned region-set validation.
	presignNoRegion := signSigV4aPresign(t, "/bucket/key", "", "UNSIGNED-PAYLOAD",
		sigV4aVectorAccessKey, sigV4aVectorSecretKey, "us-east-1", "s3", now, "60", "")
	q := presignNoRegion.URL.Query()
	q.Del("X-Amz-Region-Set")
	presignNoRegion.URL.RawQuery = q.Encode()
	if _, err := v.VerifyRequest(context.Background(), presignNoRegion, VerifyOptions{ExpectedService: "s3"}); err == nil || err.Kind != KindIncomplete || err.Reason != "missing_region_set" {
		t.Fatalf("presign missing region-set error = %+v, want missing_region_set", err)
	}
	presignMismatch := signSigV4aPresign(t, "/bucket/key", "", "UNSIGNED-PAYLOAD",
		sigV4aVectorAccessKey, sigV4aVectorSecretKey, "us-west-2", "s3", now, "60", "")
	if _, err := v.VerifyRequest(context.Background(), presignMismatch, VerifyOptions{ExpectedService: "s3", ExpectedRegion: "us-east-1"}); err == nil || err.Kind != KindScopeMismatch {
		t.Fatalf("presign region mismatch error = %+v, want scope mismatch", err)
	}
}

func TestVerifySigV4aClockSkewAndExpiry(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	v := newSigV4aTestVerifier(now)

	headerReq := func(at time.Time) *http.Request {
		r := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key", nil)
		signSigV4aHeader(t, r, nil, sigV4aVectorAccessKey, sigV4aVectorSecretKey, "us-east-1", "s3", at, nil)
		return r
	}
	if _, err := v.VerifyRequest(context.Background(), headerReq(now.Add(-14*time.Minute)), VerifyOptions{ExpectedService: "s3"}); err != nil {
		t.Fatalf("14m old header rejected: %v", err)
	}
	if _, err := v.VerifyRequest(context.Background(), headerReq(now.Add(14*time.Minute)), VerifyOptions{ExpectedService: "s3"}); err != nil {
		t.Fatalf("14m future header rejected: %v", err)
	}
	if _, err := v.VerifyRequest(context.Background(), headerReq(now.Add(-16*time.Minute)), VerifyOptions{ExpectedService: "s3"}); err == nil || err.Kind != KindExpiredSignature {
		t.Fatalf("16m old header error = %+v, want expired signature", err)
	}
	if _, err := v.VerifyRequest(context.Background(), headerReq(now.Add(16*time.Minute)), VerifyOptions{ExpectedService: "s3"}); err == nil || err.Kind != KindNotYetValid {
		t.Fatalf("16m future header error = %+v, want not yet valid", err)
	}

	presign := func(at time.Time, expires string) *http.Request {
		return signSigV4aPresign(t, "/bucket/key", "", "UNSIGNED-PAYLOAD",
			sigV4aVectorAccessKey, sigV4aVectorSecretKey, "us-east-1", "s3", at, expires, "")
	}
	if _, err := v.VerifyRequest(context.Background(), presign(now.Add(-30*time.Second), "60"), VerifyOptions{ExpectedService: "s3"}); err != nil {
		t.Fatalf("valid presigned request rejected: %v", err)
	}
	if _, err := v.VerifyRequest(context.Background(), presign(now.Add(-2*time.Minute), "60"), VerifyOptions{ExpectedService: "s3"}); err == nil || err.Kind != KindExpiredSignature || err.Reason != "presigned_expired" {
		t.Fatalf("expired presigned error = %+v, want presigned_expired", err)
	}
	if _, err := v.VerifyRequest(context.Background(), presign(now.Add(16*time.Minute), "60"), VerifyOptions{ExpectedService: "s3"}); err == nil || err.Kind != KindNotYetValid {
		t.Fatalf("future presigned error = %+v, want not yet valid", err)
	}
	for _, bad := range []string{"0", "604801", "nope"} {
		if _, err := v.VerifyRequest(context.Background(), presign(now, bad), VerifyOptions{ExpectedService: "s3"}); err == nil || err.Kind != KindIncomplete || err.Reason != "invalid_presign_expires" {
			t.Fatalf("expires %q error = %+v, want invalid_presign_expires", bad, err)
		}
	}

	// Scope date must match X-Amz-Date date.
	nextDay := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	nextDayVerifier := newSigV4aTestVerifier(nextDay)
	dateReq := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key", nil)
	signSigV4aHeader(t, dateReq, nil, sigV4aVectorAccessKey, sigV4aVectorSecretKey, "us-east-1", "s3", nextDay, nil)
	dateReq.Header.Set("Authorization", strings.Replace(dateReq.Header.Get("Authorization"), "/20261215/s3/", "/20261214/s3/", 1))
	if _, err := nextDayVerifier.VerifyRequest(context.Background(), dateReq, VerifyOptions{ExpectedService: "s3"}); err == nil || err.Kind != KindScopeMismatch {
		t.Fatalf("scope date mismatch error = %+v", err)
	}
}

func TestVerifySigV4aWrongKeyAndMalformedSignature(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	v := newSigV4aTestVerifier(now)

	// Signed with the wrong secret for the resolved access key.
	r := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key", nil)
	signSigV4aHeader(t, r, nil, sigV4aVectorAccessKey, "not-the-secret", "us-east-1", "s3", now, nil)
	if _, err := v.VerifyRequest(context.Background(), r, VerifyOptions{ExpectedService: "s3"}); err == nil || err.Kind != KindSignatureMismatch {
		t.Fatalf("wrong secret error = %+v, want signature mismatch", err)
	}

	// Valid signature with one byte altered.
	valid := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key", nil)
	signSigV4aHeader(t, valid, nil, sigV4aVectorAccessKey, sigV4aVectorSecretKey, "us-east-1", "s3", now, nil)
	auth := valid.Header.Get("Authorization")
	idx := strings.LastIndex(auth, "Signature=")
	sigStart := idx + len("Signature=")
	sig := []byte(auth[sigStart:])
	if sig[len(sig)-1] == '0' {
		sig[len(sig)-1] = '1'
	} else {
		sig[len(sig)-1] = '0'
	}
	tampered := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key", nil)
	tampered.Header = valid.Header.Clone()
	tampered.Header.Set("Authorization", auth[:sigStart]+string(sig))
	if _, err := v.VerifyRequest(context.Background(), tampered, VerifyOptions{ExpectedService: "s3"}); err == nil || err.Kind != KindSignatureMismatch {
		t.Fatalf("tampered signature error = %+v, want signature mismatch", err)
	}

	// Malformed DER / non-hex / uppercase / truncated / trailing-byte signatures.
	prefix := auth[:sigStart]
	validSig := auth[sigStart:]
	malformedSigs := map[string]string{
		"non-hex":     "zz" + validSig[2:],
		"odd-length":  validSig[:len(validSig)-1],
		"not-der":     "deadbeef",
		"truncated":   validSig[:len(validSig)-10],
		"trailing":    validSig + "00",
		"empty-inner": "3000",
		"uppercase":   strings.ToUpper(validSig),
	}
	for name, badSig := range malformedSigs {
		t.Run("malformed "+name, func(t *testing.T) {
			mr := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key", nil)
			mr.Header = valid.Header.Clone()
			mr.Header.Set("Authorization", prefix+badSig)
			_, err := v.VerifyRequest(context.Background(), mr, VerifyOptions{ExpectedService: "s3"})
			if err == nil || err.Kind != KindSignatureMismatch {
				t.Fatalf("signature %q error = %+v, want signature mismatch", name, err)
			}
		})
	}

	// Unknown access key.
	unknown := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key", nil)
	signSigV4aHeader(t, unknown, nil, "AKIAUNKNOWNKEY0000001", "secret", "us-east-1", "s3", now, nil)
	if _, err := v.VerifyRequest(context.Background(), unknown, VerifyOptions{ExpectedService: "s3"}); err == nil || err.Kind != KindInvalidAccessKey {
		t.Fatalf("unknown key error = %+v, want invalid access key", err)
	}
}

func TestVerifySigV4aWrongAlgorithmAndMalformedForms(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	v := newSigV4aTestVerifier(now)

	base := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key", nil)
	signSigV4aHeader(t, base, nil, sigV4aVectorAccessKey, sigV4aVectorSecretKey, "us-east-1", "s3", now, nil)
	validAuth := base.Header.Get("Authorization")

	cases := []struct {
		name   string
		req    func() *http.Request
		kind   ErrorKind
		reason string
	}{
		{
			name: "unknown AWS4 header algorithm",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key", nil)
				r.Header.Set("Authorization", "AWS4-ECDSA-P384-SHA384 Credential=test/20261214/s3/aws4_request, SignedHeaders=host, Signature=abc")
				return r
			},
			kind:   KindUnsupportedAlgorithm,
			reason: "unsupported_algorithm",
		},
		{
			name: "sigv4a header with 5-part scope",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key", nil)
				r.Header.Set("X-Amz-Date", now.Format(amzDateLayout))
				r.Header.Set("X-Amz-Region-Set", "us-east-1")
				r.Header.Set("Authorization", strings.Replace(validAuth,
					sigV4aVectorAccessKey+"/20261214/s3/aws4_request",
					sigV4aVectorAccessKey+"/20261214/us-east-1/s3/aws4_request", 1))
				return r
			},
			kind:   KindIncomplete,
			reason: "invalid_credential_scope",
		},
		{
			name: "sigv4 header with 4-part scope",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key", nil)
				r.Header.Set("X-Amz-Date", now.Format(amzDateLayout))
				r.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=test/20261214/s3/aws4_request, SignedHeaders=host, Signature=deadbeef")
				return r
			},
			kind:   KindIncomplete,
			reason: "invalid_credential_scope",
		},
		{
			name: "sigv4a presign unknown algorithm",
			req: func() *http.Request {
				return httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key?X-Amz-Algorithm=AWS4-ECDSA-P384-SHA384&X-Amz-Credential=test%2F20261214%2Fs3%2Faws4_request", nil)
			},
			kind:   KindIncomplete,
			reason: "invalid_presign_algorithm",
		},
		{
			name: "sigv4a header and presign markers mixed",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key?X-Amz-Algorithm="+AlgorithmSigV4a+"&X-Amz-Credential=x", nil)
				r.Header.Set("Authorization", validAuth)
				return r
			},
			kind:   KindIncomplete,
			reason: "mixed_authorization",
		},
		{
			name: "bearer header with presign markers mixed",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key?X-Amz-Algorithm="+AlgorithmSigV4a+"&X-Amz-Credential=x", nil)
				r.Header.Set("Authorization", "Bearer token")
				return r
			},
			kind:   KindIncomplete,
			reason: "mixed_authorization",
		},
		{
			name: "sigv4a missing signed host",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key", nil)
				r.Header.Set("X-Amz-Date", now.Format(amzDateLayout))
				r.Header.Set("X-Amz-Region-Set", "us-east-1")
				r.Header.Set("Authorization", "AWS4-ECDSA-P256-SHA256 Credential="+sigV4aVectorAccessKey+"/20261214/s3/aws4_request, SignedHeaders=x-amz-date, Signature=deadbeef")
				return r
			},
			kind:   KindIncomplete,
			reason: "missing_signed_host",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := v.VerifyRequest(context.Background(), tc.req(), VerifyOptions{ExpectedService: "s3"})
			if err == nil || err.Kind != tc.kind || (tc.reason != "" && err.Reason != tc.reason) {
				t.Fatalf("error = %+v, want kind %v reason %q", err, tc.kind, tc.reason)
			}
		})
	}

	// Non-AWS Authorization schemes still pass through when no presign markers exist.
	bearer := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key", nil)
	bearer.Header.Set("Authorization", "Bearer token")
	if cred, err := v.VerifyRequest(context.Background(), bearer, VerifyOptions{ExpectedService: "s3"}); cred != nil || err != nil {
		t.Fatalf("bearer request = (%+v, %+v), want pass-through", cred, err)
	}
}

func TestVerifySigV4aPayloadHashAndSentinels(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	v := newSigV4aTestVerifier(now)

	body := []byte("payload")
	declared := SHA256Hex(body)
	req := httptest.NewRequest(http.MethodPut, "http://localhost:4566/bucket/key", strings.NewReader(string(body)))
	req.Header.Set("X-Amz-Content-Sha256", declared)
	signSigV4aHeaderPayload(t, req, declared, sigV4aVectorAccessKey, sigV4aVectorSecretKey, "us-east-1", "s3", now,
		map[string]string{"x-amz-content-sha256": declared})
	if _, err := v.VerifyRequest(context.Background(), req, VerifyOptions{ExpectedService: "s3", Body: body}); err != nil {
		t.Fatalf("valid S3 declared hash rejected: %v", err)
	}
	// S3 payload mismatch is reported distinctly from signature mismatch.
	if _, err := v.VerifyRequest(context.Background(), req, VerifyOptions{ExpectedService: "s3", Body: []byte("tampered")}); err == nil || err.Kind != KindPayloadMismatch {
		t.Fatalf("S3 payload mismatch error = %+v, want payload mismatch", err)
	}

	sr := httptest.NewRequest(http.MethodPut, "http://localhost:4566/bucket/key", nil)
	sr.Header.Set("X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD")
	signSigV4aHeaderPayload(t, sr, "UNSIGNED-PAYLOAD", sigV4aVectorAccessKey, sigV4aVectorSecretKey, "us-east-1", "s3", now,
		map[string]string{"x-amz-content-sha256": "UNSIGNED-PAYLOAD"})
	if _, err := v.VerifyRequest(context.Background(), sr, VerifyOptions{ExpectedService: "s3", BodyHash: "UNSIGNED-PAYLOAD"}); err != nil {
		t.Fatalf("valid UNSIGNED-PAYLOAD sentinel rejected: %v", err)
	}

	for _, sentinel := range []string{
		StreamingPayloadSigV4aSigned,
		StreamingPayloadSigV4aSignedTrailer,
	} {
		t.Run("unsupported sigv4a streaming sentinel "+sentinel, func(t *testing.T) {
			sr := httptest.NewRequest(http.MethodPut, "http://localhost:4566/bucket/key", nil)
			sr.Header.Set("X-Amz-Content-Sha256", sentinel)
			signSigV4aHeaderPayload(t, sr, sentinel, sigV4aVectorAccessKey, sigV4aVectorSecretKey, "us-east-1", "s3", now,
				map[string]string{"x-amz-content-sha256": sentinel})
			for name, opts := range map[string]VerifyOptions{
				"declared header": {ExpectedService: "s3"},
				"body hash":       {ExpectedService: "s3", BodyHash: sentinel},
			} {
				if _, err := v.VerifyRequest(context.Background(), sr, opts); err == nil || err.Kind != KindIncomplete || err.Reason != "unsupported_sigv4a_streaming" {
					t.Fatalf("%s sentinel %q error = %+v, want incomplete unsupported_sigv4a_streaming", name, sentinel, err)
				}
			}

			presign := signSigV4aPresignWithHeaders(t, "/bucket/key", "", sentinel,
				sigV4aVectorAccessKey, sigV4aVectorSecretKey, "us-east-1", "s3", now, "60", "",
				map[string]string{"X-Amz-Content-Sha256": sentinel})
			if _, err := v.VerifyRequest(context.Background(), presign, VerifyOptions{ExpectedService: "s3"}); err == nil || err.Kind != KindIncomplete || err.Reason != "unsupported_sigv4a_streaming" {
				t.Fatalf("presigned sentinel %q error = %+v, want incomplete unsupported_sigv4a_streaming", sentinel, err)
			}
		})
	}

	invalid := httptest.NewRequest(http.MethodPut, "http://localhost:4566/bucket/key", nil)
	invalid.Header.Set("X-Amz-Content-Sha256", "foo")
	signSigV4aHeaderPayload(t, invalid, "foo", sigV4aVectorAccessKey, sigV4aVectorSecretKey, "us-east-1", "s3", now,
		map[string]string{"x-amz-content-sha256": "foo"})
	if _, err := v.VerifyRequest(context.Background(), invalid, VerifyOptions{ExpectedService: "s3"}); err == nil || err.Kind != KindIncomplete || err.Reason != "invalid_payload_hash" {
		t.Fatalf("invalid payload hash error = %+v, want invalid_payload_hash", err)
	}
}

func TestVerifySigV4aSessionTokenRules(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	const (
		accessKey = "ASIASIGV4ASESSION01"
		secret    = "session-secret-v4a"
		token     = "session-token-v4a"
	)
	sessions := sts.NewMemorySessionStore()
	if err := sessions.StoreSession(accessKey, sts.SessionConfig{
		Account:         "000000000000",
		SecretAccessKey: secret,
		SessionToken:    token,
		Expiration:      now.Add(time.Hour),
		SessionKind:     "assumed-role",
		RoleName:        "Role",
		RoleSessionName: "sigv4a",
	}); err != nil {
		t.Fatalf("store session: %v", err)
	}
	resolver := &Resolver{
		Sessions:            sessions,
		Now:                 func() time.Time { return now },
		DefaultAccountID:    "000000000000",
		RootAccessKeyID:     sigV4aVectorAccessKey,
		RootSecretAccessKey: sigV4aVectorSecretKey,
	}
	v := NewVerifier(resolver)
	v.Now = func() time.Time { return now }
	v.ExpectedRegion = "us-east-1"

	headerWithToken := func(tok string) *http.Request {
		r := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key", nil)
		extra := map[string]string{}
		if tok != "" {
			extra["x-amz-security-token"] = tok
		}
		signSigV4aHeader(t, r, nil, accessKey, secret, "us-east-1", "s3", now, extra)
		return r
	}
	cred, err := v.VerifyRequest(context.Background(), headerWithToken(token), VerifyOptions{ExpectedService: "s3"})
	if err != nil || cred == nil || cred.Kind != PrincipalAssumedRole || cred.SessionToken != token {
		t.Fatalf("valid session header = (%+v, %+v)", cred, err)
	}
	if _, err := v.VerifyRequest(context.Background(), headerWithToken(""), VerifyOptions{ExpectedService: "s3"}); err == nil || err.Kind != KindInvalidToken {
		t.Fatalf("missing session token error = %+v, want invalid token", err)
	}
	if _, err := v.VerifyRequest(context.Background(), headerWithToken("other-token"), VerifyOptions{ExpectedService: "s3"}); err == nil || err.Kind != KindInvalidToken {
		t.Fatalf("wrong session token error = %+v, want invalid token", err)
	}

	// Token header present but not signed must be refused.
	unsignedToken := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key", nil)
	signSigV4aHeader(t, unsignedToken, nil, accessKey, secret, "us-east-1", "s3", now, nil)
	unsignedToken.Header.Set("X-Amz-Security-Token", token)
	if _, err := v.VerifyRequest(context.Background(), unsignedToken, VerifyOptions{ExpectedService: "s3"}); err == nil || err.Kind != KindIncomplete || err.Reason != "headers_not_signed" {
		t.Fatalf("unsigned session token error = %+v, want headers_not_signed", err)
	}

	// Presigned query session token works and is bound by the signature.
	presign := signSigV4aPresign(t, "/bucket/key", "", "UNSIGNED-PAYLOAD",
		accessKey, secret, "us-east-1", "s3", now, "60", token)
	cred, err = v.VerifyRequest(context.Background(), presign, VerifyOptions{ExpectedService: "s3"})
	if err != nil || cred == nil || cred.Kind != PrincipalAssumedRole {
		t.Fatalf("valid session presign = (%+v, %+v)", cred, err)
	}
	badPresign := httptest.NewRequest(http.MethodGet, strings.Replace(presign.URL.String(), token, "other-token", 1), nil)
	if _, err := v.VerifyRequest(context.Background(), badPresign, VerifyOptions{ExpectedService: "s3"}); err == nil || err.Kind != KindInvalidToken {
		t.Fatalf("wrong presign session token error = %+v, want invalid token", err)
	}

	// Static/root credentials must not accept a session token.
	rootToken := headerWithToken(token)
	rootToken.Header.Set("Authorization", strings.Replace(rootToken.Header.Get("Authorization"), accessKey, sigV4aVectorAccessKey, 1))
	if _, err := v.VerifyRequest(context.Background(), rootToken, VerifyOptions{ExpectedService: "s3"}); err == nil {
		t.Fatal("root with session token accepted")
	}

	// Expired STS session is reported as an expired credential.
	expiredSessions := sts.NewMemorySessionStore()
	_ = expiredSessions.StoreSession(accessKey, sts.SessionConfig{
		Account:         "000000000000",
		SecretAccessKey: secret,
		SessionToken:    token,
		Expiration:      now.Add(-time.Minute),
		SessionKind:     "assumed-role",
		RoleName:        "Role",
		RoleSessionName: "sigv4a",
	})
	expiredResolver := &Resolver{Sessions: expiredSessions, Now: func() time.Time { return now }, DefaultAccountID: "000000000000"}
	expiredVerifier := NewVerifier(expiredResolver)
	expiredVerifier.Now = func() time.Time { return now }
	if _, err := expiredVerifier.VerifyRequest(context.Background(), headerWithToken(token), VerifyOptions{ExpectedService: "s3"}); err == nil || err.Kind != KindExpiredCredential {
		t.Fatalf("expired session error = %+v, want expired credential", err)
	}
}

func TestExtractSigV4aCredentialsAndUnsupportedPost(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key", nil)
	req.Header.Set("Authorization", AlgorithmSigV4a+" Credential=AKIAV4AEXTRACT/20261215/s3/aws4_request, SignedHeaders=host, Signature=abc")
	req.Header.Set("X-Amz-Security-Token", "header-token")
	key, token, present, err := ExtractRequestCredential(req)
	if err != nil || !present || key != "AKIAV4AEXTRACT" || token != "header-token" {
		t.Fatalf("sigv4a header extract = key:%q token:%q present:%v err:%+v", key, token, present, err)
	}

	badHeader := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key", nil)
	badHeader.Header.Set("Authorization", AlgorithmSigV4a+" Credential=AKIA/20261215/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abc")
	if _, _, present, err := ExtractRequestCredential(badHeader); !present || err == nil || err.Kind != KindIncomplete {
		t.Fatalf("sigv4a 5-part header extract = present:%v err:%+v", present, err)
	}

	q := urlValues(map[string]string{
		"X-Amz-Algorithm":      AlgorithmSigV4a,
		"X-Amz-Credential":     "AKIAV4APRESIGN/20261215/s3/aws4_request",
		"X-Amz-Date":           "20261215T120000Z",
		"X-Amz-Expires":        "60",
		"X-Amz-Region-Set":     "us-east-1",
		"X-Amz-SignedHeaders":  "host",
		"X-Amz-Signature":      "deadbeef",
		"X-Amz-Security-Token": "query-token",
	})
	presign := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key?"+q, nil)
	key, token, present, err = ExtractRequestCredential(presign)
	if err != nil || !present || key != "AKIAV4APRESIGN" || token != "query-token" {
		t.Fatalf("sigv4a presign extract = key:%q token:%q present:%v err:%+v", key, token, present, err)
	}

	missingRegion := httptest.NewRequest(http.MethodGet,
		"http://localhost:4566/bucket/key?X-Amz-Algorithm="+AlgorithmSigV4a+
			"&X-Amz-Credential=AKIAV4APRESIGN%2F20261215%2Fs3%2Faws4_request"+
			"&X-Amz-Date=20261215T120000Z&X-Amz-Expires=60&X-Amz-SignedHeaders=host&X-Amz-Signature=deadbeef", nil)
	if _, _, present, err := ExtractRequestCredential(missingRegion); !present || err == nil || err.Kind != KindIncomplete || err.Reason != "missing_region_set" {
		t.Fatalf("sigv4a presign missing region = present:%v err:%+v", present, err)
	}

	postFields := map[string]string{
		"policy":           "eyJleHBpcmF0aW9uIjoiMjAzMC0wMS0wMVQwMDowMDowMFoifQ==",
		"x-amz-algorithm":  AlgorithmSigV4a,
		"x-amz-credential": "AKIAV4APOST/20261215/s3/aws4_request",
		"x-amz-date":       "20261215T120000Z",
		"x-amz-signature":  "deadbeef",
	}
	if _, _, present, err := ExtractS3PostCredential(postFields); !present || err == nil || err.Kind != KindAccessDenied {
		t.Fatalf("sigv4a POST extract = present:%v err:%+v, want AccessDenied", present, err)
	}
}

func urlValues(m map[string]string) string {
	parts := make([]string, 0, len(m))
	for k, v := range m {
		parts = append(parts, k+"="+v)
	}
	sort.Strings(parts)
	return strings.Join(parts, "&")
}

// Verify ecdsa signature parsing rejects a non-canonical DER with R=0 too.
func TestSigV4aAuthPartErrorMessages(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	v := newSigV4aTestVerifier(now)
	amzDate := now.Format(amzDateLayout)

	headerCases := []struct {
		name       string
		auth       string
		sigV4a     bool
		wantReason string
	}{
		{
			name:       "sigv4a missing signature",
			auth:       "AWS4-ECDSA-P256-SHA256 Credential=test/20261214/s3/aws4_request, SignedHeaders=host",
			sigV4a:     true,
			wantReason: "missing_authorization_parameter",
		},
		{
			name:       "sigv4a malformed part",
			auth:       "AWS4-ECDSA-P256-SHA256 Credential=test/20261214/s3/aws4_request, Broken, SignedHeaders=host, Signature=abc",
			sigV4a:     true,
			wantReason: "malformed_authorization",
		},
		{
			name:       "sigv4a duplicate parameter",
			auth:       "AWS4-ECDSA-P256-SHA256 Credential=test/20261214/s3/aws4_request, Credential=test/20261214/s3/aws4_request, SignedHeaders=host, Signature=abc",
			sigV4a:     true,
			wantReason: "duplicate_authorization_parameter",
		},
		{
			name:       "sigv4 missing signature keeps sigv4 form",
			auth:       "AWS4-HMAC-SHA256 Credential=test/20261214/us-east-1/s3/aws4_request, SignedHeaders=host",
			wantReason: "missing_authorization_parameter",
		},
		{
			name:       "sigv4 malformed part keeps sigv4 form",
			auth:       "AWS4-HMAC-SHA256 Credential=test/20261214/us-east-1/s3/aws4_request, Broken, SignedHeaders=host, Signature=abc",
			wantReason: "malformed_authorization",
		},
	}
	for _, tc := range headerCases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key", nil)
			r.Header.Set("X-Amz-Date", amzDate)
			r.Header.Set("X-Amz-Region-Set", "us-east-1")
			r.Header.Set("Authorization", tc.auth)
			_, err := v.VerifyRequest(context.Background(), r, VerifyOptions{ExpectedService: "s3"})
			wantMsg := messageMissingAuthParts
			if tc.sigV4a {
				wantMsg = messageMissingSigV4aAuthParts
			}
			if err == nil || err.Kind != KindIncomplete || err.Reason != tc.wantReason || err.Message != wantMsg {
				t.Fatalf("error = %+v, want kind incomplete reason %q message %q", err, tc.wantReason, wantMsg)
			}
			_, _, _, extractErr := ExtractRequestCredential(r)
			if extractErr == nil || extractErr.Kind != KindIncomplete || extractErr.Reason != tc.wantReason || extractErr.Message != wantMsg {
				t.Fatalf("extract error = %+v, want kind incomplete reason %q message %q", extractErr, tc.wantReason, wantMsg)
			}
		})
	}

	presignCases := []struct {
		name   string
		query  string
		sigV4a bool
	}{
		{
			name:   "sigv4a missing presign signature",
			query:  "X-Amz-Algorithm=" + AlgorithmSigV4a + "&X-Amz-Credential=test%2F20261214%2Fs3%2Faws4_request&X-Amz-Date=20261214T120000Z&X-Amz-Expires=60&X-Amz-Region-Set=us-east-1&X-Amz-SignedHeaders=host",
			sigV4a: true,
		},
		{
			name:  "sigv4 missing presign signature",
			query: "X-Amz-Algorithm=" + AlgorithmSigV4 + "&X-Amz-Credential=test%2F20261214%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date=20261214T120000Z&X-Amz-Expires=60&X-Amz-SignedHeaders=host",
		},
	}
	for _, tc := range presignCases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key?"+tc.query, nil)
			_, err := v.VerifyRequest(context.Background(), r, VerifyOptions{ExpectedService: "s3"})
			wantMsg := messageMissingAuthParts
			if tc.sigV4a {
				wantMsg = messageMissingSigV4aAuthParts
			}
			if err == nil || err.Kind != KindIncomplete || err.Reason != "missing_presign_parameter" || err.Message != wantMsg {
				t.Fatalf("error = %+v, want incomplete missing_presign_parameter message %q", err, wantMsg)
			}
			_, _, _, extractErr := ExtractRequestCredential(r)
			if extractErr == nil || extractErr.Kind != KindIncomplete || extractErr.Reason != "missing_presign_parameter" || extractErr.Message != wantMsg {
				t.Fatalf("extract error = %+v, want incomplete missing_presign_parameter message %q", extractErr, wantMsg)
			}
		})
	}
}

func TestParseSigV4aSignatureRangeChecks(t *testing.T) {
	// DER SEQUENCE { INTEGER 0, INTEGER 1 }.
	if _, _, ok := parseSigV4aSignature("3006020100020101"); ok {
		t.Fatal("zero R accepted")
	}
	// DER SEQUENCE { INTEGER 1, INTEGER 1 } parses structurally but has no
	// matching message; sanity-check the parser accepts it.
	if r, s, ok := parseSigV4aSignature("3006020101020101"); !ok || r.Int64() != 1 || s.Int64() != 1 {
		t.Fatalf("simple DER parse = (%v, %v, %v)", r, s, ok)
	}
	// Extra trailing bytes are rejected.
	if _, _, ok := parseSigV4aSignature("300602010102010100"); ok {
		t.Fatal("trailing DER bytes accepted")
	}
	// Invalid inner DER tag.
	if _, _, ok := parseSigV4aSignature(fmt.Sprintf("%x", []byte{0x30, 0x00})); ok {
		t.Fatal("empty sequence accepted")
	}
}
