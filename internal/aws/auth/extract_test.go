package auth

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

const testCredential = "AKIAEXTRACTTEST00001/20261215/us-east-1/s3/aws4_request"

func TestExtractRequestCredentialUnsignedAndNil(t *testing.T) {
	if _, _, present, err := ExtractRequestCredential(nil); present || err != nil {
		t.Fatalf("nil request = present:%v err:%+v", present, err)
	}
	req := httptest.NewRequest(http.MethodGet, "http://localhost:4566/", nil)
	if _, _, present, err := ExtractRequestCredential(req); present || err != nil {
		t.Fatalf("unsigned request = present:%v err:%+v", present, err)
	}
	// A request with a nil URL must not panic.
	req.URL = nil
	if _, _, present, err := ExtractRequestCredential(req); present || err != nil {
		t.Fatalf("nil URL unsigned = present:%v err:%+v", present, err)
	}
}

func TestExtractRequestCredentialSigV4Header(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key", nil)
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+testCredential+
		", SignedHeaders=host;x-amz-date, Signature=deadbeef")
	req.Header.Set("X-Amz-Security-Token", "session-token")
	key, token, present, err := ExtractRequestCredential(req)
	if err != nil || !present || key != "AKIAEXTRACTTEST00001" || token != "session-token" {
		t.Fatalf("valid header = key:%q token:%q present:%v err:%+v", key, token, present, err)
	}

	// Request with a nil URL still supports header auth.
	reqNoURL := httptest.NewRequest(http.MethodGet, "http://localhost/", nil)
	reqNoURL.Header.Set("Authorization", req.Header.Get("Authorization"))
	reqNoURL.URL = nil
	if key, _, present, err := ExtractRequestCredential(reqNoURL); err != nil || !present || key != "AKIAEXTRACTTEST00001" {
		t.Fatalf("header with nil URL = key:%q present:%v err:%+v", key, present, err)
	}

	bad := []struct {
		name string
		auth string
		kind ErrorKind
	}{
		{"empty header", "   ", KindIncomplete},
		{"credential only", "AWS4-HMAC-SHA256 Credential=" + testCredential, KindIncomplete},
		{"missing signed headers", "AWS4-HMAC-SHA256 Credential=" + testCredential + ", Signature=abc", KindIncomplete},
		{"missing signature", "AWS4-HMAC-SHA256 Credential=" + testCredential + ", SignedHeaders=host", KindIncomplete},
		{"malformed part", "AWS4-HMAC-SHA256 Credential=" + testCredential + ", Broken", KindIncomplete},
		{"duplicate parameter", "AWS4-HMAC-SHA256 Credential=" + testCredential + ", Credential=" + testCredential + ", SignedHeaders=host, Signature=abc", KindIncomplete},
		{"short scope", "AWS4-HMAC-SHA256 Credential=AKIA/20261215/us-east-1/s3, SignedHeaders=host, Signature=abc", KindIncomplete},
		{"sigv4a", "AWS4-ECDSA-P256-SHA256 Credential=AKIA/20261215/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abc", KindUnsupportedAlgorithm},
		{"unreadable", "Bearer token", KindIncomplete},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "http://localhost/", nil)
			r.Header.Set("Authorization", tc.auth)
			_, _, present, err := ExtractRequestCredential(r)
			if !present || err == nil || err.Kind != tc.kind {
				t.Fatalf("auth %q = present:%v err:%+v, want kind %v", tc.auth, present, err, tc.kind)
			}
		})
	}

	// SigV2 Authorization header with key and signature is still readable.
	reqV2 := httptest.NewRequest(http.MethodGet, "http://localhost/", nil)
	reqV2.Header.Set("Authorization", "AWS AKIAV2KEY:sig")
	if key, _, present, err := ExtractRequestCredential(reqV2); err != nil || !present || key != "AKIAV2KEY" {
		t.Fatalf("sigv2 header = key:%q present:%v err:%+v", key, present, err)
	}
	reqBadV2 := httptest.NewRequest(http.MethodGet, "http://localhost/", nil)
	reqBadV2.Header.Set("Authorization", "AWS AKIAV2KEY:")
	if _, _, present, err := ExtractRequestCredential(reqBadV2); !present || err == nil {
		t.Fatalf("malformed sigv2 = present:%v err:%+v", present, err)
	}
}

func validPresignQuery() url.Values {
	q := url.Values{}
	q.Set("X-Amz-Algorithm", AlgorithmSigV4)
	q.Set("X-Amz-Credential", testCredential)
	q.Set("X-Amz-Date", "20261215T120000Z")
	q.Set("X-Amz-Expires", "3600")
	q.Set("X-Amz-SignedHeaders", "host")
	q.Set("X-Amz-Signature", "deadbeef")
	q.Set("X-Amz-Security-Token", "query-token")
	return q
}

func presignRequest(t *testing.T, q url.Values) *http.Request {
	t.Helper()
	return httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key?"+q.Encode(), nil)
}

func TestExtractRequestCredentialPresigned(t *testing.T) {
	req := presignRequest(t, validPresignQuery())
	key, token, present, err := ExtractRequestCredential(req)
	if err != nil || !present || key != "AKIAEXTRACTTEST00001" || token != "query-token" {
		t.Fatalf("valid presign = key:%q token:%q present:%v err:%+v", key, token, present, err)
	}

	// Header token takes precedence over the query token, matching the verifier.
	req.Header.Set("X-Amz-Security-Token", "header-token")
	_, token, _, err = ExtractRequestCredential(req)
	if err != nil || token != "header-token" {
		t.Fatalf("presign header token precedence = token:%q err:%+v", token, err)
	}

	// Mixed Authorization header and presigned query is refused.
	mixed := presignRequest(t, validPresignQuery())
	mixed.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+testCredential+", SignedHeaders=host, Signature=abc")
	if _, _, present, err := ExtractRequestCredential(mixed); !present || err == nil || err.Kind != KindIncomplete {
		t.Fatalf("mixed request = present:%v err:%+v", present, err)
	}
	nonSigV4 := presignRequest(t, validPresignQuery())
	nonSigV4.Header.Set("Authorization", "Bearer token")
	if _, _, present, err := ExtractRequestCredential(nonSigV4); !present || err == nil || err.Kind != KindIncomplete {
		t.Fatalf("non-sigv4 header + presign = present:%v err:%+v", present, err)
	}

	bad := []struct {
		name   string
		mutate func(url.Values)
		kind   ErrorKind
	}{
		{"missing algorithm", func(q url.Values) { q.Del("X-Amz-Algorithm") }, KindIncomplete},
		{"wrong algorithm", func(q url.Values) { q.Set("X-Amz-Algorithm", "AWS4-HMAC-SHA256-BAD") }, KindIncomplete},
		{"sigv4a algorithm", func(q url.Values) { q.Set("X-Amz-Algorithm", AlgorithmSigV4a) }, KindUnsupportedAlgorithm},
		{"missing credential", func(q url.Values) { q.Del("X-Amz-Credential") }, KindIncomplete},
		{"bad credential scope", func(q url.Values) { q.Set("X-Amz-Credential", "AKIA/20261215/s3") }, KindIncomplete},
		{"missing signed headers", func(q url.Values) { q.Del("X-Amz-SignedHeaders") }, KindIncomplete},
		{"missing signature", func(q url.Values) { q.Del("X-Amz-Signature") }, KindIncomplete},
		{"missing date", func(q url.Values) { q.Del("X-Amz-Date") }, KindIncomplete},
		{"invalid date", func(q url.Values) { q.Set("X-Amz-Date", "not-a-date") }, KindIncomplete},
		{"missing expires", func(q url.Values) { q.Del("X-Amz-Expires") }, KindIncomplete},
		{"expires zero", func(q url.Values) { q.Set("X-Amz-Expires", "0") }, KindIncomplete},
		{"expires too large", func(q url.Values) { q.Set("X-Amz-Expires", "604801") }, KindIncomplete},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			q := validPresignQuery()
			tc.mutate(q)
			r := presignRequest(t, q)
			_, _, present, err := ExtractRequestCredential(r)
			if !present || err == nil || err.Kind != tc.kind {
				t.Fatalf("presign %s = present:%v err:%+v, want kind %v", tc.name, present, err, tc.kind)
			}
		})
	}

	malformed := httptest.NewRequest(http.MethodGet, "http://localhost/bucket/key?X-Amz-Algorithm=%zz", nil)
	if _, _, present, err := ExtractRequestCredential(malformed); !present || err == nil {
		t.Fatalf("malformed presign query = present:%v err:%+v", present, err)
	}
}

func TestExtractS3PostCredential(t *testing.T) {
	valid := map[string]string{
		"policy":               "eyJleHBpcmF0aW9uIjoiMjAzMC0wMS0wMVQwMDowMDowMFoifQ==",
		"x-amz-algorithm":      AlgorithmSigV4,
		"x-amz-credential":     testCredential,
		"x-amz-date":           "20261215T120000Z",
		"x-amz-signature":      "deadbeef",
		"x-amz-security-token": "post-token",
	}
	key, token, present, err := ExtractS3PostCredential(valid)
	if err != nil || !present || key != "AKIAEXTRACTTEST00001" || token != "post-token" {
		t.Fatalf("valid POST = key:%q token:%q present:%v err:%+v", key, token, present, err)
	}
	if _, _, present, err := ExtractS3PostCredential(map[string]string{"key": "file.txt"}); present || err != nil {
		t.Fatalf("unsigned POST = present:%v err:%+v", present, err)
	}
	if _, _, present, err := ExtractS3PostCredential(nil); present || err != nil {
		t.Fatalf("nil POST fields = present:%v err:%+v", present, err)
	}

	cases := []struct {
		name   string
		mutate func(map[string]string)
		kind   ErrorKind
	}{
		{"policy without credential", func(f map[string]string) { delete(f, "x-amz-credential") }, KindIncomplete},
		{"credential without algorithm", func(f map[string]string) { delete(f, "x-amz-algorithm") }, KindIncomplete},
		{"credential without policy", func(f map[string]string) { delete(f, "policy") }, KindIncomplete},
		{"credential without signature", func(f map[string]string) { delete(f, "x-amz-signature") }, KindIncomplete},
		{"credential without date", func(f map[string]string) { delete(f, "x-amz-date") }, KindIncomplete},
		{"date mismatch", func(f map[string]string) { f["x-amz-date"] = "20261216T120000Z" }, KindIncomplete},
		{"wrong algorithm", func(f map[string]string) { f["x-amz-algorithm"] = "AWS4-OTHER" }, KindIncomplete},
		{"sigv4a algorithm", func(f map[string]string) { f["x-amz-algorithm"] = AlgorithmSigV4a }, KindUnsupportedAlgorithm},
		{"sigv2 fields", func(f map[string]string) {
			delete(f, "x-amz-credential")
			delete(f, "x-amz-algorithm")
			f["awsaccesskeyid"] = "AKIAV2"
			f["signature"] = "sig"
		}, KindIncomplete},
		{"region set field", func(f map[string]string) { f["x-amz-region-set"] = "us-east-1" }, KindIncomplete},
		{"wrong service scope", func(f map[string]string) {
			f["x-amz-credential"] = strings.Replace(testCredential, "/s3/", "/sqs/", 1)
		}, KindIncomplete},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fields := make(map[string]string, len(valid))
			for k, v := range valid {
				fields[k] = v
			}
			tc.mutate(fields)
			_, _, present, err := ExtractS3PostCredential(fields)
			if !present || err == nil || err.Kind != tc.kind {
				t.Fatalf("POST %s = present:%v err:%+v, want kind %v", tc.name, present, err, tc.kind)
			}
		})
	}
}
