package aws

import (
	"crypto/ecdsa"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/aws/auth"
	"jaiscloud/internal/aws/sts"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func signAdapterSigV4aRequest(t *testing.T, req *http.Request, payloadHash, accessKey, secretKey, regionSet, service string,
	signedAt time.Time, extraSigned map[string]string) {
	t.Helper()
	amzDate := signedAt.UTC().Format("20060102T150405Z")
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Region-Set", regionSet)
	headers := map[string]string{
		"host":             req.Host,
		"x-amz-date":       amzDate,
		"x-amz-region-set": regionSet,
	}
	for k, v := range extraSigned {
		lk := strings.ToLower(k)
		headers[lk] = v
		if lk != "host" {
			req.Header.Set(k, v)
		}
	}
	names := make([]string, 0, len(headers))
	for name := range headers {
		names = append(names, name)
	}
	sort.Strings(names)
	signedHeaders := strings.Join(names, ";")
	canonicalHeaders := auth.CanonicalHeaders(signedHeaders, func(name string) string {
		if v, ok := headers[name]; ok {
			return v
		}
		return req.Header.Get(name)
	})
	rawPath := req.URL.EscapedPath()
	if rawPath == "" {
		rawPath = "/"
	}
	scope := auth.SigV4aCredentialScope{AccessKeyID: accessKey, Date: amzDate[:8], Service: service}
	canonical := req.Method + "\n" + auth.CanonicalURI(service, rawPath) + "\n" +
		auth.CanonicalQueryString(req.URL.RawQuery, false) + "\n" + canonicalHeaders + "\n" +
		signedHeaders + "\n" + payloadHash
	toSign := auth.AlgorithmSigV4a + "\n" + amzDate + "\n" + scope.CredentialScopeString() + "\n" + auth.SHA256Hex([]byte(canonical))
	key, err := auth.DeriveSigV4aPrivateKey(accessKey, secretKey)
	if err != nil {
		t.Fatalf("derive sigv4a key: %v", err)
	}
	digest := sha256.Sum256([]byte(toSign))
	sig, err := ecdsa.SignASN1(rand.Reader, key, digest[:])
	if err != nil {
		t.Fatalf("sign sigv4a: %v", err)
	}
	req.Header.Set("Authorization", auth.AlgorithmSigV4a+" Credential="+accessKey+"/"+scope.CredentialScopeString()+
		", SignedHeaders="+signedHeaders+", Signature="+hex.EncodeToString(sig))
}

func TestAdapterSigV4aMultiRegionRoutingAndEnrichment(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	a := newAuthAdapter(t, now, sts.NewMemorySessionStore(), store.NewMemoryResourceStore())
	body := []byte("{}")

	newReq := func(regionSet string) *http.Request {
		req := httptest.NewRequest(http.MethodPost, "http://localhost:4566/", strings.NewReader(string(body)))
		req.Header.Set("Content-Type", "application/x-amz-json-1.0")
		req.Header.Set("X-Amz-Target", "AmazonSQS.ListQueues")
		signAdapterSigV4aRequest(t, req, auth.SHA256Hex(body), "test", "test", regionSet, "sqs", now, map[string]string{
			"content-type": "application/x-amz-json-1.0",
			"x-amz-target": "AmazonSQS.ListQueues",
		})
		return req
	}

	req := newReq("us-west-2,us-east-1")
	nr, _, err := a.DetectAndDecode(req, body)
	if err != nil {
		t.Fatalf("multi-region sigv4a request rejected: %v", err)
	}
	if nr.Action != "ListQueues" {
		t.Fatalf("action = %q, want ListQueues", nr.Action)
	}
	region, account, accessKey := a.EnrichRequest(req, "us-east-1", "000000000000")
	if region != "us-east-1" || account != "000000000000" || accessKey != "test" {
		t.Fatalf("EnrichRequest(us-east-1) = region %q account %q accessKey %q", region, account, accessKey)
	}
	if region, _, _ := a.EnrichRequest(newReq("us-west-2,us-east-1"), "us-west-2", "000000000000"); region != "us-west-2" {
		t.Fatalf("EnrichRequest(us-west-2) = region %q, want configured us-west-2", region)
	}
	if region, _, _ := a.EnrichRequest(newReq("us-west-2,eu-west-1"), "us-east-1", "000000000000"); region != "us-east-1" {
		t.Fatalf("EnrichRequest configured-not-in-set = region %q, want configured fallback us-east-1", region)
	}

	// A configured region outside the signed region set fails verification.
	notInSet := newReq("us-west-2")
	_, _, derr := a.DetectAndDecode(notInSet, body)
	pe, ok := derr.(*model.ProviderError)
	if !ok || pe.Code != "InvalidSignatureException" || pe.HTTPStatus != http.StatusForbidden {
		t.Fatalf("region-set mismatch error = %#v, want InvalidSignatureException 403", derr)
	}
	// Even for prediction/enrichment, the configured/default emulator region
	// is kept rather than routing to an arbitrary region in the set.
	if region, _, _ := a.EnrichRequest(newReq("us-west-2"), "us-east-1", "000000000000"); region != "us-east-1" {
		t.Fatalf("EnrichRequest configured-not-in-set = region %q, want us-east-1", region)
	}
}

func TestAdapterS3SigV4aStreamingSentinelRejected(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	a := newAuthAdapter(t, now, sts.NewMemorySessionStore(), store.NewMemoryResourceStore())
	for _, sentinel := range []string{
		auth.StreamingPayloadSigV4aSigned,
		auth.StreamingPayloadSigV4aSignedTrailer,
	} {
		t.Run(sentinel, func(t *testing.T) {
			body := []byte("0\r\n\r\n")
			req := httptest.NewRequest(http.MethodPut, "http://localhost:4566/bucket/key", strings.NewReader(string(body)))
			req.Header.Set("X-Amz-Content-Sha256", sentinel)
			req.Header.Set("Content-Encoding", "aws-chunked")
			signAdapterSigV4aRequest(t, req, sentinel, "test", "test", "us-east-1", "s3", now, map[string]string{
				"x-amz-content-sha256": sentinel,
				"content-encoding":     "aws-chunked",
			})
			_, codec, err := a.DetectAndDecode(req, body)
			pe, ok := err.(*model.ProviderError)
			if !ok || pe.Code != "IncompleteSignature" || pe.HTTPStatus != http.StatusBadRequest {
				t.Fatalf("error = %#v, want IncompleteSignature 400", err)
			}
			if !strings.Contains(pe.Message, "SigV4a aws-chunked streaming") {
				t.Fatalf("message = %q, want SigV4a streaming refusal", pe.Message)
			}
			status, _, respBody := codec.EncodeError(nil, pe)
			if status != http.StatusBadRequest || !strings.Contains(string(respBody), "IncompleteSignature") {
				t.Fatalf("encoded error status=%d body=%s", status, respBody)
			}
		})
	}
}
