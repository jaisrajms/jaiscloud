package aws

import (
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/aws/auth"
	"jaiscloud/internal/aws/sts"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

type countingBody struct {
	r     io.Reader
	bytes int64
}

func (c *countingBody) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.bytes += int64(n)
	return n, err
}

func (c *countingBody) Close() error { return nil }

func buildAdapterSignedChunked(t *testing.T, payload []byte, secret string, now time.Time) (string, string, string) {
	t.Helper()
	seedReq := httptest.NewRequest(http.MethodPut, "http://localhost:4566/bucket/key", nil)
	seedReq.Header.Set("X-Amz-Content-Sha256", auth.StreamingPayloadSigned)
	seedReq.Header.Set("Content-Encoding", "aws-chunked")
	seedReq.Header.Set("X-Amz-Decoded-Content-Length", fmt.Sprintf("%d", len(payload)))
	signAdapterRequest(t, seedReq, auth.StreamingPayloadSigned, "test", secret, "s3", now,
		[]string{"x-amz-content-sha256", "content-encoding", "x-amz-decoded-content-length"})
	authHeader := seedReq.Header.Get("Authorization")
	idx := strings.LastIndex(authHeader, "Signature=")
	seedSig := authHeader[idx+len("Signature="):]
	amzDate := now.UTC().Format("20060102T150405Z")
	scope := auth.CredentialScope{AccessKeyID: "test", Date: amzDate[:8], Region: "us-east-1", Service: "s3"}
	key := auth.DeriveSigningKey(secret, scope.Date, scope.Region, scope.Service)
	signChunk := func(prev, hash string) string {
		toSign := strings.Join([]string{
			"AWS4-HMAC-SHA256-PAYLOAD", amzDate, scope.CredentialScopeString(), prev,
			auth.SHA256Hex(nil), hash,
		}, "\n")
		return hex.EncodeToString(auth.HMACSHA256(key, []byte(toSign)))
	}
	var body strings.Builder
	prev := seedSig
	for off := 0; off < len(payload); off += 5 {
		end := off + 5
		if end > len(payload) {
			end = len(payload)
		}
		chunk := payload[off:end]
		sig := signChunk(prev, auth.SHA256Hex(chunk))
		fmt.Fprintf(&body, "%x;chunk-signature=%s\r\n", len(chunk), sig)
		body.Write(chunk)
		body.WriteString("\r\n")
		prev = sig
	}
	final := signChunk(prev, auth.SHA256Hex(nil))
	fmt.Fprintf(&body, "0;chunk-signature=%s\r\n\r\n", final)
	return authHeader, amzDate, body.String()
}

func TestAdapterS3ChunkedStreamingVerifiedInAuthorizeRequest(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	a := newAuthAdapter(t, now, sts.NewMemorySessionStore(), store.NewMemoryResourceStore())
	payload := []byte("streaming payload via signed chunks")
	authHeader, amzDate, body := buildAdapterSignedChunked(t, payload, "test", now)

	req := httptest.NewRequest(http.MethodPut, "http://localhost:4566/bucket/key", nil)
	counter := &countingBody{r: strings.NewReader(body)}
	req.Body = counter
	req.ContentLength = int64(len(body))
	req.Header.Set("X-Amz-Content-Sha256", auth.StreamingPayloadSigned)
	req.Header.Set("Content-Encoding", "aws-chunked")
	req.Header.Set("X-Amz-Decoded-Content-Length", fmt.Sprintf("%d", len(payload)))
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("Authorization", authHeader)

	nr, _, err := a.DetectAndDecode(req, nil)
	if err != nil {
		t.Fatalf("DetectAndDecode chunked: %v", err)
	}
	if counter.bytes != 0 {
		t.Fatalf("DetectAndDecode consumed %d bytes of the streaming body", counter.bytes)
	}
	if pe := a.AuthorizeRequest(req, nil, nr); pe != nil {
		t.Fatalf("AuthorizeRequest: %+v", pe)
	}
	if counter.bytes != 0 {
		t.Fatalf("AuthorizeRequest consumed %d bytes of the streaming body", counter.bytes)
	}
	got, err := io.ReadAll(req.Body)
	if err != nil {
		t.Fatalf("read wrapped body: %v", err)
	}
	if string(got) != string(payload) {
		t.Fatalf("decoded body = %q", got)
	}

	// Tampered chunk: the seed signature is valid, the chunk data is not.
	tamperedBody := strings.Replace(body, "strea", "STREA", 1)
	badReq := httptest.NewRequest(http.MethodPut, "http://localhost:4566/bucket/key", nil)
	badReq.Body = io.NopCloser(strings.NewReader(tamperedBody))
	badReq.ContentLength = int64(len(tamperedBody))
	badReq.Header = req.Header.Clone()
	badReq.Header.Set("Authorization", authHeader)
	badNR, _, err := a.DetectAndDecode(badReq, nil)
	if err != nil {
		t.Fatalf("DetectAndDecode tampered chunked: %v", err)
	}
	if pe := a.AuthorizeRequest(badReq, nil, badNR); pe != nil {
		t.Fatalf("AuthorizeRequest tampered seed: %+v", pe)
	}
	_, readErr := io.ReadAll(badReq.Body)
	var pe *model.ProviderError
	if !errors.As(readErr, &pe) || pe.Code != "SignatureDoesNotMatch" || pe.HTTPStatus != http.StatusForbidden {
		t.Fatalf("tampered chunk read error = %#v", readErr)
	}
}

type unexpectedEOFReadCloser struct {
	data []byte
}

func (u *unexpectedEOFReadCloser) Read(p []byte) (int, error) {
	if len(u.data) > 0 {
		n := copy(p, u.data)
		u.data = u.data[n:]
		return n, nil
	}
	return 0, io.ErrUnexpectedEOF
}

func (u *unexpectedEOFReadCloser) Close() error { return nil }

func TestAdapterS3ChunkedTransportTruncationReturnsIncompleteBody(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	a := newAuthAdapter(t, now, sts.NewMemorySessionStore(), store.NewMemoryResourceStore())
	payload := []byte("streaming payload via signed chunks")
	authHeader, amzDate, body := buildAdapterSignedChunked(t, payload, "test", now)
	truncated := body[:len(body)/2]
	req := httptest.NewRequest(http.MethodPut, "http://localhost:4566/bucket/key", nil)
	req.Body = &unexpectedEOFReadCloser{data: []byte(truncated)}
	req.ContentLength = int64(len(body))
	req.Header.Set("X-Amz-Content-Sha256", auth.StreamingPayloadSigned)
	req.Header.Set("Content-Encoding", "aws-chunked")
	req.Header.Set("X-Amz-Decoded-Content-Length", fmt.Sprintf("%d", len(payload)))
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("Authorization", authHeader)
	nr, _, err := a.DetectAndDecode(req, nil)
	if err != nil {
		t.Fatalf("DetectAndDecode: %v", err)
	}
	if pe := a.AuthorizeRequest(req, nil, nr); pe != nil {
		t.Fatalf("AuthorizeRequest: %+v", pe)
	}
	_, readErr := io.ReadAll(req.Body)
	var pe *model.ProviderError
	if !errors.As(readErr, &pe) || pe.Code != "IncompleteBody" || pe.HTTPStatus != http.StatusBadRequest {
		t.Fatalf("truncated chunked read error = %#v", readErr)
	}
}

func TestAdapterS3OrdinaryStreamingPayloadIntegrity(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	a := newAuthAdapter(t, now, sts.NewMemorySessionStore(), store.NewMemoryResourceStore())
	declared := auth.SHA256Hex([]byte("original payload"))
	req := httptest.NewRequest(http.MethodPut, "http://localhost:4566/bucket/key", strings.NewReader("tampered payload"))
	req.ContentLength = int64(len("tampered payload"))
	req.Header.Set("X-Amz-Content-Sha256", declared)
	signAdapterRequest(t, req, declared, "test", "test", "s3", now,
		[]string{"content-length", "x-amz-content-sha256"})
	nr, _, err := a.DetectAndDecode(req, nil)
	if err != nil {
		t.Fatalf("DetectAndDecode ordinary streaming PUT: %v", err)
	}
	if pe := a.AuthorizeRequest(req, nil, nr); pe != nil {
		t.Fatalf("AuthorizeRequest ordinary streaming PUT: %+v", pe)
	}
	_, readErr := io.ReadAll(req.Body)
	var pe *model.ProviderError
	if !errors.As(readErr, &pe) || pe.Code != "XAmzContentSHA256Mismatch" || pe.HTTPStatus != http.StatusBadRequest {
		t.Fatalf("tampered body read error = %#v", readErr)
	}

	// Matching body verifies cleanly.
	good := httptest.NewRequest(http.MethodPut, "http://localhost:4566/bucket/key", strings.NewReader("original payload"))
	good.ContentLength = int64(len("original payload"))
	good.Header.Set("X-Amz-Content-Sha256", declared)
	signAdapterRequest(t, good, declared, "test", "test", "s3", now,
		[]string{"content-length", "x-amz-content-sha256"})
	goodNR, _, err := a.DetectAndDecode(good, nil)
	if err != nil {
		t.Fatalf("DetectAndDecode good PUT: %v", err)
	}
	if pe := a.AuthorizeRequest(good, nil, goodNR); pe != nil {
		t.Fatalf("AuthorizeRequest good PUT: %+v", pe)
	}
	data, err := io.ReadAll(good.Body)
	if err != nil || string(data) != "original payload" {
		t.Fatalf("good body read = %q err=%v", data, err)
	}
}

func TestAdapterS3FlagOffAuthorizeRequestNoop(t *testing.T) {
	a := NewAdapter(adapterTestCodecs())
	req := httptest.NewRequest(http.MethodPut, "http://localhost:4566/bucket/key", strings.NewReader("body"))
	nr := &model.NormalizedRequest{Service: "s3", Action: "PutObject", Params: map[string]any{"_streaming": true}, Raw: req}
	if pe := a.AuthorizeRequest(req, nil, nr); pe != nil {
		t.Fatalf("flag-off AuthorizeRequest = %+v", pe)
	}
	data, _ := io.ReadAll(req.Body)
	if string(data) != "body" {
		t.Fatalf("flag-off body = %q", data)
	}
}
