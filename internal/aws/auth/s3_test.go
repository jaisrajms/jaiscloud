package auth

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/aws/sts"
)

func s3TestChunkSig(key []byte, scope CredentialScope, amzDate, prev, payloadHash string) string {
	toSign := strings.Join([]string{
		"AWS4-HMAC-SHA256-PAYLOAD", amzDate, scope.CredentialScopeString(), prev,
		SHA256Hex(nil), payloadHash,
	}, "\n")
	return hex.EncodeToString(HMACSHA256(key, []byte(toSign)))
}

func s3TestTrailerSig(key []byte, scope CredentialScope, amzDate, prev, canonicalTrailer string) string {
	toSign := strings.Join([]string{
		"AWS4-HMAC-SHA256-TRAILER", amzDate, scope.CredentialScopeString(), prev,
		SHA256Hex([]byte(canonicalTrailer)),
	}, "\n")
	return hex.EncodeToString(HMACSHA256(key, []byte(toSign)))
}

func buildSignedChunkStream(payload []byte, chunkSize int, key []byte, scope CredentialScope, amzDate, seed string) []byte {
	var out []byte
	prev := seed
	for off := 0; off < len(payload); off += chunkSize {
		end := off + chunkSize
		if end > len(payload) {
			end = len(payload)
		}
		chunk := payload[off:end]
		sig := s3TestChunkSig(key, scope, amzDate, prev, SHA256Hex(chunk))
		out = append(out, []byte(fmt.Sprintf("%x;chunk-signature=%s\r\n", len(chunk), sig))...)
		out = append(out, chunk...)
		out = append(out, '\r', '\n')
		prev = sig
	}
	zero := s3TestChunkSig(key, scope, amzDate, prev, SHA256Hex(nil))
	out = append(out, []byte(fmt.Sprintf("0;chunk-signature=%s\r\n\r\n", zero))...)
	return out
}

func newTestS3StreamingSession(kind s3StreamingKind, trailerNames []string, expectedLength int64) (*S3StreamingSession, []byte) {
	scope := CredentialScope{AccessKeyID: "test", Date: "20261214", Region: "us-east-1", Service: "s3"}
	amzDate := "20261214T120000Z"
	seed := SHA256Hex([]byte("seed"))
	key := DeriveSigningKey("test", scope.Date, scope.Region, scope.Service)
	return &S3StreamingSession{
		Credential:            &Credential{AccessKeyID: "test", SecretAccessKey: "test", Kind: PrincipalRoot},
		Scope:                 scope,
		AmzDate:               amzDate,
		SeedSignature:         seed,
		SigningKey:            key,
		Kind:                  kind,
		TrailerNames:          trailerNames,
		ExpectedDecodedLength: expectedLength,
	}, key
}

type countingReadCloser struct {
	r     io.Reader
	bytes int64
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.bytes += int64(n)
	return n, err
}

func (c *countingReadCloser) Close() error { return nil }

func TestS3ChunkedReaderSignedValidAndTampered(t *testing.T) {
	payload := []byte(strings.Repeat("0123456789abcdef", 2000))
	sess, key := newTestS3StreamingSession(s3StreamingSigned, nil, int64(len(payload)))
	stream := buildSignedChunkStream(payload, 4096, key, sess.Scope, sess.AmzDate, sess.SeedSignature)
	r := NewS3ChunkedReader(io.NopCloser(strings.NewReader(string(stream))), sess)
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("valid signed chunks rejected: %v", err)
	}
	if string(got) != string(payload) {
		t.Fatalf("decoded %d bytes want %d", len(got), len(payload))
	}

	// Tamper one data byte in place (same length) without re-signing.
	tampered := append([]byte(nil), stream...)
	idx := strings.Index(string(tampered), "01234567")
	if idx < 0 {
		t.Fatal("payload not found in stream")
	}
	tampered[idx] = 'X'
	r2 := NewS3ChunkedReader(io.NopCloser(strings.NewReader(string(tampered))), sess)
	_, err = io.ReadAll(r2)
	aerr := err.(*Error)
	if aerr.Kind != KindSignatureMismatch || aerr.Reason != "chunk_signature_mismatch" {
		t.Fatalf("tampered chunk error = %+v", aerr)
	}

	// Truncated stream.
	truncated := stream[:len(stream)-20]
	r3 := NewS3ChunkedReader(io.NopCloser(strings.NewReader(string(truncated))), sess)
	_, err = io.ReadAll(r3)
	if aerr := err.(*Error); aerr.Kind != KindIncompleteBody {
		t.Fatalf("truncated stream error = %+v", aerr)
	}

	// Decoded length mismatch.
	badLenSess, _ := newTestS3StreamingSession(s3StreamingSigned, nil, int64(len(payload)-1))
	r4 := NewS3ChunkedReader(io.NopCloser(strings.NewReader(string(stream))), badLenSess)
	_, err = io.ReadAll(r4)
	if aerr := err.(*Error); aerr.Kind != KindIncompleteBody {
		t.Fatalf("decoded length error = %+v", aerr)
	}
}

func TestS3ChunkedReaderStreamsWithoutBuffering(t *testing.T) {
	payload := make([]byte, 256*1024)
	_, _ = rand.Read(payload)
	sess, key := newTestS3StreamingSession(s3StreamingSigned, nil, int64(len(payload)))
	stream := buildSignedChunkStream(payload, 64*1024, key, sess.Scope, sess.AmzDate, sess.SeedSignature)
	counter := &countingReadCloser{r: strings.NewReader(string(stream))}
	r := NewS3ChunkedReader(counter, sess)
	buf := make([]byte, 16)
	n, err := r.Read(buf)
	if err != nil {
		t.Fatalf("first read: %v", err)
	}
	if n == 0 || n > 16 {
		t.Fatalf("first read n=%d", n)
	}
	if counter.bytes >= int64(len(stream)) {
		t.Fatalf("reader consumed whole stream (%d/%d) for first read", counter.bytes, len(stream))
	}
	if counter.bytes > 64*1024 {
		t.Fatalf("reader buffered %d bytes before first read", counter.bytes)
	}
	rest, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("remaining read: %v", err)
	}
	if len(rest) != len(payload)-n {
		t.Fatalf("remaining bytes = %d, want %d", len(rest), len(payload)-n)
	}
	if counter.bytes != int64(len(stream)) {
		t.Fatalf("underlying bytes read = %d, want %d", counter.bytes, len(stream))
	}
}

func TestS3ChunkedReaderSignedTrailerAndChecksum(t *testing.T) {
	payload := []byte("trailer payload bytes")
	sum := crc32.ChecksumIEEE(payload)
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], sum)
	crc := base64.StdEncoding.EncodeToString(b[:])

	sess, key := newTestS3StreamingSession(s3StreamingSignedTrailer, []string{"x-amz-checksum-crc32"}, int64(len(payload)))
	chunkSig := s3TestChunkSig(key, sess.Scope, sess.AmzDate, sess.SeedSignature, SHA256Hex(payload))
	zeroSig := s3TestChunkSig(key, sess.Scope, sess.AmzDate, chunkSig, SHA256Hex(nil))
	canonical := "x-amz-checksum-crc32:" + crc + "\n"
	trSig := s3TestTrailerSig(key, sess.Scope, sess.AmzDate, zeroSig, canonical)
	valid := fmt.Sprintf("%x;chunk-signature=%s\r\n%s\r\n0;chunk-signature=%s\r\nx-amz-checksum-crc32:%s\r\nx-amz-trailer-signature:%s\r\n\r\n",
		len(payload), chunkSig, payload, zeroSig, crc, trSig)
	r := NewS3ChunkedReader(io.NopCloser(strings.NewReader(valid)), sess)
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("valid signed trailer rejected: %v", err)
	}
	if string(got) != string(payload) {
		t.Fatalf("decoded trailer payload = %q", got)
	}

	// Checksum changed and trailer signature recomputed, so the checksum
	// integrity check itself must reject it.
	badCRC := "AAAAAA=="
	badCanonical := "x-amz-checksum-crc32:" + badCRC + "\n"
	badTrSig := s3TestTrailerSig(key, sess.Scope, sess.AmzDate, zeroSig, badCanonical)
	bad := fmt.Sprintf("%x;chunk-signature=%s\r\n%s\r\n0;chunk-signature=%s\r\nx-amz-checksum-crc32:%s\r\nx-amz-trailer-signature:%s\r\n\r\n",
		len(payload), chunkSig, payload, zeroSig, badCRC, badTrSig)
	r2 := NewS3ChunkedReader(io.NopCloser(strings.NewReader(bad)), sess)
	_, err = io.ReadAll(r2)
	if aerr, ok := err.(*Error); !ok || aerr.Kind != KindChecksumMismatch {
		t.Fatalf("bad trailer checksum error = %+v", err)
	}

	// Wrong trailer signature.
	wrongSig := strings.Replace(valid, trSig, strings.Repeat("0", len(trSig)), 1)
	r3 := NewS3ChunkedReader(io.NopCloser(strings.NewReader(wrongSig)), sess)
	_, err = io.ReadAll(r3)
	if aerr, ok := err.(*Error); !ok || aerr.Kind != KindSignatureMismatch {
		t.Fatalf("bad trailer signature error = %+v", err)
	}
}

func TestS3ChunkedReaderUnsignedTrailer(t *testing.T) {
	payload := []byte("unsigned trailer payload")
	sum := crc32.ChecksumIEEE(payload)
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], sum)
	crc := base64.StdEncoding.EncodeToString(b[:])
	sess, _ := newTestS3StreamingSession(s3StreamingUnsignedTrailer, []string{"x-amz-checksum-crc32"}, int64(len(payload)))
	body := fmt.Sprintf("%x\r\n%s\r\n0\r\nx-amz-checksum-crc32:%s\r\n\r\n", len(payload), payload, crc)
	r := NewS3ChunkedReader(io.NopCloser(strings.NewReader(body)), sess)
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("valid unsigned trailer rejected: %v", err)
	}
	if string(got) != string(payload) {
		t.Fatalf("unsigned trailer payload = %q", got)
	}
	badBody := fmt.Sprintf("%x\r\n%s\r\n0\r\nx-amz-checksum-crc32:AAAAAA==\r\n\r\n", len(payload), payload)
	r2 := NewS3ChunkedReader(io.NopCloser(strings.NewReader(badBody)), sess)
	_, err = io.ReadAll(r2)
	if aerr, ok := err.(*Error); !ok || aerr.Kind != KindChecksumMismatch {
		t.Fatalf("bad unsigned trailer error = %+v", err)
	}
}

func TestS3PayloadHashMismatchRules(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	v := newTestVerifier(now)
	body := []byte("signed body")
	declared := SHA256Hex(body)

	req := httptest.NewRequest(http.MethodPut, "http://localhost:4566/bucket/key", strings.NewReader(string(body)))
	req.ContentLength = int64(len(body))
	req.Header.Set("X-Amz-Content-Sha256", declared)
	signRequestWithPayloadHash(t, req, declared, "test", "test", "us-east-1", "s3", now, map[string]string{
		"x-amz-content-sha256": declared,
	})
	if _, err := v.VerifyRequest(context.Background(), req, VerifyOptions{ExpectedService: "s3", Body: body}); err != nil {
		t.Fatalf("matching S3 payload hash rejected: %v", err)
	}
	if _, err := v.VerifyRequest(context.Background(), req, VerifyOptions{ExpectedService: "s3", Body: []byte("tampered")}); err == nil || err.Kind != KindPayloadMismatch {
		t.Fatalf("tampered S3 body error = %+v, want payload mismatch", err)
	}

	// UNSIGNED-PAYLOAD is a valid signed sentinel for S3.
	unsignedReq := httptest.NewRequest(http.MethodPut, "http://localhost:4566/bucket/key", nil)
	unsignedReq.Header.Set("X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD")
	signRequestWithPayloadHash(t, unsignedReq, "UNSIGNED-PAYLOAD", "test", "test", "us-east-1", "s3", now, map[string]string{
		"x-amz-content-sha256": "UNSIGNED-PAYLOAD",
	})
	if _, err := v.VerifyRequest(context.Background(), unsignedReq, VerifyOptions{ExpectedService: "s3"}); err != nil {
		t.Fatalf("UNSIGNED-PAYLOAD S3 request rejected: %v", err)
	}

	// S3 path canonicalization preserves raw wire paths without normalization.
	if got := CanonicalURI("s3", "/bucket//a/../b%2Fc"); got != "/bucket//a/../b%2Fc" {
		t.Fatalf("S3 canonical URI = %q", got)
	}
}

func makePresignedPostValues(t *testing.T, now time.Time, key string, secret, accessKey, token string, extraConditions []any, expiration time.Time) (map[string]string, string) {
	t.Helper()
	scope := CredentialScope{AccessKeyID: accessKey, Date: now.UTC().Format(amzDateLayout)[:8], Region: "us-east-1", Service: "s3"}
	amzDate := now.UTC().Format(amzDateLayout)
	credential := accessKey + "/" + scope.CredentialScopeString()
	conditions := []any{
		map[string]string{"x-amz-algorithm": AlgorithmSigV4},
		map[string]string{"bucket": "sig-bucket"},
		map[string]string{"x-amz-credential": credential},
		map[string]string{"x-amz-date": amzDate},
		map[string]string{"key": key},
	}
	if token != "" {
		conditions = append(conditions, map[string]string{"x-amz-security-token": token})
	}
	conditions = append(conditions, extraConditions...)
	doc := map[string]any{"expiration": expiration.UTC().Format(time.RFC3339), "conditions": conditions}
	raw, _ := json.Marshal(doc)
	policy := base64.StdEncoding.EncodeToString(raw)
	sig := hex.EncodeToString(HMACSHA256(DeriveSigningKey(secret, scope.Date, scope.Region, scope.Service), []byte(policy)))
	fields := map[string]string{
		"key":              key,
		"policy":           policy,
		"x-amz-algorithm":  AlgorithmSigV4,
		"x-amz-credential": credential,
		"x-amz-date":       amzDate,
		"x-amz-signature":  sig,
	}
	if token != "" {
		fields["x-amz-security-token"] = token
	}
	return fields, policy
}

func TestS3PresignedPostVerification(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	v := newTestVerifier(now)

	fields, _ := makePresignedPostValues(t, now, "posted.txt", "test", "test", "", nil, now.Add(time.Hour))
	cred, err := v.VerifyPresignedPost(context.Background(), httptest.NewRequest(http.MethodPost, "/", nil), S3PostForm{
		Fields: fields, Bucket: "sig-bucket", Key: "posted.txt", ContentLength: 5,
	})
	if err != nil || cred == nil || cred.Kind != PrincipalRoot {
		t.Fatalf("valid presigned POST = (%+v, %+v)", cred, err)
	}

	// Unsigned form passes through to authorization.
	if cred, err := v.VerifyPresignedPost(context.Background(), nil, S3PostForm{
		Fields: map[string]string{"key": "a"}, Bucket: "sig-bucket", Key: "a",
	}); cred != nil || err != nil {
		t.Fatalf("unsigned POST = (%+v, %+v), want pass-through", cred, err)
	}

	// Wrong secret.
	badFields, _ := makePresignedPostValues(t, now, "posted.txt", "wrong", "test", "", nil, now.Add(time.Hour))
	if _, err := v.VerifyPresignedPost(context.Background(), nil, S3PostForm{
		Fields: badFields, Bucket: "sig-bucket", Key: "posted.txt",
	}); err == nil || err.Kind != KindSignatureMismatch {
		t.Fatalf("wrong secret POST error = %+v", err)
	}

	// Expired policy.
	expiredFields, _ := makePresignedPostValues(t, now, "posted.txt", "test", "test", "", nil, now.Add(-time.Minute))
	if _, err := v.VerifyPresignedPost(context.Background(), nil, S3PostForm{
		Fields: expiredFields, Bucket: "sig-bucket", Key: "posted.txt",
	}); err == nil || err.Kind != KindAccessDenied || !strings.Contains(err.Message, "Policy expired") {
		t.Fatalf("expired policy POST error = %+v", err)
	}

	// Policy condition failure.
	failFields, _ := makePresignedPostValues(t, now, "posted.txt", "test", "test", "", nil, now.Add(time.Hour))
	failFields["key"] = "other.txt"
	if _, err := v.VerifyPresignedPost(context.Background(), nil, S3PostForm{
		Fields: failFields, Bucket: "sig-bucket", Key: "other.txt",
	}); err == nil || err.Kind != KindAccessDenied || !strings.Contains(err.Message, "Policy Condition failed") {
		t.Fatalf("policy condition POST error = %+v", err)
	}

	// content-length-range.
	rangeFields, _ := makePresignedPostValues(t, now, "posted.txt", "test", "test", "", []any{
		[]any{"content-length-range", 1, 4},
	}, now.Add(time.Hour))
	if _, err := v.VerifyPresignedPost(context.Background(), nil, S3PostForm{
		Fields: rangeFields, Bucket: "sig-bucket", Key: "posted.txt", ContentLength: 8,
	}); err == nil || err.Kind != KindEntityTooLarge {
		t.Fatalf("content-length-range POST error = %+v", err)
	}

	// Session token credential.
	sessions := sts.NewMemorySessionStore()
	_ = sessions.StoreSession("ASIAPOSTSESSION00001", sts.SessionConfig{
		Account:         "000000000000",
		SecretAccessKey: "session-secret",
		SessionToken:    "session-token",
		Expiration:      now.Add(time.Hour),
		SessionKind:     "assumed-role",
		RoleName:        "Role",
		RoleSessionName: "post",
	})
	resolver := NewResolver(nil, sessions, "000000000000")
	resolver.Now = func() time.Time { return now }
	vToken := NewVerifier(resolver)
	vToken.Now = func() time.Time { return now }
	tokenFields, _ := makePresignedPostValues(t, now, "posted.txt", "session-secret", "ASIAPOSTSESSION00001", "session-token", nil, now.Add(time.Hour))
	cred, err = vToken.VerifyPresignedPost(context.Background(), nil, S3PostForm{
		Fields: tokenFields, Bucket: "sig-bucket", Key: "posted.txt",
	})
	if err != nil || cred == nil || cred.Kind != PrincipalAssumedRole || cred.AccountID != "000000000000" {
		t.Fatalf("session-token presigned POST = (%+v, %+v)", cred, err)
	}
	tokenFields["x-amz-security-token"] = "wrong-token"
	if _, err := vToken.VerifyPresignedPost(context.Background(), nil, S3PostForm{
		Fields: tokenFields, Bucket: "sig-bucket", Key: "posted.txt",
	}); err == nil || err.Kind != KindInvalidToken {
		t.Fatalf("wrong session token POST error = %+v", err)
	}
}

func signedPostFieldsForPolicy(t *testing.T, now time.Time, credential, amzDate, secret, policy string) map[string]string {
	t.Helper()
	scope, ok := ParseCredentialScope(credential)
	if !ok {
		t.Fatalf("bad credential %q", credential)
	}
	sig := hex.EncodeToString(HMACSHA256(DeriveSigningKey(secret, scope.Date, scope.Region, scope.Service), []byte(policy)))
	return map[string]string{
		"policy":           policy,
		"x-amz-algorithm":  AlgorithmSigV4,
		"x-amz-credential": credential,
		"x-amz-date":       amzDate,
		"x-amz-signature":  sig,
		"key":              "posted.txt",
	}
}

func makeRawPolicyPostFields(t *testing.T, now time.Time, policyJSON string) map[string]string {
	t.Helper()
	amzDate := now.UTC().Format(amzDateLayout)
	credential := "test/20261214/us-east-1/s3/aws4_request"
	policy := base64.StdEncoding.EncodeToString([]byte(policyJSON))
	return signedPostFieldsForPolicy(t, now, credential, amzDate, "test", policy)
}

func TestS3PresignedPostPolicyCoverageAndStrictness(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	v := newTestVerifier(now)

	// Unconstrained form fields must be rejected.
	for _, field := range []string{
		"acl", "x-amz-acl", "x-amz-meta-owner", "tagging", "x-amz-tagging",
		"x-amz-server-side-encryption", "success_action_redirect",
		"success_action_status", "Content-Type", "Cache-Control",
		"Content-Disposition", "x-amz-storage-class",
	} {
		t.Run("extra field "+field, func(t *testing.T) {
			fields, _ := makePresignedPostValues(t, now, "posted.txt", "test", "test", "", nil, now.Add(time.Hour))
			fields[field] = "value"
			if _, err := v.VerifyPresignedPost(context.Background(), nil, S3PostForm{
				Fields: fields, Bucket: "sig-bucket", Key: "posted.txt", ContentLength: 5,
			}); err == nil || err.Kind != KindAccessDenied || !strings.Contains(err.Message, "Extra input fields") {
				t.Fatalf("extra field %q error = %+v", field, err)
			}
		})
	}

	// x-ignore-* fields are excluded from coverage.
	ignoredFields, _ := makePresignedPostValues(t, now, "posted.txt", "test", "test", "", nil, now.Add(time.Hour))
	ignoredFields["x-ignore-foo"] = "anything"
	if _, err := v.VerifyPresignedPost(context.Background(), nil, S3PostForm{
		Fields: ignoredFields, Bucket: "sig-bucket", Key: "posted.txt", ContentLength: 5,
	}); err != nil {
		t.Fatalf("x-ignore field rejected: %v", err)
	}

	// Exact and starts-with conditions cover submitted fields.
	coveredFields, _ := makePresignedPostValues(t, now, "posted.txt", "test", "test", "", []any{
		map[string]string{"acl": "private"},
		[]any{"starts-with", "$Content-Type", "image/"},
	}, now.Add(time.Hour))
	coveredFields["acl"] = "private"
	coveredFields["Content-Type"] = "image/png"
	if _, err := v.VerifyPresignedPost(context.Background(), nil, S3PostForm{
		Fields: coveredFields, Bucket: "sig-bucket", Key: "posted.txt", ContentLength: 5,
	}); err != nil {
		t.Fatalf("covered fields rejected: %v", err)
	}

	// Malformed and incomplete policies fail closed.
	badPolicies := []struct {
		name   string
		policy string
	}{
		{"missing expiration", `{"conditions":[{"bucket":"sig-bucket"}]}`},
		{"empty expiration", `{"expiration":"","conditions":[{"bucket":"sig-bucket"}]}`},
		{"missing conditions", `{"expiration":"2026-12-14T13:00:00Z"}`},
		{"empty conditions", `{"expiration":"2026-12-14T13:00:00Z","conditions":[]}`},
		{"trailing data", `{"expiration":"2026-12-14T13:00:00Z","conditions":[{"key":"posted.txt"}]} garbage`},
		{"second document", `{"expiration":"2026-12-14T13:00:00Z","conditions":[{"key":"posted.txt"}]} {}`},
		{"not object", `[]`},
		{"null", `null`},
		{"short condition array", `{"expiration":"2026-12-14T13:00:00Z","conditions":[["eq","$key"]]}`},
		{"scalar condition", `{"expiration":"2026-12-14T13:00:00Z","conditions":["key"]}`},
		{"non-string map value", `{"expiration":"2026-12-14T13:00:00Z","conditions":[{"key":123}]}`},
		{"unknown operator", `{"expiration":"2026-12-14T13:00:00Z","conditions":[["contains","$key","x"]]}`},
		{"non-string operator", `{"expiration":"2026-12-14T13:00:00Z","conditions":[[123,"$key","x"]]}`},
		{"bad field ref", `{"expiration":"2026-12-14T13:00:00Z","conditions":[["eq","key","posted.txt"]]}`},
		{"non-string value", `{"expiration":"2026-12-14T13:00:00Z","conditions":[["eq","$key",123]]}`},
		{"malformed length range", `{"expiration":"2026-12-14T13:00:00Z","conditions":[["content-length-range","x",10]]}`},
		{"negative length range", `{"expiration":"2026-12-14T13:00:00Z","conditions":[["content-length-range",-1,10]]}`},
		{"fractional length range", `{"expiration":"2026-12-14T13:00:00Z","conditions":[["content-length-range",1.5,10]]}`},
		{"reversed length range", `{"expiration":"2026-12-14T13:00:00Z","conditions":[["content-length-range",10,1]]}`},
		{"too long length range", `{"expiration":"2026-12-14T13:00:00Z","conditions":[["content-length-range",1,10,20]]}`},
	}
	for _, tc := range badPolicies {
		t.Run("malformed policy "+tc.name, func(t *testing.T) {
			fields := makeRawPolicyPostFields(t, now, tc.policy)
			if _, err := v.VerifyPresignedPost(context.Background(), nil, S3PostForm{
				Fields: fields, Bucket: "sig-bucket", Key: "posted.txt", ContentLength: 5,
			}); err == nil || err.Kind != KindAccessDenied {
				t.Fatalf("policy %q error = %+v", tc.policy, err)
			}
		})
	}

	validPolicy := `{"expiration":"2026-12-14T13:00:00Z","conditions":[{"bucket":"sig-bucket"},{"key":"posted.txt"}]}`
	base := makeRawPolicyPostFields(t, now, validPolicy)
	for _, drop := range []string{"policy", "x-amz-credential", "x-amz-signature", "x-amz-algorithm", "x-amz-date"} {
		fields := cloneStringMap(base)
		delete(fields, drop)
		if _, err := v.VerifyPresignedPost(context.Background(), nil, S3PostForm{
			Fields: fields, Bucket: "sig-bucket", Key: "posted.txt", ContentLength: 5,
		}); err == nil || err.Kind != KindAccessDenied {
			t.Fatalf("missing %s error = %+v", drop, err)
		}
	}

	// Policy/signature or unsupported auth fields without valid verification fail.
	for name, fields := range map[string]map[string]string{
		"policy only":    {"policy": base64.StdEncoding.EncodeToString([]byte(validPolicy)), "key": "posted.txt"},
		"signature only": {"x-amz-signature": "deadbeef", "key": "posted.txt"},
		"date only":      {"x-amz-date": now.Format(amzDateLayout), "key": "posted.txt"},
		"token only":     {"x-amz-security-token": "tok", "key": "posted.txt"},
		"sigv2 fields":   {"AWSAccessKeyId": "test", "Signature": "abc", "key": "posted.txt"},
		"sigv4a":         {"x-amz-algorithm": "AWS4-ECDSA-P256-SHA256", "key": "posted.txt"},
	} {
		t.Run("unverified auth fields "+name, func(t *testing.T) {
			if _, err := v.VerifyPresignedPost(context.Background(), nil, S3PostForm{
				Fields: fields, Bucket: "sig-bucket", Key: "posted.txt", ContentLength: 5,
			}); err == nil || err.Kind != KindAccessDenied {
				t.Fatalf("fields %+v error = %+v", fields, err)
			}
		})
	}

	// Limits are returned and unknown (-1) content length skips the range
	// comparison while still returning the bounds for streaming enforcement.
	rangeFields, _ := makePresignedPostValues(t, now, "posted.txt", "test", "test", "", []any{
		[]any{"content-length-range", 2, 9},
	}, now.Add(time.Hour))
	if _, limits, err := v.VerifyPresignedPostWithLimits(context.Background(), nil, S3PostForm{
		Fields: rangeFields, Bucket: "sig-bucket", Key: "posted.txt", ContentLength: -1,
	}); err != nil || !limits.HasContentLengthRange || limits.MinContentLength != 2 || limits.MaxContentLength != 9 {
		t.Fatalf("unknown content length limits = %+v err=%+v", limits, err)
	}
}

func cloneStringMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func TestS3PresignedURLSessionTokenQuery(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	sessions := sts.NewMemorySessionStore()
	_ = sessions.StoreSession("ASIAURLSESSION00001", sts.SessionConfig{
		Account:         "000000000000",
		SecretAccessKey: "session-secret",
		SessionToken:    "session-token",
		Expiration:      now.Add(time.Hour),
		SessionKind:     "assumed-role",
		RoleName:        "Role",
		RoleSessionName: "url",
	})
	resolver := NewResolver(nil, sessions, "000000000000")
	resolver.Now = func() time.Time { return now }
	v := NewVerifier(resolver)
	v.Now = func() time.Time { return now }

	scope := CredentialScope{AccessKeyID: "ASIAURLSESSION00001", Date: "20261214", Region: "us-east-1", Service: "s3"}
	amzDate := now.Format(amzDateLayout)
	r := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key", nil)
	q := "X-Amz-Algorithm=" + AlgorithmSigV4 +
		"&X-Amz-Credential=" + strings.ReplaceAll(scope.AccessKeyID+"/"+scope.CredentialScopeString(), "/", "%2F") +
		"&X-Amz-Date=" + amzDate + "&X-Amz-Expires=60&X-Amz-Security-Token=session-token&X-Amz-SignedHeaders=host"
	r.URL.RawQuery = q
	canonicalQuery := CanonicalQueryString(q, true)
	canonicalHeaders := CanonicalHeaders("host", func(string) string { return r.Host })
	canonical := "GET\n/bucket/key\n" + canonicalQuery + "\n" + canonicalHeaders + "\nhost\nUNSIGNED-PAYLOAD"
	toSign := AlgorithmSigV4 + "\n" + amzDate + "\n" + scope.CredentialScopeString() + "\n" + SHA256Hex([]byte(canonical))
	sig := hex.EncodeToString(HMACSHA256(DeriveSigningKey("session-secret", scope.Date, scope.Region, scope.Service), []byte(toSign)))
	r.URL.RawQuery = q + "&X-Amz-Signature=" + sig

	cred, err := v.VerifyRequest(context.Background(), r, VerifyOptions{ExpectedService: "s3"})
	if err != nil || cred == nil || cred.Kind != PrincipalAssumedRole {
		t.Fatalf("presigned URL session token = (%+v, %+v)", cred, err)
	}
	bad := httptest.NewRequest(http.MethodGet, r.URL.String(), nil)
	bad.URL = r.URL
	bad.URL.RawQuery = strings.Replace(r.URL.RawQuery, "session-token", "other-token", 1)
	if _, err := v.VerifyRequest(context.Background(), bad, VerifyOptions{ExpectedService: "s3"}); err == nil || err.Kind != KindInvalidToken {
		t.Fatalf("wrong presigned session token error = %+v", err)
	}
}

type unexpectedEOFBody struct {
	data []byte
}

func (u *unexpectedEOFBody) Read(p []byte) (int, error) {
	if len(u.data) > 0 {
		n := copy(p, u.data)
		u.data = u.data[n:]
		return n, nil
	}
	return 0, io.ErrUnexpectedEOF
}

func TestS3ChunkedReaderTransportErrorsAreIncompleteBody(t *testing.T) {
	sess := &S3StreamingSession{
		Scope:                 CredentialScope{AccessKeyID: "test", Date: "20261214", Region: "us-east-1", Service: "s3"},
		AmzDate:               "20261214T120000Z",
		Kind:                  s3StreamingUnsignedTrailer,
		ExpectedDecodedLength: -1,
	}
	for name, body := range map[string]string{
		"truncated chunk data": "5\r\nhel",
		"truncated header":     "5;chunk-signature=abc",
		"missing zero chunk":   "5\r\nhello\r\n",
	} {
		t.Run(name, func(t *testing.T) {
			r := NewS3ChunkedReader(io.NopCloser(&unexpectedEOFBody{data: []byte(body)}), sess)
			_, err := io.ReadAll(r)
			aerr, ok := err.(*Error)
			if !ok || aerr.Kind != KindIncompleteBody {
				t.Fatalf("read error = %#v, want KindIncompleteBody", err)
			}
		})
	}
}

func TestVerifyS3StreamingSeedSignature(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	v := newTestVerifier(now)
	req := httptest.NewRequest(http.MethodPut, "http://localhost:4566/bucket/key", nil)
	req.Header.Set("X-Amz-Content-Sha256", StreamingPayloadSigned)
	req.Header.Set("Content-Encoding", "aws-chunked")
	req.Header.Set("X-Amz-Decoded-Content-Length", "5")
	signRequestWithPayloadHash(t, req, StreamingPayloadSigned, "test", "test", "us-east-1", "s3", now, map[string]string{
		"x-amz-content-sha256":         StreamingPayloadSigned,
		"content-encoding":             "aws-chunked",
		"x-amz-decoded-content-length": "5",
	})
	sess, err := v.VerifyS3Streaming(context.Background(), req)
	if err != nil {
		t.Fatalf("VerifyS3Streaming: %v", err)
	}
	if sess == nil || sess.SeedSignature == "" || sess.ExpectedDecodedLength != 5 || sess.Kind != s3StreamingSigned {
		t.Fatalf("session = %+v", sess)
	}
}
