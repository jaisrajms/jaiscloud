package aws

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/adapter"
	"jaiscloud/internal/aws/adapter/services"
	"jaiscloud/internal/aws/auth"
	"jaiscloud/internal/aws/sts"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func adapterTestCodecs() map[string]adapter.Codec {
	iam := &services.IAMCodec{}
	return map[string]adapter.Codec{
		"sqs":            &services.SQSCodec{},
		"iam":            iam,
		"sts":            iam,
		"ec2":            services.NewEC2Codec("ec2"),
		"route53":        &services.Route53Codec{},
		"s3":             &services.S3Codec{},
		"sns":            &services.SNSCodec{},
		"lambda":         &services.LambdaCodec{},
		"kms":            &services.KMSCodec{},
		"secretsmanager": &services.SecretsManagerCodec{},
		"ssm":            &services.SSMCodec{},
		"account":        &services.AccountCodec{},
		"dynamodb":       &services.DynamoDBCodec{},
		"cloudformation": &services.CloudFormationCodec{},
		"redshift":       &services.GenericJSONTargetCodec{Service: "redshift", TargetPrefix: "RedshiftServiceVersion20121201."},
		"logs":           &services.LogsCodec{},
		"events":         &services.EventBridgeCodec{},
		"states":         &services.StepFunctionsCodec{},
		"monitoring":     &services.CloudWatchCodec{},
		"kinesis":        &services.KinesisCodec{},
	}
}

func signAdapterRequest(t *testing.T, req *http.Request, payloadHash, accessKey, secretKey, service string, signedAt time.Time, extraSigned []string) {
	t.Helper()
	amzDate := signedAt.UTC().Format("20060102T150405Z")
	req.Header.Set("X-Amz-Date", amzDate)

	values := map[string]string{
		"host":       req.Host,
		"x-amz-date": amzDate,
	}
	for _, name := range extraSigned {
		name = strings.ToLower(name)
		switch name {
		case "host", "x-amz-date":
		case "content-length":
			if v := req.Header.Get("Content-Length"); v != "" {
				values[name] = v
			} else if req.ContentLength >= 0 {
				values[name] = strconv.FormatInt(req.ContentLength, 10)
			} else {
				continue
			}
		default:
			values[name] = req.Header.Get(name)
		}
	}
	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	sort.Strings(names)
	signedHeaders := strings.Join(names, ";")
	canonicalHeaders := auth.CanonicalHeaders(signedHeaders, func(name string) string { return values[name] })
	canonicalQuery := auth.CanonicalQueryString(req.URL.RawQuery, false)
	scope := auth.CredentialScope{
		AccessKeyID: accessKey,
		Date:        amzDate[:8],
		Region:      "us-east-1",
		Service:     service,
	}
	rawPath := req.URL.EscapedPath()
	if rawPath == "" {
		rawPath = "/"
	}
	canonicalURI := auth.CanonicalURI(service, rawPath)
	canonical := req.Method + "\n" + canonicalURI + "\n" + canonicalQuery + "\n" +
		canonicalHeaders + "\n" + signedHeaders + "\n" + payloadHash
	toSign := auth.AlgorithmSigV4 + "\n" + amzDate + "\n" + scope.CredentialScopeString() + "\n" +
		auth.SHA256Hex([]byte(canonical))
	signature := hex.EncodeToString(auth.HMACSHA256(
		auth.DeriveSigningKey(secretKey, scope.Date, scope.Region, scope.Service), []byte(toSign)))
	req.Header.Set("Authorization", auth.AlgorithmSigV4+" Credential="+accessKey+"/"+
		scope.CredentialScopeString()+", SignedHeaders="+signedHeaders+", Signature="+signature)
}

func signedAdapterRequest(t *testing.T, method, target string, body []byte, accessKey, secretKey, service string,
	signedAt time.Time, extraHeaders map[string]string, extraSigned []string) *http.Request {
	t.Helper()
	var reader io.Reader
	if body != nil {
		reader = strings.NewReader(string(body))
	}
	req := httptest.NewRequest(method, target, reader)
	if body != nil {
		req.ContentLength = int64(len(body))
	}
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
	}
	signAdapterRequest(t, req, auth.SHA256Hex(body), accessKey, secretKey, service, signedAt, extraSigned)
	return req
}

func newAuthAdapter(t *testing.T, now time.Time, sessions sts.SessionStore, rs store.ResourceStore) *AWSAdapter {
	t.Helper()
	a := NewAdapter(adapterTestCodecs())
	resolver := auth.NewResolver(rs, sessions, "000000000000")
	resolver.Now = func() time.Time { return now }
	v := auth.NewVerifier(resolver)
	v.Now = func() time.Time { return now }
	v.ExpectedRegion = "us-east-1"
	a.SetSignatureValidator(v)
	return a
}

func TestAdapterDetectAndDecodeAuthenticatesBeforeDecode(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	a := newAuthAdapter(t, now, sts.NewMemorySessionStore(), store.NewMemoryResourceStore())
	body := []byte(`{"QueueName":"q"}`)
	req := signedAdapterRequest(t, http.MethodPost, "http://localhost:4566/", body,
		"test", "test", "sqs", now,
		map[string]string{
			"Content-Type":         "application/x-amz-json-1.0",
			"X-Amz-Target":         "AmazonSQS.CreateQueue",
			"X-Amz-Content-Sha256": auth.SHA256Hex(body),
		},
		[]string{"content-length", "content-type", "x-amz-content-sha256", "x-amz-target"})
	nr, codec, err := a.DetectAndDecode(req, body)
	if err != nil {
		t.Fatalf("signed request decode error: %v", err)
	}
	if nr.Service != "sqs" || nr.Action != "CreateQueue" || codec == nil {
		t.Fatalf("nr = %+v", nr)
	}

	badBody := []byte("{not-json")
	badReq := signedAdapterRequest(t, http.MethodPost, "http://localhost:4566/", badBody,
		"test", "not-the-secret", "sqs", now,
		map[string]string{
			"Content-Type": "application/x-amz-json-1.0",
			"X-Amz-Target": "AmazonSQS.CreateQueue",
		},
		[]string{"content-length", "content-type", "x-amz-target"})
	nr, codec, err = a.DetectAndDecode(badReq, badBody)
	if err == nil {
		t.Fatal("expected authentication error")
	}
	if nr != nil {
		t.Fatalf("nr = %+v, want nil on error", nr)
	}
	pe, ok := err.(*model.ProviderError)
	if !ok || pe.Code != "InvalidSignatureException" || pe.HTTPStatus != http.StatusForbidden {
		t.Fatalf("error = %#v, want InvalidSignatureException 403", err)
	}
	status, headers, respBody := codec.EncodeError(nil, pe)
	if status != http.StatusForbidden || !strings.Contains(headers.Get("Content-Type"), "json") {
		t.Fatalf("encoded status=%d headers=%v", status, headers)
	}
	var parsed map[string]any
	if err := json.Unmarshal(respBody, &parsed); err != nil {
		t.Fatalf("error body is not JSON: %q", respBody)
	}
	if parsed["__type"] != "InvalidSignatureException" {
		t.Fatalf("error body = %s", respBody)
	}
}

func TestAdapterAuthErrorShapesPerProtocol(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	sessions := sts.NewMemorySessionStore()
	_ = sessions.StoreSession("ASIAEXPIRED00000001", sts.SessionConfig{
		Account:         "000000000000",
		SecretAccessKey: "secret",
		SessionToken:    "token",
		Expiration:      now.Add(-time.Hour),
		SessionKind:     "assumed-role",
		RoleName:        "Role",
		RoleSessionName: "sess",
	})
	_ = sessions.StoreSession("ASIAVALIDSESSION0001", sts.SessionConfig{
		Account:         "000000000000",
		SecretAccessKey: "secret",
		SessionToken:    "correct-token",
		Expiration:      now.Add(time.Hour),
		SessionKind:     "assumed-role",
		RoleName:        "Role",
		RoleSessionName: "sess",
	})
	a := newAuthAdapter(t, now, sessions, store.NewMemoryResourceStore())

	tests := []struct {
		name       string
		req        func() (*http.Request, []byte)
		wantStatus int
		wantCode   string
		contains   string
		content    string
	}{
		{
			name: "query iam wrong secret",
			req: func() (*http.Request, []byte) {
				body := []byte("Action=ListUsers&Version=2010-05-08")
				return signedAdapterRequest(t, http.MethodPost, "http://localhost:4566/", body,
					"test", "wrong", "iam", now,
					map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
					[]string{"content-length", "content-type"}), body
			},
			wantStatus: http.StatusForbidden,
			wantCode:   "SignatureDoesNotMatch",
			contains:   "<Code>SignatureDoesNotMatch</Code>",
			content:    "xml",
		},
		{
			name: "query iam unknown key",
			req: func() (*http.Request, []byte) {
				body := []byte("Action=ListUsers&Version=2010-05-08")
				return signedAdapterRequest(t, http.MethodPost, "http://localhost:4566/", body,
					"AKIAUNKNOWNACCESSKEY", "wrong", "iam", now,
					map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
					[]string{"content-length", "content-type"}), body
			},
			wantStatus: http.StatusForbidden,
			wantCode:   "InvalidClientTokenId",
			contains:   "<Code>InvalidClientTokenId</Code>",
			content:    "xml",
		},
		{
			name: "ec2 unknown key",
			req: func() (*http.Request, []byte) {
				body := []byte("Action=DescribeVpcs&Version=2016-11-15")
				return signedAdapterRequest(t, http.MethodPost, "http://localhost:4566/", body,
					"AKIAUNKNOWNACCESSKEY", "wrong", "ec2", now,
					map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
					[]string{"content-length", "content-type"}), body
			},
			wantStatus: http.StatusUnauthorized,
			wantCode:   "AuthFailure",
			contains:   "<Code>AuthFailure</Code>",
			content:    "xml",
		},
		{
			name: "ec2 expired session",
			req: func() (*http.Request, []byte) {
				body := []byte("Action=DescribeVpcs&Version=2016-11-15")
				return signedAdapterRequest(t, http.MethodPost, "http://localhost:4566/", body,
					"ASIAEXPIRED00000001", "secret", "ec2", now,
					map[string]string{
						"Content-Type":         "application/x-www-form-urlencoded",
						"X-Amz-Security-Token": "token",
					},
					[]string{"content-length", "content-type", "x-amz-security-token"}), body
			},
			wantStatus: http.StatusBadRequest,
			wantCode:   "RequestExpired",
			contains:   "<Code>RequestExpired</Code>",
			content:    "xml",
		},
		{
			name: "rest xml route53 unknown key",
			req: func() (*http.Request, []byte) {
				return signedAdapterRequest(t, http.MethodGet, "http://localhost:4566/2013-04-01/hostedzone", nil,
					"AKIAUNKNOWNACCESSKEY", "wrong", "route53", now, nil,
					[]string{"host"}), nil
			},
			wantStatus: http.StatusForbidden,
			wantCode:   "InvalidClientTokenId",
			contains:   "<Code>InvalidClientTokenId</Code>",
			content:    "xml",
		},
		{
			name: "s3 unknown key",
			req: func() (*http.Request, []byte) {
				return signedAdapterRequest(t, http.MethodGet, "http://localhost:4566/bucket", nil,
					"AKIAUNKNOWNACCESSKEY", "wrong", "s3", now, nil,
					[]string{"host"}), nil
			},
			wantStatus: http.StatusForbidden,
			wantCode:   "InvalidAccessKeyId",
			contains:   "<Code>InvalidAccessKeyId</Code>",
			content:    "xml",
		},
		{
			name: "s3 bad session token",
			req: func() (*http.Request, []byte) {
				return signedAdapterRequest(t, http.MethodGet, "http://localhost:4566/bucket", nil,
					"ASIAVALIDSESSION0001", "secret", "s3", now,
					map[string]string{"X-Amz-Security-Token": "wrong-token"},
					[]string{"host", "x-amz-security-token"}), nil
			},
			wantStatus: http.StatusBadRequest,
			wantCode:   "InvalidToken",
			contains:   "<Code>InvalidToken</Code>",
			content:    "xml",
		},
		{
			name: "s3 expired presign",
			req: func() (*http.Request, []byte) {
				return httptest.NewRequest(http.MethodGet,
					"http://localhost:4566/bucket?X-Amz-Algorithm=AWS4-HMAC-SHA256"+
						"&X-Amz-Credential=test%2F20261214%2Fus-east-1%2Fs3%2Faws4_request"+
						"&X-Amz-Date=20261214T100000Z&X-Amz-Expires=60&X-Amz-SignedHeaders=host"+
						"&X-Amz-Signature=deadbeef", nil), nil
			},
			wantStatus: http.StatusForbidden,
			wantCode:   "AccessDenied",
			contains:   "<Code>AccessDenied</Code>",
			content:    "xml",
		},
		{
			name: "s3 header clock skew",
			req: func() (*http.Request, []byte) {
				return signedAdapterRequest(t, http.MethodGet, "http://localhost:4566/bucket", nil,
					"test", "test", "s3", now.Add(-16*time.Minute), nil,
					[]string{"host"}), nil
			},
			wantStatus: http.StatusForbidden,
			wantCode:   "RequestTimeTooSkewed",
			contains:   "<Code>RequestTimeTooSkewed</Code>",
			content:    "xml",
		},
		{
			name: "lambda rest json wrong secret",
			req: func() (*http.Request, []byte) {
				return signedAdapterRequest(t, http.MethodGet, "http://localhost:4566/2015-03-31/functions", nil,
					"test", "wrong", "lambda", now, nil,
					[]string{"host"}), nil
			},
			wantStatus: http.StatusForbidden,
			wantCode:   "InvalidSignatureException",
			contains:   `"__type":"InvalidSignatureException"`,
			content:    "json",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req, body := tc.req()
			_, codec, err := a.DetectAndDecode(req, body)
			if err == nil {
				t.Fatal("expected authentication error")
			}
			pe, ok := err.(*model.ProviderError)
			if !ok || pe.Code != tc.wantCode || pe.HTTPStatus != tc.wantStatus {
				t.Fatalf("error = %#v, want %s %d", err, tc.wantCode, tc.wantStatus)
			}
			status, headers, respBody := codec.EncodeError(nil, pe)
			if status != tc.wantStatus || !strings.Contains(headers.Get("Content-Type"), tc.content) {
				t.Fatalf("status=%d headers=%v", status, headers)
			}
			if !strings.Contains(string(respBody), tc.contains) {
				t.Fatalf("body = %s, want contains %q", respBody, tc.contains)
			}
		})
	}
}

func TestAdapterUnsignedPassesAndFlagOffIsParity(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	unsignedBody := []byte(`{"QueueName":"q"}`)
	req := httptest.NewRequest(http.MethodPost, "http://localhost:4566/", strings.NewReader(string(unsignedBody)))
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "AmazonSQS.CreateQueue")
	a := newAuthAdapter(t, now, sts.NewMemorySessionStore(), store.NewMemoryResourceStore())
	nr, _, err := a.DetectAndDecode(req, unsignedBody)
	if err != nil || nr.Action != "CreateQueue" {
		t.Fatalf("unsigned request failed: nr=%+v err=%v", nr, err)
	}

	badBody := []byte("{}")
	bad := signedAdapterRequest(t, http.MethodPost, "http://localhost:4566/", badBody,
		"AKIAUNKNOWNACCESSKEY", "wrong", "sqs", now,
		map[string]string{
			"Content-Type": "application/x-amz-json-1.0",
			"X-Amz-Target": "AmazonSQS.ListQueues",
		},
		[]string{"content-length", "content-type", "x-amz-target"})
	defaultAdapter := NewAdapter(adapterTestCodecs())
	nr, _, err = defaultAdapter.DetectAndDecode(bad, badBody)
	if err != nil || nr.Action != "ListQueues" {
		t.Fatalf("flag-off adapter rejected request: nr=%+v err=%v", nr, err)
	}
	if _, _, err := a.DetectAndDecode(bad, badBody); err == nil {
		t.Fatal("flag-on adapter accepted unknown key")
	}
}

func TestAdapterRegionMismatch(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	a := newAuthAdapter(t, now, sts.NewMemorySessionStore(), store.NewMemoryResourceStore())
	// Sign a us-east-1 request, then verify it with a verifier configured for
	// eu-west-1: the credential scope region must match the configured region.
	req := httptest.NewRequest(http.MethodGet, "http://localhost:4566/2015-03-31/functions", nil)
	signAdapterRequest(t, req, auth.SHA256Hex(nil), "test", "test", "lambda", now,
		[]string{"host"})
	resolver := auth.NewResolver(nil, nil, "000000000000")
	resolver.Now = func() time.Time { return now }
	v := auth.NewVerifier(resolver)
	v.Now = func() time.Time { return now }
	v.ExpectedRegion = "eu-west-1"
	a.SetSignatureValidator(v)
	_, codec, err := a.DetectAndDecode(req, nil)
	if err == nil {
		t.Fatal("expected region mismatch error")
	}
	pe, ok := err.(*model.ProviderError)
	if !ok || pe.Code != "InvalidSignatureException" || pe.HTTPStatus != http.StatusForbidden {
		t.Fatalf("error = %#v, want InvalidSignatureException 403", err)
	}
	if _, _, body := codec.EncodeError(nil, pe); !strings.Contains(string(body), "region") {
		t.Fatalf("region mismatch body = %s", body)
	}
}

func TestAdapterS3OrdinaryStreamingPutVerification(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	a := newAuthAdapter(t, now, sts.NewMemorySessionStore(), store.NewMemoryResourceStore())
	const payload = "streamed object body"
	payloadHash := auth.SHA256Hex([]byte(payload))

	newPut := func(secret string, withDeclared bool, contentLength int64) *http.Request {
		r := httptest.NewRequest(http.MethodPut, "http://localhost:4566/bucket/key", strings.NewReader(payload))
		r.ContentLength = contentLength
		signed := []string{"host", "content-length"}
		if contentLength < 0 {
			signed = []string{"host"}
		}
		if withDeclared {
			r.Header.Set("X-Amz-Content-Sha256", payloadHash)
			signed = append(signed, "x-amz-content-sha256")
		}
		signAdapterRequest(t, r, payloadHash, "test", secret, "s3", now, signed)
		return r
	}

	t.Run("valid declared hash accepted without consuming body", func(t *testing.T) {
		req := newPut("test", true, int64(len(payload)))
		if _, _, err := a.DetectAndDecode(req, nil); err != nil {
			t.Fatalf("valid streaming PUT rejected: %v", err)
		}
		data, _ := io.ReadAll(req.Body)
		if string(data) != payload {
			t.Fatalf("streaming body consumed: %q", data)
		}
	})

	t.Run("wrong secret rejected", func(t *testing.T) {
		req := newPut("wrong", true, int64(len(payload)))
		_, codec, err := a.DetectAndDecode(req, nil)
		if err == nil {
			t.Fatal("expected wrong-secret streaming PUT rejection")
		}
		pe, ok := err.(*model.ProviderError)
		if !ok || pe.Code != "SignatureDoesNotMatch" || pe.HTTPStatus != http.StatusForbidden {
			t.Fatalf("error = %#v, want SignatureDoesNotMatch 403", err)
		}
		if _, _, body := codec.EncodeError(nil, pe); !strings.Contains(string(body), "<Code>SignatureDoesNotMatch</Code>") {
			t.Fatalf("body = %s", body)
		}
		if data, _ := io.ReadAll(req.Body); string(data) != payload {
			t.Fatalf("streaming body consumed on rejection: %q", data)
		}
	})

	t.Run("missing declared payload hash fails closed", func(t *testing.T) {
		req := newPut("test", false, int64(len(payload)))
		_, _, err := a.DetectAndDecode(req, nil)
		if err == nil {
			t.Fatal("expected missing declared hash rejection")
		}
		pe, ok := err.(*model.ProviderError)
		if !ok || pe.Code != "IncompleteSignature" || pe.HTTPStatus != http.StatusBadRequest {
			t.Fatalf("error = %#v, want IncompleteSignature 400", err)
		}
		if data, _ := io.ReadAll(req.Body); string(data) != payload {
			t.Fatalf("streaming body consumed: %q", data)
		}
	})

	t.Run("chunked transfer with unknown content length uses declared hash", func(t *testing.T) {
		req := newPut("test", true, -1)
		req.TransferEncoding = []string{"chunked"}
		if _, _, err := a.DetectAndDecode(req, nil); err != nil {
			t.Fatalf("chunked-transfer declared-hash PUT rejected: %v", err)
		}
		bad := newPut("wrong", true, -1)
		bad.TransferEncoding = []string{"chunked"}
		if _, _, err := a.DetectAndDecode(bad, nil); err == nil {
			t.Fatal("wrong-secret chunked-transfer PUT accepted")
		}
		missing := newPut("test", false, -1)
		missing.TransferEncoding = []string{"chunked"}
		if _, _, err := a.DetectAndDecode(missing, nil); err == nil {
			t.Fatal("missing declared hash chunked-transfer PUT accepted")
		}
	})

	t.Run("invalid sentinel rejected", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodPut, "http://localhost:4566/bucket/key", strings.NewReader(payload))
		r.ContentLength = int64(len(payload))
		r.Header.Set("X-Amz-Content-Sha256", "foo")
		signAdapterRequest(t, r, "foo", "test", "test", "s3", now,
			[]string{"host", "content-length", "x-amz-content-sha256"})
		_, _, err := a.DetectAndDecode(r, nil)
		if err == nil {
			t.Fatal("invalid sentinel accepted")
		}
		pe, ok := err.(*model.ProviderError)
		if !ok || pe.Code != "IncompleteSignature" {
			t.Fatalf("error = %#v, want IncompleteSignature", err)
		}
	})
}

func TestAdapterS3ChunkedUploadDeferred(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	a := newAuthAdapter(t, now, sts.NewMemorySessionStore(), store.NewMemoryResourceStore())
	const payload = "streamed object body"
	req := httptest.NewRequest(http.MethodPut, "http://localhost:4566/bucket/key", strings.NewReader(payload))
	req.ContentLength = -1
	req.Header.Set("Content-Encoding", "aws-chunked")
	req.Header.Set("X-Amz-Content-Sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD")
	req.Header.Set("X-Amz-Date", now.Format("20060102T150405Z"))
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=test/20261214/us-east-1/s3/aws4_request, "+
		"SignedHeaders=host;x-amz-date, Signature=deadbeef")

	if _, _, err := a.DetectAndDecode(req, nil); err != nil {
		t.Fatalf("chunked S3 upload rejected by W1.3 verifier: %v", err)
	}
	data, _ := io.ReadAll(req.Body)
	if string(data) != payload {
		t.Fatalf("chunked streaming body was consumed: %q", data)
	}
}

type countingResourceStore struct {
	store.ResourceStore
	keyListCalls int
}

func (c *countingResourceStore) List(ctx context.Context, account, region, resourceType, prefix string) ([]store.ResourceEntry, error) {
	if resourceType == "iam_access_keys" {
		c.keyListCalls++
	}
	return c.ResourceStore.List(ctx, account, region, resourceType, prefix)
}

func TestAdapterEnrichRoutesAuthenticatedIAMKeyAccountSingleLookup(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	base := store.NewMemoryResourceStore()
	keyData, _ := json.Marshal(map[string]any{
		"AccessKeyId":     "AKIAENRICH0000000001",
		"SecretAccessKey": "enrich-secret",
		"UserName":        "alice",
		"Status":          "Active",
	})
	if err := base.Upsert(context.Background(), "111111111111", store.GlobalRegion, store.ResourceEntry{
		Type: "iam_access_keys", ID: "AKIAENRICH0000000001", Data: keyData,
	}); err != nil {
		t.Fatalf("seed key: %v", err)
	}
	rs := &countingResourceStore{ResourceStore: base}
	a := newAuthAdapter(t, now, sts.NewMemorySessionStore(), rs)
	body := []byte("{}")
	req := signedAdapterRequest(t, http.MethodPost, "http://localhost:4566/", body,
		"AKIAENRICH0000000001", "enrich-secret", "sqs", now,
		map[string]string{
			"Content-Type": "application/x-amz-json-1.0",
			"X-Amz-Target": "AmazonSQS.ListQueues",
		},
		[]string{"content-length", "content-type", "x-amz-target"})
	if _, _, err := a.DetectAndDecode(req, body); err != nil {
		t.Fatalf("signed request failed: %v", err)
	}
	if rs.keyListCalls != 1 {
		t.Fatalf("access key lookups after DetectAndDecode = %d, want 1", rs.keyListCalls)
	}
	if _, account, accessKey := a.EnrichRequest(req, "us-east-1", "000000000000"); account != "111111111111" || accessKey != "AKIAENRICH0000000001" {
		t.Fatalf("enriched account=%q accessKey=%q", account, accessKey)
	}
	if rs.keyListCalls != 1 {
		t.Fatalf("access key lookups after EnrichRequest = %d, want cached single lookup", rs.keyListCalls)
	}
	if _, account, _ := NewAdapter(adapterTestCodecs()).EnrichRequest(req, "us-east-1", "000000000000"); account != "000000000000" {
		t.Fatalf("flag-off account = %q, want default account", account)
	}
}

func TestAuthErrorCodecEncodesRESTJSONHeader(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "http://localhost:4566/2015-03-31/functions", nil)
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=test/20261214/us-east-1/lambda/aws4_request, SignedHeaders=host, Signature=deadbeef")
	req.Header.Set("X-Amz-Date", "20261214T120000Z")
	codecs := adapterTestCodecs()
	wrapped := wrapAuthErrorCodec(codecs["lambda"], req, nil, "lambda")
	pe := model.NewProviderError("InvalidSignatureException", "bad signature", http.StatusForbidden)
	status, headers, body := wrapped.EncodeError(nil, pe)
	if status != http.StatusForbidden || headers.Get("X-Amzn-Errortype") != "InvalidSignatureException" {
		t.Fatalf("status=%d headers=%v body=%s", status, headers, body)
	}
}

func TestLogAuthFailureNilGuardAndUTF8Truncation(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "http://localhost:4566/"+strings.Repeat("é", 200), nil)
	pe := model.NewProviderError("InvalidSignatureException", "bad", http.StatusForbidden)
	logAuthFailure(req, "sqs", nil, pe)
	pe2 := &model.ProviderError{Code: "Bad", HTTPStatus: 400}
	logAuthFailure(req, "sqs", &auth.Error{Reason: strings.Repeat("é", 200), AccessKeyID: "test"}, pe2)
	got := sanitizeLogValue(strings.Repeat("é", 200))
	if len(got) > 128 || !strings.Contains(got, "é") {
		t.Fatalf("sanitizeLogValue length=%d value=%q", len(got), got)
	}
}
