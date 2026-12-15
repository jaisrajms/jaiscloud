package aws

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/aws/sts"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
)

func (h *enforcementHarness) s3CreateBucket(t *testing.T, account, bucket string) {
	t.Helper()
	ctx := context.Background()
	_, err := h.objectP.CreateBucket(ctx, &model.NormalizedRequest{
		Service: "s3", Action: "CreateBucket", AccountID: account, Region: "us-east-1",
		Params: map[string]any{"_bucket": bucket},
	})
	if err != nil {
		t.Fatalf("CreateBucket %s: %v", bucket, err)
	}
}

func (h *enforcementHarness) s3PutBucketPolicy(t *testing.T, account, bucket, doc string) {
	t.Helper()
	_, err := h.objectP.PutBucketPolicy(context.Background(), &model.NormalizedRequest{
		Service: "s3", Action: "PutBucketPolicy", AccountID: account, Region: "us-east-1",
		Params: map[string]any{"_bucket": bucket, "_body": []byte(doc)},
	})
	if err != nil {
		t.Fatalf("PutBucketPolicy %s: %v", bucket, err)
	}
}

func (h *enforcementHarness) s3PutBucketACL(t *testing.T, account, bucket, canned string) {
	t.Helper()
	_, err := h.objectP.PutBucketAcl(context.Background(), &model.NormalizedRequest{
		Service: "s3", Action: "PutBucketAcl", AccountID: account, Region: "us-east-1",
		Params: map[string]any{"_bucket": bucket, "_acl": canned},
	})
	if err != nil {
		t.Fatalf("PutBucketAcl %s: %v", bucket, err)
	}
}

func (h *enforcementHarness) s3PutPublicAccessBlock(t *testing.T, account, bucket, xmlBody string) {
	t.Helper()
	_, err := h.objectP.PutPublicAccessBlock(context.Background(), &model.NormalizedRequest{
		Service: "s3", Action: "PutPublicAccessBlock", AccountID: account, Region: "us-east-1",
		Params: map[string]any{"_bucket": bucket, "_body": []byte(xmlBody)},
	})
	if err != nil {
		t.Fatalf("PutPublicAccessBlock %s: %v", bucket, err)
	}
}

func (h *enforcementHarness) s3PutBucketEncryption(t *testing.T, account, bucket, kmsKey string) {
	t.Helper()
	xmlBody := `<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault>` +
		`<SSEAlgorithm>aws:kms</SSEAlgorithm><KMSMasterKeyID>` + kmsKey + `</KMSMasterKeyID>` +
		`</ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>`
	_, err := h.objectP.PutBucketEncryption(context.Background(), &model.NormalizedRequest{
		Service: "s3", Action: "PutBucketEncryption", AccountID: account, Region: "us-east-1",
		Params: map[string]any{"_bucket": bucket, "_body": []byte(xmlBody)},
	})
	if err != nil {
		t.Fatalf("PutBucketEncryption %s: %v", bucket, err)
	}
}

func (h *enforcementHarness) s3PutObjectDirect(t *testing.T, account, bucket, key string, extra map[string]any) {
	t.Helper()
	params := map[string]any{"_bucket": bucket, "_key": key, "_body": []byte("object-data")}
	for k, v := range extra {
		params[k] = v
	}
	if _, err := h.objectP.PutObject(context.Background(), &model.NormalizedRequest{
		Service: "s3", Action: "PutObject", AccountID: account, Region: "us-east-1", Params: params,
	}); err != nil {
		t.Fatalf("PutObject %s/%s: %v", bucket, key, err)
	}
}

func (h *enforcementHarness) s3PutObjectACLDirect(t *testing.T, account, bucket, key, canned string) {
	t.Helper()
	if _, err := h.objectP.PutObjectAcl(context.Background(), &model.NormalizedRequest{
		Service: "s3", Action: "PutObjectAcl", AccountID: account, Region: "us-east-1",
		Params: map[string]any{"_bucket": bucket, "_key": key, "_acl": canned},
	}); err != nil {
		t.Fatalf("PutObjectAcl %s/%s: %v", bucket, key, err)
	}
}

func (h *enforcementHarness) s3SetKeyPolicy(t *testing.T, keyID, policy string) {
	t.Helper()
	if _, err := h.keyP.PutKeyPolicy(context.Background(), &model.NormalizedRequest{
		Service: "kms", Action: "PutKeyPolicy", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{"KeyId": keyID, "Policy": policy},
	}); err != nil {
		t.Fatalf("PutKeyPolicy %s: %v", keyID, err)
	}
}

func (h *enforcementHarness) newS3User(t *testing.T, name, policyDoc string) (userARN, accessKey, secret string) {
	t.Helper()
	userARN, accessKey, secret = h.createUser(t, name)
	if policyDoc != "" {
		h.putUserPolicy(t, name, "policy", policyDoc)
	}
	return userARN, accessKey, secret
}

func (h *enforcementHarness) setS3UserPolicy(t *testing.T, user, policyDoc string) {
	t.Helper()
	h.putUserPolicy(t, user, "policy", policyDoc)
}

func allowS3Doc(actions ...string) string {
	quoted := make([]string, len(actions))
	for i, a := range actions {
		quoted[i] = `"` + a + `"`
	}
	return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":[` + strings.Join(quoted, ",") + `],"Resource":"*"}]}`
}

func s3DenialBody(t *testing.T, h *enforcementHarness, req *http.Request, body []byte) (int, string, string) {
	t.Helper()
	nr, codec, pe := h.execute(t, req, body)
	if pe == nil {
		t.Fatalf("expected denial, got allow")
	}
	status, headers, respBody := encodeErrorResponse(t, h.adapter, nr, codec, pe, nr == nil)
	return status, headers.Get("Content-Type"), string(respBody)
}

func TestS3EnforcementActionsAllowDenyAndExplicitDeny(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	h.s3CreateBucket(t, "000000000000", "bucket")
	h.s3PutObjectDirect(t, "000000000000", "bucket", "key", nil)

	_, readKey, readSecret := h.newS3User(t, "s3-reader", allowS3Doc("s3:GetObject"))
	_, writeKey, writeSecret := h.newS3User(t, "s3-writer", allowS3Doc("s3:PutObject"))
	_, bucketKey, bucketSecret := h.newS3User(t, "s3-lister", allowS3Doc("s3:ListBucket", "s3:ListAllMyBuckets"))

	cases := []struct {
		name       string
		method     string
		target     string
		body       []byte
		headers    map[string]string
		key        string
		secret     string
		wantAllow  bool
		wantAction string
		wantRes    string
	}{
		{
			name: "get object allowed", method: http.MethodGet, target: "http://localhost:4566/bucket/key",
			key: readKey, secret: readSecret, wantAllow: true,
		},
		{
			name: "get object denied", method: http.MethodGet, target: "http://localhost:4566/bucket/key",
			key: writeKey, secret: writeSecret, wantAction: "s3:GetObject", wantRes: "/bucket/key",
		},
		{
			name: "head object maps to get object", method: http.MethodHead, target: "http://localhost:4566/bucket/key",
			key: readKey, secret: readSecret, wantAllow: true,
		},
		{
			name: "put object denied", method: http.MethodPut, target: "http://localhost:4566/bucket/key",
			body: []byte("x"), key: readKey, secret: readSecret, wantAction: "s3:PutObject", wantRes: "/bucket/key",
		},
		{
			name: "put object allowed", method: http.MethodPut, target: "http://localhost:4566/bucket/key",
			body: []byte("x"), key: writeKey, secret: writeSecret, wantAllow: true,
		},
		{
			name: "list objects maps list bucket", method: http.MethodGet, target: "http://localhost:4566/bucket?list-type=2",
			key: bucketKey, secret: bucketSecret, wantAllow: true,
		},
		{
			name: "list buckets allowed", method: http.MethodGet, target: "http://localhost:4566/",
			key: bucketKey, secret: bucketSecret, wantAllow: true,
		},
		{
			name: "delete object denied", method: http.MethodDelete, target: "http://localhost:4566/bucket/key",
			key: readKey, secret: readSecret, wantAction: "s3:DeleteObject", wantRes: "/bucket/key",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := h.signedRequest(t, tc.method, tc.target, tc.body, tc.key, tc.secret, "s3", tc.headers, nil)
			nr, codec, pe := h.execute(t, req, tc.body)
			if tc.wantAllow {
				if pe != nil {
					t.Fatalf("expected allow, got %+v", pe)
				}
				return
			}
			if pe == nil {
				t.Fatalf("expected deny")
			}
			status, headers, respBody := encodeErrorResponse(t, h.adapter, nr, codec, pe, nr == nil)
			if status != http.StatusForbidden || !strings.Contains(headers.Get("Content-Type"), "xml") {
				t.Fatalf("denial status=%d headers=%v body=%s", status, headers, respBody)
			}
			text := string(respBody)
			if !strings.Contains(text, "<Code>AccessDenied</Code>") || !strings.Contains(text, tc.wantAction) {
				t.Fatalf("denial body = %s", text)
			}
			if tc.wantRes != "" && !strings.Contains(text, "<Resource>"+tc.wantRes+"</Resource>") {
				t.Fatalf("denial body missing resource %s: %s", tc.wantRes, text)
			}
		})
	}

	// Explicit deny in an attached managed policy wins even with s3:* allow.
	_, denyKey, denySecret := h.newS3User(t, "s3-explicit-deny", allowS3Doc("s3:*"))
	created := h.iamCall(t, "CreatePolicy", map[string]any{
		"PolicyName":     "DenyDelete",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::bucket/*"}]}`,
	})
	policyARN := created["Policy"].(map[string]any)["Arn"].(string)
	h.iamCall(t, "AttachUserPolicy", map[string]any{"UserName": "s3-explicit-deny", "PolicyArn": policyARN})
	req := h.signedRequest(t, http.MethodDelete, "http://localhost:4566/bucket/key", nil, denyKey, denySecret, "s3", nil, nil)
	nr, codec, pe := h.execute(t, req, nil)
	if pe == nil {
		t.Fatal("expected explicit deny")
	}
	_, _, respBody := encodeErrorResponse(t, h.adapter, nr, codec, pe, nr == nil)
	text := string(respBody)
	if !strings.Contains(text, "with an explicit deny in an identity-based policy: "+policyARN) ||
		!strings.Contains(text, "s3:DeleteObject") {
		t.Fatalf("explicit deny body = %s", text)
	}
}

func TestS3EnforcementBucketPolicyCrossAccountConditionsAndExplicitDeny(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	const owner = "111111111111"
	h.s3CreateBucket(t, owner, "acme")
	h.s3PutObjectDirect(t, owner, "acme", "doc", nil)
	h.s3PutObjectDirect(t, owner, "acme", "secret/doc", nil)

	userARN, key, secret := h.newS3User(t, "cross-user", allowS3Doc("s3:GetObject"))
	policyGrant := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"000000000000"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::acme/*"}]}`
	h.s3PutBucketPolicy(t, owner, "acme", policyGrant)

	req := h.signedRequest(t, http.MethodGet, "http://localhost:4566/acme/doc", nil, key, secret, "s3", nil, nil)
	if _, _, pe := h.execute(t, req, nil); pe != nil {
		t.Fatalf("cross-account both allows denied: %+v", pe)
	}

	// Cross-account bucket policy alone is not enough without identity allow.
	_, noPolicyKey, noPolicySecret := h.newS3User(t, "cross-no-identity", "")
	req = h.signedRequest(t, http.MethodGet, "http://localhost:4566/acme/doc", nil, noPolicyKey, noPolicySecret, "s3", nil, nil)
	if pe := func() *model.ProviderError {
		_, _, pe := h.execute(t, req, nil)
		return pe
	}(); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("cross-account without identity allow = %+v", pe)
	}

	// Specific principal ARN grant also requires identity allow, and works with it.
	specific := fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":%q},"Action":"s3:GetObject","Resource":"arn:aws:s3:::acme/doc"}]}`, userARN)
	h.s3PutBucketPolicy(t, owner, "acme", specific)
	if _, _, pe := h.execute(t, req, nil); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("specific principal cross-account without identity allow = %+v, want AccessDenied", pe)
	}
	reqAllowed := h.signedRequest(t, http.MethodGet, "http://localhost:4566/acme/doc", nil, key, secret, "s3", nil, nil)
	if _, _, pe := h.execute(t, reqAllowed, nil); pe != nil {
		t.Fatalf("specific principal cross-account allow denied: %+v", pe)
	}

	// Bucket policy conditions see the bucket owner as s3:ResourceAccount even
	// for a cross-account caller.
	resourceAccountPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"000000000000"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::acme/doc","Condition":{"StringEquals":{"s3:ResourceAccount":"111111111111"}}}]}`
	h.s3PutBucketPolicy(t, owner, "acme", resourceAccountPolicy)
	if _, _, pe := h.execute(t, reqAllowed, nil); pe != nil {
		t.Fatalf("s3:ResourceAccount owner condition denied: %+v", pe)
	}
	wrongAccountPolicy := strings.Replace(resourceAccountPolicy, `"111111111111"`, `"000000000000"`, 1)
	h.s3PutBucketPolicy(t, owner, "acme", wrongAccountPolicy)
	if _, _, pe := h.execute(t, reqAllowed, nil); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("s3:ResourceAccount caller-account mismatch = %+v, want AccessDenied", pe)
	}

	// Explicit deny in bucket policy wins and names resource-based policy.
	denyPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::acme/secret/*"}]}`
	h.s3PutBucketPolicy(t, owner, "acme", denyPolicy)
	req = h.signedRequest(t, http.MethodGet, "http://localhost:4566/acme/secret/doc", nil, key, secret, "s3", nil, nil)
	status, ctype, text := s3DenialBody(t, h, req, nil)
	if status != http.StatusForbidden || !strings.Contains(ctype, "xml") ||
		!strings.Contains(text, "explicit deny in a resource-based policy") ||
		!strings.Contains(text, "s3:GetObject") {
		t.Fatalf("bucket policy explicit deny status=%d ctype=%s body=%s", status, ctype, text)
	}

	// Bucket policy condition on s3:prefix gates anonymous listing.
	condPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:ListBucket","Resource":"arn:aws:s3:::acme","Condition":{"StringEquals":{"s3:prefix":"public/"}}},{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::acme/*"}]}`
	h.s3PutBucketPolicy(t, owner, "acme", condPolicy)
	anon := httptest.NewRequest(http.MethodGet, "http://localhost:4566/acme?list-type=2&prefix=public/", nil)
	anonNR := &model.NormalizedRequest{
		Service: "s3", Action: "ListObjectsV2", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{"_bucket": "acme", "prefix": "public/"}, Raw: anon,
	}
	if pe := h.adapter.AuthorizeRequest(anon, nil, anonNR); pe != nil {
		t.Fatalf("matching s3:prefix condition denied: %+v", pe)
	}
	anonMiss := httptest.NewRequest(http.MethodGet, "http://localhost:4566/acme?list-type=2&prefix=private/", nil)
	anonMissNR := &model.NormalizedRequest{
		Service: "s3", Action: "ListObjectsV2", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{"_bucket": "acme", "prefix": "private/"}, Raw: anonMiss,
	}
	if pe := h.adapter.AuthorizeRequest(anonMiss, nil, anonMissNR); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("non-matching s3:prefix condition = %+v, want AccessDenied", pe)
	}
}

func TestS3EnforcementAnonymousPublicACLAndPublicAccessBlock(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	h.s3CreateBucket(t, "000000000000", "public-bucket")
	h.s3PutObjectDirect(t, "000000000000", "public-bucket", "private", nil)
	h.s3PutObjectDirect(t, "000000000000", "public-bucket", "public", nil)
	h.s3PutObjectACLDirect(t, "000000000000", "public-bucket", "public", "public-read")
	h.s3PutObjectDirect(t, "000000000000", "public-bucket", "auth", nil)
	h.s3PutObjectACLDirect(t, "000000000000", "public-bucket", "auth", "authenticated-read")

	anonGet := func(path string) *model.ProviderError {
		req := httptest.NewRequest(http.MethodGet, "http://localhost:4566/"+path, nil)
		bucket, key := "public-bucket", strings.TrimPrefix(path, "public-bucket/")
		nr := &model.NormalizedRequest{
			Service: "s3", Action: "GetObject", AccountID: "000000000000", Region: "us-east-1",
			Params: map[string]any{"_bucket": bucket, "_key": key}, Raw: req,
		}
		return h.adapter.AuthorizeRequest(req, nil, nr)
	}
	if pe := anonGet("public-bucket/private"); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("anonymous private object = %+v, want AccessDenied", pe)
	}
	if pe := anonGet("public-bucket/public"); pe != nil {
		t.Fatalf("anonymous public-read object denied: %+v", pe)
	}
	// authenticated-read ACL allows a signed user and rejects anonymous.
	if pe := anonGet("public-bucket/auth"); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("authenticated-read ACL allowed anonymous: %+v", pe)
	}
	_, authKey, authSecret := h.newS3User(t, "auth-reader", "")
	req := h.signedRequest(t, http.MethodGet, "http://localhost:4566/public-bucket/auth", nil, authKey, authSecret, "s3", nil, nil)
	if _, _, pe := h.execute(t, req, nil); pe != nil {
		t.Fatalf("authenticated-read ACL denied authenticated user: %+v", pe)
	}

	// Bucket ACL public-read allows anonymous bucket listing but not object reads.
	h.s3PutBucketACL(t, "000000000000", "public-bucket", "public-read")
	anonList := httptest.NewRequest(http.MethodGet, "http://localhost:4566/public-bucket?list-type=2", nil)
	anonListNR := &model.NormalizedRequest{
		Service: "s3", Action: "ListObjectsV2", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{"_bucket": "public-bucket"}, Raw: anonList,
	}
	if pe := h.adapter.AuthorizeRequest(anonList, nil, anonListNR); pe != nil {
		t.Fatalf("public-read bucket ACL denied anonymous list: %+v", pe)
	}
	if pe := anonGet("public-bucket/private"); pe == nil {
		t.Fatal("bucket ACL public-read must not grant object read")
	}
	// IgnorePublicAcls suppresses both bucket and object public ACLs.
	h.s3PutPublicAccessBlock(t, "000000000000", "public-bucket",
		`<PublicAccessBlockConfiguration><IgnorePublicAcls>true</IgnorePublicAcls></PublicAccessBlockConfiguration>`)
	if pe := anonGet("public-bucket/public"); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("IgnorePublicAcls public object = %+v, want AccessDenied", pe)
	}
	if pe := h.adapter.AuthorizeRequest(anonList, nil, anonListNR); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("IgnorePublicAcls bucket list = %+v, want AccessDenied", pe)
	}

	// Public bucket policy with RestrictPublicBuckets.
	h.s3CreateBucket(t, "000000000000", "policy-bucket")
	h.s3PutObjectDirect(t, "000000000000", "policy-bucket", "doc", nil)
	h.s3PutBucketPolicy(t, "000000000000", "policy-bucket",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-bucket/*"}]}`)
	anonPolicyGet := func() *model.ProviderError {
		req := httptest.NewRequest(http.MethodGet, "http://localhost:4566/policy-bucket/doc", nil)
		nr := &model.NormalizedRequest{
			Service: "s3", Action: "GetObject", AccountID: "000000000000", Region: "us-east-1",
			Params: map[string]any{"_bucket": "policy-bucket", "_key": "doc"}, Raw: req,
		}
		return h.adapter.AuthorizeRequest(req, nil, nr)
	}
	if pe := anonPolicyGet(); pe != nil {
		t.Fatalf("public bucket policy denied anonymous: %+v", pe)
	}
	h.s3PutPublicAccessBlock(t, "000000000000", "policy-bucket",
		`<PublicAccessBlockConfiguration><RestrictPublicBuckets>true</RestrictPublicBuckets></PublicAccessBlockConfiguration>`)
	if pe := anonPolicyGet(); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("RestrictPublicBuckets anonymous = %+v, want AccessDenied", pe)
	}
	// Owner identity policy still allows.
	_, ownerKey, ownerSecret := h.newS3User(t, "policy-owner", allowS3Doc("s3:GetObject"))
	req = h.signedRequest(t, http.MethodGet, "http://localhost:4566/policy-bucket/doc", nil, ownerKey, ownerSecret, "s3", nil, nil)
	if _, _, pe := h.execute(t, req, nil); pe != nil {
		t.Fatalf("owner identity allow blocked by RestrictPublicBuckets: %+v", pe)
	}
}

func presignedS3Request(t *testing.T, method, target, accessKey, token string, now time.Time) *http.Request {
	t.Helper()
	u, err := url.Parse(target)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	amzDate := now.UTC().Format("20060102T150405Z")
	q.Set("X-Amz-Algorithm", "AWS4-HMAC-SHA256")
	q.Set("X-Amz-Credential", accessKey+"/"+now.UTC().Format("20060102")+"/us-east-1/s3/aws4_request")
	q.Set("X-Amz-Date", amzDate)
	q.Set("X-Amz-Expires", "3600")
	q.Set("X-Amz-SignedHeaders", "host")
	q.Set("X-Amz-Signature", "deadbeef")
	if token != "" {
		q.Set("X-Amz-Security-Token", token)
	}
	u.RawQuery = q.Encode()
	return httptest.NewRequest(method, u.String(), nil)
}

func makeS3PostForm(t *testing.T, fields [][2]string, key string, fileData []byte) ([]byte, string) {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	for _, f := range fields {
		if err := mw.WriteField(f[0], f[1]); err != nil {
			t.Fatal(err)
		}
	}
	fw, err := mw.CreateFormFile("file", key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fw.Write(fileData); err != nil {
		t.Fatal(err)
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes(), mw.FormDataContentType()
}

func TestS3EnforcementPresignedURLsAndPostCredentials(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	h.s3CreateBucket(t, "000000000000", "presign-bucket")
	h.s3PutObjectDirect(t, "000000000000", "presign-bucket", "doc", nil)

	now := time.Now().UTC()
	userARN, userKey, _ := h.newS3User(t, "presign-user", allowS3Doc("s3:GetObject"))
	_, otherKey, _ := h.newS3User(t, "presign-no-policy", "")

	// Presigned GET uses the credential in the query, not the bucket owner.
	req := presignedS3Request(t, http.MethodGet, "http://localhost:4566/presign-bucket/doc", userKey, "", now)
	nr, codec, pe := h.execute(t, req, nil)
	if pe != nil {
		t.Fatalf("presigned GET with allowed user denied: %+v", pe)
	}
	if nr.AccessKey != userKey {
		t.Fatalf("presigned request principal key = %q, want %q", nr.AccessKey, userKey)
	}
	req = presignedS3Request(t, http.MethodGet, "http://localhost:4566/presign-bucket/doc", otherKey, "", now)
	nr, codec, pe = h.execute(t, req, nil)
	if pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("presigned GET without policy = %+v, want AccessDenied", pe)
	}
	status, _, text := encodeErrorResponse(t, h.adapter, nr, codec, pe, nr == nil)
	if status != http.StatusForbidden || !strings.Contains(string(text), "s3:GetObject") {
		t.Fatalf("presigned GET denial status=%d body=%s", status, text)
	}

	// Presigned PUT requires s3:PutObject.
	req = presignedS3Request(t, http.MethodPut, "http://localhost:4566/presign-bucket/new", userKey, "", now)
	if _, _, pe := h.execute(t, req, []byte("data")); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("presigned PUT without s3:PutObject = %+v", pe)
	}
	h.setS3UserPolicy(t, "presign-user", allowS3Doc("s3:GetObject", "s3:PutObject"))
	req = presignedS3Request(t, http.MethodPut, "http://localhost:4566/presign-bucket/new", userKey, "", now)
	if _, _, pe := h.execute(t, req, []byte("data")); pe != nil {
		t.Fatalf("presigned PUT with s3:PutObject denied: %+v", pe)
	}

	// Presigned session token credential.
	const sessKey = "ASIAPRESIGNSESSION1"
	const sessToken = "presign-session-token"
	const sessSecret = "presign-session-secret"
	if err := h.sessions.StoreSession(sessKey, sts.SessionConfig{
		Account: "000000000000", UserName: "presign-user", PrincipalArn: userARN,
		SecretAccessKey: sessSecret, SessionToken: sessToken,
		Expiration: h.now.Add(time.Hour), SessionKind: "session-token",
	}); err != nil {
		t.Fatal(err)
	}
	req = presignedS3Request(t, http.MethodGet, "http://localhost:4566/presign-bucket/doc", sessKey, sessToken, now)
	if _, _, pe := h.execute(t, req, nil); pe != nil {
		t.Fatalf("presigned session GET denied: %+v", pe)
	}
	req = presignedS3Request(t, http.MethodGet, "http://localhost:4566/presign-bucket/doc", sessKey, "wrong", now)
	if _, _, pe := h.execute(t, req, nil); pe == nil || pe.Code != "InvalidToken" {
		t.Fatalf("presigned session wrong token = %+v, want InvalidToken", pe)
	}

	// Presigned POST form credentials, including form ACL companion action.
	amzDate := now.UTC().Format("20060102T150405Z")
	date := now.UTC().Format("20060102")
	credential := userKey + "/" + date + "/us-east-1/s3/aws4_request"
	postFields := [][2]string{
		{"key", "posted.txt"},
		{"policy", "cG9saWN5"},
		{"x-amz-algorithm", "AWS4-HMAC-SHA256"},
		{"x-amz-credential", credential},
		{"x-amz-date", amzDate},
		{"x-amz-signature", "deadbeef"},
	}
	body, ctype := makeS3PostForm(t, postFields, "posted.txt", []byte("posted-data"))
	req = httptest.NewRequest(http.MethodPost, "http://localhost:4566/presign-bucket", bytes.NewReader(body))
	req.Header.Set("Content-Type", ctype)
	req.ContentLength = int64(len(body))
	h.setS3UserPolicy(t, "presign-user", allowS3Doc("s3:GetObject"))
	if _, _, pe := h.execute(t, req, body); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("presigned POST without PutObject = %+v", pe)
	}
	h.setS3UserPolicy(t, "presign-user", allowS3Doc("s3:PutObject"))
	body, ctype = makeS3PostForm(t, postFields, "posted.txt", []byte("posted-data"))
	req = httptest.NewRequest(http.MethodPost, "http://localhost:4566/presign-bucket", bytes.NewReader(body))
	req.Header.Set("Content-Type", ctype)
	req.ContentLength = int64(len(body))
	if _, _, pe := h.execute(t, req, body); pe != nil {
		t.Fatalf("presigned POST with PutObject denied: %+v", pe)
	}
	// Form acl=public-read adds s3:PutObjectAcl companion.
	aclFields := append(append([][2]string(nil), postFields...), [2]string{"acl", "public-read"})
	body, ctype = makeS3PostForm(t, aclFields, "posted.txt", []byte("posted-data"))
	req = httptest.NewRequest(http.MethodPost, "http://localhost:4566/presign-bucket", bytes.NewReader(body))
	req.Header.Set("Content-Type", ctype)
	req.ContentLength = int64(len(body))
	if _, _, pe := h.execute(t, req, body); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("presigned POST form ACL without PutObjectAcl = %+v", pe)
	}
	h.setS3UserPolicy(t, "presign-user", allowS3Doc("s3:PutObject", "s3:PutObjectAcl"))
	body, ctype = makeS3PostForm(t, aclFields, "posted.txt", []byte("posted-data"))
	req = httptest.NewRequest(http.MethodPost, "http://localhost:4566/presign-bucket", bytes.NewReader(body))
	req.Header.Set("Content-Type", ctype)
	req.ContentLength = int64(len(body))
	if _, _, pe := h.execute(t, req, body); pe != nil {
		t.Fatalf("presigned POST with form ACL companions denied: %+v", pe)
	}
}

func TestS3EnforcementMultipartVersionCopyTaggingACLObjectLock(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	h.s3CreateBucket(t, "000000000000", "b")
	h.s3CreateBucket(t, "000000000000", "src")
	h.s3PutObjectDirect(t, "000000000000", "src", "obj", nil)

	_, key, secret := h.newS3User(t, "s3-actions", allowS3Doc("s3:PutObject"))
	call := func(method, target string, body []byte, headers map[string]string) *model.ProviderError {
		req := h.signedRequest(t, method, target, body, key, secret, "s3", headers, nil)
		_, _, pe := h.execute(t, req, body)
		return pe
	}

	// Multipart mapping: CreateMultipartUpload/UploadPart require PutObject;
	// AbortMultipartUpload and ListParts have their own actions.
	if pe := call(http.MethodPost, "http://localhost:4566/b/mp?uploads", nil, nil); pe != nil {
		t.Fatalf("CreateMultipartUpload with PutObject denied: %+v", pe)
	}
	if pe := call(http.MethodPut, "http://localhost:4566/b/mp?partNumber=1&uploadId=u1", []byte("part"), nil); pe != nil {
		t.Fatalf("UploadPart with PutObject denied: %+v", pe)
	}
	if pe := call(http.MethodPost, "http://localhost:4566/b/mp?uploadId=u1", []byte("<CompleteMultipartUpload></CompleteMultipartUpload>"), nil); pe != nil {
		t.Fatalf("CompleteMultipartUpload with PutObject denied: %+v", pe)
	}
	if pe := call(http.MethodDelete, "http://localhost:4566/b/mp?uploadId=u1", nil, nil); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("AbortMultipartUpload without action = %+v", pe)
	}
	if pe := call(http.MethodGet, "http://localhost:4566/b/mp?uploadId=u1", nil, nil); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("ListParts without action = %+v", pe)
	}
	h.setS3UserPolicy(t, "s3-actions", allowS3Doc("s3:ListMultipartUploadParts"))
	if pe := call(http.MethodGet, "http://localhost:4566/b/mp?uploadId=u1", nil, nil); pe != nil {
		t.Fatalf("ListParts with action denied: %+v", pe)
	}
	h.setS3UserPolicy(t, "s3-actions", allowS3Doc("s3:AbortMultipartUpload"))
	if pe := call(http.MethodDelete, "http://localhost:4566/b/mp?uploadId=u1", nil, nil); pe != nil {
		t.Fatalf("AbortMultipartUpload with action denied: %+v", pe)
	}

	// Versioned GetObject requires both GetObject and GetObjectVersion.
	h.setS3UserPolicy(t, "s3-actions", allowS3Doc("s3:GetObject"))
	if pe := call(http.MethodGet, "http://localhost:4566/b/k?versionId=v1", nil, nil); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("versioned GetObject without GetObjectVersion = %+v", pe)
	}
	h.setS3UserPolicy(t, "s3-actions", allowS3Doc("s3:GetObject", "s3:GetObjectVersion"))
	if pe := call(http.MethodGet, "http://localhost:4566/b/k?versionId=v1", nil, nil); pe != nil {
		t.Fatalf("versioned GetObject with GetObjectVersion denied: %+v", pe)
	}

	// CopyObject requires destination PutObject plus source GetObject/Version.
	h.setS3UserPolicy(t, "s3-actions", allowS3Doc("s3:PutObject"))
	if pe := call(http.MethodPut, "http://localhost:4566/b/dst", nil, map[string]string{"X-Amz-Copy-Source": "/src/obj"}); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("CopyObject without source GetObject = %+v", pe)
	}
	h.setS3UserPolicy(t, "s3-actions", allowS3Doc("s3:PutObject", "s3:GetObject"))
	if pe := call(http.MethodPut, "http://localhost:4566/b/dst", nil, map[string]string{"X-Amz-Copy-Source": "/src/obj"}); pe != nil {
		t.Fatalf("CopyObject with source GetObject denied: %+v", pe)
	}
	h.setS3UserPolicy(t, "s3-actions", allowS3Doc("s3:PutObject", "s3:GetObject"))
	if pe := call(http.MethodPut, "http://localhost:4566/b/dst", nil, map[string]string{"X-Amz-Copy-Source": "/src/obj?versionId=v1"}); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("versioned CopyObject without GetObjectVersion = %+v", pe)
	}

	// Tagging/ACL companions on PutObject.
	h.setS3UserPolicy(t, "s3-actions", allowS3Doc("s3:PutObject"))
	if pe := call(http.MethodPut, "http://localhost:4566/b/tag", []byte("x"), map[string]string{"X-Amz-Tagging": "env=prod"}); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("PutObject with tagging without PutObjectTagging = %+v", pe)
	}
	if pe := call(http.MethodPut, "http://localhost:4566/b/acl", []byte("x"), map[string]string{"X-Amz-Acl": "private"}); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("PutObject with ACL without PutObjectAcl = %+v", pe)
	}
	h.setS3UserPolicy(t, "s3-actions", allowS3Doc("s3:PutObject", "s3:PutObjectTagging", "s3:PutObjectAcl"))
	if pe := call(http.MethodPut, "http://localhost:4566/b/tag", []byte("x"), map[string]string{"X-Amz-Tagging": "env=prod", "X-Amz-Acl": "private"}); pe != nil {
		t.Fatalf("PutObject with tagging/ACL companions denied: %+v", pe)
	}

	// Object-lock conditional companions and BypassGovernanceRetention.
	h.setS3UserPolicy(t, "s3-actions", allowS3Doc("s3:PutObject"))
	if pe := call(http.MethodPut, "http://localhost:4566/b/lock", []byte("x"), map[string]string{"X-Amz-Object-Lock-Legal-Hold": "ON"}); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("PutObject legal hold without PutObjectLegalHold = %+v", pe)
	}
	if pe := call(http.MethodPut, "http://localhost:4566/b/lock", []byte("x"), map[string]string{
		"X-Amz-Object-Lock-Mode":              "GOVERNANCE",
		"X-Amz-Object-Lock-Retain-Until-Date": time.Now().UTC().Add(24 * time.Hour).Format(time.RFC3339),
	}); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("PutObject retention without PutObjectRetention = %+v", pe)
	}
	h.setS3UserPolicy(t, "s3-actions", allowS3Doc("s3:PutObject", "s3:PutObjectLegalHold", "s3:PutObjectRetention"))
	if pe := call(http.MethodPut, "http://localhost:4566/b/lock", []byte("x"), map[string]string{
		"X-Amz-Object-Lock-Legal-Hold": "ON", "X-Amz-Object-Lock-Mode": "GOVERNANCE",
		"X-Amz-Object-Lock-Retain-Until-Date": time.Now().UTC().Add(24 * time.Hour).Format(time.RFC3339),
	}); pe != nil {
		t.Fatalf("PutObject with object-lock companions denied: %+v", pe)
	}
	h.setS3UserPolicy(t, "s3-actions", allowS3Doc("s3:DeleteObject"))
	if pe := call(http.MethodDelete, "http://localhost:4566/b/lock", nil, map[string]string{"X-Amz-Bypass-Governance-Retention": "true"}); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("DeleteObject bypass without BypassGovernanceRetention = %+v", pe)
	}
	h.setS3UserPolicy(t, "s3-actions", allowS3Doc("s3:DeleteObject", "s3:BypassGovernanceRetention"))
	if pe := call(http.MethodDelete, "http://localhost:4566/b/lock", nil, map[string]string{"X-Amz-Bypass-Governance-Retention": "true"}); pe != nil {
		t.Fatalf("DeleteObject bypass with action denied: %+v", pe)
	}
	if pe := call(http.MethodPut, "http://localhost:4566/b/lock?retention", []byte("<Retention></Retention>"), map[string]string{"X-Amz-Bypass-Governance-Retention": "true"}); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("PutObjectRetention bypass without actions = %+v", pe)
	}
	h.setS3UserPolicy(t, "s3-actions", allowS3Doc("s3:PutObjectRetention", "s3:BypassGovernanceRetention"))
	if pe := call(http.MethodPut, "http://localhost:4566/b/lock?retention", []byte("<Retention></Retention>"), map[string]string{"X-Amz-Bypass-Governance-Retention": "true"}); pe != nil {
		t.Fatalf("PutObjectRetention bypass with actions denied: %+v", pe)
	}
}

func TestS3EnforcementKMSForwarding(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	h.s3CreateBucket(t, "000000000000", "kms-b")
	keyID, keyARN := h.createKMSKey(t, "")

	_, key, secret := h.newS3User(t, "kms-writer", allowS3Doc("s3:PutObject", "s3:GetObject"))
	putSSEKMS := func(keyARN string) *model.ProviderError {
		req := h.signedRequest(t, http.MethodPut, "http://localhost:4566/kms-b/dst", []byte("data"), key, secret, "s3", map[string]string{
			"X-Amz-Server-Side-Encryption":                "aws:kms",
			"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": keyARN,
		}, nil)
		_, _, pe := h.execute(t, req, []byte("data"))
		return pe
	}
	if pe := putSSEKMS(keyARN); pe == nil || pe.Code != "AccessDenied" || !strings.Contains(pe.Message, "kms:GenerateDataKey") {
		t.Fatalf("SSE-KMS PutObject without kms:GenerateDataKey = %+v", pe)
	}
	h.setS3UserPolicy(t, "kms-writer", allowS3Doc("s3:PutObject", "s3:GetObject", "kms:GenerateDataKey"))
	if pe := putSSEKMS(keyARN); pe != nil {
		t.Fatalf("SSE-KMS PutObject with kms:GenerateDataKey denied: %+v", pe)
	}

	// Key policy explicit deny rejects even with identity allow.
	h.s3SetKeyPolicy(t, keyID, `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"kms:GenerateDataKey","Resource":"*"}]}`)
	pe := putSSEKMS(keyARN)
	if pe == nil || pe.Code != "AccessDenied" || !strings.Contains(pe.Message, "explicit deny in a resource-based policy") {
		t.Fatalf("key policy deny = %+v", pe)
	}

	// Key policy conditions receive aws:ViaAWSService, kms:ViaService, and the
	// S3 encryption context aws:s3:arn.
	objARN := "arn:aws:s3:::kms-b/cond"
	condPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"kms:*","Resource":"*","Condition":{"StringEquals":{"aws:ViaAWSService":"true","kms:ViaService":"s3.us-east-1.amazonaws.com","aws:s3:arn":"` + objARN + `","kms:EncryptionContext:aws:s3:arn":"` + objARN + `"}}}]}`
	h.s3SetKeyPolicy(t, keyID, condPolicy)
	req := h.signedRequest(t, http.MethodPut, "http://localhost:4566/kms-b/cond", []byte("data"), key, secret, "s3", map[string]string{
		"X-Amz-Server-Side-Encryption":                "aws:kms",
		"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": keyARN,
	}, nil)
	if _, _, pe := h.execute(t, req, []byte("data")); pe != nil {
		t.Fatalf("KMS condition match denied: %+v", pe)
	}
	reqWrong := h.signedRequest(t, http.MethodPut, "http://localhost:4566/kms-b/other", []byte("data"), key, secret, "s3", map[string]string{
		"X-Amz-Server-Side-Encryption":                "aws:kms",
		"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": keyARN,
	}, nil)
	if _, _, pe := h.execute(t, reqWrong, []byte("data")); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("KMS condition mismatch = %+v, want AccessDenied", pe)
	}

	// GetObject on a KMS-encrypted object requires kms:Decrypt.
	h.s3SetKeyPolicy(t, keyID, "")
	h.s3PutObjectDirect(t, "000000000000", "kms-b", "encrypted", map[string]any{
		"_server_side_encryption":                "aws:kms",
		"_server_side_encryption_aws_kms_key_id": keyARN,
	})
	getReq := h.signedRequest(t, http.MethodGet, "http://localhost:4566/kms-b/encrypted", nil, key, secret, "s3", nil, nil)
	if _, _, pe := h.execute(t, getReq, nil); pe == nil || pe.Code != "AccessDenied" || !strings.Contains(pe.Message, "kms:Decrypt") {
		t.Fatalf("GetObject KMS object without kms:Decrypt = %+v", pe)
	}
	h.setS3UserPolicy(t, "kms-writer", allowS3Doc("s3:PutObject", "s3:GetObject", "kms:GenerateDataKey", "kms:Decrypt"))
	if _, _, pe := h.execute(t, getReq, nil); pe != nil {
		t.Fatalf("GetObject KMS object with kms:Decrypt denied: %+v", pe)
	}

	// CopyObject requires Decrypt on a KMS source and GenerateDataKey on the
	// KMS destination.
	h.setS3UserPolicy(t, "kms-writer", allowS3Doc("s3:PutObject", "s3:GetObject", "kms:GenerateDataKey"))
	copyReq := h.signedRequest(t, http.MethodPut, "http://localhost:4566/kms-b/copied", nil, key, secret, "s3", map[string]string{
		"X-Amz-Copy-Source":                           "/kms-b/encrypted",
		"X-Amz-Server-Side-Encryption":                "aws:kms",
		"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": keyARN,
	}, nil)
	if _, _, pe := h.execute(t, copyReq, nil); pe == nil || pe.Code != "AccessDenied" || !strings.Contains(pe.Message, "kms:Decrypt") {
		t.Fatalf("CopyObject KMS source without Decrypt = %+v", pe)
	}
	h.setS3UserPolicy(t, "kms-writer", allowS3Doc("s3:PutObject", "s3:GetObject", "kms:GenerateDataKey", "kms:Decrypt"))
	if _, _, pe := h.execute(t, copyReq, nil); pe != nil {
		t.Fatalf("CopyObject KMS source with actions denied: %+v", pe)
	}

	// Bucket default SSE-KMS triggers GenerateDataKey without SSE headers.
	h.s3PutBucketEncryption(t, "000000000000", "kms-b", keyARN)
	defaultReq := h.signedRequest(t, http.MethodPut, "http://localhost:4566/kms-b/default-kms", []byte("data"), key, secret, "s3", nil, nil)
	if _, _, pe := h.execute(t, defaultReq, []byte("data")); pe != nil {
		t.Fatalf("bucket default SSE-KMS put denied: %+v", pe)
	}
	h.setS3UserPolicy(t, "kms-writer", allowS3Doc("s3:PutObject"))
	if _, _, pe := h.execute(t, defaultReq, []byte("data")); pe == nil || pe.Code != "AccessDenied" || !strings.Contains(pe.Message, "kms:GenerateDataKey") {
		t.Fatalf("bucket default SSE-KMS without KMS allow = %+v", pe)
	}

	// Disabled and missing KMS keys return S3 XML errors with KMS codes.
	h.setS3UserPolicy(t, "kms-writer", allowS3Doc("s3:PutObject", "kms:GenerateDataKey"))
	if _, err := h.keyP.DisableKey(context.Background(), &model.NormalizedRequest{
		Service: "kms", Action: "DisableKey", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{"KeyId": keyID},
	}); err != nil {
		t.Fatalf("DisableKey: %v", err)
	}
	disabledReq := h.signedRequest(t, http.MethodPut, "http://localhost:4566/kms-b/disabled", []byte("data"), key, secret, "s3", map[string]string{
		"X-Amz-Server-Side-Encryption":                "aws:kms",
		"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": keyARN,
	}, nil)
	nr, codec, pe := h.execute(t, disabledReq, []byte("data"))
	if pe == nil || pe.Code != "KMS.DisabledException" || pe.HTTPStatus != 400 {
		t.Fatalf("disabled key error = %+v", pe)
	}
	status, _, text := encodeErrorResponse(t, h.adapter, nr, codec, pe, nr == nil)
	if status != 400 || !strings.Contains(string(text), "<Code>KMS.DisabledException</Code>") {
		t.Fatalf("disabled key envelope status=%d body=%s", status, text)
	}
	missingARN := "arn:aws:kms:us-east-1:000000000000:key/00000000-0000-0000-0000-000000000000"
	missingReq := h.signedRequest(t, http.MethodPut, "http://localhost:4566/kms-b/missing", []byte("data"), key, secret, "s3", map[string]string{
		"X-Amz-Server-Side-Encryption":                "aws:kms",
		"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": missingARN,
	}, nil)
	nr, codec, pe = h.execute(t, missingReq, []byte("data"))
	if pe == nil || pe.Code != "KMS.NotFoundException" || pe.HTTPStatus != 400 {
		t.Fatalf("missing key error = %+v", pe)
	}
	status, _, text = encodeErrorResponse(t, h.adapter, nr, codec, pe, nr == nil)
	if status != 400 || !strings.Contains(string(text), "<Code>KMS.NotFoundException</Code>") {
		t.Fatalf("missing key envelope status=%d body=%s", status, text)
	}
	// Root also gets the missing-key service error (root bypasses policy only).
	rootReq := h.signedRequest(t, http.MethodPut, "http://localhost:4566/kms-b/missing", []byte("data"), "test", "test", "s3", map[string]string{
		"X-Amz-Server-Side-Encryption":                "aws:kms",
		"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": missingARN,
	}, nil)
	if _, _, pe := h.execute(t, rootReq, []byte("data")); pe == nil || pe.Code != "KMS.NotFoundException" {
		t.Fatalf("root missing key error = %+v", pe)
	}
}

func TestS3EnforcementReturnedOnlyObjectLockHeaders(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	h.s3CreateBucket(t, "000000000000", "lock-bucket")
	retainUntil := time.Now().UTC().Add(24 * time.Hour).Format(time.RFC3339)
	h.s3PutObjectDirect(t, "000000000000", "lock-bucket", "locked", map[string]any{
		"_lock_mode":              "GOVERNANCE",
		"_lock_retain_until_date": retainUntil,
		"_lock_legal_hold":        "ON",
	})

	_, key, secret := h.newS3User(t, "lock-reader", allowS3Doc("s3:GetObject"))
	headHeaders := func() http.Header {
		req := h.signedRequest(t, http.MethodHead, "http://localhost:4566/lock-bucket/locked", nil, key, secret, "s3", nil, nil)
		nr, codec, pe := h.execute(t, req, nil)
		if pe != nil {
			t.Fatalf("HeadObject denied: %+v", pe)
		}
		resp, err := h.objectP.HeadObject(context.Background(), nr)
		if err != nil {
			t.Fatalf("HeadObject provider: %v", err)
		}
		_, hdrs, _ := codec.Encode(nr, resp)
		return hdrs
	}
	if got := headHeaders(); got.Get("x-amz-object-lock-mode") != "" ||
		got.Get("x-amz-object-lock-retain-until-date") != "" || got.Get("x-amz-object-lock-legal-hold") != "" {
		t.Fatalf("lock headers returned without retention/legal-hold permission: %v", got)
	}
	h.setS3UserPolicy(t, "lock-reader", allowS3Doc("s3:GetObject", "s3:GetObjectRetention"))
	if got := headHeaders(); got.Get("x-amz-object-lock-mode") != "GOVERNANCE" ||
		got.Get("x-amz-object-lock-retain-until-date") != retainUntil ||
		got.Get("x-amz-object-lock-legal-hold") != "" {
		t.Fatalf("retention headers with retention permission = %v", got)
	}
	h.setS3UserPolicy(t, "lock-reader", allowS3Doc("s3:GetObject", "s3:GetObjectRetention", "s3:GetObjectLegalHold"))
	if got := headHeaders(); got.Get("x-amz-object-lock-legal-hold") != "ON" {
		t.Fatalf("legal hold header with permission = %v", got)
	}
}

func TestS3EnforcementWeirdKeysVirtualHostAndFlagOffParity(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	h.s3CreateBucket(t, "000000000000", "mybucket")
	h.s3PutObjectDirect(t, "000000000000", "mybucket", "dir//a/../b c", nil)
	_, key, secret := h.newS3User(t, "weird-reader",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::mybucket/dir//a/../b c"}]}`)
	req := h.signedRequest(t, http.MethodGet, "http://mybucket.s3.us-east-1.amazonaws.com/dir//a/../b%20c", nil, key, secret, "s3", nil, nil)
	req.Host = "mybucket.s3.us-east-1.amazonaws.com"
	nr, _, pe := h.execute(t, req, nil)
	if pe != nil {
		t.Fatalf("virtual-host weird key allowed request denied: %+v", pe)
	}
	if nr.Params["_bucket"] != "mybucket" || nr.Params["_key"] != "dir//a/../b c" {
		t.Fatalf("decoded virtual-host weird key = %#v", nr.Params)
	}
	_, badKey, badSecret := h.newS3User(t, "weird-denied", allowS3Doc("s3:GetObject"))
	// Resource pattern doesn't match the weird key because policy is bucket/*
	// on a different bucket; use explicit deny to exercise denial envelope.
	denyDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:GetObject","Resource":"arn:aws:s3:::mybucket/dir//a/../b c"}]}`
	created := h.iamCall(t, "CreatePolicy", map[string]any{"PolicyName": "DenyWeird", "PolicyDocument": denyDoc})
	policyARN := created["Policy"].(map[string]any)["Arn"].(string)
	h.iamCall(t, "AttachUserPolicy", map[string]any{"UserName": "weird-denied", "PolicyArn": policyARN})
	req = h.signedRequest(t, http.MethodGet, "http://mybucket.s3.us-east-1.amazonaws.com/dir//a/../b%20c", nil, badKey, badSecret, "s3", nil, nil)
	req.Host = "mybucket.s3.us-east-1.amazonaws.com"
	status, ctype, text := s3DenialBody(t, h, req, nil)
	if status != http.StatusForbidden || !strings.Contains(ctype, "xml") || !strings.Contains(text, "AccessDenied") {
		t.Fatalf("weird key denial status=%d ctype=%s body=%s", status, ctype, text)
	}

	// Flag-off parity: enforcement disabled means no S3 authorization or
	// resource-policy evaluation; private buckets keep existing behavior.
	off := newEnforcementHarness(t, false, false)
	off.s3CreateBucket(t, "000000000000", "private-bucket")
	off.s3PutObjectDirect(t, "000000000000", "private-bucket", "key", nil)
	anonReq := httptest.NewRequest(http.MethodGet, "http://localhost:4566/private-bucket/key", nil)
	anonNR := &model.NormalizedRequest{
		Service: "s3", Action: "GetObject", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{"_bucket": "private-bucket", "_key": "key"}, Raw: anonReq,
	}
	if pe := off.adapter.AuthorizeRequest(anonReq, nil, anonNR); pe != nil {
		t.Fatalf("flag-off anonymous S3 should be allowed through: %+v", pe)
	}
	offReq := off.signedRequest(t, http.MethodDelete, "http://localhost:4566/private-bucket/key", nil, "test", "test", "s3", nil, nil)
	if _, _, pe := off.execute(t, offReq, nil); pe != nil {
		t.Fatalf("flag-off root S3 request denied: %+v", pe)
	}
}

// runS3Request authorizes a signed S3 request through the adapter and then
// dispatches it to the real S3 provider, mirroring the gateway flow.
func (h *enforcementHarness) runS3Request(t *testing.T, req *http.Request, body []byte) (*model.NormalizedRequest, *model.ProviderResponse, *model.ProviderError) {
	t.Helper()
	nr, _, pe := h.execute(t, req, body)
	if pe != nil {
		return nr, nil, pe
	}
	fn := h.objectP.Routes()["Object."+nr.Action]
	if fn == nil {
		t.Fatalf("S3 provider has no route for %s", nr.Action)
	}
	resp, err := fn(context.Background(), nr)
	if err != nil {
		var perr *model.ProviderError
		if errors.As(err, &perr) {
			return nr, nil, perr
		}
		t.Fatalf("S3 provider %s: %v", nr.Action, err)
	}
	return nr, resp, nil
}

func TestS3EnforcementSDKStyleFixture(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	h.s3CreateBucket(t, "000000000000", "tf-site")
	_, key, secret := h.newS3User(t, "tf-deployer", allowS3Doc(
		"s3:ListBucket", "s3:GetObject", "s3:PutObject", "s3:DeleteObject",
		"s3:GetBucketLocation", "s3:GetBucketPolicy", "s3:PutBucketPolicy",
		"s3:GetBucketVersioning", "s3:GetEncryptionConfiguration",
	))

	// Terraform-style provider flow: read bucket location/config, set policy,
	// upload object, read/list it back, and delete it.
	steps := []struct {
		method string
		target string
		body   []byte
		action string
		check  func(t *testing.T, resp *model.ProviderResponse)
	}{
		{http.MethodGet, "http://localhost:4566/tf-site?location", nil, "GetBucketLocation", func(t *testing.T, resp *model.ProviderResponse) {
			if resp.Data["LocationConstraint"] == nil {
				t.Fatalf("GetBucketLocation data = %+v", resp.Data)
			}
		}},
		{http.MethodPut, "http://localhost:4566/tf-site?policy",
			[]byte(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::tf-site/public/*"}]}`),
			"PutBucketPolicy", func(t *testing.T, resp *model.ProviderResponse) {
				if resp.HTTPStatus != 204 {
					t.Fatalf("PutBucketPolicy status = %d", resp.HTTPStatus)
				}
			}},
		{http.MethodPut, "http://localhost:4566/tf-site/public/index.html",
			[]byte("<html>ok</html>"), "PutObject", func(t *testing.T, resp *model.ProviderResponse) {
				if resp.Data["ETag"] == nil {
					t.Fatalf("PutObject data = %+v", resp.Data)
				}
			}},
		{http.MethodHead, "http://localhost:4566/tf-site/public/index.html", nil, "HeadObject", func(t *testing.T, resp *model.ProviderResponse) {
			if resp.Data["ContentLength"] != int64(15) {
				t.Fatalf("HeadObject ContentLength = %v", resp.Data["ContentLength"])
			}
		}},
		{http.MethodGet, "http://localhost:4566/tf-site?list-type=2&prefix=public/", nil, "ListObjectsV2", func(t *testing.T, resp *model.ProviderResponse) {
			contents, _ := resp.Data["Contents"].([]map[string]any)
			if len(contents) != 1 || contents[0]["Key"] != "public/index.html" {
				t.Fatalf("ListObjectsV2 Contents = %+v", contents)
			}
		}},
		{http.MethodGet, "http://localhost:4566/tf-site/public/index.html", nil, "GetObject", func(t *testing.T, resp *model.ProviderResponse) {
			rc, ok := resp.Data["_stream"].(io.ReadCloser)
			if !ok {
				t.Fatalf("GetObject missing stream: %+v", resp.Data)
			}
			defer rc.Close()
			data, _ := io.ReadAll(rc)
			if string(data) != "<html>ok</html>" {
				t.Fatalf("GetObject body = %q", data)
			}
		}},
		{http.MethodDelete, "http://localhost:4566/tf-site/public/index.html", nil, "DeleteObject", func(t *testing.T, resp *model.ProviderResponse) {
			if resp.HTTPStatus != 204 {
				t.Fatalf("DeleteObject status = %d", resp.HTTPStatus)
			}
		}},
	}
	for _, step := range steps {
		t.Run(step.action, func(t *testing.T) {
			req := h.signedRequest(t, step.method, step.target, step.body, key, secret, "s3", nil, nil)
			nr, resp, pe := h.runS3Request(t, req, step.body)
			if pe != nil {
				t.Fatalf("%s denied: %+v", step.action, pe)
			}
			if nr.Action != step.action {
				t.Fatalf("decoded action = %s, want %s", nr.Action, step.action)
			}
			step.check(t, resp)
		})
	}

	// Public bucket policy object read is allowed anonymously after the
	// fixture's PutBucketPolicy.
	anon := httptest.NewRequest(http.MethodGet, "http://localhost:4566/tf-site/public/index.html", nil)
	anonNR := &model.NormalizedRequest{
		Service: "s3", Action: "GetObject", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{"_bucket": "tf-site", "_key": "public/index.html"}, Raw: anon,
	}
	if pe := h.adapter.AuthorizeRequest(anon, nil, anonNR); pe != nil {
		t.Fatalf("public bucket policy GET denied: %+v", pe)
	}
	// A user without ListBucket is denied a list operation with the S3 envelope.
	_, noListKey, noListSecret := h.newS3User(t, "tf-no-list", allowS3Doc("s3:GetObject"))
	req := h.signedRequest(t, http.MethodGet, "http://localhost:4566/tf-site?list-type=2", nil, noListKey, noListSecret, "s3", nil, nil)
	status, _, text := s3DenialBody(t, h, req, nil)
	if status != http.StatusForbidden || !strings.Contains(text, "s3:ListBucket") {
		t.Fatalf("no-list denial status=%d body=%s", status, text)
	}
}

func TestS3EnforcementKMSMultipartAndKeyStateAndVersionSemantics(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	h.s3CreateBucket(t, "000000000000", "kms2")
	h.s3PutBucketEncryption(t, "000000000000", "kms2", "")
	keyID, keyARN := h.createKMSKey(t, "")

	_, key, secret := h.newS3User(t, "kms-mp", allowS3Doc("s3:PutObject", "s3:GetObject", "s3:GetObjectVersion", "s3:UploadPart", "kms:GenerateDataKey"))
	// Create an SSE-KMS multipart upload directly so UploadPart/Complete inherit
	// its SSE selection.
	createResp, err := h.objectP.CreateMultipartUpload(context.Background(), &model.NormalizedRequest{
		AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{
			"_bucket": "kms2", "_key": "mp",
			"_server_side_encryption":                "aws:kms",
			"_server_side_encryption_aws_kms_key_id": keyARN,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	uploadID, _ := createResp.Data["UploadId"].(string)
	uploadPart := func(part int) *model.ProviderError {
		req := h.signedRequest(t, http.MethodPut,
			fmt.Sprintf("http://localhost:4566/kms2/mp?partNumber=%d&uploadId=%s", part, uploadID),
			[]byte("part-data"), key, secret, "s3", nil, nil)
		_, _, pe := h.execute(t, req, []byte("part-data"))
		return pe
	}
	if pe := uploadPart(1); pe == nil || pe.Code != "AccessDenied" || !strings.Contains(pe.Message, "kms:Decrypt") {
		t.Fatalf("UploadPart SSE-KMS without kms:Decrypt = %+v", pe)
	}
	h.setS3UserPolicy(t, "kms-mp", allowS3Doc("s3:PutObject", "s3:GetObject", "s3:GetObjectVersion", "kms:GenerateDataKey", "kms:Decrypt"))
	if pe := uploadPart(1); pe != nil {
		t.Fatalf("UploadPart SSE-KMS with kms:Decrypt denied: %+v", pe)
	}
	completeReq := h.signedRequest(t, http.MethodPost, "http://localhost:4566/kms2/mp?uploadId="+uploadID,
		[]byte("<CompleteMultipartUpload></CompleteMultipartUpload>"), key, secret, "s3", nil, nil)
	if _, _, pe := h.execute(t, completeReq, []byte("<CompleteMultipartUpload></CompleteMultipartUpload>")); pe != nil {
		t.Fatalf("CompleteMultipartUpload SSE-KMS with kms:Decrypt denied: %+v", pe)
	}
	h.setS3UserPolicy(t, "kms-mp", allowS3Doc("s3:PutObject", "s3:GetObject", "s3:GetObjectVersion", "kms:GenerateDataKey"))
	if _, _, pe := h.execute(t, completeReq, []byte("<CompleteMultipartUpload></CompleteMultipartUpload>")); pe == nil || pe.Code != "AccessDenied" || !strings.Contains(pe.Message, "kms:Decrypt") {
		t.Fatalf("CompleteMultipartUpload SSE-KMS without kms:Decrypt = %+v", pe)
	}

	// UploadPartCopy requires decrypt on the upload key and on the KMS source.
	h.s3PutObjectDirect(t, "000000000000", "kms2", "src-kms", map[string]any{
		"_server_side_encryption":                "aws:kms",
		"_server_side_encryption_aws_kms_key_id": keyARN,
	})
	h.setS3UserPolicy(t, "kms-mp", allowS3Doc("s3:PutObject", "s3:GetObject", "s3:GetObjectVersion", "kms:GenerateDataKey", "kms:Decrypt"))
	copyPartReq := h.signedRequest(t, http.MethodPut,
		"http://localhost:4566/kms2/mp?partNumber=2&uploadId="+uploadID, nil, key, secret, "s3",
		map[string]string{"X-Amz-Copy-Source": "/kms2/src-kms"}, nil)
	if _, _, pe := h.execute(t, copyPartReq, nil); pe != nil {
		t.Fatalf("UploadPartCopy SSE-KMS with kms:Decrypt denied: %+v", pe)
	}
	h.setS3UserPolicy(t, "kms-mp", allowS3Doc("s3:PutObject", "s3:GetObject", "s3:GetObjectVersion", "kms:GenerateDataKey"))
	if _, _, pe := h.execute(t, copyPartReq, nil); pe == nil || pe.Code != "AccessDenied" || !strings.Contains(pe.Message, "kms:Decrypt") {
		t.Fatalf("UploadPartCopy SSE-KMS without kms:Decrypt = %+v", pe)
	}

	// Unversioned bucket versionId still serves the current KMS object and
	// requires kms:Decrypt.
	h.s3PutObjectDirect(t, "000000000000", "kms2", "current-kms", map[string]any{
		"_server_side_encryption":                "aws:kms",
		"_server_side_encryption_aws_kms_key_id": keyARN,
	})
	h.setS3UserPolicy(t, "kms-mp", allowS3Doc("s3:GetObject", "s3:GetObjectVersion"))
	getReq := h.signedRequest(t, http.MethodGet, "http://localhost:4566/kms2/current-kms?versionId=stale", nil, key, secret, "s3", nil, nil)
	if _, _, pe := h.execute(t, getReq, nil); pe == nil || pe.Code != "AccessDenied" || !strings.Contains(pe.Message, "kms:Decrypt") {
		t.Fatalf("GetObject unversioned versionId KMS without kms:Decrypt = %+v", pe)
	}
	h.setS3UserPolicy(t, "kms-mp", allowS3Doc("s3:GetObject", "s3:GetObjectVersion", "kms:Decrypt"))
	if _, _, pe := h.execute(t, getReq, nil); pe != nil {
		t.Fatalf("GetObject unversioned versionId KMS with kms:Decrypt denied: %+v", pe)
	}

	// Disabled/pending-deletion and invalid-usage keys return S3 XML errors.
	h.setS3UserPolicy(t, "kms-mp", allowS3Doc("s3:PutObject", "kms:GenerateDataKey"))
	if _, err := h.keyP.ScheduleKeyDeletion(context.Background(), &model.NormalizedRequest{
		Service: "kms", Action: "ScheduleKeyDeletion", AccountID: "000000000000", Region: "us-east-1",
		Clock: clock.RealClock{}, ResourceID: h.adapter.ResourceIDFor("us-east-1", "000000000000"),
		Params: map[string]any{"KeyId": keyID, "PendingWindowInDays": 7},
	}); err != nil {
		t.Fatalf("ScheduleKeyDeletion: %v", err)
	}
	pendingReq := h.signedRequest(t, http.MethodPut, "http://localhost:4566/kms2/pending", []byte("data"), key, secret, "s3", map[string]string{
		"X-Amz-Server-Side-Encryption":                "aws:kms",
		"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": keyARN,
	}, nil)
	nr, codec, pe := h.execute(t, pendingReq, []byte("data"))
	if pe == nil || pe.Code != "KMS.KMSInvalidStateException" || pe.HTTPStatus != 400 {
		t.Fatalf("pending deletion error = %+v", pe)
	}
	status, _, text := encodeErrorResponse(t, h.adapter, nr, codec, pe, nr == nil)
	if status != 400 || !strings.Contains(string(text), "<Code>KMS.KMSInvalidStateException</Code>") {
		t.Fatalf("pending deletion envelope status=%d body=%s", status, text)
	}
	hmacKeyResp, err := h.keyP.CreateKey(context.Background(), &model.NormalizedRequest{
		Service: "kms", Action: "CreateKey", AccountID: "000000000000", Region: "us-east-1",
		ResourceID: h.adapter.ResourceIDFor("us-east-1", "000000000000"),
		Params:     map[string]any{"KeySpec": "HMAC_256", "KeyUsage": "GENERATE_VERIFY_MAC"},
	})
	if err != nil {
		t.Fatalf("CreateKey HMAC: %v", err)
	}
	hmacARN := hmacKeyResp.Data["KeyMetadata"].(map[string]any)["Arn"].(string)
	hmacReq := h.signedRequest(t, http.MethodPut, "http://localhost:4566/kms2/hmac", []byte("data"), key, secret, "s3", map[string]string{
		"X-Amz-Server-Side-Encryption":                "aws:kms",
		"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": hmacARN,
	}, nil)
	nr, codec, pe = h.execute(t, hmacReq, []byte("data"))
	if pe == nil || pe.Code != "KMSInvalidKeyUsage" || pe.HTTPStatus != 400 {
		t.Fatalf("HMAC key usage error = %+v", pe)
	}
	status, _, text = encodeErrorResponse(t, h.adapter, nr, codec, pe, nr == nil)
	if status != 400 || !strings.Contains(string(text), "<Code>KMSInvalidKeyUsage</Code>") {
		t.Fatalf("HMAC key usage envelope status=%d body=%s", status, text)
	}
}

func TestS3EnforcementGrantHeadersAndPublicBlockViaProviderDispatch(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	h.s3CreateBucket(t, "000000000000", "grant-b")
	_, key, secret := h.newS3User(t, "grant-user", allowS3Doc(
		"s3:PutObject", "s3:GetObject", "s3:GetObjectAcl", "s3:PutObjectAcl", "s3:CopyObject",
	))
	putReq := h.signedRequest(t, http.MethodPut, "http://localhost:4566/grant-b/k", []byte("x"), key, secret, "s3",
		map[string]string{"X-Amz-Grant-Read": `id="111111111111"`}, nil)
	if _, _, pe := h.runS3Request(t, putReq, []byte("x")); pe != nil {
		t.Fatalf("PutObject with grant header denied: %+v", pe)
	}
	aclReq := h.signedRequest(t, http.MethodGet, "http://localhost:4566/grant-b/k?acl", nil, key, secret, "s3", nil, nil)
	_, resp, pe := h.runS3Request(t, aclReq, nil)
	if pe != nil {
		t.Fatalf("GetObjectAcl denied: %+v", pe)
	}
	grants, _ := resp.Data["Grants"].([]map[string]any)
	found := false
	for _, g := range grants {
		if g["GranteeID"] == "111111111111" && g["Permission"] == "READ" {
			found = true
		}
	}
	if !found {
		t.Fatalf("grant header not stored in ACL: %+v", grants)
	}
	// Malformed grant header is rejected by the provider with InvalidArgument.
	badReq := h.signedRequest(t, http.MethodPut, "http://localhost:4566/grant-b/bad", []byte("x"), key, secret, "s3",
		map[string]string{"X-Amz-Grant-Read": "nonsense"}, nil)
	if _, _, pe := h.runS3Request(t, badReq, []byte("x")); pe == nil || pe.Code != "InvalidArgument" || pe.HTTPStatus != 400 {
		t.Fatalf("malformed grant header dispatch = %+v", pe)
	}

	// BlockPublicAcls rejects CopyObject public ACLs via provider dispatch.
	h.s3PutPublicAccessBlock(t, "000000000000", "grant-b",
		`<PublicAccessBlockConfiguration><BlockPublicAcls>true</BlockPublicAcls></PublicAccessBlockConfiguration>`)
	copyReq := h.signedRequest(t, http.MethodPut, "http://localhost:4566/grant-b/copy", nil, key, secret, "s3",
		map[string]string{"X-Amz-Copy-Source": "/grant-b/k", "X-Amz-Acl": "public-read"}, nil)
	if _, _, pe := h.runS3Request(t, copyReq, nil); pe == nil || pe.Code != "AccessDenied" || pe.HTTPStatus != 403 {
		t.Fatalf("CopyObject public ACL under BlockPublicAcls = %+v", pe)
	}
}

func TestS3EnforcementReturnedOnlyHeadersAndTagCount(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	h.s3CreateBucket(t, "000000000000", "ro-bucket")
	retainUntil := time.Now().UTC().Add(48 * time.Hour).Format(time.RFC3339)
	h.s3PutObjectDirect(t, "000000000000", "ro-bucket", "obj", map[string]any{
		"_lock_mode":              "COMPLIANCE",
		"_lock_retain_until_date": retainUntil,
		"_lock_legal_hold":        "ON",
		"_tagging":                "env=prod&team=core",
	})
	_, key, secret := h.newS3User(t, "ro-reader", allowS3Doc("s3:GetObject"))

	objectHeaders := func(action string) http.Header {
		t.Helper()
		method := http.MethodGet
		if action == "HeadObject" {
			method = http.MethodHead
		}
		req := h.signedRequest(t, method, "http://localhost:4566/ro-bucket/obj", nil, key, secret, "s3", nil, nil)
		nr, codec, pe := h.execute(t, req, nil)
		if pe != nil {
			t.Fatalf("%s denied: %+v", action, pe)
		}
		var resp *model.ProviderResponse
		var err error
		if action == "HeadObject" {
			resp, err = h.objectP.HeadObject(context.Background(), nr)
		} else {
			resp, err = h.objectP.GetObject(context.Background(), nr)
		}
		if err != nil {
			t.Fatalf("%s provider: %v", action, err)
		}
		if stream, ok := resp.Data["_stream"].(io.Closer); ok {
			defer stream.Close()
		}
		_, hdrs, _ := codec.Encode(nr, resp)
		return hdrs
	}

	checkNone := func(t *testing.T, hdrs http.Header) {
		t.Helper()
		for _, name := range []string{
			"x-amz-object-lock-mode", "x-amz-object-lock-retain-until-date", "x-amz-object-lock-legal-hold",
			"x-amz-tagging-count",
		} {
			if got := hdrs.Get(name); got != "" {
				t.Fatalf("%s returned without permission: %q (headers=%v)", name, got, hdrs)
			}
		}
	}
	for _, action := range []string{"GetObject", "HeadObject"} {
		t.Run(action+"/only-get-object", func(t *testing.T) {
			checkNone(t, objectHeaders(action))
		})
	}

	// Grant each optional action independently and verify its header.
	h.setS3UserPolicy(t, "ro-reader", allowS3Doc("s3:GetObject", "s3:GetObjectRetention"))
	for _, action := range []string{"GetObject", "HeadObject"} {
		hdrs := objectHeaders(action)
		if hdrs.Get("x-amz-object-lock-mode") != "COMPLIANCE" || hdrs.Get("x-amz-object-lock-retain-until-date") != retainUntil {
			t.Fatalf("%s retention headers = %v", action, hdrs)
		}
		if hdrs.Get("x-amz-object-lock-legal-hold") != "" || hdrs.Get("x-amz-tagging-count") != "" {
			t.Fatalf("%s leaked ungranted headers = %v", action, hdrs)
		}
	}

	h.setS3UserPolicy(t, "ro-reader", allowS3Doc("s3:GetObject", "s3:GetObjectLegalHold"))
	for _, action := range []string{"GetObject", "HeadObject"} {
		hdrs := objectHeaders(action)
		if hdrs.Get("x-amz-object-lock-legal-hold") != "ON" {
			t.Fatalf("%s legal-hold header = %v", action, hdrs)
		}
		if hdrs.Get("x-amz-object-lock-mode") != "" || hdrs.Get("x-amz-tagging-count") != "" {
			t.Fatalf("%s leaked ungranted headers = %v", action, hdrs)
		}
	}

	h.setS3UserPolicy(t, "ro-reader", allowS3Doc("s3:GetObject", "s3:GetObjectTagging"))
	for _, action := range []string{"GetObject", "HeadObject"} {
		hdrs := objectHeaders(action)
		if hdrs.Get("x-amz-tagging-count") != "2" {
			t.Fatalf("%s tagging-count header = %v", action, hdrs)
		}
		checkNoneExceptTagCount := hdrs.Get("x-amz-object-lock-mode") != "" ||
			hdrs.Get("x-amz-object-lock-retain-until-date") != "" || hdrs.Get("x-amz-object-lock-legal-hold") != ""
		if checkNoneExceptTagCount {
			t.Fatalf("%s leaked ungranted lock headers = %v", action, hdrs)
		}
	}

	// Explicit deny overrides allows for the returned-only header action.
	h.setS3UserPolicy(t, "ro-reader", `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":["s3:GetObject","s3:GetObjectRetention","s3:GetObjectLegalHold","s3:GetObjectTagging"],"Resource":"*"},
		{"Effect":"Deny","Action":"s3:GetObjectRetention","Resource":"*"}
	]}`)
	for _, action := range []string{"GetObject", "HeadObject"} {
		hdrs := objectHeaders(action)
		if hdrs.Get("x-amz-object-lock-mode") != "" || hdrs.Get("x-amz-object-lock-retain-until-date") != "" {
			t.Fatalf("%s explicit-deny retention headers = %v", action, hdrs)
		}
		if hdrs.Get("x-amz-object-lock-legal-hold") != "ON" || hdrs.Get("x-amz-tagging-count") != "2" {
			t.Fatalf("%s allowed headers disappeared under retention deny = %v", action, hdrs)
		}
	}

	// Existing provider errors preserve their serialization shape.
	missingReq := h.signedRequest(t, http.MethodHead, "http://localhost:4566/ro-bucket/missing", nil, key, secret, "s3", nil, nil)
	missingNR, missingCodec, pe := h.execute(t, missingReq, nil)
	if pe != nil {
		t.Fatalf("missing HeadObject denied before provider error: %+v", pe)
	}
	_, err := h.objectP.HeadObject(context.Background(), missingNR)
	if err == nil {
		t.Fatal("expected HeadObject NoSuchKey error")
	}
	status, _, errBody := encodeErrorResponse(t, h.adapter, missingNR, missingCodec, providerErrorFrom(t, err), false)
	if status != 404 || !strings.Contains(string(errBody), "<Code>NoSuchKey</Code>") {
		t.Fatalf("missing HeadObject error shape status=%d body=%s", status, errBody)
	}

	// Default-off parity: tagging count remains as before, while object-lock
	// headers were already enforcement-only and stay absent.
	off := newEnforcementHarness(t, false, false)
	off.s3CreateBucket(t, "000000000000", "ro-bucket")
	off.s3PutObjectDirect(t, "000000000000", "ro-bucket", "obj", map[string]any{
		"_lock_mode":              "COMPLIANCE",
		"_lock_retain_until_date": retainUntil,
		"_lock_legal_hold":        "ON",
		"_tagging":                "env=prod&team=core",
	})
	offReq := off.signedRequest(t, http.MethodHead, "http://localhost:4566/ro-bucket/obj", nil, "test", "test", "s3", nil, nil)
	offNR, offCodec, offPE := off.execute(t, offReq, nil)
	if offPE != nil {
		t.Fatalf("flag-off HeadObject denied: %+v", offPE)
	}
	offResp, offErr := off.objectP.HeadObject(context.Background(), offNR)
	if offErr != nil {
		t.Fatalf("flag-off HeadObject provider: %v", offErr)
	}
	_, offHeaders, _ := offCodec.Encode(offNR, offResp)
	if offHeaders.Get("x-amz-tagging-count") != "2" {
		t.Fatalf("flag-off tagging count = %v", offHeaders)
	}
	if offHeaders.Get("x-amz-object-lock-mode") != "" || offHeaders.Get("x-amz-object-lock-legal-hold") != "" {
		t.Fatalf("flag-off lock headers changed: %v", offHeaders)
	}
}

func providerErrorFrom(t *testing.T, err error) *model.ProviderError {
	t.Helper()
	var pe *model.ProviderError
	if !errors.As(err, &pe) {
		t.Fatalf("expected ProviderError, got %T: %v", err, err)
	}
	return pe
}

func TestS3EnforcementAnonymousReturnedOnlyFields(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	h.s3CreateBucket(t, "000000000000", "pub-ro")
	retainUntil := time.Now().UTC().Add(24 * time.Hour).Format(time.RFC3339)
	h.s3PutObjectDirect(t, "000000000000", "pub-ro", "obj", map[string]any{
		"_lock_mode":              "GOVERNANCE",
		"_lock_retain_until_date": retainUntil,
		"_lock_legal_hold":        "ON",
		"_tagging":                "env=prod",
	})
	anonHeaders := func(method string) (http.Header, *model.ProviderError) {
		t.Helper()
		req := httptest.NewRequest(method, "http://localhost:4566/pub-ro/obj", nil)
		nr, codec, pe := h.execute(t, req, nil)
		if pe != nil {
			return nil, pe
		}
		route := "Object.GetObject"
		if method == http.MethodHead {
			route = "Object.HeadObject"
		}
		resp, err := h.objectP.Routes()[route](context.Background(), nr)
		if err != nil {
			t.Fatalf("anonymous %s provider: %v", route, err)
		}
		if stream, ok := resp.Data["_stream"].(io.Closer); ok {
			defer stream.Close()
		}
		_, hdrs, _ := codec.Encode(nr, resp)
		return hdrs, nil
	}
	checkStripped := func(method string) {
		t.Helper()
		hdrs, pe := anonHeaders(method)
		if pe != nil {
			t.Fatalf("anonymous %s denied by GetObject public policy: %+v", method, pe)
		}
		for _, name := range []string{
			"x-amz-object-lock-mode", "x-amz-object-lock-retain-until-date", "x-amz-object-lock-legal-hold",
			"x-amz-tagging-count",
		} {
			if got := hdrs.Get(name); got != "" {
				t.Fatalf("anonymous %s returned ungranted %s=%q (headers=%v)", method, name, got, hdrs)
			}
		}
	}

	h.s3PutBucketPolicy(t, "000000000000", "pub-ro",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::pub-ro/*"}]}`)
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		checkStripped(method)
	}

	h.s3PutBucketPolicy(t, "000000000000", "pub-ro",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":["s3:GetObject","s3:GetObjectRetention","s3:GetObjectLegalHold","s3:GetObjectTagging"],"Resource":"arn:aws:s3:::pub-ro/*"}]}`)
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		hdrs, pe := anonHeaders(method)
		if pe != nil {
			t.Fatalf("anonymous %s denied by companion public policy: %+v", method, pe)
		}
		if hdrs.Get("x-amz-object-lock-mode") != "GOVERNANCE" ||
			hdrs.Get("x-amz-object-lock-retain-until-date") != retainUntil ||
			hdrs.Get("x-amz-object-lock-legal-hold") != "ON" ||
			hdrs.Get("x-amz-tagging-count") != "1" {
			t.Fatalf("anonymous %s companion-granted headers = %v", method, hdrs)
		}
	}
}

func TestS3EnforcementReturnedOnlyFieldsSoftMode(t *testing.T) {
	h := newEnforcementHarness(t, true, true)
	logs := captureEnforcementLogs(t)
	h.s3CreateBucket(t, "000000000000", "soft-ro")
	retainUntil := time.Now().UTC().Add(24 * time.Hour).Format(time.RFC3339)
	h.s3PutObjectDirect(t, "000000000000", "soft-ro", "obj", map[string]any{
		"_lock_mode":              "GOVERNANCE",
		"_lock_retain_until_date": retainUntil,
		"_lock_legal_hold":        "ON",
		"_tagging":                "env=prod",
	})
	_, key, secret := h.newS3User(t, "soft-ro-reader", allowS3Doc("s3:GetObject"))
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		req := h.signedRequest(t, method, "http://localhost:4566/soft-ro/obj", nil, key, secret, "s3", nil, nil)
		nr, codec, pe := h.execute(t, req, nil)
		if pe != nil {
			t.Fatalf("soft-mode %s denied: %+v", method, pe)
		}
		route := "Object.GetObject"
		if method == http.MethodHead {
			route = "Object.HeadObject"
		}
		resp, err := h.objectP.Routes()[route](context.Background(), nr)
		if err != nil {
			t.Fatalf("soft-mode %s provider: %v", route, err)
		}
		if stream, ok := resp.Data["_stream"].(io.Closer); ok {
			defer stream.Close()
		}
		_, hdrs, _ := codec.Encode(nr, resp)
		if hdrs.Get("x-amz-object-lock-mode") != "GOVERNANCE" ||
			hdrs.Get("x-amz-object-lock-retain-until-date") != retainUntil ||
			hdrs.Get("x-amz-object-lock-legal-hold") != "ON" ||
			hdrs.Get("x-amz-tagging-count") != "1" {
			t.Fatalf("soft-mode %s returned-only fields were stripped: %v", method, hdrs)
		}
	}
	logText := logs.String()
	for _, want := range []string{"soft mode", "soft_mode=true", "s3:GetObjectRetention", "s3:GetObjectTagging"} {
		if !strings.Contains(logText, want) {
			t.Fatalf("soft-mode returned-only log missing %q: %s", want, logText)
		}
	}
}
