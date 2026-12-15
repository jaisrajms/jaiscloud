package aws

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"strings"
	"testing"

	keyprovider "jaiscloud/internal/aws/key"
	"jaiscloud/internal/model"
)

func (h *enforcementHarness) kmsCreateGrant(t *testing.T, keyID string, params map[string]any) (grantID, grantToken string) {
	t.Helper()
	return h.kmsCreateGrantForAccount(t, "000000000000", keyID, params)
}

func (h *enforcementHarness) kmsCreateGrantForAccount(t *testing.T, account, keyID string, params map[string]any) (grantID, grantToken string) {
	t.Helper()
	all := map[string]any{"KeyId": keyID}
	for k, v := range params {
		all[k] = v
	}
	resp, err := h.keyP.CreateGrant(context.Background(), &model.NormalizedRequest{
		Service: "kms", Action: "CreateGrant", AccountID: account, Region: "us-east-1",
		Params:     all,
		ResourceID: h.adapter.ResourceIDFor("us-east-1", account),
	})
	if err != nil {
		t.Fatalf("CreateGrant: %v", err)
	}
	grantID, _ = resp.Data["GrantId"].(string)
	grantToken, _ = resp.Data["GrantToken"].(string)
	if grantID == "" || grantToken == "" {
		t.Fatalf("CreateGrant response = %#v", resp.Data)
	}
	return grantID, grantToken
}

func (h *enforcementHarness) createKMSKeyInAccount(t *testing.T, account string) (string, string) {
	t.Helper()
	nr := &model.NormalizedRequest{
		Service: "kms", Action: "CreateKey", Cloud: model.CloudAWS, AccountID: account, Region: "us-east-1",
		Params: map[string]any{}, ResourceID: h.adapter.ResourceIDFor("us-east-1", account),
	}
	resp, err := h.keyP.CreateKey(context.Background(), nr)
	if err != nil {
		t.Fatalf("CreateKey(%s): %v", account, err)
	}
	meta, _ := resp.Data["KeyMetadata"].(map[string]any)
	keyID, _ := meta["KeyId"].(string)
	keyARN, _ := meta["Arn"].(string)
	if keyID == "" || keyARN == "" {
		t.Fatalf("CreateKey(%s) metadata = %#v", account, resp.Data)
	}
	return keyID, keyARN
}

func (h *enforcementHarness) kmsRetireGrant(t *testing.T, grantID, grantToken string) {
	t.Helper()
	params := map[string]any{}
	if grantID != "" {
		params["GrantId"] = grantID
	}
	if grantToken != "" {
		params["GrantToken"] = grantToken
	}
	if _, err := h.keyP.RetireGrant(context.Background(), &model.NormalizedRequest{
		Service: "kms", Action: "RetireGrant", AccountID: "000000000000", Region: "us-east-1",
		Params:     params,
		ResourceID: h.adapter.ResourceIDFor("us-east-1", "000000000000"),
	}); err != nil {
		t.Fatalf("RetireGrant: %v", err)
	}
}

func TestS3EnforcementKMSForwardedGrantsAcrossFlows(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	h.s3CreateBucket(t, "000000000000", "kms-grants")
	keyID, keyARN := h.createKMSKey(t, "")

	userARN, key, secret := h.newS3User(t, "kms-grant-user", allowS3Doc(
		"s3:PutObject", "s3:GetObject", "s3:GetObjectVersion",
	))
	// Grant alone authorizes KMS calls; the user has no kms:* identity policy.
	h.kmsCreateGrant(t, keyID, map[string]any{
		"GranteePrincipal": userARN,
		"Operations":       []any{"GenerateDataKey", "Decrypt"},
	})

	sseHeaders := map[string]string{
		"X-Amz-Server-Side-Encryption":                "aws:kms",
		"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": keyARN,
	}
	putReq := h.signedRequest(t, http.MethodPut, "http://localhost:4566/kms-grants/put", []byte("data"), key, secret, "s3", sseHeaders, nil)
	if _, _, pe := h.execute(t, putReq, []byte("data")); pe != nil {
		t.Fatalf("PutObject grant allow denied: %+v", pe)
	}

	// Browser POST form fields carry the SSE-KMS selection.
	postBody, postType := makeS3PostForm(t, [][2]string{
		{"key", "posted"},
		{"x-amz-server-side-encryption", "aws:kms"},
		{"x-amz-server-side-encryption-aws-kms-key-id", keyARN},
	}, "posted", []byte("posted-data"))
	postReq := h.signedRequest(t, http.MethodPost, "http://localhost:4566/kms-grants", postBody, key, secret, "s3",
		map[string]string{"Content-Type": postType}, nil)
	if _, _, pe := h.execute(t, postReq, postBody); pe != nil {
		t.Fatalf("PostObject grant allow denied: %+v", pe)
	}

	// Seed a KMS-encrypted source object for Get/Head/Copy flows.
	h.s3PutObjectDirect(t, "000000000000", "kms-grants", "src", map[string]any{
		"_server_side_encryption":                "aws:kms",
		"_server_side_encryption_aws_kms_key_id": keyARN,
	})
	getReq := h.signedRequest(t, http.MethodGet, "http://localhost:4566/kms-grants/src", nil, key, secret, "s3", nil, nil)
	if _, _, pe := h.execute(t, getReq, nil); pe != nil {
		t.Fatalf("GetObject grant allow denied: %+v", pe)
	}
	headReq := h.signedRequest(t, http.MethodHead, "http://localhost:4566/kms-grants/src", nil, key, secret, "s3", nil, nil)
	if _, _, pe := h.execute(t, headReq, nil); pe != nil {
		t.Fatalf("HeadObject grant allow denied: %+v", pe)
	}
	copyReq := h.signedRequest(t, http.MethodPut, "http://localhost:4566/kms-grants/copied", nil, key, secret, "s3", map[string]string{
		"X-Amz-Copy-Source":                           "/kms-grants/src",
		"X-Amz-Server-Side-Encryption":                "aws:kms",
		"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": keyARN,
	}, nil)
	if _, _, pe := h.execute(t, copyReq, nil); pe != nil {
		t.Fatalf("CopyObject grant allow denied: %+v", pe)
	}

	// UploadPart decrypts the key bound to the multipart upload.
	createResp, err := h.objectP.CreateMultipartUpload(context.Background(), &model.NormalizedRequest{
		Service: "s3", Action: "CreateMultipartUpload", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{
			"_bucket": "kms-grants", "_key": "mp",
			"_server_side_encryption":                "aws:kms",
			"_server_side_encryption_aws_kms_key_id": keyARN,
		},
	})
	if err != nil {
		t.Fatalf("CreateMultipartUpload: %v", err)
	}
	uploadID, _ := createResp.Data["UploadId"].(string)
	uploadReq := h.signedRequest(t, http.MethodPut,
		"http://localhost:4566/kms-grants/mp?partNumber=1&uploadId="+uploadID,
		[]byte("part-data"), key, secret, "s3", nil, nil)
	if _, _, pe := h.execute(t, uploadReq, []byte("part-data")); pe != nil {
		t.Fatalf("UploadPart grant allow denied: %+v", pe)
	}
}

func TestS3EnforcementKMSGrantConstraintsRetirementAndSemantics(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	h.s3CreateBucket(t, "000000000000", "grant-bucket")
	keyID, keyARN := h.createKMSKey(t, "")
	aliceARN, key, secret := h.newS3User(t, "grant-alice", allowS3Doc("s3:PutObject"))
	otherARN, _, _ := h.newS3User(t, "grant-bob", "")
	putKMS := func(object string) *model.ProviderError {
		req := h.signedRequest(t, http.MethodPut, "http://localhost:4566/grant-bucket/"+object, []byte("data"), key, secret, "s3",
			map[string]string{
				"X-Amz-Server-Side-Encryption":                "aws:kms",
				"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": keyARN,
			}, nil)
		_, _, pe := h.execute(t, req, []byte("data"))
		return pe
	}

	// Grant to another principal does not authorize the caller.
	h.kmsCreateGrant(t, keyID, map[string]any{
		"GranteePrincipal": otherARN,
		"Operations":       []any{"GenerateDataKey"},
	})
	if pe := putKMS("wrong-grantee"); pe == nil || pe.Code != "AccessDenied" ||
		!strings.Contains(pe.Message, "kms:GenerateDataKey") {
		t.Fatalf("wrong-grantee PutObject = %+v", pe)
	}

	// Grant operation mismatch (only Decrypt) does not authorize GenerateDataKey.
	decryptOnlyID, _ := h.kmsCreateGrant(t, keyID, map[string]any{
		"GranteePrincipal": aliceARN,
		"Operations":       []any{"Decrypt"},
	})
	if pe := putKMS("wrong-op"); pe == nil || pe.Code != "AccessDenied" ||
		!strings.Contains(pe.Message, "kms:GenerateDataKey") {
		t.Fatalf("wrong-operation PutObject = %+v", pe)
	}
	h.kmsRetireGrant(t, decryptOnlyID, "")

	// Encryption-context constraint: matching object ARN allows, another object
	// ARN is denied. Grant is also bound to a retiring principal.
	constrainedID, constrainedToken := h.kmsCreateGrant(t, keyID, map[string]any{
		"GranteePrincipal":  aliceARN,
		"RetiringPrincipal": otherARN,
		"Operations":        []any{"GenerateDataKey"},
		"Constraints": map[string]any{
			"EncryptionContextEquals": map[string]any{"aws:s3:arn": "arn:aws:s3:::grant-bucket/allowed"},
		},
	})
	if pe := putKMS("allowed"); pe != nil {
		t.Fatalf("matching constraint PutObject denied: %+v", pe)
	}
	if pe := putKMS("other"); pe == nil || pe.Code != "AccessDenied" ||
		!strings.Contains(pe.Message, "kms:GenerateDataKey") {
		t.Fatalf("mismatched constraint PutObject = %+v", pe)
	}

	// Explicit retirement removes grant authorization immediately.
	h.kmsRetireGrant(t, constrainedID, constrainedToken)
	if pe := putKMS("allowed"); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("retired grant PutObject = %+v", pe)
	}

	// Unconstrained grant is overridden by an explicit key-policy deny.
	h.kmsCreateGrant(t, keyID, map[string]any{
		"GranteePrincipal": aliceARN,
		"Operations":       []any{"GenerateDataKey"},
	})
	if pe := putKMS("key-deny"); pe != nil {
		t.Fatalf("unconstrained grant denied before key policy deny: %+v", pe)
	}
	h.s3SetKeyPolicy(t, keyID, `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"kms:GenerateDataKey","Resource":"*"}]}`)
	pe := putKMS("key-deny")
	if pe == nil || pe.Code != "AccessDenied" || !strings.Contains(pe.Message, "explicit deny in a resource-based policy") {
		t.Fatalf("key policy deny with grant = %+v", pe)
	}
	h.s3SetKeyPolicy(t, keyID, "")
	if pe := putKMS("key-deny"); pe != nil {
		t.Fatalf("grant after clearing key policy deny denied: %+v", pe)
	}

	// Explicit identity deny also wins over the grant.
	h.putUserPolicy(t, "grant-alice", "deny-kms", `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"kms:GenerateDataKey","Resource":"*"}]}`)
	pe = putKMS("identity-deny")
	if pe == nil || pe.Code != "AccessDenied" || !strings.Contains(pe.Message, "explicit deny in an identity-based policy") {
		t.Fatalf("identity deny with grant = %+v", pe)
	}
	h.putUserPolicy(t, "grant-alice", "deny-kms", `{"Version":"2012-10-17","Statement":[]}`)

	// Missing/disabled key errors still take precedence over grant evaluation.
	if pe := putKMS("ok"); pe != nil {
		t.Fatalf("grant with cleared identity deny denied: %+v", pe)
	}
	if _, err := h.keyP.DisableKey(context.Background(), &model.NormalizedRequest{
		Service: "kms", Action: "DisableKey", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{"KeyId": keyID},
	}); err != nil {
		t.Fatalf("DisableKey: %v", err)
	}
	pe = putKMS("disabled")
	if pe == nil || pe.Code != "KMS.DisabledException" || pe.HTTPStatus != 400 {
		t.Fatalf("disabled key with grant = %+v", pe)
	}
	missingARN := "arn:aws:kms:us-east-1:000000000000:key/00000000-0000-0000-0000-000000000000"
	missingReq := h.signedRequest(t, http.MethodPut, "http://localhost:4566/grant-bucket/missing", []byte("data"), key, secret, "s3",
		map[string]string{
			"X-Amz-Server-Side-Encryption":                "aws:kms",
			"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": missingARN,
		}, nil)
	if _, _, pe := h.execute(t, missingReq, []byte("data")); pe == nil || pe.Code != "KMS.NotFoundException" || pe.HTTPStatus != 400 {
		t.Fatalf("missing key with grant provider = %+v", pe)
	}

	// Default-off parity: enforcement disabled means SSE-KMS authorization is a
	// no-op regardless of grants or identity policy.
	off := newEnforcementHarness(t, false, false)
	off.s3CreateBucket(t, "000000000000", "off-bucket")
	_, offKey, offSecret := off.newS3User(t, "off-user", "")
	offReq := off.signedRequest(t, http.MethodPut, "http://localhost:4566/off-bucket/k", []byte("data"), offKey, offSecret, "s3",
		map[string]string{
			"X-Amz-Server-Side-Encryption":                "aws:kms",
			"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": missingARN,
		}, nil)
	if _, _, pe := off.execute(t, offReq, []byte("data")); pe != nil {
		t.Fatalf("flag-off SSE-KMS PUT denied: %+v", pe)
	}
}

func TestS3EnforcementKMSBucketKeyConstraintsAndContextHeader(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	h.s3CreateBucket(t, "000000000000", "bk-grant")
	keyID, keyARN := h.createKMSKey(t, "")
	userARN, key, secret := h.newS3User(t, "bk-user", allowS3Doc("s3:PutObject", "s3:GetObject"))
	h.kmsCreateGrant(t, keyID, map[string]any{
		"GranteePrincipal": userARN,
		"Operations":       []any{"GenerateDataKey", "Decrypt"},
		"Constraints": map[string]any{
			"EncryptionContextEquals": map[string]any{"aws:s3:arn": "arn:aws:s3:::bk-grant"},
		},
	})
	putWith := func(object string, headers map[string]string) *model.ProviderError {
		req := h.signedRequest(t, http.MethodPut, "http://localhost:4566/bk-grant/"+object, []byte("data"), key, secret, "s3", headers, nil)
		_, _, pe := h.execute(t, req, []byte("data"))
		return pe
	}
	sse := map[string]string{
		"X-Amz-Server-Side-Encryption":                "aws:kms",
		"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": keyARN,
	}
	// Without bucket-key context, aws:s3:arn is the object ARN and the grant's
	// bucket-ARN constraint does not match.
	if pe := putWith("plain", sse); pe == nil || pe.Code != "AccessDenied" ||
		!strings.Contains(pe.Message, "kms:GenerateDataKey") {
		t.Fatalf("non-bucket-key PutObject with bucket-ARN grant = %+v", pe)
	}
	// Request header bucket-key-enabled switches the encryption context to the
	// bucket ARN, satisfying both the grant constraint and later Decrypt calls.
	bucketKeyHeaders := map[string]string{
		"X-Amz-Server-Side-Encryption":                    "aws:kms",
		"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id":     keyARN,
		"X-Amz-Server-Side-Encryption-Bucket-Key-Enabled": "true",
	}
	if pe := putWith("bucket-keyed", bucketKeyHeaders); pe != nil {
		t.Fatalf("bucket-key PutObject with bucket-ARN grant denied: %+v", pe)
	}
	getReq := h.signedRequest(t, http.MethodGet, "http://localhost:4566/bk-grant/bucket-keyed", nil, key, secret, "s3", nil, nil)
	if _, _, pe := h.execute(t, getReq, nil); pe != nil {
		t.Fatalf("bucket-key GetObject with bucket-ARN grant denied: %+v", pe)
	}
	headReq := h.signedRequest(t, http.MethodHead, "http://localhost:4566/bk-grant/bucket-keyed", nil, key, secret, "s3", nil, nil)
	if _, _, pe := h.execute(t, headReq, nil); pe != nil {
		t.Fatalf("bucket-key HeadObject with bucket-ARN grant denied: %+v", pe)
	}

	// Bucket default BucketKeyEnabled true produces the same bucket-ARN context
	// without a per-request header.
	defaultBucket := "bk-default"
	h.s3CreateBucket(t, "000000000000", defaultBucket)
	xmlBody := `<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault>` +
		`<SSEAlgorithm>aws:kms</SSEAlgorithm><KMSMasterKeyID>` + keyARN + `</KMSMasterKeyID>` +
		`</ApplyServerSideEncryptionByDefault><BucketKeyEnabled>true</BucketKeyEnabled></Rule></ServerSideEncryptionConfiguration>`
	if _, err := h.objectP.PutBucketEncryption(context.Background(), &model.NormalizedRequest{
		Service: "s3", Action: "PutBucketEncryption", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{"_bucket": defaultBucket, "_body": []byte(xmlBody)},
	}); err != nil {
		t.Fatalf("PutBucketEncryption: %v", err)
	}
	userARN2, key2, secret2 := h.newS3User(t, "bk-default-user", allowS3Doc("s3:PutObject", "s3:GetObject"))
	h.kmsCreateGrant(t, keyID, map[string]any{
		"GranteePrincipal": userARN2,
		"Operations":       []any{"GenerateDataKey", "Decrypt"},
		"Constraints": map[string]any{
			"EncryptionContextEquals": map[string]any{"aws:s3:arn": "arn:aws:s3:::" + defaultBucket},
		},
	})
	defaultPut := h.signedRequest(t, http.MethodPut, "http://localhost:4566/"+defaultBucket+"/obj", []byte("data"), key2, secret2, "s3", nil, nil)
	if _, _, pe := h.execute(t, defaultPut, []byte("data")); pe != nil {
		t.Fatalf("bucket-default BucketKey PutObject denied: %+v", pe)
	}
	defaultGet := h.signedRequest(t, http.MethodGet, "http://localhost:4566/"+defaultBucket+"/obj", nil, key2, secret2, "s3", nil, nil)
	if _, _, pe := h.execute(t, defaultGet, nil); pe != nil {
		t.Fatalf("bucket-default BucketKey GetObject denied: %+v", pe)
	}

	// Extra encryption-context header pairs feed grant constraints beyond
	// aws:s3:arn (Subset matches while the built-in aws:s3:arn remains intact).
	_, ctxKey, ctxSecret := h.newS3User(t, "ctx-user", allowS3Doc("s3:PutObject"))
	ctxUserARN := "arn:aws:iam::000000000000:user/ctx-user"
	h.kmsCreateGrant(t, keyID, map[string]any{
		"GranteePrincipal": ctxUserARN,
		"Operations":       []any{"GenerateDataKey"},
		"Constraints": map[string]any{
			"EncryptionContextSubset": map[string]any{"tenant": "blue"},
		},
	})
	headerCtx := base64.StdEncoding.EncodeToString([]byte(`{"tenant":"blue"}`))
	ctxReq := h.signedRequest(t, http.MethodPut, "http://localhost:4566/bk-grant/ctx-ok", []byte("data"), ctxKey, ctxSecret, "s3", map[string]string{
		"X-Amz-Server-Side-Encryption":                "aws:kms",
		"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": keyARN,
		"X-Amz-Server-Side-Encryption-Context":        headerCtx,
	}, nil)
	if _, _, pe := h.execute(t, ctxReq, []byte("data")); pe != nil {
		t.Fatalf("extra encryption-context header grant denied: %+v", pe)
	}
	noCtxReq := h.signedRequest(t, http.MethodPut, "http://localhost:4566/bk-grant/ctx-missing", []byte("data"), ctxKey, ctxSecret, "s3", map[string]string{
		"X-Amz-Server-Side-Encryption":                "aws:kms",
		"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": keyARN,
	}, nil)
	if _, _, pe := h.execute(t, noCtxReq, []byte("data")); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("missing encryption-context header with subset grant = %+v", pe)
	}
	// An attacker-supplied aws:s3:arn in the header cannot override the
	// built-in object/bucket context.
	evilCtx := base64.StdEncoding.EncodeToString([]byte(`{"aws:s3:arn":"arn:aws:s3:::evil/object","tenant":"blue"}`))
	evilReq := h.signedRequest(t, http.MethodPut, "http://localhost:4566/bk-grant/ctx-evil", []byte("data"), ctxKey, ctxSecret, "s3", map[string]string{
		"X-Amz-Server-Side-Encryption":                "aws:kms",
		"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": keyARN,
		"X-Amz-Server-Side-Encryption-Context":        evilCtx,
	}, nil)
	if _, _, pe := h.execute(t, evilReq, []byte("data")); pe != nil {
		t.Fatalf("header with built-in context override should still match tenant subset: %+v", pe)
	}
}

func TestS3EnforcementKMSEncryptionContextHeaderKeyPolicyCondition(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	h.s3CreateBucket(t, "000000000000", "ctx-cond")
	keyID, keyARN := h.createKMSKey(t, "")
	h.s3SetKeyPolicy(t, keyID, `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"kms:GenerateDataKey","Resource":"*","Condition":{"StringEquals":{"aws:s3:arn":"arn:aws:s3:::ctx-cond/obj","kms:EncryptionContext:tenant":"blue"}}}]}`)
	_, key, secret := h.newS3User(t, "ctx-cond-user", allowS3Doc("s3:PutObject", "kms:GenerateDataKey"))
	put := func(ctxValue string) *model.ProviderError {
		headers := map[string]string{
			"X-Amz-Server-Side-Encryption":                "aws:kms",
			"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": keyARN,
		}
		if ctxValue != "" {
			headers["X-Amz-Server-Side-Encryption-Context"] = base64.StdEncoding.EncodeToString([]byte(ctxValue))
		}
		req := h.signedRequest(t, http.MethodPut, "http://localhost:4566/ctx-cond/obj", []byte("data"), key, secret, "s3", headers, nil)
		_, _, pe := h.execute(t, req, []byte("data"))
		return pe
	}
	if pe := put(`{"tenant":"blue"}`); pe != nil {
		t.Fatalf("matching encryption-context condition denied: %+v", pe)
	}
	if pe := put(`{"tenant":"red"}`); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("mismatched encryption-context condition = %+v", pe)
	}
	if pe := put(""); pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("missing encryption-context condition = %+v", pe)
	}
}

func TestS3EnforcementKMSForwardedCrossAccountDirectGrant(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	h.s3CreateBucket(t, "000000000000", "xacct-bucket")
	keyID, keyARN := h.createKMSKeyInAccount(t, "111111111111")
	userARN, key, secret := h.newS3User(t, "xacct-writer", allowS3Doc("s3:PutObject"))
	h.kmsCreateGrantForAccount(t, "111111111111", keyID, map[string]any{
		"GranteePrincipal": userARN,
		"Operations":       []any{"GenerateDataKey"},
	})
	req := h.signedRequest(t, http.MethodPut, "http://localhost:4566/xacct-bucket/obj", []byte("data"), key, secret, "s3", map[string]string{
		"X-Amz-Server-Side-Encryption":                "aws:kms",
		"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": keyARN,
	}, nil)
	if _, _, pe := h.execute(t, req, []byte("data")); pe != nil {
		t.Fatalf("cross-account direct KMS grant denied: %+v", pe)
	}
}

type failingGrantStore struct {
	keyprovider.KeyStore
	err error
}

func (s *failingGrantStore) ListGrants(ctx context.Context, keyID string) ([]keyprovider.GrantEntry, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.KeyStore.ListGrants(ctx, keyID)
}

func TestS3EnforcementKMSForwardedGrantStoreFailureFailsClosed(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	logs := captureEnforcementLogs(t)
	h.s3CreateBucket(t, "000000000000", "fail-bucket")
	mem := keyprovider.NewMemoryKeyStore()
	failP := keyprovider.New(&failingGrantStore{KeyStore: mem, err: errors.New("grants down")}, nil, []byte("01234567890123456789012345678901"))
	created, err := failP.CreateKey(context.Background(), &model.NormalizedRequest{
		Service: "kms", Action: "CreateKey", Cloud: model.CloudAWS, AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{}, ResourceID: h.adapter.ResourceIDFor("us-east-1", "000000000000"),
	})
	if err != nil {
		t.Fatalf("CreateKey: %v", err)
	}
	meta := created.Data["KeyMetadata"].(map[string]any)
	keyARN, _ := meta["Arn"].(string)
	h.filter.KMSKeys = failP
	_, key, secret := h.newS3User(t, "fail-user", allowS3Doc("s3:PutObject"))
	req := h.signedRequest(t, http.MethodPut, "http://localhost:4566/fail-bucket/obj", []byte("data"), key, secret, "s3", map[string]string{
		"X-Amz-Server-Side-Encryption":                "aws:kms",
		"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": keyARN,
	}, nil)
	_, _, pe := h.execute(t, req, []byte("data"))
	if pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("grant store failure should fail closed: %+v", pe)
	}
	if !strings.Contains(logs.String(), "KMS grant lookup failed") && !strings.Contains(pe.Message, "resource-based policy") {
		t.Fatalf("grant store failure denial/log missing reason: pe=%+v logs=%s", pe, logs.String())
	}
}

func TestS3EnforcementKMSForwardedGrantMultipartCopyAndVersionedGet(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	h.s3CreateBucket(t, "000000000000", "grant-flows")
	h.s3CreateBucket(t, "000000000000", "grant-versioned")
	if _, err := h.objectP.PutBucketVersioning(context.Background(), &model.NormalizedRequest{
		Service: "s3", Action: "PutBucketVersioning", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{
			"_bucket": "grant-versioned",
			"_body":   []byte(`<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`),
		},
	}); err != nil {
		t.Fatalf("PutBucketVersioning: %v", err)
	}
	keyID, keyARN := h.createKMSKey(t, "")
	userARN, key, secret := h.newS3User(t, "grant-flows-user", allowS3Doc(
		"s3:PutObject", "s3:GetObject", "s3:GetObjectVersion",
	))
	// Seed an encrypted source and an SSE-KMS multipart upload.
	h.s3PutObjectDirect(t, "000000000000", "grant-flows", "src", map[string]any{
		"_server_side_encryption":                "aws:kms",
		"_server_side_encryption_aws_kms_key_id": keyARN,
	})
	createResp, err := h.objectP.CreateMultipartUpload(context.Background(), &model.NormalizedRequest{
		Service: "s3", Action: "CreateMultipartUpload", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{
			"_bucket": "grant-flows", "_key": "mp",
			"_server_side_encryption":                "aws:kms",
			"_server_side_encryption_aws_kms_key_id": keyARN,
		},
	})
	if err != nil {
		t.Fatalf("CreateMultipartUpload: %v", err)
	}
	uploadID, _ := createResp.Data["UploadId"].(string)
	putVersion, err := h.objectP.PutObject(context.Background(), &model.NormalizedRequest{
		Service: "s3", Action: "PutObject", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{
			"_bucket": "grant-versioned", "_key": "obj", "_body": []byte("versioned"),
			"_server_side_encryption":                "aws:kms",
			"_server_side_encryption_aws_kms_key_id": keyARN,
		},
	})
	if err != nil {
		t.Fatalf("PutObject versioned: %v", err)
	}
	versionID, _ := putVersion.Data["_version_id"].(string)
	if versionID == "" {
		t.Fatalf("versioned PutObject response lacks version id: %#v", putVersion.Data)
	}
	uploadPartCopy := func() *model.ProviderError {
		req := h.signedRequest(t, http.MethodPut,
			"http://localhost:4566/grant-flows/mp?partNumber=2&uploadId="+uploadID,
			nil, key, secret, "s3", map[string]string{"X-Amz-Copy-Source": "/grant-flows/src"}, nil)
		_, _, pe := h.execute(t, req, nil)
		return pe
	}
	complete := func() *model.ProviderError {
		body := []byte("<CompleteMultipartUpload></CompleteMultipartUpload>")
		req := h.signedRequest(t, http.MethodPost,
			"http://localhost:4566/grant-flows/mp?uploadId="+uploadID,
			body, key, secret, "s3", nil, nil)
		_, _, pe := h.execute(t, req, body)
		return pe
	}
	versionedGet := func() *model.ProviderError {
		req := h.signedRequest(t, http.MethodGet,
			"http://localhost:4566/grant-versioned/obj?versionId="+versionID,
			nil, key, secret, "s3", nil, nil)
		_, _, pe := h.execute(t, req, nil)
		return pe
	}
	// Before the grant, all three require kms:Decrypt and deny.
	if pe := uploadPartCopy(); pe == nil || !strings.Contains(pe.Message, "kms:Decrypt") {
		t.Fatalf("UploadPartCopy without grant = %+v", pe)
	}
	if pe := complete(); pe == nil || !strings.Contains(pe.Message, "kms:Decrypt") {
		t.Fatalf("CompleteMultipartUpload without grant = %+v", pe)
	}
	if pe := versionedGet(); pe == nil || !strings.Contains(pe.Message, "kms:Decrypt") {
		t.Fatalf("versioned GetObject without grant = %+v", pe)
	}
	h.kmsCreateGrant(t, keyID, map[string]any{
		"GranteePrincipal": userARN,
		"Operations":       []any{"Decrypt"},
	})
	if pe := uploadPartCopy(); pe != nil {
		t.Fatalf("UploadPartCopy with grant denied: %+v", pe)
	}
	if pe := complete(); pe != nil {
		t.Fatalf("CompleteMultipartUpload with grant denied: %+v", pe)
	}
	if pe := versionedGet(); pe != nil {
		t.Fatalf("versioned GetObject with grant denied: %+v", pe)
	}
}
