package aws

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/auth"
	"jaiscloud/internal/model"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func (h *enforcementHarness) createKMSKey(t *testing.T, alias string) (keyID, keyARN string) {
	t.Helper()
	ctx := context.Background()
	nr := &model.NormalizedRequest{
		Service: "kms", Cloud: model.CloudAWS,
		AccountID: "000000000000", Region: "us-east-1", Params: map[string]any{},
		ResourceID: arn.ResourceID("us-east-1", "000000000000"),
	}
	resp, err := h.keyP.CreateKey(ctx, nr)
	if err != nil {
		t.Fatalf("CreateKey: %v", err)
	}
	meta, _ := resp.Data["KeyMetadata"].(map[string]any)
	keyID, _ = meta["KeyId"].(string)
	keyARN, _ = meta["Arn"].(string)
	if keyID == "" || keyARN == "" {
		t.Fatalf("CreateKey metadata = %#v", resp.Data)
	}
	if alias != "" {
		aliasNR := &model.NormalizedRequest{
			Service: "kms", Cloud: model.CloudAWS,
			AccountID: "000000000000", Region: "us-east-1",
			Params:     map[string]any{"AliasName": alias, "TargetKeyId": keyID},
			ResourceID: nr.ResourceID,
		}
		if _, err := h.keyP.CreateAlias(ctx, aliasNR); err != nil {
			t.Fatalf("CreateAlias: %v", err)
		}
	}
	return keyID, keyARN
}

func (h *enforcementHarness) createSecret(t *testing.T, name string) string {
	t.Helper()
	nr := &model.NormalizedRequest{
		Service: "secretsmanager", Cloud: model.CloudAWS,
		AccountID: "000000000000", Region: "us-east-1",
		Params:     map[string]any{"Name": name, "SecretString": "s3cr3t-value"},
		ResourceID: arn.ResourceID("us-east-1", "000000000000"),
	}
	resp, err := h.secretP.CreateSecret(context.Background(), nr)
	if err != nil {
		t.Fatalf("CreateSecret: %v", err)
	}
	secretARN, _ := resp.Data["ARN"].(string)
	if secretARN == "" {
		t.Fatalf("CreateSecret response = %#v", resp.Data)
	}
	return secretARN
}

func TestEnforcementRootTestCredentialsBypass(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	verifier := auth.NewVerifier(h.resolver)
	verifier.Now = func() time.Time { return h.now }
	verifier.ExpectedRegion = "us-east-1"
	h.adapter.SetSignatureValidator(verifier)

	form := []byte("Action=ListUsers")
	req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", form, "test", "test", "iam",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
	if _, _, pe := h.execute(t, req, form); pe != nil {
		t.Fatalf("root test/test IAM request denied: %+v", pe)
	}

	req = h.signedRequest(t, http.MethodDelete, "http://localhost:4566/bucket/key", nil, "test", "test", "s3", nil, nil)
	if _, _, pe := h.execute(t, req, nil); pe != nil {
		t.Fatalf("root test/test S3 request denied: %+v", pe)
	}

	// Root stand-in still authenticates: a wrong signature fails before bypass.
	req = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", form, "test", "wrong", "iam",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
	if _, _, pe := h.execute(t, req, form); pe == nil || pe.Code != "SignatureDoesNotMatch" {
		t.Fatalf("root wrong-secret error = %+v", pe)
	}
}

func TestEnforcementAccountRESTJSONDenialEnvelope(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)

	_, deniedKey, deniedSecret := h.createUser(t, "account-denied")
	_, allowedKey, allowedSecret := h.createUser(t, "account-allowed")
	h.putUserPolicy(t, "account-allowed", "allow-account",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"account:ListRegions","Resource":"*"}]}`)

	body := []byte(`{}`)
	denyReq := h.signedRequest(t, http.MethodPost, "http://localhost:4566/listRegions", body, deniedKey, deniedSecret, "account",
		map[string]string{"Content-Type": "application/json"}, []string{"content-length", "content-type"})
	nr, codec, pe := h.execute(t, denyReq, body)
	if pe == nil {
		t.Fatal("expected Account REST-JSON denial")
	}
	status, headers, respBody := encodeErrorResponse(t, h.adapter, nr, codec, pe, nr == nil)
	if status != http.StatusForbidden {
		t.Fatalf("account denial status = %d want 403 body=%s", status, respBody)
	}
	if headers.Get("X-Amzn-Errortype") != "AccessDeniedException" {
		t.Fatalf("X-Amzn-Errortype = %q headers=%v", headers.Get("X-Amzn-Errortype"), headers)
	}
	var parsed map[string]any
	if err := json.Unmarshal(respBody, &parsed); err != nil {
		t.Fatalf("account body %q: %v", respBody, err)
	}
	if parsed["__type"] != "AccessDeniedException" || !strings.Contains(string(respBody), "account:ListRegions") {
		t.Fatalf("account denial body = %s", respBody)
	}

	allowReq := h.signedRequest(t, http.MethodPost, "http://localhost:4566/listRegions", body, allowedKey, allowedSecret, "account",
		map[string]string{"Content-Type": "application/json"}, []string{"content-length", "content-type"})
	if _, _, pe := h.execute(t, allowReq, body); pe != nil {
		t.Fatalf("account allowed request denied: %+v", pe)
	}
}

func TestEnforcementKMSAndSecretResolverExactARN(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)

	// KMS: policy on the exact key ARN; request addresses the key by alias.
	h.createKMSKey(t, "alias/app")
	keyARN := h.kmsKeyARN(t, "alias/app")
	_, kmsKey, kmsSecret := h.createUser(t, "kms-user")
	h.putUserPolicy(t, "kms-user", "allow-kms-decrypt",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"kms:Decrypt","Resource":"`+keyARN+`"}]}`)
	kmsBody := []byte(`{"KeyId":"alias/app"}`)
	kmsReq := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", kmsBody, kmsKey, kmsSecret, "kms",
		map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "TrentService.Decrypt"},
		[]string{"content-length", "content-type", "x-amz-target"})
	if _, _, pe := h.execute(t, kmsReq, kmsBody); pe != nil {
		t.Fatalf("KMS exact-ARN allow via alias denied: %+v", pe)
	}
	denyKMS := h.iamCall(t, "CreatePolicy", map[string]any{
		"PolicyName":     "DenyKMSDecrypt",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"kms:Decrypt","Resource":"` + keyARN + `"}]}`,
	})["Policy"].(map[string]any)["Arn"].(string)
	h.iamCall(t, "AttachUserPolicy", map[string]any{"UserName": "kms-user", "PolicyArn": denyKMS})
	h.putUserPolicy(t, "kms-user", "allow-kms-decrypt",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"kms:Decrypt","Resource":"`+keyARN+`"}]}`)
	kmsReq = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", kmsBody, kmsKey, kmsSecret, "kms",
		map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "TrentService.Decrypt"},
		[]string{"content-length", "content-type", "x-amz-target"})
	nr, codec, pe := h.execute(t, kmsReq, kmsBody)
	if pe == nil {
		t.Fatal("expected KMS explicit deny via alias")
	}
	_, _, respBody := encodeErrorResponse(t, h.adapter, nr, codec, pe, nr == nil)
	if !bytes.Contains(respBody, []byte("with an explicit deny in an identity-based policy: "+denyKMS)) ||
		!bytes.Contains(respBody, []byte("kms:Decrypt ")) {
		t.Fatalf("KMS explicit deny body = %s", respBody)
	}

	// Secrets Manager: policy on the exact secret ARN; request uses the name.
	secretARN := h.createSecret(t, "app/db")
	_, secretKey, secretSecret := h.createUser(t, "secret-user")
	h.putUserPolicy(t, "secret-user", "allow-secret",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"secretsmanager:GetSecretValue","Resource":"`+secretARN+`"}]}`)
	secretBody := []byte(`{"SecretId":"app/db"}`)
	secretReq := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", secretBody, secretKey, secretSecret, "secretsmanager",
		map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "secretsmanager.GetSecretValue"},
		[]string{"content-length", "content-type", "x-amz-target"})
	if _, _, pe := h.execute(t, secretReq, secretBody); pe != nil {
		t.Fatalf("Secrets Manager exact-ARN allow via name denied: %+v", pe)
	}
	denySecret := h.iamCall(t, "CreatePolicy", map[string]any{
		"PolicyName":     "DenySecretRead",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"secretsmanager:GetSecretValue","Resource":"` + secretARN + `"}]}`,
	})["Policy"].(map[string]any)["Arn"].(string)
	h.iamCall(t, "AttachUserPolicy", map[string]any{"UserName": "secret-user", "PolicyArn": denySecret})
	secretReq = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", secretBody, secretKey, secretSecret, "secretsmanager",
		map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "secretsmanager.GetSecretValue"},
		[]string{"content-length", "content-type", "x-amz-target"})
	nr, codec, pe = h.execute(t, secretReq, secretBody)
	if pe == nil {
		t.Fatal("expected Secrets Manager explicit deny via name")
	}
	_, _, respBody = encodeErrorResponse(t, h.adapter, nr, codec, pe, nr == nil)
	if !bytes.Contains(respBody, []byte("with an explicit deny in an identity-based policy: "+denySecret)) ||
		!bytes.Contains(respBody, []byte("secretsmanager:GetSecretValue")) {
		t.Fatalf("secret explicit deny body = %s", respBody)
	}
}

func (h *enforcementHarness) kmsKeyARN(t *testing.T, alias string) string {
	t.Helper()
	resolved, err := h.keyP.ResolveKeyARN(context.Background(), "000000000000", "us-east-1", alias)
	if err != nil {
		t.Fatalf("ResolveKeyARN(%s): %v", alias, err)
	}
	return resolved
}

func TestEnforcementS3PostHonorsAuthorizationHeader(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	_, key, secret := h.createUser(t, "post-user")
	// Multipart POST with an Authorization header and no form credential. The
	// header credential must be authorized (and denied for a user with no policy).
	req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/bucket", nil, key, secret, "s3",
		map[string]string{"Content-Type": "multipart/form-data; boundary=testboundary"}, []string{"content-type"})
	nr := &model.NormalizedRequest{
		Service: "s3", Action: "PostObject",
		Params: map[string]any{"_bucket": "bucket", "_key": "key"},
		Raw:    req,
	}
	pe := h.adapter.AuthorizeRequest(req, nil, nr)
	if pe == nil || pe.Code != "AccessDenied" {
		t.Fatalf("multipart POST with Authorization header result = %+v, want AccessDenied", pe)
	}
}

func TestEnforcementDenialMetricsRecorded(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	_, key, secret := h.createUser(t, "metric-user")
	req := h.signedRequest(t, http.MethodDelete, "http://localhost:4566/bucket/key", nil, key, secret, "s3", nil, nil)
	if _, _, pe := h.execute(t, req, nil); pe == nil {
		t.Fatal("expected policy denial")
	}
	form := []byte("Action=ListUsers")
	req = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", form, "AKIAUNKNOWNMETRIC001", "whatever", "iam",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
	if _, _, pe := h.execute(t, req, form); pe == nil {
		t.Fatal("expected unknown credential denial")
	}

	soft := newEnforcementHarness(t, true, true)
	captureEnforcementLogs(t)
	_, softKey, softSecret := soft.createUser(t, "soft-metric-user")
	req = soft.signedRequest(t, http.MethodDelete, "http://localhost:4566/bucket/key", nil, softKey, softSecret, "s3", nil, nil)
	if _, _, pe := soft.execute(t, req, nil); pe != nil {
		t.Fatalf("soft mode denied request: %+v", pe)
	}

	rec := httptest.NewRecorder()
	promhttp.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		`service="s3"`, `action="DeleteObject"`, `reason="implicitDeny"`, `phase="authz"`, `soft="false"`,
		`service="iam"`, `action="ListUsers"`, `reason="unknown_access_key"`, `phase="authn"`,
		`action="DeleteObject"`, `reason="implicitDeny"`, `phase="authz"`, `soft="true"`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("adapter denial metrics missing %q", want)
		}
	}
}
