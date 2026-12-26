package aws

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"jaiscloud/internal/aws/auth"
	"jaiscloud/internal/aws/authz"
	cloudwatchprovider "jaiscloud/internal/aws/provider/cloudwatch"
	kinesisprovider "jaiscloud/internal/aws/provider/kinesis"
	functionprovider "jaiscloud/internal/aws/provider/lambda"
	kinesisstore "jaiscloud/internal/aws/store/kinesis"
	stsprovider "jaiscloud/internal/aws/sts"
	"jaiscloud/internal/model"
)

func (h *enforcementHarness) createUserWithPolicy(t *testing.T, name, doc string) (userARN, key, secret string) {
	t.Helper()
	userARN, key, secret = h.createUser(t, name)
	h.putUserPolicy(t, name, "policy", doc)
	return
}

func kmsEncryptBody(keyID, plaintext string, encCtx map[string]any) []byte {
	body := map[string]any{"KeyId": keyID, "Plaintext": base64.StdEncoding.EncodeToString([]byte(plaintext))}
	if encCtx != nil {
		body["EncryptionContext"] = encCtx
	}
	raw, _ := json.Marshal(body)
	return raw
}

func (h *enforcementHarness) kmsRequest(t *testing.T, key, secret, target string, body []byte) (*http.Request, []byte) {
	t.Helper()
	req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", body, key, secret, "kms",
		map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "TrentService." + target},
		[]string{"content-length", "content-type", "x-amz-target"})
	return req, body
}

func TestEnforcementIAMSelfManagementAndGroupPolicies(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)

	userARN, key, secret := h.createUserWithPolicy(t, "self-limited",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:GetUser","Resource":"`+`arn:aws:iam::000000000000:user/self-limited`+`"}]}`)
	// Allowed get on own user.
	body := []byte("Action=GetUser&UserName=self-limited&Version=2010-05-08")
	req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", body, key, secret, "iam",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
	if _, _, pe := h.execute(t, req, body); pe != nil {
		t.Fatalf("own GetUser should be allowed for %s: %+v", userARN, pe)
	}
	// Denied delete of own user (self-management).
	body = []byte("Action=DeleteUser&UserName=self-limited&Version=2010-05-08")
	req = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", body, key, secret, "iam",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
	nr, codec, pe := h.execute(t, req, body)
	if pe == nil {
		t.Fatal("expected IAM self-delete denial")
	}
	_, _, respBody := encodeErrorResponse(t, h.adapter, nr, codec, pe, nr == nil)
	if !strings.Contains(string(respBody), "iam:DeleteUser") || !strings.Contains(string(respBody), "AccessDenied") {
		t.Fatalf("IAM self-delete denial = %s", respBody)
	}

	// Group inline policy contributes to a member's effective permissions.
	h.iamCall(t, "CreateGroup", map[string]any{"GroupName": "devs"})
	h.iamCall(t, "PutGroupPolicy", map[string]any{
		"GroupName": "devs", "PolicyName": "invoke",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"lambda:InvokeFunction","Resource":"*"}]}`,
	})
	h.iamCall(t, "CreateUser", map[string]any{"UserName": "member"})
	keyResp := h.iamCall(t, "CreateAccessKey", map[string]any{"UserName": "member"})["AccessKey"].(map[string]any)
	memberKey, memberSecret := keyResp["AccessKeyId"].(string), keyResp["SecretAccessKey"].(string)
	h.iamCall(t, "AddUserToGroup", map[string]any{"GroupName": "devs", "UserName": "member"})
	invokeBody := []byte(`{"Payload":"{}"}`)
	req = h.signedRequest(t, http.MethodPost, "http://localhost:4566/2015-03-31/functions/fn/invocations", invokeBody, memberKey, memberSecret, "lambda",
		map[string]string{"Content-Type": "application/json"}, []string{"content-length", "content-type"})
	if _, _, pe := h.execute(t, req, invokeBody); pe != nil {
		t.Fatalf("group policy should allow InvokeFunction: %+v", pe)
	}
}

func TestEnforcementKMSKeyPolicyGrantsAndContext(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)

	ctx := context.Background()
	keyNR := &model.NormalizedRequest{Service: "kms", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{}, ResourceID: h.adapter.ResourceIDFor("us-east-1", "000000000000")}
	created, err := h.keyP.CreateKey(ctx, keyNR)
	if err != nil {
		t.Fatal(err)
	}
	meta := created.Data["KeyMetadata"].(map[string]any)
	keyID, keyARN := meta["KeyId"].(string), meta["Arn"].(string)
	putPolicy := func(policy string) {
		_, err := h.keyP.PutKeyPolicy(ctx, &model.NormalizedRequest{Service: "kms", AccountID: "000000000000", Region: "us-east-1",
			Params:     map[string]any{"KeyId": keyID, "PolicyName": "default", "Policy": policy},
			ResourceID: h.adapter.ResourceIDFor("us-east-1", "000000000000")})
		if err != nil {
			t.Fatal(err)
		}
	}
	_, userKey, userSecret := h.createUserWithPolicy(t, "kms-user",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"kms:Encrypt","Resource":"`+keyARN+`"}]}`)

	// Identity allow works with the default key policy.
	req, body := h.kmsRequest(t, userKey, userSecret, "Encrypt", kmsEncryptBody(keyID, "hello", nil))
	if _, _, pe := h.execute(t, req, body); pe != nil {
		t.Fatalf("default key policy encrypt denied: %+v", pe)
	}
	// Explicit key policy deny wins over identity allow.
	putPolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"kms:Encrypt","Resource":"*"}]}`)
	req, body = h.kmsRequest(t, userKey, userSecret, "Encrypt", kmsEncryptBody(keyID, "hello", nil))
	nr, codec, pe := h.execute(t, req, body)
	if pe == nil {
		t.Fatal("expected key-policy explicit deny")
	}
	_, _, respBody := encodeErrorResponse(t, h.adapter, nr, codec, pe, nr == nil)
	if !strings.Contains(string(respBody), "explicit deny") || !strings.Contains(string(respBody), "kms:Encrypt") {
		t.Fatalf("key-policy deny body = %s", respBody)
	}
	// Key policy allow naming another user does not allow this caller.
	putPolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:user/other"},"Action":"kms:*","Resource":"*"}]}`)
	req, body = h.kmsRequest(t, userKey, userSecret, "Encrypt", kmsEncryptBody(keyID, "hello", nil))
	if _, _, pe := h.execute(t, req, body); pe == nil {
		t.Fatal("key policy not naming caller should deny")
	}

	// Grant authorization with encryption-context constraints.
	_, bobKey, bobSecret := h.createUser(t, "bob")
	bobARN := "arn:aws:iam::000000000000:user/bob"
	_, err = h.keyP.CreateGrant(ctx, &model.NormalizedRequest{Service: "kms", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{
			"KeyId": keyID, "GranteePrincipal": bobARN, "Operations": []any{"Encrypt"},
			"Constraints": map[string]any{"EncryptionContextEquals": map[string]any{"env": "prod"}},
		},
		ResourceID: h.adapter.ResourceIDFor("us-east-1", "000000000000")})
	if err != nil {
		t.Fatal(err)
	}
	// Put a key policy that denies nobody (root/account default style) so grant matters.
	putPolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:root"},"Action":"kms:*","Resource":"*"}]}`)
	req, body = h.kmsRequest(t, bobKey, bobSecret, "Encrypt", kmsEncryptBody(keyID, "hello", map[string]any{"env": "prod"}))
	if _, _, pe := h.execute(t, req, body); pe != nil {
		t.Fatalf("grant with matching encryption context denied: %+v", pe)
	}
	req, body = h.kmsRequest(t, bobKey, bobSecret, "Encrypt", kmsEncryptBody(keyID, "hello", map[string]any{"env": "dev"}))
	if _, _, pe := h.execute(t, req, body); pe == nil {
		t.Fatal("grant with mismatched encryption context should deny")
	}

	// Encryption-context condition key in an identity policy.
	putPolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"kms:Encrypt","Resource":"*"}]}`)
	_, condKey, condSecret := h.createUserWithPolicy(t, "cond-user",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"kms:Encrypt","Resource":"`+keyARN+`","Condition":{"StringEquals":{"kms:EncryptionContext:env":"prod"}}}]}`)
	// Delegate to account IAM policies via the key policy root principal.
	putPolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:root"},"Action":"kms:*","Resource":"*"}]}`)
	req, body = h.kmsRequest(t, condKey, condSecret, "Encrypt", kmsEncryptBody(keyID, "hello", map[string]any{"env": "prod"}))
	if _, _, pe := h.execute(t, req, body); pe != nil {
		t.Fatalf("KMS encryption-context allow denied: %+v", pe)
	}
	req, body = h.kmsRequest(t, condKey, condSecret, "Encrypt", kmsEncryptBody(keyID, "hello", map[string]any{"env": "dev"}))
	if _, _, pe := h.execute(t, req, body); pe == nil {
		t.Fatal("KMS encryption-context mismatch should deny")
	}

	// ViaService condition via service-principal context.
	putPolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:root"},"Action":"kms:*","Resource":"*"}]}`)
	_, viaKey, _ := h.createUserWithPolicy(t, "via-user",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"kms:Encrypt","Resource":"`+keyARN+`","Condition":{"StringEquals":{"kms:ViaService":"s3.amazonaws.com"}}}]}`)
	cred, rerr := h.resolver.Resolve(context.Background(), viaKey, "")
	if rerr != nil {
		t.Fatal(rerr)
	}
	principal := auth.PrincipalFromCredential(&cred)
	viaReq := authz.Request{Service: "kms", Action: "Encrypt", Region: "us-east-1", AccountID: "000000000000",
		Params: map[string]any{"KeyId": keyID}, ServicePrincipal: "s3.amazonaws.com", ViaAWSService: true}
	res := h.filter.Authorize(context.Background(), authz.FilterInput{Request: viaReq, Principal: principal})
	if !res.Allowed {
		t.Fatalf("ViaService allow denied: %+v", res)
	}
	viaReq.ServicePrincipal = ""
	viaReq.ViaAWSService = false
	res = h.filter.Authorize(context.Background(), authz.FilterInput{Request: viaReq, Principal: principal})
	if res.Allowed {
		t.Fatalf("ViaService mismatch should deny: %+v", res)
	}

	// Decrypt that names only a ciphertext blob resolves the key ARN.
	_, decKey, decSecret := h.createUserWithPolicy(t, "dec-user",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"kms:Decrypt","Resource":"`+keyARN+`"}]}`)
	encResp, err := h.keyP.Encrypt(ctx, &model.NormalizedRequest{Service: "kms", AccountID: "000000000000", Region: "us-east-1",
		Params:     map[string]any{"KeyId": keyID, "Plaintext": base64.StdEncoding.EncodeToString([]byte("hi"))},
		ResourceID: h.adapter.ResourceIDFor("us-east-1", "000000000000")})
	if err != nil {
		t.Fatal(err)
	}
	ct := encResp.Data["CiphertextBlob"].(string)
	decBody, _ := json.Marshal(map[string]any{"CiphertextBlob": ct})
	req, body = h.kmsRequest(t, decKey, decSecret, "Decrypt", decBody)
	if _, _, pe := h.execute(t, req, body); pe != nil {
		t.Fatalf("Decrypt via ciphertext key resolution denied: %+v", pe)
	}
}

func TestEnforcementLambdaPassRoleAndReturnedOnlyIfTags(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)

	// Fake function role lookup for UpdateFunctionConfiguration change detection.
	fakeRoles := &stubLambdaRoleLookup{roles: map[string]string{"fn": "arn:aws:iam::000000000000:role/old-role"}}
	h.filter.PassRole.FunctionRoleLookup = fakeRoles

	roleARN := "arn:aws:iam::000000000000:role/lambda-exec"
	oldRole := "arn:aws:iam::000000000000:role/old-role"
	_, key, secret := h.createUserWithPolicy(t, "lambda-deployer",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"lambda:CreateFunction","Resource":"*"},`+
			`{"Effect":"Allow","Action":"lambda:UpdateFunctionConfiguration","Resource":"*"},`+
			`{"Effect":"Allow","Action":"iam:PassRole","Resource":"`+roleARN+`","Condition":{"StringEquals":{"iam:PassedToService":"lambda.amazonaws.com"}}}]}`)

	// CreateFunction with PassRole allowed.
	createBody := []byte(`{"FunctionName":"fn","Role":"` + roleARN + `","Runtime":"provided","Handler":"x"}`)
	req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/2015-03-31/functions", createBody, key, secret, "lambda",
		map[string]string{"Content-Type": "application/json"}, []string{"content-length", "content-type"})
	if _, _, pe := h.execute(t, req, createBody); pe != nil {
		t.Fatalf("CreateFunction PassRole allow denied: %+v", pe)
	}
	// Update with unchanged role does not re-check PassRole (and old-role is not granted).
	updateBody := []byte(`{"Role":"` + oldRole + `"}`)
	req = h.signedRequest(t, http.MethodPut, "http://localhost:4566/2015-03-31/functions/fn/configuration", updateBody, key, secret, "lambda",
		map[string]string{"Content-Type": "application/json"}, []string{"content-length", "content-type"})
	if _, _, pe := h.execute(t, req, updateBody); pe != nil {
		t.Fatalf("unchanged role update should not require PassRole: %+v", pe)
	}
	// Changing to a role not granted PassRole denies.
	otherRole := "arn:aws:iam::000000000000:role/other-role"
	updateBody = []byte(`{"Role":"` + otherRole + `"}`)
	req = h.signedRequest(t, http.MethodPut, "http://localhost:4566/2015-03-31/functions/fn/configuration", updateBody, key, secret, "lambda",
		map[string]string{"Content-Type": "application/json"}, []string{"content-length", "content-type"})
	nr, codec, pe := h.execute(t, req, updateBody)
	if pe == nil {
		t.Fatal("changing role without PassRole should deny")
	}
	_, _, respBody := encodeErrorResponse(t, h.adapter, nr, codec, pe, nr == nil)
	if !strings.Contains(string(respBody), "iam:PassRole") {
		t.Fatalf("expected iam:PassRole denial body: %s", respBody)
	}

	// returnedOnlyIf: GetFunction Tags requires lambda:ListTags.
	funcP := functionprovider.New(h.rs)
	createNR := &model.NormalizedRequest{Service: "lambda", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{"FunctionName": "fn", "Runtime": "provided", "Role": oldRole, "Handler": "x",
			"Code": map[string]any{"ZipFile": base64.StdEncoding.EncodeToString([]byte("zip"))},
			"Tags": map[string]any{"env": "prod"}},
		ResourceID: h.adapter.ResourceIDFor("us-east-1", "000000000000")}
	if _, err := funcP.CreateFunction(context.Background(), createNR); err != nil {
		t.Fatal(err)
	}
	_, getKey, getSecret := h.createUserWithPolicy(t, "fn-reader",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["lambda:GetFunction","lambda:GetFunctionConfiguration"],"Resource":"*"}]}`)
	getReq := h.signedRequest(t, http.MethodGet, "http://localhost:4566/2015-03-31/functions/fn", nil, getKey, getSecret, "lambda",
		nil, nil)
	getNR, _, pe := h.execute(t, getReq, nil)
	if pe != nil {
		t.Fatalf("GetFunction denied: %+v", pe)
	}
	resp, err := funcP.GetFunction(context.Background(), getNR)
	if err != nil {
		t.Fatal(err)
	}
	if _, has := resp.Data["Tags"]; has {
		t.Fatalf("GetFunction tags returned without lambda:ListTags: %#v", resp.Data)
	}
	configReq := h.signedRequest(t, http.MethodGet, "http://localhost:4566/2015-03-31/functions/fn/configuration", nil, getKey, getSecret, "lambda", nil, nil)
	configNR, _, pe := h.execute(t, configReq, nil)
	if pe != nil {
		t.Fatalf("GetFunctionConfiguration denied: %+v", pe)
	}
	cfgResp, err := funcP.GetFunctionConfiguration(context.Background(), configNR)
	if err != nil {
		t.Fatal(err)
	}
	if _, has := cfgResp.Data["Tags"]; has {
		t.Fatalf("GetFunctionConfiguration tags returned without lambda:ListTags: %#v", cfgResp.Data)
	}
	// Grant ListTags and verify tags are returned by both configuration reads.
	h.putUserPolicy(t, "fn-reader", "tags", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"lambda:ListTags","Resource":"*"}]}`)
	getNR, _, pe = h.execute(t, getReq, nil)
	if pe != nil {
		t.Fatalf("GetFunction denied: %+v", pe)
	}
	resp, err = funcP.GetFunction(context.Background(), getNR)
	if err != nil {
		t.Fatal(err)
	}
	if _, has := resp.Data["Tags"]; !has {
		t.Fatalf("GetFunction tags missing with lambda:ListTags: %#v", resp.Data)
	}
	configNR, _, pe = h.execute(t, configReq, nil)
	if pe != nil {
		t.Fatalf("GetFunctionConfiguration denied: %+v", pe)
	}
	cfgResp, err = funcP.GetFunctionConfiguration(context.Background(), configNR)
	if err != nil {
		t.Fatal(err)
	}
	if _, has := cfgResp.Data["Tags"]; !has {
		t.Fatalf("GetFunctionConfiguration tags missing with lambda:ListTags: %#v", cfgResp.Data)
	}
	// Explicit deny in a policy wins over the allow for the returned-only field.
	denyDoc := `{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Action":["lambda:GetFunction","lambda:GetFunctionConfiguration","lambda:ListTags"],"Resource":"*"},` +
		`{"Effect":"Deny","Action":"lambda:ListTags","Resource":"*"}]}`
	h.putUserPolicy(t, "fn-reader", "tags", denyDoc)
	getNR, _, pe = h.execute(t, getReq, nil)
	if pe != nil {
		t.Fatalf("GetFunction explicit ListTags deny denied whole request: %+v", pe)
	}
	resp, err = funcP.GetFunction(context.Background(), getNR)
	if err != nil {
		t.Fatal(err)
	}
	if _, has := resp.Data["Tags"]; has {
		t.Fatalf("GetFunction tags returned despite explicit ListTags deny: %#v", resp.Data)
	}
	if cfgMap, _ := resp.Data["Configuration"].(map[string]any); cfgMap != nil {
		if _, has := cfgMap["Tags"]; has {
			t.Fatalf("GetFunction Configuration.Tags returned despite explicit ListTags deny: %#v", cfgMap)
		}
	}
	configNR, _, pe = h.execute(t, configReq, nil)
	if pe != nil {
		t.Fatalf("GetFunctionConfiguration explicit ListTags deny denied whole request: %+v", pe)
	}
	cfgResp, err = funcP.GetFunctionConfiguration(context.Background(), configNR)
	if err != nil {
		t.Fatal(err)
	}
	if _, has := cfgResp.Data["Tags"]; has {
		t.Fatalf("GetFunctionConfiguration tags returned despite explicit ListTags deny: %#v", cfgResp.Data)
	}
}

type stubLambdaRoleLookup struct{ roles map[string]string }

func (s *stubLambdaRoleLookup) FunctionRole(_ context.Context, _, _, identifier string) (string, bool, error) {
	if role, ok := s.roles[identifier]; ok {
		return role, true, nil
	}
	return "", false, nil
}

func TestEnforcementControlServiceResourcesAndPassRole(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)

	// Logs stream scoping.
	_, logsKey, logsSecret := h.createUserWithPolicy(t, "logs-writer",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"logs:PutLogEvents","Resource":"arn:aws:logs:us-east-1:000000000000:log-group:app:log-stream:s1"}]}`)
	logsBody := []byte(`{"logGroupName":"app","logStreamName":"s1","logEvents":[{"timestamp":1,"message":"m"}]}`)
	req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", logsBody, logsKey, logsSecret, "logs",
		map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "Logs_20140328.PutLogEvents"},
		[]string{"content-length", "content-type", "x-amz-target"})
	if _, _, pe := h.execute(t, req, logsBody); pe != nil {
		t.Fatalf("logs stream allow denied: %+v", pe)
	}
	denyBody := []byte(`{"logGroupName":"app","logStreamName":"s2","logEvents":[{"timestamp":1,"message":"m"}]}`)
	req = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", denyBody, logsKey, logsSecret, "logs",
		map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "Logs_20140328.PutLogEvents"},
		[]string{"content-length", "content-type", "x-amz-target"})
	if _, _, pe := h.execute(t, req, denyBody); pe == nil {
		t.Fatal("logs other stream should deny")
	}

	// CloudWatch alarm scoping (Query protocol).
	_, cwKey, cwSecret := h.createUserWithPolicy(t, "cw-ops",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"cloudwatch:PutMetricAlarm","Resource":"arn:aws:cloudwatch:us-east-1:000000000000:alarm:high"}]}`)
	cwBody := []byte("Action=PutMetricAlarm&AlarmName=high&Version=2010-08-01")
	req = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", cwBody, cwKey, cwSecret, "monitoring",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
	if _, _, pe := h.execute(t, req, cwBody); pe != nil {
		t.Fatalf("cloudwatch alarm allow denied: %+v", pe)
	}
	cwBody = []byte("Action=PutMetricAlarm&AlarmName=other&Version=2010-08-01")
	req = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", cwBody, cwKey, cwSecret, "monitoring",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
	if _, _, pe := h.execute(t, req, cwBody); pe == nil {
		t.Fatal("cloudwatch other alarm should deny")
	}

	// EventBridge rule scoping + PassRole.
	_, ebKey, ebSecret := h.createUserWithPolicy(t, "eb-deployer",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"events:PutRule","Resource":"arn:aws:events:us-east-1:000000000000:rule/nightly"}]}`)
	ebBody := []byte(`{"Name":"nightly"}`)
	req = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", ebBody, ebKey, ebSecret, "events",
		map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "AWSEvents.PutRule"},
		[]string{"content-length", "content-type", "x-amz-target"})
	if _, _, pe := h.execute(t, req, ebBody); pe != nil {
		t.Fatalf("eventbridge PutRule allow denied: %+v", pe)
	}
	roleARN := "arn:aws:iam::000000000000:role/eb-role"
	ebRoleBody := []byte(`{"Name":"nightly","RoleArn":"` + roleARN + `"}`)
	req = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", ebRoleBody, ebKey, ebSecret, "events",
		map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "AWSEvents.PutRule"},
		[]string{"content-length", "content-type", "x-amz-target"})
	nr, codec, pe := h.execute(t, req, ebRoleBody)
	if pe == nil {
		t.Fatal("eventbridge PutRule with role without PassRole should deny")
	}
	_, _, respBody := encodeErrorResponse(t, h.adapter, nr, codec, pe, nr == nil)
	if !strings.Contains(string(respBody), "iam:PassRole") {
		t.Fatalf("eventbridge PassRole denial = %s", respBody)
	}
	h.putUserPolicy(t, "eb-deployer", "pass", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:PassRole","Resource":"`+roleARN+`","Condition":{"StringEquals":{"iam:PassedToService":"events.amazonaws.com"}}}]}`)
	req = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", ebRoleBody, ebKey, ebSecret, "events",
		map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "AWSEvents.PutRule"},
		[]string{"content-length", "content-type", "x-amz-target"})
	if _, _, pe := h.execute(t, req, ebRoleBody); pe != nil {
		t.Fatalf("eventbridge PassRole allow denied: %+v", pe)
	}

	// Step Functions version/alias state machine scoping + PassRole.
	_, sfnKey, sfnSecret := h.createUserWithPolicy(t, "sfn-deployer",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["states:StartExecution","states:CreateStateMachine"],"Resource":"arn:aws:states:us-east-1:000000000000:stateMachine:wf"}]}`)
	sfnBody := []byte(`{"stateMachineArn":"arn:aws:states:us-east-1:000000000000:stateMachine:wf:prod","name":"run1"}`)
	req = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", sfnBody, sfnKey, sfnSecret, "states",
		map[string]string{"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "AWSStepFunctions.StartExecution"},
		[]string{"content-length", "content-type", "x-amz-target"})
	if _, _, pe := h.execute(t, req, sfnBody); pe != nil {
		t.Fatalf("states alias start allow denied: %+v", pe)
	}
	sfnOther := []byte(`{"stateMachineArn":"arn:aws:states:us-east-1:000000000000:stateMachine:other"}`)
	req = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", sfnOther, sfnKey, sfnSecret, "states",
		map[string]string{"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "AWSStepFunctions.StartExecution"},
		[]string{"content-length", "content-type", "x-amz-target"})
	if _, _, pe := h.execute(t, req, sfnOther); pe == nil {
		t.Fatal("states other state machine should deny")
	}
	sfnCreate := []byte(`{"name":"wf2","roleArn":"` + roleARN + `","definition":"{}"}`)
	req = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", sfnCreate, sfnKey, sfnSecret, "states",
		map[string]string{"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": "AWSStepFunctions.CreateStateMachine"},
		[]string{"content-length", "content-type", "x-amz-target"})
	if _, _, pe := h.execute(t, req, sfnCreate); pe == nil {
		t.Fatal("states CreateStateMachine with role should deny without PassRole")
	}
}

func TestEnforcementSTSTrustAndSessionTargetCalls(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	ctx := context.Background()

	roleARN := "arn:aws:iam::000000000000:role/app-role"
	h.iamCall(t, "CreateRole", map[string]any{
		"RoleName":                 "app-role",
		"AssumeRolePolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:root"},"Action":["sts:AssumeRole","sts:TagSession","sts:SetSourceIdentity"]}]}`,
	})
	h.iamCall(t, "PutRolePolicy", map[string]any{
		"RoleName": "app-role", "PolicyName": "invoke",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"lambda:InvokeFunction","Resource":"*"}]}`,
	})
	_, callerKey, callerSecret := h.createUserWithPolicy(t, "caller",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sts:AssumeRole","Resource":"`+roleARN+`"}]}`)

	stsP := stsprovider.New(h.sessions)
	stsP.SetCallerResolver(h.resolver)
	stsP.SetTrustPolicyResolver(h.iam)
	stsP.SetEnforceTrustPolicies(true)
	stsRoutes := stsP.Routes()

	assume := func(extra string) (*http.Request, []byte) {
		body := []byte("Action=AssumeRole&RoleArn=" + roleARN + "&RoleSessionName=target" + extra + "&Version=2011-06-15")
		req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", body, callerKey, callerSecret, "sts",
			map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
		return req, body
	}

	// Caller identity policy must also grant conditional TagSession/SetSourceIdentity.
	req, body := assume("&SourceIdentity=alice")
	nr, codec, pe := h.execute(t, req, body)
	if pe == nil {
		t.Fatal("AssumeRole with SourceIdentity without sts:SetSourceIdentity should deny")
	}
	_, _, respBody := encodeErrorResponse(t, h.adapter, nr, codec, pe, nr == nil)
	if !strings.Contains(string(respBody), "sts:SetSourceIdentity") {
		t.Fatalf("SetSourceIdentity denial body = %s", respBody)
	}
	req, body = assume("&Tags.member.1.Key=env&Tags.member.1.Value=prod")
	nr, codec, pe = h.execute(t, req, body)
	if pe == nil {
		t.Fatal("AssumeRole with tags without sts:TagSession should deny")
	}
	_, _, respBody = encodeErrorResponse(t, h.adapter, nr, codec, pe, nr == nil)
	if !strings.Contains(string(respBody), "sts:TagSession") {
		t.Fatalf("TagSession denial body = %s", respBody)
	}

	// Plain AssumeRole mints a session; trust policy is enforced by the STS handler.
	req, body = assume("")
	nr, _, pe = h.execute(t, req, body)
	if pe != nil {
		t.Fatalf("AssumeRole filter denied: %+v", pe)
	}
	assumeResp, err := stsRoutes["STS.AssumeRole"](ctx, nr)
	if err != nil {
		t.Fatalf("AssumeRole handler: %v", err)
	}
	creds := assumeResp.Data["Credentials"].(map[string]any)
	sessionKey := creds["AccessKeyId"].(string)
	sessionSecret := creds["SecretAccessKey"].(string)
	sessionToken := creds["SessionToken"].(string)

	// Target call with the STS session credential is allowed by the role policy.
	invoke := []byte(`{}`)
	invokeReq := h.signedRequest(t, http.MethodPost, "http://localhost:4566/2015-03-31/functions/fn/invocations", invoke, sessionKey, sessionSecret, "lambda",
		map[string]string{"Content-Type": "application/json", "X-Amz-Security-Token": sessionToken},
		[]string{"content-length", "content-type"})
	if _, _, pe := h.execute(t, invokeReq, invoke); pe != nil {
		t.Fatalf("STS session target call allowed by role policy denied: %+v", pe)
	}
	// GetCallerIdentity is permissionless with a valid session credential.
	identBody := []byte("Action=GetCallerIdentity&Version=2011-06-15")
	identReq := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", identBody, sessionKey, sessionSecret, "sts",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded", "X-Amz-Security-Token": sessionToken},
		[]string{"content-length", "content-type"})
	if _, _, pe := h.execute(t, identReq, identBody); pe != nil {
		t.Fatalf("GetCallerIdentity with session denied: %+v", pe)
	}

	// Session policy restricts the target call.
	policy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`
	encodedPolicy := url.QueryEscape(policy)
	req, body = assume("&Policy=" + encodedPolicy)
	nr, _, pe = h.execute(t, req, body)
	if pe != nil {
		t.Fatalf("AssumeRole with session policy filter denied: %+v", pe)
	}
	// Identity policy allow sts:AssumeRole is on caller; session policy is request field.
	assumeResp, err = stsRoutes["STS.AssumeRole"](ctx, nr)
	if err != nil {
		t.Fatalf("AssumeRole with policy: %v", err)
	}
	creds = assumeResp.Data["Credentials"].(map[string]any)
	restrictedKey, restrictedSecret, restrictedToken := creds["AccessKeyId"].(string), creds["SecretAccessKey"].(string), creds["SessionToken"].(string)
	invokeReq = h.signedRequest(t, http.MethodPost, "http://localhost:4566/2015-03-31/functions/fn/invocations", invoke, restrictedKey, restrictedSecret, "lambda",
		map[string]string{"Content-Type": "application/json", "X-Amz-Security-Token": restrictedToken},
		[]string{"content-length", "content-type"})
	nr, codec, pe = h.execute(t, invokeReq, invoke)
	if pe == nil {
		t.Fatal("session policy that excludes lambda:InvokeFunction should deny")
	}
	_, _, respBody = encodeErrorResponse(t, h.adapter, nr, codec, pe, nr == nil)
	if !strings.Contains(string(respBody), "session policy") {
		t.Fatalf("session policy denial body = %s", respBody)
	}

	// Trust policy deny denies role assumption even when caller identity allows it.
	h.iamCall(t, "UpdateAssumeRolePolicy", map[string]any{
		"RoleName":                 "app-role",
		"AssumeRolePolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"sts:AssumeRole"}]}`,
	})
	req, body = assume("")
	nr, _, pe = h.execute(t, req, body)
	if pe != nil {
		t.Fatalf("AssumeRole filter denied: %+v", pe)
	}
	if _, err := stsRoutes["STS.AssumeRole"](ctx, nr); err == nil {
		t.Fatal("denied trust policy should fail AssumeRole")
	}
	// Soft-mode trust allows.
	stsSoft := stsprovider.New(h.sessions)
	stsSoft.SetCallerResolver(h.resolver)
	stsSoft.SetTrustPolicyResolver(h.iam)
	stsSoft.SetEnforceTrustPolicies(true)
	stsSoft.SetTrustPolicySoftMode(true)
	if _, err := stsSoft.Routes()["STS.AssumeRole"](ctx, nr); err != nil {
		t.Fatalf("soft trust denial should allow: %v", err)
	}
}

func TestEnforcementFieldAuthorizerContextAndProviderDispatch(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)

	// CloudWatch PutMetricAlarm copies nr.Params into JSON before persisting;
	// the field authorizer must live on the request context, never in Params.
	_, cwKey, cwSecret := h.createUserWithPolicy(t, "cw-dispatch",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"cloudwatch:PutMetricAlarm","Resource":"arn:aws:cloudwatch:us-east-1:000000000000:alarm:high"}]}`)
	cwBody := []byte("Action=PutMetricAlarm&AlarmName=high&Version=2010-08-01")
	req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", cwBody, cwKey, cwSecret, "monitoring",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
	cwNR, _, pe := h.execute(t, req, cwBody)
	if pe != nil {
		t.Fatalf("CloudWatch PutMetricAlarm authorize denied: %+v", pe)
	}
	if _, err := json.Marshal(cwNR.Params); err != nil {
		t.Fatalf("authorized Params not JSON-marshalable: %v", err)
	}
	cwP := cloudwatchprovider.New(h.rs, nil)
	cwResp, err := cwP.Routes()["CloudWatch.PutMetricAlarm"](context.Background(), cwNR)
	if err != nil {
		t.Fatalf("CloudWatch PutMetricAlarm dispatch: %v", err)
	}
	if cwResp == nil || cwResp.Data["__action__"] != "PutMetricAlarm" {
		t.Fatalf("CloudWatch PutMetricAlarm response = %#v", cwResp)
	}

	// Kinesis PutRecord JSON-marshals Params for the stream store; dispatch must
	// work after authorization with the field authorizer attached.
	_, kinKey, kinSecret := h.createUserWithPolicy(t, "kinesis-writer",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"kinesis:PutRecord","Resource":"arn:aws:kinesis:us-east-1:000000000000:stream/events"}]}`)
	kinStore := kinesisstore.NewMemoryKinesisStore()
	kinP := kinesisprovider.New(kinStore)
	createNR := &model.NormalizedRequest{
		Service: "kinesis", AccountID: "000000000000", Region: "us-east-1",
		Params:     map[string]any{"StreamName": "events", "ShardCount": 1},
		ResourceID: h.adapter.ResourceIDFor("us-east-1", "000000000000"),
	}
	if _, err := kinP.Routes()["Kinesis.CreateStream"](context.Background(), createNR); err != nil {
		t.Fatalf("Kinesis CreateStream: %v", err)
	}
	kinBody := []byte(`{"StreamName":"events","PartitionKey":"pk","Data":"aGVsbG8="}`)
	req = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", kinBody, kinKey, kinSecret, "kinesis",
		map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "Kinesis_20131202.PutRecord"},
		[]string{"content-length", "content-type", "x-amz-target"})
	kinNR, _, pe := h.execute(t, req, kinBody)
	if pe != nil {
		t.Fatalf("Kinesis PutRecord authorize denied: %+v", pe)
	}
	if _, err := json.Marshal(kinNR.Params); err != nil {
		t.Fatalf("authorized Kinesis Params not JSON-marshalable: %v", err)
	}
	if _, ok := kinNR.Params["iam_field_authorizer"]; ok {
		t.Fatal("field authorizer leaked into request params")
	}
	kinResp, err := kinP.Routes()["Kinesis.PutRecord"](context.Background(), kinNR)
	if err != nil {
		t.Fatalf("Kinesis PutRecord dispatch: %v", err)
	}
	if seq, _ := kinResp.Data["SequenceNumber"].(string); seq == "" {
		t.Fatalf("Kinesis PutRecord response = %#v", kinResp.Data)
	}
}

func TestEnforcementLogsAndCloudWatchPassRole(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	ctx := context.Background()
	roleARN := "arn:aws:iam::000000000000:role/pass-role"
	logGroupARN := "arn:aws:logs:us-east-1:000000000000:log-group:app"
	destARN := "arn:aws:logs:us-east-1:000000000000:destination:dest"
	_, logsKey, _ := h.createUserWithPolicy(t, "logs-role-user",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"logs:PutSubscriptionFilter","Resource":["`+logGroupARN+`","`+destARN+`"]}]}`)
	logsCred, rerr := h.resolver.Resolve(ctx, logsKey, "")
	if rerr != nil {
		t.Fatal(rerr)
	}
	logsPrincipal := auth.PrincipalFromCredential(&logsCred)
	logsReq := authz.Request{Service: "logs", Action: "PutSubscriptionFilter", Region: "us-east-1", AccountID: "000000000000",
		Params: map[string]any{"logGroupName": "app", "destinationArn": destARN, "roleArn": roleARN}}
	if res := h.filter.Authorize(ctx, authz.FilterInput{Request: logsReq, Principal: logsPrincipal}); res.Allowed || len(res.Denials) == 0 || res.Denials[0].Action != "iam:PassRole" {
		t.Fatalf("Logs PutSubscriptionFilter without PassRole = %+v", res)
	}
	h.putUserPolicy(t, "logs-role-user", "passrole", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:PassRole","Resource":"`+roleARN+`","Condition":{"StringEquals":{"iam:PassedToService":"logs.amazonaws.com"}}}]}`)
	if res := h.filter.Authorize(ctx, authz.FilterInput{Request: logsReq, Principal: logsPrincipal}); !res.Allowed {
		t.Fatalf("Logs PutSubscriptionFilter with PassRole denied: %+v", res)
	}

	cwARN := "arn:aws:cloudwatch:us-east-1:000000000000:metric-stream/ms"
	_, cwKey, _ := h.createUserWithPolicy(t, "cw-role-user",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"cloudwatch:PutMetricStream","Resource":"`+cwARN+`"}]}`)
	cwCred, rerr := h.resolver.Resolve(ctx, cwKey, "")
	if rerr != nil {
		t.Fatal(rerr)
	}
	cwPrincipal := auth.PrincipalFromCredential(&cwCred)
	cwReq := authz.Request{Service: "monitoring", Action: "PutMetricStream", Region: "us-east-1", AccountID: "000000000000",
		Params: map[string]any{"Name": "ms", "RoleArn": roleARN}}
	if res := h.filter.Authorize(ctx, authz.FilterInput{Request: cwReq, Principal: cwPrincipal}); res.Allowed || len(res.Denials) == 0 || res.Denials[0].Action != "iam:PassRole" {
		t.Fatalf("CloudWatch PutMetricStream without PassRole = %+v", res)
	}
	// Wrong PassedToService condition still denies.
	h.putUserPolicy(t, "cw-role-user", "wrongpass", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:PassRole","Resource":"`+roleARN+`","Condition":{"StringEquals":{"iam:PassedToService":"events.amazonaws.com"}}}]}`)
	if res := h.filter.Authorize(ctx, authz.FilterInput{Request: cwReq, Principal: cwPrincipal}); res.Allowed {
		t.Fatal("CloudWatch PutMetricStream with wrong PassedToService should deny")
	}
	h.putUserPolicy(t, "cw-role-user", "wrongpass", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:PassRole","Resource":"`+roleARN+`","Condition":{"StringEquals":{"iam:PassedToService":"streams.metrics.cloudwatch.amazonaws.com"}}}]}`)
	if res := h.filter.Authorize(ctx, authz.FilterInput{Request: cwReq, Principal: cwPrincipal}); !res.Allowed {
		t.Fatalf("CloudWatch PutMetricStream with PassRole denied: %+v", res)
	}
}

func TestEnforcementSTSPermissionsBoundaryIntersection(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	ctx := context.Background()
	roleARN := "arn:aws:iam::000000000000:role/bounded-role"
	policyDoc := func(action string) string {
		return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"` + action + `","Resource":"*"}]}`
	}
	createPolicy := func(name, action string) string {
		return h.iamCall(t, "CreatePolicy", map[string]any{"PolicyName": name, "PolicyDocument": policyDoc(action)})["Policy"].(map[string]any)["Arn"].(string)
	}
	roleBoundary := createPolicy("role-boundary", "lambda:InvokeFunction")
	sessionDeny := createPolicy("session-deny", "s3:GetObject")
	sessionAllow := createPolicy("session-allow", "lambda:InvokeFunction")
	h.iamCall(t, "CreateRole", map[string]any{
		"RoleName":                 "bounded-role",
		"AssumeRolePolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:root"},"Action":"sts:AssumeRole"}]}`,
	})
	h.iamCall(t, "PutRolePolicy", map[string]any{"RoleName": "bounded-role", "PolicyName": "invoke", "PolicyDocument": policyDoc("lambda:InvokeFunction")})
	h.iamCall(t, "PutRolePermissionsBoundary", map[string]any{"RoleName": "bounded-role", "PermissionsBoundary": roleBoundary})
	_, callerKey, callerSecret := h.createUserWithPolicy(t, "boundary-caller",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sts:AssumeRole","Resource":"`+roleARN+`"}]}`)

	stsP := stsprovider.New(h.sessions)
	stsP.SetCallerResolver(h.resolver)
	stsP.SetTrustPolicyResolver(h.iam)
	stsP.SetEnforceTrustPolicies(true)
	stsRoutes := stsP.Routes()
	assume := func(name, boundary string) (key, secret, token string) {
		body := []byte("Action=AssumeRole&RoleArn=" + url.QueryEscape(roleARN) + "&RoleSessionName=" + name +
			"&PermissionsBoundary=" + url.QueryEscape(boundary) + "&Version=2011-06-15")
		req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", body, callerKey, callerSecret, "sts",
			map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
		nr, _, pe := h.execute(t, req, body)
		if pe != nil {
			t.Fatalf("AssumeRole authorize denied: %+v", pe)
		}
		resp, err := stsRoutes["STS.AssumeRole"](ctx, nr)
		if err != nil {
			t.Fatalf("AssumeRole: %v", err)
		}
		c := resp.Data["Credentials"].(map[string]any)
		return c["AccessKeyId"].(string), c["SecretAccessKey"].(string), c["SessionToken"].(string)
	}
	invoke := func(key, secret, token string) (*model.NormalizedRequest, *model.ProviderError) {
		body := []byte(`{}`)
		req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/2015-03-31/functions/fn/invocations", body, key, secret, "lambda",
			map[string]string{"Content-Type": "application/json", "X-Amz-Security-Token": token}, []string{"content-length", "content-type"})
		nr, _, pe := h.execute(t, req, body)
		if pe != nil {
			return nr, pe
		}
		return nr, nil
	}

	key1, secret1, token1 := assume("denied", sessionDeny)
	nr, pe := invoke(key1, secret1, token1)
	if pe == nil {
		t.Fatal("session boundary excluding lambda:InvokeFunction should deny")
	}
	if !strings.Contains(pe.Message, "permissions boundary") {
		t.Fatalf("denial message = %q", pe.Message)
	}
	key2, secret2, token2 := assume("allowed", sessionAllow)
	if _, pe := invoke(key2, secret2, token2); pe != nil {
		t.Fatalf("role and session boundaries both allowing denied: %+v (nr=%+v)", pe, nr)
	}
}

func TestEnforcementIAMPathAndNoFillResolution(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)

	role := h.iamCall(t, "CreateRole", map[string]any{
		"RoleName": "team-admin", "Path": "/team/",
		"AssumeRolePolicyDocument": `{"Version":"2012-10-17","Statement":[]}`,
	})["Role"].(map[string]any)
	roleARN := role["Arn"].(string)
	_, getKey, getSecret := h.createUserWithPolicy(t, "iam-path-reader",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:GetRole","Resource":"`+roleARN+`"}]}`)
	form := []byte("Action=GetRole&RoleName=team-admin&Version=2010-05-08")
	req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", form, getKey, getSecret, "iam",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
	if _, _, pe := h.execute(t, req, form); pe != nil {
		t.Fatalf("path-qualified GetRole denied: %+v", pe)
	}

	// CreateServiceLinkedRole resolves the derived ARN before the role exists.
	ecsARN := "arn:aws:iam::000000000000:role/aws-service-role/ecs.amazonaws.com/AWSServiceRoleForECS"
	_, slrKey, slrSecret := h.createUserWithPolicy(t, "slr-creator",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:CreateServiceLinkedRole","Resource":"`+ecsARN+`"}]}`)
	createForm := []byte("Action=CreateServiceLinkedRole&AWSServiceName=ecs.amazonaws.com&Version=2010-05-08")
	req = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", createForm, slrKey, slrSecret, "iam",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
	if _, _, pe := h.execute(t, req, createForm); pe != nil {
		t.Fatalf("CreateServiceLinkedRole derived-ARN authorization denied: %+v", pe)
	}

	// Deletion tasks resolve to the deleted role's ARN after the role row is gone.
	created := h.iamCall(t, "CreateServiceLinkedRole", map[string]any{"AWSServiceName": "elasticloadbalancing.amazonaws.com"})["Role"].(map[string]any)
	slrRoleARN := created["Arn"].(string)
	deleted := h.iamCall(t, "DeleteServiceLinkedRole", map[string]any{"RoleName": created["RoleName"]})
	taskID := deleted["DeletionTaskId"].(string)
	_, statusKey, statusSecret := h.createUserWithPolicy(t, "slr-status-reader",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:GetServiceLinkedRoleDeletionStatus","Resource":"`+slrRoleARN+`"}]}`)
	statusForm := []byte("Action=GetServiceLinkedRoleDeletionStatus&DeletionTaskId=" + url.QueryEscape(taskID) + "&Version=2010-05-08")
	req = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", statusForm, statusKey, statusSecret, "iam",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
	if _, _, pe := h.execute(t, req, statusForm); pe != nil {
		t.Fatalf("GetServiceLinkedRoleDeletionStatus task-role resolution denied: %+v", pe)
	}
}
