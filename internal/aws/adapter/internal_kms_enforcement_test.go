package aws

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"jaiscloud/internal/adapter"
	"jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/authz"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

type missingKMSInfoProvider struct{}

func (missingKMSInfoProvider) KMSKeyInfo(context.Context, string, string, string) (authz.KMSKeyInfo, error) {
	return authz.KMSKeyInfo{Exists: false}, nil
}

func (h *enforcementHarness) executeJSONTarget(t *testing.T, service, target string, params map[string]any, key, secret string) (*model.NormalizedRequest, adapter.Codec, *model.ProviderError) {
	t.Helper()
	body, err := json.Marshal(params)
	if err != nil {
		t.Fatal(err)
	}
	headers := map[string]string{
		"Content-Type": "application/x-amz-json-1.1",
		"X-Amz-Target": target,
	}
	signed := []string{"content-length", "content-type", "x-amz-target"}
	req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", body, key, secret, service, headers, signed)
	nr, codec, pe := h.execute(t, req, body)
	if nr != nil {
		nr.Clock = clock.FixedClock{T: h.now}
	}
	return nr, codec, pe
}

func (h *enforcementHarness) invokeRoute(t *testing.T, routes map[string]provider.HandlerFunc, route string, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	t.Helper()
	hf, ok := routes[route]
	if !ok {
		t.Fatalf("route %s not registered", route)
	}
	return hf(context.Background(), nr)
}

func providerErrorOf(t *testing.T, err error) *model.ProviderError {
	t.Helper()
	if err == nil {
		t.Fatalf("expected provider error, got nil")
	}
	var pe *model.ProviderError
	if !errors.As(err, &pe) {
		t.Fatalf("expected *model.ProviderError, got %T: %v", err, err)
	}
	return pe
}

func (h *enforcementHarness) putSecureParameterDirect(t *testing.T, name, keyID, value string) {
	t.Helper()
	nr := &model.NormalizedRequest{
		Service: "ssm", Cloud: model.CloudAWS,
		AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{
			"Name": name, "Type": "SecureString", "Value": value,
			"KeyId": keyID, "Overwrite": true,
		},
		ResourceID: arn.ResourceID("us-east-1", "000000000000"),
	}
	if _, err := h.invokeRoute(t, h.paramP.Routes(), "Parameter.PutParameter", nr); err != nil {
		t.Fatalf("PutParameter %s: %v", name, err)
	}
}

func (h *enforcementHarness) putStringParameterDirect(t *testing.T, name, value string) {
	t.Helper()
	nr := &model.NormalizedRequest{
		Service: "ssm", Cloud: model.CloudAWS,
		AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{
			"Name": name, "Type": "String", "Value": value, "Overwrite": true,
		},
		ResourceID: arn.ResourceID("us-east-1", "000000000000"),
	}
	if _, err := h.invokeRoute(t, h.paramP.Routes(), "Parameter.PutParameter", nr); err != nil {
		t.Fatalf("PutParameter %s: %v", name, err)
	}
}

func (h *enforcementHarness) createSecretDirect(t *testing.T, name, keyID, value string) string {
	t.Helper()
	nr := &model.NormalizedRequest{
		Service: "secretsmanager", Cloud: model.CloudAWS,
		AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{
			"Name": name, "KmsKeyId": keyID, "SecretString": value,
		},
		ResourceID: arn.ResourceID("us-east-1", "000000000000"),
	}
	resp, err := h.invokeRoute(t, h.secretP.Routes(), "Secret.CreateSecret", nr)
	if err != nil {
		t.Fatalf("CreateSecret %s: %v", name, err)
	}
	return resp.Data["ARN"].(string)
}

func (h *enforcementHarness) setUserDoc(t *testing.T, user, doc string) {
	t.Helper()
	h.putUserPolicy(t, user, "kms-policy", doc)
}

func TestInternalKMSAuthorizeSSMWithDecryption(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	keyID, keyARN := h.createKMSKey(t, "")
	paramARN := "arn:aws:ssm:us-east-1:000000000000:parameter/app/secret"
	h.putSecureParameterDirect(t, "/app/secret", keyID, "topsecret")
	h.putSecureParameterDirect(t, "/app/other", keyID, "othersecret")
	h.putStringParameterDirect(t, "/app/plain", "plainvalue")
	h.putSecureParameterDirect(t, "/app/history", keyID, "h1")
	h.putSecureParameterDirect(t, "/app/history", keyID, "h2")
	bypathARN := "arn:aws:ssm:us-east-1:000000000000:parameter/bypathonly/secret"
	h.putSecureParameterDirect(t, "/bypathonly/secret", keyID, "byval")

	userARN, userKey, userSecret := h.createUser(t, "ssm-reader")
	ssmOnly := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["ssm:GetParameter","ssm:GetParameters","ssm:GetParametersByPath","ssm:GetParameterHistory"],"Resource":"*"}]}`
	h.setUserDoc(t, "ssm-reader", ssmOnly)

	getParam := func(name string, withDecryption bool) (*model.ProviderResponse, *model.ProviderError, adapter.Codec, *model.NormalizedRequest) {
		t.Helper()
		nr, codec, filterPE := h.executeJSONTarget(t, "ssm", "AmazonSSM.GetParameter", map[string]any{
			"Name": name, "WithDecryption": withDecryption,
		}, userKey, userSecret)
		if filterPE != nil {
			return nil, filterPE, codec, nr
		}
		resp, err := h.invokeRoute(t, h.paramP.Routes(), "Parameter.GetParameter", nr)
		if err == nil {
			return resp, nil, codec, nr
		}
		return resp, providerErrorOf(t, err), codec, nr
	}

	// Without WithDecryption no kms:Decrypt is required and ciphertext is returned.
	resp, pe, _, _ := getParam("/app/secret", false)
	if pe != nil {
		t.Fatalf("WithDecryption=false denied: %+v", pe)
	}
	if v := resp.Data["Parameter"].(map[string]any)["Value"].(string); v == "topsecret" || v == "" {
		t.Fatalf("expected ciphertext, got %q", v)
	}

	// WithDecryption requires kms:Decrypt with service condition context.
	resp, pe, codec, nr := getParam("/app/secret", true)
	if pe == nil || pe.Code != "AccessDeniedException" || pe.HTTPStatus != 400 {
		t.Fatalf("GetParameter without kms:Decrypt = %+v resp=%v", pe, resp)
	}
	if !strings.Contains(pe.Message, "kms:Decrypt") || !strings.Contains(pe.Message, keyARN) {
		t.Fatalf("denial message = %q", pe.Message)
	}
	status, _, body := encodeErrorResponse(t, h.adapter, nr, codec, pe, nr == nil)
	if status != 400 || !strings.Contains(string(body), "AccessDeniedException") || !strings.Contains(string(body), "kms:Decrypt") {
		t.Fatalf("envelope status=%d body=%s", status, body)
	}

	// GetParameters / GetParametersByPath / history all fail when KMS is denied.
	for _, tc := range []struct {
		action string
		target string
		params map[string]any
		route  string
	}{
		{"GetParameters", "AmazonSSM.GetParameters", map[string]any{"Names": []string{"/app/secret", "/app/plain"}, "WithDecryption": true}, "Parameter.GetParameters"},
		{"GetParametersByPath", "AmazonSSM.GetParametersByPath", map[string]any{"Path": "/bypathonly/", "Recursive": true, "WithDecryption": true}, "Parameter.GetParametersByPath"},
		{"GetParameterHistory", "AmazonSSM.GetParameterHistory", map[string]any{"Name": "/app/history", "WithDecryption": true}, "Parameter.GetParameterHistory"},
	} {
		nr, _, filterPE := h.executeJSONTarget(t, "ssm", tc.target, tc.params, userKey, userSecret)
		if filterPE != nil {
			t.Fatalf("%s filter denied: %+v", tc.action, filterPE)
		}
		_, err := h.invokeRoute(t, h.paramP.Routes(), tc.route, nr)
		pe := providerErrorOf(t, err)
		if pe.Code != "AccessDeniedException" || !strings.Contains(pe.Message, "kms:Decrypt") {
			t.Fatalf("%s without kms:Decrypt = %+v", tc.action, pe)
		}
	}

	// Identity policy with matching kms:ViaService / caller / encryption context allows.
	condAllow := `{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Action":["ssm:GetParameter","ssm:GetParameters","ssm:GetParametersByPath","ssm:GetParameterHistory"],"Resource":"*"},` +
		`{"Effect":"Allow","Action":"kms:Decrypt","Resource":"` + keyARN + `","Condition":{"StringEquals":{"aws:ViaAWSService":"true","kms:ViaService":"ssm.us-east-1.amazonaws.com","kms:CallerAccount":"000000000000","kms:EncryptionContext:PARAMETER_ARN":"` + paramARN + `"}}}]}`
	h.setUserDoc(t, "ssm-reader", condAllow)
	resp, pe, _, _ = getParam("/app/secret", true)
	if pe != nil {
		t.Fatalf("GetParameter with matching KMS conditions denied: %+v", pe)
	}
	if got := resp.Data["Parameter"].(map[string]any)["Value"]; got != "topsecret" {
		t.Fatalf("decrypted value = %v", got)
	}

	// Matching condition for GetParameters, GetParametersByPath and history.
	for _, tc := range []struct {
		action string
		target string
		params map[string]any
		route  string
	}{
		{"GetParameters", "AmazonSSM.GetParameters", map[string]any{"Names": []string{"/app/secret", "/app/plain"}, "WithDecryption": true}, "Parameter.GetParameters"},
	} {
		nr, _, filterPE := h.executeJSONTarget(t, "ssm", tc.target, tc.params, userKey, userSecret)
		if filterPE != nil {
			t.Fatalf("%s filter denied: %+v", tc.action, filterPE)
		}
		out, err := h.invokeRoute(t, h.paramP.Routes(), tc.route, nr)
		if err != nil {
			t.Fatalf("%s with matching conditions denied: %v", tc.action, err)
		}
		params := out.Data["Parameters"].([]map[string]any)
		if len(params) == 0 {
			t.Fatalf("%s returned no parameters", tc.action)
		}
		if tc.action == "GetParameters" {
			found := false
			for _, p := range params {
				if p["Name"] == "/app/secret" {
					if p["Value"] != "topsecret" {
						t.Fatalf("GetParameters secret value = %v", p["Value"])
					}
					found = true
				}
			}
			if !found {
				t.Fatalf("GetParameters missing /app/secret: %#v", params)
			}
		}
	}

	// GetParameterHistory uses the parameter's own ARN in the encryption context.
	historyARN := "arn:aws:ssm:us-east-1:000000000000:parameter/app/history"
	historyCond := `{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Action":"ssm:GetParameterHistory","Resource":"*"},` +
		`{"Effect":"Allow","Action":"kms:Decrypt","Resource":"` + keyARN + `","Condition":{"StringEquals":{"aws:ViaAWSService":"true","kms:ViaService":"ssm.us-east-1.amazonaws.com","kms:CallerAccount":"000000000000","kms:EncryptionContext:PARAMETER_ARN":"` + historyARN + `"}}}]}`
	h.setUserDoc(t, "ssm-reader", historyCond)
	histNR, _, histFilterPE := h.executeJSONTarget(t, "ssm", "AmazonSSM.GetParameterHistory", map[string]any{
		"Name": "/app/history", "WithDecryption": true,
	}, userKey, userSecret)
	if histFilterPE != nil {
		t.Fatalf("GetParameterHistory filter denied: %+v", histFilterPE)
	}
	histOut, err := h.invokeRoute(t, h.paramP.Routes(), "Parameter.GetParameterHistory", histNR)
	if err != nil {
		t.Fatalf("GetParameterHistory with matching conditions denied: %v", err)
	}
	histParams := histOut.Data["Parameters"].([]map[string]any)
	if len(histParams) == 0 {
		t.Fatalf("GetParameterHistory returned no history entries")
	}

	// GetParametersByPath with a matching condition on the isolated path.
	bypathCond := `{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Action":"ssm:GetParametersByPath","Resource":"*"},` +
		`{"Effect":"Allow","Action":"kms:Decrypt","Resource":"` + keyARN + `","Condition":{"StringEquals":{"aws:ViaAWSService":"true","kms:ViaService":"ssm.us-east-1.amazonaws.com","kms:CallerAccount":"000000000000","kms:EncryptionContext:PARAMETER_ARN":"` + bypathARN + `"}}}]}`
	h.setUserDoc(t, "ssm-reader", bypathCond)
	bypathNR, _, bypathFilterPE := h.executeJSONTarget(t, "ssm", "AmazonSSM.GetParametersByPath", map[string]any{
		"Path": "/bypathonly/", "Recursive": true, "WithDecryption": true,
	}, userKey, userSecret)
	if bypathFilterPE != nil {
		t.Fatalf("GetParametersByPath filter denied: %+v", bypathFilterPE)
	}
	bypathOut, err := h.invokeRoute(t, h.paramP.Routes(), "Parameter.GetParametersByPath", bypathNR)
	if err != nil {
		t.Fatalf("GetParametersByPath with matching conditions denied: %v", err)
	}
	bypathParams := bypathOut.Data["Parameters"].([]map[string]any)
	if len(bypathParams) != 1 || bypathParams[0]["Name"] != "/bypathonly/secret" || bypathParams[0]["Value"] != "byval" {
		t.Fatalf("GetParametersByPath params = %#v", bypathParams)
	}
	h.setUserDoc(t, "ssm-reader", condAllow)

	// Condition mismatches deny: wrong parameter ARN and wrong ViaService.
	wrongARN := strings.Replace(condAllow, paramARN, "arn:aws:ssm:us-east-1:000000000000:parameter/app/other", 1)
	h.setUserDoc(t, "ssm-reader", wrongARN)
	if _, pe, _, _ := getParam("/app/secret", true); pe == nil || pe.Code != "AccessDeniedException" {
		t.Fatalf("wrong PARAMETER_ARN encryption context = %+v", pe)
	}
	wrongVia := strings.Replace(condAllow, "ssm.us-east-1.amazonaws.com", "s3.us-east-1.amazonaws.com", 1)
	h.setUserDoc(t, "ssm-reader", wrongVia)
	if _, pe, _, _ := getParam("/app/secret", true); pe == nil || pe.Code != "AccessDeniedException" {
		t.Fatalf("wrong kms:ViaService = %+v", pe)
	}

	// Key policy explicit deny wins over identity allow.
	uncondAllow := `{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Action":"ssm:GetParameter","Resource":"*"},` +
		`{"Effect":"Allow","Action":"kms:Decrypt","Resource":"` + keyARN + `"}]}`
	h.setUserDoc(t, "ssm-reader", uncondAllow)
	h.s3SetKeyPolicy(t, keyID, `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"kms:Decrypt","Resource":"*"}]}`)
	if _, pe, _, _ := getParam("/app/secret", true); pe == nil || pe.Code != "AccessDeniedException" || !strings.Contains(pe.Message, "explicit deny") {
		t.Fatalf("key policy explicit deny = %+v", pe)
	}

	// Key policy conditions receive ViaService, caller account and PARAMETER_ARN.
	keyCond := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"kms:Decrypt","Resource":"*","Condition":{"StringEquals":{"aws:ViaAWSService":"true","kms:ViaService":"ssm.us-east-1.amazonaws.com","kms:CallerAccount":"000000000000","kms:EncryptionContext:PARAMETER_ARN":"` + paramARN + `"}}}]}`
	h.s3SetKeyPolicy(t, keyID, keyCond)
	if _, pe, _, _ := getParam("/app/secret", true); pe != nil {
		t.Fatalf("key policy condition match denied: %+v", pe)
	}
	if _, pe, _, _ := getParam("/app/other", true); pe == nil || pe.Code != "AccessDeniedException" {
		t.Fatalf("key policy condition mismatch = %+v", pe)
	}
	// A grant with a matching encryption-context constraint authorizes the caller
	// without an identity-policy kms:Decrypt allow.
	h.s3SetKeyPolicy(t, keyID, "")
	h.setUserDoc(t, "ssm-reader", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"ssm:GetParameter","Resource":"*"}]}`)
	if _, err := h.keyP.CreateGrant(context.Background(), &model.NormalizedRequest{
		Service: "kms", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{
			"KeyId": keyID, "GranteePrincipal": userARN, "Operations": []any{"Decrypt"},
			"Constraints": map[string]any{"EncryptionContextEquals": map[string]any{"PARAMETER_ARN": paramARN}},
		},
		ResourceID: arn.ResourceID("us-east-1", "000000000000"),
	}); err != nil {
		t.Fatalf("CreateGrant: %v", err)
	}
	if _, pe, _, _ := getParam("/app/secret", true); pe != nil {
		t.Fatalf("grant allow denied: %+v", pe)
	}
	if _, pe, _, _ := getParam("/app/other", true); pe == nil || pe.Code != "AccessDeniedException" {
		t.Fatalf("grant constraint mismatch = %+v", pe)
	}
}

func TestInternalKMSAuthorizeSSMPutEncryption(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	keyID, keyARN := h.createKMSKey(t, "")
	paramARN := "arn:aws:ssm:us-east-1:000000000000:parameter/app/new"
	_, userKey, userSecret := h.createUser(t, "ssm-writer")
	h.setUserDoc(t, "ssm-writer", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"ssm:PutParameter","Resource":"*"}]}`)

	put := func() (*model.ProviderResponse, *model.ProviderError) {
		nr, _, filterPE := h.executeJSONTarget(t, "ssm", "AmazonSSM.PutParameter", map[string]any{
			"Name": "/app/new", "Type": "SecureString", "Value": "written", "KeyId": keyID,
		}, userKey, userSecret)
		if filterPE != nil {
			return nil, filterPE
		}
		resp, err := h.invokeRoute(t, h.paramP.Routes(), "Parameter.PutParameter", nr)
		if err == nil {
			return resp, nil
		}
		return resp, providerErrorOf(t, err)
	}

	if resp, pe := put(); pe == nil || pe.Code != "AccessDeniedException" || !strings.Contains(pe.Message, "kms:Encrypt") {
		t.Fatalf("PutParameter without kms:Encrypt = %+v resp=%v", pe, resp)
	}
	// A denied encryption leaves no parameter behind.
	if _, err := h.invokeRoute(t, h.paramP.Routes(), "Parameter.GetParameter", &model.NormalizedRequest{
		Service: "ssm", AccountID: "000000000000", Region: "us-east-1",
		Params:     map[string]any{"Name": "/app/new"},
		ResourceID: arn.ResourceID("us-east-1", "000000000000"),
	}); err == nil {
		t.Fatal("denied PutParameter should not persist a parameter")
	}
	h.setUserDoc(t, "ssm-writer", `{"Version":"2012-10-17","Statement":[`+
		`{"Effect":"Allow","Action":"ssm:PutParameter","Resource":"*"},`+
		`{"Effect":"Allow","Action":"kms:Encrypt","Resource":"`+keyARN+`","Condition":{"StringEquals":{"kms:ViaService":"ssm.us-east-1.amazonaws.com","kms:EncryptionContext:PARAMETER_ARN":"`+paramARN+`"}}}]}`)
	if _, pe := put(); pe != nil {
		t.Fatalf("PutParameter with kms:Encrypt conditions denied: %+v", pe)
	}
}

func TestInternalKMSAuthorizeSSMKeyErrorsAndFlagOff(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	keyID, keyARN := h.createKMSKey(t, "")
	h.putSecureParameterDirect(t, "/app/secret", keyID, "topsecret")
	_, userKey, userSecret := h.createUser(t, "ssm-reader-all")
	h.setUserDoc(t, "ssm-reader-all", `{"Version":"2012-10-17","Statement":[`+
		`{"Effect":"Allow","Action":"ssm:GetParameter","Resource":"*"},`+
		`{"Effect":"Allow","Action":"kms:Decrypt","Resource":"`+keyARN+`"}]}`)

	if _, err := h.keyP.DisableKey(context.Background(), &model.NormalizedRequest{
		Service: "kms", AccountID: "000000000000", Region: "us-east-1",
		Params:     map[string]any{"KeyId": keyID},
		ResourceID: arn.ResourceID("us-east-1", "000000000000"),
	}); err != nil {
		t.Fatalf("DisableKey: %v", err)
	}
	nr, codec, filterPE := h.executeJSONTarget(t, "ssm", "AmazonSSM.GetParameter", map[string]any{
		"Name": "/app/secret", "WithDecryption": true,
	}, userKey, userSecret)
	if filterPE != nil {
		t.Fatalf("filter denied: %+v", filterPE)
	}
	_, err := h.invokeRoute(t, h.paramP.Routes(), "Parameter.GetParameter", nr)
	pe := providerErrorOf(t, err)
	if pe.Code != "InvalidKeyId" || pe.HTTPStatus != 400 || !strings.Contains(pe.Message, "disabled") {
		t.Fatalf("disabled key error = %+v", pe)
	}
	status, _, body := encodeErrorResponse(t, h.adapter, nr, codec, pe, nr == nil)
	if status != 400 || !strings.Contains(string(body), "InvalidKeyId") {
		t.Fatalf("disabled key envelope status=%d body=%s", status, body)
	}

	// Missing key metadata maps to InvalidKeyId as well.
	origKMSKeys := h.filter.KMSKeys
	h.filter.KMSKeys = missingKMSInfoProvider{}
	nr, _, filterPE = h.executeJSONTarget(t, "ssm", "AmazonSSM.GetParameter", map[string]any{
		"Name": "/app/secret", "WithDecryption": true,
	}, userKey, userSecret)
	if filterPE != nil {
		t.Fatalf("filter denied: %+v", filterPE)
	}
	_, err = h.invokeRoute(t, h.paramP.Routes(), "Parameter.GetParameter", nr)
	pe = providerErrorOf(t, err)
	if pe.Code != "InvalidKeyId" || !strings.Contains(pe.Message, "does not exist") {
		t.Fatalf("missing key error = %+v", pe)
	}
	h.filter.KMSKeys = origKMSKeys

	// Flag-off parity: restrictive key policy does not affect default behavior
	// and no KMS authorizer is attached.
	off := newEnforcementHarness(t, false, false)
	offKeyID, _ := off.createKMSKey(t, "")
	off.s3SetKeyPolicy(t, offKeyID, `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"kms:*","Resource":"*"}]}`)
	off.putSecureParameterDirect(t, "/app/secret", offKeyID, "offvalue")
	offNR, _, offFilterPE := off.executeJSONTarget(t, "ssm", "AmazonSSM.GetParameter", map[string]any{
		"Name": "/app/secret", "WithDecryption": true,
	}, "test", "test")
	if offFilterPE != nil {
		t.Fatalf("flag-off filter error: %+v", offFilterPE)
	}
	if offNR.AuthorizeKMS != nil || offNR.AuthorizeResource != nil {
		t.Fatal("flag-off request must not attach KMS authorizers")
	}
	resp, err := off.invokeRoute(t, off.paramP.Routes(), "Parameter.GetParameter", offNR)
	if err != nil {
		t.Fatalf("flag-off GetParameter denied: %v", err)
	}
	if got := resp.Data["Parameter"].(map[string]any)["Value"]; got != "offvalue" {
		t.Fatalf("flag-off decrypted value = %v", got)
	}
}

func TestInternalKMSAuthorizeSecretsManager(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	keyID, keyARN := h.createKMSKey(t, "")
	_, userKey, userSecret := h.createUser(t, "sm-user")

	smOnly := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["secretsmanager:CreateSecret","secretsmanager:GetSecretValue","secretsmanager:UpdateSecret","secretsmanager:PutSecretValue","secretsmanager:DescribeSecret"],"Resource":"*"}]}`
	h.setUserDoc(t, "sm-user", smOnly)

	createSecret := func(name string) (string, *model.ProviderError) {
		t.Helper()
		nr, _, filterPE := h.executeJSONTarget(t, "secretsmanager", "secretsmanager.CreateSecret", map[string]any{
			"Name": name, "KmsKeyId": keyID, "SecretString": "secret-value",
		}, userKey, userSecret)
		if filterPE != nil {
			return "", filterPE
		}
		resp, err := h.invokeRoute(t, h.secretP.Routes(), "Secret.CreateSecret", nr)
		if err == nil {
			return resp.Data["ARN"].(string), nil
		}
		return "", providerErrorOf(t, err)
	}

	if arnValue, pe := createSecret("sm/app"); pe == nil || pe.Code != "AccessDeniedException" || !strings.Contains(pe.Message, "kms:GenerateDataKey") {
		t.Fatalf("CreateSecret without kms:GenerateDataKey = %+v arn=%q", pe, arnValue)
	}
	// No orphan secret after the denied create.
	if _, err := h.invokeRoute(t, h.secretP.Routes(), "Secret.DescribeSecret", &model.NormalizedRequest{
		Service: "secretsmanager", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{"SecretId": "sm/app"}, ResourceID: arn.ResourceID("us-east-1", "000000000000"),
	}); err == nil {
		t.Fatal("denied CreateSecret should not persist a secret")
	}

	// Create with kms:GenerateDataKey conditions using a wildcard over the
	// generated secret ARN suffix.
	genCond := `{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Action":["secretsmanager:CreateSecret","secretsmanager:GetSecretValue","secretsmanager:UpdateSecret","secretsmanager:PutSecretValue","secretsmanager:DescribeSecret"],"Resource":"*"},` +
		`{"Effect":"Allow","Action":["kms:GenerateDataKey","kms:Decrypt"],"Resource":"` + keyARN + `","Condition":{"StringLike":{"kms:EncryptionContext:SecretARN":"arn:aws:secretsmanager:us-east-1:000000000000:secret:sm/app-*"},"StringEquals":{"aws:ViaAWSService":"true","kms:ViaService":"secretsmanager.us-east-1.amazonaws.com","kms:CallerAccount":"000000000000"}}}]}`
	h.setUserDoc(t, "sm-user", genCond)
	secretARN, pe := createSecret("sm/app")
	if pe != nil {
		t.Fatalf("CreateSecret with matching conditions denied: %+v", pe)
	}

	// Wrong ViaService condition denies CreateSecret and leaves no secret.
	wrongCreate := strings.Replace(genCond, "secretsmanager.us-east-1.amazonaws.com", "ssm.us-east-1.amazonaws.com", 1)
	h.setUserDoc(t, "sm-user", wrongCreate)
	if _, pe := createSecret("sm/denied"); pe == nil || pe.Code != "AccessDeniedException" {
		t.Fatalf("CreateSecret wrong ViaService = %+v", pe)
	}

	// GetSecretValue requires kms:Decrypt.
	getSecret := func(id string) (*model.ProviderResponse, *model.ProviderError, adapter.Codec, *model.NormalizedRequest) {
		t.Helper()
		nr, codec, filterPE := h.executeJSONTarget(t, "secretsmanager", "secretsmanager.GetSecretValue", map[string]any{
			"SecretId": id,
		}, userKey, userSecret)
		if filterPE != nil {
			return nil, filterPE, codec, nr
		}
		resp, err := h.invokeRoute(t, h.secretP.Routes(), "Secret.GetSecretValue", nr)
		if err == nil {
			return resp, nil, codec, nr
		}
		return resp, providerErrorOf(t, err), codec, nr
	}
	resp, pe, codec, nr := getSecret(secretARN)
	if pe == nil || pe.Code != "AccessDeniedException" || !strings.Contains(pe.Message, "kms:Decrypt") {
		t.Fatalf("GetSecretValue without kms:Decrypt = %+v resp=%v", pe, resp)
	}
	status, _, body := encodeErrorResponse(t, h.adapter, nr, codec, pe, nr == nil)
	if status != 400 || !strings.Contains(string(body), "AccessDeniedException") || !strings.Contains(string(body), "kms:Decrypt") {
		t.Fatalf("GetSecretValue denial envelope status=%d body=%s", status, body)
	}

	decryptCond := `{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Action":["secretsmanager:GetSecretValue","secretsmanager:UpdateSecret","secretsmanager:PutSecretValue","secretsmanager:DescribeSecret"],"Resource":"*"},` +
		`{"Effect":"Allow","Action":"kms:Decrypt","Resource":"` + keyARN + `","Condition":{"StringEquals":{"aws:ViaAWSService":"true","kms:ViaService":"secretsmanager.us-east-1.amazonaws.com","kms:CallerAccount":"000000000000","kms:EncryptionContext:SecretARN":"` + secretARN + `"}}}]}`
	h.setUserDoc(t, "sm-user", decryptCond)
	resp, pe, _, _ = getSecret(secretARN)
	if pe != nil {
		t.Fatalf("GetSecretValue with matching conditions denied: %+v", pe)
	}
	if got := resp.Data["SecretString"]; got != "secret-value" {
		t.Fatalf("secret value = %v", got)
	}
	versionID := resp.Data["VersionId"].(string)

	// The encryption context includes the secret version id.
	withVersion := strings.Replace(decryptCond,
		`"kms:EncryptionContext:SecretARN":"`+secretARN+`"`,
		`"kms:EncryptionContext:SecretARN":"`+secretARN+`","kms:EncryptionContext:SecretVersionId":"`+versionID+`"`, 1)
	h.setUserDoc(t, "sm-user", withVersion)
	if _, pe, _, _ := getSecret(secretARN); pe != nil {
		t.Fatalf("GetSecretValue with SecretVersionId context denied: %+v", pe)
	}
	wrongVersion := strings.Replace(withVersion, versionID, "not-the-version", 1)
	h.setUserDoc(t, "sm-user", wrongVersion)
	if _, pe, _, _ := getSecret(secretARN); pe == nil || pe.Code != "AccessDeniedException" {
		t.Fatalf("GetSecretValue with wrong SecretVersionId = %+v", pe)
	}

	// Wrong ViaService and SecretARN conditions deny GetSecretValue.
	wrongVia := strings.Replace(decryptCond, "secretsmanager.us-east-1.amazonaws.com", "ssm.us-east-1.amazonaws.com", 1)
	h.setUserDoc(t, "sm-user", wrongVia)
	if _, pe, _, _ := getSecret(secretARN); pe == nil || pe.Code != "AccessDeniedException" {
		t.Fatalf("GetSecretValue wrong ViaService = %+v", pe)
	}
	wrongARN := strings.Replace(decryptCond, secretARN, secretARN+"-other", 1)
	h.setUserDoc(t, "sm-user", wrongARN)
	if _, pe, _, _ := getSecret(secretARN); pe == nil || pe.Code != "AccessDeniedException" {
		t.Fatalf("GetSecretValue wrong SecretARN = %+v", pe)
	}

	// Key policy conditions apply to Secrets Manager forwarded calls too.
	h.setUserDoc(t, "sm-user", `{"Version":"2012-10-17","Statement":[`+
		`{"Effect":"Allow","Action":"secretsmanager:GetSecretValue","Resource":"*"},`+
		`{"Effect":"Allow","Action":"kms:Decrypt","Resource":"`+keyARN+`"}]}`)
	keyCond := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"kms:Decrypt","Resource":"*","Condition":{"StringEquals":{"aws:ViaAWSService":"true","kms:ViaService":"secretsmanager.us-east-1.amazonaws.com","kms:CallerAccount":"000000000000","kms:EncryptionContext:SecretARN":"` + secretARN + `"}}}]}`
	h.s3SetKeyPolicy(t, keyID, keyCond)
	if _, pe, _, _ := getSecret(secretARN); pe != nil {
		t.Fatalf("Secrets key policy condition match denied: %+v", pe)
	}
	h.s3SetKeyPolicy(t, keyID, `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"kms:Decrypt","Resource":"*"}]}`)
	if _, pe, _, _ := getSecret(secretARN); pe == nil || pe.Code != "AccessDeniedException" || !strings.Contains(pe.Message, "explicit deny") {
		t.Fatalf("Secrets key policy explicit deny = %+v", pe)
	}
	h.s3SetKeyPolicy(t, keyID, "")

	// UpdateSecret requires kms:GenerateDataKey on the new value.
	genUpdate := `{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Action":["secretsmanager:GetSecretValue","secretsmanager:UpdateSecret"],"Resource":"*"},` +
		`{"Effect":"Allow","Action":"kms:Decrypt","Resource":"` + keyARN + `"},` +
		`{"Effect":"Allow","Action":"kms:GenerateDataKey","Resource":"` + keyARN + `","Condition":{"StringEquals":{"kms:ViaService":"secretsmanager.us-east-1.amazonaws.com","kms:EncryptionContext:SecretARN":"` + secretARN + `"}}}]}`
	updateSecret := func(value string) *model.ProviderError {
		t.Helper()
		nr, _, filterPE := h.executeJSONTarget(t, "secretsmanager", "secretsmanager.UpdateSecret", map[string]any{
			"SecretId": secretARN, "SecretString": value,
		}, userKey, userSecret)
		if filterPE != nil {
			return filterPE
		}
		_, err := h.invokeRoute(t, h.secretP.Routes(), "Secret.UpdateSecret", nr)
		if err == nil {
			return nil
		}
		return providerErrorOf(t, err)
	}
	noGen := `{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Action":["secretsmanager:GetSecretValue","secretsmanager:UpdateSecret"],"Resource":"*"},` +
		`{"Effect":"Allow","Action":"kms:Decrypt","Resource":"` + keyARN + `","Condition":{"StringEquals":{"kms:EncryptionContext:SecretARN":"` + secretARN + `"}}}]}`
	h.setUserDoc(t, "sm-user", noGen)
	if pe := updateSecret("blocked"); pe == nil || pe.Code != "AccessDeniedException" || !strings.Contains(pe.Message, "kms:GenerateDataKey") {
		t.Fatalf("UpdateSecret without kms:GenerateDataKey = %+v", pe)
	}
	h.setUserDoc(t, "sm-user", genUpdate)
	if pe := updateSecret("new-value"); pe != nil {
		t.Fatalf("UpdateSecret with kms:GenerateDataKey denied: %+v", pe)
	}
	resp, pe, _, _ = getSecret(secretARN)
	if pe != nil {
		t.Fatalf("GetSecretValue after update denied: %+v", pe)
	}
	if got := resp.Data["SecretString"]; got != "new-value" {
		t.Fatalf("updated secret value = %v", got)
	}

	// Grants with SecretARN encryption-context constraints authorize calls
	// without an identity-policy KMS allow.
	_, grantUserKey, grantUserSecret := h.createUser(t, "sm-grant-user")
	h.setUserDoc(t, "sm-grant-user", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["secretsmanager:GetSecretValue","secretsmanager:PutSecretValue"],"Resource":"*"}]}`)
	grantARN := "arn:aws:iam::000000000000:user/sm-grant-user"
	if _, err := h.keyP.CreateGrant(context.Background(), &model.NormalizedRequest{
		Service: "kms", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{
			"KeyId": keyID, "GranteePrincipal": grantARN, "Operations": []any{"Decrypt"},
			"Constraints": map[string]any{"EncryptionContextEquals": map[string]any{"SecretARN": secretARN, "SecretVersionId": resp.Data["VersionId"]}},
		},
		ResourceID: arn.ResourceID("us-east-1", "000000000000"),
	}); err != nil {
		t.Fatalf("CreateGrant decrypt: %v", err)
	}
	grantNR, _, grantFilterPE := h.executeJSONTarget(t, "secretsmanager", "secretsmanager.GetSecretValue", map[string]any{
		"SecretId": secretARN,
	}, grantUserKey, grantUserSecret)
	if grantFilterPE != nil {
		t.Fatalf("grant user filter denied: %+v", grantFilterPE)
	}
	grantResp, err := h.invokeRoute(t, h.secretP.Routes(), "Secret.GetSecretValue", grantNR)
	if err != nil {
		t.Fatalf("grant-authorized GetSecretValue denied: %v", err)
	}
	if got := grantResp.Data["SecretString"]; got != "new-value" {
		t.Fatalf("grant-authorized secret value = %v", got)
	}
	if _, err := h.keyP.CreateGrant(context.Background(), &model.NormalizedRequest{
		Service: "kms", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{
			"KeyId": keyID, "GranteePrincipal": grantARN, "Operations": []any{"GenerateDataKey"},
			"Constraints": map[string]any{"EncryptionContextSubset": map[string]any{"SecretARN": secretARN}},
		},
		ResourceID: arn.ResourceID("us-east-1", "000000000000"),
	}); err != nil {
		t.Fatalf("CreateGrant GenerateDataKey: %v", err)
	}
	grantPutNR, _, grantFilterPE := h.executeJSONTarget(t, "secretsmanager", "secretsmanager.PutSecretValue", map[string]any{
		"SecretId": secretARN, "SecretString": "grant-value",
	}, grantUserKey, grantUserSecret)
	if grantFilterPE != nil {
		t.Fatalf("grant put filter denied: %+v", grantFilterPE)
	}
	if _, err := h.invokeRoute(t, h.secretP.Routes(), "Secret.PutSecretValue", grantPutNR); err != nil {
		t.Fatalf("grant-authorized PutSecretValue denied: %v", err)
	}
}

func TestInternalKMSAuthorizeSecretsManagerErrorsAndFlagOff(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	keyID, keyARN := h.createKMSKey(t, "")
	secretARN := h.createSecretDirect(t, "sm/errors", keyID, "value")
	_, userKey, userSecret := h.createUser(t, "sm-user-errors")
	h.setUserDoc(t, "sm-user-errors", `{"Version":"2012-10-17","Statement":[`+
		`{"Effect":"Allow","Action":["secretsmanager:GetSecretValue","secretsmanager:CreateSecret"],"Resource":"*"},`+
		`{"Effect":"Allow","Action":["kms:Decrypt","kms:GenerateDataKey"],"Resource":"`+keyARN+`"}]}`)

	if _, err := h.keyP.DisableKey(context.Background(), &model.NormalizedRequest{
		Service: "kms", AccountID: "000000000000", Region: "us-east-1",
		Params:     map[string]any{"KeyId": keyID},
		ResourceID: arn.ResourceID("us-east-1", "000000000000"),
	}); err != nil {
		t.Fatalf("DisableKey: %v", err)
	}
	nr, codec, filterPE := h.executeJSONTarget(t, "secretsmanager", "secretsmanager.GetSecretValue", map[string]any{
		"SecretId": secretARN,
	}, userKey, userSecret)
	if filterPE != nil {
		t.Fatalf("filter denied: %+v", filterPE)
	}
	_, err := h.invokeRoute(t, h.secretP.Routes(), "Secret.GetSecretValue", nr)
	pe := providerErrorOf(t, err)
	if pe.Code != "DecryptionFailure" || pe.HTTPStatus != 400 || !strings.Contains(pe.Message, "disabled") {
		t.Fatalf("disabled key decrypt error = %+v", pe)
	}
	status, _, body := encodeErrorResponse(t, h.adapter, nr, codec, pe, nr == nil)
	if status != 400 || !strings.Contains(string(body), "DecryptionFailure") {
		t.Fatalf("decrypt error envelope status=%d body=%s", status, body)
	}

	createDisabledNR, _, filterPE := h.executeJSONTarget(t, "secretsmanager", "secretsmanager.CreateSecret", map[string]any{
		"Name": "sm/disabled", "KmsKeyId": keyID, "SecretString": "x",
	}, userKey, userSecret)
	if filterPE != nil {
		t.Fatalf("filter denied: %+v", filterPE)
	}
	_, err = h.invokeRoute(t, h.secretP.Routes(), "Secret.CreateSecret", createDisabledNR)
	pe = providerErrorOf(t, err)
	if pe.Code != "EncryptionFailure" || pe.HTTPStatus != 400 || !strings.Contains(pe.Message, "disabled") {
		t.Fatalf("disabled key encrypt error = %+v", pe)
	}

	// Missing KMS key maps to EncryptionFailure/DecryptionFailure on create.
	missingKeyARN := "arn:aws:kms:us-east-1:000000000000:key/00000000-0000-0000-0000-000000000000"
	missingNR, _, filterPE := h.executeJSONTarget(t, "secretsmanager", "secretsmanager.CreateSecret", map[string]any{
		"Name": "sm/missing", "KmsKeyId": missingKeyARN, "SecretString": "x",
	}, userKey, userSecret)
	if filterPE != nil {
		t.Fatalf("filter denied: %+v", filterPE)
	}
	_, err = h.invokeRoute(t, h.secretP.Routes(), "Secret.CreateSecret", missingNR)
	pe = providerErrorOf(t, err)
	if pe.Code != "EncryptionFailure" || !strings.Contains(pe.Message, "does not exist") {
		t.Fatalf("missing key encrypt error = %+v", pe)
	}

	// Missing key metadata on read maps to DecryptionFailure.
	origKMSKeys := h.filter.KMSKeys
	h.filter.KMSKeys = missingKMSInfoProvider{}
	nr, _, filterPE = h.executeJSONTarget(t, "secretsmanager", "secretsmanager.GetSecretValue", map[string]any{
		"SecretId": secretARN,
	}, userKey, userSecret)
	if filterPE != nil {
		t.Fatalf("filter denied: %+v", filterPE)
	}
	_, err = h.invokeRoute(t, h.secretP.Routes(), "Secret.GetSecretValue", nr)
	pe = providerErrorOf(t, err)
	if pe.Code != "DecryptionFailure" || !strings.Contains(pe.Message, "does not exist") {
		t.Fatalf("missing key decrypt error = %+v", pe)
	}
	h.filter.KMSKeys = origKMSKeys

	// Flag-off parity: restrictive key policy is ignored and no KMS authorizer
	// is attached for Secrets Manager create/get.
	off := newEnforcementHarness(t, false, false)
	offKeyID, _ := off.createKMSKey(t, "")
	off.s3SetKeyPolicy(t, offKeyID, `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"kms:*","Resource":"*"}]}`)
	offNR, _, offFilterPE := off.executeJSONTarget(t, "secretsmanager", "secretsmanager.CreateSecret", map[string]any{
		"Name": "sm/off", "KmsKeyId": offKeyID, "SecretString": "offvalue",
	}, "test", "test")
	if offFilterPE != nil {
		t.Fatalf("flag-off create filter error: %+v", offFilterPE)
	}
	if offNR.AuthorizeKMS != nil {
		t.Fatal("flag-off request must not attach a KMS authorizer")
	}
	offCreate, err := off.invokeRoute(t, off.secretP.Routes(), "Secret.CreateSecret", offNR)
	if err != nil {
		t.Fatalf("flag-off CreateSecret failed: %v", err)
	}
	offARN := offCreate.Data["ARN"].(string)
	offGetNR, _, offFilterPE := off.executeJSONTarget(t, "secretsmanager", "secretsmanager.GetSecretValue", map[string]any{
		"SecretId": offARN,
	}, "test", "test")
	if offFilterPE != nil {
		t.Fatalf("flag-off get filter error: %+v", offFilterPE)
	}
	offGet, err := off.invokeRoute(t, off.secretP.Routes(), "Secret.GetSecretValue", offGetNR)
	if err != nil {
		t.Fatalf("flag-off GetSecretValue failed: %v", err)
	}
	if got := offGet.Data["SecretString"]; got != "offvalue" {
		t.Fatalf("flag-off secret value = %v", got)
	}
}

func TestInternalKMSSecretsValidationOnlyAndDuplicatePrecedence(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	keyID, keyARN := h.createKMSKey(t, "")
	h.createSecretDirect(t, "sm/dup", keyID, "existing")
	_, userKey, userSecret := h.createUser(t, "sm-validate")

	// Duplicate-name error wins over missing KMS authorization.
	h.setUserDoc(t, "sm-validate", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"secretsmanager:CreateSecret","Resource":"*"}]}`)
	dupNR, _, filterPE := h.executeJSONTarget(t, "secretsmanager", "secretsmanager.CreateSecret", map[string]any{
		"Name": "sm/dup", "KmsKeyId": keyID, "SecretString": "replacement",
	}, userKey, userSecret)
	if filterPE != nil {
		t.Fatalf("filter denied duplicate create: %+v", filterPE)
	}
	_, err := h.invokeRoute(t, h.secretP.Routes(), "Secret.CreateSecret", dupNR)
	if pe := providerErrorOf(t, err); pe.Code != "ResourceExistsException" {
		t.Fatalf("duplicate CreateSecret without KMS permission = %+v", pe)
	}

	validationCondition := `"Condition":{"StringLike":{"kms:EncryptionContext:SecretARN":"arn:aws:secretsmanager:us-east-1:000000000000:secret:sm/validate-*"},"StringEquals":{"kms:EncryptionContext:SecretVersionId":"RequestToValidateKeyAccess","aws:ViaAWSService":"true","kms:ViaService":"secretsmanager.us-east-1.amazonaws.com","kms:CallerAccount":"000000000000"}}`
	bothActions := `{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Action":"secretsmanager:CreateSecret","Resource":"*"},` +
		`{"Effect":"Allow","Action":["kms:GenerateDataKey","kms:Decrypt"],"Resource":"` + keyARN + `",` + validationCondition + `}]}`
	h.setUserDoc(t, "sm-validate", bothActions)
	nr, _, filterPE := h.executeJSONTarget(t, "secretsmanager", "secretsmanager.CreateSecret", map[string]any{
		"Name": "sm/validate-ok", "KmsKeyId": keyID,
	}, userKey, userSecret)
	if filterPE != nil {
		t.Fatalf("filter denied validation-only create: %+v", filterPE)
	}
	if _, err := h.invokeRoute(t, h.secretP.Routes(), "Secret.CreateSecret", nr); err != nil {
		t.Fatalf("validation-only CreateSecret with both KMS actions denied: %v", err)
	}

	// Missing validation Decrypt denies even with GenerateDataKey allowed.
	noDecrypt := `{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Action":"secretsmanager:CreateSecret","Resource":"*"},` +
		`{"Effect":"Allow","Action":"kms:GenerateDataKey","Resource":"` + keyARN + `",` + validationCondition + `}]}`
	h.setUserDoc(t, "sm-validate", noDecrypt)
	nr, _, filterPE = h.executeJSONTarget(t, "secretsmanager", "secretsmanager.CreateSecret", map[string]any{
		"Name": "sm/validate-no-decrypt", "KmsKeyId": keyID,
	}, userKey, userSecret)
	if filterPE != nil {
		t.Fatalf("filter denied: %+v", filterPE)
	}
	_, err = h.invokeRoute(t, h.secretP.Routes(), "Secret.CreateSecret", nr)
	if pe := providerErrorOf(t, err); pe.Code != "AccessDeniedException" || !strings.Contains(pe.Message, "kms:Decrypt") {
		t.Fatalf("validation without kms:Decrypt = %+v", pe)
	}

	// Missing validation GenerateDataKey denies even with Decrypt allowed.
	noGen := `{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Action":"secretsmanager:CreateSecret","Resource":"*"},` +
		`{"Effect":"Allow","Action":"kms:Decrypt","Resource":"` + keyARN + `",` + validationCondition + `}]}`
	h.setUserDoc(t, "sm-validate", noGen)
	nr, _, filterPE = h.executeJSONTarget(t, "secretsmanager", "secretsmanager.CreateSecret", map[string]any{
		"Name": "sm/validate-no-gen", "KmsKeyId": keyID,
	}, userKey, userSecret)
	if filterPE != nil {
		t.Fatalf("filter denied: %+v", filterPE)
	}
	_, err = h.invokeRoute(t, h.secretP.Routes(), "Secret.CreateSecret", nr)
	if pe := providerErrorOf(t, err); pe.Code != "AccessDeniedException" || !strings.Contains(pe.Message, "kms:GenerateDataKey") {
		t.Fatalf("validation without kms:GenerateDataKey = %+v", pe)
	}

	// Validation encryption context must carry RequestToValidateKeyAccess.
	wrongVersion := strings.Replace(bothActions, "RequestToValidateKeyAccess", "wrong-version", 1)
	h.setUserDoc(t, "sm-validate", wrongVersion)
	nr, _, filterPE = h.executeJSONTarget(t, "secretsmanager", "secretsmanager.CreateSecret", map[string]any{
		"Name": "sm/validate-wrong-context", "KmsKeyId": keyID,
	}, userKey, userSecret)
	if filterPE != nil {
		t.Fatalf("filter denied: %+v", filterPE)
	}
	_, err = h.invokeRoute(t, h.secretP.Routes(), "Secret.CreateSecret", nr)
	if pe := providerErrorOf(t, err); pe.Code != "AccessDeniedException" {
		t.Fatalf("validation wrong encryption context = %+v", pe)
	}
}

func TestInternalKMSSecretsKeyChangeReencryptsVersions(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	key1ID, key1ARN := h.createKMSKey(t, "")
	key2ID, key2ARN := h.createKMSKey(t, "")
	secretARN := h.createSecretDirect(t, "sm/rotate", key1ID, "v1")

	// Add a second version under key1 so both AWSCURRENT and AWSPREVIOUS exist.
	putNR := &model.NormalizedRequest{
		Service: "secretsmanager", Cloud: model.CloudAWS,
		AccountID: "000000000000", Region: "us-east-1",
		Params:     map[string]any{"SecretId": secretARN, "SecretString": "v2"},
		ResourceID: arn.ResourceID("us-east-1", "000000000000"),
	}
	if _, err := h.invokeRoute(t, h.secretP.Routes(), "Secret.PutSecretValue", putNR); err != nil {
		t.Fatalf("setup PutSecretValue: %v", err)
	}

	_, userKey, userSecret := h.createUser(t, "sm-keychange")
	update := func(params map[string]any, key, secret string) (*model.NormalizedRequest, *model.ProviderError) {
		t.Helper()
		nr, _, filterPE := h.executeJSONTarget(t, "secretsmanager", "secretsmanager.UpdateSecret", params, key, secret)
		if filterPE != nil {
			return nr, filterPE
		}
		if _, err := h.invokeRoute(t, h.secretP.Routes(), "Secret.UpdateSecret", nr); err != nil {
			return nr, providerErrorOf(t, err)
		}
		return nr, nil
	}

	// Changing the key requires Decrypt on the old key for existing versions.
	noOldDecrypt := `{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Action":["secretsmanager:UpdateSecret","secretsmanager:GetSecretValue","secretsmanager:DescribeSecret"],"Resource":"*"},` +
		`{"Effect":"Allow","Action":["kms:GenerateDataKey","kms:Decrypt"],"Resource":"` + key2ARN + `"}]}`
	h.setUserDoc(t, "sm-keychange", noOldDecrypt)
	if _, pe := update(map[string]any{"SecretId": secretARN, "KmsKeyId": key2ID}, userKey, userSecret); pe == nil || pe.Code != "AccessDeniedException" || !strings.Contains(pe.Message, "kms:Decrypt") || !strings.Contains(pe.Message, key1ARN) {
		t.Fatalf("key change without old-key Decrypt = %+v", pe)
	}

	// Changing the key requires validation Decrypt on the new key as well.
	noNewValidationDecrypt := `{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Action":"secretsmanager:UpdateSecret","Resource":"*"},` +
		`{"Effect":"Allow","Action":"kms:Decrypt","Resource":"` + key1ARN + `"},` +
		`{"Effect":"Allow","Action":"kms:GenerateDataKey","Resource":"` + key2ARN + `"}]}`
	h.setUserDoc(t, "sm-keychange", noNewValidationDecrypt)
	if _, pe := update(map[string]any{"SecretId": secretARN, "KmsKeyId": key2ID}, userKey, userSecret); pe == nil || pe.Code != "AccessDeniedException" || !strings.Contains(pe.Message, "kms:Decrypt") || !strings.Contains(pe.Message, key2ARN) {
		t.Fatalf("key change without new-key validation Decrypt = %+v", pe)
	}

	// Full authorization: old-key Decrypt, new-key validation GenerateDataKey +
	// Decrypt (RequestToValidateKeyAccess), and new-key GenerateDataKey for
	// re-encrypting existing versions.
	successPolicy := `{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Action":["secretsmanager:UpdateSecret","secretsmanager:GetSecretValue","secretsmanager:DescribeSecret"],"Resource":"*"},` +
		`{"Effect":"Allow","Action":"kms:Decrypt","Resource":"` + key1ARN + `"},` +
		`{"Effect":"Allow","Action":"kms:Decrypt","Resource":"` + key2ARN + `","Condition":{"StringEquals":{"kms:EncryptionContext:SecretARN":"` + secretARN + `","kms:EncryptionContext:SecretVersionId":"RequestToValidateKeyAccess","kms:ViaService":"secretsmanager.us-east-1.amazonaws.com"}}},` +
		`{"Effect":"Allow","Action":"kms:GenerateDataKey","Resource":"` + key2ARN + `","Condition":{"StringEquals":{"kms:EncryptionContext:SecretARN":"` + secretARN + `","kms:ViaService":"secretsmanager.us-east-1.amazonaws.com"}}}]}`
	h.setUserDoc(t, "sm-keychange", successPolicy)
	if _, pe := update(map[string]any{"SecretId": secretARN, "KmsKeyId": key2ID}, userKey, userSecret); pe != nil {
		t.Fatalf("key change with full authorization denied: %+v", pe)
	}
	desc, err := h.invokeRoute(t, h.secretP.Routes(), "Secret.DescribeSecret", &model.NormalizedRequest{
		Service: "secretsmanager", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{"SecretId": secretARN}, ResourceID: arn.ResourceID("us-east-1", "000000000000"),
	})
	if err != nil {
		t.Fatalf("DescribeSecret: %v", err)
	}
	if got := desc.Data["KmsKeyId"]; got != key2ID {
		t.Fatalf("DescribeSecret KmsKeyId = %v, want %s", got, key2ID)
	}

	// Disable the old key and remove old-key permissions from the caller. Both
	// current and previous versions must still decrypt via the re-encrypted key2.
	if _, err := h.keyP.DisableKey(context.Background(), &model.NormalizedRequest{
		Service: "kms", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{"KeyId": key1ID}, ResourceID: arn.ResourceID("us-east-1", "000000000000"),
	}); err != nil {
		t.Fatalf("DisableKey key1: %v", err)
	}
	getOnlyKey2 := `{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Action":"secretsmanager:GetSecretValue","Resource":"*"},` +
		`{"Effect":"Allow","Action":"kms:Decrypt","Resource":"` + key2ARN + `"}]}`
	h.setUserDoc(t, "sm-keychange", getOnlyKey2)
	get := func(params map[string]any) (*model.ProviderResponse, *model.ProviderError) {
		t.Helper()
		nr, _, filterPE := h.executeJSONTarget(t, "secretsmanager", "secretsmanager.GetSecretValue", params, userKey, userSecret)
		if filterPE != nil {
			return nil, filterPE
		}
		resp, err := h.invokeRoute(t, h.secretP.Routes(), "Secret.GetSecretValue", nr)
		if err != nil {
			return nil, providerErrorOf(t, err)
		}
		return resp, nil
	}
	resp, pe := get(map[string]any{"SecretId": secretARN})
	if pe != nil || resp.Data["SecretString"] != "v2" {
		t.Fatalf("current version after key change = resp=%v pe=%+v", resp, pe)
	}
	resp, pe = get(map[string]any{"SecretId": secretARN, "VersionStage": "AWSPREVIOUS"})
	if pe != nil || resp.Data["SecretString"] != "v1" {
		t.Fatalf("previous version after key change = resp=%v pe=%+v", resp, pe)
	}

	// Combined KmsKeyId + SecretString also runs validation on the new key.
	if _, err := h.keyP.EnableKey(context.Background(), &model.NormalizedRequest{
		Service: "kms", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{"KeyId": key1ID}, ResourceID: arn.ResourceID("us-east-1", "000000000000"),
	}); err != nil {
		t.Fatalf("EnableKey key1: %v", err)
	}
	combinedARN := h.createSecretDirect(t, "sm/combined", key1ID, "old")
	setUserPolicy := func(doc string) { h.setUserDoc(t, "sm-keychange", doc) }
	setUserPolicy(`{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Action":"secretsmanager:UpdateSecret","Resource":"*"},` +
		`{"Effect":"Allow","Action":"kms:Decrypt","Resource":"` + key1ARN + `"},` +
		`{"Effect":"Allow","Action":"kms:GenerateDataKey","Resource":"` + key2ARN + `"}]}`)
	if _, pe := update(map[string]any{"SecretId": combinedARN, "KmsKeyId": key2ID, "SecretString": "new"}, userKey, userSecret); pe == nil || pe.Code != "AccessDeniedException" || !strings.Contains(pe.Message, "kms:Decrypt") || !strings.Contains(pe.Message, key2ARN) {
		t.Fatalf("combined update without validation Decrypt = %+v", pe)
	}
	setUserPolicy(`{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Action":"secretsmanager:UpdateSecret","Resource":"*"},` +
		`{"Effect":"Allow","Action":"kms:Decrypt","Resource":"` + key1ARN + `"},` +
		`{"Effect":"Allow","Action":["kms:GenerateDataKey","kms:Decrypt"],"Resource":"` + key2ARN + `"}]}`)
	if _, pe := update(map[string]any{"SecretId": combinedARN, "KmsKeyId": key2ID, "SecretString": "new"}, userKey, userSecret); pe != nil {
		t.Fatalf("combined key change + value denied: %+v", pe)
	}
	setUserPolicy(`{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Action":"secretsmanager:GetSecretValue","Resource":"*"},` +
		`{"Effect":"Allow","Action":"kms:Decrypt","Resource":"` + key2ARN + `"}]}`)
	resp, pe = get(map[string]any{"SecretId": combinedARN})
	if pe != nil || resp.Data["SecretString"] != "new" {
		t.Fatalf("combined update value = resp=%v pe=%+v", resp, pe)
	}
}

func TestInternalKMSSecretsBatchPerSecretDenial(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	key1ID, key1ARN := h.createKMSKey(t, "")
	key2ID, _ := h.createKMSKey(t, "")
	secretA := h.createSecretDirect(t, "sm/batch-a", key1ID, "alpha")
	secretB := h.createSecretDirect(t, "sm/batch-b", key2ID, "bravo")
	_, userKey, userSecret := h.createUser(t, "sm-batch")
	h.setUserDoc(t, "sm-batch", `{"Version":"2012-10-17","Statement":[`+
		`{"Effect":"Allow","Action":["secretsmanager:BatchGetSecretValue","secretsmanager:GetSecretValue"],"Resource":"*"},`+
		`{"Effect":"Allow","Action":"kms:Decrypt","Resource":"`+key1ARN+`","Condition":{"StringEquals":{"kms:ViaService":"secretsmanager.us-east-1.amazonaws.com","kms:CallerAccount":"000000000000"}}}]}`)
	nr, _, filterPE := h.executeJSONTarget(t, "secretsmanager", "secretsmanager.BatchGetSecretValue", map[string]any{
		"SecretIdList": []string{secretA, secretB},
	}, userKey, userSecret)
	if filterPE != nil {
		t.Fatalf("BatchGetSecretValue filter denied: %+v", filterPE)
	}
	resp, err := h.invokeRoute(t, h.secretP.Routes(), "Secret.BatchGetSecretValue", nr)
	if err != nil {
		t.Fatalf("BatchGetSecretValue: %v", err)
	}
	values := resp.Data["SecretValues"].([]map[string]any)
	errs := resp.Data["Errors"].([]map[string]any)
	if len(values) != 1 || values[0]["ARN"] != secretA || values[0]["SecretString"] != "alpha" {
		t.Fatalf("BatchGetSecretValue values = %#v", values)
	}
	if len(errs) != 1 || errs[0]["SecretId"] != secretB || errs[0]["ErrorCode"] != "AccessDeniedException" {
		t.Fatalf("BatchGetSecretValue errors = %#v", errs)
	}
	if msg, _ := errs[0]["Message"].(string); !strings.Contains(msg, "kms:Decrypt") {
		t.Fatalf("BatchGetSecretValue error message = %q", msg)
	}
}

func TestInternalKMSSecretReferenceBridgeKMSPropagation(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	keyID, keyARN := h.createKMSKey(t, "")
	secretARN := h.createSecretDirect(t, "sm/ref", keyID, "bridged-secret")
	h.paramP.SetSecretGetter(h.secretP)
	h.paramP.SetSecretARNResolver(h.secretP)
	_, userKey, userSecret := h.createUser(t, "ssm-bridge")

	basePolicy := `{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Action":"ssm:GetParameter","Resource":"*"},` +
		`{"Effect":"Allow","Action":"secretsmanager:GetSecretValue","Resource":"*"}]}`
	h.setUserDoc(t, "ssm-bridge", basePolicy)
	bridge := func() (*model.ProviderResponse, *model.ProviderError) {
		t.Helper()
		nr, _, filterPE := h.executeJSONTarget(t, "ssm", "AmazonSSM.GetParameter", map[string]any{
			"Name": "/aws/reference/secretsmanager/sm/ref", "WithDecryption": true,
		}, userKey, userSecret)
		if filterPE != nil {
			return nil, filterPE
		}
		resp, err := h.invokeRoute(t, h.paramP.Routes(), "Parameter.GetParameter", nr)
		if err != nil {
			return nil, providerErrorOf(t, err)
		}
		return resp, nil
	}
	if _, pe := bridge(); pe == nil || pe.Code != "AccessDeniedException" || !strings.Contains(pe.Message, "kms:Decrypt") {
		t.Fatalf("SSM secret bridge without kms:Decrypt = %+v", pe)
	}

	bridgePolicy := `{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Action":"ssm:GetParameter","Resource":"*"},` +
		`{"Effect":"Allow","Action":"secretsmanager:GetSecretValue","Resource":"*"},` +
		`{"Effect":"Allow","Action":"kms:Decrypt","Resource":"` + keyARN + `","Condition":{"StringEquals":{"aws:ViaAWSService":"true","kms:ViaService":"secretsmanager.us-east-1.amazonaws.com","kms:CallerAccount":"000000000000","kms:EncryptionContext:SecretARN":"` + secretARN + `"}}}]}`
	h.setUserDoc(t, "ssm-bridge", bridgePolicy)
	resp, pe := bridge()
	if pe != nil {
		t.Fatalf("SSM secret bridge with kms:Decrypt denied: %+v", pe)
	}
	if got := resp.Data["Parameter"].(map[string]any)["Value"]; got != "bridged-secret" {
		t.Fatalf("SSM secret bridge value = %v", got)
	}

	wrongVia := strings.Replace(bridgePolicy, "secretsmanager.us-east-1.amazonaws.com", "ssm.us-east-1.amazonaws.com", 1)
	h.setUserDoc(t, "ssm-bridge", wrongVia)
	if _, pe := bridge(); pe == nil || pe.Code != "AccessDeniedException" {
		t.Fatalf("SSM secret bridge wrong ViaService = %+v", pe)
	}
}

func TestInternalKMSAuthorizeCrossAccountKeyAndGrant(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	ctx := context.Background()
	const foreignAccount = "222222222222"
	keyResp, err := h.keyP.CreateKey(ctx, &model.NormalizedRequest{
		Service: "kms", AccountID: foreignAccount, Region: "us-east-1",
		Params: map[string]any{}, ResourceID: arn.ResourceID("us-east-1", foreignAccount),
	})
	if err != nil {
		t.Fatalf("CreateKey foreign: %v", err)
	}
	meta := keyResp.Data["KeyMetadata"].(map[string]any)
	foreignKeyID := meta["KeyId"].(string)
	foreignKeyARN := meta["Arn"].(string)
	putForeignPolicy := func(policy string) {
		t.Helper()
		if _, err := h.keyP.PutKeyPolicy(ctx, &model.NormalizedRequest{
			Service: "kms", AccountID: foreignAccount, Region: "us-east-1",
			Params:     map[string]any{"KeyId": foreignKeyID, "PolicyName": "default", "Policy": policy},
			ResourceID: arn.ResourceID("us-east-1", foreignAccount),
		}); err != nil {
			t.Fatalf("PutKeyPolicy foreign: %v", err)
		}
	}
	// Parameter in the caller account encrypted with the foreign-account key.
	h.putSecureParameterDirect(t, "/cross/secret", foreignKeyARN, "cross-value")
	paramARN := "arn:aws:ssm:us-east-1:000000000000:parameter/cross/secret"
	userARN, userKey, userSecret := h.createUser(t, "cross-reader")
	getCross := func() (*model.ProviderResponse, *model.ProviderError) {
		t.Helper()
		nr, _, filterPE := h.executeJSONTarget(t, "ssm", "AmazonSSM.GetParameter", map[string]any{
			"Name": "/cross/secret", "WithDecryption": true,
		}, userKey, userSecret)
		if filterPE != nil {
			return nil, filterPE
		}
		resp, err := h.invokeRoute(t, h.paramP.Routes(), "Parameter.GetParameter", nr)
		if err != nil {
			return nil, providerErrorOf(t, err)
		}
		return resp, nil
	}
	h.setUserDoc(t, "cross-reader", `{"Version":"2012-10-17","Statement":[`+
		`{"Effect":"Allow","Action":"ssm:GetParameter","Resource":"*"},`+
		`{"Effect":"Allow","Action":"kms:Decrypt","Resource":"`+foreignKeyARN+`"}]}`)

	// Default key policy delegates only to the foreign account; a cross-account
	// caller needs both identity and key-policy allows.
	if _, pe := getCross(); pe == nil || pe.Code != "AccessDeniedException" {
		t.Fatalf("cross-account key without key policy allow = %+v", pe)
	}
	putForeignPolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:root"},"Action":"kms:Decrypt","Resource":"*"}]}`)
	resp, pe := getCross()
	if pe != nil || resp.Data["Parameter"].(map[string]any)["Value"] != "cross-value" {
		t.Fatalf("cross-account key with both-side allows = resp=%v pe=%+v", resp, pe)
	}

	// A direct cross-account grant allows the caller even without an identity
	// kms:Decrypt allow, subject to its encryption-context constraint.
	putForeignPolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::222222222222:root"},"Action":"kms:*","Resource":"*"}]}`)
	h.setUserDoc(t, "cross-reader", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"ssm:GetParameter","Resource":"*"}]}`)
	if _, err := h.keyP.CreateGrant(ctx, &model.NormalizedRequest{
		Service: "kms", AccountID: foreignAccount, Region: "us-east-1",
		Params: map[string]any{
			"KeyId": foreignKeyID, "GranteePrincipal": userARN, "Operations": []any{"Decrypt"},
			"Constraints": map[string]any{"EncryptionContextEquals": map[string]any{"PARAMETER_ARN": paramARN}},
		},
		ResourceID: arn.ResourceID("us-east-1", foreignAccount),
	}); err != nil {
		t.Fatalf("CreateGrant foreign: %v", err)
	}
	resp, pe = getCross()
	if pe != nil || resp.Data["Parameter"].(map[string]any)["Value"] != "cross-value" {
		t.Fatalf("cross-account grant allow = resp=%v pe=%+v", resp, pe)
	}
	// A different parameter ARN does not satisfy the grant constraint.
	h.putSecureParameterDirect(t, "/cross/other", foreignKeyARN, "other-value")
	nr2, _, filterPE := h.executeJSONTarget(t, "ssm", "AmazonSSM.GetParameter", map[string]any{
		"Name": "/cross/other", "WithDecryption": true,
	}, userKey, userSecret)
	if filterPE != nil {
		t.Fatalf("cross-account other filter denied: %+v", filterPE)
	}
	if _, err := h.invokeRoute(t, h.paramP.Routes(), "Parameter.GetParameter", nr2); err == nil {
		t.Fatal("cross-account grant constraint mismatch should deny")
	}
}
