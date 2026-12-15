package aws

import (
	"context"
	"strings"
	"testing"

	"jaiscloud/internal/aws/arn"
	"jaiscloud/internal/model"
)

func ssmPathResult(t *testing.T, h *enforcementHarness, key, secret string, params map[string]any) (map[string]any, *model.ProviderError, error) {
	t.Helper()
	nr, _, pe := h.executeJSONTarget(t, "ssm", "AmazonSSM.GetParametersByPath", params, key, secret)
	if pe != nil {
		return nil, pe, nil
	}
	resp, err := h.invokeRoute(t, h.paramP.Routes(), "Parameter.GetParametersByPath", nr)
	if err != nil {
		return nil, nil, err
	}
	return resp.Data, nil, nil
}

func ssmPathNames(t *testing.T, data map[string]any) []string {
	t.Helper()
	var names []string
	for _, raw := range data["Parameters"].([]map[string]any) {
		names = append(names, raw["Name"].(string))
	}
	return names
}

func TestSSMGetParametersByPathPerParameterAuthorization(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	h.putStringParameterDirect(t, "/app/public", "public-value")
	h.putStringParameterDirect(t, "/app/secret", "secret-value")
	h.putStringParameterDirect(t, "/app/sub/deep", "deep-value")
	h.putStringParameterDirect(t, "/other/x", "other-value")

	_, key, secret := h.createUser(t, "ssm-path-reader")
	h.putUserPolicy(t, "ssm-path-reader", "path", `{
		"Version":"2012-10-17","Statement":[
			{"Effect":"Allow","Action":"ssm:GetParametersByPath","Resource":"arn:aws:ssm:us-east-1:000000000000:parameter/app/*"},
			{"Effect":"Deny","Action":"ssm:GetParametersByPath","Resource":"arn:aws:ssm:us-east-1:000000000000:parameter/app/secret"}
		]}`)

	data, pe, err := ssmPathResult(t, h, key, secret, map[string]any{
		"Path": "/app/", "Recursive": true,
	})
	if pe != nil || err != nil {
		t.Fatalf("GetParametersByPath /app/: pe=%+v err=%v", pe, err)
	}
	names := ssmPathNames(t, data)
	if len(names) != 2 || names[0] != "/app/public" || names[1] != "/app/sub/deep" {
		t.Fatalf("GetParametersByPath names = %#v", names)
	}
	for _, raw := range data["Parameters"].([]map[string]any) {
		if raw["Value"] == "secret-value" {
			t.Fatalf("explicitly denied parameter value leaked: %#v", raw)
		}
	}

	// The path/subtree wildcard check still denies a path outside the grant.
	_, pe, err = ssmPathResult(t, h, key, secret, map[string]any{
		"Path": "/other/", "Recursive": true,
	})
	if err != nil {
		t.Fatalf("GetParametersByPath /other/ provider error: %v", err)
	}
	if pe == nil || pe.Code != "AccessDeniedException" || pe.HTTPStatus != 400 ||
		!strings.Contains(pe.Message, "ssm:GetParametersByPath") {
		t.Fatalf("GetParametersByPath /other/ filter error = %+v", pe)
	}

	// Root path wildcard works while an exact parameter deny still filters.
	_, rootKey, rootSecret := h.createUser(t, "ssm-root-reader")
	h.putUserPolicy(t, "ssm-root-reader", "root", `{
		"Version":"2012-10-17","Statement":[
			{"Effect":"Allow","Action":"ssm:GetParametersByPath","Resource":"arn:aws:ssm:us-east-1:000000000000:parameter/*"},
			{"Effect":"Deny","Action":"ssm:GetParametersByPath","Resource":"arn:aws:ssm:us-east-1:000000000000:parameter/app/secret"}
		]}`)
	data, pe, err = ssmPathResult(t, h, rootKey, rootSecret, map[string]any{
		"Path": "/", "Recursive": true,
	})
	if pe != nil || err != nil {
		t.Fatalf("GetParametersByPath root: pe=%+v err=%v", pe, err)
	}
	names = ssmPathNames(t, data)
	if len(names) != 3 || names[0] != "/app/public" || names[1] != "/app/sub/deep" || names[2] != "/other/x" {
		t.Fatalf("GetParametersByPath root names = %#v", names)
	}
}

func TestSSMGetParametersByPathResourcePolicyUpdateDeleteImmediate(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	ctx := context.Background()
	h.putStringParameterDirect(t, "/rp/allowed", "allowed-value")
	h.putStringParameterDirect(t, "/rp/blocked", "blocked-value")
	blockedARN := "arn:aws:ssm:us-east-1:000000000000:parameter/rp/blocked"

	_, key, secret := h.createUser(t, "ssm-rp-reader")
	h.putUserPolicy(t, "ssm-rp-reader", "path", `{
		"Version":"2012-10-17","Statement":[
			{"Effect":"Allow","Action":"ssm:GetParametersByPath","Resource":"arn:aws:ssm:us-east-1:000000000000:parameter/rp/*"}
		]}`)
	rpNR := func(action string, params map[string]any) *model.NormalizedRequest {
		return &model.NormalizedRequest{
			Service: "ssm", Action: action, Cloud: model.CloudAWS,
			AccountID: "000000000000", Region: "us-east-1", Params: params,
			ResourceID: arn.ResourceID("us-east-1", "000000000000"),
		}
	}
	denyDoc := func(resourceARN string) string {
		return `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"ssm:GetParametersByPath","Resource":"` + resourceARN + `"}]}`
	}
	allowDoc := func(resourceARN string) string {
		return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"ssm:GetParametersByPath","Resource":"` + resourceARN + `"}]}`
	}
	routes := h.paramP.Routes()
	if _, err := routes["Parameter.PutResourcePolicy"](ctx, rpNR("PutResourcePolicy", map[string]any{
		"ResourceArn": blockedARN, "Policy": denyDoc(blockedARN),
	})); err != nil {
		t.Fatalf("PutResourcePolicy deny blocked: %v", err)
	}
	list := func() []string {
		t.Helper()
		data, pe, err := ssmPathResult(t, h, key, secret, map[string]any{"Path": "/rp/", "Recursive": true})
		if pe != nil || err != nil {
			t.Fatalf("GetParametersByPath /rp/: pe=%+v err=%v", pe, err)
		}
		return ssmPathNames(t, data)
	}
	if names := list(); len(names) != 1 || names[0] != "/rp/allowed" {
		t.Fatalf("with deny on blocked = %#v", names)
	}
	// Updating the policy takes effect on the next listing.
	if _, err := routes["Parameter.PutResourcePolicy"](ctx, rpNR("PutResourcePolicy", map[string]any{
		"ResourceArn": blockedARN, "Policy": allowDoc(blockedARN),
	})); err != nil {
		t.Fatalf("PutResourcePolicy allow blocked: %v", err)
	}
	if names := list(); len(names) != 2 || names[0] != "/rp/allowed" || names[1] != "/rp/blocked" {
		t.Fatalf("with updated allow policy = %#v", names)
	}
	if _, err := routes["Parameter.PutResourcePolicy"](ctx, rpNR("PutResourcePolicy", map[string]any{
		"ResourceArn": blockedARN, "Policy": denyDoc(blockedARN),
	})); err != nil {
		t.Fatalf("PutResourcePolicy deny blocked again: %v", err)
	}
	if names := list(); len(names) != 1 || names[0] != "/rp/allowed" {
		t.Fatalf("with re-added deny on blocked = %#v", names)
	}
	// Deleting the policy restores the full listing.
	if _, err := routes["Parameter.DeleteResourcePolicy"](ctx, rpNR("DeleteResourcePolicy", map[string]any{
		"ResourceArn": blockedARN,
	})); err != nil {
		t.Fatalf("DeleteResourcePolicy: %v", err)
	}
	if names := list(); len(names) != 2 || names[0] != "/rp/allowed" || names[1] != "/rp/blocked" {
		t.Fatalf("after policy deletion = %#v", names)
	}
}

func TestSSMGetParametersByPathPaginationWithFiltering(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	for _, name := range []string{"/pg/a", "/pg/b", "/pg/c", "/pg/d", "/pg/e", "/pg/f"} {
		h.putStringParameterDirect(t, name, "v-"+name)
	}
	_, key, secret := h.createUser(t, "ssm-pg-reader")
	h.putUserPolicy(t, "ssm-pg-reader", "path", `{
		"Version":"2012-10-17","Statement":[
			{"Effect":"Allow","Action":"ssm:GetParametersByPath","Resource":"arn:aws:ssm:us-east-1:000000000000:parameter/pg/*"},
			{"Effect":"Deny","Action":"ssm:GetParametersByPath","Resource":"arn:aws:ssm:us-east-1:000000000000:parameter/pg/c"}
		]}`)

	var all []string
	token := ""
	pages := 0
	for {
		params := map[string]any{"Path": "/pg/", "Recursive": true, "MaxResults": float64(2)}
		if token != "" {
			params["NextToken"] = token
		}
		data, pe, err := ssmPathResult(t, h, key, secret, params)
		if pe != nil || err != nil {
			t.Fatalf("GetParametersByPath page %d: pe=%+v err=%v", pages, pe, err)
		}
		names := ssmPathNames(t, data)
		if len(names) > 2 {
			t.Fatalf("page %d exceeded MaxResults: %#v", pages, names)
		}
		all = append(all, names...)
		token, _ = data["NextToken"].(string)
		pages++
		if token == "" {
			break
		}
		if pages > 4 {
			t.Fatal("pagination did not terminate")
		}
	}
	if pages != 3 {
		t.Fatalf("pages = %d want 3", pages)
	}
	want := []string{"/pg/a", "/pg/b", "/pg/d", "/pg/e", "/pg/f"}
	if len(all) != len(want) {
		t.Fatalf("all names = %#v want %#v", all, want)
	}
	for i := range want {
		if all[i] != want[i] {
			t.Fatalf("all names = %#v want %#v", all, want)
		}
	}
}

func TestSSMGetParametersByPathFiltersAndTierValidation(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	keyID, _ := h.createKMSKey(t, "")
	h.putStringParameterDirect(t, "/filt/str", "str-value")
	h.putStringParameterDirect(t, "/filt/other", "other-value")
	h.putSecureParameterDirect(t, "/filt/sec", keyID, "sec-value")
	_, key, secret := h.createUser(t, "ssm-filter-reader")
	h.putUserPolicy(t, "ssm-filter-reader", "path", `{
		"Version":"2012-10-17","Statement":[
			{"Effect":"Allow","Action":"ssm:GetParametersByPath","Resource":"arn:aws:ssm:us-east-1:000000000000:parameter/filt/*"}
		]}`)

	data, pe, err := ssmPathResult(t, h, key, secret, map[string]any{
		"Path": "/filt/", "Recursive": true,
		"ParameterFilters": []any{map[string]any{"Key": "Type", "Option": "Equals", "Values": []any{"String"}}},
	})
	if pe != nil || err != nil {
		t.Fatalf("GetParametersByPath Type filter: pe=%+v err=%v", pe, err)
	}
	if names := ssmPathNames(t, data); len(names) != 2 || names[0] != "/filt/other" || names[1] != "/filt/str" {
		t.Fatalf("Type=String names = %#v", names)
	}

	// Tier is not a supported GetParametersByPath filter key.
	nr, _, filterPE := h.executeJSONTarget(t, "ssm", "AmazonSSM.GetParametersByPath", map[string]any{
		"Path": "/filt/", "Recursive": true,
		"ParameterFilters": []any{map[string]any{"Key": "Tier", "Option": "Equals", "Values": []any{"Advanced"}}},
	}, key, secret)
	if filterPE != nil {
		t.Fatalf("GetParametersByPath filter denied before provider: %+v", filterPE)
	}
	_, err = h.invokeRoute(t, h.paramP.Routes(), "Parameter.GetParametersByPath", nr)
	providerPE := providerErrorOf(t, err)
	if providerPE.Code != "InvalidFilterKey" || providerPE.HTTPStatus != 400 {
		t.Fatalf("Tier filter error = %+v", providerPE)
	}
}

func TestSSMGetParametersByPathWithDecryptionKMSPerParameter(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	keyID, keyARN := h.createKMSKey(t, "")
	h.putSecureParameterDirect(t, "/kms/allowed", keyID, "allowed-secret")
	h.putSecureParameterDirect(t, "/kms/blocked", keyID, "blocked-secret")
	allowedARN := "arn:aws:ssm:us-east-1:000000000000:parameter/kms/allowed"
	blockedARN := "arn:aws:ssm:us-east-1:000000000000:parameter/kms/blocked"

	_, allowedKey, allowedSecret := h.createUser(t, "ssm-kms-allowed")
	h.putUserPolicy(t, "ssm-kms-allowed", "path-and-kms", `{
		"Version":"2012-10-17","Statement":[
			{"Effect":"Allow","Action":"ssm:GetParametersByPath","Resource":"arn:aws:ssm:us-east-1:000000000000:parameter/kms/*"},
			{"Effect":"Deny","Action":"ssm:GetParametersByPath","Resource":"`+blockedARN+`"},
			{"Effect":"Allow","Action":"kms:Decrypt","Resource":"`+keyARN+`","Condition":{"StringEquals":{"kms:EncryptionContext:PARAMETER_ARN":"`+allowedARN+`"}}}
		]}`)
	data, pe, err := ssmPathResult(t, h, allowedKey, allowedSecret, map[string]any{
		"Path": "/kms/", "Recursive": true, "WithDecryption": true,
	})
	if pe != nil || err != nil {
		t.Fatalf("GetParametersByPath with KMS: pe=%+v err=%v", pe, err)
	}
	params := data["Parameters"].([]map[string]any)
	if len(params) != 1 || params[0]["Name"] != "/kms/allowed" || params[0]["Value"] != "allowed-secret" {
		t.Fatalf("GetParametersByPath KMS params = %#v", params)
	}

	// When every parameter is denied by SSM authorization, denied entries are
	// omitted before decryption: no KMS call is made even without kms:Decrypt.
	_, emptyKey, emptySecret := h.createUser(t, "ssm-kms-all-denied")
	h.putUserPolicy(t, "ssm-kms-all-denied", "deny", `{
		"Version":"2012-10-17","Statement":[
			{"Effect":"Allow","Action":"ssm:GetParametersByPath","Resource":"arn:aws:ssm:us-east-1:000000000000:parameter/kms/*"},
			{"Effect":"Deny","Action":"ssm:GetParametersByPath","Resource":"`+allowedARN+`"},
			{"Effect":"Deny","Action":"ssm:GetParametersByPath","Resource":"`+blockedARN+`"}
		]}`)
	data, pe, err = ssmPathResult(t, h, emptyKey, emptySecret, map[string]any{
		"Path": "/kms/", "Recursive": true, "WithDecryption": true,
	})
	if pe != nil || err != nil {
		t.Fatalf("GetParametersByPath all denied: pe=%+v err=%v", pe, err)
	}
	if params := data["Parameters"].([]map[string]any); len(params) != 0 {
		t.Fatalf("all-denied params = %#v", params)
	}

	// An allowed SecureString still requires kms:Decrypt; denial surfaces as
	// the service's KMS AccessDeniedException (W5.4 behavior preserved).
	_, noKMSKey, noKMSSecret := h.createUser(t, "ssm-no-kms")
	h.putUserPolicy(t, "ssm-no-kms", "path", `{
		"Version":"2012-10-17","Statement":[
			{"Effect":"Allow","Action":"ssm:GetParametersByPath","Resource":"arn:aws:ssm:us-east-1:000000000000:parameter/kms/*"},
			{"Effect":"Deny","Action":"ssm:GetParametersByPath","Resource":"`+blockedARN+`"}
		]}`)
	nr, _, filterPE := h.executeJSONTarget(t, "ssm", "AmazonSSM.GetParametersByPath", map[string]any{
		"Path": "/kms/", "Recursive": true, "WithDecryption": true,
	}, noKMSKey, noKMSSecret)
	if filterPE != nil {
		t.Fatalf("GetParametersByPath no-KMS filter denied: %+v", filterPE)
	}
	_, err = h.invokeRoute(t, h.paramP.Routes(), "Parameter.GetParametersByPath", nr)
	providerPE := providerErrorOf(t, err)
	if providerPE.Code != "AccessDeniedException" || !strings.Contains(providerPE.Message, "kms:Decrypt") {
		t.Fatalf("GetParametersByPath without kms:Decrypt = %+v", providerPE)
	}
}

func TestSSMGetParametersByPathDefaultOffParity(t *testing.T) {
	h := newEnforcementHarness(t, false, false)
	keyID, _ := h.createKMSKey(t, "")
	h.putStringParameterDirect(t, "/off/a", "a")
	h.putStringParameterDirect(t, "/off/b", "b")
	h.putSecureParameterDirect(t, "/off/sec", keyID, "sec")
	// Add a denying resource policy; with enforcement off it is not evaluated.
	blockedARN := "arn:aws:ssm:us-east-1:000000000000:parameter/off/b"
	if _, err := h.paramP.Routes()["Parameter.PutResourcePolicy"](context.Background(), &model.NormalizedRequest{
		Service: "ssm", Action: "PutResourcePolicy", Cloud: model.CloudAWS,
		AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{
			"ResourceArn": blockedARN,
			"Policy":      `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"ssm:GetParametersByPath","Resource":"` + blockedARN + `"}]}`,
		},
		ResourceID: arn.ResourceID("us-east-1", "000000000000"),
	}); err != nil {
		t.Fatalf("PutResourcePolicy: %v", err)
	}
	nr, _, filterPE := h.executeJSONTarget(t, "ssm", "AmazonSSM.GetParametersByPath", map[string]any{
		"Path": "/off/", "Recursive": true,
	}, "test", "test")
	if filterPE != nil {
		t.Fatalf("default-off filter error: %+v", filterPE)
	}
	if nr.AuthorizeResource != nil {
		t.Fatal("default-off request must not attach a per-entry authorizer")
	}
	resp, err := h.invokeRoute(t, h.paramP.Routes(), "Parameter.GetParametersByPath", nr)
	if err != nil {
		t.Fatalf("default-off GetParametersByPath: %v", err)
	}
	names := ssmPathNames(t, resp.Data)
	if len(names) != 3 || names[0] != "/off/a" || names[1] != "/off/b" || names[2] != "/off/sec" {
		t.Fatalf("default-off names = %#v", names)
	}
	// Filters still apply with enforcement off and do not require per-entry
	// authorization.
	filtered, _, filterPE := h.executeJSONTarget(t, "ssm", "AmazonSSM.GetParametersByPath", map[string]any{
		"Path": "/off/", "Recursive": true,
		"ParameterFilters": []any{map[string]any{"Key": "Type", "Option": "Equals", "Values": []any{"String"}}},
	}, "test", "test")
	if filterPE != nil {
		t.Fatalf("default-off filtered filter error: %+v", filterPE)
	}
	if filtered.AuthorizeResource != nil {
		t.Fatal("default-off filtered request must not attach a per-entry authorizer")
	}
	filteredResp, err := h.invokeRoute(t, h.paramP.Routes(), "Parameter.GetParametersByPath", filtered)
	if err != nil {
		t.Fatalf("default-off filtered GetParametersByPath: %v", err)
	}
	names = ssmPathNames(t, filteredResp.Data)
	if len(names) != 2 || names[0] != "/off/a" || names[1] != "/off/b" {
		t.Fatalf("default-off filtered names = %#v", names)
	}
}
