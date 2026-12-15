package aws

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"jaiscloud/internal/aws/adapter/services"
	"jaiscloud/internal/aws/authz"
	apigwprovider "jaiscloud/internal/aws/provider/apigw"
	"jaiscloud/internal/model"
)

func setupAPIGatewayEnforcementHarness(t *testing.T, h *enforcementHarness) (*apigwprovider.GatewayProvider, string) {
	t.Helper()
	apigwP := apigwprovider.New(h.rs)
	h.filter.Resolver.ServiceResourceConditionResolver = apigwP
	h.filter.Resolver.ExecuteAPIDomainResolver = apigwP
	if reg, ok := h.filter.ResourcePolicies.(*authz.ResourcePolicyRegistry); ok {
		reg.RegisterNamespace("apigateway", apigwP)
	}
	h.adapter.codecs["apigateway"] = &services.APIGatewayCodec{}
	h.adapter.codecs["execute-api"] = &services.ExecuteAPICodec{}

	ctx := context.Background()
	nr := func(action string, params map[string]any) *model.NormalizedRequest {
		return &model.NormalizedRequest{
			Service: "apigateway", Action: action, AccountID: "000000000000", Region: "us-east-1", Params: params,
		}
	}
	apiResp, err := apigwP.CreateRestApi(ctx, nr("CreateRestApi", map[string]any{
		"name":                      "orders-api",
		"endpointConfiguration":     map[string]any{"types": []any{"REGIONAL"}},
		"disableExecuteApiEndpoint": true,
	}))
	if err != nil {
		t.Fatalf("CreateRestApi: %v", err)
	}
	apiID := apiResp.Data["id"].(string)
	resResp, err := apigwP.GetResources(ctx, nr("GetResources", map[string]any{"restApiId": apiID}))
	if err != nil {
		t.Fatal(err)
	}
	rootID := resResp.Data["item"].([]map[string]any)[0]["id"].(string)
	childResp, err := apigwP.CreateResource(ctx, nr("CreateResource", map[string]any{
		"restApiId": apiID, "parentId": rootID, "pathPart": "items",
	}))
	if err != nil {
		t.Fatal(err)
	}
	resourceID := childResp.Data["id"].(string)
	if _, err := apigwP.PutMethod(ctx, nr("PutMethod", map[string]any{
		"restApiId": apiID, "resourceId": resourceID, "httpMethod": "GET",
		"authorizationType": "AWS_IAM", "apiKeyRequired": true,
	})); err != nil {
		t.Fatal(err)
	}
	if _, err := apigwP.PutIntegration(ctx, nr("PutIntegration", map[string]any{
		"restApiId": apiID, "resourceId": resourceID, "httpMethod": "GET", "type": "MOCK",
	})); err != nil {
		t.Fatal(err)
	}
	if _, err := apigwP.CreateStage(ctx, nr("CreateStage", map[string]any{
		"restApiId": apiID, "stageName": "prod", "deploymentId": "dep1",
	})); err != nil {
		t.Fatal(err)
	}
	if _, err := apigwP.CreateDomainName(ctx, nr("CreateDomainName", map[string]any{
		"domainName": "api.example.com",
	})); err != nil {
		t.Fatal(err)
	}
	if _, err := apigwP.CreateBasePathMapping(ctx, nr("CreateBasePathMapping", map[string]any{
		"domainName": "api.example.com", "basePath": "v1", "restApiId": apiID, "stage": "prod",
	})); err != nil {
		t.Fatal(err)
	}
	return apigwP, apiID
}

func TestAPIGatewayEnforcementStoredConditionAndCustomDomain(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	_, apiID := setupAPIGatewayEnforcementHarness(t, h)

	apiARN := "arn:aws:apigateway:us-east-1::/restapis/" + apiID
	_, key, secret := h.createUser(t, "apigw-condition-user")
	h.putUserPolicy(t, "apigw-condition-user", "allow-read",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"apigateway:GET","Resource":"`+apiARN+`","Condition":{"StringEquals":{"apigateway:Resource/ApiName":"orders-api"}}}]}`)

	req := h.signedRequest(t, http.MethodGet, "http://localhost:4566/restapis/"+apiID, nil, key, secret, "apigateway", map[string]string{}, nil)
	if _, _, pe := h.execute(t, req, nil); pe != nil {
		t.Fatalf("management condition allow denied: %+v", pe)
	}

	h.putUserPolicy(t, "apigw-condition-user", "allow-read",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"apigateway:GET","Resource":"`+apiARN+`","Condition":{"StringEquals":{"apigateway:Resource/ApiName":"other-api"}}}]}`)
	req = h.signedRequest(t, http.MethodGet, "http://localhost:4566/restapis/"+apiID, nil, key, secret, "apigateway", map[string]string{}, nil)
	if _, _, pe := h.execute(t, req, nil); pe == nil || !strings.Contains(pe.Message, "apigateway:GET") {
		t.Fatalf("management condition mismatch result = %+v, want denial", pe)
	}

	// execute-api viaDomainArn allow/deny through the real custom-domain mapping.
	executeARN := "arn:aws:execute-api:us-east-1:000000000000:" + apiID + "/prod/GET/items"
	domainARN := "arn:aws:execute-api:us-east-1:000000000000:/domainnames/api.example.com"
	h.putUserPolicy(t, "apigw-condition-user", "allow-invoke",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"execute-api:Invoke","Resource":"`+executeARN+`","Condition":{"ArnEquals":{"execute-api:viaDomainArn":"`+domainARN+`"}}}]}`)
	req = h.signedRequest(t, http.MethodGet, "http://api.example.com/v1/items", nil, key, secret, "execute-api", map[string]string{}, nil)
	nr, _, pe := h.execute(t, req, nil)
	if pe != nil {
		t.Fatalf("custom-domain invoke allow denied: %+v", pe)
	}
	if nr == nil || nr.Params["_domainName"] != "api.example.com" {
		t.Fatalf("custom domain decoded request = %+v", nr)
	}

	h.putUserPolicy(t, "apigw-condition-user", "allow-invoke",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"execute-api:Invoke","Resource":"`+executeARN+`","Condition":{"ArnEquals":{"execute-api:viaDomainArn":"arn:aws:execute-api:us-east-1:000000000000:/domainnames/other.example.com"}}}]}`)
	req = h.signedRequest(t, http.MethodGet, "http://api.example.com/v1/items", nil, key, secret, "execute-api", map[string]string{}, nil)
	if _, _, pe := h.execute(t, req, nil); pe == nil || !strings.Contains(pe.Message, "execute-api:Invoke") {
		t.Fatalf("custom-domain viaDomainArn mismatch result = %+v, want denial", pe)
	}
}

func TestAPIGatewayEnforcementDefaultOffParity(t *testing.T) {
	off := newEnforcementHarness(t, false, false)
	apigwP, apiID := setupAPIGatewayEnforcementHarness(t, off)

	management := off.signedRequest(t, http.MethodGet, "http://localhost:4566/restapis/abc", nil, "test", "test", "apigateway", map[string]string{}, nil)
	nr, _, pe := off.execute(t, management, nil)
	if pe != nil || nr == nil || nr.Action != "GetRestApi" {
		t.Fatalf("default-off management parity: nr=%+v pe=%+v", nr, pe)
	}

	// Arbitrary/service host without a stored custom domain uses the legacy
	// /{apiId}/{stage}/{resource} fallback through GatewayProvider.Invoke.
	legacy := off.signedRequest(t, http.MethodGet, "http://service.internal/"+apiID+"/prod/items", nil, "test", "test", "execute-api", map[string]string{}, nil)
	nr, _, pe = off.execute(t, legacy, nil)
	if pe != nil || nr == nil {
		t.Fatalf("default-off legacy decode failed: nr=%+v pe=%+v", nr, pe)
	}
	if nr.Params["_domainName"] != "service.internal" || nr.Params["_apiId"] != apiID || nr.Params["_stageName"] != "prod" {
		t.Fatalf("default-off legacy decode params = %#v", nr.Params)
	}
	legacyResp, err := apigwP.Invoke(context.Background(), nr)
	if err != nil || legacyResp.HTTPStatus != 200 {
		t.Fatalf("default-off GatewayProvider.Invoke fallback = %#v err=%v", legacyResp, err)
	}

	// A stored custom-domain mapping also resolves with enforcement off.
	custom := off.signedRequest(t, http.MethodGet, "http://api.example.com/v1/items", nil, "test", "test", "execute-api", map[string]string{}, nil)
	nr, _, pe = off.execute(t, custom, nil)
	if pe != nil || nr == nil || nr.Params["_domainName"] != "api.example.com" {
		t.Fatalf("default-off custom-domain decode parity: nr=%+v pe=%+v", nr, pe)
	}
	customResp, err := apigwP.Invoke(context.Background(), nr)
	if err != nil || customResp.HTTPStatus != 200 {
		t.Fatalf("default-off custom-domain Invoke = %#v err=%v", customResp, err)
	}

	standard := off.signedRequest(t, http.MethodGet, "http://"+apiID+".execute-api.us-east-1.amazonaws.com/prod/items", nil, "test", "test", "execute-api", map[string]string{}, nil)
	nr, _, pe = off.execute(t, standard, nil)
	if pe != nil || nr == nil || nr.Params["_apiId"] != apiID || nr.Params["_stageName"] != "prod" {
		t.Fatalf("default-off standard execute-api parity: nr=%+v pe=%+v", nr, pe)
	}
	standardResp, err := apigwP.Invoke(context.Background(), nr)
	if err != nil || standardResp.HTTPStatus != 200 {
		t.Fatalf("default-off standard Invoke = %#v err=%v", standardResp, err)
	}
}

func TestAPIGatewayEnforcementCustomDomainFailClosed(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	apigwP, apiID := setupAPIGatewayEnforcementHarness(t, h)
	_, key, secret := h.createUser(t, "apigw-failclosed-user")
	h.putUserPolicy(t, "apigw-failclosed-user", "allow-all",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["apigateway:*","execute-api:Invoke"],"Resource":"*"}]}`)

	cases := []struct {
		name   string
		target string
	}{
		{"unknown domain", "http://unknown.example.com/v1/items"},
		{"unmatched base path", "http://api.example.com/nope/items"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := h.signedRequest(t, http.MethodGet, tc.target, nil, key, secret, "execute-api", map[string]string{}, nil)
			nr, codec, pe := h.execute(t, req, nil)
			if pe == nil {
				t.Fatalf("%s should fail closed even with wildcard allow", tc.name)
			}
			_, _, body := encodeErrorResponse(t, h.adapter, nr, codec, pe, nr == nil)
			if !strings.Contains(string(body), "execute-api:Invoke") {
				t.Fatalf("%s denial body = %s", tc.name, body)
			}
		})
	}

	// Stage-less mapping is an unsupported domain scenario and fails closed.
	if _, err := apigwP.CreateBasePathMapping(context.Background(), &model.NormalizedRequest{
		Service: "apigateway", Action: "CreateBasePathMapping",
		AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{"domainName": "api.example.com", "basePath": "nostage", "restApiId": apiID},
	}); err != nil {
		t.Fatal(err)
	}
	req := h.signedRequest(t, http.MethodGet, "http://api.example.com/nostage/items", nil, key, secret, "execute-api", map[string]string{}, nil)
	nr, codec, pe := h.execute(t, req, nil)
	if pe == nil {
		t.Fatal("stage-less mapping should fail closed even with wildcard allow")
	}
	_, _, body := encodeErrorResponse(t, h.adapter, nr, codec, pe, nr == nil)
	if !strings.Contains(string(body), "execute-api:Invoke") {
		t.Fatalf("stage-less denial body = %s", body)
	}

	// Standard execute-api hosts still do not populate viaDomainArn and are
	// unaffected by custom-domain failures.
	standardARN := "arn:aws:execute-api:us-east-1:000000000000:" + apiID + "/prod/GET/items"
	h.putUserPolicy(t, "apigw-failclosed-user", "allow-standard",
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"execute-api:Invoke","Resource":"`+standardARN+`"}]}`)
	standard := h.signedRequest(t, http.MethodGet, "http://"+apiID+".execute-api.us-east-1.amazonaws.com/prod/items", nil, key, secret, "execute-api", map[string]string{}, nil)
	if _, _, pe := h.execute(t, standard, nil); pe != nil {
		t.Fatalf("standard execute-api invoke denied: %+v", pe)
	}
}
