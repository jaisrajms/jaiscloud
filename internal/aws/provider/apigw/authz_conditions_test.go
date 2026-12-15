package apigw

import (
	"context"
	"errors"
	"strings"
	"testing"

	"jaiscloud/internal/aws/authz"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func apigwNR(account, region, action string, params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service: "apigateway", Action: action,
		AccountID: account, Region: region, Params: params,
	}
}

func seedAPIGatewayConditionFixture(t *testing.T, p *GatewayProvider, account, region string) (apiID, rootID, resourceID string) {
	t.Helper()
	ctx := context.Background()
	apiResp, err := p.CreateRestApi(ctx, apigwNR(account, region, "CreateRestApi", map[string]any{
		"name":                      "orders-api",
		"endpointConfiguration":     map[string]any{"types": []any{"REGIONAL"}},
		"disableExecuteApiEndpoint": true,
		"securityPolicy":            "TLS_1_2",
	}))
	if err != nil {
		t.Fatal(err)
	}
	apiID = apiResp.Data["id"].(string)
	resResp, err := p.GetResources(ctx, apigwNR(account, region, "GetResources", map[string]any{"restApiId": apiID}))
	if err != nil {
		t.Fatal(err)
	}
	rootID = resResp.Data["item"].([]map[string]any)[0]["id"].(string)
	childResp, err := p.CreateResource(ctx, apigwNR(account, region, "CreateResource", map[string]any{
		"restApiId": apiID, "parentId": rootID, "pathPart": "items",
	}))
	if err != nil {
		t.Fatal(err)
	}
	resourceID = childResp.Data["id"].(string)
	_, err = p.PutMethod(ctx, apigwNR(account, region, "PutMethod", map[string]any{
		"restApiId": apiID, "resourceId": resourceID, "httpMethod": "GET",
		"authorizationType": "AWS_IAM", "apiKeyRequired": true,
	}))
	if err != nil {
		t.Fatal(err)
	}
	_, err = p.PutIntegration(ctx, apigwNR(account, region, "PutIntegration", map[string]any{
		"restApiId": apiID, "resourceId": resourceID, "httpMethod": "GET",
		"type": "MOCK",
	}))
	if err != nil {
		t.Fatal(err)
	}
	_, err = p.CreateStage(ctx, apigwNR(account, region, "CreateStage", map[string]any{
		"restApiId": apiID, "stageName": "prod", "deploymentId": "dep1",
		"accessLogSettings": map[string]any{
			"destinationArn": "arn:aws:logs:us-east-1:111111111111:log-group:/aws/apigateway/orders",
			"format":         `$context.requestId`,
		},
	}))
	if err != nil {
		t.Fatal(err)
	}
	return apiID, rootID, resourceID
}

func TestAPIGatewayStoredResourceConditionKeys(t *testing.T) {
	const (
		account = "111111111111"
		region  = "us-east-1"
	)
	rs := store.NewMemoryResourceStore()
	p := New(rs)
	ctx := context.Background()
	apiID, _, resourceID := seedAPIGatewayConditionFixture(t, p, account, region)
	req := authz.Request{Service: "apigateway", Action: "PATCH", AccountID: account, Region: region}

	restARN := "arn:aws:apigateway:" + region + "::/restapis/" + apiID
	keys, err := p.ResolveResourceConditionKeys(ctx, req, restARN, "RestApi")
	if err != nil {
		t.Fatalf("rest api keys: %v", err)
	}
	if got := keys["apigateway:Resource/ApiName"]; len(got) != 1 || got[0] != "orders-api" {
		t.Fatalf("ApiName = %v", got)
	}
	if got := keys["apigateway:Resource/EndpointType"]; len(got) != 1 || got[0] != "REGIONAL" {
		t.Fatalf("EndpointType = %v", got)
	}
	if got := keys["apigateway:Resource/DisableExecuteApiEndpoint"]; len(got) != 1 || got[0] != "true" {
		t.Fatalf("DisableExecuteApiEndpoint = %v", got)
	}
	if got := keys["apigateway:Resource/SecurityPolicy"]; len(got) != 1 || got[0] != "TLS_1_2" {
		t.Fatalf("SecurityPolicy = %v", got)
	}

	methodARN := restARN + "/resources/" + resourceID + "/methods/GET"
	keys, err = p.ResolveResourceConditionKeys(ctx, req, methodARN, "Method")
	if err != nil {
		t.Fatalf("method keys: %v", err)
	}
	if got := keys["apigateway:Resource/ApiKeyRequired"]; len(got) != 1 || got[0] != "true" {
		t.Fatalf("Method ApiKeyRequired = %v", got)
	}
	if got := keys["apigateway:Resource/RouteAuthorizationType"]; len(got) != 1 || got[0] != "AWS_IAM" {
		t.Fatalf("Method RouteAuthorizationType = %v", got)
	}

	stageARN := restARN + "/stages/prod"
	keys, err = p.ResolveResourceConditionKeys(ctx, req, stageARN, "Stage")
	if err != nil {
		t.Fatalf("stage keys: %v", err)
	}
	if got := keys["apigateway:Resource/AccessLoggingDestination"]; len(got) != 1 ||
		got[0] != "arn:aws:logs:us-east-1:111111111111:log-group:/aws/apigateway/orders" {
		t.Fatalf("AccessLoggingDestination = %v", got)
	}
	if got := keys["apigateway:Resource/AccessLoggingFormat"]; len(got) != 1 || got[0] != `$context.requestId` {
		t.Fatalf("AccessLoggingFormat = %v", got)
	}

	// Cross-account/region lookups use the request scope and return no keys.
	otherReq := authz.Request{Service: "apigateway", Action: "PATCH", AccountID: "222222222222", Region: region}
	if keys, err := p.ResolveResourceConditionKeys(ctx, otherReq, restARN, "RestApi"); err != nil || len(keys) != 0 {
		t.Fatalf("cross-account keys = %v err=%v", keys, err)
	}
	otherRegion := "arn:aws:apigateway:us-west-2::/restapis/" + apiID
	if keys, err := p.ResolveResourceConditionKeys(ctx, authz.Request{Service: "apigateway", Action: "PATCH", AccountID: account, Region: "us-west-2"}, otherRegion, "RestApi"); err != nil || len(keys) != 0 {
		t.Fatalf("cross-region keys = %v err=%v", keys, err)
	}

	// Missing resources yield no keys rather than fabricating values.
	if keys, err := p.ResolveResourceConditionKeys(ctx, req, "arn:aws:apigateway:us-east-1::/restapis/missing", "RestApi"); err != nil || len(keys) != 0 {
		t.Fatalf("missing api keys = %v err=%v", keys, err)
	}

	// A resource that belongs to another API is a fail-closed inconsistency.
	if _, err := p.ResolveResourceConditionKeys(ctx, req, "arn:aws:apigateway:us-east-1::/restapis/other/resources/"+resourceID+"/methods/GET", "Method"); err == nil {
		t.Fatal("expected API/resource mismatch error")
	}
}

func TestAPIGatewayDomainConditionKeysAndCustomDomainResolution(t *testing.T) {
	const (
		account = "111111111111"
		region  = "us-east-1"
	)
	rs := store.NewMemoryResourceStore()
	p := New(rs)
	ctx := context.Background()
	apiID, _, _ := seedAPIGatewayConditionFixture(t, p, account, region)
	_, err := p.CreateDomainName(ctx, apigwNR(account, region, "CreateDomainName", map[string]any{
		"domainName":            "api.example.com",
		"endpointConfiguration": map[string]any{"types": []any{"REGIONAL"}},
		"securityPolicy":        "TLS_1_2",
		"routingMode":           "API_MAPPING_ONLY",
		"mutualTlsAuthentication": map[string]any{
			"truststoreUri":     "s3://bucket/truststore.pem",
			"truststoreVersion": "v1",
		},
	}))
	if err != nil {
		t.Fatal(err)
	}
	_, err = p.CreateBasePathMapping(ctx, apigwNR(account, region, "CreateBasePathMapping", map[string]any{
		"domainName": "api.example.com", "basePath": "v1", "restApiId": apiID, "stage": "prod",
	}))
	if err != nil {
		t.Fatal(err)
	}

	keys, err := p.ResolveResourceConditionKeys(ctx,
		authz.Request{Service: "apigateway", Action: "GET", AccountID: account, Region: region},
		"arn:aws:apigateway:us-east-1::/domainnames/api.example.com", "DomainName")
	if err != nil {
		t.Fatalf("domain keys: %v", err)
	}
	if got := keys["apigateway:Resource/EndpointType"]; len(got) != 1 || got[0] != "REGIONAL" {
		t.Fatalf("Domain EndpointType = %v", got)
	}
	if got := keys["apigateway:Resource/SecurityPolicy"]; len(got) != 1 || got[0] != "TLS_1_2" {
		t.Fatalf("Domain SecurityPolicy = %v", got)
	}
	if got := keys["apigateway:Resource/RoutingMode"]; len(got) != 1 || got[0] != "API_MAPPING_ONLY" {
		t.Fatalf("Domain RoutingMode = %v", got)
	}
	if got := keys["apigateway:Resource/MtlsTrustStoreUri"]; len(got) != 1 || got[0] != "s3://bucket/truststore.pem" {
		t.Fatalf("Domain MtlsTrustStoreUri = %v", got)
	}

	res, err := p.ResolveExecuteAPIDomain(ctx, "aws", account, region, "API.EXAMPLE.COM:443", "/v1/items/42")
	if err != nil {
		t.Fatalf("resolve custom domain: %v", err)
	}
	if res.APIID != apiID || res.Stage != "prod" || res.ResourcePath != "/items/42" {
		t.Fatalf("resolution = %+v, want api=%s stage=prod path=/items/42", res, apiID)
	}
	wantDomainARN := "arn:aws:execute-api:us-east-1:" + account + ":/domainnames/api.example.com"
	if res.DomainARN != wantDomainARN {
		t.Fatalf("DomainARN = %q, want %q", res.DomainARN, wantDomainARN)
	}

	// Unknown domain, unmatched base path and missing stage fail closed.
	if _, err := p.ResolveExecuteAPIDomain(ctx, "aws", account, region, "unknown.example.com", "/v1/items"); err == nil {
		t.Fatal("expected unknown custom domain error")
	}
	if _, err := p.ResolveExecuteAPIDomain(ctx, "aws", account, region, "api.example.com", "/other/items"); err == nil {
		t.Fatal("expected unmatched base path error")
	}
	_, err = p.CreateBasePathMapping(ctx, apigwNR(account, region, "CreateBasePathMapping", map[string]any{
		"domainName": "api.example.com", "basePath": "nostage", "restApiId": apiID,
	}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.ResolveExecuteAPIDomain(ctx, "aws", account, region, "api.example.com", "/nostage/items"); err == nil {
		t.Fatal("expected missing stage mapping error")
	}

	// Provider Invoke routes custom-domain requests through the mapping while
	// the standard execute-api shape remains unchanged.
	customResp, err := p.Invoke(ctx, &model.NormalizedRequest{
		Service: "execute-api", Action: "Invoke", AccountID: account, Region: region,
		Params: map[string]any{
			"_domainName": "api.example.com", "_requestPath": "/v1/items",
			"_httpMethod": "GET", "_body": []byte{},
		},
	})
	if err != nil {
		t.Fatalf("custom-domain Invoke: %v", err)
	}
	if customResp.HTTPStatus != 200 || customResp.Data["statusCode"] != 200 {
		t.Fatalf("custom-domain Invoke response = %#v", customResp)
	}
	standardResp, err := p.Invoke(ctx, &model.NormalizedRequest{
		Service: "execute-api", Action: "Invoke", AccountID: account, Region: region,
		Params: map[string]any{
			"_apiId": apiID, "_stageName": "prod", "_resourcePath": "/items",
			"_httpMethod": "GET", "_body": []byte{},
		},
	})
	if err != nil {
		t.Fatalf("standard Invoke: %v", err)
	}
	if standardResp.HTTPStatus != 200 || standardResp.Data["statusCode"] != 200 {
		t.Fatalf("standard Invoke response = %#v", standardResp)
	}
	unknownResp := &model.NormalizedRequest{
		Service: "execute-api", Action: "Invoke", AccountID: account, Region: region,
		Params: map[string]any{
			"_domainName": "missing.example.com", "_requestPath": "/v1/items",
			"_httpMethod": "GET", "_body": []byte{},
		},
	}
	if _, err := p.Invoke(ctx, unknownResp); err == nil {
		t.Fatal("expected unknown custom domain Invoke error")
	}
}

type conditionLookupErrorStore struct {
	store.ResourceStore
	getErr  error
	listErr error
}

func (s conditionLookupErrorStore) Get(ctx context.Context, account, region, rtype, id string) (store.ResourceEntry, error) {
	if s.getErr != nil {
		return store.ResourceEntry{}, s.getErr
	}
	return s.ResourceStore.Get(ctx, account, region, rtype, id)
}

func (s conditionLookupErrorStore) List(ctx context.Context, account, region, rtype, prefix string) ([]store.ResourceEntry, error) {
	if s.listErr != nil {
		return nil, s.listErr
	}
	return s.ResourceStore.List(ctx, account, region, rtype, prefix)
}

func TestAPIGatewayConditionLookupsFailClosed(t *testing.T) {
	const (
		account = "111111111111"
		region  = "us-east-1"
	)
	ctx := context.Background()
	req := authz.Request{Service: "apigateway", Action: "GET", AccountID: account, Region: region}
	arn := "arn:aws:apigateway:us-east-1::/restapis/abc"

	failing := New(conditionLookupErrorStore{
		ResourceStore: store.NewMemoryResourceStore(),
		getErr:        errors.New("store unavailable"),
	})
	if _, err := failing.ResolveResourceConditionKeys(ctx, req, arn, "RestApi"); err == nil {
		t.Fatal("expected resource key store error to fail closed")
	}

	rs := store.NewMemoryResourceStore()
	if err := rs.Create(ctx, account, region, store.ResourceEntry{
		Type: rtAPI, ID: "bad", Data: []byte(`not-json`),
	}); err != nil {
		t.Fatal(err)
	}
	p := New(rs)
	if _, err := p.ResolveResourceConditionKeys(ctx, req, "arn:aws:apigateway:us-east-1::/restapis/bad", "RestApi"); err == nil {
		t.Fatal("expected malformed stored API JSON to fail closed")
	}

	if _, err := p.CreateDomainName(ctx, apigwNR(account, region, "CreateDomainName", map[string]any{"domainName": "api.example.com"})); err != nil {
		t.Fatal(err)
	}
	listFail := New(conditionLookupErrorStore{
		ResourceStore: rs,
		listErr:       errors.New("list unavailable"),
	})
	if _, err := listFail.ResolveExecuteAPIDomain(ctx, "aws", account, region, "api.example.com", "/x"); err == nil {
		t.Fatal("expected base path mapping list error to fail closed")
	}
}

func TestAPIGatewayConditionARNShapeAndResourceTypeSeparation(t *testing.T) {
	const (
		account = "111111111111"
		region  = "us-east-1"
	)
	rs := store.NewMemoryResourceStore()
	p := New(rs)
	ctx := context.Background()
	apiID, _, resourceID := seedAPIGatewayConditionFixture(t, p, account, region)
	_, err := p.CreateDomainName(ctx, apigwNR(account, region, "CreateDomainName", map[string]any{"domainName": "api.example.com"}))
	if err != nil {
		t.Fatal(err)
	}
	req := authz.Request{Service: "apigateway", Action: "GET", AccountID: account, Region: region}

	// Exact ARN shape required for Method; the 5-segment prefix previously
	// panicked when indexing segs[5].
	five := "arn:aws:apigateway:us-east-1::/restapis/" + apiID + "/resources/" + resourceID + "/methods"
	if keys, err := p.ResolveResourceConditionKeys(ctx, req, five, "Method"); err == nil || len(keys) != 0 {
		t.Fatalf("5-segment method ARN keys=%v err=%v, want fail-closed error/no keys", keys, err)
	}
	trailing := five + "/GET/extra"
	if keys, err := p.ResolveResourceConditionKeys(ctx, req, trailing, "Method"); err == nil || len(keys) != 0 {
		t.Fatalf("trailing method ARN keys=%v err=%v, want fail-closed error/no keys", keys, err)
	}

	methodARN := five + "/GET"
	if keys, err := p.ResolveResourceConditionKeys(ctx, req, methodARN, "Method"); err != nil || len(keys) == 0 {
		t.Fatalf("exact method ARN keys=%v err=%v", keys, err)
	}
	// Child integration/response ARNs must never receive Method keys even when
	// the ARN starts like a Method ARN.
	for _, child := range []struct {
		arn string
		typ string
	}{
		{methodARN + "/integration", "Integration"},
		{methodARN + "/integration/responses/200", "IntegrationResponse"},
		{methodARN + "/responses/200", "MethodResponse"},
		{methodARN + "/integration", "Method"},
	} {
		keys, err := p.ResolveResourceConditionKeys(ctx, req, child.arn, child.typ)
		if child.typ == "Method" {
			// Explicit Method type with a child ARN is a strict shape mismatch.
			if err == nil || len(keys) != 0 {
				t.Fatalf("child ARN %s type Method keys=%v err=%v, want mismatch", child.arn, keys, err)
			}
			continue
		}
		if err != nil || len(keys) != 0 {
			t.Fatalf("child ARN %s type %s keys=%v err=%v, want no keys", child.arn, child.typ, keys, err)
		}
	}
	if keys, err := p.ResolveResourceConditionKeys(ctx, req, methodARN, "Integration"); err != nil || len(keys) != 0 {
		t.Fatalf("Method ARN typed Integration keys=%v err=%v, want no keys", keys, err)
	}
	if keys, err := p.ResolveResourceConditionKeys(ctx, req, methodARN, "RestApi"); err == nil || len(keys) != 0 {
		t.Fatalf("Method ARN typed RestApi keys=%v err=%v, want mismatch", keys, err)
	}

	// DomainName keys require the exact /domainnames/<name> shape and type.
	domainARN := "arn:aws:apigateway:us-east-1::/domainnames/api.example.com"
	if keys, err := p.ResolveResourceConditionKeys(ctx, req, domainARN, "DomainName"); err != nil || len(keys) == 0 {
		t.Fatalf("exact domain ARN keys=%v err=%v", keys, err)
	}
	for _, child := range []struct{ arn, typ string }{
		{domainARN + "/basepathmappings", "BasePathMapping"},
		{domainARN + "/basepathmappings", ""},
		{domainARN + "/basepathmappings/v1", "BasePathMapping"},
		{"arn:aws:apigateway:us-east-1::/domainnames", "DomainNames"},
	} {
		if keys, err := p.ResolveResourceConditionKeys(ctx, req, child.arn, child.typ); err != nil || len(keys) != 0 {
			t.Fatalf("domain child %s type %q keys=%v err=%v, want no keys", child.arn, child.typ, keys, err)
		}
	}
	if keys, err := p.ResolveResourceConditionKeys(ctx, req, domainARN, "BasePathMapping"); err != nil || len(keys) != 0 {
		t.Fatalf("domain ARN typed BasePathMapping keys=%v err=%v, want no keys", keys, err)
	}

	// Stage requires exact /restapis/<id>/stages/<name>.
	stageARN := "arn:aws:apigateway:us-east-1::/restapis/" + apiID + "/stages/prod"
	if keys, err := p.ResolveResourceConditionKeys(ctx, req, stageARN, "Stage"); err != nil || len(keys) == 0 {
		t.Fatalf("exact stage ARN keys=%v err=%v", keys, err)
	}
	if keys, err := p.ResolveResourceConditionKeys(ctx, req, stageARN+"/extra", "Stage"); err == nil || len(keys) != 0 {
		t.Fatalf("stage trailing ARN keys=%v err=%v, want mismatch", keys, err)
	}
	if keys, err := p.ResolveResourceConditionKeys(ctx, req, "arn:aws:apigateway:us-east-1::/restapis/"+apiID+"/stages", "Stage"); err == nil || len(keys) != 0 {
		t.Fatalf("stage collection ARN keys=%v err=%v, want mismatch", keys, err)
	}
}

func TestAPIGatewayConditionAccountRegionScopeAndOwnershipFailClosed(t *testing.T) {
	const (
		account = "111111111111"
		other   = "222222222222"
		region  = "us-east-1"
	)
	rs := store.NewMemoryResourceStore()
	p := New(rs)
	ctx := context.Background()
	apiID, _, resourceID := seedAPIGatewayConditionFixture(t, p, account, region)
	restARN := "arn:aws:apigateway:us-east-1::/restapis/" + apiID

	// ARN account/region conflicts with request scope: no keys even though the
	// resource exists under the request account/region.
	req := authz.Request{Service: "apigateway", Action: "GET", AccountID: account, Region: region}
	conflictAccount := "arn:aws:apigateway:us-east-1:" + other + ":/restapis/" + apiID
	if keys, err := p.ResolveResourceConditionKeys(ctx, req, conflictAccount, "RestApi"); err != nil || len(keys) != 0 {
		t.Fatalf("conflicting ARN account keys=%v err=%v, want none", keys, err)
	}
	conflictRegion := "arn:aws:apigateway:us-west-2::/restapis/" + apiID
	if keys, err := p.ResolveResourceConditionKeys(ctx, req, conflictRegion, "RestApi"); err != nil || len(keys) != 0 {
		t.Fatalf("conflicting ARN region keys=%v err=%v, want none", keys, err)
	}

	// Store is indexed strictly by req.AccountID/req.Region, not ARN values.
	otherReq := authz.Request{Service: "apigateway", Action: "GET", AccountID: other, Region: region}
	if keys, err := p.ResolveResourceConditionKeys(ctx, otherReq, restARN, "RestApi"); err != nil || len(keys) != 0 {
		t.Fatalf("cross-account keys=%v err=%v, want none", keys, err)
	}

	// Corrupted/mismatched stored records fail closed.
	if err := p.save(ctx, account, region, rtAPI, "bad-api", restAPI{ID: "different", Name: "x"}); err != nil {
		t.Fatal(err)
	}
	if keys, err := p.ResolveResourceConditionKeys(ctx, req, "arn:aws:apigateway:us-east-1::/restapis/bad-api", "RestApi"); err == nil || len(keys) != 0 {
		t.Fatalf("mismatched RestApi id keys=%v err=%v, want error", keys, err)
	}

	methodARN := restARN + "/resources/" + resourceID + "/methods/GET"
	if err := p.save(ctx, account, region, rtResource, resourceID, apiResource{
		ID: "wrong-resource", APIID: apiID, Path: "/items",
		ResourceMethods: map[string]resourceMethod{"GET": {HTTPMethod: "GET"}},
	}); err != nil {
		t.Fatal(err)
	}
	if keys, err := p.ResolveResourceConditionKeys(ctx, req, methodARN, "Method"); err == nil || len(keys) != 0 {
		t.Fatalf("mismatched resource id keys=%v err=%v, want error", keys, err)
	}
	if err := p.save(ctx, account, region, rtResource, resourceID, apiResource{
		ID: resourceID, APIID: "other-api", Path: "/items",
		ResourceMethods: map[string]resourceMethod{"GET": {HTTPMethod: "GET"}},
	}); err != nil {
		t.Fatal(err)
	}
	if keys, err := p.ResolveResourceConditionKeys(ctx, req, methodARN, "Method"); err == nil || len(keys) != 0 {
		t.Fatalf("mismatched resource API id keys=%v err=%v, want error", keys, err)
	}
	if err := p.save(ctx, account, region, rtResource, resourceID, apiResource{
		ID: resourceID, APIID: apiID, Path: "/items",
		ResourceMethods: map[string]resourceMethod{"GET": {HTTPMethod: "POST"}},
	}); err != nil {
		t.Fatal(err)
	}
	if keys, err := p.ResolveResourceConditionKeys(ctx, req, methodARN, "Method"); err == nil || len(keys) != 0 {
		t.Fatalf("mismatched stored method keys=%v err=%v, want error", keys, err)
	}

	stageARN := restARN + "/stages/prod"
	if err := p.save(ctx, account, region, rtStage, apiID+"/prod", apiStage{
		Name: "prod", APIID: "other-api", DeploymentID: "dep1",
	}); err != nil {
		t.Fatal(err)
	}
	if keys, err := p.ResolveResourceConditionKeys(ctx, req, stageARN, "Stage"); err == nil || len(keys) != 0 {
		t.Fatalf("mismatched stage API id keys=%v err=%v, want error", keys, err)
	}
	if err := p.save(ctx, account, region, rtStage, apiID+"/prod", apiStage{
		Name: "other", APIID: apiID, DeploymentID: "dep1",
	}); err != nil {
		t.Fatal(err)
	}
	if keys, err := p.ResolveResourceConditionKeys(ctx, req, stageARN, "Stage"); err == nil || len(keys) != 0 {
		t.Fatalf("mismatched stage name keys=%v err=%v, want error", keys, err)
	}

	if err := p.save(ctx, account, region, rtDomainName, "api.example.com", domainName{
		DomainName: "other.example.com",
	}); err != nil {
		t.Fatal(err)
	}
	domainARN := "arn:aws:apigateway:us-east-1::/domainnames/api.example.com"
	if keys, err := p.ResolveResourceConditionKeys(ctx, req, domainARN, "DomainName"); err == nil || len(keys) != 0 {
		t.Fatalf("mismatched stored domain keys=%v err=%v, want error", keys, err)
	}
}

func TestAPIGatewayDomainNormalizationAndMappingSelection(t *testing.T) {
	const (
		account = "111111111111"
		region  = "us-east-1"
	)
	rs := store.NewMemoryResourceStore()
	p := New(rs)
	ctx := context.Background()
	api1, _, _ := seedAPIGatewayConditionFixture(t, p, account, region)
	api2Resp, err := p.CreateRestApi(ctx, apigwNR(account, region, "CreateRestApi", map[string]any{"name": "second"}))
	if err != nil {
		t.Fatal(err)
	}
	api2 := api2Resp.Data["id"].(string)
	api3Resp, err := p.CreateRestApi(ctx, apigwNR(account, region, "CreateRestApi", map[string]any{"name": "third"}))
	if err != nil {
		t.Fatal(err)
	}
	api3 := api3Resp.Data["id"].(string)

	create, err := p.CreateDomainName(ctx, apigwNR(account, region, "CreateDomainName", map[string]any{
		"domainName":            "API.Example.COM.:443",
		"endpointConfiguration": map[string]any{"types": []any{"REGIONAL"}},
		"securityPolicy":        "TLS_1_2",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if got := create.Data["domainName"]; got != "api.example.com" {
		t.Fatalf("CreateDomainName wire domainName = %v, want normalized", got)
	}
	// Get/update also normalize input.
	if _, err := p.GetDomainName(ctx, apigwNR(account, region, "GetDomainName", map[string]any{"domainName": "API.EXAMPLE.COM."})); err != nil {
		t.Fatalf("GetDomainName normalized lookup: %v", err)
	}
	upd, err := p.UpdateDomainName(ctx, apigwNR(account, region, "UpdateDomainName", map[string]any{
		"domainName": "API.Example.COM.",
		"patchOperations": []any{
			map[string]any{"op": "replace", "path": "/securityPolicy", "value": "TLS_1_0"},
			map[string]any{"op": "replace", "path": "/routingMode", "value": "API_MAPPING_ONLY"},
			map[string]any{"op": "replace", "path": "/mutualTlsAuthentication/truststoreUri", "value": "s3://bucket/ts.pem"},
			map[string]any{"op": "replace", "path": "/mutualTlsAuthentication/truststoreVersion", "value": "v2"},
			map[string]any{"op": "replace", "path": "/endpointConfiguration/types/0", "value": "EDGE"},
		},
	}))
	if err != nil {
		t.Fatalf("UpdateDomainName normalized lookup: %v", err)
	}
	if upd.Data["domainName"] != "api.example.com" || upd.Data["securityPolicy"] != "TLS_1_0" ||
		upd.Data["routingMode"] != "API_MAPPING_ONLY" {
		t.Fatalf("UpdateDomainName wire = %#v", upd.Data)
	}
	mtls, _ := upd.Data["mutualTlsAuthentication"].(map[string]any)
	if mtls == nil || mtls["truststoreUri"] != "s3://bucket/ts.pem" || mtls["truststoreVersion"] != "v2" {
		t.Fatalf("UpdateDomainName mTLS wire = %#v", upd.Data)
	}
	// Condition lookup with mixed/trailing domain in ARN resolves normalized record.
	keys, err := p.ResolveResourceConditionKeys(ctx,
		authz.Request{Service: "apigateway", Action: "GET", AccountID: account, Region: region},
		"arn:aws:apigateway:us-east-1::/domainnames/API.EXAMPLE.COM.", "DomainName")
	if err != nil || len(keys["apigateway:Resource/EndpointType"]) != 1 {
		t.Fatalf("normalized domain condition lookup keys=%v err=%v", keys, err)
	}

	// Root (none), single-segment and multi-segment base paths; longest matching
	// segment prefix wins.
	rootMapping, err := p.CreateBasePathMapping(ctx, apigwNR(account, region, "CreateBasePathMapping", map[string]any{
		"domainName": "API.EXAMPLE.COM.", "restApiId": api1, "stage": "prod",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if rootMapping.Data["basePath"] != "(none)" {
		t.Fatalf("root mapping basePath = %v", rootMapping.Data["basePath"])
	}
	if _, err := p.CreateBasePathMapping(ctx, apigwNR(account, region, "CreateBasePathMapping", map[string]any{
		"domainName": "api.example.com", "basePath": "api", "restApiId": api2, "stage": "prod",
	})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.CreateBasePathMapping(ctx, apigwNR(account, region, "CreateBasePathMapping", map[string]any{
		"domainName": "api.example.com", "basePath": "api/v2", "restApiId": api3, "stage": "prod",
	})); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		path, wantAPI, wantResource string
	}{
		{"/items", api1, "/items"},
		{"/api/items", api2, "/items"},
		{"/api/v2/items", api3, "/items"},
		{"/api/v2", api3, "/"},
	}
	for _, tc := range cases {
		res, err := p.ResolveExecuteAPIDomain(ctx, "aws", account, region, "API.EXAMPLE.COM.:443", tc.path)
		if err != nil {
			t.Fatalf("resolve %q: %v", tc.path, err)
		}
		if res.APIID != tc.wantAPI || res.Stage != "prod" || res.ResourcePath != tc.wantResource {
			t.Fatalf("resolve %q = %+v, want api=%s path=%s", tc.path, res, tc.wantAPI, tc.wantResource)
		}
		if res.DomainARN != "arn:aws:execute-api:us-east-1:"+account+":/domainnames/api.example.com" {
			t.Fatalf("resolve %q DomainARN = %q", tc.path, res.DomainARN)
		}
	}
}

func TestAPIGatewayWireAndUpdatePersistence(t *testing.T) {
	const (
		account = "111111111111"
		region  = "us-east-1"
	)
	p := New(store.NewMemoryResourceStore())
	ctx := context.Background()
	create, err := p.CreateRestApi(ctx, apigwNR(account, region, "CreateRestApi", map[string]any{
		"name":                      "wire-api",
		"endpointConfiguration":     map[string]any{"types": []any{"REGIONAL"}},
		"disableExecuteApiEndpoint": true,
		"securityPolicy":            "TLS_1_2",
	}))
	if err != nil {
		t.Fatal(err)
	}
	apiID := create.Data["id"].(string)
	ep, _ := create.Data["endpointConfiguration"].(map[string]any)
	if create.Data["disableExecuteApiEndpoint"] != true || create.Data["securityPolicy"] != "TLS_1_2" || ep == nil {
		t.Fatalf("CreateRestApi wire = %#v", create.Data)
	}
	if _, ok := ep["types"]; !ok {
		t.Fatalf("CreateRestApi wire missing endpointConfiguration.types: %#v", create.Data)
	}

	if _, err := p.UpdateRestApi(ctx, apigwNR(account, region, "UpdateRestApi", map[string]any{
		"restApiId": apiID,
		"patchOperations": []any{
			map[string]any{"op": "replace", "path": "/endpointConfiguration/types/0", "value": "PRIVATE"},
			map[string]any{"op": "replace", "path": "/disableExecuteApiEndpoint", "value": "false"},
			map[string]any{"op": "replace", "path": "/securityPolicy", "value": "TLS_1_0"},
		},
	})); err != nil {
		t.Fatal(err)
	}
	get, err := p.GetRestApi(ctx, apigwNR(account, region, "GetRestApi", map[string]any{"restApiId": apiID}))
	if err != nil {
		t.Fatal(err)
	}
	if get.Data["disableExecuteApiEndpoint"] != false || get.Data["securityPolicy"] != "TLS_1_0" {
		t.Fatalf("GetRestApi after update wire = %#v", get.Data)
	}
	keys, err := p.ResolveResourceConditionKeys(ctx, authz.Request{Service: "apigateway", Action: "PATCH", AccountID: account, Region: region},
		"arn:aws:apigateway:us-east-1::/restapis/"+apiID, "RestApi")
	if err != nil {
		t.Fatal(err)
	}
	if got := keys["apigateway:Resource/EndpointType"]; len(got) != 1 || got[0] != "PRIVATE" {
		t.Fatalf("updated EndpointType keys = %v", got)
	}
	if got := keys["apigateway:Resource/DisableExecuteApiEndpoint"]; len(got) != 1 || got[0] != "false" {
		t.Fatalf("updated DisableExecuteApiEndpoint keys = %v", got)
	}

	resResp, err := p.GetResources(ctx, apigwNR(account, region, "GetResources", map[string]any{"restApiId": apiID}))
	if err != nil {
		t.Fatal(err)
	}
	rootID := resResp.Data["item"].([]map[string]any)[0]["id"].(string)
	put, err := p.PutMethod(ctx, apigwNR(account, region, "PutMethod", map[string]any{
		"restApiId": apiID, "resourceId": rootID, "httpMethod": "GET",
		"authorizationType": "CUSTOM", "apiKeyRequired": true, "authorizerId": "auth-1",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if put.Data["apiKeyRequired"] != true || put.Data["authorizerId"] != "auth-1" {
		t.Fatalf("PutMethod wire = %#v", put.Data)
	}
	method, err := p.GetMethod(ctx, apigwNR(account, region, "GetMethod", map[string]any{
		"restApiId": apiID, "resourceId": rootID, "httpMethod": "GET",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if method.Data["apiKeyRequired"] != true || method.Data["authorizerId"] != "auth-1" {
		t.Fatalf("GetMethod wire = %#v", method.Data)
	}
	resResp, err = p.GetResources(ctx, apigwNR(account, region, "GetResources", map[string]any{"restApiId": apiID}))
	if err != nil {
		t.Fatal(err)
	}
	root := resResp.Data["item"].([]map[string]any)[0]
	methods := root["resourceMethods"].(map[string]resourceMethod)
	if !methods["GET"].ApiKeyRequired || methods["GET"].AuthorizerID != "auth-1" {
		t.Fatalf("GetResources method wire = %#v", methods["GET"])
	}
}

func TestAPIGatewayInvokeFallbackErrorsAndPartition(t *testing.T) {
	const (
		account = "111111111111"
		region  = "us-east-1"
	)
	rs := store.NewMemoryResourceStore()
	p := New(rs)
	ctx := context.Background()
	apiID, _, _ := seedAPIGatewayConditionFixture(t, p, account, region)

	// Default-off arbitrary host: no stored custom domain, legacy path fallback
	// (apiId/stage/resourcePath params) still routes through provider Invoke.
	legacy, err := p.Invoke(ctx, &model.NormalizedRequest{
		Service: "execute-api", Action: "Invoke", AccountID: account, Region: region,
		Params: map[string]any{
			"_domainName": "service.internal", "_requestPath": "/" + apiID + "/prod/items",
			"_apiId": apiID, "_stageName": "prod", "_resourcePath": "/items",
			"_httpMethod": "GET", "_body": []byte{},
		},
	})
	if err != nil || legacy.HTTPStatus != 200 {
		t.Fatalf("default-off legacy fallback Invoke = %#v err=%v", legacy, err)
	}

	// Custom domain with enforcement enabled: mapped invocation works.
	if _, err := p.CreateDomainName(ctx, apigwNR(account, region, "CreateDomainName", map[string]any{"domainName": "api.example.com"})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.CreateBasePathMapping(ctx, apigwNR(account, region, "CreateBasePathMapping", map[string]any{
		"domainName": "api.example.com", "basePath": "v1", "restApiId": apiID, "stage": "prod",
	})); err != nil {
		t.Fatal(err)
	}
	mapped := &model.NormalizedRequest{
		Service: "execute-api", Action: "Invoke", AccountID: account, Region: region,
		Params: map[string]any{
			"_domainName": "api.example.com", "_requestPath": "/v1/items",
			"_apiId": apiID, "_stageName": "prod", "_resourcePath": "/",
			"_httpMethod": "GET", "_body": []byte{},
		},
	}
	mapped.SetMeta("aws_iam_enforcement", "true")
	mapped.SetMeta("aws_partition", "aws-cn")
	resp, err := p.Invoke(ctx, mapped)
	if err != nil || resp.HTTPStatus != 200 {
		t.Fatalf("custom-domain mapped Invoke = %#v err=%v", resp, err)
	}
	// Partition is carried into the domain ARN resolved for authorization.
	partRes, err := p.ResolveExecuteAPIDomain(ctx, "aws-cn", account, region, "api.example.com", "/v1/items")
	if err != nil || partRes.DomainARN != "arn:aws-cn:execute-api:us-east-1:"+account+":/domainnames/api.example.com" {
		t.Fatalf("partition domain resolution = %+v err=%v", partRes, err)
	}

	// Unknown domain with enforcement metadata does not silently take the
	// legacy fallback.
	unknown := &model.NormalizedRequest{
		Service: "execute-api", Action: "Invoke", AccountID: account, Region: region,
		Params: map[string]any{
			"_domainName": "unknown.example.com", "_requestPath": "/x",
			"_apiId": apiID, "_stageName": "prod", "_resourcePath": "/items",
			"_httpMethod": "GET", "_body": []byte{},
		},
	}
	unknown.SetMeta("aws_iam_enforcement", "true")
	if _, err := p.Invoke(ctx, unknown); err == nil {
		t.Fatal("unknown custom domain with enforcement should error")
	}

	// Stage-less mapping fails closed and does not fall back.
	if _, err := p.CreateBasePathMapping(ctx, apigwNR(account, region, "CreateBasePathMapping", map[string]any{
		"domainName": "api.example.com", "basePath": "nostage", "restApiId": apiID,
	})); err != nil {
		t.Fatal(err)
	}
	stageLess := &model.NormalizedRequest{
		Service: "execute-api", Action: "Invoke", AccountID: account, Region: region,
		Params: map[string]any{
			"_domainName": "api.example.com", "_requestPath": "/nostage/items",
			"_apiId": apiID, "_stageName": "prod", "_resourcePath": "/items",
			"_httpMethod": "GET", "_body": []byte{},
		},
	}
	stageLess.SetMeta("aws_iam_enforcement", "true")
	if _, err := p.Invoke(ctx, stageLess); err == nil {
		t.Fatal("stage-less mapping should fail closed")
	} else if pe, ok := err.(*model.ProviderError); !ok || pe.HTTPStatus != 404 || pe.Code != "NotFoundException" {
		t.Fatalf("stage-less mapping error = %#v", err)
	}

	// Store/JSON errors during domain resolution classify as 500 internal and
	// do not leak raw internal strings.
	internalStore := New(conditionLookupErrorStore{
		ResourceStore: rs,
		getErr:        errors.New("database connection refused"),
	})
	storeErrNR := &model.NormalizedRequest{
		Service: "execute-api", Action: "Invoke", AccountID: account, Region: region,
		Params: map[string]any{
			"_domainName": "api.example.com", "_requestPath": "/v1/items",
			"_httpMethod": "GET", "_body": []byte{},
		},
	}
	_, err = internalStore.Invoke(ctx, storeErrNR)
	pe, ok := err.(*model.ProviderError)
	if !ok || pe.HTTPStatus != 500 || pe.Code != "InternalServerErrorException" {
		t.Fatalf("store error Invoke = %#v", err)
	}
	if strings.Contains(pe.Message, "database") || strings.Contains(pe.Message, "connection") {
		t.Fatalf("store error leaked internal detail: %q", pe.Message)
	}

	// Malformed base path mapping JSON is an internal server error, not 404.
	if err := rs.Create(ctx, account, region, store.ResourceEntry{
		Type: rtBasePathMapping, ID: "api.example.com/bad", Data: []byte(`{not-json`),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.ResolveExecuteAPIDomain(ctx, "aws", account, region, "api.example.com", "/bad/items"); err == nil {
		t.Fatal("malformed mapping JSON should fail")
	}
	badMapNR := &model.NormalizedRequest{
		Service: "execute-api", Action: "Invoke", AccountID: account, Region: region,
		Params: map[string]any{
			"_domainName": "api.example.com", "_requestPath": "/bad/items",
			"_httpMethod": "GET", "_body": []byte{},
		},
	}
	badMapNR.SetMeta("aws_iam_enforcement", "true")
	_, err = p.Invoke(ctx, badMapNR)
	pe, ok = err.(*model.ProviderError)
	if !ok || pe.HTTPStatus != 500 || pe.Code != "InternalServerErrorException" {
		t.Fatalf("malformed mapping Invoke = %#v", err)
	}
	if strings.Contains(pe.Message, "json") || strings.Contains(pe.Message, "{not") {
		t.Fatalf("malformed mapping leaked internal detail: %q", pe.Message)
	}

	// Malformed stored resource JSON during standard invoke is also an
	// internal server error rather than 404.
	if err := rs.Create(ctx, account, region, store.ResourceEntry{
		Type: rtResource, ID: "corrupt-resource", Data: []byte(`{bad-json`),
	}); err != nil {
		t.Fatal(err)
	}
	_, err = p.Invoke(ctx, &model.NormalizedRequest{
		Service: "execute-api", Action: "Invoke", AccountID: account, Region: region,
		Params: map[string]any{
			"_apiId": apiID, "_stageName": "prod", "_resourcePath": "/items",
			"_httpMethod": "GET", "_body": []byte{},
		},
	})
	pe, ok = err.(*model.ProviderError)
	if !ok || pe.HTTPStatus != 500 || pe.Code != "InternalServerErrorException" {
		t.Fatalf("malformed resource JSON Invoke = %#v", err)
	}
	if strings.Contains(pe.Message, "json") || strings.Contains(pe.Message, "invalid") {
		t.Fatalf("malformed resource leaked internal detail: %q", pe.Message)
	}
}

func TestAPIGatewayInvokeUpstreamIOErrorIsSanitizedServerError(t *testing.T) {
	const (
		account = "111111111111"
		region  = "us-east-1"
	)
	p := New(store.NewMemoryResourceStore())
	ctx := context.Background()
	apiResp, err := p.CreateRestApi(ctx, apigwNR(account, region, "CreateRestApi", map[string]any{"name": "io-api"}))
	if err != nil {
		t.Fatal(err)
	}
	apiID := apiResp.Data["id"].(string)
	resResp, err := p.GetResources(ctx, apigwNR(account, region, "GetResources", map[string]any{"restApiId": apiID}))
	if err != nil {
		t.Fatal(err)
	}
	rootID := resResp.Data["item"].([]map[string]any)[0]["id"].(string)
	if _, err := p.PutMethod(ctx, apigwNR(account, region, "PutMethod", map[string]any{
		"restApiId": apiID, "resourceId": rootID, "httpMethod": "GET", "authorizationType": "NONE",
	})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.PutIntegration(ctx, apigwNR(account, region, "PutIntegration", map[string]any{
		"restApiId": apiID, "resourceId": rootID, "httpMethod": "GET",
		"type": "HTTP_PROXY", "integrationHttpMethod": "GET", "uri": "http://127.0.0.1:1/internal-secret-path",
	})); err != nil {
		t.Fatal(err)
	}
	_, err = p.Invoke(ctx, &model.NormalizedRequest{
		Service: "execute-api", Action: "Invoke", AccountID: account, Region: region,
		Params: map[string]any{
			"_apiId": apiID, "_stageName": "prod", "_resourcePath": "/",
			"_httpMethod": "GET", "_body": []byte{},
		},
	})
	pe, ok := err.(*model.ProviderError)
	if !ok || pe.HTTPStatus != 502 || pe.Code != "InternalServerErrorException" {
		t.Fatalf("upstream IO error = %#v", err)
	}
	if strings.Contains(pe.Message, "127.0.0.1") || strings.Contains(pe.Message, "internal-secret") || strings.Contains(pe.Message, "refused") {
		t.Fatalf("upstream IO error leaked internal detail: %q", pe.Message)
	}
}
