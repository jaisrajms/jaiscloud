package authz

import (
	"context"
	"errors"
	"strings"
	"testing"

	"jaiscloud/internal/aws/authz/policy"
)

type fakeAPIGatewayConditionResolver struct {
	keys  map[string][]string
	err   error
	calls []string
}

func (f *fakeAPIGatewayConditionResolver) ResolveResourceConditionKeys(_ context.Context, _ Request, resourceARN, resourceType string) (map[string][]string, error) {
	f.calls = append(f.calls, resourceType+":"+resourceARN)
	if f.err != nil {
		return nil, f.err
	}
	return f.keys, nil
}

type fakeExecuteAPIDomainResolver struct {
	resolution ExecuteAPIDomainResolution
	err        error
	partition  string
	host       string
	path       string
}

func (f *fakeExecuteAPIDomainResolver) ResolveExecuteAPIDomain(_ context.Context, partition, _, _, host, path string) (ExecuteAPIDomainResolution, error) {
	f.partition, f.host, f.path = partition, host, path
	if f.err != nil {
		return ExecuteAPIDomainResolution{}, f.err
	}
	return f.resolution, nil
}

func parseFilterPolicy(t *testing.T, name, doc string) policy.Policy {
	t.Helper()
	p, err := policy.ParsePolicy(doc, policy.PolicyIdentity{Kind: policy.PolicyKindInline, Name: name})
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}
	return p
}

func TestConditionContextStoredAPIGatewayResourceKeys(t *testing.T) {
	const (
		account = "111111111111"
		region  = "us-east-1"
		arn     = "arn:aws:apigateway:us-east-1::/restapis/abc"
	)
	resolver := &fakeAPIGatewayConditionResolver{keys: map[string][]string{
		"apigateway:Resource/ApiName":                   {"orders-api"},
		"apigateway:Resource/EndpointType":              {"REGIONAL"},
		"apigateway:Resource/DisableExecuteApiEndpoint": {"true"},
	}}
	req := Request{
		Service: "apigateway", Action: "GetRestApi", Region: region, AccountID: account,
		Params: map[string]any{"restApiId": "abc"},
	}
	ctx, err := BuildConditionContext(req, ConditionOptions{
		Action:                           "apigateway:GET",
		Resource:                         arn,
		ResourceType:                     "RestApi",
		ServiceResourceConditionResolver: resolver,
	})
	if err != nil {
		t.Fatalf("BuildConditionContext: %v", err)
	}
	if got := mustGet(t, ctx, "apigateway:Resource/ApiName"); got[0] != "orders-api" {
		t.Fatalf("Resource/ApiName = %v", got)
	}
	if got := mustGet(t, ctx, "apigateway:Resource/EndpointType"); got[0] != "REGIONAL" {
		t.Fatalf("Resource/EndpointType = %v", got)
	}
	if got := mustGet(t, ctx, "apigateway:Resource/DisableExecuteApiEndpoint"); got[0] != "true" {
		t.Fatalf("Resource/DisableExecuteApiEndpoint = %v", got)
	}
	if len(resolver.calls) != 1 || resolver.calls[0] != "RestApi:"+arn {
		t.Fatalf("resolver calls = %v", resolver.calls)
	}

	// Lookup errors fail condition context construction (and therefore authz).
	wantErr := errors.New("store down")
	failing := &fakeAPIGatewayConditionResolver{err: wantErr}
	if _, err := BuildConditionContext(req, ConditionOptions{
		Action: "apigateway:GET", Resource: arn, ResourceType: "RestApi",
		ServiceResourceConditionResolver: failing,
	}); err == nil || !strings.Contains(err.Error(), "store down") {
		t.Fatalf("resource lookup error = %v, want fail-closed error", err)
	}

	// Request-derived keys remain populated alongside resource keys.
	req.Params = map[string]any{
		"restApiId": "abc", "httpMethod": "POST", "apiKeyRequired": true,
		"endpointConfiguration": map[string]any{"types": []any{"REGIONAL"}},
	}
	ctx, err = BuildConditionContext(req, ConditionOptions{
		Action: "apigateway:PUT", Resource: arn, ResourceType: "Method",
		ServiceResourceConditionResolver: &fakeAPIGatewayConditionResolver{keys: map[string][]string{
			"apigateway:Resource/ApiKeyRequired": {"true"},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]string{
		"apigateway:Request/RestApiId":       "abc",
		"apigateway:Request/Method":          "POST",
		"apigateway:Request/ApiKeyRequired":  "true",
		"apigateway:Request/EndpointType":    "REGIONAL",
		"apigateway:Resource/ApiKeyRequired": "true",
	} {
		if got := mustGet(t, ctx, key); got[0] != want {
			t.Errorf("%s = %v, want %q", key, got, want)
		}
	}
}

func TestFilterAPIGatewayStoredResourceConditionsAllowDenyExplicitDeny(t *testing.T) {
	const (
		account = "111111111111"
		region  = "us-east-1"
		arn     = "arn:aws:apigateway:us-east-1::/restapis/abc"
	)
	user := Principal{Kind: PrincipalUser, AccountID: account, ARN: "arn:aws:iam::111111111111:user/alice", UserName: "alice"}
	req := Request{
		Service: "apigateway", Action: "GetRestApi", Method: "GET",
		Path: "/restapis/abc", Region: region, AccountID: account,
		Params: map[string]any{"restApiId": "abc"},
	}
	resolver := &fakeAPIGatewayConditionResolver{keys: map[string][]string{
		"apigateway:Resource/ApiName": {"orders-api"},
	}}
	allowDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"apigateway:GET","Resource":"` + arn + `","Condition":{"StringEquals":{"apigateway:Resource/ApiName":"orders-api"}}}]}`
	explicitDoc := `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":"apigateway:*","Resource":"*"},
		{"Effect":"Deny","Action":"apigateway:GET","Resource":"` + arn + `","Condition":{"StringEquals":{"apigateway:Resource/ApiName":"orders-api"}}}
	]}`

	allowFilter := newTestFilter(t, &staticPolicySource{identity: policy.IdentityPolicies{
		Identity: []policy.Policy{parseFilterPolicy(t, "allow-api-condition", allowDoc)},
	}})
	allowFilter.Resolver.ServiceResourceConditionResolver = resolver
	res := allowFilter.Authorize(context.Background(), FilterInput{Request: req, Principal: user})
	if !res.Allowed {
		t.Fatalf("matching stored ApiName denied: %+v", res)
	}

	// Non-matching stored resource value fails the Allow condition (implicit deny).
	resolver.keys["apigateway:Resource/ApiName"] = []string{"other-api"}
	res = allowFilter.Authorize(context.Background(), FilterInput{Request: req, Principal: user})
	if res.Allowed || len(res.Denials) == 0 || res.Denials[0].Explicit {
		t.Fatalf("non-matching stored ApiName result = %+v, want implicit deny", res)
	}

	// Explicit deny condition wins over wildcard Allow.
	resolver.keys["apigateway:Resource/ApiName"] = []string{"orders-api"}
	explicitFilter := newTestFilter(t, &staticPolicySource{identity: policy.IdentityPolicies{
		Identity: []policy.Policy{parseFilterPolicy(t, "explicit-api-condition", explicitDoc)},
	}})
	explicitFilter.Resolver.ServiceResourceConditionResolver = resolver
	res = explicitFilter.Authorize(context.Background(), FilterInput{Request: req, Principal: user})
	if res.Allowed || len(res.Denials) == 0 || !res.Denials[0].Explicit {
		t.Fatalf("explicit deny with stored ApiName result = %+v", res)
	}

	// Resolver errors fail closed even when a wildcard Allow matches.
	resolver.err = errors.New("store unavailable")
	wildcardFilter := newTestFilter(t, &staticPolicySource{identity: policy.IdentityPolicies{
		Identity: []policy.Policy{allowPolicy(t, policy.PolicyKindInline, "allow-all-api", "apigateway:*", "*")},
	}})
	wildcardFilter.Resolver.ServiceResourceConditionResolver = resolver
	res = wildcardFilter.Authorize(context.Background(), FilterInput{Request: req, Principal: user})
	if res.Allowed || len(res.Denials) == 0 || !strings.Contains(res.Denials[0].DecisionReason, "store unavailable") {
		t.Fatalf("resolver error result = %+v, want fail-closed denial", res)
	}
}

func TestFilterAPIGatewayMethodConditionKeys(t *testing.T) {
	const (
		account = "111111111111"
		region  = "us-east-1"
	)
	user := Principal{Kind: PrincipalUser, AccountID: account, ARN: "arn:aws:iam::111111111111:user/alice", UserName: "alice"}
	methodARN := "arn:aws:apigateway:us-east-1::/restapis/abc/resources/r1/methods/POST"
	req := Request{
		Service: "apigateway", Action: "GetMethod", Method: "GET",
		Path: "/restapis/abc/resources/r1/methods/POST", Region: region, AccountID: account,
		Params: map[string]any{"restApiId": "abc", "resourceId": "r1", "httpMethod": "POST"},
	}
	resolver := &fakeAPIGatewayConditionResolver{keys: map[string][]string{
		"apigateway:Resource/ApiKeyRequired":         {"true"},
		"apigateway:Resource/RouteAuthorizationType": {"AWS_IAM"},
	}}
	doc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"apigateway:GET","Resource":"` + methodARN + `","Condition":{"StringEquals":{"apigateway:Resource/ApiKeyRequired":"true","apigateway:Resource/RouteAuthorizationType":"AWS_IAM"}}}]}`
	f := newTestFilter(t, &staticPolicySource{identity: policy.IdentityPolicies{
		Identity: []policy.Policy{parseFilterPolicy(t, "allow-method", doc)},
	}})
	f.Resolver.ServiceResourceConditionResolver = resolver
	res := f.Authorize(context.Background(), FilterInput{Request: req, Principal: user})
	if !res.Allowed {
		t.Fatalf("stored method keys should allow: %+v", res)
	}
	if len(resolver.calls) != 1 || resolver.calls[0] != "Method:"+methodARN {
		t.Fatalf("resolver calls = %v", resolver.calls)
	}
	resolver.keys["apigateway:Resource/ApiKeyRequired"] = []string{"false"}
	res = f.Authorize(context.Background(), FilterInput{Request: req, Principal: user})
	if res.Allowed {
		t.Fatalf("method ApiKeyRequired mismatch should deny: %+v", res)
	}
}

func TestExecuteAPICustomDomainViaDomainArnConditions(t *testing.T) {
	const (
		account = "111111111111"
		region  = "us-east-1"
		apiID   = "abc123"
	)
	domainARN := "arn:aws:execute-api:us-east-1:111111111111:/domainnames/api.example.com"
	apiARN := "arn:aws:execute-api:us-east-1:111111111111:abc123/prod/GET/items"
	user := Principal{Kind: PrincipalUser, AccountID: account, ARN: "arn:aws:iam::111111111111:user/alice", UserName: "alice"}
	req := Request{
		Service: "execute-api", Action: "Invoke", Method: "GET", Path: "/v1/items",
		Region: region, AccountID: account,
		Params: map[string]any{
			"_domainName": "api.example.com", "_requestPath": "/v1/items",
			"_httpMethod": "GET", "_apiId": "", "_stageName": "", "_resourcePath": "/",
		},
	}
	domainResolver := &fakeExecuteAPIDomainResolver{resolution: ExecuteAPIDomainResolution{
		APIID: apiID, Stage: "prod", ResourcePath: "/items", DomainARN: domainARN,
	}}

	// Resource hook resolves the mapped execute-api ARN as well.
	r := testResolver(t)
	r.ExecuteAPIDomainResolver = domainResolver
	resolution := r.Resolve(req)
	if !hasPair(resolution, "execute-api:Invoke", apiARN) {
		t.Fatalf("custom domain resolution actions = %v, want %s", actionResourceStrings(resolution), apiARN)
	}
	if domainResolver.host != "api.example.com" || domainResolver.path != "/v1/items" {
		t.Fatalf("domain resolver got host=%q path=%q", domainResolver.host, domainResolver.path)
	}

	allowDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"execute-api:Invoke","Resource":"` + apiARN + `","Condition":{"ArnEquals":{"execute-api:viaDomainArn":"` + domainARN + `"}}}]}`
	explicitDoc := `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":"execute-api:Invoke","Resource":"*"},
		{"Effect":"Deny","Action":"execute-api:Invoke","Resource":"*","Condition":{"ArnEquals":{"execute-api:viaDomainArn":"` + domainARN + `"}}}
	]}`
	newDomainFilter := func(doc string) *Filter {
		f := newTestFilter(t, &staticPolicySource{identity: policy.IdentityPolicies{
			Identity: []policy.Policy{parseFilterPolicy(t, "domain-policy", doc)},
		}})
		f.Resolver.ExecuteAPIDomainResolver = domainResolver
		return f
	}

	allowed := newDomainFilter(allowDoc).Authorize(context.Background(), FilterInput{Request: req, Principal: user})
	if !allowed.Allowed {
		t.Fatalf("matching viaDomainArn denied: %+v", allowed)
	}

	denied := newDomainFilter(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"execute-api:Invoke","Resource":"`+apiARN+`","Condition":{"ArnEquals":{"execute-api:viaDomainArn":"arn:aws:execute-api:us-east-1:111111111111:/domainnames/other.example.com"}}}]}`).
		Authorize(context.Background(), FilterInput{Request: req, Principal: user})
	if denied.Allowed {
		t.Fatalf("non-matching viaDomainArn should deny: %+v", denied)
	}

	explicit := newDomainFilter(explicitDoc).Authorize(context.Background(), FilterInput{Request: req, Principal: user})
	if explicit.Allowed || len(explicit.Denials) == 0 || !explicit.Denials[0].Explicit {
		t.Fatalf("explicit deny viaDomainArn result = %+v", explicit)
	}

	// Unknown/unresolvable custom domains fail closed even for wildcard Allow.
	domainResolver.err = errors.New("custom domain not found")
	failing := newDomainFilter(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"execute-api:Invoke","Resource":"*"}]}`)
	failed := failing.Authorize(context.Background(), FilterInput{Request: req, Principal: user})
	if failed.Allowed || len(failed.Denials) == 0 || !strings.Contains(failed.Denials[0].DecisionReason, "custom domain not found") {
		t.Fatalf("unresolvable custom domain result = %+v, want fail-closed denial", failed)
	}

	// Standard execute-api invoke has no viaDomainArn key; a positive condition
	// on it fails closed, while unconditional allow still works.
	domainResolver.err = nil
	standardReq := Request{
		Service: "execute-api", Action: "Invoke", Method: "GET", Path: "/prod/items",
		Region: region, AccountID: account,
		Params: map[string]any{
			"_apiId": apiID, "_stageName": "prod", "_resourcePath": "/items", "_httpMethod": "GET",
		},
	}
	standardCtx, err := BuildConditionContext(standardReq, ConditionOptions{
		Action: "execute-api:Invoke", Resource: apiARN,
		ExecuteAPIDomainResolver: domainResolver,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, present := standardCtx.Get("execute-api:viaDomainArn"); present {
		t.Fatal("standard execute-api invocation must not populate viaDomainArn")
	}
	standardDenied := newDomainFilter(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"execute-api:Invoke","Resource":"`+apiARN+`","Condition":{"ArnEquals":{"execute-api:viaDomainArn":"`+domainARN+`"}}}]}`).
		Authorize(context.Background(), FilterInput{Request: standardReq, Principal: user})
	if standardDenied.Allowed {
		t.Fatalf("standard invoke with viaDomainArn condition should deny: %+v", standardDenied)
	}
	standardAllowed := newDomainFilter(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"execute-api:Invoke","Resource":"`+apiARN+`"}]}`).
		Authorize(context.Background(), FilterInput{Request: standardReq, Principal: user})
	if !standardAllowed.Allowed {
		t.Fatalf("unconditional standard invoke should allow: %+v", standardAllowed)
	}

	// A custom-domain request with no configured domain resolver fails closed.
	noResolver := newTestFilter(t, &staticPolicySource{identity: policy.IdentityPolicies{
		Identity: []policy.Policy{allowPolicy(t, policy.PolicyKindInline, "allow-all", "execute-api:Invoke", "*")},
	}})
	noResolverRes := noResolver.Authorize(context.Background(), FilterInput{Request: req, Principal: user})
	if noResolverRes.Allowed || len(noResolverRes.Denials) == 0 || !strings.Contains(noResolverRes.Denials[0].DecisionReason, "domain resolver is not configured") {
		t.Fatalf("missing domain resolver result = %+v, want fail-closed denial", noResolverRes)
	}
}

func TestFilterAllowsActionAndAuthorizeActionResourcePopulateStoredKeys(t *testing.T) {
	const (
		account = "111111111111"
		region  = "us-east-1"
		arn     = "arn:aws:apigateway:us-east-1::/restapis/abc"
	)
	user := Principal{Kind: PrincipalUser, AccountID: account, ARN: "arn:aws:iam::111111111111:user/alice", UserName: "alice"}
	req := Request{
		Service: "apigateway", Action: "GetRestApi", Method: "GET",
		Path: "/restapis/abc", Region: region, AccountID: account,
		Params: map[string]any{"restApiId": "abc"},
	}
	doc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"apigateway:GET","Resource":"` + arn + `","Condition":{"StringEquals":{"apigateway:Resource/ApiName":"orders-api"}}}]}`
	policyObj := parseFilterPolicy(t, "allow-field-condition", doc)
	f := newTestFilter(t, &staticPolicySource{identity: policy.IdentityPolicies{Identity: []policy.Policy{policyObj}}})
	resolver := &fakeAPIGatewayConditionResolver{keys: map[string][]string{
		"apigateway:Resource/ApiName": {"orders-api"},
	}}
	f.Resolver.ServiceResourceConditionResolver = resolver

	// AllowsAction (the field-authorizer path) must populate Resource and
	// ResourceType and evaluate stored Resource/* conditions.
	if !f.AllowsAction(context.Background(), FilterInput{Request: req, Principal: user}, "apigateway:GET", arn) {
		t.Fatal("AllowsAction with matching stored ApiName should allow")
	}
	if len(resolver.calls) != 1 || resolver.calls[0] != "RestApi:"+arn {
		t.Fatalf("AllowsAction resolver calls = %v, want RestApi ARN", resolver.calls)
	}
	resolver.keys["apigateway:Resource/ApiName"] = []string{"other-api"}
	if f.AllowsAction(context.Background(), FilterInput{Request: req, Principal: user}, "apigateway:GET", arn) {
		t.Fatal("AllowsAction with mismatched stored ApiName should deny")
	}

	// AuthorizeActionResource infers ResourceType from the request resolution.
	resolver.keys["apigateway:Resource/ApiName"] = []string{"orders-api"}
	resolver.calls = nil
	allowed, msg := f.AuthorizeActionResource(context.Background(), req, user, "apigateway:GET", arn, "req-1")
	if !allowed {
		t.Fatalf("AuthorizeActionResource matching stored ApiName denied: %s", msg)
	}
	if len(resolver.calls) != 1 || resolver.calls[0] != "RestApi:"+arn {
		t.Fatalf("AuthorizeActionResource resolver calls = %v, want RestApi ARN", resolver.calls)
	}
	resolver.keys["apigateway:Resource/ApiName"] = []string{"other-api"}
	if allowed, _ := f.AuthorizeActionResource(context.Background(), req, user, "apigateway:GET", arn, "req-2"); allowed {
		t.Fatal("AuthorizeActionResource mismatched stored ApiName should deny")
	}

	// Field authorizer wrapping AllowsAction uses the same stored condition path.
	fa := NewFieldAuthorizer(f, FilterInput{Request: req, Principal: user})
	resolver.keys["apigateway:Resource/ApiName"] = []string{"orders-api"}
	if !fa.AllowsField(context.Background(), "apigateway:GET", arn) {
		t.Fatal("FieldAuthorizer stored ApiName allow failed")
	}
}

func TestExecuteAPICustomDomainPartitionAndNormalization(t *testing.T) {
	const (
		account = "111111111111"
		region  = "us-east-1"
		apiID   = "abc123"
	)
	domainARN := "arn:aws-cn:execute-api:cn-north-1:111111111111:/domainnames/api.example.com"
	apiARN := "arn:aws-cn:execute-api:cn-north-1:111111111111:abc123/prod/GET/items"
	req := Request{
		Service: "execute-api", Action: "Invoke", Method: "GET", Path: "/v1/items",
		Region: "cn-north-1", AccountID: account, Partition: "aws-cn",
		Params: map[string]any{
			"_domainName": "API.EXAMPLE.COM.:443", "_requestPath": "/v1/items",
			"_httpMethod": "GET", "_apiId": "", "_stageName": "", "_resourcePath": "/",
		},
	}
	domainResolver := &fakeExecuteAPIDomainResolver{resolution: ExecuteAPIDomainResolution{
		APIID: apiID, Stage: "prod", ResourcePath: "/items", DomainARN: domainARN,
	}}
	r := testResolver(t)
	r.ExecuteAPIDomainResolver = domainResolver
	res := r.Resolve(req)
	if !hasPair(res, "execute-api:Invoke", apiARN) {
		t.Fatalf("partitioned domain resolution actions = %v", actionResourceStrings(res))
	}
	if domainResolver.partition != "aws-cn" || domainResolver.host != "api.example.com" {
		t.Fatalf("resolver got partition=%q host=%q", domainResolver.partition, domainResolver.host)
	}
	ctx, err := BuildConditionContext(req, ConditionOptions{
		Action: "execute-api:Invoke", Resource: apiARN,
		ExecuteAPIDomainResolver: domainResolver,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, ctx, "execute-api:viaDomainArn"); got[0] != domainARN {
		t.Fatalf("viaDomainArn = %v, want %q", got, domainARN)
	}
}

func TestAPIGatewayRequestDomainNameNormalizationConditionKey(t *testing.T) {
	req := Request{
		Service: "apigateway", Action: "CreateDomainName",
		Region: "us-east-1", AccountID: "111111111111",
		Params: map[string]any{"domainName": "API.Example.COM.:443"},
	}
	ctx, err := BuildConditionContext(req, ConditionOptions{Action: "apigateway:POST"})
	if err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, ctx, "apigateway:Request/DomainNameArn"); got[0] != "arn:aws:apigateway:us-east-1::/domainnames/api.example.com" {
		t.Fatalf("Request/DomainNameArn = %v", got)
	}
}
