package lambda

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"jaiscloud/internal/aws/authz"
	"jaiscloud/internal/aws/authz/policy"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func lambdaTestRID(kind, name string) string {
	if kind == "lambda-event-source-mapping" {
		return "arn:aws:lambda:us-east-1:000000000000:event-source-mapping:" + name
	}
	return "arn:aws:lambda:us-east-1:000000000000:function:" + name
}

func lambdaTestNR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service: "lambda", AccountID: "000000000000", Region: "us-east-1", Cloud: model.CloudAWS,
		Params: params, ResourceID: lambdaTestRID,
	}
}

func TestLambdaResourcePolicyCrossAccountAndStoreError(t *testing.T) {
	ctx := context.Background()
	p := New(store.NewMemoryResourceStore())
	if _, err := p.CreateFunction(ctx, lambdaTestNR(map[string]any{
		"FunctionName": "fn", "Runtime": "provided", "Role": "arn:aws:iam::000000000000:role/r", "Handler": "x", "Code": testLambdaCodeParam(),
	})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.AddPermission(ctx, lambdaTestNR(map[string]any{
		"_function_name": "fn", "StatementId": "allow", "Principal": "111111111111", "Action": "lambda:InvokeFunction",
	})); err != nil {
		t.Fatal(err)
	}
	fnARN := "arn:aws:lambda:us-east-1:000000000000:function:fn"
	pols, err := p.PoliciesFor(ctx, policy.Request{Action: "lambda:InvokeFunction", Resource: fnARN})
	if err != nil {
		t.Fatal(err)
	}
	if len(pols) != 1 {
		t.Fatalf("policies = %+v", pols)
	}
	identityDoc, err := policy.ParsePolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"lambda:InvokeFunction","Resource":"*"}]}`,
		policy.PolicyIdentity{Kind: policy.PolicyKindInline, Name: "allow"})
	if err != nil {
		t.Fatal(err)
	}
	req := policy.Request{
		Action: "lambda:InvokeFunction", Resource: fnARN,
		Principal: policy.PrincipalContext{
			Type: policy.PrincipalTypeUser, AccountID: "111111111111",
			ARN: "arn:aws:iam::111111111111:user/bob",
		},
		ResourceOwnerAccount: "000000000000",
	}
	dec := (&policy.Evaluator{}).Evaluate(policy.EvaluationInput{Request: req, ResourcePolicies: pols})
	if dec.Allowed {
		t.Fatalf("cross-account Lambda invoke without identity allow should deny: %+v", dec)
	}
	dec = (&policy.Evaluator{}).Evaluate(policy.EvaluationInput{
		Request: req, Identity: policy.IdentityPolicies{Identity: []policy.Policy{identityDoc}}, ResourcePolicies: pols,
	})
	if !dec.Allowed {
		t.Fatalf("cross-account Lambda invoke with both allows denied: %+v", dec)
	}

	// Non-NotFound store errors propagate so evaluation fails closed.
	failing := New(failingLambdaStore{ResourceStore: store.NewMemoryResourceStore(), getErr: errors.New("store boom")})
	if _, err := failing.PoliciesFor(ctx, policy.Request{Action: "lambda:InvokeFunction", Resource: fnARN}); err == nil {
		t.Fatal("expected store error from PoliciesFor")
	}
	// Missing policy on a clean store is not an error.
	if got, err := New(store.NewMemoryResourceStore()).PoliciesFor(ctx, policy.Request{Action: "lambda:InvokeFunction", Resource: fnARN}); err != nil || len(got) != 0 {
		t.Fatalf("missing policy = %v, %v", got, err)
	}
}

type failingLambdaStore struct {
	store.ResourceStore
	getErr error
}

func (s failingLambdaStore) Get(ctx context.Context, account, region, typ, id string) (store.ResourceEntry, error) {
	if s.getErr != nil {
		return store.ResourceEntry{}, s.getErr
	}
	return s.ResourceStore.Get(ctx, account, region, typ, id)
}

type fakeLambdaFieldAuthorizer struct{ allow bool }

func (f fakeLambdaFieldAuthorizer) AllowsField(context.Context, string, string) bool { return f.allow }

func TestLambdaGetFunctionConfigurationTagsGate(t *testing.T) {
	ctx := context.Background()
	p := New(store.NewMemoryResourceStore())
	if _, err := p.CreateFunction(ctx, lambdaTestNR(map[string]any{
		"FunctionName": "fn", "Runtime": "provided", "Role": "arn:aws:iam::000000000000:role/r", "Handler": "x", "Code": testLambdaCodeParam(),
		"Tags": map[string]any{"env": "prod"},
	})); err != nil {
		t.Fatal(err)
	}
	withAuthorizer := func(allow bool) *model.NormalizedRequest {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://localhost/2015-03-31/functions/fn/configuration", nil)
		req = req.WithContext(authz.ContextWithFieldAuthorizer(req.Context(), fakeLambdaFieldAuthorizer{allow: allow}))
		nr := lambdaTestNR(map[string]any{"_function_name": "fn"})
		nr.Raw = req
		return nr
	}
	denied, err := p.GetFunctionConfiguration(ctx, withAuthorizer(false))
	if err != nil {
		t.Fatal(err)
	}
	if _, has := denied.Data["Tags"]; has {
		t.Fatalf("GetFunctionConfiguration returned Tags without lambda:ListTags: %#v", denied.Data)
	}
	allowed, err := p.GetFunctionConfiguration(ctx, withAuthorizer(true))
	if err != nil {
		t.Fatal(err)
	}
	if _, has := allowed.Data["Tags"]; !has {
		t.Fatalf("GetFunctionConfiguration missing Tags with lambda:ListTags: %#v", allowed.Data)
	}
	// Default-off (no raw request / no authorizer) preserves Tags.
	plain, err := p.GetFunctionConfiguration(ctx, lambdaTestNR(map[string]any{"_function_name": "fn"}))
	if err != nil {
		t.Fatal(err)
	}
	if _, has := plain.Data["Tags"]; !has {
		t.Fatalf("GetFunctionConfiguration default-off missing Tags: %#v", plain.Data)
	}
}

type lambdaFieldAuthorizerFunc func(context.Context, string, string) bool

func (f lambdaFieldAuthorizerFunc) AllowsField(ctx context.Context, action, resource string) bool {
	return f(ctx, action, resource)
}

func TestLambdaReturnedOnlyFieldsFromMetadataAndErrorsPreserved(t *testing.T) {
	ctx := context.Background()
	p := New(store.NewMemoryResourceStore())
	if _, err := p.CreateFunction(ctx, lambdaTestNR(map[string]any{
		"FunctionName": "fn", "Runtime": "provided", "Role": "arn:aws:iam::000000000000:role/r", "Handler": "x", "Code": testLambdaCodeParam(),
		"Tags": map[string]any{"env": "prod"},
	})); err != nil {
		t.Fatal(err)
	}
	fnARN := "arn:aws:lambda:us-east-1:000000000000:function:fn"
	nrWithAuthorizer := func(authorizer authz.FieldAuthorizer) *model.NormalizedRequest {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://localhost/", nil)
		req = req.WithContext(authz.ContextWithFieldAuthorizer(req.Context(), authorizer))
		nr := lambdaTestNR(map[string]any{"_function_name": "fn"})
		nr.Raw = req
		return nr
	}
	deny := lambdaFieldAuthorizerFunc(func(context.Context, string, string) bool { return false })
	allowListTags := lambdaFieldAuthorizerFunc(func(_ context.Context, action, resource string) bool {
		return action == "lambda:ListTags" && resource == fnARN
	})

	deniedGet, err := p.GetFunction(ctx, nrWithAuthorizer(deny))
	if err != nil {
		t.Fatalf("denied GetFunction: %v", err)
	}
	if _, has := deniedGet.Data["Tags"]; has {
		t.Fatalf("GetFunction returned top-level Tags without lambda:ListTags: %#v", deniedGet.Data)
	}
	cfg, _ := deniedGet.Data["Configuration"].(map[string]any)
	if _, has := cfg["Tags"]; has || cfg["FunctionName"] != "fn" {
		t.Fatalf("GetFunction Configuration = %#v", cfg)
	}
	deniedCfg, err := p.GetFunctionConfiguration(ctx, nrWithAuthorizer(deny))
	if err != nil {
		t.Fatalf("denied GetFunctionConfiguration: %v", err)
	}
	if _, has := deniedCfg.Data["Tags"]; has {
		t.Fatalf("GetFunctionConfiguration returned Tags without lambda:ListTags: %#v", deniedCfg.Data)
	}

	allowedGet, err := p.GetFunction(ctx, nrWithAuthorizer(allowListTags))
	if err != nil {
		t.Fatalf("allowed GetFunction: %v", err)
	}
	if _, has := allowedGet.Data["Tags"]; !has {
		t.Fatalf("GetFunction missing top-level Tags with lambda:ListTags: %#v", allowedGet.Data)
	}
	allowedCfgMap, _ := allowedGet.Data["Configuration"].(map[string]any)
	if _, has := allowedCfgMap["Tags"]; !has {
		t.Fatalf("GetFunction Configuration missing Tags with lambda:ListTags: %#v", allowedCfgMap)
	}
	allowedCfg, err := p.GetFunctionConfiguration(ctx, nrWithAuthorizer(allowListTags))
	if err != nil {
		t.Fatalf("allowed GetFunctionConfiguration: %v", err)
	}
	if _, has := allowedCfg.Data["Tags"]; !has {
		t.Fatalf("GetFunctionConfiguration missing Tags with lambda:ListTags: %#v", allowedCfg.Data)
	}

	// Default-off parity: no authorizer anywhere keeps all Tags.
	plainGet, err := p.GetFunction(ctx, lambdaTestNR(map[string]any{"_function_name": "fn"}))
	if err != nil {
		t.Fatalf("plain GetFunction: %v", err)
	}
	if _, has := plainGet.Data["Tags"]; !has {
		t.Fatalf("GetFunction default-off missing Tags: %#v", plainGet.Data)
	}
	plainCfg, err := p.GetFunctionConfiguration(ctx, lambdaTestNR(map[string]any{"_function_name": "fn"}))
	if err != nil {
		t.Fatalf("plain GetFunctionConfiguration: %v", err)
	}
	if _, has := plainCfg.Data["Tags"]; !has {
		t.Fatalf("GetFunctionConfiguration default-off missing Tags: %#v", plainCfg.Data)
	}

	// Existing errors are preserved unchanged; the gate never runs on the
	// error path.
	missing := nrWithAuthorizer(deny)
	missing.Params["_function_name"] = "missing"
	_, err = p.GetFunction(ctx, missing)
	var pe *model.ProviderError
	if !errors.As(err, &pe) || pe.Code != "ResourceNotFoundException" || pe.HTTPStatus != 404 {
		t.Fatalf("missing GetFunction error = %v", err)
	}
}

func TestLambdaReturnedOnlyGateErrorIsGenericAndLogged(t *testing.T) {
	ctx := context.Background()
	p := New(store.NewMemoryResourceStore())
	if _, err := p.CreateFunction(ctx, lambdaTestNR(map[string]any{
		"FunctionName": "fn", "Runtime": "provided", "Role": "arn:aws:iam::000000000000:role/r", "Handler": "x", "Code": testLambdaCodeParam(),
		"Tags": map[string]any{"env": "prod"},
	})); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	oldLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(oldLogger) })

	original := lambdaFilterReturnedOnlyFields
	lambdaFilterReturnedOnlyFields = func(context.Context, *model.NormalizedRequest, string, string, map[string]any, http.Header, string) error {
		return errors.New("sensitive-gate-detail")
	}
	t.Cleanup(func() { lambdaFilterReturnedOnlyFields = original })

	for _, call := range []struct {
		name string
		fn   func(context.Context, *model.NormalizedRequest) (*model.ProviderResponse, error)
		op   string
	}{
		{"GetFunction", p.GetFunction, "GetFunction"},
		{"GetFunctionConfiguration", p.GetFunctionConfiguration, "GetFunctionConfiguration"},
	} {
		_, err := call.fn(ctx, lambdaTestNR(map[string]any{"_function_name": "fn"}))
		var pe *model.ProviderError
		if !errors.As(err, &pe) {
			t.Fatalf("%s error = %v, want ProviderError", call.name, err)
		}
		if pe.Code != "InternalError" || pe.HTTPStatus != 500 {
			t.Fatalf("%s error = %+v", call.name, pe)
		}
		if pe.Message != "Internal server error" || strings.Contains(pe.Message, "sensitive-gate-detail") {
			t.Fatalf("%s leaked internal gate detail: %q", call.name, pe.Message)
		}
	}
	if !strings.Contains(logs.String(), "sensitive-gate-detail") {
		t.Fatalf("gate detail was not logged: %s", logs.String())
	}
}
