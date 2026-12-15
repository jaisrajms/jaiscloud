package lambda

import (
	"context"
	"errors"
	"net/http"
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
		"FunctionName": "fn", "Runtime": "provided", "Role": "arn:aws:iam::000000000000:role/r", "Handler": "x",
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
		"FunctionName": "fn", "Runtime": "provided", "Role": "arn:aws:iam::000000000000:role/r", "Handler": "x",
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
