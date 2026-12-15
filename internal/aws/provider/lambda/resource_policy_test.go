package lambda

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/authz/policy"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func TestLambdaResourcePolicyProvider(t *testing.T) {
	p := New(store.NewMemoryResourceStore())
	rid := func(kind, name string) string {
		if kind == "lambda-event-source-mapping" {
			return "arn:aws:lambda:us-east-1:000000000000:event-source-mapping:" + name
		}
		return "arn:aws:lambda:us-east-1:000000000000:function:" + name
	}
	nr := &model.NormalizedRequest{Service: "lambda", AccountID: "000000000000", Region: "us-east-1", Cloud: model.CloudAWS,
		Params: map[string]any{"FunctionName": "fn", "Runtime": "provided", "Role": "arn:aws:iam::000000000000:role/r", "Handler": "x"}, ResourceID: rid}
	if _, err := p.CreateFunction(context.Background(), nr); err != nil {
		t.Fatal(err)
	}
	permNR := &model.NormalizedRequest{Service: "lambda", AccountID: "000000000000", Region: "us-east-1", Cloud: model.CloudAWS,
		Params: map[string]any{"_function_name": "fn", "StatementId": "allow-other", "Principal": "111111111111", "Action": "lambda:InvokeFunction"}, ResourceID: rid}
	if _, err := p.AddPermission(context.Background(), permNR); err != nil {
		t.Fatal(err)
	}
	fnARN := "arn:aws:lambda:us-east-1:000000000000:function:fn"
	pols, err := p.PoliciesFor(context.Background(), policy.Request{Action: "lambda:InvokeFunction", Resource: fnARN})
	if err != nil {
		t.Fatalf("PoliciesFor: %v", err)
	}
	if len(pols) == 0 {
		t.Fatal("expected function policy")
	}
	// Cross-account caller in 111111111111 is allowed by the function policy.
	dec := policy.EvaluatePolicyDocument(pols[0], policy.Request{
		Action: "lambda:InvokeFunction", Resource: fnARN,
		Principal: policy.PrincipalContext{Type: policy.PrincipalTypeUser, AccountID: "111111111111", ARN: "arn:aws:iam::111111111111:user/bob"},
	})
	if !dec.Allowed {
		t.Fatalf("function policy should allow cross-account account principal: %+v", dec)
	}
	// A caller from another account is not.
	dec = policy.EvaluatePolicyDocument(pols[0], policy.Request{
		Action: "lambda:InvokeFunction", Resource: fnARN,
		Principal: policy.PrincipalContext{Type: policy.PrincipalTypeUser, AccountID: "222222222222", ARN: "arn:aws:iam::222222222222:user/bob"},
	})
	if dec.Allowed {
		t.Fatalf("function policy unexpectedly allowed other account: %+v", dec)
	}
	_ = model.CloudAWS
}
