package dispatcher

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/servicecall"
	"jaiscloud/internal/config"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

type captureAuth struct {
	service, action       string
	account, region       string
	sourceArn, sourceAcct string
	principal             string
	called                bool
}

func (c *captureAuth) AuthorizeServiceCall(_ context.Context, service, action string, _ map[string]any,
	accountID, region string, sourceArn, sourceAccount, servicePrincipal, _ string) error {
	c.called = true
	c.service, c.action = service, action
	c.account, c.region = accountID, region
	c.sourceArn, c.sourceAcct, c.principal = sourceArn, sourceAccount, servicePrincipal
	return nil
}

func TestDispatcherAuthorizesServiceCallWithStateMachineSource(t *testing.T) {
	reg := provider.NewRegistry()
	var gotParams map[string]any
	reg.RegisterAll(map[string]provider.HandlerFunc{"Function.InvokeFunction": func(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
		gotParams = nr.Params
		return provider.OK(map[string]any{}), nil
	}})
	d := New(reg, &config.Config{Region: "us-east-1", AccountID: "000000000000"})
	auth := &captureAuth{}
	d.SetServiceCallAuthorizer(auth)
	ctx := servicecall.WithSource(context.Background(), "arn:aws:states:us-east-1:000000000000:stateMachine:wf", "000000000000", "states.amazonaws.com")
	if _, err := d.Dispatch(ctx, "Function", "InvokeFunction", map[string]any{"_function_name": "fn"}); err != nil {
		t.Fatal(err)
	}
	if !auth.called || auth.service != "lambda" || auth.action != "InvokeFunction" ||
		auth.sourceArn != "arn:aws:states:us-east-1:000000000000:stateMachine:wf" ||
		auth.sourceAcct != "000000000000" || auth.principal != "states.amazonaws.com" {
		t.Fatalf("authorizer call = %+v", auth)
	}
	if gotParams["_function_name"] != "fn" {
		t.Fatalf("params = %+v", gotParams)
	}
}

func TestDispatcherUsesSourceAndTargetScopeNotConfigDefault(t *testing.T) {
	reg := provider.NewRegistry()
	var gotNR *model.NormalizedRequest
	reg.RegisterAll(map[string]provider.HandlerFunc{"Function.InvokeFunction": func(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
		gotNR = nr
		return provider.OK(map[string]any{}), nil
	}})
	// Config default is 000000000000/us-east-1; execution is 111122223333/eu-west-1.
	d := New(reg, &config.Config{Region: "us-east-1", AccountID: "000000000000"})
	auth := &captureAuth{}
	d.SetServiceCallAuthorizer(auth)
	ctx := servicecall.WithSourceScope(context.Background(),
		"arn:aws:states:eu-west-1:111122223333:stateMachine:wf", "111122223333", "eu-west-1", "states.amazonaws.com")
	if _, err := d.Dispatch(ctx, "Function", "InvokeFunction", map[string]any{"_function_name": "fn"}); err != nil {
		t.Fatal(err)
	}
	if auth.account != "111122223333" || auth.region != "eu-west-1" {
		t.Fatalf("authorizer scope = %s/%s, want execution scope", auth.account, auth.region)
	}
	if gotNR == nil || gotNR.AccountID != "111122223333" || gotNR.Region != "eu-west-1" {
		t.Fatalf("dispatched request scope = %+v", gotNR)
	}
	// A full target ARN in a different account/region overrides the execution scope.
	targetARN := "arn:aws:lambda:ap-south-1:444455556666:function:worker"
	if _, err := d.Dispatch(ctx, "Function", "InvokeFunction", map[string]any{"_function_name": targetARN}); err != nil {
		t.Fatal(err)
	}
	if auth.account != "444455556666" || auth.region != "ap-south-1" {
		t.Fatalf("authorizer target scope = %s/%s", auth.account, auth.region)
	}
	if gotNR == nil || gotNR.AccountID != "444455556666" || gotNR.Region != "ap-south-1" {
		t.Fatalf("dispatched target scope = %+v", gotNR)
	}
}
