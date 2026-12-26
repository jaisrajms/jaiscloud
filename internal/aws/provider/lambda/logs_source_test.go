package lambda

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/servicecall"
	"jaiscloud/internal/logstream"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

type captureLambdaLogs struct {
	sources []servicecall.Source
}

func (c *captureLambdaLogs) InternalCreateLogGroup(ctx context.Context, _ string) error {
	src, _ := servicecall.FromContext(ctx)
	c.sources = append(c.sources, src)
	return nil
}

func (c *captureLambdaLogs) InternalPutEvents(ctx context.Context, _, _ string, _ []logstream.Event) error {
	src, _ := servicecall.FromContext(ctx)
	c.sources = append(c.sources, src)
	return nil
}

func TestLambdaPlatformLogsOverrideInheritedServiceSource(t *testing.T) {
	ctx := context.Background()
	p := New(store.NewMemoryResourceStore())
	rid := func(_, name string) string { return "arn:aws:lambda:us-east-1:000000000000:function:" + name }
	if _, err := p.CreateFunction(ctx, &model.NormalizedRequest{
		Service: "lambda", AccountID: "000000000000", Region: "us-east-1",
		Params:     map[string]any{"FunctionName": "worker", "Runtime": "provided", "Role": "arn:aws:iam::000000000000:role/r", "Handler": "x", "Code": testLambdaCodeParam()},
		ResourceID: rid,
	}); err != nil {
		t.Fatal(err)
	}
	logs := &captureLambdaLogs{}
	p.SetLogsAPI(logs)
	// Inherited SNS call source should not leak into Lambda's own platform logs.
	snsCtx := servicecall.WithSourceScope(ctx, "arn:aws:sns:us-east-1:000000000000:topic", "000000000000", "us-east-1", "sns.amazonaws.com")
	if _, err := p.InvokeFunction(snsCtx, &model.NormalizedRequest{
		Service: "lambda", AccountID: "000000000000", Region: "us-east-1",
		Params:     map[string]any{"_function_name": "worker", "_payload": []byte(`{}`)},
		ResourceID: rid,
	}); err != nil {
		t.Fatal(err)
	}
	if len(logs.sources) == 0 {
		t.Fatal("platform logs not written")
	}
	for _, src := range logs.sources {
		if src.SourceArn != "arn:aws:lambda:us-east-1:000000000000:function:worker" || src.SourceAccount != "000000000000" || src.Region != "us-east-1" || src.ServicePrincipal != "lambda.amazonaws.com" {
			t.Fatalf("platform log source = %+v", src)
		}
	}
}
