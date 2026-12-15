package secret

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/servicecall"
)

type captureRotationInvoker struct {
	sources  []servicecall.Source
	payloads [][]byte
}

func (c *captureRotationInvoker) InternalInvokeRaw(ctx context.Context, _ string, payload []byte) error {
	src, _ := servicecall.FromContext(ctx)
	c.sources = append(c.sources, src)
	c.payloads = append(c.payloads, append([]byte(nil), payload...))
	return nil
}

func TestRotationLambdaInvocationCarriesSecretsManagerSource(t *testing.T) {
	inv := &captureRotationInvoker{}
	p := &SecretProvider{invoker: inv}
	secretARN := "arn:aws:secretsmanager:eu-west-1:111122223333:secret:app/db-AbCdEf"
	lambdaARN := "arn:aws:lambda:eu-west-1:111122223333:function:rotate"
	p.runRotationLambda(context.Background(), "app/db", secretARN, "token-1", lambdaARN)
	if len(inv.sources) != 4 {
		t.Fatalf("rotation steps = %d, want 4", len(inv.sources))
	}
	for i, src := range inv.sources {
		if src.SourceArn != secretARN || src.SourceAccount != "111122223333" || src.Region != "eu-west-1" || src.ServicePrincipal != "secretsmanager.amazonaws.com" {
			t.Fatalf("step %d source context = %+v", i, src)
		}
	}
}
