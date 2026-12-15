package notification

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/servicecall"
)

type captureSNSLambdaInvoker struct {
	target string
	src    servicecall.Source
}

func (c *captureSNSLambdaInvoker) InvokeInternal(ctx context.Context, functionName string, _ []byte) ([]byte, error) {
	c.target = functionName
	c.src, _ = servicecall.FromContext(ctx)
	return nil, nil
}

func TestSNSLambdaDeliveryPreservesFullTargetARN(t *testing.T) {
	inv := &captureSNSLambdaInvoker{}
	p := &SNSProvider{}
	p.SetLambdaInvoker(inv)
	topicARN := "arn:aws:sns:us-east-1:111122223333:events"
	fnARN := "arn:aws:lambda:eu-west-1:444455556666:function:worker"
	if err := p.deliverToLambda(context.Background(), "sub", topicARN, "mid", "msg", "", fnARN, nil); err != nil {
		t.Fatal(err)
	}
	if inv.target != fnARN {
		t.Fatalf("lambda target = %q, want full ARN %q", inv.target, fnARN)
	}
	if inv.src.SourceArn != topicARN || inv.src.SourceAccount != "111122223333" || inv.src.ServicePrincipal != "sns.amazonaws.com" {
		t.Fatalf("source context = %+v", inv.src)
	}
}
