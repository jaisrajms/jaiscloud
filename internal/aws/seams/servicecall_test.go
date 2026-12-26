package seams_test

import (
	"context"
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/authz"
	functionprovider "jaiscloud/internal/aws/provider/lambda"
	"jaiscloud/internal/aws/provider/notification"
	"jaiscloud/internal/aws/provider/queue"
	"jaiscloud/internal/aws/seams"
	"jaiscloud/internal/aws/servicecall"
	sqsstore "jaiscloud/internal/aws/store/sqs"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/events"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

func TestSeamsServiceCallsAuthorizedByResourcePolicies(t *testing.T) {
	clock.SetGlobalClock(clock.FixedClock{T: time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	rs := store.NewMemoryResourceStore()
	messages := sqsstore.NewMemoryMessageStore()
	bus := events.NewEventBus()
	queueP := queue.New(rs, messages, bus)
	notifP := notification.New(rs, messages, bus)
	reg := provider.NewRegistry().Register(queueP).Register(notifP)

	resolver, err := authz.NewResolver(nil)
	if err != nil {
		t.Fatal(err)
	}
	filter := authz.NewFilter(resolver)
	policies := authz.NewResourcePolicyProviders()
	policies.Register("sqs", queueP)
	policies.Register("sns", notifP)
	filter.ResourcePolicies = policies

	scope := seams.Scope{Account: "000000000000", Region: "us-east-1", Clock: clock.RealClock{}, Port: 4566}
	prefixOf := func(service string) string {
		if service == "sqs" {
			return "Queue"
		}
		return "Notification"
	}
	seamSet := seams.NewSet(reg, prefixOf, scope)
	seamSet.SetServiceCallAuthorizer(authz.NewServiceCallAuthorizer(filter))

	topicARN := "arn:aws:sns:us-east-1:000000000000:events"
	queueARN := "arn:aws:sqs:us-east-1:000000000000:orders"
	queuePolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"sns.amazonaws.com"},"Action":"sqs:SendMessage","Resource":"` + queueARN + `","Condition":{"StringEquals":{"aws:SourceArn":"` + topicARN + `","aws:SourceAccount":"000000000000"}}}]}`
	if _, err := queueP.Routes()["Queue.CreateQueue"](context.Background(), &model.NormalizedRequest{
		Service: "sqs", AccountID: "000000000000", Region: "us-east-1", Port: 4566,
		Params:     map[string]any{"QueueName": "orders", "Attributes": map[string]string{"Policy": queuePolicy}},
		ResourceID: arn.ResourceID("us-east-1", "000000000000"),
	}); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	if err := seamSet.SQS().InternalSend(ctx, queueARN, "hello", nil, queue.SourceContext{
		SourceArn: topicARN, SourceAccount: "000000000000", ServicePrincipal: "sns.amazonaws.com",
	}); err != nil {
		t.Fatalf("allowed SNS->SQS seam call denied: %v", err)
	}
	if err := seamSet.SQS().InternalSend(ctx, queueARN, "evil", nil, queue.SourceContext{
		SourceArn: "arn:aws:sns:us-east-1:000000000000:other", SourceAccount: "000000000000", ServicePrincipal: "sns.amazonaws.com",
	}); err == nil || !strings.Contains(err.Error(), "AccessDenied") {
		t.Fatalf("mismatched source SNS->SQS call = %v", err)
	}

	// S3 notifications to SNS carry their source through the context helper.
	bucketARN := "arn:aws:s3:::uploads"
	if _, err := notifP.Routes()["Notification.CreateTopic"](ctx, &model.NormalizedRequest{
		Service: "sns", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{"Name": "events", "Attributes": map[string]string{
			"Policy": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"s3.amazonaws.com"},"Action":"sns:Publish","Resource":"` + topicARN + `","Condition":{"StringEquals":{"aws:SourceArn":"` + bucketARN + `","aws:SourceAccount":"000000000000"}}}]}`,
		}},
		ResourceID: arn.ResourceID("us-east-1", "000000000000"),
	}); err != nil {
		t.Fatal(err)
	}
	if pol, err := notifP.ResourcePolicyDocument(ctx, topicARN); err != nil || !strings.Contains(pol, "s3.amazonaws.com") {
		t.Fatalf("topic policy not stored: pol=%q err=%v", pol, err)
	}
	pubCtx := servicecall.WithSource(ctx, bucketARN, "000000000000", "s3.amazonaws.com")
	if err := seamSet.SNS().InternalPublishRaw(pubCtx, topicARN, "event"); err != nil {
		t.Fatalf("allowed S3->SNS seam call denied: %v", err)
	}
	badCtx := servicecall.WithSource(ctx, "arn:aws:s3:::other", "000000000000", "s3.amazonaws.com")
	if err := seamSet.SNS().InternalPublishRaw(badCtx, topicARN, "event"); err == nil || !strings.Contains(err.Error(), "AccessDenied") {
		t.Fatalf("mismatched source S3->SNS call = %v", err)
	}
}

func TestSeamsLambdaServiceCallAuthorizedByFunctionPolicy(t *testing.T) {
	ctx := context.Background()
	rs := store.NewMemoryResourceStore()
	funcP := functionprovider.New(rs)
	reg := provider.NewRegistry().Register(funcP)
	prefixOf := func(service string) string {
		if service == "lambda" {
			return "Function"
		}
		return service
	}
	resolver, err := authz.NewResolver(nil)
	if err != nil {
		t.Fatal(err)
	}
	filter := authz.NewFilter(resolver)
	policies := authz.NewResourcePolicyRegistry()
	policies.RegisterNamespace("lambda", funcP)
	filter.ResourcePolicies = policies
	seamSet := seams.NewSet(reg, prefixOf, seams.Scope{Account: "000000000000", Region: "us-east-1", Clock: clock.RealClock{}, Port: 4566})
	seamSet.SetServiceCallAuthorizer(authz.NewServiceCallAuthorizer(filter))

	rid := func(_, name string) string { return "arn:aws:lambda:us-east-1:000000000000:function:" + name }
	if _, err := funcP.Routes()["Function.CreateFunction"](ctx, &model.NormalizedRequest{
		Service: "lambda", AccountID: "000000000000", Region: "us-east-1", Params: map[string]any{
			"FunctionName": "worker", "Runtime": "provided", "Role": "arn:aws:iam::000000000000:role/r", "Handler": "x",
			"Code": map[string]any{"ZipFile": base64.StdEncoding.EncodeToString([]byte("zip"))},
		}, ResourceID: rid,
	}); err != nil {
		t.Fatal(err)
	}
	// Allow S3 invocations only from the named bucket, using SourceAccount.
	if _, err := funcP.Routes()["Function.AddPermission"](ctx, &model.NormalizedRequest{
		Service: "lambda", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{
			"_function_name": "worker", "StatementId": "s3", "Principal": "s3.amazonaws.com",
			"Action": "lambda:InvokeFunction", "SourceArn": "arn:aws:s3:::allowed-bucket",
		}, ResourceID: rid,
	}); err != nil {
		t.Fatal(err)
	}
	fnARN := "arn:aws:lambda:us-east-1:000000000000:function:worker"
	allowedCtx := servicecall.WithSource(ctx, "arn:aws:s3:::allowed-bucket", "000000000000", "s3.amazonaws.com")
	if err := seamSet.Lambda().InternalInvokeRaw(allowedCtx, fnARN, []byte(`{}`)); err != nil {
		t.Fatalf("allowed S3->Lambda call denied: %v", err)
	}
	badCtx := servicecall.WithSource(ctx, "arn:aws:s3:::other-bucket", "000000000000", "s3.amazonaws.com")
	if err := seamSet.Lambda().InternalInvokeRaw(badCtx, fnARN, []byte(`{}`)); err == nil || !strings.Contains(err.Error(), "AccessDenied") {
		t.Fatalf("confused-deputy S3->Lambda call = %v", err)
	}

	// Secrets Manager rotation invokes the function as secretsmanager.amazonaws.com
	// with the secret ARN as aws:SourceArn.
	secretARN := "arn:aws:secretsmanager:us-east-1:000000000000:secret:app/db-AbCdEf"
	if _, err := funcP.Routes()["Function.AddPermission"](ctx, &model.NormalizedRequest{
		Service: "lambda", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{
			"_function_name": "worker", "StatementId": "rotate", "Principal": "secretsmanager.amazonaws.com",
			"Action": "lambda:InvokeFunction", "SourceArn": secretARN,
		}, ResourceID: rid,
	}); err != nil {
		t.Fatal(err)
	}
	rotateCtx := servicecall.WithSourceScope(ctx, secretARN, "000000000000", "us-east-1", "secretsmanager.amazonaws.com")
	if err := seamSet.Lambda().InternalInvokeRaw(rotateCtx, fnARN, []byte(`{}`)); err != nil {
		t.Fatalf("allowed rotation call denied: %v", err)
	}
	wrongSecret := servicecall.WithSourceScope(ctx, "arn:aws:secretsmanager:us-east-1:000000000000:secret:other-AbCdEf", "000000000000", "us-east-1", "secretsmanager.amazonaws.com")
	if err := seamSet.Lambda().InternalInvokeRaw(wrongSecret, fnARN, []byte(`{}`)); err == nil || !strings.Contains(err.Error(), "AccessDenied") {
		t.Fatalf("confused-deputy rotation call = %v", err)
	}
}
