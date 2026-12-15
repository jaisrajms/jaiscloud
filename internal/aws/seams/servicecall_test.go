package seams_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/authz"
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
