package iamauth

import (
	"context"
	"testing"

	pubsubpb "cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func TestPubSubRESTGRPCResolution(t *testing.T) {
	ctx := context.Background()
	res := store.NewMemoryResourceStore()
	env := &AdapterEnv{Resources: res, DefaultProject: "proj"}
	reg := NewRegistry()
	RegisterDefaultAdapters(reg, env)
	adapter, _ := reg.Adapter("pubsub")
	rr := adapter.(RESTResolver)
	r, err := rr.ResolveREST(ctx, env, &model.NormalizedRequest{Service: "pubsub", Action: "TopicPublish", Params: map[string]any{
		"project": "proj", "name": "topics/t",
	}})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "pubsub.topics.publish" ||
		r.Checks[0].Resource.PolicyType != PolicyTypeTopic || r.Checks[0].Resource.PolicyID != "t" {
		t.Fatalf("TopicPublish resolution = %+v err=%v", r, err)
	}
	r, err = rr.ResolveREST(ctx, env, &model.NormalizedRequest{Service: "pubsub", Action: "SubscriptionPull", Params: map[string]any{
		"project": "proj", "name": "subscriptions/s",
	}})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "pubsub.subscriptions.consume" ||
		r.Checks[0].Resource.PolicyType != PolicyTypeSubscription || r.Checks[0].Resource.PolicyID != "s" {
		t.Fatalf("SubscriptionPull resolution = %+v err=%v", r, err)
	}
	gr := adapter.(GRPCResolver)
	r, err = gr.ResolveGRPC(ctx, env, pubsubpb.Publisher_Publish_FullMethodName, &pubsubpb.PublishRequest{Topic: "projects/proj/topics/t"})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "pubsub.topics.publish" {
		t.Fatalf("gRPC Publish resolution = %+v err=%v", r, err)
	}
	r, err = gr.ResolveGRPC(ctx, env, pubsubpb.Subscriber_StreamingPull_FullMethodName, &pubsubpb.StreamingPullRequest{Subscription: "projects/proj/subscriptions/s"})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "pubsub.subscriptions.consume" || r.Checks[0].Resource.PolicyID != "s" {
		t.Fatalf("gRPC StreamingPull resolution = %+v err=%v", r, err)
	}
	if _, err := gr.ResolveGRPC(ctx, env, pubsubpb.Subscriber_StreamingPull_FullMethodName, &pubsubpb.StreamingPullRequest{}); err == nil {
		t.Fatal("StreamingPull with empty subscription did not fail closed")
	}
	r, err = gr.ResolveGRPC(ctx, env, pubsubpb.Subscriber_CreateSnapshot_FullMethodName, &pubsubpb.CreateSnapshotRequest{Name: "projects/proj/snapshots/s", Subscription: "projects/proj/subscriptions/sub"})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "pubsub.snapshots.create" {
		t.Fatalf("CreateSnapshot resolution = %+v err=%v", r, err)
	}
}
