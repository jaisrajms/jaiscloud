package main

import (
	"context"
	"testing"

	cloudwatchprovider "jaiscloud/internal/aws/provider/cloudwatch"
	emrcontainersprovider "jaiscloud/internal/aws/provider/emroneks"
	stackprovider "jaiscloud/internal/aws/provider/stack"
	sfnprovider "jaiscloud/internal/aws/provider/stepfunctions"
	taggingprovider "jaiscloud/internal/aws/provider/tagging"
	sfnstore "jaiscloud/internal/aws/store/stepfunctions"
	"jaiscloud/internal/config"
	"jaiscloud/internal/events"
	"jaiscloud/internal/store"

	awsiamauthz "jaiscloud/internal/aws/authz"
)

func TestBuildIAMEnforcementFilterWiresTagProviders(t *testing.T) {
	ctx := context.Background()
	rs := store.NewMemoryResourceStore()
	emrc := emrcontainersprovider.New(rs, events.NewEventBus())
	defer emrc.Shutdown(ctx)
	app := &AppContext{
		CWP:      cloudwatchprovider.New(rs, nil),
		SfnP:     sfnprovider.New(sfnstore.NewMemoryStepFunctionsStore()).WithResourceStore(rs),
		EMRCP:    emrc,
		StackP:   stackprovider.New(rs),
		TaggingP: taggingprovider.New(rs),
	}
	filter, err := buildIAMEnforcementFilter(&config.Config{}, app)
	if err != nil {
		t.Fatalf("buildIAMEnforcementFilter: %v", err)
	}
	reg, ok := filter.ResourcePolicies.(*awsiamauthz.ResourcePolicyRegistry)
	if !ok {
		t.Fatalf("ResourcePolicies = %T, want *authz.ResourcePolicyRegistry", filter.ResourcePolicies)
	}

	alarmARN := "arn:aws:cloudwatch:us-east-1:123456789012:alarm:high-cpu"
	if err := rs.Create(ctx, "123456789012", "us-east-1", store.ResourceEntry{
		Type: "cloudwatch_tags", ID: alarmARN, Data: []byte(`{"env":"prod"}`),
	}); err != nil {
		t.Fatal(err)
	}
	tags, err := reg.TagsFor(ctx, "cloudwatch:DescribeAlarms", alarmARN)
	if err != nil || tags["env"] != "prod" {
		t.Fatalf("cloudwatch provider tag lookup = %v err=%v", tags, err)
	}

	// The Resource Groups Tagging store is a generic cross-service tag lookup.
	smARN := "arn:aws:states:us-east-1:123456789012:stateMachine:demo"
	if err := rs.Create(ctx, "123456789012", "us-east-1", store.ResourceEntry{
		Type: "tagging_resource", ID: smARN, Data: []byte(`{"ARN":"` + smARN + `","Tags":{"team":"core"}}`),
	}); err != nil {
		t.Fatal(err)
	}
	tags, err = reg.TagsFor(ctx, "states:DescribeStateMachine", smARN)
	if err != nil || tags["team"] != "core" {
		t.Fatalf("cross-service tagging lookup = %v err=%v", tags, err)
	}
}
