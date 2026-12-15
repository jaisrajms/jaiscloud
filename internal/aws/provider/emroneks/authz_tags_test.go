package emroneks

import (
	"context"
	"errors"
	"testing"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/events"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

type emrcTagErrorStore struct {
	store.ResourceStore
	err error
}

func (s emrcTagErrorStore) Get(context.Context, string, string, string, string) (store.ResourceEntry, error) {
	return store.ResourceEntry{}, s.err
}

func emrcTestNR(action string, params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:    "emr-containers",
		Action:     action,
		AccountID:  "123456789012",
		Region:     "us-east-1",
		Params:     params,
		ResourceID: awsarn.ResourceID("us-east-1", "123456789012"),
	}
}

func TestEMRContainersResourceTagsLookupAndLifecycle(t *testing.T) {
	ctx := context.Background()
	res := store.NewMemoryResourceStore()
	p := New(res, events.NewEventBus())
	defer p.Shutdown(ctx)
	routes := p.Routes()

	vcResp, err := routes["EMRContainers.CreateVirtualCluster"](ctx, emrcTestNR("CreateVirtualCluster", map[string]any{
		"name":              "vc-tags",
		"containerProvider": map[string]any{"id": "eks-1"},
		"tags":              map[string]any{"env": "prod"},
	}))
	if err != nil {
		t.Fatal(err)
	}
	vcID := vcResp.Data["id"].(string)
	vcARN := vcResp.Data["arn"].(string)
	tags, err := p.ResourceTagsForARN(ctx, vcARN)
	if err != nil || tags["env"] != "prod" {
		t.Fatalf("virtual cluster tags = %v err=%v", tags, err)
	}

	// Tag/untag through the ARN path updates the lookup immediately.
	if _, err := routes["EMRContainers.TagResource"](ctx, emrcTestNR("TagResource", map[string]any{
		"resourceArn": vcARN,
		"tags":        map[string]any{"team": "core"},
	})); err != nil {
		t.Fatal(err)
	}
	tags, err = p.ResourceTagsForARN(ctx, vcARN)
	if err != nil || tags["team"] != "core" || tags["env"] != "prod" {
		t.Fatalf("tagged virtual cluster = %v err=%v", tags, err)
	}
	if _, err := routes["EMRContainers.UntagResource"](ctx, emrcTestNR("UntagResource", map[string]any{
		"resourceArn": vcARN,
		"tagKeys":     []any{"env"},
	})); err != nil {
		t.Fatal(err)
	}
	tags, err = p.ResourceTagsForARN(ctx, vcARN)
	if err != nil || tags["env"] != "" || tags["team"] != "core" {
		t.Fatalf("untagged virtual cluster = %v err=%v", tags, err)
	}

	// Nested job run and managed endpoint paths resolve their stored tags.
	runResp, err := routes["EMRContainers.StartJobRun"](ctx, emrcTestNR("StartJobRun", map[string]any{
		"virtualClusterId": vcID,
		"name":             "run-1",
		"executionRoleArn": "arn:aws:iam::123456789012:role/run",
		"releaseLabel":     "emr-7.5.0",
		"jobDriver":        map[string]any{},
		"tags":             map[string]any{"env": "run"},
	}))
	if err != nil {
		t.Fatal(err)
	}
	runARN := runResp.Data["arn"].(string)
	if tags, err := p.ResourceTagsForARN(ctx, runARN); err != nil || tags["env"] != "run" {
		t.Fatalf("job run tags = %v err=%v", tags, err)
	}
	epResp, err := routes["EMRContainers.CreateManagedEndpoint"](ctx, emrcTestNR("CreateManagedEndpoint", map[string]any{
		"_path_virtualClusterId": vcID,
		"name":                   "ep-1",
		"type":                   "spark",
		"releaseLabel":           "emr-7.5.0",
		"executionRoleArn":       "arn:aws:iam::123456789012:role/ep",
		"tags":                   map[string]any{"env": "endpoint"},
	}))
	if err != nil {
		t.Fatal(err)
	}
	epARN := epResp.Data["arn"].(string)
	if tags, err := p.ResourceTagsForARN(ctx, epARN); err != nil || tags["env"] != "endpoint" {
		t.Fatalf("managed endpoint tags = %v err=%v", tags, err)
	}

	// Job template ARN formatter and tag CRUD/delete.
	jtResp, err := routes["EMRContainers.CreateJobTemplate"](ctx, emrcTestNR("CreateJobTemplate", map[string]any{
		"name":            "jt-tags",
		"jobTemplateData": map[string]any{},
		"tags":            map[string]any{"env": "tpl"},
	}))
	if err != nil {
		t.Fatal(err)
	}
	jtID := jtResp.Data["id"].(string)
	jtARN := jtResp.Data["arn"].(string)
	if tags, err := p.ResourceTagsForARN(ctx, jtARN); err != nil || tags["env"] != "tpl" {
		t.Fatalf("job template tags = %v err=%v", tags, err)
	}
	if _, err := routes["EMRContainers.TagResource"](ctx, emrcTestNR("TagResource", map[string]any{
		"resourceArn": jtARN,
		"tags":        map[string]any{"team": "data"},
	})); err != nil {
		t.Fatal(err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, jtARN); err != nil || tags["team"] != "data" {
		t.Fatalf("tagged job template = %v err=%v", tags, err)
	}
	if _, err := routes["EMRContainers.DeleteJobTemplate"](ctx, emrcTestNR("DeleteJobTemplate", map[string]any{"id": jtID})); err != nil {
		t.Fatal(err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, jtARN); err != nil || len(tags) != 0 {
		t.Fatalf("deleted job template tags = %v err=%v", tags, err)
	}

	// Security configuration ARN formatter and delete.
	scResp, err := routes["EMRContainers.CreateSecurityConfiguration"](ctx, emrcTestNR("CreateSecurityConfiguration", map[string]any{
		"name":                      "sc-tags",
		"securityConfigurationData": map[string]any{},
		"tags":                      map[string]any{"env": "sec"},
	}))
	if err != nil {
		t.Fatal(err)
	}
	scID := scResp.Data["id"].(string)
	scARN := scResp.Data["arn"].(string)
	if tags, err := p.ResourceTagsForARN(ctx, scARN); err != nil || tags["env"] != "sec" {
		t.Fatalf("security configuration tags = %v err=%v", tags, err)
	}
	if _, err := routes["EMRContainers.DeleteSecurityConfiguration"](ctx, emrcTestNR("DeleteSecurityConfiguration", map[string]any{"id": scID})); err != nil {
		t.Fatal(err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, scARN); err != nil || len(tags) != 0 {
		t.Fatalf("deleted security configuration tags = %v err=%v", tags, err)
	}

	// Account/region-scoped and unsupported ARNs return no tags.
	if tags, err := p.ResourceTagsForARN(ctx, "arn:aws:emr-containers:us-east-1:999999999999:/virtualclusters/"+vcID); err != nil || len(tags) != 0 {
		t.Fatalf("other account = %v err=%v", tags, err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, "arn:aws:emr-containers:us-west-2:123456789012:/virtualclusters/"+vcID); err != nil || len(tags) != 0 {
		t.Fatalf("other region = %v err=%v", tags, err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, "arn:aws:emr-containers:us-east-1:123456789012:/unknown/id"); err != nil || len(tags) != 0 {
		t.Fatalf("unknown path = %v err=%v", tags, err)
	}

	// Store and JSON errors propagate (fail closed).
	failing := New(emrcTagErrorStore{ResourceStore: store.NewMemoryResourceStore(), err: errors.New("store down")}, events.NewEventBus())
	defer failing.Shutdown(ctx)
	if _, err := failing.ResourceTagsForARN(ctx, vcARN); err == nil {
		t.Fatal("expected store error to propagate")
	}
	badARN := "arn:aws:emr-containers:us-east-1:123456789012:/virtualclusters/badjson"
	if err := res.Create(ctx, "123456789012", "us-east-1", store.ResourceEntry{
		Type: rtVirtualCluster, ID: "badjson", Data: []byte("not-json"),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.ResourceTagsForARN(ctx, badARN); err == nil {
		t.Fatal("expected JSON error to propagate")
	}
}
