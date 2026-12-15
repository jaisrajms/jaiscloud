package cloudwatch

import (
	"context"
	"errors"
	"testing"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/authz"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

type cwTagErrorStore struct {
	store.ResourceStore
	err error
}

func (s cwTagErrorStore) Get(context.Context, string, string, string, string) (store.ResourceEntry, error) {
	return store.ResourceEntry{}, s.err
}

type failDeleteStore struct {
	store.ResourceStore
	resourceType string
	err          error
}

func (s failDeleteStore) Delete(ctx context.Context, account, region, resourceType, id string) error {
	if resourceType == s.resourceType {
		return s.err
	}
	return s.ResourceStore.Delete(ctx, account, region, resourceType, id)
}

func cwTestNR(action string, params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:    "monitoring",
		Action:     action,
		AccountID:  "123456789012",
		Region:     "us-east-1",
		Params:     params,
		ResourceID: awsarn.ResourceID("us-east-1", "123456789012"),
	}
}

func TestCloudWatchResourceTagLookupAndLifecycle(t *testing.T) {
	ctx := context.Background()
	res := store.NewMemoryResourceStore()
	p := New(res, nil)
	routes := p.Routes()
	alarmARN := "arn:aws:cloudwatch:us-east-1:123456789012:alarm:high-cpu"
	dashARN := "arn:aws:cloudwatch::123456789012:dashboard/ops"

	if _, err := routes["CloudWatch.TagResource"](ctx, cwTestNR("TagResource", map[string]any{
		"ResourceARN":         alarmARN,
		"Tags.member.1.Key":   "env",
		"Tags.member.1.Value": "prod",
	})); err != nil {
		t.Fatal(err)
	}
	tags, err := p.ResourceTagsForARN(ctx, alarmARN)
	if err != nil || tags["env"] != "prod" {
		t.Fatalf("alarm tags = %v err=%v", tags, err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, "arn:aws:cloudwatch:us-east-1:999999999999:alarm:high-cpu"); err != nil || len(tags) != 0 {
		t.Fatalf("other account tags = %v err=%v", tags, err)
	}

	// Dashboard ARNs carry no region; request-scoped lookup uses req.Region.
	if _, err := routes["CloudWatch.TagResource"](ctx, cwTestNR("TagResource", map[string]any{
		"ResourceARN":         dashARN,
		"Tags.member.1.Key":   "team",
		"Tags.member.1.Value": "ops",
	})); err != nil {
		t.Fatal(err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, dashARN); err != nil || len(tags) != 0 {
		t.Fatalf("dashboard ARN-only lookup = %v err=%v", tags, err)
	}
	tags, _, _, handled, err := p.TagsForRequest(ctx, "cloudwatch:GetDashboard", dashARN, authz.Request{AccountID: "123456789012", Region: "us-east-1"})
	if err != nil || !handled || tags["team"] != "ops" {
		t.Fatalf("dashboard TagsForRequest = %v handled=%v err=%v", tags, handled, err)
	}
	if tags, _, _, handled, err := p.TagsForRequest(ctx, "cloudwatch:GetDashboard", dashARN, authz.Request{AccountID: "123456789012", Region: "us-west-2"}); err != nil || !handled || len(tags) != 0 {
		t.Fatalf("dashboard wrong region = %v handled=%v err=%v", tags, handled, err)
	}

	// Metric streams now use proper ARNs for tags and lookup.
	msResp, err := routes["CloudWatch.PutMetricStream"](ctx, cwTestNR("PutMetricStream", map[string]any{"Name": "ms1"}))
	if err != nil {
		t.Fatal(err)
	}
	msARN, _ := msResp.Data["Arn"].(string)
	if msARN != "arn:aws:cloudwatch:us-east-1:123456789012:metric-stream/ms1" {
		t.Fatalf("metric stream ARN = %q", msARN)
	}
	if _, err := routes["CloudWatch.TagResource"](ctx, cwTestNR("TagResource", map[string]any{
		"ResourceARN":         msARN,
		"Tags.member.1.Key":   "env",
		"Tags.member.1.Value": "dev",
	})); err != nil {
		t.Fatal(err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, msARN); err != nil || tags["env"] != "dev" {
		t.Fatalf("metric stream tags = %v err=%v", tags, err)
	}

	// Untag updates the visible lookup state immediately.
	if _, err := routes["CloudWatch.UntagResource"](ctx, cwTestNR("UntagResource", map[string]any{
		"ResourceARN":      alarmARN,
		"TagKeys.member.1": "env",
	})); err != nil {
		t.Fatal(err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, alarmARN); err != nil || len(tags) != 0 {
		t.Fatalf("untagged alarm tags = %v err=%v", tags, err)
	}

	// Tag deletion cleans up tag state after the resource is deleted.
	if _, err := routes["CloudWatch.PutMetricAlarm"](ctx, cwTestNR("PutMetricAlarm", map[string]any{"AlarmName": "high-cpu"})); err != nil {
		t.Fatal(err)
	}
	if _, err := routes["CloudWatch.TagResource"](ctx, cwTestNR("TagResource", map[string]any{
		"ResourceARN":         alarmARN,
		"Tags.member.1.Key":   "env",
		"Tags.member.1.Value": "prod",
	})); err != nil {
		t.Fatal(err)
	}
	if _, err := routes["CloudWatch.DeleteAlarms"](ctx, cwTestNR("DeleteAlarms", map[string]any{"AlarmNames.member.1": "high-cpu"})); err != nil {
		t.Fatal(err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, alarmARN); err != nil || len(tags) != 0 {
		t.Fatalf("deleted alarm tags = %v err=%v", tags, err)
	}
	if _, err := routes["CloudWatch.PutDashboard"](ctx, cwTestNR("PutDashboard", map[string]any{
		"DashboardName": "ops",
		"DashboardBody": "{}",
	})); err != nil {
		t.Fatal(err)
	}
	if _, err := routes["CloudWatch.DeleteDashboards"](ctx, cwTestNR("DeleteDashboards", map[string]any{"DashboardNames.member.1": "ops"})); err != nil {
		t.Fatal(err)
	}
	if tags, _, _, _, err := p.TagsForRequest(ctx, "cloudwatch:GetDashboard", dashARN, authz.Request{AccountID: "123456789012", Region: "us-east-1"}); err != nil || len(tags) != 0 {
		t.Fatalf("deleted dashboard tags = %v err=%v", tags, err)
	}
	if _, err := routes["CloudWatch.DeleteMetricStream"](ctx, cwTestNR("DeleteMetricStream", map[string]any{"Name": "ms1"})); err != nil {
		t.Fatal(err)
	}
	if tags, err := p.ResourceTagsForARN(ctx, msARN); err != nil || len(tags) != 0 {
		t.Fatalf("deleted metric stream tags = %v err=%v", tags, err)
	}

	// Registry wiring resolves tags for CloudWatch actions.
	reg := authz.NewResourcePolicyRegistry()
	reg.RegisterNamespace("cloudwatch", p)
	if tags, err := reg.TagsFor(ctx, "cloudwatch:DescribeAlarms", alarmARN); err != nil || len(tags) != 0 {
		t.Fatalf("registry tags after delete = %v err=%v", tags, err)
	}

	// Failed resource deletion must not delete tags of a surviving resource.
	failedDelRes := store.NewMemoryResourceStore()
	if err := failedDelRes.Create(ctx, "123456789012", "us-east-1", store.ResourceEntry{
		Type: rtCloudWatchTags, ID: alarmARN, Data: []byte(`{"env":"keep"}`),
	}); err != nil {
		t.Fatal(err)
	}
	if err := failedDelRes.Create(ctx, "123456789012", "us-east-1", store.ResourceEntry{
		Type: "cloudwatch_alarm", ID: "high-cpu", Data: []byte(`{"AlarmName":"high-cpu"}`),
	}); err != nil {
		t.Fatal(err)
	}
	failDel := New(failDeleteStore{ResourceStore: failedDelRes, resourceType: "cloudwatch_alarm", err: errors.New("delete failed")}, nil)
	if _, err := failDel.Routes()["CloudWatch.DeleteAlarms"](ctx, cwTestNR("DeleteAlarms", map[string]any{"AlarmNames.member.1": "high-cpu"})); err != nil {
		t.Fatal(err)
	}
	if tags, err := failDel.ResourceTagsForARN(ctx, alarmARN); err != nil || tags["env"] != "keep" {
		t.Fatalf("failed deletion removed tags = %v err=%v", tags, err)
	}

	// Store and JSON errors propagate (fail closed).
	failing := New(cwTagErrorStore{ResourceStore: store.NewMemoryResourceStore(), err: errors.New("store down")}, nil)
	if _, err := failing.ResourceTagsForARN(ctx, alarmARN); err == nil {
		t.Fatal("expected store error to propagate")
	}
	badARN := "arn:aws:cloudwatch:us-east-1:123456789012:alarm:bad"
	if err := res.Create(ctx, "123456789012", "us-east-1", store.ResourceEntry{
		Type: rtCloudWatchTags, ID: badARN, Data: []byte("not-json"),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.ResourceTagsForARN(ctx, badARN); err == nil {
		t.Fatal("expected JSON error to propagate")
	}
}
