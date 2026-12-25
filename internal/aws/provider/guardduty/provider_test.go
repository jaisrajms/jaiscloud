package guardduty

import (
	"context"
	"testing"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func gdNR(action string, params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:    "guardduty",
		Action:     action,
		AccountID:  "123456789012",
		Region:     "us-east-1",
		Params:     params,
		ResourceID: awsarn.ResourceID("us-east-1", "123456789012"),
	}
}

func TestMalwareProtectionPlanLifecycle(t *testing.T) {
	ctx := context.Background()
	res := store.NewMemoryResourceStore()
	p := New(res)

	createResp, err := p.CreateMalwareProtectionPlan(ctx, gdNR("CreateMalwareProtectionPlan", map[string]any{
		"role": "arn:aws:iam::123456789012:role/malware",
		"protectedResource": map[string]any{
			"s3Bucket": map[string]any{"bucketName": "protected", "objectPrefixes": []any{"logs/"}},
		},
		"actions": map[string]any{"tagging": map[string]any{"status": "ENABLED"}},
		"tags":    map[string]any{"env": "prod"},
	}))
	if err != nil {
		t.Fatal(err)
	}
	id := createResp.Data["malwareProtectionPlanId"].(string)
	if len(id) != 32 {
		t.Fatalf("plan ID = %q", id)
	}

	getResp, err := p.GetMalwareProtectionPlan(ctx, gdNR("GetMalwareProtectionPlan", map[string]any{"malwareProtectionPlanId": id}))
	if err != nil {
		t.Fatal(err)
	}
	if getResp.Data["status"] != "ACTIVE" || getResp.Data["role"] != "arn:aws:iam::123456789012:role/malware" {
		t.Fatalf("unexpected plan: %#v", getResp.Data)
	}
	s3 := getResp.Data["protectedResource"].(map[string]any)["s3Bucket"].(map[string]any)
	if s3["bucketName"] != "protected" {
		t.Fatalf("bucket = %#v", s3)
	}
	actions := getResp.Data["actions"].(map[string]any)["tagging"].(map[string]any)
	if actions["status"] != "ENABLED" {
		t.Fatalf("tagging action = %#v", actions)
	}
	arn := getResp.Data["arn"].(string)
	if arn != "arn:aws:guardduty:us-east-1:123456789012:malware-protection-plan/"+id {
		t.Fatalf("arn = %q", arn)
	}

	// Update is partial: object prefixes and tagging change, bucket and tags stay.
	_, err = p.UpdateMalwareProtectionPlan(ctx, gdNR("UpdateMalwareProtectionPlan", map[string]any{
		"malwareProtectionPlanId": id,
		"actions":                 map[string]any{"tagging": map[string]any{"status": "DISABLED"}},
		"protectedResource":       map[string]any{"s3Bucket": map[string]any{"objectPrefixes": []any{"archive/"}}},
	}))
	if err != nil {
		t.Fatal(err)
	}
	getResp, _ = p.GetMalwareProtectionPlan(ctx, gdNR("GetMalwareProtectionPlan", map[string]any{"malwareProtectionPlanId": id}))
	s3 = getResp.Data["protectedResource"].(map[string]any)["s3Bucket"].(map[string]any)
	if s3["bucketName"] != "protected" || len(s3["objectPrefixes"].([]string)) != 1 || s3["objectPrefixes"].([]string)[0] != "archive/" {
		t.Fatalf("updated s3 = %#v", s3)
	}
	if getResp.Data["tags"].(map[string]string)["env"] != "prod" {
		t.Fatalf("update lost tags: %#v", getResp.Data["tags"])
	}

	listResp, err := p.ListMalwareProtectionPlans(ctx, gdNR("ListMalwareProtectionPlans", nil))
	if err != nil {
		t.Fatal(err)
	}
	if got := listResp.Data["malwareProtectionPlans"].([]map[string]any); len(got) != 1 || got[0]["malwareProtectionPlanId"] != id {
		t.Fatalf("list = %#v", listResp.Data)
	}

	tagResp, err := p.TagResource(ctx, gdNR("TagResource", map[string]any{
		"resourceArn": arn,
		"tags":        map[string]any{"owner": "security"},
	}))
	if err != nil || tagResp.HTTPStatus != 204 {
		t.Fatalf("tag: %#v %v", tagResp, err)
	}
	tagsResp, err := p.ListTagsForResource(ctx, gdNR("ListTagsForResource", map[string]any{"resourceArn": arn}))
	if err != nil {
		t.Fatal(err)
	}
	tags := tagsResp.Data["tags"].(map[string]string)
	if tags["owner"] != "security" || tags["env"] != "prod" {
		t.Fatalf("tags = %#v", tags)
	}
	_, err = p.UntagResource(ctx, gdNR("UntagResource", map[string]any{
		"resourceArn": arn,
		"tagKeys":     []string{"env"},
	}))
	if err != nil {
		t.Fatal(err)
	}
	tagsResp, _ = p.ListTagsForResource(ctx, gdNR("ListTagsForResource", map[string]any{"resourceArn": arn}))
	tags = tagsResp.Data["tags"].(map[string]string)
	if _, ok := tags["env"]; ok || tags["owner"] != "security" {
		t.Fatalf("tags after untag = %#v", tags)
	}

	if _, err := p.DeleteMalwareProtectionPlan(ctx, gdNR("DeleteMalwareProtectionPlan", map[string]any{"malwareProtectionPlanId": id})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.GetMalwareProtectionPlan(ctx, gdNR("GetMalwareProtectionPlan", map[string]any{"malwareProtectionPlanId": id})); err == nil {
		t.Fatal("expected not found after delete")
	}
}
