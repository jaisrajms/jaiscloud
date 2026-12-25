package services

import (
	"net/http/httptest"
	"testing"
)

func TestGuardDutyCodecRoutes(t *testing.T) {
	c := &GuardDutyCodec{}
	cases := []struct {
		method string
		target string
		body   string
		action string
	}{
		{"POST", "/malware-protection-plan", `{"role":"r","protectedResource":{"s3Bucket":{"bucketName":"b"}}}`, "CreateMalwareProtectionPlan"},
		{"GET", "/malware-protection-plan", "", "ListMalwareProtectionPlans"},
		{"GET", "/malware-protection-plan/p1", "", "GetMalwareProtectionPlan"},
		{"PATCH", "/malware-protection-plan/p1", `{"role":"r2"}`, "UpdateMalwareProtectionPlan"},
		{"DELETE", "/malware-protection-plan/p1", "", "DeleteMalwareProtectionPlan"},
		{"POST", "/tags/arn:aws:guardduty:us-east-1:123456789012:malware-protection-plan/p1", `{"tags":{"k":"v"}}`, "TagResource"},
		{"DELETE", "/tags/arn:aws:guardduty:us-east-1:123456789012:malware-protection-plan/p1?tagKeys=a&tagKeys=b", "", "UntagResource"},
		{"GET", "/tags/arn:aws:guardduty:us-east-1:123456789012:malware-protection-plan/p1", "", "ListTagsForResource"},
	}
	for _, tc := range cases {
		r := httptest.NewRequest(tc.method, tc.target, nil)
		nr, err := c.Decode(r, []byte(tc.body))
		if err != nil {
			t.Fatalf("%s %s: %v", tc.method, tc.target, err)
		}
		if nr.Action != tc.action {
			t.Fatalf("%s %s: action = %q, want %q", tc.method, tc.target, nr.Action, tc.action)
		}
		if tc.target == "/malware-protection-plan/p1" && nr.Params["malwareProtectionPlanId"] != "p1" {
			t.Fatalf("plan ID param = %v", nr.Params["malwareProtectionPlanId"])
		}
		if tc.action == "CreateMalwareProtectionPlan" && nr.Params["role"] != "r" {
			t.Fatalf("body params not merged: %#v", nr.Params)
		}
	}
}
