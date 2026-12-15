package main

import (
	"context"
	"fmt"
	"testing"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/authz"
	"jaiscloud/internal/aws/authz/policy"
	cloudwatchprovider "jaiscloud/internal/aws/provider/cloudwatch"
	objectprovider "jaiscloud/internal/aws/provider/object"
	taggingprovider "jaiscloud/internal/aws/provider/tagging"
	s3impl "jaiscloud/internal/aws/store/s3"
	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/config"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

type integrationPolicySource struct {
	identity policy.IdentityPolicies
}

func (s *integrationPolicySource) CollectIdentityPoliciesWithOptions(context.Context, string, string, policy.CollectionOptions) (policy.IdentityPolicies, error) {
	return s.identity, nil
}

func mustTestPolicy(t *testing.T, name, doc string) policy.Policy {
	t.Helper()
	p, err := policy.ParsePolicy(doc, policy.PolicyIdentity{Kind: policy.PolicyKindInline, Name: name})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func setFilterPolicy(t *testing.T, filter *authz.Filter, doc string) {
	t.Helper()
	filter.Policies = &integrationPolicySource{identity: policy.IdentityPolicies{
		Identity: []policy.Policy{mustTestPolicy(t, "test", doc)},
	}}
}

func tagIntegrationNR(service, action, account, region string, params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:    service,
		Action:     action,
		AccountID:  account,
		Region:     region,
		Params:     params,
		ResourceID: awsarn.ResourceID(region, account),
	}
}

func TestRGTAAndServiceTagsThroughFilterAndPrecedence(t *testing.T) {
	const (
		account = "123456789012"
		region  = "us-east-1"
	)
	ctx := context.Background()
	rs := store.NewMemoryResourceStore()
	cw := cloudwatchprovider.New(rs, nil)
	tagP := taggingprovider.New(rs)
	objP := objectprovider.New(s3impl.NewMemoryS3ObjectMetaStore(), blobfs.NewMemoryBlobStore()).WithResourceStore(rs)
	app := &AppContext{CWP: cw, ObjectP: objP, TaggingP: tagP}
	filter, err := buildIAMEnforcementFilter(&config.Config{}, app)
	if err != nil {
		t.Fatalf("buildIAMEnforcementFilter: %v", err)
	}
	user := authz.Principal{Kind: authz.PrincipalUser, AccountID: account, ARN: "arn:aws:iam::" + account + ":user/alice", UserName: "alice"}
	tagNR := func(action string, params map[string]any) *model.NormalizedRequest {
		return tagIntegrationNR("tagging", action, account, region, params)
	}

	// RGTA tags are visible on CloudWatch even though CloudWatch's split tag
	// provider handles TagsForRequest first.
	alarmARN := "arn:aws:cloudwatch:us-east-1:" + account + ":alarm:high-cpu"
	if _, err := tagP.Routes()["Tagging.TagResources"](ctx, tagNR("TagResources", map[string]any{
		"ResourceARNList": []any{alarmARN},
		"Tags":            map[string]any{"env": "prod"},
	})); err != nil {
		t.Fatal(err)
	}
	cwReq := authz.Request{Service: "monitoring", Action: "DescribeAlarms", Region: region, AccountID: account,
		Params: map[string]any{"AlarmName": "high-cpu"}}
	setFilterPolicy(t, filter, `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"cloudwatch:DescribeAlarms","Resource":"*","Condition":{"StringEquals":{"aws:ResourceTag/env":"prod"}}}]}`)
	if res := filter.Authorize(ctx, authz.FilterInput{Request: cwReq, Principal: user}); !res.Allowed {
		t.Fatalf("RGTA tag on CloudWatch denied: %+v", res)
	}

	// Service-specific tags take precedence over stale generic RGTA tags, and
	// non-conflicting generic keys still merge.
	cwNR := func(action string, params map[string]any) *model.NormalizedRequest {
		return tagIntegrationNR("monitoring", action, account, region, params)
	}
	if _, err := cw.Routes()["CloudWatch.TagResource"](ctx, cwNR("TagResource", map[string]any{
		"ResourceARN":         alarmARN,
		"Tags.member.1.Key":   "env",
		"Tags.member.1.Value": "live",
	})); err != nil {
		t.Fatal(err)
	}
	if _, err := tagP.Routes()["Tagging.TagResources"](ctx, tagNR("TagResources", map[string]any{
		"ResourceARNList": []any{alarmARN},
		"Tags":            map[string]any{"env": "stale", "team": "rgta"},
	})); err != nil {
		t.Fatal(err)
	}
	setFilterPolicy(t, filter, `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"cloudwatch:DescribeAlarms","Resource":"*","Condition":{"StringEquals":{"aws:ResourceTag/env":"live","aws:ResourceTag/team":"rgta"}}}]}`)
	if res := filter.Authorize(ctx, authz.FilterInput{Request: cwReq, Principal: user}); !res.Allowed {
		t.Fatalf("live service tag + generic non-conflict denied: %+v", res)
	}
	setFilterPolicy(t, filter, `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"cloudwatch:DescribeAlarms","Resource":"*","Condition":{"StringEquals":{"aws:ResourceTag/env":"stale"}}}]}`)
	if res := filter.Authorize(ctx, authz.FilterInput{Request: cwReq, Principal: user}); res.Allowed {
		t.Fatalf("stale generic tag overrode live service tag: %+v", res)
	}

	// Tag update/delete freshness: deleting the live service tag reveals the
	// current RGTA tag, and deleting the RGTA tag removes it immediately.
	if _, err := cw.Routes()["CloudWatch.UntagResource"](ctx, cwNR("UntagResource", map[string]any{
		"ResourceARN":      alarmARN,
		"TagKeys.member.1": "env",
	})); err != nil {
		t.Fatal(err)
	}
	setFilterPolicy(t, filter, `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"cloudwatch:DescribeAlarms","Resource":"*","Condition":{"StringEquals":{"aws:ResourceTag/env":"stale"}}}]}`)
	if res := filter.Authorize(ctx, authz.FilterInput{Request: cwReq, Principal: user}); !res.Allowed {
		t.Fatalf("RGTA tag after service untag denied: %+v", res)
	}
	if _, err := tagP.Routes()["Tagging.TagResources"](ctx, tagNR("TagResources", map[string]any{
		"ResourceARNList": []any{alarmARN},
		"Tags":            map[string]any{"env": "updated"},
	})); err != nil {
		t.Fatal(err)
	}
	if _, err := tagP.Routes()["Tagging.UntagResources"](ctx, tagNR("UntagResources", map[string]any{
		"ResourceARNList": []any{alarmARN},
		"TagKeys":         []any{"env"},
	})); err != nil {
		t.Fatal(err)
	}
	setFilterPolicy(t, filter, `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"cloudwatch:DescribeAlarms","Resource":"*","Condition":{"StringEquals":{"aws:ResourceTag/env":"updated"}}}]}`)
	if res := filter.Authorize(ctx, authz.FilterInput{Request: cwReq, Principal: user}); res.Allowed {
		t.Fatalf("untagged RGTA tag still allowed: %+v", res)
	}

	// S3 split keys receive RGTA tags for object/bucket ARNs.
	objectARN := "arn:aws:s3:::bucket/key"
	if _, err := tagP.Routes()["Tagging.TagResources"](ctx, tagNR("TagResources", map[string]any{
		"ResourceARNList": []any{objectARN},
		"Tags":            map[string]any{"env": "prod"},
	})); err != nil {
		t.Fatal(err)
	}
	s3Req := authz.Request{Service: "s3", Action: "GetObject", Method: "GET", Path: "/bucket/key", Region: region, AccountID: account}
	setFilterPolicy(t, filter, `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*","Condition":{"StringEquals":{"aws:ResourceTag/env":"prod","s3:ExistingObjectTag/env":"prod"}}}]}`)
	if res := filter.Authorize(ctx, authz.FilterInput{Request: s3Req, Principal: user}); !res.Allowed {
		t.Fatalf("RGTA S3 object tag denied: %+v", res)
	}

	bucketARN := "arn:aws:s3:::bucket"
	if _, err := tagP.Routes()["Tagging.TagResources"](ctx, tagNR("TagResources", map[string]any{
		"ResourceARNList": []any{bucketARN},
		"Tags":            map[string]any{"env": "bucketenv"},
	})); err != nil {
		t.Fatal(err)
	}
	bucketReq := authz.Request{Service: "s3", Action: "ListBucket", Method: "GET", Path: "/bucket", Region: region, AccountID: account}
	setFilterPolicy(t, filter, `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"*","Condition":{"StringEquals":{"aws:ResourceTag/env":"bucketenv","s3:BucketTag/env":"bucketenv"}}}]}`)
	if res := filter.Authorize(ctx, authz.FilterInput{Request: bucketReq, Principal: user}); !res.Allowed {
		t.Fatalf("RGTA S3 bucket tag denied: %+v", res)
	}

	// Accountless/global ARNs resolve through normalized RGTA storage for
	// IAM, Route53 and CloudFront actions as well.
	globalCases := []struct {
		arn     string
		service string
		action  string
		iamAct  string
		params  map[string]any
	}{
		{"arn:aws:iam::" + account + ":role/role-x", "iam", "GetRole", "iam:GetRole", map[string]any{"RoleName": "role-x"}},
		{"arn:aws:route53:::hostedzone/Z123", "route53", "GetHostedZone", "route53:GetHostedZone", map[string]any{"Id": "/hostedzone/Z123"}},
		{"arn:aws:cloudfront::" + account + ":distribution/E123", "cloudfront", "GetDistribution", "cloudfront:GetDistribution", map[string]any{"Id": "E123"}},
	}
	for _, tc := range globalCases {
		if _, err := tagP.Routes()["Tagging.TagResources"](ctx, tagNR("TagResources", map[string]any{
			"ResourceARNList": []any{tc.arn},
			"Tags":            map[string]any{"env": "global"},
		})); err != nil {
			t.Fatal(err)
		}
		req := authz.Request{Service: tc.service, Action: tc.action, Region: region, AccountID: account, Params: tc.params}
		setFilterPolicy(t, filter, fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"%s","Resource":"*","Condition":{"StringEquals":{"aws:ResourceTag/env":"global"}}}]}`, tc.iamAct))
		if res := filter.Authorize(ctx, authz.FilterInput{Request: req, Principal: user}); !res.Allowed {
			t.Fatalf("RGTA global ARN %s denied: %+v", tc.arn, res)
		}
	}
}
