package authz

import (
	"context"
	"errors"
	"strings"
	"testing"

	"jaiscloud/internal/aws/authz/policy"
)

type fakeTagLookup struct {
	tags map[string]string
	err  error
}

func (f *fakeTagLookup) ResourceTagsForARN(context.Context, string) (map[string]string, error) {
	return f.tags, f.err
}

type fakeSplitTagProvider struct {
	primary, object, bucket map[string]string
	err                     error
}

func (f *fakeSplitTagProvider) ResourceTagsForARN(context.Context, string) (map[string]string, error) {
	return f.primary, f.err
}

func (f *fakeSplitTagProvider) TagsForRequest(context.Context, string, string, Request) (map[string]string, map[string]string, map[string]string, bool, error) {
	if f.err != nil {
		return nil, nil, nil, false, f.err
	}
	return f.primary, f.object, f.bucket, true, nil
}

func tagConditionPolicy(t *testing.T, effect, action, conditionKey, value string) policy.Policy {
	t.Helper()
	doc := `{"Version":"2012-10-17","Statement":[{"Effect":"` + effect + `","Action":"` + action + `","Resource":"*","Condition":{"StringEquals":{"` + conditionKey + `":"` + value + `"}}}]}`
	p, err := policy.ParsePolicy(doc, policy.PolicyIdentity{Kind: policy.PolicyKindInline, Name: effect + "-tag-condition"})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestFilterResourceTagProviderConditionalAllowDenyAndFailClosed(t *testing.T) {
	ctx := context.Background()
	user := Principal{Kind: PrincipalUser, AccountID: "111111111111", ARN: "arn:aws:iam::111111111111:user/alice", UserName: "alice"}
	req := Request{
		Service:   "monitoring",
		Action:    "DescribeAlarms",
		Region:    "us-east-1",
		AccountID: "111111111111",
		Params:    map[string]any{"AlarmName": "high-cpu"},
	}
	captureLogs(t)

	makeFilter := func(lookup *fakeTagLookup, policies ...policy.Policy) *Filter {
		reg := NewResourcePolicyRegistry()
		reg.RegisterNamespace("cloudwatch", lookup)
		f := newTestFilter(t, &staticPolicySource{identity: policy.IdentityPolicies{Identity: policies}})
		f.ResourcePolicies = reg
		return f
	}
	allowProd := tagConditionPolicy(t, "Allow", "cloudwatch:DescribeAlarms", "aws:ResourceTag/env", "prod")
	res := makeFilter(&fakeTagLookup{tags: map[string]string{"env": "prod"}}, allowProd).Authorize(ctx, FilterInput{Request: req, Principal: user})
	if !res.Allowed {
		t.Fatalf("conditional allow with matching tag denied: %+v", res)
	}
	res = makeFilter(&fakeTagLookup{tags: map[string]string{"env": "dev"}}, allowProd).Authorize(ctx, FilterInput{Request: req, Principal: user})
	if res.Allowed {
		t.Fatalf("conditional allow with non-matching tag allowed: %+v", res)
	}
	// Missing/unmodelled resource tags fail closed for positive conditions.
	res = makeFilter(&fakeTagLookup{}, allowProd).Authorize(ctx, FilterInput{Request: req, Principal: user})
	if res.Allowed {
		t.Fatalf("missing resource tags should fail closed: %+v", res)
	}
	// Explicit deny conditioned on a tag wins over an unconditional allow.
	policies := []policy.Policy{
		allowPolicy(t, policy.PolicyKindInline, "id", "cloudwatch:DescribeAlarms", "*"),
		tagConditionPolicy(t, "Deny", "cloudwatch:DescribeAlarms", "aws:ResourceTag/env", "blocked"),
	}
	res = makeFilter(&fakeTagLookup{tags: map[string]string{"env": "blocked"}}, policies...).Authorize(ctx, FilterInput{Request: req, Principal: user})
	if res.Allowed || len(res.Denials) == 0 || !res.Denials[0].Explicit {
		t.Fatalf("conditional explicit deny = %+v", res)
	}
	// Tag lookup errors fail closed with a denial rather than dropping tags.
	res = makeFilter(&fakeTagLookup{err: errors.New("tag store down")}, allowProd).Authorize(ctx, FilterInput{Request: req, Principal: user})
	if res.Allowed || len(res.Denials) == 0 || !strings.Contains(res.Denials[0].DecisionReason, "tag lookup failed") {
		t.Fatalf("tag lookup error result = %+v", res)
	}
}

func TestFilterResourcePolicyProviderTagConditions(t *testing.T) {
	ctx := context.Background()
	queueARN := "arn:aws:sqs:us-east-1:111111111111:q"
	user := Principal{Kind: PrincipalUser, AccountID: "222222222222", ARN: "arn:aws:iam::222222222222:user/cross", UserName: "cross"}
	identity := allowPolicy(t, policy.PolicyKindInline, "id", "sqs:GetQueueAttributes", queueARN)
	req := Request{
		Service:   "sqs",
		Action:    "GetQueueAttributes",
		Region:    "us-east-1",
		AccountID: "222222222222",
		Params:    map[string]any{"QueueUrl": queueARN},
	}
	captureLogs(t)

	makeFilter := func(lookup *mutableLookup) *Filter {
		reg := NewResourcePolicyRegistry()
		reg.RegisterNamespace("sqs", lookup)
		f := newTestFilter(t, &staticPolicySource{identity: policy.IdentityPolicies{Identity: []policy.Policy{identity}}})
		f.ResourcePolicies = reg
		return f
	}
	allowCond := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"sqs:GetQueueAttributes","Resource":"` + queueARN + `","Condition":{"StringEquals":{"aws:ResourceTag/env":"prod"}}}]}`
	res := makeFilter(&mutableLookup{policy: allowCond, tags: map[string]string{"env": "prod"}}).Authorize(ctx, FilterInput{Request: req, Principal: user})
	if !res.Allowed {
		t.Fatalf("resource-policy tag allow denied: %+v", res)
	}
	res = makeFilter(&mutableLookup{policy: allowCond, tags: map[string]string{"env": "dev"}}).Authorize(ctx, FilterInput{Request: req, Principal: user})
	if res.Allowed {
		t.Fatalf("resource-policy tag mismatch allowed: %+v", res)
	}
	denyCond := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"sqs:GetQueueAttributes","Resource":"` + queueARN + `"},{"Effect":"Deny","Principal":"*","Action":"sqs:GetQueueAttributes","Resource":"` + queueARN + `","Condition":{"StringEquals":{"aws:ResourceTag/env":"blocked"}}}]}`
	res = makeFilter(&mutableLookup{policy: denyCond, tags: map[string]string{"env": "blocked"}}).Authorize(ctx, FilterInput{Request: req, Principal: user})
	if res.Allowed || len(res.Denials) == 0 || !res.Denials[0].Explicit {
		t.Fatalf("resource-policy conditional deny = %+v", res)
	}
	res = makeFilter(&mutableLookup{policy: allowCond, tags: nil, tagErr: errors.New("tag store down")}).Authorize(ctx, FilterInput{Request: req, Principal: user})
	if res.Allowed || len(res.Denials) == 0 {
		t.Fatalf("resource-policy tag error = %+v", res)
	}
}

func TestFilterS3SplitTagConditionKeys(t *testing.T) {
	ctx := context.Background()
	user := Principal{Kind: PrincipalUser, AccountID: "111111111111", ARN: "arn:aws:iam::111111111111:user/alice", UserName: "alice"}
	doc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*","Condition":{"StringEquals":{"s3:BucketTag/env":"prod","s3:ExistingObjectTag/class":"secret","aws:ResourceTag/env":"prod"}}}]}`
	protected, err := policy.ParsePolicy(doc, policy.PolicyIdentity{Kind: policy.PolicyKindInline, Name: "s3-tag-conditions"})
	if err != nil {
		t.Fatal(err)
	}
	// Same-account S3 requests resolve split object (primary) and bucket tags.
	objectTags := map[string]string{"class": "secret", "env": "prod"}
	reg := NewResourcePolicyRegistry()
	reg.RegisterNamespace("s3", &fakeSplitTagProvider{
		primary: objectTags,
		bucket:  map[string]string{"env": "prod"},
		object:  objectTags,
	})
	f := newTestFilter(t, &staticPolicySource{identity: policy.IdentityPolicies{Identity: []policy.Policy{protected}}})
	f.ResourcePolicies = reg
	in := FilterInput{Request: Request{Service: "s3", Action: "GetObject", Region: "us-east-1", AccountID: "111111111111", Path: "/bucket/key"}, Principal: user}
	if !f.CheckAction(ctx, in, "s3:GetObject", "arn:aws:s3:::bucket/key") {
		t.Fatal("S3 split bucket/existing-object/resource tag conditions denied")
	}
	reg2 := NewResourcePolicyRegistry()
	reg2.RegisterNamespace("s3", &fakeSplitTagProvider{
		primary: objectTags,
		bucket:  map[string]string{"env": "dev"},
		object:  objectTags,
	})
	f2 := newTestFilter(t, &staticPolicySource{identity: policy.IdentityPolicies{Identity: []policy.Policy{protected}}})
	f2.ResourcePolicies = reg2
	if f2.CheckAction(ctx, in, "s3:GetObject", "arn:aws:s3:::bucket/key") {
		t.Fatal("S3 split tag mismatch allowed")
	}
}

func TestFilterIAMResourceTagAlias(t *testing.T) {
	ctx := context.Background()
	user := Principal{Kind: PrincipalUser, AccountID: "111111111111", ARN: "arn:aws:iam::111111111111:user/alice", UserName: "alice"}
	roleARN := "arn:aws:iam::111111111111:role/tagged"
	doc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:GetRole","Resource":"*","Condition":{"StringEquals":{"iam:ResourceTag/env":"prod"}}}]}`
	p, err := policy.ParsePolicy(doc, policy.PolicyIdentity{Kind: policy.PolicyKindInline, Name: "iam-tag-alias"})
	if err != nil {
		t.Fatal(err)
	}
	reg := NewResourcePolicyRegistry()
	reg.RegisterNamespace("iam", &fakeTagLookup{tags: map[string]string{"env": "prod"}})
	f := newTestFilter(t, &staticPolicySource{identity: policy.IdentityPolicies{Identity: []policy.Policy{p}}})
	f.ResourcePolicies = reg
	req := Request{Service: "iam", Action: "GetRole", Region: "us-east-1", AccountID: "111111111111", Params: map[string]any{"RoleName": "tagged"}}
	in := FilterInput{Request: req, Principal: user}
	if !f.CheckAction(ctx, in, "iam:GetRole", roleARN) {
		t.Fatal("iam:ResourceTag alias condition denied")
	}
}

func TestRegistryMergesGenericTagsWithSplitProvidersAndPrecedence(t *testing.T) {
	ctx := context.Background()
	arn := "arn:aws:cloudwatch:us-east-1:111111111111:alarm:high-cpu"
	req := Request{AccountID: "111111111111", Region: "us-east-1"}
	svc := &fakeSplitTagProvider{primary: map[string]string{"env": "live", "owner": "svc"}}
	generic := &fakeTagLookup{tags: map[string]string{"env": "stale", "team": "core"}}
	reg := NewResourcePolicyRegistry()
	reg.RegisterNamespace("cloudwatch", svc)
	reg.RegisterTagLookup(generic)

	// Generic RGTA tags are merged even though CloudWatch's split provider
	// handles the request; live service tags win on key conflicts.
	tags, _, _, handled, err := reg.TagsForRequest(ctx, "cloudwatch:DescribeAlarms", arn, req)
	if err != nil || !handled {
		t.Fatalf("TagsForRequest handled=%v err=%v", handled, err)
	}
	if tags["env"] != "live" || tags["owner"] != "svc" || tags["team"] != "core" {
		t.Fatalf("merged tags = %v", tags)
	}
	if got, err := reg.TagsFor(ctx, "cloudwatch:DescribeAlarms", arn); err != nil || got["env"] != "live" || got["team"] != "core" {
		t.Fatalf("TagsFor merged = %v err=%v", got, err)
	}

	// Generic update/delete freshness (store read on every lookup).
	generic.tags = map[string]string{"env": "new", "team": "platform"}
	tags, _, _, _, err = reg.TagsForRequest(ctx, "cloudwatch:DescribeAlarms", arn, req)
	if err != nil || tags["env"] != "live" || tags["team"] != "platform" {
		t.Fatalf("updated generic tags = %v err=%v", tags, err)
	}
	generic.tags = map[string]string{}
	tags, _, _, _, err = reg.TagsForRequest(ctx, "cloudwatch:DescribeAlarms", arn, req)
	if err != nil || tags["env"] != "live" {
		t.Fatalf("removed generic tags = %v err=%v", tags, err)
	}
	if _, _, _, _, err := func() (map[string]string, map[string]string, map[string]string, bool, error) {
		generic.err = errors.New("rgta down")
		return reg.TagsForRequest(ctx, "cloudwatch:DescribeAlarms", arn, req)
	}(); err == nil || !strings.Contains(err.Error(), "rgta down") {
		t.Fatalf("generic tag error = %v", err)
	}
}

func TestRegistryGenericTagsFeedS3SplitObjectAndBucketKeys(t *testing.T) {
	ctx := context.Background()
	req := Request{AccountID: "111111111111", Region: "us-east-1"}
	objectARN := "arn:aws:s3:::bucket/key"
	svc := &fakeSplitTagProvider{
		primary: map[string]string{"env": "live"},
		object:  map[string]string{"env": "live", "class": "secret"},
		bucket:  map[string]string{"env": "bucket"},
	}
	generic := &fakeTagLookup{tags: map[string]string{"env": "stale", "team": "rgta"}}
	reg := NewResourcePolicyRegistry()
	reg.RegisterNamespace("s3", svc)
	reg.RegisterTagLookup(generic)
	tags, objectTags, bucketTags, handled, err := reg.TagsForRequest(ctx, "s3:GetObject", objectARN, req)
	if err != nil || !handled {
		t.Fatalf("object TagsForRequest handled=%v err=%v", handled, err)
	}
	if tags["env"] != "live" || tags["team"] != "rgta" {
		t.Fatalf("object primary tags = %v", tags)
	}
	if objectTags["env"] != "live" || objectTags["class"] != "secret" || objectTags["team"] != "rgta" {
		t.Fatalf("object tags = %v", objectTags)
	}
	if bucketTags["env"] != "bucket" || bucketTags["team"] != "" {
		t.Fatalf("bucket tags = %v", bucketTags)
	}

	// Bucket requests map generic bucket-ARN tags onto the bucket split key.
	bucketSvc := &fakeSplitTagProvider{
		primary: map[string]string{"env": "bucket"},
		bucket:  map[string]string{"env": "bucket"},
	}
	reg2 := NewResourcePolicyRegistry()
	reg2.RegisterNamespace("s3", bucketSvc)
	reg2.RegisterTagLookup(generic)
	_, _, bucketTags, handled, err = reg2.TagsForRequest(ctx, "s3:ListBucket", "arn:aws:s3:::bucket", req)
	if err != nil || !handled {
		t.Fatalf("bucket TagsForRequest handled=%v err=%v", handled, err)
	}
	if bucketTags["env"] != "bucket" || bucketTags["team"] != "rgta" {
		t.Fatalf("bucket split tags = %v", bucketTags)
	}
}

func TestResourcePolicyRegistryGenericTagLookupMergesAndFailsClosed(t *testing.T) {
	ctx := context.Background()
	arn := "arn:aws:cloudwatch:us-east-1:111111111111:alarm:high-cpu"
	svc := &fakeTagLookup{tags: map[string]string{"env": "prod"}}
	generic := &fakeTagLookup{tags: map[string]string{"team": "core"}}
	reg := NewResourcePolicyRegistry()
	reg.RegisterNamespace("cloudwatch", svc)
	reg.RegisterTagLookup(generic)
	reg.RegisterTagLookup(nil)
	reg.RegisterTagLookup("not-a-tag-provider")
	tags, err := reg.TagsFor(ctx, "cloudwatch:DescribeAlarms", arn)
	if err != nil || tags["env"] != "prod" || tags["team"] != "core" {
		t.Fatalf("merged tags = %v err=%v", tags, err)
	}
	generic.err = errors.New("tagging store down")
	if _, err := reg.TagsFor(ctx, "cloudwatch:DescribeAlarms", arn); err == nil || !strings.Contains(err.Error(), "tagging store down") {
		t.Fatalf("generic tag lookup error = %v", err)
	}
}
