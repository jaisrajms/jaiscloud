package object

import (
	"context"
	"net/url"
	"testing"

	"jaiscloud/internal/aws/authz"
	authzpolicy "jaiscloud/internal/aws/authz/policy"
	s3impl "jaiscloud/internal/aws/store/s3"
	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/model"
)

type s3TagPolicySource struct {
	policies []authzpolicy.Policy
}

func (s *s3TagPolicySource) CollectIdentityPoliciesWithOptions(_ context.Context, _, _ string, _ authzpolicy.CollectionOptions) (authzpolicy.IdentityPolicies, error) {
	return authzpolicy.IdentityPolicies{Identity: s.policies}, nil
}

func parseTagPolicy(t *testing.T, doc string) authzpolicy.Policy {
	t.Helper()
	pol, err := authzpolicy.ParsePolicy(doc, authzpolicy.PolicyIdentity{Kind: authzpolicy.PolicyKindInline, Name: "p"})
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}
	return pol
}

func TestS3SplitTagConditionContextVersionedAndFilterLevel(t *testing.T) {
	ctx := context.Background()
	meta := s3impl.NewMemoryS3ObjectMetaStore()
	if err := meta.CreateBucket(ctx, "vb", map[string]any{"AccountID": "000000000000", "Region": "us-east-1"}); err != nil {
		t.Fatal(err)
	}
	if err := meta.SetBucketVersioning(ctx, "vb", "Enabled"); err != nil {
		t.Fatal(err)
	}
	p := New(meta, blobfs.NewMemoryBlobStore())
	if _, err := p.PutBucketTagging(ctx, &model.NormalizedRequest{
		AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{"_bucket": "vb", "_body": []byte(`<Tagging><TagSet><Tag><Key>owner</Key><Value>platform</Value></Tag></TagSet></Tagging>`)},
	}); err != nil {
		t.Fatal(err)
	}
	put := func(tagging string) string {
		resp, err := p.PutObject(ctx, &model.NormalizedRequest{
			Service: "s3", AccountID: "000000000000", Region: "us-east-1",
			Params: map[string]any{"_bucket": "vb", "_key": "k", "_body": []byte("x"), "_tagging": tagging},
		})
		if err != nil {
			t.Fatal(err)
		}
		return resp.Data["_version_id"].(string)
	}
	v1 := put("env=old")
	v2 := put("env=new")

	// Provider-level split tags honor versionId.
	objARN := "arn:aws:s3:::vb/k"
	_, objectTags, bucketTags, handled, err := p.TagsForRequest(ctx, "s3:GetObject", objARN, authz.Request{Params: map[string]any{"versionId": v1}})
	if err != nil || !handled || objectTags["env"] != "old" || bucketTags["owner"] != "platform" {
		t.Fatalf("v1 split tags = %v / %v handled=%v err=%v", objectTags, bucketTags, handled, err)
	}
	_, objectTags, _, _, _ = p.TagsForRequest(ctx, "s3:GetObject", objARN, authz.Request{Query: url.Values{"versionId": {v2}}})
	if objectTags["env"] != "new" {
		t.Fatalf("v2 split tags = %v", objectTags)
	}
	primary, _, _, _, _ := p.TagsForRequest(ctx, "s3:ListBucket", "arn:aws:s3:::vb", authz.Request{})
	if primary["owner"] != "platform" {
		t.Fatalf("bucket primary tags = %v", primary)
	}

	resolver, err := authz.NewResolver(nil)
	if err != nil {
		t.Fatal(err)
	}
	source := &s3TagPolicySource{policies: []authzpolicy.Policy{parseTagPolicy(t,
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject","s3:GetObjectVersion"],"Resource":"arn:aws:s3:::vb/*","Condition":{"StringEquals":{"s3:ExistingObjectTag/env":"old","s3:BucketTag/owner":"platform"}}}]}`)}}
	filter := authz.NewFilter(resolver)
	filter.Policies = source
	reg := authz.NewResourcePolicyRegistry()
	reg.RegisterNamespace("s3", p)
	filter.ResourcePolicies = reg
	user := authz.Principal{Kind: authz.PrincipalUser, AccountID: "000000000000", ARN: "arn:aws:iam::000000000000:user/alice", UserName: "alice"}
	for _, tc := range []struct {
		version string
		allowed bool
	}{{v1, true}, {v2, false}} {
		req := authz.Request{Service: "s3", Action: "GetObject", Region: "us-east-1", AccountID: "000000000000",
			Params: map[string]any{"_bucket": "vb", "_key": "k", "versionId": tc.version},
			Query:  url.Values{"versionId": {tc.version}}}
		res := filter.Authorize(ctx, authz.FilterInput{Request: req, Principal: user})
		if res.Allowed != tc.allowed {
			t.Fatalf("version %s allowed=%v want %v: %+v", tc.version, res.Allowed, tc.allowed, res)
		}
	}

	// Bucket request sees only bucket tags, not object tags.
	bucketSource := &s3TagPolicySource{policies: []authzpolicy.Policy{
		parseTagPolicy(t, `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::vb","Condition":{"StringEquals":{"s3:BucketTag/owner":"platform"}}}]}`),
	}}
	filter.Policies = bucketSource
	bucketReq := authz.Request{Service: "s3", Action: "ListObjectsV2", Method: "GET", Path: "/vb", Region: "us-east-1", AccountID: "000000000000",
		Query:  url.Values{"list-type": {"2"}},
		Params: map[string]any{"_bucket": "vb"}}
	if res := filter.Authorize(ctx, authz.FilterInput{Request: bucketReq, Principal: user}); !res.Allowed {
		t.Fatalf("bucket request with s3:BucketTag denied: %+v", res)
	}
	filter.Policies = &s3TagPolicySource{policies: []authzpolicy.Policy{
		parseTagPolicy(t, `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::vb","Condition":{"StringEquals":{"s3:ExistingObjectTag/owner":"platform"}}}]}`),
	}}
	if res := filter.Authorize(ctx, authz.FilterInput{Request: bucketReq, Principal: user}); res.Allowed {
		t.Fatalf("bucket request matched object tag key: %+v", res)
	}
}
