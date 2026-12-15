package object

import (
	"context"
	"net/http"
	"net/url"
	"testing"

	"jaiscloud/internal/aws/authz"
	authzpolicy "jaiscloud/internal/aws/authz/policy"
	s3impl "jaiscloud/internal/aws/store/s3"
	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/model"
)

func newS3ScenarioFixture(t *testing.T) (*ObjectProvider, string, string, string) {
	t.Helper()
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
		versionID, _ := resp.Data["_version_id"].(string)
		return versionID
	}
	v1 := put("env=old")
	v2 := put("env=new")
	return p, "arn:aws:s3:::vb/k", v1, v2
}

func s3ScenarioFilter(t *testing.T, p *ObjectProvider, policyDoc string) *authz.Filter {
	t.Helper()
	resolver, err := authz.NewResolver(nil)
	if err != nil {
		t.Fatal(err)
	}
	filter := authz.NewFilter(resolver)
	filter.Policies = &s3TagPolicySource{policies: []authzpolicy.Policy{parseTagPolicy(t, policyDoc)}}
	reg := authz.NewResourcePolicyRegistry()
	reg.RegisterNamespace("s3", p)
	filter.ResourcePolicies = reg
	return filter
}

func TestS3ExistingObjectTagAppliesOnlyToTagReadingActions(t *testing.T) {
	ctx := context.Background()
	p, objARN, v1, _ := newS3ScenarioFixture(t)

	for _, tc := range []struct {
		name       string
		action     string
		versionID  string
		wantObject bool
	}{
		{"get object", "s3:GetObject", "", true},
		{"get older version", "s3:GetObject", v1, true},
		{"delete object", "s3:DeleteObject", "", false},
		{"put object", "s3:PutObject", "", false},
		{"put object tagging", "s3:PutObjectTagging", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := authz.Request{Query: url.Values{}}
			if tc.versionID != "" {
				req.Query.Set("versionId", tc.versionID)
			}
			primary, objectTags, bucketTags, handled, err := p.TagsForRequest(ctx, tc.action, objARN, req)
			if err != nil || !handled {
				t.Fatalf("TagsForRequest = handled:%v err:%v", handled, err)
			}
			if bucketTags["owner"] != "platform" {
				t.Fatalf("bucket tags = %v", bucketTags)
			}
			want := ""
			if tc.versionID == v1 {
				want = "old"
			} else if tc.wantObject {
				want = "new"
			}
			if objectTags["env"] != want {
				t.Fatalf("object tags = %v, want env=%q", objectTags, want)
			}
			if primary["env"] != want {
				t.Fatalf("primary tags = %v, want env=%q", primary, want)
			}
		})
	}
}

func TestS3ExistingObjectTagFilterScenarios(t *testing.T) {
	ctx := context.Background()
	p, objARN, v1, v2 := newS3ScenarioFixture(t)
	bucketARN := "arn:aws:s3:::vb"
	user := authz.Principal{Kind: authz.PrincipalUser, AccountID: "000000000000", ARN: "arn:aws:iam::000000000000:user/alice", UserName: "alice"}

	tests := []struct {
		name       string
		policyDoc  string
		request    authz.Request
		wantAllow  bool
		wantAction string
	}{
		{
			name:      "tag conditioned delete is denied",
			policyDoc: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::vb/*","Condition":{"StringEquals":{"s3:ExistingObjectTag/env":"new"}}}]}`,
			request: authz.Request{Service: "s3", Action: "DeleteObject", Method: http.MethodDelete, Path: "/vb/k",
				Region: "us-east-1", AccountID: "000000000000", Params: map[string]any{"_bucket": "vb", "_key": "k"}},
			wantAllow:  false,
			wantAction: "s3:DeleteObject",
		},
		{
			name:      "tag conditioned put is denied",
			policyDoc: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::vb/*","Condition":{"StringEquals":{"s3:ExistingObjectTag/env":"new"}}}]}`,
			request: authz.Request{Service: "s3", Action: "PutObject", Method: http.MethodPut, Path: "/vb/k",
				Region: "us-east-1", AccountID: "000000000000", Params: map[string]any{"_bucket": "vb", "_key": "k"}},
			wantAllow:  false,
			wantAction: "s3:PutObject",
		},
		{
			name:      "tag conditioned get is allowed on matching version",
			policyDoc: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::vb/*","Condition":{"StringEquals":{"s3:ExistingObjectTag/env":"new"}}}]}`,
			request: authz.Request{Service: "s3", Action: "GetObject", Method: http.MethodGet, Path: "/vb/k",
				Region: "us-east-1", AccountID: "000000000000", Params: map[string]any{"_bucket": "vb", "_key": "k"}},
			wantAllow: true,
		},
		{
			name:      "foreign object tag deny allows delete when tag key is absent",
			policyDoc: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::vb/*"},{"Effect":"Deny","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::vb/*","Condition":{"StringNotEquals":{"s3:ExistingObjectTag/env":"new"},"Null":{"s3:ExistingObjectTag/env":"false"}}}]}`,
			request: authz.Request{Service: "s3", Action: "DeleteObject", Method: http.MethodDelete, Path: "/vb/k",
				Region: "us-east-1", AccountID: "000000000000", Params: map[string]any{"_bucket": "vb", "_key": "k"}},
			wantAllow: true,
		},
		{
			name:      "bucket tag condition gates list",
			policyDoc: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::vb","Condition":{"StringEquals":{"s3:BucketTag/owner":"platform"}}}]}`,
			request: authz.Request{Service: "s3", Action: "ListObjectsV2", Method: http.MethodGet, Path: "/vb",
				Query: url.Values{"list-type": {"2"}}, Region: "us-east-1", AccountID: "000000000000",
				Params: map[string]any{"_bucket": "vb"}},
			wantAllow: true,
		},
		{
			name:      "older version uses its own tags",
			policyDoc: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject","s3:GetObjectVersion"],"Resource":"arn:aws:s3:::vb/*","Condition":{"StringEquals":{"s3:ExistingObjectTag/env":"old"}}}]}`,
			request: authz.Request{Service: "s3", Action: "GetObject", Method: http.MethodGet, Path: "/vb/k",
				Query: url.Values{"versionId": {v1}}, Region: "us-east-1", AccountID: "000000000000",
				Params: map[string]any{"_bucket": "vb", "_key": "k", "versionId": v1}},
			wantAllow: true,
		},
		{
			name:      "current version with different tag is denied",
			policyDoc: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject","s3:GetObjectVersion"],"Resource":"arn:aws:s3:::vb/*","Condition":{"StringEquals":{"s3:ExistingObjectTag/env":"old"}}}]}`,
			request: authz.Request{Service: "s3", Action: "GetObject", Method: http.MethodGet, Path: "/vb/k",
				Query: url.Values{"versionId": {v2}}, Region: "us-east-1", AccountID: "000000000000",
				Params: map[string]any{"_bucket": "vb", "_key": "k", "versionId": v2}},
			wantAllow:  false,
			wantAction: "s3:GetObject",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			filter := s3ScenarioFilter(t, p, tc.policyDoc)
			res := filter.Authorize(ctx, authz.FilterInput{Request: tc.request, Principal: user})
			if res.Allowed != tc.wantAllow {
				t.Fatalf("Allowed=%v want %v (result=%+v)", res.Allowed, tc.wantAllow, res)
			}
			if !tc.wantAllow && tc.wantAction != "" && len(res.Denials) > 0 && res.Denials[0].Action != tc.wantAction {
				t.Fatalf("denied action = %q want %q", res.Denials[0].Action, tc.wantAction)
			}
		})
	}
	_ = bucketARN
	_ = objARN
}

func TestS3ConditionalPutGetObjectIgnoringObjectTags(t *testing.T) {
	ctx := context.Background()
	p, objARN, _, _ := newS3ScenarioFixture(t)
	_, _, _, _, _ = p.TagsForRequest(ctx, "s3:GetObject", objARN, authz.Request{})
	user := authz.Principal{Kind: authz.PrincipalUser, AccountID: "000000000000", ARN: "arn:aws:iam::000000000000:user/alice", UserName: "alice"}
	headers := http.Header{"If-Match": {`"etag"`}, "X-Amz-Tagging": {"env=new"}}
	req := authz.Request{
		Service: "s3", Action: "PutObject", Method: http.MethodPut, Path: "/vb/k",
		Region: "us-east-1", AccountID: "000000000000",
		Headers: headers,
		Params:  map[string]any{"_bucket": "vb", "_key": "k", "_tagging": "env=new"},
	}
	tagWritePolicy := `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":["s3:PutObject","s3:PutObjectTagging","s3:GetObject"],"Resource":"arn:aws:s3:::vb/*"},
		{"Effect":"Deny","Action":"s3:GetObject","Resource":"arn:aws:s3:::vb/*","Condition":{"StringEquals":{"s3:ExistingObjectTag/env":"new"}}}]}`

	// The precondition GetObject read is evaluated without the object's tags,
	// so the tag-conditioned deny does not fire.
	filter := s3ScenarioFilter(t, p, tagWritePolicy)
	if res := filter.Authorize(ctx, authz.FilterInput{Request: req, Principal: user}); !res.Allowed {
		t.Fatalf("conditional write with tag-conditioned GetObject deny denied: %+v", res)
	}

	allowByTag := `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":["s3:PutObject","s3:PutObjectTagging"],"Resource":"arn:aws:s3:::vb/*"},
		{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::vb/*","Condition":{"StringEquals":{"s3:ExistingObjectTag/env":"new"}}}]}`
	filter = s3ScenarioFilter(t, p, allowByTag)
	res := filter.Authorize(ctx, authz.FilterInput{Request: req, Principal: user})
	if res.Allowed || len(res.Denials) == 0 || res.Denials[0].Action != "s3:GetObject" {
		t.Fatalf("tag-conditioned GetObject allow satisfied conditional write: %+v", res)
	}

	prefixAllow := `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":["s3:PutObject","s3:PutObjectTagging","s3:GetObject"],"Resource":"arn:aws:s3:::vb/*"}]}`
	filter = s3ScenarioFilter(t, p, prefixAllow)
	if res := filter.Authorize(ctx, authz.FilterInput{Request: req, Principal: user}); !res.Allowed {
		t.Fatalf("prefix-scoped GetObject allow denied conditional write: %+v", res)
	}

	// If-None-Match needs no GetObject precondition.
	reqNoMatch := req
	reqNoMatch.Headers = http.Header{"If-None-Match": {"*"}, "X-Amz-Tagging": {"env=new"}}
	filter = s3ScenarioFilter(t, p, allowByTag)
	if res := filter.Authorize(ctx, authz.FilterInput{Request: reqNoMatch, Principal: user}); !res.Allowed {
		t.Fatalf("If-None-Match write unexpectedly required GetObject: %+v", res)
	}
}
