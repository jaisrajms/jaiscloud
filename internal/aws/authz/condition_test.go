package authz

import (
	"net/http"
	"net/url"
	"testing"
	"time"

	"jaiscloud/internal/aws/authz/policy"
	"jaiscloud/internal/model"
)

func mustGet(t *testing.T, ctx policy.ConditionContext, key string) []string {
	t.Helper()
	cv, ok := ctx.Get(key)
	if !ok {
		t.Fatalf("condition context missing key %q", key)
	}
	return cv.Strings()
}

func mustNotGet(t *testing.T, ctx policy.ConditionContext, key string) {
	t.Helper()
	if cv, ok := ctx.Get(key); ok {
		t.Fatalf("condition context unexpectedly has %q = %v", key, cv.Strings())
	}
}

func TestConditionContextGlobalKeys(t *testing.T) {
	now := time.Date(2026, 12, 15, 10, 30, 0, 0, time.UTC)
	req := Request{
		Service:    "s3",
		Action:     "GetObject",
		Region:     "us-west-2",
		AccountID:  "123456789012",
		Method:     "GET",
		Path:       "/bucket/key",
		RemoteAddr: "10.0.0.5:54321",
		Headers:    http.Header{"X-Forwarded-For": {"203.0.113.9, 10.0.0.1"}},
		SourceArn:  "arn:aws:sns:us-west-2:123456789012:topic",
		TLS:        true,
	}
	p := Principal{
		Kind:      PrincipalUser,
		AccountID: "123456789012",
		ARN:       "arn:aws:iam::123456789012:user/alice",
		UserID:    "AIDAALICE",
		UserName:  "alice",
		Tags:      map[string]string{"team": "core"},
	}
	ctx, err := BuildConditionContext(req, ConditionOptions{
		Action:       "s3:GetObject",
		Principal:    p,
		ResourceTags: map[string]string{"env": "prod"},
		Now:          now,
	})
	if err != nil {
		t.Fatalf("BuildConditionContext: %v", err)
	}
	if got := mustGet(t, ctx, "aws:PrincipalType"); got[0] != "User" {
		t.Errorf("aws:PrincipalType = %v", got)
	}
	if got := mustGet(t, ctx, "aws:PrincipalArn"); got[0] != p.ARN {
		t.Errorf("aws:PrincipalArn = %v", got)
	}
	if got := mustGet(t, ctx, "aws:PrincipalAccount"); got[0] != "123456789012" {
		t.Errorf("aws:PrincipalAccount = %v", got)
	}
	if got := mustGet(t, ctx, "aws:username"); got[0] != "alice" {
		t.Errorf("aws:username = %v", got)
	}
	if got := mustGet(t, ctx, "aws:userid"); got[0] != "AIDAALICE" {
		t.Errorf("aws:userid = %v", got)
	}
	if got := mustGet(t, ctx, "aws:CurrentTime"); got[0] != "2026-12-15T10:30:00Z" {
		t.Errorf("aws:CurrentTime = %v", got)
	}
	if got := mustGet(t, ctx, "aws:SecureTransport"); got[0] != "true" {
		t.Errorf("aws:SecureTransport = %v", got)
	}
	if got := mustGet(t, ctx, "aws:SourceIp"); got[0] != "10.0.0.5" {
		t.Errorf("aws:SourceIp = %v", got)
	}
	if got := mustGet(t, ctx, "aws:ViaAWSService"); got[0] != "false" {
		t.Errorf("aws:ViaAWSService = %v", got)
	}
	if got := mustGet(t, ctx, "aws:ViaAWSMCPService"); got[0] != "false" {
		t.Errorf("aws:ViaAWSMCPService = %v", got)
	}
	if got := mustGet(t, ctx, "aws:SourceArn"); got[0] != req.SourceArn {
		t.Errorf("aws:SourceArn = %v", got)
	}
	if got := mustGet(t, ctx, "aws:SourceAccount"); got[0] != "123456789012" {
		t.Errorf("aws:SourceAccount = %v", got)
	}
	if got := mustGet(t, ctx, "aws:PrincipalTag/team"); got[0] != "core" {
		t.Errorf("aws:PrincipalTag/team = %v", got)
	}
	if got := mustGet(t, ctx, "aws:ResourceTag/env"); got[0] != "prod" {
		t.Errorf("aws:ResourceTag/env = %v", got)
	}
	if got := mustGet(t, ctx, "aws:RequestedRegion"); got[0] != "us-west-2" {
		t.Errorf("aws:RequestedRegion = %v", got)
	}

	// Public RemoteAddr must not trust a spoofed X-Forwarded-For header.
	req2 := req
	req2.RemoteAddr = "198.51.100.7:1234"
	req2.Headers = http.Header{"X-Forwarded-For": {"203.0.113.9"}}
	ctx2, err := BuildConditionContext(req2, ConditionOptions{Principal: p})
	if err != nil {
		t.Fatalf("BuildConditionContext: %v", err)
	}
	if got := mustGet(t, ctx2, "aws:SourceIp"); got[0] != "198.51.100.7" {
		t.Errorf("source ip = %v", got)
	}
}

func TestConditionContextPrincipalTypesAndMFA(t *testing.T) {
	cases := []struct {
		name string
		p    Principal
		want string
	}{
		{"root", Principal{Kind: PrincipalRoot, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:root"}, "Account"},
		{"user", Principal{Kind: PrincipalUser, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/u"}, "User"},
		{"assumed role", Principal{Kind: PrincipalAssumedRole, AccountID: "123456789012", ARN: "arn:aws:sts::123456789012:assumed-role/r/s", RoleARN: "arn:aws:iam::123456789012:role/r"}, "AssumedRole"},
		{"federated", Principal{Kind: PrincipalFederatedUser, AccountID: "123456789012", ARN: "arn:aws:sts::123456789012:federated-user/bob"}, "FederatedUser"},
		{"service", Principal{Kind: PrincipalService, Service: "lambda.amazonaws.com", ARN: "lambda.amazonaws.com"}, "Service"},
		{"anonymous", Principal{}, "Anonymous"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, err := BuildConditionContext(Request{Service: "s3", Action: "GetObject"}, ConditionOptions{Principal: tc.p})
			if err != nil {
				t.Fatal(err)
			}
			if got := mustGet(t, ctx, "aws:PrincipalType"); got[0] != tc.want {
				t.Fatalf("aws:PrincipalType = %v want %q", got, tc.want)
			}
			if tc.name == "assumed role" {
				if got := mustGet(t, ctx, "aws:PrincipalArn"); got[0] != "arn:aws:iam::123456789012:role/r" {
					t.Fatalf("assumed-role aws:PrincipalArn = %v", got)
				}
			}
			if tc.name == "anonymous" {
				if got := mustGet(t, ctx, "aws:PrincipalAccount"); got[0] != "anonymous" {
					t.Fatalf("anonymous aws:PrincipalAccount = %v", got)
				}
			}
		})
	}

	now := time.Date(2026, 12, 15, 10, 30, 0, 0, time.UTC)
	ctx, err := BuildConditionContext(Request{Service: "s3", Action: "GetObject"}, ConditionOptions{
		Now: now,
		Principal: Principal{
			Kind:               PrincipalAssumedRole,
			AccountID:          "123456789012",
			ARN:                "arn:aws:sts::123456789012:assumed-role/r/s",
			MFAKnown:           true,
			MFAPresent:         true,
			MFAAuthenticatedAt: now.Add(-120 * time.Second),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, ctx, "aws:MultiFactorAuthPresent"); got[0] != "true" {
		t.Errorf("aws:MultiFactorAuthPresent = %v", got)
	}
	if got := mustGet(t, ctx, "aws:MultiFactorAuthAge"); got[0] != "120" {
		t.Errorf("aws:MultiFactorAuthAge = %v", got)
	}
	// Non-MFA authenticated request gets false, not missing.
	ctx, err = BuildConditionContext(Request{Service: "s3", Action: "GetObject"}, ConditionOptions{
		Principal: Principal{Kind: PrincipalUser, ARN: "arn:aws:iam::123456789012:user/u", MFAKnown: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, ctx, "aws:MultiFactorAuthPresent"); got[0] != "false" {
		t.Errorf("non-MFA aws:MultiFactorAuthPresent = %v", got)
	}
	mustNotGet(t, ctx, "aws:MultiFactorAuthAge")
}

func TestConditionContextRequestConditionKeys(t *testing.T) {
	// S3 ListBucket request condition keys from query parameters.
	req := Request{
		Service: "s3", Action: "ListObjectsV2", Method: "GET", Path: "/bucket",
		Query:  url.Values{"list-type": {"2"}, "prefix": {"logs/"}, "delimiter": {"/"}, "max-keys": {"50"}},
		Params: map[string]any{"_bucket": "bucket"},
	}
	ctx, err := BuildConditionContext(req, ConditionOptions{Action: "s3:ListBucket"})
	if err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, ctx, "s3:prefix"); got[0] != "logs/" {
		t.Errorf("s3:prefix = %v", got)
	}
	if got := mustGet(t, ctx, "s3:delimiter"); got[0] != "/" {
		t.Errorf("s3:delimiter = %v", got)
	}
	if got := mustGet(t, ctx, "s3:max-keys"); got[0] != "50" {
		t.Errorf("s3:max-keys = %v", got)
	}

	// S3 object header condition keys (If-Match -> s3:if-match).
	req = Request{
		Service: "s3", Action: "PutObject", Method: "PUT", Path: "/bucket/key",
		Headers: http.Header{"If-Match": {"etag-1"}, "X-Amz-Tagging": {"env=prod&owner=alice"}},
		Params:  map[string]any{"_bucket": "bucket", "_key": "key"},
	}
	ctx, err = BuildConditionContext(req, ConditionOptions{Action: "s3:PutObject"})
	if err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, ctx, "s3:if-match"); got[0] != "etag-1" {
		t.Errorf("s3:if-match = %v", got)
	}
	if got := mustGet(t, ctx, "aws:RequestTag/env"); got[0] != "prod" {
		t.Errorf("aws:RequestTag/env = %v", got)
	}
	if got := mustGet(t, ctx, "aws:TagKeys"); len(got) != 2 {
		t.Errorf("aws:TagKeys = %v", got)
	}

	// STS AssumeRole request condition keys + session tags from decoded params.
	req = Request{
		Service: "sts", Action: "AssumeRole",
		Params: map[string]any{
			"RoleArn":           "arn:aws:iam::123456789012:role/app",
			"ExternalId":        "external-123",
			"RoleSessionName":   "deploy",
			"SourceIdentity":    "ci",
			"TransitiveTagKeys": []any{"env"},
			"Tags":              []any{map[string]any{"Key": "env", "Value": "prod"}},
		},
	}
	ctx, err = BuildConditionContext(req, ConditionOptions{Action: "sts:AssumeRole"})
	if err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, ctx, "sts:ExternalId"); got[0] != "external-123" {
		t.Errorf("sts:ExternalId = %v", got)
	}
	if got := mustGet(t, ctx, "sts:RoleSessionName"); got[0] != "deploy" {
		t.Errorf("sts:RoleSessionName = %v", got)
	}
	if got := mustGet(t, ctx, "sts:SourceIdentity"); got[0] != "ci" {
		t.Errorf("sts:SourceIdentity = %v", got)
	}
	if got := mustGet(t, ctx, "sts:TransitiveTagKeys"); got[0] != "env" {
		t.Errorf("sts:TransitiveTagKeys = %v", got)
	}
	if got := mustGet(t, ctx, "aws:RequestTag/env"); got[0] != "prod" {
		t.Errorf("aws:RequestTag/env = %v", got)
	}
}

func TestConditionContextFailClosedWithEvaluator(t *testing.T) {
	pol, err := policy.ParsePolicy(`{
		"Version":"2012-10-17",
		"Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*",
		"Condition":{"StringEquals":{"aws:SourceIp":"203.0.113.9"}}}]
	}`, policy.PolicyIdentity{Kind: policy.PolicyKindInline, Name: "p"})
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}
	eval := &policy.Evaluator{}
	reqMissing := Request{Service: "s3", Action: "GetObject"}
	ctxMissing, _ := BuildConditionContext(reqMissing, ConditionOptions{Action: "s3:GetObject"})
	d := eval.Evaluate(policy.EvaluationInput{
		Request:  policy.Request{Action: "s3:GetObject", Resource: "arn:aws:s3:::b/k", Context: ctxMissing},
		Identity: policy.IdentityPolicies{Identity: []policy.Policy{pol}},
	})
	if d.Allowed {
		t.Fatal("missing aws:SourceIp should fail closed")
	}
	reqAllow := Request{Service: "s3", Action: "GetObject", RemoteAddr: "203.0.113.9:1234"}
	ctxAllow, _ := BuildConditionContext(reqAllow, ConditionOptions{Action: "s3:GetObject"})
	d = eval.Evaluate(policy.EvaluationInput{
		Request:  policy.Request{Action: "s3:GetObject", Resource: "arn:aws:s3:::b/k", Context: ctxAllow},
		Identity: policy.IdentityPolicies{Identity: []policy.Policy{pol}},
	})
	if !d.Allowed {
		t.Fatalf("expected allow with source ip, got %+v", d)
	}
}

func TestConditionContextS3RequestKeysAndGuardrails(t *testing.T) {
	req := Request{
		Service: "s3", Action: "PutObject", Method: "PUT", Path: "/bucket/key",
		Headers: http.Header{
			"X-Amz-Acl":                                       {"private"},
			"X-Amz-Grant-Read":                                {"id=abc"},
			"X-Amz-Copy-Source":                               {"/src/key"},
			"X-Amz-Server-Side-Encryption":                    {"aws:kms"},
			"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id":     {"arn:aws:kms:us-east-1:123456789012:key/k1"},
			"X-Amz-Server-Side-Encryption-Customer-Algorithm": {"AES256"},
			"X-Amz-Tagging":                                   {"env=prod&owner=alice"},
			"If-Match":                                        {"etag"},
		},
		Params: map[string]any{"_bucket": "bucket", "_key": "key"},
	}
	ctx, err := BuildConditionContext(req, ConditionOptions{Action: "s3:PutObject"})
	if err != nil {
		t.Fatal(err)
	}
	checks := map[string]string{
		"s3:x-amz-acl":                                       "private",
		"s3:x-amz-grant-read":                                "id=abc",
		"s3:x-amz-copy-source":                               "/src/key",
		"s3:x-amz-server-side-encryption":                    "aws:kms",
		"s3:x-amz-server-side-encryption-aws-kms-key-id":     "arn:aws:kms:us-east-1:123456789012:key/k1",
		"s3:x-amz-server-side-encryption-customer-algorithm": "AES256",
		"s3:RequestObjectTag/env":                            "prod",
		"s3:if-match":                                        "etag",
	}
	for key, want := range checks {
		if got := mustGet(t, ctx, key); got[0] != want {
			t.Errorf("%s = %v want %q", key, got, want)
		}
	}

	// Browser POST fields populate the same S3 condition keys.
	postReq := Request{
		Service: "s3", Action: "PostObject", Method: "POST", Path: "/bucket",
		Headers: http.Header{"Content-Type": {"multipart/form-data; boundary=x"}},
		Params: map[string]any{
			"_bucket": "bucket", "_key": "key",
			"_s3_post_fields": map[string]string{
				"acl": "public-read", "tagging": "env=prod",
				"x-amz-server-side-encryption": "AES256",
				"x-amz-grant-full-control":     "id=xyz",
			},
		},
	}
	postCtx, err := BuildConditionContext(postReq, ConditionOptions{Action: "s3:PutObject"})
	if err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, postCtx, "s3:x-amz-acl"); got[0] != "public-read" {
		t.Errorf("post s3:x-amz-acl = %v", got)
	}
	if got := mustGet(t, postCtx, "s3:x-amz-tagging"); got[0] != "env=prod" {
		t.Errorf("post s3:x-amz-tagging = %v", got)
	}
	if got := mustGet(t, postCtx, "s3:RequestObjectTag/env"); got[0] != "prod" {
		t.Errorf("post s3:RequestObjectTag/env = %v", got)
	}

	// Guardrail Deny using s3:x-amz-server-side-encryption denies unencrypted
	// and allows non-matching values through to the normal Allow decision.
	denyPol := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:PutObject","Resource":"*","Condition":{"StringNotEquals":{"s3:x-amz-server-side-encryption":"aws:kms"}}}]}`
	allowPol := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket/key"},{"Effect":"Deny","Action":"s3:PutObject","Resource":"*","Condition":{"StringNotEquals":{"s3:x-amz-server-side-encryption":"aws:kms"}}}]}`
	eval := &policy.Evaluator{}
	mustParse := func(doc string) policy.Policy {
		p, perr := policy.ParsePolicy(doc, policy.PolicyIdentity{Kind: policy.PolicyKindInline, Name: "p"})
		if perr != nil {
			t.Fatal(perr)
		}
		return p
	}
	d := eval.Evaluate(policy.EvaluationInput{
		Request:  policy.Request{Action: "s3:PutObject", Resource: "arn:aws:s3:::bucket/key", Context: ctx},
		Identity: policy.IdentityPolicies{Identity: []policy.Policy{mustParse(allowPol)}},
	})
	if !d.Allowed {
		t.Fatalf("encrypted PutObject with matching KMS guardrail should allow: %+v", d)
	}
	plainReq := req
	plainReq.Headers = http.Header{"X-Amz-Acl": {"private"}}
	plainCtx, _ := BuildConditionContext(plainReq, ConditionOptions{Action: "s3:PutObject"})
	d = eval.Evaluate(policy.EvaluationInput{
		Request:  policy.Request{Action: "s3:PutObject", Resource: "arn:aws:s3:::bucket/key", Context: plainCtx},
		Identity: policy.IdentityPolicies{Identity: []policy.Policy{mustParse(denyPol)}},
	})
	if d.Allowed || d.EvalDecision != "explicitDeny" {
		t.Fatalf("unencrypted PutObject must be explicitly denied: %+v", d)
	}
}

func TestConditionContextViaAWSService(t *testing.T) {
	direct := RequestFromNormalized(&model.NormalizedRequest{Service: "sqs", Action: "SendMessage", Origin: model.OriginWire}, nil)
	ctx, err := BuildConditionContext(direct, ConditionOptions{Action: "sqs:SendMessage"})
	if err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, ctx, "aws:ViaAWSService"); got[0] != "false" {
		t.Fatalf("direct ViaAWSService = %v", got)
	}
	internal := RequestFromNormalized(&model.NormalizedRequest{Service: "sqs", Action: "SendMessage", Origin: model.OriginInternal}, nil)
	ctx, _ = BuildConditionContext(internal, ConditionOptions{Action: "sqs:SendMessage"})
	if got := mustGet(t, ctx, "aws:ViaAWSService"); got[0] != "true" {
		t.Fatalf("internal ViaAWSService = %v", got)
	}
	serviceCall := RequestFromNormalized(&model.NormalizedRequest{
		Service: "sqs", Action: "SendMessage", ServicePrincipal: "sns.amazonaws.com",
		SourceArn: "arn:aws:sns:us-east-1:123456789012:topic",
	}, nil)
	ctx, _ = BuildConditionContext(serviceCall, ConditionOptions{Action: "sqs:SendMessage"})
	if got := mustGet(t, ctx, "aws:ViaAWSService"); got[0] != "true" {
		t.Fatalf("service ViaAWSService = %v", got)
	}
	if got := mustGet(t, ctx, "aws:SourceAccount"); got[0] != "123456789012" {
		t.Fatalf("SourceAccount = %v", got)
	}
}

func TestConditionContextTagKeyCaseAndMapTags(t *testing.T) {
	ctx, err := BuildConditionContext(Request{Service: "s3", Action: "GetObject"}, ConditionOptions{
		ResourceTags: map[string]string{"Env": "prod"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, ctx, "aws:ResourceTag/Env"); got[0] != "prod" {
		t.Fatalf("aws:ResourceTag/Env = %v", got)
	}
	mustNotGet(t, ctx, "aws:ResourceTag/env")

	// map[string]string tag maps extracted as request tags too.
	ctx, err = BuildConditionContext(Request{
		Service: "sqs", Action: "CreateQueue",
		Params: map[string]any{"QueueName": "q", "Tags": map[string]string{"env": "prod"}},
	}, ConditionOptions{Action: "sqs:CreateQueue"})
	if err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, ctx, "aws:RequestTag/env"); got[0] != "prod" {
		t.Fatalf("aws:RequestTag/env = %v", got)
	}
}
