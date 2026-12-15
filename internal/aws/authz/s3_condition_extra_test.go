package authz

import (
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/aws/authz/policy"
)

func TestConditionContextS3ResourceAccountAndAuthKeys(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	headerReq := httptest.NewRequest(http.MethodGet, "http://localhost:4566/bucket/key", nil)
	headerReq.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=AKID/20261215/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=x")
	headerReq.TLS = &tls.ConnectionState{Version: tls.VersionTLS13}
	req := RequestFromNormalized(nil, nil)
	req.Service = "s3"
	req.Action = "GetObject"
	req.AccountID = "111111111111"
	req.ResourceAccount = "222222222222"
	req.Raw = headerReq
	req.Headers = headerReq.Header
	req.Method = http.MethodGet
	req.Path = "/bucket/key"
	ctx, err := BuildConditionContext(req, ConditionOptions{Action: "s3:GetObject", Now: now})
	if err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, ctx, "aws:ResourceAccount"); got[0] != "222222222222" {
		t.Fatalf("aws:ResourceAccount = %v", got)
	}
	if got := mustGet(t, ctx, "s3:ResourceAccount"); got[0] != "222222222222" {
		t.Fatalf("s3:ResourceAccount = %v", got)
	}
	if got := mustGet(t, ctx, "s3:authType"); got[0] != "REST-HEADER" {
		t.Fatalf("s3:authType = %v", got)
	}
	if got := mustGet(t, ctx, "s3:signatureversion"); got[0] != "AWS4-HMAC-SHA256" {
		t.Fatalf("s3:signatureversion = %v", got)
	}
	if got := mustGet(t, ctx, "s3:TlsVersion"); got[0] != "TLSv1.3" {
		t.Fatalf("s3:TlsVersion = %v", got)
	}
	mustNotGet(t, ctx, "s3:signatureAge")

	signedAt := now.Add(-2 * time.Second)
	presign := Request{
		Service: "s3", Action: "GetObject", Method: http.MethodGet, Path: "/bucket/key",
		AccountID: "111111111111",
		Query: url.Values{
			"X-Amz-Algorithm":  {"AWS4-HMAC-SHA256"},
			"X-Amz-Credential": {"AKID/20261215/us-east-1/s3/aws4_request"},
			"X-Amz-Date":       {signedAt.UTC().Format("20060102T150405Z")},
			"X-Amz-Expires":    {"60"},
			"X-Amz-Signature":  {"sig"},
		},
	}
	pctx, err := BuildConditionContext(presign, ConditionOptions{Action: "s3:GetObject", Now: now})
	if err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, pctx, "s3:authType"); got[0] != "REST-QUERY-STRING" {
		t.Fatalf("presigned s3:authType = %v", got)
	}
	if got := mustGet(t, pctx, "s3:signatureversion"); got[0] != "AWS4-HMAC-SHA256" {
		t.Fatalf("presigned s3:signatureversion = %v", got)
	}
	if got := mustGet(t, pctx, "s3:signatureAge"); got[0] != "2000" {
		t.Fatalf("presigned s3:signatureAge = %v", got)
	}
	if got := mustGet(t, pctx, "s3:ResourceAccount"); got[0] != "111111111111" {
		t.Fatalf("fallback ResourceAccount = %v", got)
	}
}

func TestConditionContextS3ListDefaultsAndGuardrails(t *testing.T) {
	req := Request{
		Service: "s3", Action: "ListObjectsV2", Method: http.MethodGet, Path: "/bucket",
		Query: url.Values{"list-type": {"2"}}, AccountID: "111111111111",
	}
	ctx, err := BuildConditionContext(req, ConditionOptions{Action: "s3:ListBucket"})
	if err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, ctx, "s3:prefix"); got[0] != "" {
		t.Fatalf("default s3:prefix = %q", got[0])
	}
	if got := mustGet(t, ctx, "s3:delimiter"); got[0] != "" {
		t.Fatalf("default s3:delimiter = %q", got[0])
	}
	if got := mustGet(t, ctx, "s3:max-keys"); got[0] != "1000" {
		t.Fatalf("default s3:max-keys = %q", got[0])
	}

	// Explicit parameters override the defaults.
	req.Query = url.Values{"list-type": {"2"}, "prefix": {"logs/"}, "delimiter": {"/"}, "max-keys": {"25"}}
	ctx, err = BuildConditionContext(req, ConditionOptions{Action: "s3:ListBucket"})
	if err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, ctx, "s3:prefix"); got[0] != "logs/" {
		t.Fatalf("explicit prefix = %v", got)
	}
	if got := mustGet(t, ctx, "s3:max-keys"); got[0] != "25" {
		t.Fatalf("explicit max-keys = %v", got)
	}

	// Non-list actions omit the list defaults.
	getReq := Request{
		Service: "s3", Action: "GetObject", Method: http.MethodGet, Path: "/bucket/key",
		Query: url.Values{"prefix": {"should-not-leak"}},
	}
	getCtx, _ := BuildConditionContext(getReq, ConditionOptions{Action: "s3:GetObject"})
	mustNotGet(t, getCtx, "s3:prefix")
	mustNotGet(t, getCtx, "s3:max-keys")

	// Negated guardrail: ListBucket without max-keys must hit the 1000 default
	// and be denied by NumericGreaterThan 100; explicit max-keys 50 passes.
	absentCtx, _ := BuildConditionContext(Request{
		Service: "s3", Action: "ListObjectsV2", Method: http.MethodGet, Path: "/bucket",
		Query: url.Values{"list-type": {"2"}},
	}, ConditionOptions{Action: "s3:ListBucket"})
	deny := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:ListBucket","Resource":"*","Condition":{"NumericGreaterThan":{"s3:max-keys":"100"}}}]}`
	allow := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"*"},{"Effect":"Deny","Action":"s3:ListBucket","Resource":"*","Condition":{"NumericGreaterThan":{"s3:max-keys":"100"}}}]}`
	mustParse := func(doc string) policy.Policy {
		p, err := policy.ParsePolicy(doc, policy.PolicyIdentity{Kind: policy.PolicyKindInline, Name: "p"})
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	ev := &policy.Evaluator{}
	d := ev.Evaluate(policy.EvaluationInput{
		Request:  policy.Request{Action: "s3:ListBucket", Resource: "arn:aws:s3:::bucket", Context: absentCtx},
		Identity: policy.IdentityPolicies{Identity: []policy.Policy{mustParse(deny)}},
	})
	if d.EvalDecision != "explicitDeny" {
		t.Fatalf("default max-keys guardrail did not deny: %+v", d)
	}
	d = ev.Evaluate(policy.EvaluationInput{
		Request:  policy.Request{Action: "s3:ListBucket", Resource: "arn:aws:s3:::bucket", Context: absentCtx},
		Identity: policy.IdentityPolicies{Identity: []policy.Policy{mustParse(allow)}},
	})
	if d.EvalDecision != "explicitDeny" {
		t.Fatalf("absent max-keys guardrail should see default 1000 and deny: %+v", d)
	}
	d = ev.Evaluate(policy.EvaluationInput{
		Request:  policy.Request{Action: "s3:ListBucket", Resource: "arn:aws:s3:::bucket", Context: ctx},
		Identity: policy.IdentityPolicies{Identity: []policy.Policy{mustParse(allow)}},
	})
	if !d.Allowed {
		t.Fatalf("max-keys 25 should pass guardrail: %+v", d)
	}

	// Deny StringNotEquals s3:prefix public/ must deny when no prefix is given.
	prefixDeny := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"*"},{"Effect":"Deny","Action":"s3:ListBucket","Resource":"*","Condition":{"StringNotEquals":{"s3:prefix":"public/"}}}]}`
	d = ev.Evaluate(policy.EvaluationInput{
		Request:  policy.Request{Action: "s3:ListBucket", Resource: "arn:aws:s3:::bucket", Context: absentCtx},
		Identity: policy.IdentityPolicies{Identity: []policy.Policy{mustParse(prefixDeny)}},
	})
	if d.EvalDecision != "explicitDeny" || !strings.Contains(d.Reason, "explicit deny") {
		t.Fatalf("absent prefix guardrail = %+v", d)
	}
}
