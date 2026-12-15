package authz

import (
	"bytes"
	"context"
	"log/slog"
	"sort"
	"strings"
	"testing"

	"jaiscloud/internal/aws/authz/policy"
)

type staticPolicySource struct {
	identity  policy.IdentityPolicies
	documents map[string]string
	err       error
}

func (s *staticPolicySource) CollectIdentityPoliciesWithOptions(_ context.Context, _ string, _ string, opts policy.CollectionOptions) (policy.IdentityPolicies, error) {
	if s.err != nil {
		return policy.IdentityPolicies{}, s.err
	}
	out := policy.IdentityPolicies{
		Identity:            append([]policy.Policy(nil), s.identity.Identity...),
		PermissionsBoundary: append([]policy.Policy(nil), s.identity.PermissionsBoundary...),
		Session:             append([]policy.Policy(nil), s.identity.Session...),
		ParseErrors:         append([]string(nil), s.identity.ParseErrors...),
	}
	parseInto := func(items []policy.PolicyDocumentInput, kind policy.PolicyKind, dst *[]policy.Policy) {
		for _, item := range items {
			id := item.Identity
			if id.Kind == "" {
				id.Kind = kind
			}
			p, err := policy.ParsePolicy(item.Document, id)
			if err != nil {
				out.ParseErrors = append(out.ParseErrors, err.Error())
				continue
			}
			*dst = append(*dst, p)
		}
	}
	if len(opts.Session) > 0 {
		parseInto(opts.Session, policy.PolicyKindSession, &out.Session)
	}
	if len(opts.PermissionsBoundaryOverride) > 0 {
		out.PermissionsBoundary = nil
		parseInto(opts.PermissionsBoundaryOverride, policy.PolicyKindPermissionsBoundary, &out.PermissionsBoundary)
	}
	return out, nil
}

func (s *staticPolicySource) ResolvePolicyDocument(_ context.Context, _ string, policyARN string) (string, bool, error) {
	if s.documents == nil {
		return "", false, nil
	}
	doc, ok := s.documents[policyARN]
	return doc, ok, nil
}

func allowPolicy(t *testing.T, kind policy.PolicyKind, name, action, resource string) policy.Policy {
	t.Helper()
	doc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"` + action + `","Resource":"` + resource + `"}]}`
	p, err := policy.ParsePolicy(doc, policy.PolicyIdentity{Kind: kind, Name: name})
	if err != nil {
		t.Fatalf("ParsePolicy: %v", err)
	}
	return p
}

func newTestFilter(t *testing.T, source PolicySource) *Filter {
	t.Helper()
	r, err := NewResolver(nil)
	if err != nil {
		t.Fatal(err)
	}
	f := NewFilter(r)
	f.Policies = source
	return f
}

func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(old) })
	return &buf
}

func TestFilterAllowDenyAndRootBypass(t *testing.T) {
	user := Principal{Kind: PrincipalUser, AccountID: "000000000000", ARN: "arn:aws:iam::000000000000:user/alice", UserName: "alice"}
	source := &staticPolicySource{identity: policy.IdentityPolicies{
		Identity: []policy.Policy{allowPolicy(t, policy.PolicyKindInline, "allow-s3", "s3:GetObject", "arn:aws:s3:::bucket/*")},
	}}
	f := newTestFilter(t, source)
	logs := captureLogs(t)

	req := Request{Service: "s3", Action: "GetObject", Method: "GET", Path: "/bucket/key", AccountID: "000000000000", Region: "us-east-1"}
	allowed := f.Authorize(context.Background(), FilterInput{Request: req, Principal: user, RequestID: "req-allow"})
	if !allowed.Allowed || allowed.SoftDenied {
		t.Fatalf("allowed result = %+v", allowed)
	}

	deniedReq := Request{Service: "s3", Action: "DeleteObject", Method: "DELETE", Path: "/bucket/key", AccountID: "000000000000", Region: "us-east-1"}
	denied := f.Authorize(context.Background(), FilterInput{Request: deniedReq, Principal: user, RequestID: "req-deny"})
	if denied.Allowed || len(denied.Denials) != 1 {
		t.Fatalf("denied result = %+v", denied)
	}
	d := denied.Denials[0]
	if d.Action != "s3:DeleteObject" || d.Explicit || d.PolicyType != "identity-based policy" {
		t.Fatalf("denial = %+v", d)
	}
	if !strings.Contains(d.Message, "User: arn:aws:iam::000000000000:user/alice is not authorized to perform: s3:DeleteObject") ||
		!strings.Contains(d.Message, "because no identity-based policy allows the s3:DeleteObject action") {
		t.Fatalf("denial message = %q", d.Message)
	}
	if !strings.Contains(logs.String(), "aws: IAM authorization denied") || !strings.Contains(logs.String(), "request_id=req-deny") {
		t.Fatalf("missing structured denial log: %s", logs.String())
	}

	root := f.Authorize(context.Background(), FilterInput{Request: deniedReq, Principal: Principal{
		Kind: PrincipalRoot, AccountID: "000000000000", ARN: "arn:aws:iam::000000000000:root",
	}})
	if !root.Allowed || root.Bypass != "root" {
		t.Fatalf("root result = %+v", root)
	}
}

func TestFilterExplicitDenyMessageNamesPolicy(t *testing.T) {
	user := Principal{Kind: PrincipalUser, AccountID: "000000000000", ARN: "arn:aws:iam::000000000000:user/alice", UserName: "alice"}
	allow := allowPolicy(t, policy.PolicyKindManaged, "AllowS3", "s3:*", "*")
	allow.Identity.ARN = "arn:aws:iam::000000000000:policy/AllowS3"
	denyDoc := `{"Version":"2012-10-17","Statement":[{"Sid":"ProtectSecret","Effect":"Deny","Action":"s3:GetObject","Resource":"arn:aws:s3:::secret/*"}]}`
	deny, err := policy.ParsePolicy(denyDoc, policy.PolicyIdentity{
		Kind: policy.PolicyKindManaged, ARN: "arn:aws:iam::000000000000:policy/DenySecret", Name: "DenySecret",
	})
	if err != nil {
		t.Fatal(err)
	}
	f := newTestFilter(t, &staticPolicySource{identity: policy.IdentityPolicies{Identity: []policy.Policy{allow, deny}}})
	captureLogs(t)
	req := Request{Service: "s3", Action: "GetObject", Method: "GET", Path: "/secret/key", AccountID: "000000000000", Region: "us-east-1"}
	res := f.Authorize(context.Background(), FilterInput{Request: req, Principal: user})
	if res.Allowed || len(res.Denials) != 1 {
		t.Fatalf("result = %+v", res)
	}
	d := res.Denials[0]
	if !d.Explicit || d.PolicyType != "identity-based policy" || d.PolicyARN != "arn:aws:iam::000000000000:policy/DenySecret" {
		t.Fatalf("denial = %+v", d)
	}
	if !strings.Contains(d.Message, "with an explicit deny in an identity-based policy: arn:aws:iam::000000000000:policy/DenySecret") {
		t.Fatalf("message = %q", d.Message)
	}
}

func TestFilterSessionPolicyBoundaryAndGroupCollection(t *testing.T) {
	user := Principal{Kind: PrincipalUser, AccountID: "000000000000", ARN: "arn:aws:iam::000000000000:user/alice", UserName: "alice"}
	// Session policy denies a read that identity allows.
	f := newTestFilter(t, &staticPolicySource{identity: policy.IdentityPolicies{
		Identity: []policy.Policy{allowPolicy(t, policy.PolicyKindInline, "allow-s3", "s3:*", "*")},
	}})
	withSession := user
	withSession.Policy = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:GetObject","Resource":"*"}]}`
	captureLogs(t)
	req := Request{Service: "s3", Action: "GetObject", Method: "GET", Path: "/bucket/key", AccountID: "000000000000", Region: "us-east-1"}
	res := f.Authorize(context.Background(), FilterInput{Request: req, Principal: withSession})
	if res.Allowed || !res.Denials[0].Explicit || res.Denials[0].PolicyType != "session policy" {
		t.Fatalf("session denial = %+v", res)
	}

	// Permissions boundary implicit deny names the boundary type.
	boundaryARN := "arn:aws:iam::000000000000:policy/Boundary"
	boundaryDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"*"}]}`
	f = newTestFilter(t, &staticPolicySource{
		identity: policy.IdentityPolicies{
			Identity: []policy.Policy{allowPolicy(t, policy.PolicyKindInline, "allow-s3", "s3:*", "*")},
		},
		documents: map[string]string{boundaryARN: boundaryDoc},
	})
	withBoundary := user
	withBoundary.PermissionsBoundary = boundaryARN
	res = f.Authorize(context.Background(), FilterInput{Request: req, Principal: withBoundary})
	if res.Allowed || res.Denials[0].PolicyType != "permissions boundary" ||
		!strings.Contains(res.Denials[0].Message, "because no permissions boundary allows the s3:GetObject action") {
		t.Fatalf("boundary denial = %+v", res)
	}
}

func TestFilterSoftModeAllowsAndLogs(t *testing.T) {
	user := Principal{Kind: PrincipalUser, AccountID: "000000000000", ARN: "arn:aws:iam::000000000000:user/nobody", UserName: "nobody"}
	f := newTestFilter(t, &staticPolicySource{})
	f.SoftMode = true
	logs := captureLogs(t)
	req := Request{Service: "s3", Action: "GetObject", Method: "GET", Path: "/bucket/key", AccountID: "000000000000", Region: "us-east-1"}
	res := f.Authorize(context.Background(), FilterInput{Request: req, Principal: user, RequestID: "soft-req"})
	if !res.Allowed || !res.SoftDenied || len(res.Denials) != 1 {
		t.Fatalf("soft result = %+v", res)
	}
	logText := logs.String()
	for _, want := range []string{"soft mode", "soft_mode=true", "request_id=soft-req", "principal=", "action=s3:GetObject", "resource=arn:aws:s3:::bucket/key"} {
		if !strings.Contains(logText, want) {
			t.Errorf("soft log missing %q: %s", want, logText)
		}
	}
}

func TestFilterBypassUnmappedNoAuthPermissionless(t *testing.T) {
	user := Principal{Kind: PrincipalUser, AccountID: "000000000000", ARN: "arn:aws:iam::000000000000:user/alice", UserName: "alice"}
	f := newTestFilter(t, &staticPolicySource{})
	logs := captureLogs(t)

	// No-auth STS web identity is allowed without policy evaluation.
	res := f.Authorize(context.Background(), FilterInput{Request: Request{Service: "sts", Action: "AssumeRoleWithWebIdentity", AccountID: "000000000000"}, Principal: user})
	if !res.Allowed || !res.Resolution.NoAuth {
		t.Fatalf("no-auth result = %+v", res)
	}
	// Permissionless operations are allowed without a policy grant.
	for _, action := range []string{"GetCallerIdentity", "GetSessionToken"} {
		res = f.Authorize(context.Background(), FilterInput{Request: Request{Service: "sts", Action: action, AccountID: "000000000000"}, Principal: user})
		if !res.Allowed || !res.Resolution.Permissionless {
			t.Fatalf("%s result = %+v", action, res)
		}
	}

	// Unmapped operation is permissive with a warning carrying the resolver reason.
	res = f.Authorize(context.Background(), FilterInput{Request: Request{Service: "sqs", Action: "NotARealOperation", AccountID: "000000000000"}, Principal: user, RequestID: "unmapped-1"})
	if !res.Allowed || !res.Unmapped || res.UnmappedWhy == "" {
		t.Fatalf("unmapped result = %+v", res)
	}
	if !strings.Contains(logs.String(), "allowed unmapped operation") || !strings.Contains(logs.String(), res.UnmappedWhy) {
		t.Fatalf("unmapped log = %s", logs.String())
	}

	// Known-unmapped entries expose KnownUnmapped.
	keys := make([]string, 0, len(f.Resolver.Data.KnownUnmappedOperations()))
	for key := range f.Resolver.Data.KnownUnmappedOperations() {
		keys = append(keys, key)
	}
	if len(keys) > 0 {
		sort.Strings(keys)
		parts := strings.SplitN(keys[0], ":", 2)
		if len(parts) == 2 {
			res = f.Authorize(context.Background(), FilterInput{Request: Request{Service: parts[0], Action: parts[1]}, Principal: user})
			if !res.Allowed || !res.Unmapped || !res.UnmappedKnown || res.UnmappedWhy == "" {
				t.Fatalf("known-unmapped result for %s = %+v", keys[0], res)
			}
		}
	}
}

func TestFilterPassRoleDenied(t *testing.T) {
	roleARN := "arn:aws:iam::000000000000:role/exec"
	user := Principal{Kind: PrincipalUser, AccountID: "000000000000", ARN: "arn:aws:iam::000000000000:user/alice", UserName: "alice"}
	// Allow lambda:CreateFunction on the function but deny PassRole on the role.
	allowLambda := allowPolicy(t, policy.PolicyKindInline, "allow-lambda", "lambda:CreateFunction", "*")
	denyDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"iam:PassRole","Resource":"*"}]}`
	denyPass, err := policy.ParsePolicy(denyDoc, policy.PolicyIdentity{Kind: policy.PolicyKindInline, Name: "deny-pass"})
	if err != nil {
		t.Fatal(err)
	}
	f := newTestFilter(t, &staticPolicySource{identity: policy.IdentityPolicies{Identity: []policy.Policy{allowLambda, denyPass}}})
	captureLogs(t)
	req := Request{
		Service: "lambda", Action: "CreateFunction", Method: "POST",
		Path: "/2015-03-31/functions", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{"FunctionName": "fn", "Role": roleARN},
	}
	res := f.Authorize(context.Background(), FilterInput{Request: req, Principal: user})
	if res.Allowed {
		t.Fatalf("expected PassRole denial, result = %+v", res)
	}
	if len(res.Denials) == 0 || res.Denials[0].Action != "iam:PassRole" || res.Denials[0].Resource != roleARN {
		t.Fatalf("PassRole denial = %+v", res.Denials)
	}
}

func TestFilterPassRoleNotReadIsSurfacedAndLogged(t *testing.T) {
	user := Principal{Kind: PrincipalUser, AccountID: "000000000000", ARN: "arn:aws:iam::000000000000:user/alice", UserName: "alice"}
	f := newTestFilter(t, &staticPolicySource{identity: policy.IdentityPolicies{
		Identity: []policy.Policy{allowPolicy(t, policy.PolicyKindInline, "allow-api", "apigateway:*", "*")},
	}})
	logs := captureLogs(t)
	req := Request{
		Service: "apigateway", Action: "CreateAuthorizer", Method: "POST",
		Path: "/restapis/abc/authorizers", AccountID: "000000000000", Region: "us-east-1",
	}
	res := f.Authorize(context.Background(), FilterInput{Request: req, Principal: user, RequestID: "passrole-unread"})
	if !res.Allowed {
		t.Fatalf("notRead PassRole operation should remain permissive: %+v", res)
	}
	if res.PassRoleUnreadReason == "" {
		t.Fatalf("PassRoleUnreadReason was not surfaced: %+v", res)
	}
	logText := logs.String()
	if !strings.Contains(logText, "PassRole role member is not readable") ||
		!strings.Contains(logText, "unread_reason=") || !strings.Contains(logText, "request_id=passrole-unread") {
		t.Fatalf("notRead log missing fields: %s", logText)
	}
}

func TestFilterResourceTagConditionUsesProvidedTags(t *testing.T) {
	user := Principal{Kind: PrincipalUser, AccountID: "000000000000", ARN: "arn:aws:iam::000000000000:user/alice", UserName: "alice"}
	doc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*","Condition":{"StringEquals":{"aws:ResourceTag/env":"prod"}}}]}`
	p, err := policy.ParsePolicy(doc, policy.PolicyIdentity{Kind: policy.PolicyKindInline, Name: "tagged-read"})
	if err != nil {
		t.Fatal(err)
	}
	f := newTestFilter(t, &staticPolicySource{identity: policy.IdentityPolicies{Identity: []policy.Policy{p}}})
	captureLogs(t)
	req := Request{Service: "s3", Action: "GetObject", Method: "GET", Path: "/bucket/key", AccountID: "000000000000", Region: "us-east-1"}
	allowed := f.Authorize(context.Background(), FilterInput{
		Request: req, Principal: user, ResourceTags: map[string]string{"env": "prod"},
	})
	if !allowed.Allowed {
		t.Fatalf("resource-tag supplied request denied: %+v", allowed)
	}
	denied := f.Authorize(context.Background(), FilterInput{Request: req, Principal: user})
	if denied.Allowed {
		t.Fatalf("missing resource tag should fail closed: %+v", denied)
	}
}
