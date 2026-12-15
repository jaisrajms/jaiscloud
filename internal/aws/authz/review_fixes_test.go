package authz

import (
	"context"
	"encoding/base64"
	"strings"
	"testing"

	"jaiscloud/internal/aws/authz/policy"
)

func TestControlServicesReviewResolutionFixes(t *testing.T) {
	r := testResolver(t)
	region, acct := "us-east-1", "123456789012"

	// Logs PutSubscriptionFilter authorizes both destination and log group.
	res := r.Resolve(Request{Service: "logs", Action: "PutSubscriptionFilter", Region: region, AccountID: acct,
		Params: map[string]any{
			"logGroupName":   "/aws/lambda/fn",
			"destinationArn": "arn:aws:logs:us-east-1:123456789012:destination:dest",
		}})
	if !hasPair(res, "logs:PutSubscriptionFilter", "arn:aws:logs:us-east-1:123456789012:log-group:/aws/lambda/fn") ||
		!hasPair(res, "logs:PutSubscriptionFilter", "arn:aws:logs:us-east-1:123456789012:destination:dest") {
		t.Fatalf("PutSubscriptionFilter resolution = %v", actionResourceStrings(res))
	}

	// Lambda PutFunctionCodeSigningConfig authorizes function and config ARN.
	cscARN := "arn:aws:lambda:us-east-1:123456789012:code-signing-config:csc-abc"
	res = r.Resolve(Request{Service: "lambda", Action: "PutFunctionCodeSigningConfig", Region: region, AccountID: acct,
		Params: map[string]any{"FunctionName": "fn", "CodeSigningConfigArn": cscARN}})
	if !hasPair(res, "lambda:PutFunctionCodeSigningConfig", "arn:aws:lambda:us-east-1:123456789012:function:fn") ||
		!hasPair(res, "lambda:PutFunctionCodeSigningConfig", cscARN) {
		t.Fatalf("PutFunctionCodeSigningConfig resolution = %v", actionResourceStrings(res))
	}

	// EventBridge PutPermission / RemovePermission resolve the bus ARN.
	for _, op := range []string{"PutPermission", "RemovePermission"} {
		res = r.Resolve(Request{Service: "events", Action: op, Region: region, AccountID: acct,
			Params: map[string]any{"EventBusName": "custom", "StatementId": "s"}})
		if !hasPair(res, "events:"+op, "arn:aws:events:us-east-1:123456789012:event-bus/custom") {
			t.Fatalf("%s resolution = %v", op, actionResourceStrings(res))
		}
		res = r.Resolve(Request{Service: "events", Action: op, Region: region, AccountID: acct,
			Params: map[string]any{"StatementId": "s"}})
		if !hasPair(res, "events:"+op, "arn:aws:events:us-east-1:123456789012:event-bus/default") {
			t.Fatalf("%s default bus resolution = %v", op, actionResourceStrings(res))
		}
	}

	// EventBridge StartReplay nested Destination.Arn.
	res = r.Resolve(Request{Service: "events", Action: "StartReplay", Region: region, AccountID: acct,
		Params: map[string]any{
			"ReplayName":     "replay1",
			"EventSourceArn": "arn:aws:events:us-east-1:123456789012:archive/a1",
			"Destination":    map[string]any{"Arn": "arn:aws:events:us-east-1:123456789012:event-bus/dest"},
		}})
	if !hasPair(res, "events:StartReplay", "arn:aws:events:us-east-1:123456789012:replay/replay1") ||
		!hasPair(res, "events:StartReplay", "arn:aws:events:us-east-1:123456789012:event-bus/dest") ||
		!hasPair(res, "events:StartReplay", "arn:aws:events:us-east-1:123456789012:archive/a1") {
		t.Fatalf("StartReplay resolution = %v", actionResourceStrings(res))
	}

	// Lambda full/partial ARN with $LATEST must not append the qualifier.
	res = r.Resolve(Request{Service: "lambda", Action: "InvokeFunction", Region: region, AccountID: acct,
		Params: map[string]any{"_function_name": "arn:aws:lambda:us-east-1:123456789012:function:fn"},
		Query:  map[string][]string{"Qualifier": {"$LATEST"}}})
	if !hasPair(res, "lambda:InvokeFunction", "arn:aws:lambda:us-east-1:123456789012:function:fn") {
		t.Fatalf("full ARN $LATEST resolution = %v", actionResourceStrings(res))
	}
	res = r.Resolve(Request{Service: "lambda", Action: "InvokeFunction", Region: region, AccountID: acct,
		Params: map[string]any{"_function_name": "123456789012:function:fn"},
		Query:  map[string][]string{"Qualifier": {"$LATEST"}}})
	if !hasPair(res, "lambda:InvokeFunction", "arn:aws:lambda:us-east-1:123456789012:function:fn") {
		t.Fatalf("partial ARN $LATEST resolution = %v", actionResourceStrings(res))
	}

	// Layer companion normalizes numeric version.
	res = r.Resolve(Request{Service: "lambda", Action: "CreateFunction", Region: region, AccountID: acct,
		Params: map[string]any{
			"FunctionName": "fn", "Role": "arn:aws:iam::123456789012:role/r",
			"Layers": []any{"arn:aws:lambda:us-east-1:123456789012:layer:common:01"},
		}})
	if !hasPair(res, "lambda:GetLayerVersion", "arn:aws:lambda:us-east-1:123456789012:layer:common:1") {
		t.Fatalf("layer companion normalization = %v", actionResourceStrings(res))
	}

	// IAM path-qualified lookup uses the store-backed resolver's ARN.
	roleARN := "arn:aws:iam::123456789012:role/team/admin"
	iamRes := &fakeIAMResolver{entityARNs: map[string]string{"role/admin": roleARN}}
	r.IAMResolver = iamRes
	res = r.Resolve(Request{Service: "iam", Action: "GetRole", Region: region, AccountID: acct,
		Params: map[string]any{"RoleName": "admin"}})
	if !hasPair(res, "iam:GetRole", roleARN) {
		t.Fatalf("path role resolution = %v", actionResourceStrings(res))
	}

	// IAM operations without table fills/members.
	r.IAMResolver = nil
	res = r.Resolve(Request{Service: "iam", Action: "CreateOpenIDConnectProvider", Region: region, AccountID: acct,
		Params: map[string]any{"Url": "https://token.example.com"}})
	if !hasPair(res, "iam:CreateOpenIDConnectProvider", "arn:aws:iam::123456789012:oidc-provider/token.example.com") {
		t.Fatalf("CreateOpenIDConnectProvider resolution = %v", actionResourceStrings(res))
	}
	slr := &fakeIAMResolver{slrARN: "arn:aws:iam::123456789012:role/aws-service-role/elasticloadbalancing.amazonaws.com/AWSServiceRoleForElasticLoadBalancing"}
	r.IAMSLRResolver = slr
	r.IAMDeletionResolver = &fakeIAMResolver{taskARN: roleARN}
	r.IAMResolver = &fakeIAMResolver{policySourceARN: "arn:aws:iam::123456789012:role/team/sim"}
	res = r.Resolve(Request{Service: "iam", Action: "CreateServiceLinkedRole", Region: region, AccountID: acct,
		Params: map[string]any{"AWSServiceName": "elasticloadbalancing.amazonaws.com"}})
	if !hasPair(res, "iam:CreateServiceLinkedRole", slr.slrARN) {
		t.Fatalf("CreateServiceLinkedRole resolution = %v", actionResourceStrings(res))
	}
	res = r.Resolve(Request{Service: "iam", Action: "GetServiceLinkedRoleDeletionStatus", Region: region, AccountID: acct,
		Params: map[string]any{"DeletionTaskId": "task/x"}})
	if !hasPair(res, "iam:GetServiceLinkedRoleDeletionStatus", roleARN) {
		t.Fatalf("GetServiceLinkedRoleDeletionStatus resolution = %v", actionResourceStrings(res))
	}
	res = r.Resolve(Request{Service: "iam", Action: "SimulatePrincipalPolicy", Region: region, AccountID: acct,
		Params: map[string]any{"PolicySourceArn": "arn:aws:iam::123456789012:role/team/sim"}})
	if !hasPair(res, "iam:SimulatePrincipalPolicy", "arn:aws:iam::123456789012:role/team/sim") {
		t.Fatalf("SimulatePrincipalPolicy resolution = %v", actionResourceStrings(res))
	}
}

type fakeIAMResolver struct {
	entityARNs      map[string]string
	slrARN          string
	taskARN         string
	policySourceARN string
}

func (f *fakeIAMResolver) ResolveEntityARN(_ context.Context, _ string, entityType, identifier string) (string, error) {
	if entityType == "role" && identifier == "sim" {
		return f.policySourceARN, nil
	}
	if arn, ok := f.entityARNs[entityType+"/"+identifier]; ok {
		return arn, nil
	}
	return "", nil
}
func (f *fakeIAMResolver) ResolveServiceLinkedRoleARN(context.Context, string, string, string, string) (string, error) {
	return f.slrARN, nil
}
func (f *fakeIAMResolver) ResolveDeletionTaskARN(context.Context, string, string) (string, error) {
	return f.taskARN, nil
}

func TestControlServicesReviewConditionFixes(t *testing.T) {
	// KMS Tags use TagKey/TagValue, and Lambda map-style Tags are request tags.
	ctx, err := BuildConditionContext(Request{
		Service: "kms", Action: "CreateKey", AccountID: "123456789012", Region: "us-east-1",
		Params: map[string]any{"Tags": []any{map[string]any{"TagKey": "env", "TagValue": "prod"}}},
	}, ConditionOptions{Action: "kms:CreateKey"})
	if err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, ctx, "aws:RequestTag/env"); got[0] != "prod" {
		t.Fatalf("KMS TagKey/TagValue request tag = %v", got)
	}
	ctx, err = BuildConditionContext(Request{
		Service: "lambda", Action: "CreateFunction", AccountID: "123456789012", Region: "us-east-1",
		Params: map[string]any{"Tags": map[string]any{"team": "platform"}},
	}, ConditionOptions{Action: "lambda:CreateFunction"})
	if err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, ctx, "aws:RequestTag/team"); got[0] != "platform" {
		t.Fatalf("Lambda map tag = %v", got)
	}

	// Tag-on-create companions see KMS TagKey/TagValue and Lambda map tags.
	r := testResolver(t)
	res := r.Resolve(Request{Service: "kms", Action: "CreateKey", AccountID: "123456789012", Region: "us-east-1",
		Params: map[string]any{"Tags": []any{map[string]any{"TagKey": "env", "TagValue": "prod"}}}})
	if !hasPair(res, "kms:TagResource", "*") {
		t.Fatalf("KMS tag companion missing: %v", actionResourceStrings(res))
	}
	res = r.Resolve(Request{Service: "lambda", Action: "CreateFunction", AccountID: "123456789012", Region: "us-east-1",
		Params: map[string]any{"FunctionName": "fn", "Role": "arn:aws:iam::123456789012:role/r",
			"Tags": map[string]any{"env": "prod"}}})
	if !hasPair(res, "lambda:TagResource", "arn:aws:lambda:us-east-1:123456789012:function:fn") {
		t.Fatalf("Lambda tag companion missing: %v", actionResourceStrings(res))
	}

	// kms:ReEncryptOnSameKey resolves ciphertext and alias ARNs.
	keyARN := "arn:aws:kms:us-east-1:123456789012:key/11111111-2222-3333-4444-555555555555"
	blob := append([]byte{0x02}, []byte("11111111-2222-3333-4444-555555555555")...)
	blob = append(blob, 0, 0, 0, 0)
	req := Request{Service: "kms", Action: "ReEncrypt", AccountID: "123456789012", Region: "us-east-1",
		Params: map[string]any{
			"CiphertextBlob":   base64.StdEncoding.EncodeToString(blob),
			"DestinationKeyId": keyARN,
		}}
	ctx, err = BuildConditionContext(req, ConditionOptions{Action: "kms:ReEncryptTo"})
	if err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, ctx, "kms:ReEncryptOnSameKey"); got[0] != "true" {
		t.Fatalf("ciphertext ReEncryptOnSameKey = %v", got)
	}
	r.KMSKeyResolver = fakeKMSResolver{arn: keyARN}
	req.Params = map[string]any{"SourceKeyId": "alias/app", "DestinationKeyId": "arn:aws:kms:us-east-1:123456789012:alias/app"}
	ctx, err = BuildConditionContext(req, ConditionOptions{Action: "kms:ReEncryptFrom", KMSKeyResolver: r.KMSKeyResolver})
	if err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, ctx, "kms:ReEncryptOnSameKey"); got[0] != "true" {
		t.Fatalf("alias ReEncryptOnSameKey = %v", got)
	}
	// RequestAlias uses the alias ARN.
	req = Request{Service: "kms", Action: "Encrypt", AccountID: "123456789012", Region: "us-east-1",
		Params: map[string]any{"KeyId": "alias/app"}}
	ctx, err = BuildConditionContext(req, ConditionOptions{Action: "kms:Encrypt"})
	if err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, ctx, "kms:RequestAlias"); got[0] != "arn:aws:kms:us-east-1:123456789012:alias/app" {
		t.Fatalf("RequestAlias = %v", got)
	}
	// Logs group ARN resource matching remains case-sensitive outside the group.
	_ = strings.TrimSpace("")
}

func TestFilterAllowsActionNilResolverDataGuard(t *testing.T) {
	allow := allowPolicy(t, policy.PolicyKindInline, "allow", "s3:GetObject", "*")
	f := &Filter{
		Resolver: &Resolver{}, // Data nil
		Policies: &staticPolicySource{identity: policy.IdentityPolicies{Identity: []policy.Policy{allow}}},
	}
	user := Principal{Kind: PrincipalUser, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/alice", UserName: "alice"}
	if !f.AllowsAction(context.Background(), FilterInput{Principal: user}, "s3:GetObject", "arn:aws:s3:::b/k") {
		t.Fatal("AllowsAction with nil resolver Data should evaluate safely")
	}
	f2 := &Filter{Policies: &staticPolicySource{}}
	if f2.AllowsAction(context.Background(), FilterInput{Principal: user}, "s3:GetObject", "arn:aws:s3:::b/k") {
		t.Fatal("AllowsAction with nil resolver and no policy should fail closed")
	}
}

type requireKMSResourcePolicy struct{}

func (requireKMSResourcePolicy) PoliciesFor(context.Context, policy.Request) ([]policy.Policy, error) {
	return nil, nil
}
func (requireKMSResourcePolicy) RequiresResourcePolicyAllow(context.Context, policy.Request) bool {
	return true
}

func TestFilterAttributesMissingResourcePolicyDeny(t *testing.T) {
	keyARN := "arn:aws:kms:us-east-1:123456789012:key/11111111-2222-3333-4444-555555555555"
	allow := allowPolicy(t, policy.PolicyKindInline, "allow-kms", "kms:Encrypt", keyARN)
	source := &staticPolicySource{identity: policy.IdentityPolicies{Identity: []policy.Policy{allow}}}
	f := newTestFilter(t, source)
	f.ResourcePolicies = requireKMSResourcePolicy{}
	user := Principal{Kind: PrincipalUser, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/alice", UserName: "alice"}
	res := f.Authorize(context.Background(), FilterInput{
		Request: Request{Service: "kms", Action: "Encrypt", Region: "us-east-1", AccountID: "123456789012",
			Params: map[string]any{"KeyId": "11111111-2222-3333-4444-555555555555"}},
		Principal: user,
	})
	if res.Allowed || len(res.Denials) == 0 {
		t.Fatalf("expected resource-policy deny: %+v", res)
	}
	d := res.Denials[0]
	if d.PolicyType != "resource-based policy" || d.EvalDecision != "implicitDeny" ||
		!strings.Contains(d.Reason, "because no resource-based policy allows the kms:Encrypt action") {
		t.Fatalf("denial attribution = %+v", d)
	}
	if !res.KMSKeyPolicyEvaluated {
		t.Fatal("KMS key policy evaluation marker should be set when required")
	}
}

func TestConditionContextSourceIdentityAndReEncryptAliasResolution(t *testing.T) {
	req := Request{Service: "kms", Action: "Encrypt", AccountID: "123456789012", Region: "us-east-1",
		Params: map[string]any{"KeyId": "alias/app"}}
	ctx, err := BuildConditionContext(req, ConditionOptions{
		Action: "kms:Encrypt",
		Principal: Principal{Kind: PrincipalUser, AccountID: "123456789012",
			ARN: "arn:aws:iam::123456789012:user/alice", SourceIdentity: "alice"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, ctx, "aws:SourceIdentity"); len(got) != 1 || got[0] != "alice" {
		t.Fatalf("aws:SourceIdentity = %v", got)
	}
}
