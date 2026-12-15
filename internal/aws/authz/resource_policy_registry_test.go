package authz

import (
	"context"
	"errors"
	"strings"
	"testing"

	"jaiscloud/internal/aws/authz/policy"
)

type mutableLookup struct {
	policy    string
	tags      map[string]string
	policyErr error
	tagErr    error
	calls     int
}

func (m *mutableLookup) ResourcePolicyDocument(_ context.Context, _ string) (string, error) {
	m.calls++
	return m.policy, m.policyErr
}

func (m *mutableLookup) ResourceTagsForARN(_ context.Context, _ string) (map[string]string, error) {
	return m.tags, m.tagErr
}

type ownerFailureProvider struct {
	owner string
	err   error
}

func (o ownerFailureProvider) ResourceOwnerAccount(context.Context, string) (string, error) {
	return o.owner, o.err
}

type requireAllProvider struct{}

func (requireAllProvider) PoliciesFor(context.Context, policy.Request) ([]policy.Policy, error) {
	return nil, nil
}
func (requireAllProvider) RequiresResourcePolicyAllow(context.Context, policy.Request) bool {
	return true
}

func TestResourcePolicyRegistryNamespacedFailClosedAndImmediateUpdates(t *testing.T) {
	ctx := context.Background()
	sqs := &mutableLookup{policy: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"sns.amazonaws.com"},"Action":"sqs:SendMessage","Resource":"arn:aws:sqs:us-east-1:111111111111:q"}]}`}
	sns := &mutableLookup{}
	reg := NewResourcePolicyRegistry()
	reg.RegisterNamespace("sqs", sqs)
	reg.RegisterNamespace("sns", sns)

	queueARN := "arn:aws:sqs:us-east-1:111111111111:q"
	req := policy.Request{Action: "sqs:SendMessage", Resource: queueARN}
	pols, err := reg.PoliciesFor(ctx, req)
	if err != nil || len(pols) != 1 {
		t.Fatalf("PoliciesFor = %v, %v", pols, err)
	}
	if sns.calls != 0 || sqs.calls != 1 {
		t.Fatalf("namespaced dispatch calls sqs=%d sns=%d", sqs.calls, sns.calls)
	}
	// Policy replacement is visible immediately.
	sqs.policy = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"sqs:SendMessage","Resource":"arn:aws:sqs:us-east-1:111111111111:q"}]}`
	pols, err = reg.PoliciesFor(ctx, req)
	if err != nil || len(pols) != 1 || pols[0].Document.Statement[0].Effect != policy.EffectDeny {
		t.Fatalf("updated policy = %v, %v", pols, err)
	}
	// Policy deletion is visible immediately.
	sqs.policy = ""
	pols, err = reg.PoliciesFor(ctx, req)
	if err != nil || len(pols) != 0 {
		t.Fatalf("deleted policy = %v, %v", pols, err)
	}
	// Errors fail closed.
	sqs.policyErr = errors.New("store down")
	if _, err := reg.PoliciesFor(ctx, req); err == nil || !strings.Contains(err.Error(), "store down") {
		t.Fatalf("lookup error = %v", err)
	}
	sqs.policyErr = nil
	sqs.policy = "{broken"
	if _, err := reg.PoliciesFor(ctx, req); err == nil || !strings.Contains(err.Error(), "resource policy") {
		t.Fatalf("malformed policy error = %v", err)
	}
	// Tag lookup errors fail closed too.
	sqs.policy = ""
	sqs.tagErr = errors.New("tag store down")
	if _, err := reg.TagsFor(ctx, "sqs:SendMessage", queueARN); err == nil || !strings.Contains(err.Error(), "tag store down") {
		t.Fatalf("tag lookup error = %v", err)
	}
	sqs.tagErr = nil
	sqs.tags = map[string]string{"team": "data"}
	tags, err := reg.TagsFor(ctx, "sqs:SendMessage", queueARN)
	if err != nil || tags["team"] != "data" {
		t.Fatalf("tags = %v, %v", tags, err)
	}

	// Owner lookup errors fail closed; fallback uses the ARN account.
	ownerReg := NewResourcePolicyRegistry()
	ownerReg.RegisterNamespace("sqs", ownerFailureProvider{err: errors.New("owner lookup down")})
	if _, err := ownerReg.ResourceOwnerAccount(ctx, queueARN); err == nil || !strings.Contains(err.Error(), "owner lookup down") {
		t.Fatalf("owner error = %v", err)
	}
	ownerReg.RegisterNamespace("s3", ownerFailureProvider{owner: "222222222222"})
	owner, err := ownerReg.ResourceOwnerAccount(ctx, "arn:aws:s3:::bucket/key")
	if err != nil || owner != "222222222222" {
		t.Fatalf("owner override = %q, %v", owner, err)
	}
	if owner, err := NewResourcePolicyRegistry().ResourceOwnerAccount(ctx, queueARN); err != nil || owner != "111111111111" {
		t.Fatalf("ARN fallback owner = %q, %v", owner, err)
	}

	// RequiresResourcePolicyAllow aggregates across providers.
	reqReg := NewResourcePolicyRegistry(requireAllProvider{})
	if !reqReg.RequiresResourcePolicyAllow(ctx, req) {
		t.Fatal("RequiresResourcePolicyAllow not aggregated")
	}
	if !reg.HasResourcePolicy("sqs") || reg.HasResourcePolicy("kms") {
		t.Fatal("HasResourcePolicy mismatch")
	}
	// The legacy namespaced wrapper shares the same implementation behavior.
	legacy := NewResourcePolicyProviders()
	l := &mutableLookup{policy: sqs.policy}
	legacy.Register("sqs", l)
	if !legacy.HasResourcePolicy("sqs") {
		t.Fatal("legacy wrapper HasResourcePolicy false")
	}
}

func TestCrossAccountSNSAndKMSResourcePolicies(t *testing.T) {
	ctx := context.Background()
	topicARN := "arn:aws:sns:us-east-1:111111111111:events"
	user := Principal{Kind: PrincipalUser, AccountID: "222222222222", ARN: "arn:aws:iam::222222222222:user/alice", UserName: "alice"}
	topicPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"sns:Publish","Resource":"` + topicARN + `"}]}`
	sns := &mutableLookup{policy: topicPolicy}
	reg := NewResourcePolicyRegistry()
	reg.RegisterNamespace("sns", sns)
	f := newTestFilter(t, &staticPolicySource{})
	f.ResourcePolicies = reg
	captureLogs(t)

	req := Request{Service: "sns", Action: "Publish", Region: "us-east-1", AccountID: "222222222222", Params: map[string]any{"TopicArn": topicARN}}
	res := f.Authorize(ctx, FilterInput{Request: req, Principal: user})
	if res.Allowed {
		t.Fatal("cross-account SNS without identity allow must deny")
	}
	f.Policies = &staticPolicySource{identity: policy.IdentityPolicies{Identity: []policy.Policy{allowPolicy(t, policy.PolicyKindInline, "id", "sns:Publish", "*")}}}
	res = f.Authorize(ctx, FilterInput{Request: req, Principal: user})
	if !res.Allowed {
		t.Fatalf("cross-account SNS with both allows denied: %+v", res)
	}
	// Update to explicit deny wins immediately.
	sns.policy = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"sns:Publish","Resource":"` + topicARN + `"},{"Effect":"Deny","Principal":"*","Action":"sns:Publish","Resource":"` + topicARN + `"}]}`
	res = f.Authorize(ctx, FilterInput{Request: req, Principal: user})
	if res.Allowed || len(res.Denials) == 0 || !res.Denials[0].Explicit || res.Denials[0].PolicyType != "resource-based policy" {
		t.Fatalf("SNS explicit deny = %+v", res)
	}
	// Delete policy immediately removes the cross-account grant.
	sns.policy = ""
	f.Policies = &staticPolicySource{identity: policy.IdentityPolicies{Identity: []policy.Policy{allowPolicy(t, policy.PolicyKindInline, "id", "sns:Publish", "*")}}}
	res = f.Authorize(ctx, FilterInput{Request: req, Principal: user})
	if res.Allowed {
		t.Fatal("cross-account SNS without resource policy must deny")
	}

	// KMS cross-account key policy requires both identity and key-policy allow.
	keyARN := "arn:aws:kms:us-east-1:111111111111:key/22222222-2222-4222-8222-222222222222"
	keyPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"kms:GenerateDataKey","Resource":"*"}]}`
	keyReg := NewResourcePolicyRegistry()
	keyP := &fakeKeyPolicyProvider{policy: keyPolicy}
	keyReg.RegisterNamespace("kms", keyP)
	kf := newTestFilter(t, &staticPolicySource{identity: policy.IdentityPolicies{Identity: []policy.Policy{allowPolicy(t, policy.PolicyKindInline, "id", "kms:GenerateDataKey", "*")}}})
	kf.ResourcePolicies = keyReg
	kreq := Request{Service: "kms", Action: "GenerateDataKey", Region: "us-east-1", AccountID: "222222222222", Params: map[string]any{"KeyId": keyARN}}
	if res := kf.Authorize(ctx, FilterInput{Request: kreq, Principal: user}); !res.Allowed || !res.KMSKeyPolicyEvaluated {
		t.Fatalf("cross-account KMS with both allows denied: %+v", res)
	}
	kf.Policies = &staticPolicySource{}
	if res := kf.Authorize(ctx, FilterInput{Request: kreq, Principal: user}); res.Allowed {
		t.Fatal("cross-account KMS without identity allow must deny")
	}
	keyP.policy = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"kms:GenerateDataKey","Resource":"*"}]}`
	kf.Policies = &staticPolicySource{identity: policy.IdentityPolicies{Identity: []policy.Policy{allowPolicy(t, policy.PolicyKindInline, "id", "kms:GenerateDataKey", "*")}}}
	if res := kf.Authorize(ctx, FilterInput{Request: kreq, Principal: user}); res.Allowed || len(res.Denials) == 0 || !res.Denials[0].Explicit {
		t.Fatalf("cross-account KMS explicit deny = %+v", res)
	}
}

type fakeKeyPolicyProvider struct {
	policy string
}

func (f *fakeKeyPolicyProvider) PoliciesFor(_ context.Context, req policy.Request) ([]policy.Policy, error) {
	if req.Resource == "" || !strings.Contains(req.Resource, ":kms:") {
		return nil, nil
	}
	p, err := policy.ParsePolicy(f.policy, policy.PolicyIdentity{Kind: policy.PolicyKindResource, ARN: req.Resource, Name: "KeyPolicy"})
	if err != nil {
		return nil, err
	}
	return []policy.Policy{p}, nil
}

func (f *fakeKeyPolicyProvider) RequiresResourcePolicyAllow(context.Context, policy.Request) bool {
	return true
}

func TestServiceCallAuthorizerConditionsAndUnknownTarget(t *testing.T) {
	ctx := context.Background()
	queueARN := "arn:aws:sqs:us-east-1:111111111111:orders"
	topicARN := "arn:aws:sns:us-east-1:111111111111:events"
	lookup := &mutableLookup{policy: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"sns.amazonaws.com"},"Action":"sqs:SendMessage","Resource":"` + queueARN + `","Condition":{"StringEquals":{"aws:SourceArn":"` + topicARN + `","aws:SourceAccount":"111111111111","aws:ViaAWSService":"true","aws:PrincipalServiceName":"sns.amazonaws.com"}}}]}`}
	reg := NewResourcePolicyRegistry()
	reg.RegisterNamespace("sqs", lookup)
	f := newTestFilter(t, &staticPolicySource{})
	f.ResourcePolicies = reg
	auth := NewServiceCallAuthorizer(f)

	if err := auth.AuthorizeServiceCall(ctx, "sqs", "SendMessage", map[string]any{"QueueUrl": queueARN},
		"111111111111", "us-east-1", topicARN, "111111111111", "sns.amazonaws.com", ""); err != nil {
		t.Fatalf("matching service call denied: %v", err)
	}
	if err := auth.AuthorizeServiceCall(ctx, "sqs", "SendMessage", map[string]any{"QueueUrl": queueARN},
		"111111111111", "us-east-1", topicARN, "999999999999", "sns.amazonaws.com", ""); err == nil {
		t.Fatal("confused-deputy SourceAccount mismatch was allowed")
	}
	if err := auth.AuthorizeServiceCall(ctx, "sqs", "SendMessage", map[string]any{"QueueUrl": queueARN},
		"111111111111", "us-east-1", topicARN, "111111111111", "events.amazonaws.com", ""); err == nil {
		t.Fatal("wrong service principal was allowed")
	}
	// A target service without a modelled resource policy (CloudWatch metrics)
	// is not denied by the service-call resource-policy authorizer.
	if err := auth.AuthorizeServiceCall(ctx, "monitoring", "PutMetricData", map[string]any{"Namespace": "ns"},
		"111111111111", "us-east-1", "arn:aws:logs:us-east-1:111111111111:log-group:/aws/app",
		"111111111111", "logs.us-east-1.amazonaws.com", ""); err != nil {
		t.Fatalf("non-resource-policy target denied: %v", err)
	}
}

func TestNoOpSCPExplicitLog(t *testing.T) {
	logs := captureLogs(t)
	hook := policy.NewNoOpSCP(nil)
	decision, err := hook.EvaluateSCP(context.Background(), policy.Request{Action: "s3:GetObject", Resource: "*"})
	if err != nil || decision.Evaluated {
		t.Fatalf("no-op SCP = %+v, %v", decision, err)
	}
	if !strings.Contains(logs.String(), "SCP") || !strings.Contains(logs.String(), "Organizations") {
		t.Fatalf("SCP no-op log missing: %s", logs.String())
	}
}

type ownerTagProvider struct {
	policy   string
	owner    string
	ownerErr error
	tags     map[string]string
	tagsErr  error
}

func (p *ownerTagProvider) PoliciesFor(context.Context, policy.Request) ([]policy.Policy, error) {
	if p.policy == "" {
		return nil, nil
	}
	pol, err := policy.ParsePolicy(p.policy, policy.PolicyIdentity{Kind: policy.PolicyKindResource, Name: "p"})
	if err != nil {
		return nil, err
	}
	return []policy.Policy{pol}, nil
}
func (p *ownerTagProvider) ResourceOwnerAccount(context.Context, string) (string, error) {
	return p.owner, p.ownerErr
}
func (p *ownerTagProvider) TagsFor(context.Context, string, string) (map[string]string, error) {
	return p.tags, p.tagsErr
}

func TestFilterOwnerAndTagLookupErrorsAreConsistent(t *testing.T) {
	ctx := context.Background()
	queueARN := "arn:aws:sqs:us-east-1:111111111111:q"
	user := Principal{Kind: PrincipalUser, AccountID: "111111111111", ARN: "arn:aws:iam::111111111111:user/alice", UserName: "alice"}
	makeFilter := func(p *ownerTagProvider) *Filter {
		reg := NewResourcePolicyRegistry()
		reg.RegisterNamespace("sqs", p)
		f := newTestFilter(t, &staticPolicySource{identity: policy.IdentityPolicies{
			Identity: []policy.Policy{allowPolicy(t, policy.PolicyKindInline, "id", "sqs:GetQueueAttributes", "*")},
		}})
		f.ResourcePolicies = reg
		return f
	}
	req := Request{Service: "sqs", Action: "GetQueueAttributes", Region: "us-east-1", AccountID: "111111111111",
		Params: map[string]any{"QueueUrl": queueARN}}
	captureLogs(t)

	f := makeFilter(&ownerTagProvider{ownerErr: errors.New("owner down")})
	res := f.Authorize(ctx, FilterInput{Request: req, Principal: user})
	if res.Allowed || len(res.Denials) == 0 {
		t.Fatalf("owner lookup error result = %+v", res)
	}
	d := res.Denials[0]
	if d.PolicyType != "resource-based policy" || !strings.Contains(d.Reason, "resource-based policy") || strings.Contains(d.Reason, "identity-based policy") {
		t.Fatalf("owner lookup denial = %+v", d)
	}
	f = makeFilter(&ownerTagProvider{owner: "111111111111", tagsErr: errors.New("tags down")})
	res = f.Authorize(ctx, FilterInput{Request: req, Principal: user})
	if res.Allowed || len(res.Denials) == 0 {
		t.Fatalf("tag lookup error result = %+v", res)
	}
	d = res.Denials[0]
	if d.PolicyType != "resource-based policy" || !strings.Contains(d.Reason, "resource-based policy") || strings.Contains(d.Reason, "identity-based policy") {
		t.Fatalf("tag lookup denial = %+v", d)
	}
}

func TestFilterCheckActionResolvesOwnerAndTags(t *testing.T) {
	ctx := context.Background()
	queueARN := "arn:aws:sqs:us-east-1:222222222222:q"
	user := Principal{Kind: PrincipalUser, AccountID: "111111111111", ARN: "arn:aws:iam::111111111111:user/alice", UserName: "alice"}
	policyDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sqs:GetQueueAttributes","Resource":"*","Condition":{"StringEquals":{"aws:ResourceAccount":"111111111111","aws:ResourceTag/env":"prod"}}}]}`
	condPol, err := policy.ParsePolicy(policyDoc, policy.PolicyIdentity{Kind: policy.PolicyKindInline, Name: "cond"})
	if err != nil {
		t.Fatal(err)
	}
	makeFilter := func(p *ownerTagProvider) *Filter {
		reg := NewResourcePolicyRegistry()
		reg.RegisterNamespace("sqs", p)
		f := newTestFilter(t, &staticPolicySource{identity: policy.IdentityPolicies{
			Identity: []policy.Policy{condPol},
		}})
		f.ResourcePolicies = reg
		return f
	}
	in := FilterInput{Request: Request{Service: "sqs", Action: "GetQueueAttributes"}, Principal: user}
	if !makeFilter(&ownerTagProvider{owner: "111111111111", tags: map[string]string{"env": "prod"}}).CheckAction(ctx, in, "sqs:GetQueueAttributes", queueARN) {
		t.Fatal("CheckAction did not resolve owner and tags")
	}
	if makeFilter(&ownerTagProvider{owner: "111111111111", tags: map[string]string{"env": "dev"}}).CheckAction(ctx, in, "sqs:GetQueueAttributes", queueARN) {
		t.Fatal("CheckAction allowed mismatched tag")
	}
	if makeFilter(&ownerTagProvider{ownerErr: errors.New("owner down")}).CheckAction(ctx, in, "sqs:GetQueueAttributes", queueARN) {
		t.Fatal("CheckAction did not fail closed on owner lookup error")
	}
	if makeFilter(&ownerTagProvider{owner: "111111111111", tagsErr: errors.New("tag down")}).CheckAction(ctx, in, "sqs:GetQueueAttributes", queueARN) {
		t.Fatal("CheckAction did not fail closed on tag lookup error")
	}
}

type countingPolicyProvider struct{ calls int }

func (c *countingPolicyProvider) PoliciesFor(context.Context, policy.Request) ([]policy.Policy, error) {
	c.calls++
	return nil, nil
}

func TestResourcePolicyRegistryDedupesAndFiltersRequiresByNamespace(t *testing.T) {
	ctx := context.Background()
	counting := &countingPolicyProvider{}
	reg := NewResourcePolicyRegistry()
	reg.RegisterNamespace("sqs", counting)
	reg.RegisterNamespace("SQS", counting)
	if _, err := reg.PoliciesFor(ctx, policy.Request{Action: "sqs:SendMessage", Resource: "arn:aws:sqs:us-east-1:111111111111:q"}); err != nil {
		t.Fatal(err)
	}
	if counting.calls != 1 {
		t.Fatalf("duplicate registration called provider %d times, want 1", counting.calls)
	}

	reqReg := NewResourcePolicyRegistry()
	reqReg.RegisterNamespace("sqs", requireAllProvider{})
	if reqReg.RequiresResourcePolicyAllow(ctx, policy.Request{Action: "kms:Encrypt", Resource: "arn:aws:kms:us-east-1:111111111111:key/k"}) {
		t.Fatal("requiresResourcePolicyAllow ignored namespace filter")
	}
	if !reqReg.RequiresResourcePolicyAllow(ctx, policy.Request{Action: "sqs:SendMessage", Resource: "arn:aws:sqs:us-east-1:111111111111:q"}) {
		t.Fatal("requiresResourcePolicyAllow missed namespace provider")
	}
}
