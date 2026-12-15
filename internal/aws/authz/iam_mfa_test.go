package authz

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/authz/policy"
)

type mfaTagLookup struct {
	tags map[string]map[string]string
}

func (l mfaTagLookup) ResourceTagsForARN(_ context.Context, resourceARN string) (map[string]string, error) {
	return l.tags[resourceARN], nil
}

func mustParseAuthzPolicy(t *testing.T, name, doc string) policy.Policy {
	t.Helper()
	p, err := policy.ParsePolicy(doc, policy.PolicyIdentity{Kind: policy.PolicyKindInline, Name: name})
	if err != nil {
		t.Fatalf("ParsePolicy(%s): %v", name, err)
	}
	return p
}

func TestIAMMFARequestResourceResolution(t *testing.T) {
	r := testResolver(t)
	const account = "123456789012"
	const region = "us-east-1"
	mfaARN := "arn:aws:iam::123456789012:mfa/team/dev"
	userARN := "arn:aws:iam::123456789012:user/team/alice"

	created := r.Resolve(Request{Service: "iam", Action: "CreateVirtualMFADevice", AccountID: account, Region: region,
		Params: map[string]any{"VirtualMFADeviceName": "dev", "Path": "/team/"}})
	if !hasPair(created, "iam:CreateVirtualMFADevice", mfaARN) || hasPair(created, "iam:CreateVirtualMFADevice", "*") {
		t.Fatalf("CreateVirtualMFADevice resolution = %v", actionResourceStrings(created))
	}
	createdWithTags := r.Resolve(Request{Service: "iam", Action: "CreateVirtualMFADevice", AccountID: account, Region: region,
		Params: map[string]any{
			"VirtualMFADeviceName": "dev", "Path": "/team/",
			"Tags": []any{map[string]any{"Key": "env", "Value": "prod"}},
		}})
	if !hasPair(createdWithTags, "iam:CreateVirtualMFADevice", mfaARN) ||
		!hasPair(createdWithTags, "iam:TagMFADevice", mfaARN) {
		t.Fatalf("CreateVirtualMFADevice tag companion = %v", actionResourceStrings(createdWithTags))
	}

	for _, tc := range []struct {
		action string
		params map[string]any
	}{
		{"DeleteVirtualMFADevice", map[string]any{"SerialNumber": mfaARN}},
		{"TagMFADevice", map[string]any{"SerialNumber": mfaARN}},
		{"UntagMFADevice", map[string]any{"SerialNumber": mfaARN, "TagKeys": []any{"env"}}},
		{"ListMFADeviceTags", map[string]any{"SerialNumber": mfaARN}},
	} {
		res := r.Resolve(Request{Service: "iam", Action: tc.action, AccountID: account, Region: region, Params: tc.params})
		if !hasPair(res, "iam:"+tc.action, mfaARN) || hasPair(res, "iam:"+tc.action, "*") {
			t.Fatalf("%s resolution = %v", tc.action, actionResourceStrings(res))
		}
	}

	// Bare device names resolve through the IAM store resolver including paths.
	r.IAMResolver = &fakeIAMResolver{entityARNs: map[string]string{"mfa/device-x": "arn:aws:iam::123456789012:mfa/team/device-x"}}
	res := r.Resolve(Request{Service: "iam", Action: "TagMFADevice", AccountID: account, Region: region,
		Params: map[string]any{"SerialNumber": "device-x"}})
	if !hasPair(res, "iam:TagMFADevice", "arn:aws:iam::123456789012:mfa/team/device-x") {
		t.Fatalf("bare serial resolution = %v", actionResourceStrings(res))
	}
	r.IAMResolver = nil

	// User-scoped MFA operations resolve omitted UserName to the caller user.
	for _, action := range []string{"EnableMFADevice", "DeactivateMFADevice", "ResyncMFADevice", "ListMFADevices"} {
		res = r.Resolve(Request{Service: "iam", Action: action, AccountID: account, Region: region,
			CallerUserName: "alice", CallerARN: userARN,
			Params: map[string]any{"SerialNumber": mfaARN}})
		if !hasPair(res, "iam:"+action, userARN) || hasPair(res, "iam:"+action, "*") {
			t.Fatalf("%s omitted UserName resolution = %v", action, actionResourceStrings(res))
		}
		res = r.Resolve(Request{Service: "iam", Action: action, AccountID: account, Region: region,
			Params: map[string]any{"UserName": "team/alice", "SerialNumber": mfaARN}})
		if !hasPair(res, "iam:"+action, "arn:aws:iam::123456789012:user/team/alice") {
			t.Fatalf("%s named UserName resolution = %v", action, actionResourceStrings(res))
		}
	}
}

func TestIAMMFAEnforcementScopedAllowDenyExplicitDenyAndTagConditions(t *testing.T) {
	r, err := NewResolver(nil)
	if err != nil {
		t.Fatal(err)
	}
	mfa1 := "arn:aws:iam::123456789012:mfa/team/dev1"
	mfa2 := "arn:aws:iam::123456789012:mfa/team/dev2"
	userARN := "arn:aws:iam::123456789012:user/team/alice"
	user := Principal{Kind: PrincipalUser, AccountID: "123456789012", ARN: userARN, UserName: "alice"}

	newFilter := func(policies ...policy.Policy) *Filter {
		source := &staticPolicySource{identity: policy.IdentityPolicies{Identity: policies}}
		f := NewFilter(r)
		f.Policies = source
		reg := NewResourcePolicyRegistry()
		reg.RegisterNamespace("iam", mfaTagLookup{tags: map[string]map[string]string{
			mfa1: {"env": "prod"},
			mfa2: {"env": "dev"},
		}})
		f.ResourcePolicies = reg
		return f
	}

	tagReq := func(serial string, tags map[string]string) Request {
		params := map[string]any{"SerialNumber": serial}
		if tags != nil {
			var list []any
			for k, v := range tags {
				list = append(list, map[string]any{"Key": k, "Value": v})
			}
			params["Tags"] = list
		}
		return Request{Service: "iam", Action: "TagMFADevice", AccountID: "123456789012", Region: "us-east-1", Params: params}
	}

	// Scoped allow on one MFA ARN; a different named ARN is an implicit deny
	// evaluated against that named ARN (not "*").
	scoped := newFilter(allowPolicy(t, policy.PolicyKindInline, "scoped", "iam:TagMFADevice", mfa1))
	if res := scoped.Authorize(context.Background(), FilterInput{Request: tagReq(mfa1, map[string]string{"team": "core"}), Principal: user}); !res.Allowed {
		t.Fatalf("scoped allow denied: %+v", res)
	}
	res := scoped.Authorize(context.Background(), FilterInput{Request: tagReq(mfa2, map[string]string{"team": "core"}), Principal: user})
	if res.Allowed || len(res.Denials) == 0 || res.Denials[0].Resource != mfa2 {
		t.Fatalf("scoped deny on mfa2 = %+v", res)
	}

	// Explicit Deny on the named MFA ARN overrides a wildcard Allow.
	denyDoc := `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":"iam:*","Resource":"*"},
		{"Effect":"Deny","Action":"iam:TagMFADevice","Resource":"` + mfa2 + `"}]}`
	explicit := newFilter(mustParseAuthzPolicy(t, "explicit", denyDoc))
	res = explicit.Authorize(context.Background(), FilterInput{Request: tagReq(mfa2, map[string]string{"team": "core"}), Principal: user})
	if res.Allowed || len(res.Denials) == 0 || !res.Denials[0].Explicit || res.Denials[0].Resource != mfa2 {
		t.Fatalf("explicit deny on named MFA ARN = %+v", res)
	}
	if res := explicit.Authorize(context.Background(), FilterInput{Request: tagReq(mfa1, map[string]string{"team": "core"}), Principal: user}); !res.Allowed {
		t.Fatalf("allow for non-denied MFA ARN denied: %+v", res)
	}

	// aws:ResourceTag condition uses stored MFA device tags.
	resourceTagDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:TagMFADevice","Resource":"` + mfa1 + `",
		"Condition":{"StringEquals":{"aws:ResourceTag/env":"prod"}}}]}`
	condFilter := newFilter(mustParseAuthzPolicy(t, "resource-tag", resourceTagDoc))
	if res := condFilter.Authorize(context.Background(), FilterInput{Request: tagReq(mfa1, map[string]string{"team": "core"}), Principal: user}); !res.Allowed {
		t.Fatalf("aws:ResourceTag allow denied: %+v", res)
	}
	if res := condFilter.Authorize(context.Background(), FilterInput{Request: tagReq(mfa2, nil), Principal: user}); res.Allowed {
		t.Fatalf("aws:ResourceTag mismatch allowed: %+v", res)
	}

	// aws:RequestTag condition uses the request Tags member.
	requestTagDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:TagMFADevice","Resource":"` + mfa1 + `",
		"Condition":{"StringEquals":{"aws:RequestTag/env":"prod"}}}]}`
	reqTagFilter := newFilter(mustParseAuthzPolicy(t, "request-tag", requestTagDoc))
	if res := reqTagFilter.Authorize(context.Background(), FilterInput{Request: tagReq(mfa1, map[string]string{"env": "prod"}), Principal: user}); !res.Allowed {
		t.Fatalf("aws:RequestTag allow denied: %+v", res)
	}
	if res := reqTagFilter.Authorize(context.Background(), FilterInput{Request: tagReq(mfa1, map[string]string{"env": "dev"}), Principal: user}); res.Allowed {
		t.Fatalf("aws:RequestTag mismatch allowed: %+v", res)
	}

	// CreateVirtualMFADevice with tags requires TagMFADevice on the same
	// resolved path-bearing MFA ARN.
	createParams := map[string]any{
		"VirtualMFADeviceName": "dev1", "Path": "/team/",
		"Tags": []any{map[string]any{"Key": "env", "Value": "prod"}},
	}
	createReq := Request{Service: "iam", Action: "CreateVirtualMFADevice", AccountID: "123456789012", Region: "us-east-1", Params: createParams}
	createAllow := newFilter(
		mustParseAuthzPolicy(t, "create", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:CreateVirtualMFADevice","Resource":"`+mfa1+`"}]}`),
		mustParseAuthzPolicy(t, "tag", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:TagMFADevice","Resource":"`+mfa1+`"}]}`),
	)
	if res := createAllow.Authorize(context.Background(), FilterInput{Request: createReq, Principal: user}); !res.Allowed {
		t.Fatalf("scoped create+tag allowed denied: %+v", res)
	}
	createOnly := newFilter(allowPolicy(t, policy.PolicyKindInline, "create-only", "iam:CreateVirtualMFADevice", mfa1))
	if res := createOnly.Authorize(context.Background(), FilterInput{Request: createReq, Principal: user}); res.Allowed || len(res.Denials) == 0 || res.Denials[0].Action != "iam:TagMFADevice" {
		t.Fatalf("create without tag permission = %+v", res)
	}

	// Omitted UserName resolves to the caller IAM user ARN for EnableMFADevice.
	enableReq := Request{Service: "iam", Action: "EnableMFADevice", AccountID: "123456789012", Region: "us-east-1",
		Params: map[string]any{"SerialNumber": mfa1}}
	enableFilter := newFilter(allowPolicy(t, policy.PolicyKindInline, "enable", "iam:EnableMFADevice", userARN))
	if res := enableFilter.Authorize(context.Background(), FilterInput{Request: enableReq, Principal: user}); !res.Allowed {
		t.Fatalf("EnableMFADevice omitted UserName denied: %+v", res)
	}
	wrongUser := user
	wrongUser.ARN = "arn:aws:iam::123456789012:user/team/bob"
	wrongUser.UserName = "bob"
	if res := enableFilter.Authorize(context.Background(), FilterInput{Request: enableReq, Principal: wrongUser}); res.Allowed {
		t.Fatalf("EnableMFADevice for other caller allowed: %+v", res)
	}

	// ListMFADevices omitted UserName resolves to caller user ARN too.
	listReq := Request{Service: "iam", Action: "ListMFADevices", AccountID: "123456789012", Region: "us-east-1"}
	listFilter := newFilter(allowPolicy(t, policy.PolicyKindInline, "list-mfa", "iam:ListMFADevices", userARN))
	if res := listFilter.Authorize(context.Background(), FilterInput{Request: listReq, Principal: user}); !res.Allowed {
		t.Fatalf("ListMFADevices omitted UserName denied: %+v", res)
	}
}
