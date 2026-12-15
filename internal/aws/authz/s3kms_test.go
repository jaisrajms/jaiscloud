package authz

import (
	"context"
	"strings"
	"testing"

	"jaiscloud/internal/aws/authz/policy"
)

type fakeKMSInfoProvider struct {
	infos map[string]KMSKeyInfo
	err   error
}

func (f *fakeKMSInfoProvider) KMSKeyInfo(_ context.Context, _, _, keyRef string) (KMSKeyInfo, error) {
	if f.err != nil {
		return KMSKeyInfo{}, f.err
	}
	if info, ok := f.infos[keyRef]; ok {
		return info, nil
	}
	return KMSKeyInfo{}, nil
}

type fakeS3KMSResolver struct {
	reqs []KMSRequirement
	err  error
}

func (f *fakeS3KMSResolver) S3KMSRequirements(context.Context, Request) ([]KMSRequirement, error) {
	return f.reqs, f.err
}

func kmsTestFilter(t *testing.T, source PolicySource, kms KMSKeyInfoProvider, resolver S3KMSResolver) *Filter {
	t.Helper()
	f := newTestFilter(t, source)
	f.KMSKeys = kms
	f.S3KMS = resolver
	return f
}

func TestFilterS3KMSForwardingAllowDeny(t *testing.T) {
	user := Principal{Kind: PrincipalUser, AccountID: "000000000000", ARN: "arn:aws:iam::000000000000:user/alice", UserName: "alice"}
	keyARN := "arn:aws:kms:us-east-1:000000000000:key/11111111-1111-4111-8111-111111111111"
	identityAllow := policy.IdentityPolicies{Identity: []policy.Policy{
		allowPolicy(t, policy.PolicyKindInline, "s3-and-kms", "s3:PutObject", "*"),
		allowPolicy(t, policy.PolicyKindInline, "kms-gen", "kms:GenerateDataKey", keyARN),
	}}
	kmsInfo := &fakeKMSInfoProvider{infos: map[string]KMSKeyInfo{
		keyARN: {ARN: keyARN, Exists: true, Enabled: true},
	}}
	reqs := &fakeS3KMSResolver{reqs: []KMSRequirement{{
		Action: "kms:GenerateDataKey", KeyRef: keyARN, ObjectARN: "arn:aws:s3:::bucket/key",
	}}}
	req := Request{Service: "s3", Action: "PutObject", Method: "PUT", Path: "/bucket/key", AccountID: "000000000000", Region: "us-east-1"}

	t.Run("identity and default key policy allow", func(t *testing.T) {
		f := kmsTestFilter(t, &staticPolicySource{identity: identityAllow}, kmsInfo, reqs)
		res := f.Authorize(context.Background(), FilterInput{Request: req, Principal: user})
		if !res.Allowed || len(res.Denials) != 0 {
			t.Fatalf("result = %+v", res)
		}
		found := false
		for _, dec := range res.Decisions {
			if dec.Action == "kms:GenerateDataKey" && dec.Resource == keyARN && dec.Allowed {
				found = true
			}
		}
		if !found {
			t.Fatalf("KMS decision not recorded: %+v", res.Decisions)
		}
	})

	t.Run("missing identity KMS allow is denied", func(t *testing.T) {
		src := &staticPolicySource{identity: policy.IdentityPolicies{Identity: []policy.Policy{
			allowPolicy(t, policy.PolicyKindInline, "s3-only", "s3:PutObject", "*"),
		}}}
		f := kmsTestFilter(t, src, kmsInfo, reqs)
		res := f.Authorize(context.Background(), FilterInput{Request: req, Principal: user})
		if res.Allowed || len(res.Denials) == 0 || res.Denials[0].Action != "kms:GenerateDataKey" {
			t.Fatalf("result = %+v", res)
		}
		if !strings.Contains(res.Denials[0].Message, "because no identity-based policy allows the kms:GenerateDataKey action") {
			t.Fatalf("denial message = %q", res.Denials[0].Message)
		}
	})

	t.Run("identity explicit deny wins", func(t *testing.T) {
		deny, err := policy.ParsePolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"kms:GenerateDataKey","Resource":"*"}]}`,
			policy.PolicyIdentity{Kind: policy.PolicyKindInline, Name: "deny-kms"})
		if err != nil {
			t.Fatal(err)
		}
		ident := identityAllow
		ident.Identity = append(append([]policy.Policy(nil), identityAllow.Identity...), deny)
		f := kmsTestFilter(t, &staticPolicySource{identity: ident}, kmsInfo, reqs)
		res := f.Authorize(context.Background(), FilterInput{Request: req, Principal: user})
		if res.Allowed || !res.Denials[0].Explicit || res.Denials[0].Action != "kms:GenerateDataKey" {
			t.Fatalf("result = %+v", res)
		}
	})

	t.Run("key policy explicit deny and restrictive policy", func(t *testing.T) {
		captureLogs(t)
		denyPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"kms:GenerateDataKey","Resource":"*"}]}`
		infoDeny := &fakeKMSInfoProvider{infos: map[string]KMSKeyInfo{
			keyARN: {ARN: keyARN, Exists: true, Enabled: true, Policy: denyPolicy},
		}}
		f := kmsTestFilter(t, &staticPolicySource{identity: identityAllow}, infoDeny, reqs)
		res := f.Authorize(context.Background(), FilterInput{Request: req, Principal: user})
		if res.Allowed || !res.Denials[0].Explicit || res.Denials[0].PolicyType != "resource-based policy" {
			t.Fatalf("key policy deny result = %+v", res)
		}
		// A key policy that only allows another principal must deny even
		// though the caller's identity policy allows the KMS action.
		otherPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:user/bob"},"Action":"kms:*","Resource":"*"}]}`
		infoOther := &fakeKMSInfoProvider{infos: map[string]KMSKeyInfo{
			keyARN: {ARN: keyARN, Exists: true, Enabled: true, Policy: otherPolicy},
		}}
		f = kmsTestFilter(t, &staticPolicySource{identity: identityAllow}, infoOther, reqs)
		res = f.Authorize(context.Background(), FilterInput{Request: req, Principal: user})
		if res.Allowed || len(res.Denials) == 0 || res.Denials[0].Action != "kms:GenerateDataKey" {
			t.Fatalf("restrictive key policy result = %+v", res)
		}
	})

	t.Run("key policy direct grant to caller suffices", func(t *testing.T) {
		directPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:user/alice"},"Action":"kms:GenerateDataKey","Resource":"*"}]}`
		infoDirect := &fakeKMSInfoProvider{infos: map[string]KMSKeyInfo{
			keyARN: {ARN: keyARN, Exists: true, Enabled: true, Policy: directPolicy},
		}}
		src := &staticPolicySource{identity: policy.IdentityPolicies{Identity: []policy.Policy{
			allowPolicy(t, policy.PolicyKindInline, "s3-only", "s3:PutObject", "*"),
		}}}
		f := kmsTestFilter(t, src, infoDirect, reqs)
		res := f.Authorize(context.Background(), FilterInput{Request: req, Principal: user})
		if !res.Allowed {
			t.Fatalf("direct key policy grant denied: %+v", res)
		}
	})

	t.Run("key policy condition keys aws service and encryption context", func(t *testing.T) {
		condPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"kms:GenerateDataKey","Resource":"*","Condition":{"StringEquals":{"aws:ViaAWSService":"true","kms:ViaService":"s3.us-east-1.amazonaws.com","kms:EncryptionContext:aws:s3:arn":"arn:aws:s3:::bucket/key","aws:s3:arn":"arn:aws:s3:::bucket/key"}}}]}`
		infoCond := &fakeKMSInfoProvider{infos: map[string]KMSKeyInfo{
			keyARN: {ARN: keyARN, Exists: true, Enabled: true, Policy: condPolicy},
		}}
		f := kmsTestFilter(t, &staticPolicySource{identity: identityAllow}, infoCond, reqs)
		res := f.Authorize(context.Background(), FilterInput{Request: req, Principal: user})
		if !res.Allowed {
			t.Fatalf("matching KMS conditions denied: %+v", res)
		}
		wrong := &fakeS3KMSResolver{reqs: []KMSRequirement{{
			Action: "kms:GenerateDataKey", KeyRef: keyARN, ObjectARN: "arn:aws:s3:::bucket/other",
		}}}
		f = kmsTestFilter(t, &staticPolicySource{identity: identityAllow}, infoCond, wrong)
		res = f.Authorize(context.Background(), FilterInput{Request: req, Principal: user})
		if res.Allowed {
			t.Fatalf("wrong encryption context allowed: %+v", res)
		}
	})

	t.Run("missing and disabled key errors", func(t *testing.T) {
		missing := &fakeKMSInfoProvider{infos: map[string]KMSKeyInfo{}}
		f := kmsTestFilter(t, &staticPolicySource{identity: identityAllow}, missing, reqs)
		res := f.Authorize(context.Background(), FilterInput{Request: req, Principal: user})
		if res.Allowed || res.ForwardedError == nil || res.ForwardedError.Code != "KMS.NotFoundException" || res.ForwardedError.Status != 400 {
			t.Fatalf("missing key result = %+v", res)
		}
		disabled := &fakeKMSInfoProvider{infos: map[string]KMSKeyInfo{
			keyARN: {ARN: keyARN, Exists: true, Enabled: false},
		}}
		f = kmsTestFilter(t, &staticPolicySource{identity: identityAllow}, disabled, reqs)
		res = f.Authorize(context.Background(), FilterInput{Request: req, Principal: user})
		if res.Allowed || res.ForwardedError == nil || res.ForwardedError.Code != "KMS.DisabledException" {
			t.Fatalf("disabled key result = %+v", res)
		}
	})

	t.Run("soft mode allows KMS denial and logs", func(t *testing.T) {
		src := &staticPolicySource{identity: policy.IdentityPolicies{Identity: []policy.Policy{
			allowPolicy(t, policy.PolicyKindInline, "s3-only", "s3:PutObject", "*"),
		}}}
		f := kmsTestFilter(t, src, kmsInfo, reqs)
		f.SoftMode = true
		logs := captureLogs(t)
		res := f.Authorize(context.Background(), FilterInput{Request: req, Principal: user, RequestID: "kms-soft"})
		if !res.Allowed || !res.SoftDenied {
			t.Fatalf("soft KMS result = %+v", res)
		}
		if !strings.Contains(logs.String(), "kms:GenerateDataKey") || !strings.Contains(logs.String(), "kms-soft") {
			t.Fatalf("soft KMS log = %s", logs.String())
		}
	})
}

func TestFilterCheckActionReturnedOnlyPermission(t *testing.T) {
	user := Principal{Kind: PrincipalUser, AccountID: "000000000000", ARN: "arn:aws:iam::000000000000:user/alice", UserName: "alice"}
	source := &staticPolicySource{identity: policy.IdentityPolicies{Identity: []policy.Policy{
		allowPolicy(t, policy.PolicyKindInline, "read", "s3:GetObject", "arn:aws:s3:::bucket/key"),
	}}}
	f := newTestFilter(t, source)
	req := Request{Service: "s3", Action: "GetObject", Method: "GET", Path: "/bucket/key", AccountID: "000000000000", Region: "us-east-1"}
	input := FilterInput{Request: req, Principal: user}
	if f.CheckAction(context.Background(), input, "s3:GetObject", "arn:aws:s3:::bucket/key") != true {
		t.Fatal("allowed GetObject check returned false")
	}
	if f.CheckAction(context.Background(), input, "s3:GetObjectRetention", "arn:aws:s3:::bucket/key") {
		t.Fatal("get retention should be false")
	}
	root := Principal{Kind: PrincipalRoot, AccountID: "000000000000", ARN: "arn:aws:iam::000000000000:root"}
	if !f.CheckAction(context.Background(), FilterInput{Request: req, Principal: root}, "s3:GetObjectRetention", "arn:aws:s3:::bucket/key") {
		t.Fatal("root CheckAction should allow")
	}
}

func TestFilterS3KMSPendingDeletionUsageAndPolicySemantics(t *testing.T) {
	user := Principal{Kind: PrincipalUser, AccountID: "000000000000", ARN: "arn:aws:iam::000000000000:user/alice", UserName: "alice"}
	keyARN := "arn:aws:kms:us-east-1:000000000000:key/11111111-1111-4111-8111-111111111111"
	identity := policy.IdentityPolicies{Identity: []policy.Policy{
		allowPolicy(t, policy.PolicyKindInline, "s3", "s3:PutObject", "*"),
		allowPolicy(t, policy.PolicyKindInline, "kms", "kms:GenerateDataKey", keyARN),
	}}
	req := Request{Service: "s3", Action: "PutObject", Method: "PUT", Path: "/bucket/key", AccountID: "000000000000", Region: "us-east-1"}
	reqs := &fakeS3KMSResolver{reqs: []KMSRequirement{{Action: "kms:GenerateDataKey", KeyRef: keyARN, ObjectARN: "arn:aws:s3:::bucket/key"}}}

	t.Run("pending deletion maps to KMSInvalidStateException", func(t *testing.T) {
		info := &fakeKMSInfoProvider{infos: map[string]KMSKeyInfo{
			keyARN: {ARN: keyARN, Exists: true, Enabled: false, PendingDeletion: true, KeyUsage: "ENCRYPT_DECRYPT", KeySpec: "SYMMETRIC_DEFAULT"},
		}}
		f := kmsTestFilter(t, &staticPolicySource{identity: identity}, info, reqs)
		res := f.Authorize(context.Background(), FilterInput{Request: req, Principal: user})
		if res.ForwardedError == nil || res.ForwardedError.Code != "KMS.KMSInvalidStateException" || res.ForwardedError.Status != 400 {
			t.Fatalf("pending deletion result = %+v", res)
		}
	})

	t.Run("invalid key usage and asymmetric or HMAC specs rejected", func(t *testing.T) {
		cases := []KMSKeyInfo{
			{ARN: keyARN, Exists: true, Enabled: true, KeyUsage: "SIGN_VERIFY", KeySpec: "RSA_2048"},
			{ARN: keyARN, Exists: true, Enabled: true, KeyUsage: "GENERATE_VERIFY_MAC", KeySpec: "HMAC_256"},
			{ARN: keyARN, Exists: true, Enabled: true, KeyUsage: "ENCRYPT_DECRYPT", KeySpec: "RSA_2048"},
		}
		for _, info := range cases {
			provider := &fakeKMSInfoProvider{infos: map[string]KMSKeyInfo{keyARN: info}}
			f := kmsTestFilter(t, &staticPolicySource{identity: identity}, provider, reqs)
			res := f.Authorize(context.Background(), FilterInput{Request: req, Principal: user})
			if res.ForwardedError == nil || res.ForwardedError.Code != "KMSInvalidKeyUsage" || res.ForwardedError.Status != 400 {
				t.Fatalf("invalid key %+v result = %+v", info, res)
			}
		}
	})

	t.Run("empty key policy delegates account root and denies cross-account", func(t *testing.T) {
		crossKey := "arn:aws:kms:us-east-1:111111111111:key/22222222-2222-4222-8222-222222222222"
		info := &fakeKMSInfoProvider{infos: map[string]KMSKeyInfo{
			crossKey: {ARN: crossKey, Exists: true, Enabled: true, KeyUsage: "ENCRYPT_DECRYPT", KeySpec: "SYMMETRIC_DEFAULT"},
		}}
		crossReqs := &fakeS3KMSResolver{reqs: []KMSRequirement{{Action: "kms:GenerateDataKey", KeyRef: crossKey, ObjectARN: "arn:aws:s3:::bucket/key", AccountID: "111111111111", Region: "us-east-1"}}}
		crossIdentity := policy.IdentityPolicies{Identity: []policy.Policy{
			allowPolicy(t, policy.PolicyKindInline, "s3", "s3:PutObject", "*"),
			allowPolicy(t, policy.PolicyKindInline, "kms", "kms:GenerateDataKey", crossKey),
		}}
		f := kmsTestFilter(t, &staticPolicySource{identity: crossIdentity}, info, crossReqs)
		res := f.Authorize(context.Background(), FilterInput{Request: req, Principal: user})
		if res.Allowed || len(res.Denials) == 0 {
			t.Fatalf("cross-account default key policy should deny: %+v", res)
		}
		d := res.Denials[0]
		if d.PolicyType != "resource-based policy" || !strings.Contains(d.Message, "because no resource-based policy allows the kms:GenerateDataKey action") {
			t.Fatalf("key policy implicit deny attribution = %+v", d)
		}
	})

	t.Run("conditional wildcard key policy is evaluated with delegation", func(t *testing.T) {
		condPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"kms:GenerateDataKey","Resource":"*","Condition":{"StringEquals":{"kms:ViaService":"s3.us-east-1.amazonaws.com"}}}]}`
		info := &fakeKMSInfoProvider{infos: map[string]KMSKeyInfo{
			keyARN: {ARN: keyARN, Exists: true, Enabled: true, Policy: condPolicy, KeyUsage: "ENCRYPT_DECRYPT", KeySpec: "SYMMETRIC_DEFAULT"},
		}}
		f := kmsTestFilter(t, &staticPolicySource{identity: identity}, info, reqs)
		if res := f.Authorize(context.Background(), FilterInput{Request: req, Principal: user}); !res.Allowed {
			t.Fatalf("matching conditional wildcard key policy denied: %+v", res)
		}
		noIdentity := &staticPolicySource{identity: policy.IdentityPolicies{Identity: []policy.Policy{
			allowPolicy(t, policy.PolicyKindInline, "s3", "s3:PutObject", "*"),
		}}}
		f = kmsTestFilter(t, noIdentity, info, reqs)
		if res := f.Authorize(context.Background(), FilterInput{Request: req, Principal: user}); res.Allowed || len(res.Denials) == 0 || res.Denials[0].PolicyType != "identity-based policy" {
			t.Fatalf("conditional wildcard without identity allow = %+v", res)
		}
		// A mismatched condition denies even with identity allow.
		otherRegion := Request{Service: "s3", Action: "PutObject", Method: "PUT", Path: "/bucket/key", AccountID: "000000000000", Region: "eu-west-1"}
		otherReqs := &fakeS3KMSResolver{reqs: []KMSRequirement{{Action: "kms:GenerateDataKey", KeyRef: keyARN, ObjectARN: "arn:aws:s3:::bucket/key", Region: "eu-west-1"}}}
		f = kmsTestFilter(t, &staticPolicySource{identity: identity}, info, otherReqs)
		if res := f.Authorize(context.Background(), FilterInput{Request: otherRegion, Principal: user}); res.Allowed || len(res.Denials) == 0 || res.Denials[0].PolicyType != "resource-based policy" {
			t.Fatalf("mismatched key policy condition = %+v", res)
		}
	})

	t.Run("ViaService uses requirement region and partition suffix", func(t *testing.T) {
		condPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"kms:GenerateDataKey","Resource":"*","Condition":{"StringEquals":{"kms:ViaService":"s3.eu-west-1.amazonaws.com.cn"}}}]}`
		info := &fakeKMSInfoProvider{infos: map[string]KMSKeyInfo{
			keyARN: {ARN: keyARN, Exists: true, Enabled: true, Policy: condPolicy, KeyUsage: "ENCRYPT_DECRYPT", KeySpec: "SYMMETRIC_DEFAULT"},
		}}
		cnReq := Request{Service: "s3", Action: "PutObject", Method: "PUT", Path: "/bucket/key", AccountID: "000000000000", Region: "us-east-1", Partition: "aws-cn"}
		cnReqs := &fakeS3KMSResolver{reqs: []KMSRequirement{{Action: "kms:GenerateDataKey", KeyRef: keyARN, ObjectARN: "arn:aws:s3:::bucket/key", Region: "eu-west-1"}}}
		f := kmsTestFilter(t, &staticPolicySource{identity: identity}, info, cnReqs)
		if res := f.Authorize(context.Background(), FilterInput{Request: cnReq, Principal: user}); !res.Allowed {
			t.Fatalf("partition/requirement region ViaService mismatch: %+v", res)
		}
		// Without an explicit partition, derive it from the requirement region.
		derivedReq := Request{Service: "s3", Action: "PutObject", Method: "PUT", Path: "/bucket/key", AccountID: "000000000000", Region: "us-east-1"}
		cnReqs.reqs[0].Region = "cn-north-1"
		cnPolicy := strings.Replace(condPolicy, "s3.eu-west-1.amazonaws.com.cn", "s3.cn-north-1.amazonaws.com.cn", 1)
		cnInfo := &fakeKMSInfoProvider{infos: map[string]KMSKeyInfo{
			keyARN: {ARN: keyARN, Exists: true, Enabled: true, Policy: cnPolicy, KeyUsage: "ENCRYPT_DECRYPT", KeySpec: "SYMMETRIC_DEFAULT"},
		}}
		f = kmsTestFilter(t, &staticPolicySource{identity: identity}, cnInfo, cnReqs)
		if res := f.Authorize(context.Background(), FilterInput{Request: derivedReq, Principal: user}); !res.Allowed {
			t.Fatalf("derived partition ViaService mismatch: %+v", res)
		}
	})
}

type fakeS3KMSTagProvider struct {
	tags map[string]string
	err  error
}

func (f *fakeS3KMSTagProvider) PoliciesFor(context.Context, policy.Request) ([]policy.Policy, error) {
	return nil, nil
}

func (f *fakeS3KMSTagProvider) TagsFor(context.Context, string, string) (map[string]string, error) {
	return f.tags, f.err
}

func TestFilterS3KMSForwardedKeyResourceTagConditions(t *testing.T) {
	user := Principal{Kind: PrincipalUser, AccountID: "000000000000", ARN: "arn:aws:iam::000000000000:user/alice", UserName: "alice"}
	keyARN := "arn:aws:kms:us-east-1:000000000000:key/11111111-1111-4111-8111-111111111111"
	identityAllow := policy.IdentityPolicies{Identity: []policy.Policy{
		allowPolicy(t, policy.PolicyKindInline, "s3-and-kms", "s3:PutObject", "*"),
		allowPolicy(t, policy.PolicyKindInline, "kms-gen", "kms:GenerateDataKey", keyARN),
	}}
	reqs := &fakeS3KMSResolver{reqs: []KMSRequirement{{
		Action: "kms:GenerateDataKey", KeyRef: keyARN, ObjectARN: "arn:aws:s3:::bucket/key",
	}}}
	req := Request{Service: "s3", Action: "PutObject", Method: "PUT", Path: "/bucket/key", AccountID: "000000000000", Region: "us-east-1"}

	allowPolicyDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"kms:GenerateDataKey","Resource":"*","Condition":{"StringEquals":{"aws:ResourceTag/env":"prod"}}}]}`
	infoAllow := &fakeKMSInfoProvider{infos: map[string]KMSKeyInfo{
		keyARN: {ARN: keyARN, Exists: true, Enabled: true, Policy: allowPolicyDoc, KeyUsage: "ENCRYPT_DECRYPT", KeySpec: "SYMMETRIC_DEFAULT"},
	}}
	f := kmsTestFilter(t, &staticPolicySource{identity: identityAllow}, infoAllow, reqs)
	f.ResourcePolicies = &fakeS3KMSTagProvider{tags: map[string]string{"env": "prod"}}
	if res := f.Authorize(context.Background(), FilterInput{Request: req, Principal: user}); !res.Allowed {
		t.Fatalf("matching KMS key tag allow denied: %+v", res)
	}
	f.ResourcePolicies = &fakeS3KMSTagProvider{tags: map[string]string{"env": "dev"}}
	if res := f.Authorize(context.Background(), FilterInput{Request: req, Principal: user}); res.Allowed {
		t.Fatalf("mismatched KMS key tag allow permitted: %+v", res)
	}

	denyPolicyDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"kms:GenerateDataKey","Resource":"*"},{"Effect":"Deny","Principal":"*","Action":"kms:GenerateDataKey","Resource":"*","Condition":{"StringEquals":{"aws:ResourceTag/env":"blocked"}}}]}`
	infoDeny := &fakeKMSInfoProvider{infos: map[string]KMSKeyInfo{
		keyARN: {ARN: keyARN, Exists: true, Enabled: true, Policy: denyPolicyDoc, KeyUsage: "ENCRYPT_DECRYPT", KeySpec: "SYMMETRIC_DEFAULT"},
	}}
	f = kmsTestFilter(t, &staticPolicySource{identity: identityAllow}, infoDeny, reqs)
	f.ResourcePolicies = &fakeS3KMSTagProvider{tags: map[string]string{"env": "blocked"}}
	res := f.Authorize(context.Background(), FilterInput{Request: req, Principal: user})
	if res.Allowed || len(res.Denials) == 0 || !res.Denials[0].Explicit {
		t.Fatalf("tag-conditioned KMS key deny not enforced: %+v", res)
	}
	f.ResourcePolicies = &fakeS3KMSTagProvider{tags: map[string]string{"env": "prod"}}
	if res := f.Authorize(context.Background(), FilterInput{Request: req, Principal: user}); !res.Allowed {
		t.Fatalf("non-matching KMS key tag deny blocked request: %+v", res)
	}
}
