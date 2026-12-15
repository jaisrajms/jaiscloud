package key

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"strings"
	"testing"

	"jaiscloud/internal/aws/authz/policy"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
)

func kmsTestNR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service: "kms", AccountID: "123456789012", Region: "us-east-1",
		Clock: clock.RealClock{}, Params: params,
		ResourceID: func(_ string, name string) string {
			return "arn:aws:kms:us-east-1:123456789012:key/" + name
		},
	}
}

func newReviewKeyProvider(t *testing.T) *KeyProvider {
	t.Helper()
	dek, err := Generate32()
	if err != nil {
		t.Fatal(err)
	}
	return New(NewMemoryKeyStore(), nil, dek)
}

func createReviewKey(t *testing.T, p *KeyProvider, policyDoc string) (string, string) {
	t.Helper()
	params := map[string]any{}
	if policyDoc != "" {
		params["Policy"] = policyDoc
	}
	resp, err := p.CreateKey(context.Background(), kmsTestNR(params))
	if err != nil {
		t.Fatal(err)
	}
	meta := resp.Data["KeyMetadata"].(map[string]any)
	return meta["KeyId"].(string), meta["Arn"].(string)
}

func allowRootPolicy(action string) string {
	return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"` + action + `","Resource":"*"}]}`
}

func TestKMSDefaultPolicyDelegationWildcardAndGrants(t *testing.T) {
	p := newReviewKeyProvider(t)
	ctx := context.Background()
	keyID, keyARN := createReviewKey(t, p, "")
	user := policy.PrincipalContext{
		Type: policy.PrincipalTypeUser, AccountID: "123456789012",
		ARN: "arn:aws:iam::123456789012:user/alice",
	}
	identityAllow := func(action, resource string) policy.Policy {
		pol, err := policy.ParsePolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"`+action+`","Resource":"`+resource+`"}]}`,
			policy.PolicyIdentity{Kind: policy.PolicyKindInline, Name: "allow"})
		if err != nil {
			t.Fatal(err)
		}
		return pol
	}
	evaluate := func(req policy.Request, pols []policy.Policy, identity []policy.Policy) policy.Decision {
		req.RequireResourceAllow = true
		if req.ResourceOwnerAccount == "" {
			req.ResourceOwnerAccount = "123456789012"
		}
		return (&policy.Evaluator{}).Evaluate(policy.EvaluationInput{
			Request:          req,
			Identity:         policy.IdentityPolicies{Identity: identity},
			ResourcePolicies: pols,
		})
	}

	// The default key policy is always generated as an account-root policy; the
	// root delegation still requires an identity-policy allow.
	pols, err := p.PoliciesFor(ctx, policy.Request{Action: "kms:Encrypt", Resource: keyARN})
	if err != nil {
		t.Fatalf("PoliciesFor: %v", err)
	}
	if len(pols) != 1 || pols[0].Identity.Name != "KeyPolicy" {
		t.Fatalf("default key policies = %+v", pols)
	}
	if !strings.Contains(pols[0].Raw, "arn:aws:iam::123456789012:root") {
		t.Fatalf("default policy missing account root: %s", pols[0].Raw)
	}
	baseReq := policy.Request{Action: "kms:Encrypt", Resource: keyARN, Principal: user, Params: map[string]any{"KeyId": keyID}}
	if dec := evaluate(baseReq, pols, nil); dec.Allowed || !strings.Contains(dec.Reason, "identity-based or resource-based") {
		t.Fatalf("account delegation without identity should deny: %+v", dec)
	}
	if dec := evaluate(baseReq, pols, []policy.Policy{identityAllow("kms:Encrypt", keyARN)}); !dec.Allowed {
		t.Fatalf("account delegation with identity allow should allow: %+v", dec)
	}

	// An explicit wildcard Principal grants directly in same-account evaluation.
	_, err = p.PutKeyPolicy(ctx, kmsTestNR(map[string]any{
		"KeyId": keyID, "PolicyName": "default",
		"Policy": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"kms:Encrypt","Resource":"*"}]}`,
	}))
	if err != nil {
		t.Fatal(err)
	}
	pols, err = p.PoliciesFor(ctx, policy.Request{Action: "kms:Encrypt", Resource: keyARN})
	if err != nil {
		t.Fatal(err)
	}
	if dec := evaluate(baseReq, pols, nil); !dec.Allowed {
		t.Fatalf("wildcard key policy should grant same-account caller directly: %+v", dec)
	}

	// A direct grant to a user ARN grants directly; an account/root grantee is
	// account delegation and still needs an identity allow.
	_, err = p.PutKeyPolicy(ctx, kmsTestNR(map[string]any{
		"KeyId": keyID, "PolicyName": "default", "Policy": allowRootPolicy("kms:Decrypt"),
	}))
	if err != nil {
		t.Fatal(err)
	}
	aliceARN := "arn:aws:iam::123456789012:user/alice"
	if _, err := p.CreateGrant(ctx, kmsTestNR(map[string]any{
		"KeyId": keyID, "GranteePrincipal": aliceARN, "Operations": []any{"Encrypt"},
	})); err != nil {
		t.Fatal(err)
	}
	pols, err = p.PoliciesFor(ctx, policy.Request{Action: "kms:Encrypt", Resource: keyARN, Params: map[string]any{}})
	if err != nil {
		t.Fatal(err)
	}
	if dec := evaluate(baseReq, pols, nil); !dec.Allowed {
		t.Fatalf("direct user grant should allow without identity policy: %+v", dec)
	}

	// Account grant: create in a fresh key so the direct grant does not apply.
	key2ID, key2ARN := createReviewKey(t, p, "")
	req2 := baseReq
	req2.Resource = key2ARN
	req2.Params = map[string]any{"KeyId": key2ID}
	if _, err := p.PutKeyPolicy(ctx, kmsTestNR(map[string]any{
		"KeyId": key2ID, "PolicyName": "default", "Policy": allowRootPolicy("kms:Decrypt"),
	})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.CreateGrant(ctx, kmsTestNR(map[string]any{
		"KeyId": key2ID, "GranteePrincipal": "123456789012", "Operations": []any{"Encrypt"},
	})); err != nil {
		t.Fatal(err)
	}
	pols, err = p.PoliciesFor(ctx, policy.Request{Action: "kms:Encrypt", Resource: key2ARN, Params: map[string]any{}})
	if err != nil {
		t.Fatal(err)
	}
	sawAccountGrant := false
	for _, pol := range pols {
		if strings.HasPrefix(pol.Identity.Name, "GrantAccount:") {
			sawAccountGrant = true
		}
	}
	if !sawAccountGrant {
		t.Fatalf("account grant not distinguished from direct Grant: %+v", pols)
	}
	if dec := evaluate(req2, pols, nil); dec.Allowed {
		t.Fatalf("account grant without identity allow should deny: %+v", dec)
	}
	if dec := evaluate(req2, pols, []policy.Policy{identityAllow("kms:Encrypt", key2ARN)}); !dec.Allowed {
		t.Fatalf("account grant with identity allow should allow: %+v", dec)
	}

	// Cross-account evaluation requires both an identity allow and a key policy
	// / grant naming the caller.
	crossUser := policy.PrincipalContext{
		Type: policy.PrincipalTypeUser, AccountID: "111111111111",
		ARN: "arn:aws:iam::111111111111:user/bob",
	}
	key3ID, key3ARN := createReviewKey(t, p, "")
	if _, err := p.PutKeyPolicy(ctx, kmsTestNR(map[string]any{
		"KeyId": key3ID, "PolicyName": "default",
		"Policy": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::111111111111:user/bob"},"Action":"kms:Encrypt","Resource":"*"}]}`,
	})); err != nil {
		t.Fatal(err)
	}
	crossReq := policy.Request{
		Action: "kms:Encrypt", Resource: key3ARN, Principal: crossUser,
		Params: map[string]any{"KeyId": key3ID},
	}
	pols, err = p.PoliciesFor(ctx, crossReq)
	if err != nil {
		t.Fatal(err)
	}
	if dec := evaluate(crossReq, pols, nil); dec.Allowed {
		t.Fatalf("cross-account without identity allow should deny: %+v", dec)
	}
	if dec := evaluate(crossReq, pols, []policy.Policy{identityAllow("kms:Encrypt", key3ARN)}); !dec.Allowed {
		t.Fatalf("cross-account with both allows should allow: %+v", dec)
	}
	// Identity allow alone is insufficient when the key policy names someone else.
	if _, err := p.PutKeyPolicy(ctx, kmsTestNR(map[string]any{
		"KeyId": key3ID, "PolicyName": "default",
		"Policy": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::111111111111:user/other"},"Action":"kms:Encrypt","Resource":"*"}]}`,
	})); err != nil {
		t.Fatal(err)
	}
	pols, err = p.PoliciesFor(ctx, crossReq)
	if err != nil {
		t.Fatal(err)
	}
	if dec := evaluate(crossReq, pols, []policy.Policy{identityAllow("kms:Encrypt", key3ARN)}); dec.Allowed {
		t.Fatalf("cross-account without key policy allow should deny: %+v", dec)
	}
}

func TestLegacyKeyPolicyParity(t *testing.T) {
	caller := "arn:aws:iam::123456789012:root"
	if !evalKeyPolicy("", caller, "kms:Encrypt") {
		t.Fatal("empty policy should remain permissive in legacy mode")
	}
	if !evalKeyPolicy("{not json", caller, "kms:Encrypt") {
		t.Fatal("malformed policy should remain permissive in legacy mode")
	}
	if !evalKeyPolicy(`{"Version":"2012-10-17","Statement":[]}`, caller, "kms:Encrypt") {
		t.Fatal("empty statement list should remain permissive in legacy mode")
	}
	if !evalKeyPolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"kms:Decrypt"}]}`, caller, "kms:Encrypt") {
		t.Fatal("non-matching deny should allow")
	}
	if evalKeyPolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"kms:Encrypt"}]}`, caller, "kms:Encrypt") {
		t.Fatal("matching deny must deny")
	}
	if evalKeyPolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:user/alice"},"Action":"kms:Encrypt"}]}`, caller, "kms:Encrypt") {
		t.Fatal("allow naming another principal must deny")
	}
	// Legacy mode ignores Resource and Condition but still matches Principal/Action.
	if !evalKeyPolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"kms:*","Resource":"arn:aws:kms:us-east-1:123456789012:key/other","Condition":{"StringEquals":{"kms:ViaService":"nope"}}}]}`, caller, "kms:Encrypt") {
		t.Fatal("legacy mode should ignore Resource and Condition")
	}
}

func TestKMSReEncryptStatesActionsAndDataKeyWithoutPlaintext(t *testing.T) {
	p := newReviewKeyProvider(t)
	ctx := context.Background()
	srcID, _ := createReviewKey(t, p, "")
	dstID, _ := createReviewKey(t, p, "")
	plaintext := base64.StdEncoding.EncodeToString([]byte("reencrypt-me"))
	enc, err := p.Encrypt(ctx, kmsTestNR(map[string]any{"KeyId": srcID, "Plaintext": plaintext}))
	if err != nil {
		t.Fatal(err)
	}
	ct := enc.Data["CiphertextBlob"].(string)
	reencrypt := func() (*model.ProviderResponse, error) {
		return p.ReEncrypt(ctx, kmsTestNR(map[string]any{"CiphertextBlob": ct, "DestinationKeyId": dstID}))
	}
	if _, err := reencrypt(); err != nil {
		t.Fatalf("ReEncrypt: %v", err)
	}

	// Pending-deletion and disabled states are rejected for both source and
	// destination keys.
	if _, err := p.DisableKey(ctx, kmsTestNR(map[string]any{"KeyId": srcID})); err != nil {
		t.Fatal(err)
	}
	if _, err := reencrypt(); err == nil || !strings.Contains(err.Error(), "DisabledException") {
		t.Fatalf("disabled source ReEncrypt err = %v", err)
	}
	if _, err := p.EnableKey(ctx, kmsTestNR(map[string]any{"KeyId": srcID})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.DisableKey(ctx, kmsTestNR(map[string]any{"KeyId": dstID})); err != nil {
		t.Fatal(err)
	}
	if _, err := reencrypt(); err == nil || !strings.Contains(err.Error(), "DisabledException") {
		t.Fatalf("disabled destination ReEncrypt err = %v", err)
	}
	if _, err := p.EnableKey(ctx, kmsTestNR(map[string]any{"KeyId": dstID})); err != nil {
		t.Fatal(err)
	}

	// ReEncrypt checks kms:ReEncryptFrom on the source and kms:ReEncryptTo on the
	// destination through the legacy key-policy path.
	if _, err := p.PutKeyPolicy(ctx, kmsTestNR(map[string]any{
		"KeyId": srcID, "PolicyName": "default", "Policy": allowRootPolicy("kms:Encrypt"),
	})); err != nil {
		t.Fatal(err)
	}
	if _, err := reencrypt(); err == nil || !strings.Contains(err.Error(), "kms:ReEncryptFrom") {
		t.Fatalf("source action mismatch err = %v", err)
	}
	if _, err := p.PutKeyPolicy(ctx, kmsTestNR(map[string]any{
		"KeyId": srcID, "PolicyName": "default", "Policy": allowRootPolicy("kms:ReEncryptFrom"),
	})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.PutKeyPolicy(ctx, kmsTestNR(map[string]any{
		"KeyId": dstID, "PolicyName": "default", "Policy": allowRootPolicy("kms:ReEncryptFrom"),
	})); err != nil {
		t.Fatal(err)
	}
	if _, err := reencrypt(); err == nil || !strings.Contains(err.Error(), "kms:ReEncryptTo") {
		t.Fatalf("destination action mismatch err = %v", err)
	}
	if _, err := p.PutKeyPolicy(ctx, kmsTestNR(map[string]any{
		"KeyId": dstID, "PolicyName": "default",
		"Policy": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":["kms:ReEncryptTo","kms:Decrypt"],"Resource":"*"}]}`,
	})); err != nil {
		t.Fatal(err)
	}
	resp, err := reencrypt()
	if err != nil {
		t.Fatalf("ReEncrypt with explicit actions: %v", err)
	}
	dec, err := p.Decrypt(ctx, kmsTestNR(map[string]any{"CiphertextBlob": resp.Data["CiphertextBlob"]}))
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := base64.StdEncoding.DecodeString(dec.Data["Plaintext"].(string)); string(got) != "reencrypt-me" {
		t.Fatalf("decrypted reencrypt plaintext = %q", got)
	}

	// Pending deletion on source/destination.
	srcPendingID, _ := createReviewKey(t, p, "")
	dstPendingID, _ := createReviewKey(t, p, "")
	enc, err = p.Encrypt(ctx, kmsTestNR(map[string]any{"KeyId": srcPendingID, "Plaintext": plaintext}))
	if err != nil {
		t.Fatal(err)
	}
	ct = enc.Data["CiphertextBlob"].(string)
	if _, err := p.ScheduleKeyDeletion(ctx, kmsTestNR(map[string]any{"KeyId": srcPendingID, "PendingWindowInDays": 7})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.ReEncrypt(ctx, kmsTestNR(map[string]any{"CiphertextBlob": ct, "DestinationKeyId": dstPendingID})); err == nil || !strings.Contains(err.Error(), "KMSInvalidStateException") {
		t.Fatalf("pending-deletion source ReEncrypt err = %v", err)
	}
	srcActiveID, _ := createReviewKey(t, p, "")
	enc, err = p.Encrypt(ctx, kmsTestNR(map[string]any{"KeyId": srcActiveID, "Plaintext": plaintext}))
	if err != nil {
		t.Fatal(err)
	}
	ct = enc.Data["CiphertextBlob"].(string)
	if _, err := p.ScheduleKeyDeletion(ctx, kmsTestNR(map[string]any{"KeyId": dstPendingID, "PendingWindowInDays": 7})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.ReEncrypt(ctx, kmsTestNR(map[string]any{"CiphertextBlob": ct, "DestinationKeyId": dstPendingID})); err == nil || !strings.Contains(err.Error(), "KMSInvalidStateException") {
		t.Fatalf("pending-deletion destination ReEncrypt err = %v", err)
	}

	// GenerateDataKeyWithoutPlaintext checks its own action, not
	// kms:GenerateDataKey.
	gdkID, _ := createReviewKey(t, p, allowRootPolicy("kms:GenerateDataKey"))
	if _, err := p.GenerateDataKeyWithoutPlaintext(ctx, kmsTestNR(map[string]any{"KeyId": gdkID, "KeySpec": "AES_256"})); err == nil || !strings.Contains(err.Error(), "kms:GenerateDataKeyWithoutPlaintext") {
		t.Fatalf("GenerateDataKeyWithoutPlaintext action mismatch err = %v", err)
	}
	if _, err := p.PutKeyPolicy(ctx, kmsTestNR(map[string]any{
		"KeyId": gdkID, "PolicyName": "default", "Policy": allowRootPolicy("kms:GenerateDataKeyWithoutPlaintext"),
	})); err != nil {
		t.Fatal(err)
	}
	gdk, err := p.GenerateDataKeyWithoutPlaintext(ctx, kmsTestNR(map[string]any{"KeyId": gdkID, "KeySpec": "AES_256"}))
	if err != nil {
		t.Fatalf("GenerateDataKeyWithoutPlaintext: %v", err)
	}
	if _, has := gdk.Data["Plaintext"]; has {
		t.Fatal("GenerateDataKeyWithoutPlaintext returned Plaintext")
	}
}

func TestKMSCiphertextAndGrantConditionsResolveAliases(t *testing.T) {
	p := newReviewKeyProvider(t)
	ctx := context.Background()
	keyID, keyARN := createReviewKey(t, p, "")
	if _, err := p.CreateAlias(ctx, kmsTestNR(map[string]any{"AliasName": "alias/app", "TargetKeyId": keyID})); err != nil {
		t.Fatal(err)
	}
	if _, err := p.CreateGrant(ctx, kmsTestNR(map[string]any{
		"KeyId": keyID, "GranteePrincipal": "arn:aws:iam::123456789012:user/bob",
		"Operations": []any{"Encrypt", "Decrypt"},
		"Constraints": map[string]any{
			"EncryptionContextEquals": map[string]any{"env": "prod"},
		},
	})); err != nil {
		t.Fatal(err)
	}
	// Alias resolves to the key; conditions grant on matching encryption
	// context and deny on mismatched context.
	pols, err := p.PoliciesFor(ctx, policy.Request{
		Action: "kms:Encrypt", Resource: keyARN,
		Params: map[string]any{"EncryptionContext": map[string]any{"env": "prod"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	user := policy.PrincipalContext{Type: policy.PrincipalTypeUser, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/bob"}
	baseReq := policy.Request{
		Action: "kms:Encrypt", Resource: keyARN, Principal: user,
		RequireResourceAllow: true,
		ResourceOwnerAccount: "123456789012",
		Params:               map[string]any{"EncryptionContext": map[string]any{"env": "prod"}},
	}
	if dec := (&policy.Evaluator{}).Evaluate(policy.EvaluationInput{Request: baseReq, ResourcePolicies: pols}); !dec.Allowed {
		t.Fatalf("matching grant condition denied: %+v", dec)
	}
	baseReq.Params = map[string]any{"EncryptionContext": map[string]any{"env": "dev"}}
	pols, err = p.PoliciesFor(ctx, policy.Request{Action: "kms:Encrypt", Resource: keyARN, Params: baseReq.Params})
	if err != nil {
		t.Fatal(err)
	}
	if dec := (&policy.Evaluator{}).Evaluate(policy.EvaluationInput{Request: baseReq, ResourcePolicies: pols}); dec.Allowed {
		t.Fatal("mismatched encryption context should not match grant")
	}
}

func TestKMSGrantConstraintsSnapshotRoundTrip(t *testing.T) {
	p := newReviewKeyProvider(t)
	store := p.store.(*MemoryKeyStore)
	ctx := context.Background()
	keyID, _ := createReviewKey(t, p, "")
	resp, err := p.CreateGrant(ctx, kmsTestNR(map[string]any{
		"KeyId": keyID, "GranteePrincipal": "arn:aws:iam::123456789012:user/bob",
		"Operations": []any{"Encrypt"},
		"Constraints": map[string]any{
			"EncryptionContextEquals": map[string]any{"env": "prod"},
			"EncryptionContextSubset": map[string]any{"team": "data"},
		},
	}))
	if err != nil {
		t.Fatal(err)
	}
	grantID := resp.Data["GrantId"].(string)
	var buf bytes.Buffer
	if err := store.Snapshot(ctx, &buf); err != nil {
		t.Fatal(err)
	}
	restored := NewMemoryKeyStore()
	if err := restored.Restore(ctx, bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatal(err)
	}
	g, err := restored.GetGrant(ctx, grantID)
	if err != nil {
		t.Fatal(err)
	}
	if g.Constraints == nil || g.Constraints.EncryptionContextEquals["env"] != "prod" ||
		g.Constraints.EncryptionContextSubset["team"] != "data" {
		t.Fatalf("restored grant constraints = %+v", g.Constraints)
	}
}

type failingKeyStore struct {
	KeyStore
	getErr    error
	grantsErr error
}

func (s failingKeyStore) GetKey(ctx context.Context, id string) (KeyEntry, error) {
	if s.getErr != nil {
		return KeyEntry{}, s.getErr
	}
	return s.KeyStore.GetKey(ctx, id)
}

func (s failingKeyStore) ListGrants(ctx context.Context, keyID string) ([]GrantEntry, error) {
	if s.grantsErr != nil {
		return nil, s.grantsErr
	}
	return s.KeyStore.ListGrants(ctx, keyID)
}

func TestKMSResourcePolicyStoreErrorsFailClosed(t *testing.T) {
	ctx := context.Background()
	base := NewMemoryKeyStore()
	dek, _ := Generate32()
	keyARN := "arn:aws:kms:us-east-1:123456789012:key/missing"
	// Missing key: no key policy requirement, no error.
	p := New(failingKeyStore{KeyStore: base}, nil, dek)
	if pols, err := p.PoliciesFor(ctx, policy.Request{Action: "kms:Encrypt", Resource: keyARN}); err != nil || len(pols) != 0 {
		t.Fatalf("missing key PoliciesFor = %v, %v", pols, err)
	}
	if p.RequiresResourcePolicyAllow(ctx, policy.Request{Action: "kms:Encrypt", Resource: keyARN}) {
		t.Fatal("missing key should not require a resource policy allow")
	}
	// Store errors must propagate and fail closed.
	p = New(failingKeyStore{KeyStore: base, getErr: errors.New("get boom")}, nil, dek)
	if _, err := p.PoliciesFor(ctx, policy.Request{Action: "kms:Encrypt", Resource: keyARN}); err == nil || !strings.Contains(err.Error(), "get boom") {
		t.Fatalf("GetKey error = %v", err)
	}
	if !p.RequiresResourcePolicyAllow(ctx, policy.Request{Action: "kms:Encrypt", Resource: keyARN}) {
		t.Fatal("GetKey error must fail closed by requiring a resource policy allow")
	}
	// ListGrants error must propagate too.
	base2 := NewMemoryKeyStore()
	p2 := New(base2, nil, dek)
	keyID, arn := createReviewKey(t, p2, "")
	p3 := New(failingKeyStore{KeyStore: base2, grantsErr: errors.New("grants boom")}, nil, dek)
	if _, err := p3.PoliciesFor(ctx, policy.Request{Action: "kms:Encrypt", Resource: arn, Params: map[string]any{"KeyId": keyID}}); err == nil || !strings.Contains(err.Error(), "grants boom") {
		t.Fatalf("ListGrants error = %v", err)
	}
}

func TestKMSResourceTagsLookup(t *testing.T) {
	ctx := context.Background()
	p := newReviewKeyProvider(t)
	resp, err := p.CreateKey(ctx, kmsTestNR(map[string]any{
		"Tags": []any{map[string]any{"TagKey": "env", "TagValue": "prod"}},
	}))
	if err != nil {
		t.Fatal(err)
	}
	keyARN := resp.Data["KeyMetadata"].(map[string]any)["Arn"].(string)
	tags, err := p.ResourceTagsForARN(ctx, keyARN)
	if err != nil || tags["env"] != "prod" {
		t.Fatalf("kms tags = %v, %v", tags, err)
	}
	if missing, err := p.ResourceTagsForARN(ctx, "arn:aws:kms:us-east-1:123456789012:key/missing"); err != nil || len(missing) != 0 {
		t.Fatalf("missing kms tags = %v, %v", missing, err)
	}
}

func TestKMSGrantPoliciesSharedEvaluation(t *testing.T) {
	p := newReviewKeyProvider(t)
	ctx := context.Background()
	keyID, keyARN := createReviewKey(t, p, "")
	alice := policy.PrincipalContext{
		Type: policy.PrincipalTypeUser, AccountID: "123456789012",
		ARN: "arn:aws:iam::123456789012:user/alice",
	}
	bob := policy.PrincipalContext{
		Type: policy.PrincipalTypeUser, AccountID: "123456789012",
		ARN: "arn:aws:iam::123456789012:user/bob",
	}
	objARN := "arn:aws:s3:::bucket/key"
	createGrant := func(params map[string]any) (string, string) {
		t.Helper()
		base := map[string]any{"KeyId": keyID, "GranteePrincipal": alice.ARN, "Operations": []any{"GenerateDataKey", "Decrypt"}}
		for k, v := range params {
			base[k] = v
		}
		resp, err := p.CreateGrant(ctx, kmsTestNR(base))
		if err != nil {
			t.Fatalf("CreateGrant: %v", err)
		}
		return resp.Data["GrantId"].(string), resp.Data["GrantToken"].(string)
	}
	evaluate := func(req policy.Request, pols []policy.Policy) policy.Decision {
		if req.ResourceOwnerAccount == "" {
			req.ResourceOwnerAccount = "123456789012"
		}
		req.RequireResourceAllow = true
		return (&policy.Evaluator{}).Evaluate(policy.EvaluationInput{Request: req, ResourcePolicies: pols})
	}

	// Equals constraint matches only the exact effective S3 encryption context;
	// an unrelated context pair does not satisfy it.
	grantID, grantToken := createGrant(map[string]any{
		"RetiringPrincipal": bob.ARN,
		"Constraints": map[string]any{
			"EncryptionContextEquals": map[string]any{"aws:s3:arn": objARN},
		},
	})
	exact := map[string]any{"EncryptionContext": map[string]any{"aws:s3:arn": objARN}}
	pols, err := p.KMSGrantPolicies(ctx, keyARN, "kms:GenerateDataKey", exact)
	if err != nil || len(pols) != 1 || !strings.HasPrefix(pols[0].Identity.Name, "Grant:") {
		t.Fatalf("KMSGrantPolicies exact = %+v, %v", pols, err)
	}
	// The grant grants the grantee directly (no identity policy required).
	if dec := evaluate(policy.Request{
		Action: "kms:GenerateDataKey", Resource: keyARN, Principal: alice,
		Params: exact,
	}, pols); !dec.Allowed {
		t.Fatalf("direct grant should allow alice: %+v", dec)
	}
	// Another principal is not authorized by a grant to alice, and the
	// retiring principal is not a use-grantee for GenerateDataKey.
	if dec := evaluate(policy.Request{
		Action: "kms:GenerateDataKey", Resource: keyARN, Principal: bob,
		Params: exact,
	}, pols); dec.Allowed || dec.EvalDecision != "implicitDeny" {
		t.Fatalf("wrong grantee should be implicitly denied: %+v", dec)
	}
	for _, mismatch := range []map[string]any{
		{"EncryptionContext": map[string]any{"aws:s3:arn": objARN, "tenant": "blue"}},
		{"EncryptionContext": map[string]any{"aws:s3:arn": "arn:aws:s3:::bucket/other"}},
		{"EncryptionContext": map[string]any{"tenant": "blue"}},
	} {
		pols, err = p.KMSGrantPolicies(ctx, keyARN, "kms:GenerateDataKey", mismatch)
		if err != nil || len(pols) != 0 {
			t.Fatalf("equals mismatch %v = %+v, %v", mismatch, pols, err)
		}
	}
	// Operation mismatch: the grant has GenerateDataKey/Decrypt, not Encrypt.
	if pols, err = p.KMSGrantPolicies(ctx, keyARN, "kms:Encrypt", exact); err != nil || len(pols) != 0 {
		t.Fatalf("operation mismatch = %+v, %v", pols, err)
	}

	// RetiringPrincipal can retire the grant (when GrantId/token is supplied),
	// but other principals cannot.
	retireReq := policy.Request{
		Action: "kms:RetireGrant", Resource: keyARN, Principal: bob,
		Params: map[string]any{"GrantId": grantID, "GrantToken": grantToken},
	}
	pols, err = p.PoliciesFor(ctx, retireReq)
	if err != nil {
		t.Fatalf("PoliciesFor RetireGrant: %v", err)
	}
	if dec := evaluate(retireReq, pols); !dec.Allowed {
		t.Fatalf("retiring principal should retire grant: %+v", dec)
	}
	other := policy.PrincipalContext{
		Type: policy.PrincipalTypeUser, AccountID: "123456789012",
		ARN: "arn:aws:iam::123456789012:user/carol",
	}
	retireReq.Principal = other
	if dec := evaluate(retireReq, pols); dec.Allowed {
		t.Fatalf("unrelated principal must not retire grant: %+v", dec)
	}
	// Retiring through the provider removes the grant from future evaluation.
	if _, err := p.RetireGrant(ctx, kmsTestNR(map[string]any{"GrantId": grantID})); err != nil {
		t.Fatalf("RetireGrant: %v", err)
	}
	if pols, err = p.KMSGrantPolicies(ctx, keyARN, "kms:GenerateDataKey", exact); err != nil || len(pols) != 0 {
		t.Fatalf("retired grant still returned: %+v, %v", pols, err)
	}

	// Subset constraint matches when the extra encryption context contains the
	// constrained pairs and fails when a constrained pair differs.
	createGrant(map[string]any{
		"Operations": []any{"Decrypt"},
		"Constraints": map[string]any{
			"EncryptionContextSubset": map[string]any{"aws:s3:arn": objARN, "tenant": "blue"},
		},
	})
	subsetParams := map[string]any{"EncryptionContext": map[string]any{"aws:s3:arn": objARN, "tenant": "blue", "extra": "yes"}}
	if pols, err = p.KMSGrantPolicies(ctx, keyARN, "kms:Decrypt", subsetParams); err != nil || len(pols) != 1 {
		t.Fatalf("subset match = %+v, %v", pols, err)
	}
	if pols, err = p.KMSGrantPolicies(ctx, keyARN, "kms:Decrypt", map[string]any{
		"EncryptionContext": map[string]any{"aws:s3:arn": objARN, "tenant": "red"},
	}); err != nil || len(pols) != 0 {
		t.Fatalf("subset mismatch = %+v, %v", pols, err)
	}
}
