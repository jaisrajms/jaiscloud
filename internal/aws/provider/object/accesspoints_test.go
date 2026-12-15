package object

import (
	"context"
	"errors"
	"strings"
	"testing"

	authzpolicy "jaiscloud/internal/aws/authz/policy"
	s3impl "jaiscloud/internal/aws/store/s3"
	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func apNR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "s3",
		AccountID: "000000000000",
		Region:    "us-east-1",
		Params:    params,
		ResourceID: func(resourceType, name string) string {
			return "arn:aws:s3:us-east-1:000000000000:accesspoint/" + name
		},
	}
}

func newAPProvider(t *testing.T) *ObjectProvider {
	t.Helper()
	ctx := context.Background()
	meta := s3impl.NewMemoryS3ObjectMetaStore()
	require.NoError(t, meta.CreateBucket(ctx, "b", nil))
	return New(meta, blobfs.NewMemoryBlobStore()).WithResourceStore(store.NewMemoryResourceStore())
}

func TestAccessPointConfigPolicyAndReadback(t *testing.T) {
	ctx := context.Background()
	p := newAPProvider(t)

	body := []byte(`<CreateAccessPointRequest xmlns="http://awss3control.amazonaws.com/doc/2018-08-20/">` +
		`<Bucket>b</Bucket>` +
		`<VpcConfiguration><VpcId>vpc-1</VpcId></VpcConfiguration>` +
		`<PublicAccessBlockConfiguration>` +
		`<BlockPublicAcls>true</BlockPublicAcls><IgnorePublicAcls>true</IgnorePublicAcls>` +
		`<BlockPublicPolicy>true</BlockPublicPolicy><RestrictPublicBuckets>true</RestrictPublicBuckets>` +
		`</PublicAccessBlockConfiguration></CreateAccessPointRequest>`)
	_, err := p.CreateAccessPoint(ctx, apNR(map[string]any{"_key": "accesspoint/ap1", "_body": body}))
	require.NoError(t, err)

	get, err := p.GetAccessPoint(ctx, apNR(map[string]any{"_key": "accesspoint/ap1"}))
	require.NoError(t, err)
	assert.Equal(t, "VPC", get.Data["NetworkOrigin"])
	assert.Equal(t, map[string]any{"VpcId": "vpc-1"}, get.Data["VpcConfiguration"])
	pab := get.Data["PublicAccessBlockConfiguration"].(map[string]any)
	assert.Equal(t, true, pab["BlockPublicAcls"])
	assert.Equal(t, true, pab["RestrictPublicBuckets"])
	assert.Equal(t, "000000000000", get.Data["BucketAccountId"])
	assert.Equal(t, "arn:aws:s3:us-east-1:000000000000:accesspoint/ap1", get.Data["AccessPointArn"])
	assert.NotEmpty(t, get.Data["Alias"])
	endpoints := get.Data["Endpoints"].(map[string]string)
	for _, k := range []string{"ipv4", "fips", "dualstack", "fips_dualstack"} {
		assert.NotEmpty(t, endpoints[k], k)
	}

	list, err := p.ListAccessPoints(ctx, apNR(map[string]any{}))
	require.NoError(t, err)
	items := list.Data["AccessPointList"].([]map[string]any)
	require.Len(t, items, 1)
	assert.Equal(t, map[string]any{"VpcId": "vpc-1"}, items[0]["VpcConfiguration"])
	assert.Contains(t, items[0], "PublicAccessBlockConfiguration")

	// A new access point without an explicit public-access block uses the all-true default.
	body2 := []byte(`<CreateAccessPointRequest xmlns="http://awss3control.amazonaws.com/doc/2018-08-20/"><Bucket>b</Bucket></CreateAccessPointRequest>`)
	_, err = p.CreateAccessPoint(ctx, apNR(map[string]any{"_key": "accesspoint/ap2x", "_body": body2}))
	require.NoError(t, err)
	get2, err := p.GetAccessPoint(ctx, apNR(map[string]any{"_key": "accesspoint/ap2x"}))
	require.NoError(t, err)
	assert.Equal(t, "Internet", get2.Data["NetworkOrigin"])
	assert.NotContains(t, get2.Data, "VpcConfiguration")
	pab2 := get2.Data["PublicAccessBlockConfiguration"].(map[string]any)
	for _, k := range []string{"BlockPublicAcls", "IgnorePublicAcls", "BlockPublicPolicy", "RestrictPublicBuckets"} {
		assert.Equal(t, true, pab2[k], k)
	}

	// Policy put/get stores the XML-unescaped JSON, not the XML envelope.
	policy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"000000000000"},"Action":"s3:GetObject","Resource":"*"}]}`
	putBody := []byte(`<PutAccessPointPolicyRequest xmlns="http://awss3control.amazonaws.com/doc/2018-08-20/"><Policy>` + strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;").Replace(policy) + `</Policy></PutAccessPointPolicyRequest>`)
	_, err = p.PutAccessPointPolicy(ctx, apNR(map[string]any{"_key": "accesspoint/ap1/policy", "_body": putBody}))
	require.NoError(t, err)
	gotPolicy, err := p.GetAccessPointPolicy(ctx, apNR(map[string]any{"_key": "accesspoint/ap1/policy"}))
	require.NoError(t, err)
	assert.Equal(t, policy, gotPolicy.Data["Policy"])

	_, err = p.DeleteAccessPointPolicy(ctx, apNR(map[string]any{"_key": "accesspoint/ap1/policy"}))
	require.NoError(t, err)
	_, err = p.GetAccessPointPolicy(ctx, apNR(map[string]any{"_key": "accesspoint/ap1/policy"}))
	require.Error(t, err)
}

func putAPPolicyBody(policy string) []byte {
	return []byte(`<PutAccessPointPolicyRequest xmlns="http://awss3control.amazonaws.com/doc/2018-08-20/"><Policy>` +
		strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;").Replace(policy) +
		`</Policy></PutAccessPointPolicyRequest>`)
}

func TestAccessPointPolicyLookupValidationAndFailClosed(t *testing.T) {
	ctx := context.Background()
	p := newAPProvider(t)
	body := []byte(`<CreateAccessPointRequest xmlns="http://awss3control.amazonaws.com/doc/2018-08-20/"><Bucket>b</Bucket></CreateAccessPointRequest>`)
	if _, err := p.CreateAccessPoint(ctx, apNR(map[string]any{"_key": "accesspoint/ap1", "_body": body})); err != nil {
		t.Fatal(err)
	}
	apARN := "arn:aws:s3:us-east-1:000000000000:accesspoint/ap1"
	policyDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"s3:GetObject","Resource":"` + apARN + `"}]}`
	if _, err := p.PutAccessPointPolicy(ctx, apNR(map[string]any{
		"_key": "accesspoint/ap1/policy", "_body": putAPPolicyBody(policyDoc),
	})); err != nil {
		t.Fatalf("PutAccessPointPolicy: %v", err)
	}

	policies, err := p.PoliciesFor(ctx, authzpolicy.Request{
		Action: "s3:GetAccessPointPolicy", Resource: apARN,
		Principal: authzpolicy.PrincipalContext{Type: authzpolicy.PrincipalTypeUser, AccountID: "000000000000", ARN: "arn:aws:iam::000000000000:user/alice"},
	})
	if err != nil || len(policies) != 1 || policies[0].Raw != policyDoc {
		t.Fatalf("access point policy = %+v, err=%v", policies, err)
	}
	// Access point object ARNs share the access point's policy.
	objPolicies, err := p.PoliciesFor(ctx, authzpolicy.Request{
		Action: "s3:GetObject", Resource: apARN + "/object/key",
		Principal: authzpolicy.PrincipalContext{Type: authzpolicy.PrincipalTypeUser, AccountID: "000000000000", ARN: "arn:aws:iam::000000000000:user/alice"},
	})
	if err != nil || len(objPolicies) != 1 || objPolicies[0].Raw != policyDoc {
		t.Fatalf("access point object policy = %+v, err=%v", objPolicies, err)
	}
	// Another account or region does not see the policy.
	if other, err := p.PoliciesFor(ctx, authzpolicy.Request{Action: "s3:GetObject", Resource: "arn:aws:s3:us-east-1:333333333333:accesspoint/ap1"}); err != nil || len(other) != 0 {
		t.Fatalf("other account access point policy = %+v, err=%v", other, err)
	}
	if other, err := p.PoliciesFor(ctx, authzpolicy.Request{Action: "s3:GetObject", Resource: "arn:aws:s3:us-west-2:000000000000:accesspoint/ap1"}); err != nil || len(other) != 0 {
		t.Fatalf("other region access point policy = %+v, err=%v", other, err)
	}

	// Malformed writes are rejected and preserve the stored policy.
	for _, bad := range []string{`{not-json`, `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject"}]}`} {
		_, err := p.PutAccessPointPolicy(ctx, apNR(map[string]any{
			"_key": "accesspoint/ap1/policy", "_body": putAPPolicyBody(bad),
		}))
		require.Error(t, err)
		perr, ok := err.(*model.ProviderError)
		require.True(t, ok, "err = %T %v", err, err)
		assert.Equal(t, "MalformedPolicy", perr.Code)
		assert.Equal(t, 400, perr.HTTPStatus)
	}
	policies, err = p.PoliciesFor(ctx, authzpolicy.Request{Action: "s3:GetAccessPointPolicy", Resource: apARN})
	if err != nil || len(policies) != 1 || policies[0].Raw != policyDoc {
		t.Fatalf("policy after rejected update = %+v, err=%v", policies, err)
	}

	// Updates and deletes are visible immediately.
	denyDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"` + apARN + `"}]}`
	_, err = p.PutAccessPointPolicy(ctx, apNR(map[string]any{"_key": "accesspoint/ap1/policy", "_body": putAPPolicyBody(denyDoc)}))
	require.NoError(t, err)
	policies, err = p.PoliciesFor(ctx, authzpolicy.Request{Action: "s3:GetObject", Resource: apARN})
	require.NoError(t, err)
	require.Len(t, policies, 1)
	assert.Equal(t, authzpolicy.EffectDeny, policies[0].Document.Statement[0].Effect)
	_, err = p.DeleteAccessPointPolicy(ctx, apNR(map[string]any{"_key": "accesspoint/ap1/policy"}))
	require.NoError(t, err)
	policies, err = p.PoliciesFor(ctx, authzpolicy.Request{Action: "s3:GetObject", Resource: apARN})
	require.NoError(t, err)
	assert.Empty(t, policies)

	// A malformed stored policy fails closed with an error.
	ap, err := p.loadAP(ctx, "000000000000", "us-east-1", "ap1")
	require.NoError(t, err)
	ap.Policy = "{broken"
	require.NoError(t, p.saveAP(ctx, "000000000000", "us-east-1", ap))
	if _, err := p.PoliciesFor(ctx, authzpolicy.Request{Action: "s3:GetObject", Resource: apARN}); err == nil {
		t.Fatal("malformed stored access point policy did not fail closed")
	}
}

type failingObjectResourceStore struct {
	store.ResourceStore
	err error
}

func (s failingObjectResourceStore) Get(context.Context, string, string, string, string) (store.ResourceEntry, error) {
	return store.ResourceEntry{}, s.err
}

func TestAccessPointPolicyStoreErrorsFailClosed(t *testing.T) {
	meta := s3impl.NewMemoryS3ObjectMetaStore()
	p := New(meta, blobfs.NewMemoryBlobStore()).WithResourceStore(failingObjectResourceStore{
		ResourceStore: store.NewMemoryResourceStore(), err: errors.New("store offline"),
	})
	if _, err := p.PoliciesFor(context.Background(), authzpolicy.Request{
		Action: "s3:GetAccessPointPolicy", Resource: "arn:aws:s3:us-east-1:000000000000:accesspoint/ap1",
	}); err == nil {
		t.Fatal("access point store error did not fail closed")
	}
}

func TestAccessPointPolicyPublicAccessBlock(t *testing.T) {
	ctx := context.Background()
	meta := s3impl.NewMemoryS3ObjectMetaStore()
	require.NoError(t, meta.CreateBucket(ctx, "b", map[string]any{"AccountID": "000000000000"}))
	p := New(meta, blobfs.NewMemoryBlobStore()).WithResourceStore(store.NewMemoryResourceStore())
	create := func(name string, pabXML string) {
		t.Helper()
		body := []byte(`<CreateAccessPointRequest xmlns="http://awss3control.amazonaws.com/doc/2018-08-20/"><Bucket>b</Bucket>` + pabXML + `</CreateAccessPointRequest>`)
		if _, err := p.CreateAccessPoint(ctx, apNR(map[string]any{"_key": "accesspoint/" + name, "_body": body})); err != nil {
			t.Fatalf("CreateAccessPoint %s: %v", name, err)
		}
	}
	publicPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"*"}]}`
	put := func(name, doc string) error {
		_, err := p.PutAccessPointPolicy(ctx, apNR(map[string]any{"_key": "accesspoint/" + name + "/policy", "_body": putAPPolicyBody(doc)}))
		return err
	}
	reqFor := func(apARN, account string) authzpolicy.Request {
		return authzpolicy.Request{
			Action: "s3:GetObject", Resource: apARN,
			Principal: authzpolicy.PrincipalContext{Type: authzpolicy.PrincipalTypeUser, AccountID: account, ARN: "arn:aws:iam::" + account + ":user/alice"},
		}
	}

	// Default PAB blocks a public policy at write time.
	create("blocked", "")
	err := put("blocked", publicPolicy)
	require.Error(t, err)
	pe, ok := err.(*model.ProviderError)
	require.True(t, ok, "err = %T %v", err, err)
	assert.Equal(t, "AccessDenied", pe.Code)
	assert.Equal(t, 403, pe.HTTPStatus)

	// With BlockPublicPolicy off the public policy is stored, and public
	// allowances are filtered for non-owner callers by RestrictPublicBuckets
	// and IgnorePublicAcls.
	create("unrestricted", `<PublicAccessBlockConfiguration><BlockPublicAcls>false</BlockPublicAcls><IgnorePublicAcls>false</IgnorePublicAcls><BlockPublicPolicy>false</BlockPublicPolicy><RestrictPublicBuckets>false</RestrictPublicBuckets></PublicAccessBlockConfiguration>`)
	require.NoError(t, put("unrestricted", publicPolicy))
	create("restricted", `<PublicAccessBlockConfiguration><BlockPublicAcls>false</BlockPublicAcls><IgnorePublicAcls>false</IgnorePublicAcls><BlockPublicPolicy>false</BlockPublicPolicy><RestrictPublicBuckets>true</RestrictPublicBuckets></PublicAccessBlockConfiguration>`)
	require.NoError(t, put("restricted", publicPolicy))
	create("ignoreacls", `<PublicAccessBlockConfiguration><BlockPublicAcls>false</BlockPublicAcls><IgnorePublicAcls>true</IgnorePublicAcls><BlockPublicPolicy>false</BlockPublicPolicy><RestrictPublicBuckets>false</RestrictPublicBuckets></PublicAccessBlockConfiguration>`)
	require.NoError(t, put("ignoreacls", publicPolicy))

	for _, tc := range []struct {
		name         string
		apARN        string
		ownerStmts   int
		nonOwnerStmt int
	}{
		{"unrestricted", "arn:aws:s3:us-east-1:000000000000:accesspoint/unrestricted", 1, 1},
		{"restrict public buckets", "arn:aws:s3:us-east-1:000000000000:accesspoint/restricted", 1, 0},
		{"ignore public acls", "arn:aws:s3:us-east-1:000000000000:accesspoint/ignoreacls", 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ownerPols, err := p.PoliciesFor(ctx, reqFor(tc.apARN, "000000000000"))
			require.NoError(t, err)
			require.Len(t, ownerPols, 1)
			assert.Len(t, ownerPols[0].Document.Statement, tc.ownerStmts)
			otherPols, err := p.PoliciesFor(ctx, reqFor(tc.apARN, "222222222222"))
			require.NoError(t, err)
			require.Len(t, otherPols, 1)
			assert.Len(t, otherPols[0].Document.Statement, tc.nonOwnerStmt)
		})
	}
}

func TestAccessPointObjectARNIncludesBucketAndAccessPointPolicies(t *testing.T) {
	ctx := context.Background()
	meta := s3impl.NewMemoryS3ObjectMetaStore()
	require.NoError(t, meta.CreateBucket(ctx, "b", map[string]any{"AccountID": "000000000000", "Region": "us-east-1"}))
	p := New(meta, blobfs.NewMemoryBlobStore()).WithResourceStore(store.NewMemoryResourceStore())
	body := []byte(`<CreateAccessPointRequest xmlns="http://awss3control.amazonaws.com/doc/2018-08-20/"><Bucket>b</Bucket>` +
		`<PublicAccessBlockConfiguration><BlockPublicAcls>false</BlockPublicAcls><IgnorePublicAcls>false</IgnorePublicAcls>` +
		`<BlockPublicPolicy>false</BlockPublicPolicy><RestrictPublicBuckets>false</RestrictPublicBuckets></PublicAccessBlockConfiguration>` +
		`</CreateAccessPointRequest>`)
	require.NoError(t, func() error {
		_, err := p.CreateAccessPoint(ctx, apNR(map[string]any{"_key": "accesspoint/ap1", "_body": body}))
		return err
	}())
	apObjARN := "arn:aws:s3:us-east-1:000000000000:accesspoint/ap1/object/key"
	bucketPolicyAllow := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"s3:GetObject","Resource":"` + apObjARN + `"}]}`
	apPolicyAllow := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"s3:GetObject","Resource":"` + apObjARN + `"}]}`
	putBucket := func(doc string) {
		t.Helper()
		_, err := p.PutBucketPolicy(ctx, &model.NormalizedRequest{AccountID: "000000000000", Params: map[string]any{"_bucket": "b", "_body": []byte(doc)}})
		require.NoError(t, err)
	}
	putAP := func(doc string) {
		t.Helper()
		_, err := p.PutAccessPointPolicy(ctx, apNR(map[string]any{"_key": "accesspoint/ap1/policy", "_body": putAPPolicyBody(doc)}))
		require.NoError(t, err)
	}
	putBucket(bucketPolicyAllow)
	putAP(apPolicyAllow)

	principal := authzpolicy.PrincipalContext{Type: authzpolicy.PrincipalTypeUser, AccountID: "222222222222", ARN: "arn:aws:iam::222222222222:user/alice"}
	pols, err := p.PoliciesFor(ctx, authzpolicy.Request{Action: "s3:GetObject", Resource: apObjARN, Principal: principal})
	require.NoError(t, err)
	require.Len(t, pols, 2)
	raws := map[string]bool{}
	for _, pol := range pols {
		raws[pol.Raw] = true
	}
	assert.True(t, raws[apPolicyAllow], "missing access point policy: %+v", pols)
	assert.True(t, raws[bucketPolicyAllow], "missing bucket policy: %+v", pols)

	identityDoc, err := authzpolicy.ParsePolicy(
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`,
		authzpolicy.PolicyIdentity{Kind: authzpolicy.PolicyKindInline, Name: "allow"})
	require.NoError(t, err)
	eval := func() authzpolicy.Decision {
		return (&authzpolicy.Evaluator{}).Evaluate(authzpolicy.EvaluationInput{
			Request: authzpolicy.Request{
				Action: "s3:GetObject", Resource: apObjARN, Principal: principal,
				ResourceOwnerAccount: "000000000000",
			},
			Identity:               authzpolicy.IdentityPolicies{Identity: []authzpolicy.Policy{identityDoc}},
			ResourcePolicyProvider: p,
		})
	}
	if dec := eval(); !dec.Allowed {
		t.Fatalf("both allows denied: %+v", dec)
	}
	// An explicit deny in the underlying bucket policy wins.
	putBucket(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"s3:GetObject","Resource":"` + apObjARN + `"},{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"` + apObjARN + `"}]}`)
	if dec := eval(); dec.Allowed || dec.EvalDecision != "explicitDeny" {
		t.Fatalf("bucket policy explicit deny = %+v", dec)
	}
	// An explicit deny in the access point policy wins too.
	putBucket(bucketPolicyAllow)
	putAP(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"s3:GetObject","Resource":"` + apObjARN + `"},{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"` + apObjARN + `"}]}`)
	if dec := eval(); dec.Allowed || dec.EvalDecision != "explicitDeny" {
		t.Fatalf("access point policy explicit deny = %+v", dec)
	}
}
