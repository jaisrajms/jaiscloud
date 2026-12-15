package object

import (
	"context"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"jaiscloud/internal/aws/authz"
	authzpolicy "jaiscloud/internal/aws/authz/policy"
	objectstore "jaiscloud/internal/aws/store/object"
	s3impl "jaiscloud/internal/aws/store/s3"
	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/model"
)

func newAuthzTestProvider(t *testing.T) (*ObjectProvider, *s3impl.MemoryS3ObjectMetaStore) {
	t.Helper()
	meta := s3impl.NewMemoryS3ObjectMetaStore()
	p := New(meta, blobfs.NewMemoryBlobStore())
	for _, b := range []string{"public-bucket", "acme-bucket"} {
		acct := "000000000000"
		if b == "acme-bucket" {
			acct = "111111111111"
		}
		if err := meta.CreateBucket(context.Background(), b, map[string]any{"AccountID": acct}); err != nil {
			t.Fatal(err)
		}
	}
	return p, meta
}

func setBucketMeta(t *testing.T, p *ObjectProvider, ctx context.Context, bucket string, updates map[string]any) {
	t.Helper()
	if err := p.updateBucketConfig(ctx, bucket, func(meta map[string]any) {
		for k, v := range updates {
			meta[k] = v
		}
	}); err != nil {
		t.Fatalf("update bucket %s: %v", bucket, err)
	}
}

func evalObjectPolicy(t *testing.T, p *ObjectProvider, resource, action string, principal authzpolicy.PrincipalContext, ctx authzpolicy.ConditionContext) (bool, authzpolicy.Decision) {
	t.Helper()
	f := &authzpolicy.Evaluator{ResourcePolicyProvider: p}
	dec := f.Evaluate(authzpolicy.EvaluationInput{
		Request: authzpolicy.Request{
			Action:    action,
			Resource:  resource,
			Principal: principal,
			Context:   ctx,
		},
		GoContext: context.Background(),
	})
	return dec.Allowed, dec
}

func TestS3ResourcePolicyBucketPolicyAndCrossAccountOwner(t *testing.T) {
	ctx := context.Background()
	p, _ := newAuthzTestProvider(t)
	policyDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"000000000000"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::acme-bucket/*"}]}`
	setBucketMeta(t, p, ctx, "acme-bucket", map[string]any{"policy": policyDoc})
	owner, err := p.ResourceOwnerAccount(ctx, "arn:aws:s3:::acme-bucket/key")
	if err != nil || owner != "111111111111" {
		t.Fatalf("ResourceOwnerAccount = %q, err=%v", owner, err)
	}
	principal := authzpolicy.PrincipalContext{AccountID: "000000000000", ARN: "arn:aws:iam::000000000000:user/alice", Type: authzpolicy.PrincipalTypeUser}
	allowed, dec := evalObjectPolicy(t, p, "arn:aws:s3:::acme-bucket/key", "s3:GetObject", principal, nil)
	if allowed || dec.Allowed {
		t.Fatalf("cross-account without identity allow should deny: %+v", dec)
	}
	if !strings.Contains(dec.Reason, "cross-account request requires an identity-based policy allow") {
		t.Fatalf("cross-account reason = %q", dec.Reason)
	}
	// With identity allow the cross-account bucket policy grants access.
	allowIdentity, err := authzpolicy.ParsePolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`,
		authzpolicy.PolicyIdentity{Kind: authzpolicy.PolicyKindInline, Name: "allow-get"})
	if err != nil {
		t.Fatal(err)
	}
	f := &authzpolicy.Evaluator{ResourcePolicyProvider: p}
	dec = f.Evaluate(authzpolicy.EvaluationInput{
		Request:   authzpolicy.Request{Action: "s3:GetObject", Resource: "arn:aws:s3:::acme-bucket/key", Principal: principal},
		Identity:  authzpolicy.IdentityPolicies{Identity: []authzpolicy.Policy{allowIdentity}},
		GoContext: ctx,
	})
	if !dec.Allowed || !strings.Contains(dec.Reason, "cross-account") {
		t.Fatalf("cross-account both allows = %+v", dec)
	}

	// Explicit deny in the bucket policy wins over identity allow.
	denyDoc := `{"Version":"2012-10-17","Statement":[{"Sid":"DenyRead","Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::acme-bucket/secret/*"}]}`
	setBucketMeta(t, p, ctx, "acme-bucket", map[string]any{"policy": denyDoc})
	dec = f.Evaluate(authzpolicy.EvaluationInput{
		Request:   authzpolicy.Request{Action: "s3:GetObject", Resource: "arn:aws:s3:::acme-bucket/secret/key", Principal: principal},
		Identity:  authzpolicy.IdentityPolicies{Identity: []authzpolicy.Policy{allowIdentity}},
		GoContext: ctx,
	})
	if dec.Allowed || dec.EvalDecision != "explicitDeny" {
		t.Fatalf("bucket policy explicit deny = %+v", dec)
	}
}

func TestS3ResourcePolicyBucketConditionKeys(t *testing.T) {
	ctx := context.Background()
	p, _ := newAuthzTestProvider(t)
	doc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:ListBucket","Resource":"arn:aws:s3:::public-bucket","Condition":{"StringEquals":{"s3:prefix":"public/"}}}]}`
	setBucketMeta(t, p, ctx, "public-bucket", map[string]any{"policy": doc})
	anon := authzpolicy.PrincipalContext{}
	condMatch := authzpolicy.MustMapContext(map[string]any{"s3:prefix": "public/"})
	if allowed, _ := evalObjectPolicy(t, p, "arn:aws:s3:::public-bucket", "s3:ListBucket", anon, condMatch); !allowed {
		t.Fatal("matching s3:prefix condition denied")
	}
	condMiss := authzpolicy.MustMapContext(map[string]any{"s3:prefix": "private/"})
	if allowed, _ := evalObjectPolicy(t, p, "arn:aws:s3:::public-bucket", "s3:ListBucket", anon, condMiss); allowed {
		t.Fatal("non-matching s3:prefix condition allowed")
	}
}

func TestS3ResourcePolicyPublicACLsAndAnonymousSemantics(t *testing.T) {
	ctx := context.Background()
	p, meta := newAuthzTestProvider(t)
	_ = meta.PutObjectMeta(ctx, "public-bucket", "pub", objectstore.ObjectMeta{Key: "pub", ACL: resolveACL("public-read", "000000000000")})
	_ = meta.PutObjectMeta(ctx, "public-bucket", "priv", objectstore.ObjectMeta{Key: "priv", ACL: resolveACL("private", "000000000000")})
	_ = meta.PutObjectMeta(ctx, "public-bucket", "auth", objectstore.ObjectMeta{Key: "auth", ACL: resolveACL("authenticated-read", "000000000000")})
	anon := authzpolicy.PrincipalContext{Type: authzpolicy.PrincipalTypeAnonymous}
	user := authzpolicy.PrincipalContext{AccountID: "000000000000", ARN: "arn:aws:iam::000000000000:user/alice", Type: authzpolicy.PrincipalTypeUser}

	if allowed, dec := evalObjectPolicy(t, p, "arn:aws:s3:::public-bucket/priv", "s3:GetObject", anon, nil); allowed {
		t.Fatalf("private object allowed for anonymous: %+v", dec)
	}
	if allowed, dec := evalObjectPolicy(t, p, "arn:aws:s3:::public-bucket/pub", "s3:GetObject", anon, nil); !allowed {
		t.Fatalf("public-read object denied for anonymous: %+v", dec)
	}
	anonCtx := authzpolicy.MustMapContext(map[string]any{"aws:PrincipalType": "Anonymous"})
	if allowed, _ := evalObjectPolicy(t, p, "arn:aws:s3:::public-bucket/auth", "s3:GetObject", anon, anonCtx); allowed {
		t.Fatal("authenticated-read ACL allowed anonymous")
	}
	userCtx := authzpolicy.MustMapContext(map[string]any{"aws:PrincipalType": "User"})
	if allowed, dec := evalObjectPolicy(t, p, "arn:aws:s3:::public-bucket/auth", "s3:GetObject", user, userCtx); !allowed {
		t.Fatalf("authenticated-read ACL denied authenticated user: %+v", dec)
	}

	// Public bucket ACL grants ListBucket to anonymous, while private object
	// GET still needs the object ACL.
	setBucketMeta(t, p, ctx, "public-bucket", map[string]any{"acl": resolveACL("public-read", "000000000000")})
	if allowed, dec := evalObjectPolicy(t, p, "arn:aws:s3:::public-bucket", "s3:ListBucket", anon, nil); !allowed {
		t.Fatalf("public-read bucket ACL denied list: %+v", dec)
	}
	if allowed, _ := evalObjectPolicy(t, p, "arn:aws:s3:::public-bucket/priv", "s3:GetObject", anon, nil); allowed {
		t.Fatal("bucket public-read ACL must not grant object reads")
	}

	// IgnorePublicAcls suppresses public object ACL grants.
	pab := `<PublicAccessBlockConfiguration><IgnorePublicAcls>true</IgnorePublicAcls></PublicAccessBlockConfiguration>`
	setBucketMeta(t, p, ctx, "public-bucket", map[string]any{"public_access_block": pab})
	if allowed, _ := evalObjectPolicy(t, p, "arn:aws:s3:::public-bucket/pub", "s3:GetObject", anon, nil); allowed {
		t.Fatal("IgnorePublicAcls still allowed public ACL")
	}
	// BucketOwnerEnforced disables ACLs entirely.
	setBucketMeta(t, p, ctx, "public-bucket", map[string]any{
		"public_access_block": "<PublicAccessBlockConfiguration/>",
		"ownership_controls":  "BucketOwnerEnforced",
	})
	if allowed, _ := evalObjectPolicy(t, p, "arn:aws:s3:::public-bucket/pub", "s3:GetObject", anon, nil); allowed {
		t.Fatal("BucketOwnerEnforced still allowed ACL")
	}
}

func TestS3ResourcePolicyRestrictPublicBucketPolicy(t *testing.T) {
	ctx := context.Background()
	p, _ := newAuthzTestProvider(t)
	doc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::public-bucket/*"},{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::public-bucket/blocked"}]}`
	setBucketMeta(t, p, ctx, "public-bucket", map[string]any{"policy": doc})
	anon := authzpolicy.PrincipalContext{Type: authzpolicy.PrincipalTypeAnonymous}
	if allowed, dec := evalObjectPolicy(t, p, "arn:aws:s3:::public-bucket/ok", "s3:GetObject", anon, nil); !allowed {
		t.Fatalf("public bucket policy denied anonymous: %+v", dec)
	}
	pab := `<PublicAccessBlockConfiguration><RestrictPublicBuckets>true</RestrictPublicBuckets></PublicAccessBlockConfiguration>`
	setBucketMeta(t, p, ctx, "public-bucket", map[string]any{"public_access_block": pab})
	if allowed, _ := evalObjectPolicy(t, p, "arn:aws:s3:::public-bucket/ok", "s3:GetObject", anon, nil); allowed {
		t.Fatal("RestrictPublicBuckets still allowed anonymous public policy")
	}
	// Owner identity policy is unaffected by RestrictPublicBuckets.
	allowIdentity, _ := authzpolicy.ParsePolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`,
		authzpolicy.PolicyIdentity{Kind: authzpolicy.PolicyKindInline, Name: "allow"})
	owner := authzpolicy.PrincipalContext{AccountID: "000000000000", ARN: "arn:aws:iam::000000000000:user/owner", Type: authzpolicy.PrincipalTypeUser}
	f := &authzpolicy.Evaluator{ResourcePolicyProvider: p}
	dec := f.Evaluate(authzpolicy.EvaluationInput{
		Request:   authzpolicy.Request{Action: "s3:GetObject", Resource: "arn:aws:s3:::public-bucket/ok", Principal: owner},
		Identity:  authzpolicy.IdentityPolicies{Identity: []authzpolicy.Policy{allowIdentity}},
		GoContext: ctx,
	})
	if !dec.Allowed {
		t.Fatalf("owner identity allow blocked by RestrictPublicBuckets: %+v", dec)
	}
}

func TestS3KMSRequirementsDerivation(t *testing.T) {
	ctx := context.Background()
	p, meta := newAuthzTestProvider(t)
	const keyARN = "arn:aws:kms:us-east-1:000000000000:key/k1"
	if err := meta.PutObjectMeta(ctx, "public-bucket", "encrypted", objectstore.ObjectMeta{
		Key: "encrypted", Encryption: "aws:kms", KMSKeyID: keyARN,
	}); err != nil {
		t.Fatal(err)
	}
	if err := meta.PutObjectMeta(ctx, "public-bucket", "plain", objectstore.ObjectMeta{Key: "plain"}); err != nil {
		t.Fatal(err)
	}

	reqFor := func(action string, headers http.Header, params map[string]any) authz.Request {
		return authz.Request{Service: "s3", Action: action, Region: "us-east-1", Headers: headers, Params: params, Query: url.Values{}}
	}
	// PutObject with explicit SSE-KMS header.
	reqs, err := p.S3KMSRequirements(ctx, reqFor("PutObject", http.Header{
		"X-Amz-Server-Side-Encryption":                {"aws:kms"},
		"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": {keyARN},
	}, map[string]any{"_bucket": "public-bucket", "_key": "new"}))
	if err != nil || len(reqs) != 1 || reqs[0].Action != "kms:GenerateDataKey" || reqs[0].KeyRef != keyARN ||
		reqs[0].ObjectARN != "arn:aws:s3:::public-bucket/new" {
		t.Fatalf("PutObject SSE-KMS requirements = %+v, err=%v", reqs, err)
	}
	// POST form field SSE-KMS.
	reqs, _ = p.S3KMSRequirements(ctx, reqFor("PostObject", http.Header{}, map[string]any{
		"_bucket": "public-bucket", "_key": "posted",
		"_server_side_encryption":                "aws:kms",
		"_server_side_encryption_aws_kms_key_id": keyARN,
	}))
	if len(reqs) != 1 || reqs[0].Action != "kms:GenerateDataKey" {
		t.Fatalf("PostObject SSE-KMS requirements = %+v", reqs)
	}
	// Bucket default SSE-KMS applies when no header is present.
	setBucketMeta(t, p, ctx, "public-bucket", map[string]any{
		"encryption_rule": map[string]any{"Algorithm": "aws:kms", "KMSKeyID": keyARN},
	})
	reqs, _ = p.S3KMSRequirements(ctx, reqFor("CreateMultipartUpload", http.Header{}, map[string]any{
		"_bucket": "public-bucket", "_key": "mp",
	}))
	if len(reqs) != 1 || reqs[0].Action != "kms:GenerateDataKey" || reqs[0].KeyRef != keyARN {
		t.Fatalf("bucket default SSE-KMS requirements = %+v", reqs)
	}
	// GetObject on KMS object needs Decrypt; plain object needs none.
	reqs, _ = p.S3KMSRequirements(ctx, reqFor("GetObject", http.Header{}, map[string]any{
		"_bucket": "public-bucket", "_key": "encrypted",
	}))
	if len(reqs) != 1 || reqs[0].Action != "kms:Decrypt" || reqs[0].KeyRef != keyARN ||
		reqs[0].ObjectARN != "arn:aws:s3:::public-bucket/encrypted" {
		t.Fatalf("GetObject decrypt requirements = %+v", reqs)
	}
	reqs, _ = p.S3KMSRequirements(ctx, reqFor("GetObject", http.Header{}, map[string]any{
		"_bucket": "public-bucket", "_key": "plain",
	}))
	if len(reqs) != 0 {
		t.Fatalf("plain GetObject requirements = %+v", reqs)
	}
	// CopyObject with KMS source and SSE-KMS destination needs both Decrypt and GenerateDataKey.
	reqs, _ = p.S3KMSRequirements(ctx, reqFor("CopyObject", http.Header{
		"X-Amz-Copy-Source":                           {"/public-bucket/encrypted"},
		"X-Amz-Server-Side-Encryption":                {"aws:kms"},
		"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": {keyARN},
	}, map[string]any{"_bucket": "public-bucket", "_key": "copy"}))
	if len(reqs) != 2 {
		t.Fatalf("CopyObject requirements = %+v", reqs)
	}
	actions := map[string]string{}
	for _, r := range reqs {
		actions[r.Action] = r.ObjectARN
	}
	if actions["kms:Decrypt"] != "arn:aws:s3:::public-bucket/encrypted" ||
		actions["kms:GenerateDataKey"] != "arn:aws:s3:::public-bucket/copy" {
		t.Fatalf("CopyObject requirement mapping = %+v", reqs)
	}
	// UploadPartCopy only decrypts the source; a versionId on an unversioned
	// bucket still serves the current KMS-encrypted object.
	reqs, _ = p.S3KMSRequirements(ctx, reqFor("UploadPartCopy", http.Header{
		"X-Amz-Copy-Source": {"/public-bucket/encrypted?versionId=v1"},
	}, map[string]any{"_bucket": "public-bucket", "_key": "mp"}))
	if len(reqs) != 1 || reqs[0].Action != "kms:Decrypt" {
		t.Fatalf("UploadPartCopy unversioned versionId requirements = %+v", reqs)
	}
	reqs, _ = p.S3KMSRequirements(ctx, reqFor("UploadPartCopy", http.Header{
		"X-Amz-Copy-Source": {"/public-bucket/encrypted"},
	}, map[string]any{"_bucket": "public-bucket", "_key": "mp"}))
	if len(reqs) != 1 || reqs[0].Action != "kms:Decrypt" {
		t.Fatalf("UploadPartCopy requirements = %+v", reqs)
	}
}

func TestS3VersionedACLAndTagging(t *testing.T) {
	ctx := context.Background()
	meta := s3impl.NewMemoryS3ObjectMetaStore()
	p := New(meta, blobfs.NewMemoryBlobStore())
	if err := meta.CreateBucket(ctx, "vb", map[string]any{"AccountID": "000000000000"}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.PutBucketVersioning(ctx, &model.NormalizedRequest{
		AccountID: "000000000000",
		Params: map[string]any{
			"_bucket": "vb",
			"_body":   []byte(`<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`),
		},
	}); err != nil {
		t.Fatal(err)
	}
	put := func(body string) string {
		resp, err := p.PutObject(ctx, &model.NormalizedRequest{
			AccountID: "000000000000",
			Params:    map[string]any{"_bucket": "vb", "_key": "k", "_body": []byte(body)},
		})
		if err != nil {
			t.Fatalf("PutObject: %v", err)
		}
		vid, _ := resp.Data["_version_id"].(string)
		if vid == "" {
			t.Fatalf("PutObject missing version id: %+v", resp.Data)
		}
		return vid
	}
	v1 := put("one")
	v2 := put("two")

	// Tag v1 specifically; current v2 tags remain unchanged.
	_, err := p.PutObjectTagging(ctx, &model.NormalizedRequest{
		AccountID: "000000000000",
		Params: map[string]any{
			"_bucket": "vb", "_key": "k", "versionId": v1,
			"_body": []byte(`<Tagging><TagSet><Tag><Key>env</Key><Value>old</Value></Tag></TagSet></Tagging>`),
		},
	})
	if err != nil {
		t.Fatalf("PutObjectTagging version: %v", err)
	}
	getTags := func(version string) map[string]string {
		nr := &model.NormalizedRequest{AccountID: "000000000000", Params: map[string]any{"_bucket": "vb", "_key": "k"}}
		if version != "" {
			nr.Params["versionId"] = version
		}
		resp, err := p.GetObjectTagging(ctx, nr)
		if err != nil {
			t.Fatalf("GetObjectTagging(%s): %v", version, err)
		}
		tags, _ := resp.Data["Tags"].(map[string]string)
		return tags
	}
	if got := getTags(v1)["env"]; got != "old" {
		t.Fatalf("v1 tags = %v", got)
	}
	if got := getTags(v2)["env"]; got != "" {
		t.Fatalf("v2 tags unexpectedly changed: %v", getTags(v2))
	}

	// Put a public-read ACL on v1 only.
	_, err = p.PutObjectAcl(ctx, &model.NormalizedRequest{
		AccountID: "000000000000",
		Params:    map[string]any{"_bucket": "vb", "_key": "k", "versionId": v1, "_acl": "public-read"},
	})
	if err != nil {
		t.Fatalf("PutObjectAcl version: %v", err)
	}
	getACL := func(version string) string {
		nr := &model.NormalizedRequest{AccountID: "000000000000", Params: map[string]any{"_bucket": "vb", "_key": "k"}}
		if version != "" {
			nr.Params["versionId"] = version
		}
		if _, err := p.GetObjectAcl(ctx, nr); err != nil {
			t.Fatalf("GetObjectAcl: %v", err)
		}
		if version == "" {
			m, _ := meta.GetObjectMeta(ctx, "vb", "k")
			return m.ACL
		}
		m, _ := meta.GetObjectVersion(ctx, "vb", "k", version)
		return m.ACL
	}
	if !strings.Contains(getACL(v1), "AllUsers") {
		t.Fatalf("v1 ACL missing public-read: %s", getACL(v1))
	}
	if strings.Contains(getACL(v2), "AllUsers") {
		t.Fatalf("v2 ACL unexpectedly public: %s", getACL(v2))
	}
}

func TestS3PublicAccessBlockBlocksNewPublicACLsAndPolicies(t *testing.T) {
	ctx := context.Background()
	p, _ := newAuthzTestProvider(t)
	setBucketMeta(t, p, ctx, "public-bucket", map[string]any{
		"public_access_block": `<PublicAccessBlockConfiguration><BlockPublicAcls>true</BlockPublicAcls><BlockPublicPolicy>true</BlockPublicPolicy></PublicAccessBlockConfiguration>`,
	})
	_, err := p.PutBucketPolicy(ctx, &model.NormalizedRequest{
		AccountID: "000000000000",
		Params: map[string]any{"_bucket": "public-bucket", "_body": []byte(
			`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::public-bucket/*"}]}`)},
	})
	if pe, ok := err.(*model.ProviderError); !ok || pe.Code != "AccessDenied" || pe.HTTPStatus != 403 {
		t.Fatalf("BlockPublicPolicy PutBucketPolicy err = %v, want AccessDenied 403", err)
	}
	// Non-public policy still succeeds.
	if _, err := p.PutBucketPolicy(ctx, &model.NormalizedRequest{
		AccountID: "000000000000",
		Params: map[string]any{"_bucket": "public-bucket", "_body": []byte(
			`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"000000000000"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::public-bucket/*"}]}`)},
	}); err != nil {
		t.Fatalf("private policy blocked: %v", err)
	}
	if _, err := p.PutObject(ctx, &model.NormalizedRequest{
		AccountID: "000000000000",
		Params:    map[string]any{"_bucket": "public-bucket", "_key": "k", "_acl": "public-read", "_body": []byte("x")},
	}); err == nil {
		t.Fatal("BlockPublicAcls PutObject public-read succeeded")
	} else if pe, ok := err.(*model.ProviderError); !ok || pe.Code != "AccessDenied" || pe.HTTPStatus != 403 {
		t.Fatalf("BlockPublicAcls PutObject err = %v", err)
	}
}
