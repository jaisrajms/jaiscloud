package object

import (
	"context"
	"strings"
	"sync"
	"testing"

	"jaiscloud/internal/aws/authz"
	authzpolicy "jaiscloud/internal/aws/authz/policy"
	objectstore "jaiscloud/internal/aws/store/object"
	s3impl "jaiscloud/internal/aws/store/s3"
	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/model"
)

func newKMSAuthzProvider(t *testing.T, versioned []string) (*ObjectProvider, *s3impl.MemoryS3ObjectMetaStore, context.Context) {
	t.Helper()
	ctx := context.Background()
	meta := s3impl.NewMemoryS3ObjectMetaStore()
	p := New(meta, blobfs.NewMemoryBlobStore())
	if err := meta.CreateBucket(ctx, "kb", map[string]any{"AccountID": "000000000000", "Region": "us-east-1"}); err != nil {
		t.Fatal(err)
	}
	if err := meta.CreateBucket(ctx, "vb", map[string]any{"AccountID": "000000000000", "Region": "us-east-1"}); err != nil {
		t.Fatal(err)
	}
	for _, b := range versioned {
		if err := meta.SetBucketVersioning(ctx, b, objectstore.VersioningEnabled); err != nil {
			t.Fatal(err)
		}
	}
	return p, meta, ctx
}

func reqForKMS(action string, headers map[string]string, params map[string]any) authz.Request {
	h := map[string][]string{}
	for k, v := range headers {
		h[k] = []string{v}
	}
	return authz.Request{Service: "s3", Action: action, Region: "us-east-1", Headers: h, Params: params}
}

func TestS3KMSRequirementsVersionSemantics(t *testing.T) {
	p, meta, ctx := newKMSAuthzProvider(t, []string{"vb"})
	const key1 = "arn:aws:kms:us-east-1:000000000000:key/11111111-1111-4111-8111-111111111111"
	_ = meta.PutObjectMeta(ctx, "kb", "kms", objectstore.ObjectMeta{Key: "kms", Encryption: "aws:kms", KMSKeyID: key1})
	_ = meta.PutObjectMeta(ctx, "kb", "plain", objectstore.ObjectMeta{Key: "plain", Encryption: "AES256"})
	// Versioned bucket: v1 KMS, v2 plain, v3 delete marker; current points at v1.
	_, _ = meta.PutObjectVersion(ctx, "vb", "k", objectstore.ObjectMeta{Key: "k", VersionID: "v1", Encryption: "aws:kms", KMSKeyID: key1})
	_, _ = meta.PutObjectVersion(ctx, "vb", "k", objectstore.ObjectMeta{Key: "k", VersionID: "v2", Encryption: "AES256"})
	_, _ = meta.PutObjectVersion(ctx, "vb", "k", objectstore.ObjectMeta{Key: "k", VersionID: "v3", IsDeleteMarker: true})
	_ = meta.PutObjectMeta(ctx, "vb", "k", objectstore.ObjectMeta{Key: "k", VersionID: "v1", Encryption: "aws:kms", KMSKeyID: key1})

	assertReq := func(name string, reqs []authz.KMSRequirement, err error, wantActions map[string]string) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		got := map[string]string{}
		for _, r := range reqs {
			if r.Action != "kms:Decrypt" {
				t.Fatalf("%s: unexpected action %+v", name, r)
			}
			got[r.Action+"|"+r.ObjectARN] = r.KeyRef
		}
		if len(got) != len(wantActions) {
			t.Fatalf("%s: requirements=%+v want=%v", name, reqs, wantActions)
		}
		for k, wantKey := range wantActions {
			if got[k] != wantKey {
				t.Fatalf("%s: %s key=%q want %q (reqs=%+v)", name, k, got[k], wantKey, reqs)
			}
		}
	}

	// versionId on an unversioned bucket still serves the current KMS object.
	for _, op := range []string{"GetObject", "HeadObject", "GetObjectAttributes", "SelectObjectContent"} {
		reqs, err := p.S3KMSRequirements(ctx, reqForKMS(op, nil, map[string]any{"_bucket": "kb", "_key": "kms", "versionId": "does-not-exist"}))
		assertReq(op+" unversioned versionId", reqs, err, map[string]string{"kms:Decrypt|arn:aws:s3:::kb/kms": key1})
	}
	// Versioned bucket honors the requested version.
	reqs, err := p.S3KMSRequirements(ctx, reqForKMS("GetObject", nil, map[string]any{"_bucket": "vb", "_key": "k", "versionId": "v1"}))
	assertReq("versioned v1", reqs, err, map[string]string{"kms:Decrypt|arn:aws:s3:::vb/k": key1})
	reqs, err = p.S3KMSRequirements(ctx, reqForKMS("GetObject", nil, map[string]any{"_bucket": "vb", "_key": "k", "versionId": "v2"}))
	assertReq("versioned v2 plain", reqs, err, map[string]string{})
	reqs, err = p.S3KMSRequirements(ctx, reqForKMS("GetObject", nil, map[string]any{"_bucket": "vb", "_key": "k", "versionId": "v3"}))
	assertReq("delete marker", reqs, err, map[string]string{})
	reqs, err = p.S3KMSRequirements(ctx, reqForKMS("GetObject", nil, map[string]any{"_bucket": "vb", "_key": "k", "versionId": "missing"}))
	assertReq("missing version", reqs, err, map[string]string{})
	reqs, err = p.S3KMSRequirements(ctx, reqForKMS("GetObject", nil, map[string]any{"_bucket": "vb", "_key": "k"}))
	assertReq("current version", reqs, err, map[string]string{"kms:Decrypt|arn:aws:s3:::vb/k": key1})

	// Copy sources: absolute ARN, ARN with version query, and unversioned query.
	copyARN := map[string]string{"X-Amz-Copy-Source": "arn:aws:s3:::kb/kms"}
	reqs, err = p.S3KMSRequirements(ctx, reqForKMS("CopyObject", copyARN, map[string]any{"_bucket": "kb", "_key": "dst"}))
	assertReq("copy ARN source", reqs, err, map[string]string{"kms:Decrypt|arn:aws:s3:::kb/kms": key1})
	copyARNVersion := map[string]string{"X-Amz-Copy-Source": "arn:aws:s3:::kb/kms?versionId=stale"}
	reqs, err = p.S3KMSRequirements(ctx, reqForKMS("CopyObject", copyARNVersion, map[string]any{"_bucket": "kb", "_key": "dst"}))
	assertReq("copy ARN unversioned query", reqs, err, map[string]string{"kms:Decrypt|arn:aws:s3:::kb/kms": key1})
	copyVersion := map[string]string{"X-Amz-Copy-Source": "vb/k?versionId=v2"}
	reqs, err = p.S3KMSRequirements(ctx, reqForKMS("CopyObject", copyVersion, map[string]any{"_bucket": "kb", "_key": "dst"}))
	assertReq("copy plain versioned source", reqs, err, map[string]string{})
	copyVersionKMS := map[string]string{"X-Amz-Copy-Source": "vb/k?versionId=v1"}
	reqs, err = p.S3KMSRequirements(ctx, reqForKMS("UploadPartCopy", copyVersionKMS, map[string]any{"_bucket": "kb", "_key": "mp", "uploadId": "u"}))
	assertReq("uploadpartcopy versioned source", reqs, err, map[string]string{"kms:Decrypt|arn:aws:s3:::vb/k": key1})
}

func TestS3KMSRequirementsWriteAlignmentAndMultipart(t *testing.T) {
	p, meta, ctx := newKMSAuthzProvider(t, nil)
	const key1 = "arn:aws:kms:us-east-1:000000000000:key/11111111-1111-4111-8111-111111111111"
	const key2 = "arn:aws:kms:us-east-1:000000000000:key/22222222-2222-4222-8222-222222222222"
	_ = meta.PutObjectMeta(ctx, "kb", "kms", objectstore.ObjectMeta{Key: "kms", Encryption: "aws:kms", KMSKeyID: key1})

	findGen := func(reqs []authz.KMSRequirement) string {
		for _, r := range reqs {
			if r.Action == "kms:GenerateDataKey" {
				return r.KeyRef
			}
		}
		return ""
	}
	// key-id-only header is ignored without x-amz-server-side-encryption.
	reqs, _ := p.S3KMSRequirements(ctx, reqForKMS("PutObject", map[string]string{
		"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": key1,
	}, map[string]any{"_bucket": "kb", "_key": "o"}))
	if len(reqs) != 0 {
		t.Fatalf("key-id-only header should not require KMS: %+v", reqs)
	}
	// key-id-only header + bucket default KMS uses the bucket default key.
	setBucketMeta(t, p, ctx, "kb", map[string]any{"encryption_rule": map[string]any{"Algorithm": "aws:kms", "KMSKeyID": key2}})
	reqs, _ = p.S3KMSRequirements(ctx, reqForKMS("PutObject", map[string]string{
		"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": key1,
	}, map[string]any{"_bucket": "kb", "_key": "o"}))
	if findGen(reqs) != key2 {
		t.Fatalf("key-id-only header with bucket default = %+v, want %s", reqs, key2)
	}
	// CopyObject uses the destination bucket default and decrypts the KMS source.
	reqs, _ = p.S3KMSRequirements(ctx, reqForKMS("CopyObject", map[string]string{
		"X-Amz-Copy-Source": "/kb/kms",
	}, map[string]any{"_bucket": "kb", "_key": "copy-default"}))
	if findGen(reqs) != key2 {
		t.Fatalf("CopyObject destination bucket default = %+v, want %s", reqs, key2)
	}
	foundSourceDecrypt := false
	for _, r := range reqs {
		if r.Action == "kms:Decrypt" && r.KeyRef == key1 && r.ObjectARN == "arn:aws:s3:::kb/kms" {
			foundSourceDecrypt = true
		}
	}
	if !foundSourceDecrypt {
		t.Fatalf("CopyObject missing source decrypt: %+v", reqs)
	}
	// SSE-C ignores bucket default and never requires GenerateDataKey.
	reqs, _ = p.S3KMSRequirements(ctx, reqForKMS("PutObject", map[string]string{
		"X-Amz-Server-Side-Encryption-Customer-Algorithm": "AES256",
	}, map[string]any{"_bucket": "kb", "_key": "o"}))
	if len(reqs) != 0 {
		t.Fatalf("SSE-C should not require KMS: %+v", reqs)
	}
	// SSE-C combined with SSE header is mutually exclusive; no KMS requirement.
	reqs, _ = p.S3KMSRequirements(ctx, reqForKMS("PutObject", map[string]string{
		"X-Amz-Server-Side-Encryption":                    "aws:kms",
		"X-Amz-Server-Side-Encryption-Customer-Algorithm": "AES256",
	}, map[string]any{"_bucket": "kb", "_key": "o"}))
	if len(reqs) != 0 {
		t.Fatalf("SSE-C+SSE mutual exclusion should not require KMS: %+v", reqs)
	}
	// SSE-KMS without key id defaults to alias/aws/s3.
	_ = meta.UpdateBucketMeta(ctx, "kb", map[string]any{"AccountID": "000000000000", "Region": "us-east-1"})
	reqs, _ = p.S3KMSRequirements(ctx, reqForKMS("PutObject", map[string]string{
		"X-Amz-Server-Side-Encryption": "aws:kms",
	}, map[string]any{"_bucket": "kb", "_key": "o"}))
	if findGen(reqs) != "alias/aws/s3" {
		t.Fatalf("SSE-KMS no key id = %+v", reqs)
	}
	// AES256 + ignored key-id header does not require KMS.
	reqs, _ = p.S3KMSRequirements(ctx, reqForKMS("PutObject", map[string]string{
		"X-Amz-Server-Side-Encryption":                "AES256",
		"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": key1,
	}, map[string]any{"_bucket": "kb", "_key": "o"}))
	if len(reqs) != 0 {
		t.Fatalf("AES256 should not require KMS: %+v", reqs)
	}

	// Multipart SSE-KMS upload inherits its key from CreateMultipartUpload.
	createResp, err := p.CreateMultipartUpload(ctx, &model.NormalizedRequest{
		AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{
			"_bucket": "kb", "_key": "mp",
			"_server_side_encryption":                "aws:kms",
			"_server_side_encryption_aws_kms_key_id": key1,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	uploadID, _ := createResp.Data["UploadId"].(string)
	for _, op := range []string{"UploadPart", "CompleteMultipartUpload"} {
		reqs, _ = p.S3KMSRequirements(ctx, reqForKMS(op, nil, map[string]any{"_bucket": "kb", "_key": "mp", "uploadId": uploadID}))
		if len(reqs) != 1 || reqs[0].Action != "kms:Decrypt" || reqs[0].KeyRef != key1 || reqs[0].ObjectARN != "arn:aws:s3:::kb/mp" {
			t.Fatalf("%s multipart requirements = %+v", op, reqs)
		}
	}
	// UploadPartCopy requires decrypt for the upload key plus the KMS source.
	copyReq := reqForKMS("UploadPartCopy", map[string]string{"X-Amz-Copy-Source": "/kb/kms"},
		map[string]any{"_bucket": "kb", "_key": "mp", "uploadId": uploadID})
	reqs, _ = p.S3KMSRequirements(ctx, copyReq)
	if len(reqs) != 2 {
		t.Fatalf("UploadPartCopy multipart requirements = %+v", reqs)
	}
	arns := map[string]bool{}
	for _, r := range reqs {
		if r.Action != "kms:Decrypt" || r.KeyRef != key1 {
			t.Fatalf("UploadPartCopy requirement = %+v", r)
		}
		arns[r.ObjectARN] = true
	}
	if !arns["arn:aws:s3:::kb/mp"] || !arns["arn:aws:s3:::kb/kms"] {
		t.Fatalf("UploadPartCopy object ARNs = %v", arns)
	}

	// CopyObject combines destination GenerateDataKey and source Decrypt.
	copyDestReq := reqForKMS("CopyObject", map[string]string{
		"X-Amz-Copy-Source":                           "/kb/kms",
		"X-Amz-Server-Side-Encryption":                "aws:kms",
		"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id": key2,
	}, map[string]any{"_bucket": "kb", "_key": "dst"})
	reqs, _ = p.S3KMSRequirements(ctx, copyDestReq)
	if len(reqs) != 2 {
		t.Fatalf("CopyObject dest+source requirements = %+v", reqs)
	}
	var gen, dec bool
	for _, r := range reqs {
		if r.Action == "kms:GenerateDataKey" && r.KeyRef == key2 && r.ObjectARN == "arn:aws:s3:::kb/dst" {
			gen = true
		}
		if r.Action == "kms:Decrypt" && r.KeyRef == key1 && r.ObjectARN == "arn:aws:s3:::kb/kms" {
			dec = true
		}
	}
	if !gen || !dec {
		t.Fatalf("CopyObject requirements gen=%v dec=%v: %+v", gen, dec, reqs)
	}
}

func TestS3PublicPolicyDetectionNotPrincipalAndWildcardAccount(t *testing.T) {
	publicDocs := []string{
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","NotPrincipal":{"AWS":"arn:aws:iam::111111111111:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}]}`,
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::*:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}]}`,
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"*"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}]}`,
	}
	for _, doc := range publicDocs {
		if !s3PolicyDocumentIsPublic(doc) {
			t.Fatalf("expected public policy: %s", doc)
		}
	}
	privateDocs := []string{
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"111111111111"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}]}`,
		`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","NotPrincipal":{"AWS":"*"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}]}`,
	}
	for _, doc := range privateDocs {
		if s3PolicyDocumentIsPublic(doc) {
			t.Fatalf("expected non-public policy: %s", doc)
		}
	}
	// RestrictPublicBuckets drops Allow+NotPrincipal and wildcard account grants.
	pol, err := authzpolicy.ParsePolicy(publicDocs[0]+``, authzpolicy.PolicyIdentity{Kind: authzpolicy.PolicyKindResource, Name: "p"})
	if err != nil {
		t.Fatal(err)
	}
	filtered := filterPublicBucketPolicy(pol, "000000000000", "111111111111")
	if len(filtered.Document.Statement) != 0 {
		t.Fatalf("NotPrincipal Allow not filtered: %+v", filtered.Document.Statement)
	}
	pol, _ = authzpolicy.ParsePolicy(publicDocs[1], authzpolicy.PolicyIdentity{Kind: authzpolicy.PolicyKindResource, Name: "p"})
	filtered = filterPublicBucketPolicy(pol, "000000000000", "111111111111")
	if len(filtered.Document.Statement) != 0 {
		t.Fatalf("wildcard account Allow not filtered: %+v", filtered.Document.Statement)
	}
}

func TestS3BucketPolicyValidationAndMalformedStoredPolicy(t *testing.T) {
	p, _ := newAuthzTestProvider(t)
	ctx := context.Background()
	valid := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"000000000000"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::public-bucket/*"}]}`
	if _, err := p.PutBucketPolicy(ctx, &model.NormalizedRequest{AccountID: "000000000000", Params: map[string]any{"_bucket": "public-bucket", "_body": []byte(valid)}}); err != nil {
		t.Fatalf("valid policy rejected: %v", err)
	}
	for _, bad := range []string{
		`{not-json`,
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::public-bucket/*"}]}`,
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject"}]}`,
	} {
		_, err := p.PutBucketPolicy(ctx, &model.NormalizedRequest{AccountID: "000000000000", Params: map[string]any{"_bucket": "public-bucket", "_body": []byte(bad)}})
		pe, ok := err.(*model.ProviderError)
		if !ok || pe.Code != "MalformedPolicy" || pe.HTTPStatus != 400 {
			t.Fatalf("malformed policy %q err = %v, want MalformedPolicy 400", bad, err)
		}
	}
	// Existing valid policy is preserved after rejected updates.
	resp, err := p.GetBucketPolicy(ctx, &model.NormalizedRequest{AccountID: "000000000000", Params: map[string]any{"_bucket": "public-bucket"}})
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := resp.Data["_raw_json"].(string); got != valid {
		t.Fatalf("valid policy overwritten after malformed update: %q", got)
	}
	// A malformed legacy stored policy is ignored rather than locking the bucket.
	setBucketMeta(t, p, ctx, "public-bucket", map[string]any{"policy": "{broken"})
	policies, err := p.PoliciesFor(ctx, authzpolicy.Request{Action: "s3:GetObject", Resource: "arn:aws:s3:::public-bucket/key", Principal: authzpolicy.PrincipalContext{}})
	if err != nil {
		t.Fatalf("malformed stored policy returned error: %v", err)
	}
	for _, pol := range policies {
		if pol.Raw == "{broken" {
			t.Fatal("malformed stored policy was returned to evaluator")
		}
	}
}

func TestS3ACLBucketOwnerGrantsCanonicalUserAndGrants(t *testing.T) {
	ctx := context.Background()
	meta := s3impl.NewMemoryS3ObjectMetaStore()
	p := New(meta, blobfs.NewMemoryBlobStore())
	_ = meta.CreateBucket(ctx, "xb", map[string]any{"AccountID": "111111111111"})

	checkACL := func(name, aclJSON, grantID, permission string) {
		t.Helper()
		acl, ok := parseStoredACL(aclJSON)
		if !ok {
			t.Fatalf("%s: invalid ACL JSON", name)
		}
		for _, g := range acl.Grants {
			if g.Grantee.ID == grantID && strings.EqualFold(g.Permission, permission) {
				return
			}
		}
		t.Fatalf("%s: missing %s %s in %s", name, permission, grantID, aclJSON)
	}
	// Canned bucket-owner grants target the bucket owner, not the uploader.
	aclFull := resolveACLWithBucketOwner("bucket-owner-full-control", "000000000000", "111111111111")
	checkACL("bucket-owner-full-control", aclFull, "000000000000", "FULL_CONTROL")
	checkACL("bucket-owner-full-control", aclFull, "111111111111", "FULL_CONTROL")
	aclRead := resolveACLWithBucketOwner("bucket-owner-read", "000000000000", "111111111111")
	checkACL("bucket-owner-read", aclRead, "111111111111", "READ")

	// Cross-account PutObject and CopyObject with bucket-owner-full-control.
	_, err := p.PutObject(ctx, &model.NormalizedRequest{
		AccountID: "000000000000",
		Params:    map[string]any{"_bucket": "xb", "_key": "up", "_acl": "bucket-owner-full-control", "_body": []byte("x")},
	})
	if err != nil {
		t.Fatal(err)
	}
	m, _ := meta.GetObjectMeta(ctx, "xb", "up")
	checkACL("cross-account PutObject", m.ACL, "111111111111", "FULL_CONTROL")
	_, err = p.CopyObject(ctx, &model.NormalizedRequest{
		AccountID: "000000000000",
		Params:    map[string]any{"_bucket": "xb", "_key": "cp", "_copy_source": "/xb/up", "_acl": "bucket-owner-full-control"},
	})
	if err != nil {
		t.Fatal(err)
	}
	m, _ = meta.GetObjectMeta(ctx, "xb", "cp")
	checkACL("cross-account CopyObject", m.ACL, "111111111111", "FULL_CONTROL")

	// x-amz-grant-* headers (codec params) produce ACL grants.
	_, err = p.PutObject(ctx, &model.NormalizedRequest{
		AccountID: "111111111111",
		Params: map[string]any{
			"_bucket": "xb", "_key": "granted", "_body": []byte("x"),
			"_grant_read": `id="111111111111", uri="http://acs.amazonaws.com/groups/global/AllUsers"`,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	m, _ = meta.GetObjectMeta(ctx, "xb", "granted")
	checkACL("grant read id", m.ACL, "111111111111", "READ")
	acl, _ := parseStoredACL(m.ACL)
	foundAll := false
	for _, g := range acl.Grants {
		if strings.Contains(g.Grantee.URI, "AllUsers") && g.Permission == "READ" {
			foundAll = true
		}
	}
	if !foundAll {
		t.Fatalf("grant header AllUsers missing: %s", m.ACL)
	}
	if _, err := p.PutObject(ctx, &model.NormalizedRequest{
		AccountID: "111111111111",
		Params:    map[string]any{"_bucket": "xb", "_key": "bad", "_body": []byte("x"), "_grant_read": "bogus"},
	}); err == nil {
		t.Fatal("malformed grant header accepted")
	} else if pe, ok := err.(*model.ProviderError); !ok || pe.Code != "InvalidArgument" || pe.HTTPStatus != 400 {
		t.Fatalf("malformed grant err = %v", err)
	}
	if _, err := p.PutObject(ctx, &model.NormalizedRequest{
		AccountID: "111111111111",
		Params:    map[string]any{"_bucket": "xb", "_key": "both", "_body": []byte("x"), "_acl": "private", "_grant_read": "id=111111111111"},
	}); err == nil {
		t.Fatal("canned + grant headers accepted together")
	}
	// Public grant header is rejected under BlockPublicAcls.
	setBucketMeta(t, p, ctx, "xb", map[string]any{
		"public_access_block": `<PublicAccessBlockConfiguration><BlockPublicAcls>true</BlockPublicAcls></PublicAccessBlockConfiguration>`,
	})
	if _, err := p.PutObject(ctx, &model.NormalizedRequest{
		AccountID: "111111111111",
		Params:    map[string]any{"_bucket": "xb", "_key": "pubgrant", "_body": []byte("x"), "_grant_read": `uri="http://acs.amazonaws.com/groups/global/AllUsers"`},
	}); err == nil {
		t.Fatal("public grant header accepted under BlockPublicAcls")
	} else if pe, ok := err.(*model.ProviderError); !ok || pe.Code != "AccessDenied" {
		t.Fatalf("public grant error = %v", err)
	}

	// CanonicalUser ACL grant matches a principal with the canonical ID populated.
	setBucketMeta(t, p, ctx, "xb", map[string]any{"public_access_block": ""})
	_, err = p.PutObject(ctx, &model.NormalizedRequest{
		AccountID: "111111111111",
		Params: map[string]any{
			"_bucket": "xb", "_key": "canon", "_body": []byte("x"),
			"_grant_read": `id="canonical-user-xyz"`,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	principal := authzpolicy.PrincipalContext{AccountID: "000000000000", ARN: "arn:aws:iam::000000000000:user/u", Type: authzpolicy.PrincipalTypeUser, CanonicalUser: "canonical-user-xyz"}
	allowIdentity, _ := authzpolicy.ParsePolicy(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`,
		authzpolicy.PolicyIdentity{Kind: authzpolicy.PolicyKindInline, Name: "allow"})
	ev := &authzpolicy.Evaluator{ResourcePolicyProvider: p}
	dec := ev.Evaluate(authzpolicy.EvaluationInput{
		Request:   authzpolicy.Request{Action: "s3:GetObject", Resource: "arn:aws:s3:::xb/canon", Principal: principal},
		Identity:  authzpolicy.IdentityPolicies{Identity: []authzpolicy.Policy{allowIdentity}},
		GoContext: ctx,
	})
	if !dec.Allowed {
		t.Fatalf("canonical-user ACL grant not matched: %+v", dec)
	}
	// authz.Principal derives CanonicalUser from account ID for credentials.
	derived := authz.Principal{Kind: authz.PrincipalUser, AccountID: "111111111111", ARN: "arn:aws:iam::111111111111:user/u"}.ToPolicyContext()
	if derived.CanonicalUser != "111111111111" {
		t.Fatalf("derived CanonicalUser = %q", derived.CanonicalUser)
	}
}

func TestS3CopyObjectAndBucketOwnerEnforcedACLChecks(t *testing.T) {
	ctx := context.Background()
	meta := s3impl.NewMemoryS3ObjectMetaStore()
	p := New(meta, blobfs.NewMemoryBlobStore())
	_ = meta.CreateBucket(ctx, "eb", map[string]any{"AccountID": "111111111111"})
	_, _ = p.PutObject(ctx, &model.NormalizedRequest{AccountID: "111111111111", Params: map[string]any{"_bucket": "eb", "_key": "src", "_body": []byte("x")}})
	setBucketMeta(t, p, ctx, "eb", map[string]any{
		"public_access_block": `<PublicAccessBlockConfiguration><BlockPublicAcls>true</BlockPublicAcls></PublicAccessBlockConfiguration>`,
	})
	if _, err := p.CopyObject(ctx, &model.NormalizedRequest{
		AccountID: "111111111111",
		Params:    map[string]any{"_bucket": "eb", "_key": "dst", "_copy_source": "/eb/src", "_acl": "public-read"},
	}); err == nil {
		t.Fatal("CopyObject public-read accepted under BlockPublicAcls")
	} else if pe, ok := err.(*model.ProviderError); !ok || pe.Code != "AccessDenied" {
		t.Fatalf("CopyObject BlockPublicAcls err = %v", err)
	}

	// BucketOwnerEnforced: XML body BucketAcl rejected; PutObject/CopyObject ACLs.
	setBucketMeta(t, p, ctx, "eb", map[string]any{
		"public_access_block": "<PublicAccessBlockConfiguration/>",
		"ownership_controls":  "BucketOwnerEnforced",
	})
	xmlACL := []byte(`<AccessControlPolicy><Owner><ID>111111111111</ID></Owner><AccessControlList><Grant><Grantee xsi:type="CanonicalUser"><ID>111111111111</ID></Grantee><Permission>FULL_CONTROL</Permission></Grant></AccessControlList></AccessControlPolicy>`)
	if _, err := p.PutBucketAcl(ctx, &model.NormalizedRequest{
		AccountID: "111111111111", Params: map[string]any{"_bucket": "eb", "_body": xmlACL},
	}); err == nil {
		t.Fatal("PutBucketAcl XML body accepted under BucketOwnerEnforced")
	} else if pe, ok := err.(*model.ProviderError); !ok || pe.Code != "AccessControlListNotSupported" || pe.HTTPStatus != 400 {
		t.Fatalf("PutBucketAcl XML BOE err = %v", err)
	}
	// Existing concurrency contract: canned bucket-owner-full-control accepted.
	if _, err := p.PutBucketAcl(ctx, &model.NormalizedRequest{
		AccountID: "111111111111", Params: map[string]any{"_bucket": "eb", "_acl": "bucket-owner-full-control"},
	}); err != nil {
		t.Fatalf("PutBucketAcl bucket-owner-full-control under BOE failed: %v", err)
	}
	if _, err := p.PutObject(ctx, &model.NormalizedRequest{
		AccountID: "111111111111", Params: map[string]any{"_bucket": "eb", "_key": "boe-acl", "_body": []byte("x"), "_acl": "public-read"},
	}); err == nil {
		t.Fatal("PutObject public-read accepted under BucketOwnerEnforced")
	} else if pe, ok := err.(*model.ProviderError); !ok || pe.Code != "AccessControlListNotSupported" || pe.HTTPStatus != 400 {
		t.Fatalf("PutObject BOE ACL err = %v", err)
	}
	if _, err := p.PutObject(ctx, &model.NormalizedRequest{
		AccountID: "111111111111", Params: map[string]any{"_bucket": "eb", "_key": "boe-ok", "_body": []byte("x")},
	}); err != nil {
		t.Fatalf("PutObject without ACL under BOE failed: %v", err)
	}
	if _, err := p.CopyObject(ctx, &model.NormalizedRequest{
		AccountID: "111111111111",
		Params:    map[string]any{"_bucket": "eb", "_key": "boe-copy", "_copy_source": "/eb/boe-ok", "_acl": "public-read"},
	}); err == nil {
		t.Fatal("CopyObject public-read accepted under BucketOwnerEnforced")
	} else if pe, ok := err.(*model.ProviderError); !ok || pe.Code != "AccessControlListNotSupported" {
		t.Fatalf("CopyObject BOE ACL err = %v", err)
	}
}

func TestS3VersionedMetaUpdatesStayInSyncAndSerialize(t *testing.T) {
	ctx := context.Background()
	meta := s3impl.NewMemoryS3ObjectMetaStore()
	p := New(meta, blobfs.NewMemoryBlobStore())
	_ = meta.CreateBucket(ctx, "vb", map[string]any{"AccountID": "000000000000"})
	_ = meta.SetBucketVersioning(ctx, "vb", objectstore.VersioningEnabled)
	_, err := p.PutObject(ctx, &model.NormalizedRequest{
		AccountID: "000000000000", Params: map[string]any{"_bucket": "vb", "_key": "k", "_body": []byte("data")},
	})
	if err != nil {
		t.Fatal(err)
	}
	cur, err := meta.GetObjectMeta(ctx, "vb", "k")
	if err != nil || cur.VersionID == "" {
		t.Fatalf("current meta = %+v err=%v", cur, err)
	}

	// Update tags on the current object; the version record must stay in sync.
	if _, err := p.PutObjectTagging(ctx, &model.NormalizedRequest{
		AccountID: "000000000000", Params: map[string]any{
			"_bucket": "vb", "_key": "k",
			"_body": []byte(`<Tagging><TagSet><Tag><Key>env</Key><Value>prod</Value></Tag></TagSet></Tagging>`),
		},
	}); err != nil {
		t.Fatal(err)
	}
	ver, err := meta.GetObjectVersion(ctx, "vb", "k", cur.VersionID)
	if err != nil || ver.Tags["env"] != "prod" {
		t.Fatalf("version tags after current tag update = %+v err=%v", ver, err)
	}

	// PutObjectAcl on current updates the version record ACL as well.
	if _, err := p.PutObjectAcl(ctx, &model.NormalizedRequest{
		AccountID: "000000000000", Params: map[string]any{"_bucket": "vb", "_key": "k", "_acl": "public-read"},
	}); err != nil {
		t.Fatal(err)
	}
	ver, _ = meta.GetObjectVersion(ctx, "vb", "k", cur.VersionID)
	if !strings.Contains(ver.ACL, "AllUsers") {
		t.Fatalf("version ACL not synced: %s", ver.ACL)
	}

	// Concurrent tag and ACL updates on the current object must not lose either.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _ = p.PutObjectTagging(ctx, &model.NormalizedRequest{
				AccountID: "000000000000", Params: map[string]any{
					"_bucket": "vb", "_key": "k",
					"_body": []byte(`<Tagging><TagSet><Tag><Key>env</Key><Value>prod</Value></Tag></TagSet></Tagging>`),
				},
			})
		}()
		go func() {
			defer wg.Done()
			_, _ = p.PutObjectAcl(ctx, &model.NormalizedRequest{
				AccountID: "000000000000", Params: map[string]any{"_bucket": "vb", "_key": "k", "_acl": "public-read"},
			})
		}()
	}
	wg.Wait()
	final, err := meta.GetObjectMeta(ctx, "vb", "k")
	if err != nil {
		t.Fatal(err)
	}
	if final.Tags["env"] != "prod" || !strings.Contains(final.ACL, "AllUsers") {
		t.Fatalf("concurrent updates lost data: tags=%v acl=%s", final.Tags, final.ACL)
	}
}

func TestS3ResourceTagsLookupBucketAndObject(t *testing.T) {
	ctx := context.Background()
	p, _ := newAuthzTestProvider(t)
	if _, err := p.PutObject(ctx, &model.NormalizedRequest{
		AccountID: "000000000000",
		Params:    map[string]any{"_bucket": "public-bucket", "_key": "tagged", "_body": []byte("x"), "_tagging": "env=prod&team=data"},
	}); err != nil {
		t.Fatal(err)
	}
	tags, err := p.ResourceTagsForARN(ctx, "arn:aws:s3:::public-bucket/tagged")
	if err != nil || tags["env"] != "prod" || tags["team"] != "data" {
		t.Fatalf("object tags = %v, %v", tags, err)
	}
	setBucketMeta(t, p, ctx, "public-bucket", map[string]any{"tags": map[string]any{"owner": "platform"}})
	btags, err := p.ResourceTagsForARN(ctx, "arn:aws:s3:::public-bucket")
	if err != nil || btags["owner"] != "platform" {
		t.Fatalf("bucket tags = %v, %v", btags, err)
	}
	if missing, err := p.ResourceTagsForARN(ctx, "arn:aws:s3:::public-bucket/missing"); err != nil || len(missing) != 0 {
		t.Fatalf("missing object tags = %v, %v", missing, err)
	}
}
