package object

import (
	"encoding/base64"
	"testing"

	"jaiscloud/internal/model"
)

func TestS3KMSRequirementsBucketKeyAndEncryptionContext(t *testing.T) {
	p, meta, ctx := newKMSAuthzProvider(t, nil)
	const key1 = "arn:aws:kms:us-east-1:000000000000:key/11111111-1111-4111-8111-111111111111"
	const key2 = "arn:aws:kms:us-east-1:000000000000:key/22222222-2222-4222-8222-222222222222"
	if err := meta.CreateBucket(ctx, "bkdef", map[string]any{"AccountID": "000000000000", "Region": "us-east-1"}); err != nil {
		t.Fatal(err)
	}
	ctxBlue := base64.StdEncoding.EncodeToString([]byte(`{"tenant":"blue"}`))

	// Request header enables the S3 Bucket Key and supplies extra encryption
	// context pairs; the object ARN is retained for diagnostics while the
	// requirement carries the bucket-key and context metadata.
	reqs, err := p.S3KMSRequirements(ctx, reqForKMS("PutObject", map[string]string{
		"X-Amz-Server-Side-Encryption":                    "aws:kms",
		"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id":     key1,
		"X-Amz-Server-Side-Encryption-Bucket-Key-Enabled": "true",
		"X-Amz-Server-Side-Encryption-Context":            ctxBlue,
	}, map[string]any{"_bucket": "kb", "_key": "bk"}))
	if err != nil || len(reqs) != 1 {
		t.Fatalf("bucket-key PutObject requirements = %+v, err=%v", reqs, err)
	}
	if reqs[0].Action != "kms:GenerateDataKey" || reqs[0].ObjectARN != "arn:aws:s3:::kb/bk" ||
		!reqs[0].BucketKeyEnabled || reqs[0].EncryptionContext["tenant"] != "blue" {
		t.Fatalf("bucket-key PutObject requirement = %+v", reqs[0])
	}

	// Provider stores the bucket-key flag and encryption context on the object;
	// reads and copy sources recover them through S3KMSRequirements.
	resp, err := p.PutObject(ctx, &model.NormalizedRequest{
		Service: "s3", Action: "PutObject", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{
			"_bucket": "kb", "_key": "bkstored", "_body": []byte("data"),
			"_server_side_encryption":                    "aws:kms",
			"_server_side_encryption_aws_kms_key_id":     key1,
			"_server_side_encryption_bucket_key_enabled": "true",
			"_server_side_encryption_context":            ctxBlue,
		},
	})
	if err != nil {
		t.Fatalf("PutObject bucket key: %v", err)
	}
	if resp.Data["_sse_bucket_key_enabled"] != true {
		t.Fatalf("PutObject bucket-key response = %v", resp.Data)
	}
	for _, op := range []string{"GetObject", "HeadObject"} {
		reqs, err = p.S3KMSRequirements(ctx, reqForKMS(op, nil, map[string]any{"_bucket": "kb", "_key": "bkstored"}))
		if err != nil || len(reqs) != 1 {
			t.Fatalf("%s bucket-key requirements = %+v, err=%v", op, reqs, err)
		}
		if !reqs[0].BucketKeyEnabled || reqs[0].EncryptionContext["tenant"] != "blue" {
			t.Fatalf("%s lost bucket-key/context metadata: %+v", op, reqs[0])
		}
	}

	// Bucket default BucketKeyEnabled applies without a request header, and an
	// explicit request false overrides it.
	cfg := []byte(`<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault>` +
		`<SSEAlgorithm>aws:kms</SSEAlgorithm><KMSMasterKeyID>` + key2 + `</KMSMasterKeyID>` +
		`</ApplyServerSideEncryptionByDefault><BucketKeyEnabled>true</BucketKeyEnabled></Rule></ServerSideEncryptionConfiguration>`)
	if _, err := p.PutBucketEncryption(ctx, &model.NormalizedRequest{
		Service: "s3", Action: "PutBucketEncryption", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{"_bucket": "bkdef", "_body": cfg},
	}); err != nil {
		t.Fatalf("PutBucketEncryption: %v", err)
	}
	reqs, err = p.S3KMSRequirements(ctx, reqForKMS("PutObject", nil, map[string]any{"_bucket": "bkdef", "_key": "default-bk"}))
	if err != nil || len(reqs) != 1 || !reqs[0].BucketKeyEnabled || reqs[0].KeyRef != key2 {
		t.Fatalf("bucket default BucketKeyEnabled requirements = %+v, err=%v", reqs, err)
	}
	reqs, err = p.S3KMSRequirements(ctx, reqForKMS("PutObject", map[string]string{
		"X-Amz-Server-Side-Encryption-Bucket-Key-Enabled": "false",
	}, map[string]any{"_bucket": "bkdef", "_key": "override-bk"}))
	if err != nil || len(reqs) != 1 || reqs[0].BucketKeyEnabled {
		t.Fatalf("explicit bucket-key false override = %+v, err=%v", reqs, err)
	}
	// Actual provider write under bucket default stores the flag for reads.
	if _, err := p.PutObject(ctx, &model.NormalizedRequest{
		Service: "s3", Action: "PutObject", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{"_bucket": "bkdef", "_key": "default-obj", "_body": []byte("x")},
	}); err != nil {
		t.Fatalf("PutObject bucket default: %v", err)
	}
	reqs, err = p.S3KMSRequirements(ctx, reqForKMS("GetObject", nil, map[string]any{"_bucket": "bkdef", "_key": "default-obj"}))
	if err != nil || len(reqs) != 1 || !reqs[0].BucketKeyEnabled {
		t.Fatalf("GetObject bucket default BucketKeyEnabled = %+v, err=%v", reqs, err)
	}

	// Multipart upload records bucket-key/context selection at create time and
	// carries it through UploadPart, CompleteMultipartUpload and final metadata.
	createResp, err := p.CreateMultipartUpload(ctx, &model.NormalizedRequest{
		Service: "s3", Action: "CreateMultipartUpload", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{
			"_bucket": "kb", "_key": "mpbk",
			"_server_side_encryption":                    "aws:kms",
			"_server_side_encryption_aws_kms_key_id":     key1,
			"_server_side_encryption_bucket_key_enabled": "true",
			"_server_side_encryption_context":            ctxBlue,
		},
	})
	if err != nil {
		t.Fatalf("CreateMultipartUpload: %v", err)
	}
	uploadID, _ := createResp.Data["UploadId"].(string)
	for _, op := range []string{"UploadPart", "CompleteMultipartUpload"} {
		reqs, err = p.S3KMSRequirements(ctx, reqForKMS(op, nil, map[string]any{"_bucket": "kb", "_key": "mpbk", "uploadId": uploadID}))
		if err != nil || len(reqs) != 1 || !reqs[0].BucketKeyEnabled || reqs[0].EncryptionContext["tenant"] != "blue" {
			t.Fatalf("%s multipart bucket-key requirements = %+v, err=%v", op, reqs, err)
		}
	}
	if _, err := p.UploadPart(ctx, &model.NormalizedRequest{
		Service: "s3", Action: "UploadPart", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{"_bucket": "kb", "_key": "mpbk", "uploadId": uploadID, "partNumber": 1, "_body": []byte("part")},
	}); err != nil {
		t.Fatalf("UploadPart: %v", err)
	}
	if _, err := p.CompleteMultipartUpload(ctx, &model.NormalizedRequest{
		Service: "s3", Action: "CompleteMultipartUpload", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{"_bucket": "kb", "_key": "mpbk", "uploadId": uploadID},
	}); err != nil {
		t.Fatalf("CompleteMultipartUpload: %v", err)
	}
	reqs, err = p.S3KMSRequirements(ctx, reqForKMS("GetObject", nil, map[string]any{"_bucket": "kb", "_key": "mpbk"}))
	if err != nil || len(reqs) != 1 || !reqs[0].BucketKeyEnabled || reqs[0].EncryptionContext["tenant"] != "blue" {
		t.Fatalf("completed multipart lost bucket-key/context: %+v, err=%v", reqs, err)
	}

	// Destination CopyObject stores the destination request context/bucket key
	// without copying the source's encryption context.
	srcCtx := base64.StdEncoding.EncodeToString([]byte(`{"tenant":"source"}`))
	if _, err := p.PutObject(ctx, &model.NormalizedRequest{
		Service: "s3", Action: "PutObject", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{
			"_bucket": "kb", "_key": "srcctx", "_body": []byte("src"),
			"_server_side_encryption":                "aws:kms",
			"_server_side_encryption_aws_kms_key_id": key1,
			"_server_side_encryption_context":        srcCtx,
		},
	}); err != nil {
		t.Fatalf("PutObject source context: %v", err)
	}
	copyResp, err := p.CopyObject(ctx, &model.NormalizedRequest{
		Service: "s3", Action: "CopyObject", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{
			"_bucket": "kb", "_key": "dstctx", "_copy_source": "/kb/srcctx",
			"_server_side_encryption":                    "aws:kms",
			"_server_side_encryption_aws_kms_key_id":     key1,
			"_server_side_encryption_bucket_key_enabled": "true",
			"_server_side_encryption_context":            ctxBlue,
		},
	})
	if err != nil {
		t.Fatalf("CopyObject: %v", err)
	}
	if copyResp.Data["_sse_bucket_key_enabled"] != true {
		t.Fatalf("CopyObject bucket-key response = %v", copyResp.Data)
	}
	reqs, err = p.S3KMSRequirements(ctx, reqForKMS("GetObject", nil, map[string]any{"_bucket": "kb", "_key": "dstctx"}))
	if err != nil || len(reqs) != 1 || !reqs[0].BucketKeyEnabled || reqs[0].EncryptionContext["tenant"] != "blue" {
		t.Fatalf("copy destination context = %+v, err=%v", reqs, err)
	}
	if reqs[0].EncryptionContext["tenant"] == "source" {
		t.Fatalf("copy destination inherited source encryption context: %+v", reqs[0].EncryptionContext)
	}

	// UploadPartCopy evaluates both upload-key and source-key Decrypt calls even
	// when they resolve to the same action/key/object but differ in context.
	uploadCtx := base64.StdEncoding.EncodeToString([]byte(`{"tenant":"upload"}`))
	if _, err := p.PutObject(ctx, &model.NormalizedRequest{
		Service: "s3", Action: "PutObject", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{
			"_bucket": "kb", "_key": "dup", "_body": []byte("source"),
			"_server_side_encryption":                "aws:kms",
			"_server_side_encryption_aws_kms_key_id": key1,
			"_server_side_encryption_context":        srcCtx,
		},
	}); err != nil {
		t.Fatalf("PutObject dup source: %v", err)
	}
	dupCreate, err := p.CreateMultipartUpload(ctx, &model.NormalizedRequest{
		Service: "s3", Action: "CreateMultipartUpload", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{
			"_bucket": "kb", "_key": "dup",
			"_server_side_encryption":                "aws:kms",
			"_server_side_encryption_aws_kms_key_id": key1,
			"_server_side_encryption_context":        uploadCtx,
		},
	})
	if err != nil {
		t.Fatalf("CreateMultipartUpload dup: %v", err)
	}
	dupUploadID, _ := dupCreate.Data["UploadId"].(string)
	reqs, err = p.S3KMSRequirements(ctx, reqForKMS("UploadPartCopy", map[string]string{
		"X-Amz-Copy-Source": "/kb/dup",
	}, map[string]any{"_bucket": "kb", "_key": "dup", "uploadId": dupUploadID}))
	if err != nil || len(reqs) != 2 {
		t.Fatalf("UploadPartCopy context-dedup requirements = %+v, err=%v", reqs, err)
	}
	seenTenants := map[string]bool{}
	for _, r := range reqs {
		if r.Action != "kms:Decrypt" || r.KeyRef != key1 || r.ObjectARN != "arn:aws:s3:::kb/dup" {
			t.Fatalf("UploadPartCopy requirement = %+v", r)
		}
		seenTenants[r.EncryptionContext["tenant"]] = true
	}
	if !seenTenants["source"] || !seenTenants["upload"] {
		t.Fatalf("UploadPartCopy contexts = %v, reqs=%+v", seenTenants, reqs)
	}
}
