package object

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	objectstore "jaiscloud/internal/aws/store/object"
	s3impl "jaiscloud/internal/aws/store/s3"
	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/model"
)

// The S3 emulator stores object bytes unencrypted and emulates SSE through
// metadata: the selected algorithm, KMS key ID and the SSE-C key's MD5 are
// recorded, echoed on reads, and the SSE-C key is required to read. These
// tests pin that contract for every read and write path.

// sseKey is an SSE-C key with its base64 encoding and base64 MD5.
type sseKey struct{ b64, md5 string }

func newSSEKey(fill byte) sseKey {
	k := bytes.Repeat([]byte{fill}, 32)
	sum := md5.Sum(k)
	return sseKey{
		b64: base64.StdEncoding.EncodeToString(k),
		md5: base64.StdEncoding.EncodeToString(sum[:]),
	}
}

// withSSEC adds the SSE-C request params for k under prefix ("_" for the
// object's own key, "_copy_source_" for a copy source).
func withSSEC(params map[string]any, prefix string, k sseKey) map[string]any {
	params[prefix+"server_side_encryption_customer_algorithm"] = "AES256"
	params[prefix+"server_side_encryption_customer_key"] = k.b64
	params[prefix+"server_side_encryption_customer_key_md5"] = k.md5
	return params
}

func newSSEProvider(t *testing.T) (*ObjectProvider, *s3impl.MemoryS3ObjectMetaStore, blobfs.BlobStore) {
	t.Helper()
	ctx := context.Background()
	meta := s3impl.NewMemoryS3ObjectMetaStore()
	blobs := blobfs.NewMemoryBlobStore()
	p := New(meta, blobs)
	for _, b := range []string{"b", "dst"} {
		if err := meta.CreateBucket(ctx, b, nil); err != nil {
			t.Fatal(err)
		}
	}
	return p, meta, blobs
}

// streamingPut stores body through the streaming PutObject path.
func streamingPut(t *testing.T, p *ObjectProvider, params map[string]any, body []byte) *model.ProviderResponse {
	t.Helper()
	params["_streaming"] = true
	req, _ := http.NewRequest(http.MethodPut, "http://localhost/b/k", bytes.NewReader(body))
	resp, err := p.PutObject(context.Background(), &model.NormalizedRequest{Params: params, Raw: req})
	if err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	return resp
}

func readBody(t *testing.T, resp *model.ProviderResponse) []byte {
	t.Helper()
	rc, ok := resp.Data["_stream"].(io.ReadCloser)
	if !ok {
		t.Fatalf("no _stream in response: %v", resp.Data)
	}
	defer rc.Close()
	b, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func wantProviderError(t *testing.T, err error, code string, status int) {
	t.Helper()
	var pe *model.ProviderError
	if !errors.As(err, &pe) {
		t.Fatalf("want %s/%d, got %v", code, status, err)
	}
	if pe.Code != code || pe.HTTPStatus != status {
		t.Fatalf("want %s/%d, got %s/%d (%s)", code, status, pe.Code, pe.HTTPStatus, pe.Message)
	}
}

func TestSSEC_RoundTripAndReadErrors(t *testing.T) {
	ctx := context.Background()
	p, _, blobs := newSSEProvider(t)
	key, other := newSSEKey(1), newSSEKey(2)
	body := []byte(strings.Repeat("customer-key object ", 1000))

	resp := streamingPut(t, p, withSSEC(map[string]any{"_bucket": "b", "_key": "k"}, "_", key), body)
	if resp.Data["_ssec_algo"] != "AES256" || resp.Data["_ssec_key_md5"] != key.md5 {
		t.Fatalf("put response lacks SSE-C headers: %v", resp.Data)
	}
	// The emulator stores the bytes as sent; SSE-C is a metadata contract.
	stored, err := blobs.Get(ctx, "b", "k")
	if err != nil || !bytes.Equal(stored, body) {
		t.Fatalf("stored blob differs from the plaintext (err=%v)", err)
	}

	get := func(params map[string]any) (*model.ProviderResponse, error) {
		params["_bucket"], params["_key"] = "b", "k"
		return p.GetObject(ctx, &model.NormalizedRequest{Params: params})
	}
	head := func(params map[string]any) (*model.ProviderResponse, error) {
		params["_bucket"], params["_key"] = "b", "k"
		return p.HeadObject(ctx, &model.NormalizedRequest{Params: params})
	}

	// Correct key: GET returns the bytes and echoes the SSE-C headers.
	r, err := get(withSSEC(map[string]any{}, "_", key))
	if err != nil {
		t.Fatalf("GET with key: %v", err)
	}
	if got := readBody(t, r); !bytes.Equal(got, body) {
		t.Fatal("GET with key returned different bytes")
	}
	if r.Data["_ssec_key_md5"] != key.md5 {
		t.Fatalf("GET lacks SSE-C MD5 header: %v", r.Data)
	}
	// The key and algorithm without the MD5 header are accepted.
	if _, err := get(map[string]any{
		"_server_side_encryption_customer_algorithm": "AES256",
		"_server_side_encryption_customer_key":       key.b64,
	}); err != nil {
		t.Fatalf("GET with key only: %v", err)
	}
	// Correct key: HEAD succeeds.
	if _, err := head(withSSEC(map[string]any{}, "_", key)); err != nil {
		t.Fatalf("HEAD with key: %v", err)
	}

	for _, tc := range []struct {
		name   string
		params map[string]any
		code   string
		status int
	}{
		{"no key", map[string]any{}, "InvalidRequest", 400},
		{"wrong key", withSSEC(map[string]any{}, "_", other), "AccessDenied", 403},
		{"md5 only", map[string]any{"_server_side_encryption_customer_key_md5": key.md5}, "InvalidRequest", 400},
		{"key without algorithm", map[string]any{"_server_side_encryption_customer_key": key.b64}, "InvalidArgument", 400},
		{"wrong algorithm", map[string]any{
			"_server_side_encryption_customer_algorithm": "AES128",
			"_server_side_encryption_customer_key":       key.b64,
		}, "InvalidArgument", 400},
		{"key and md5 disagree", map[string]any{
			"_server_side_encryption_customer_key":     key.b64,
			"_server_side_encryption_customer_key_md5": other.md5,
		}, "InvalidArgument", 400},
		{"malformed key", map[string]any{"_server_side_encryption_customer_key": "not-base64!"}, "InvalidArgument", 400},
	} {
		t.Run("GET "+tc.name, func(t *testing.T) {
			_, err := get(copyParams(tc.params))
			wantProviderError(t, err, tc.code, tc.status)
		})
		t.Run("HEAD "+tc.name, func(t *testing.T) {
			_, err := head(copyParams(tc.params))
			wantProviderError(t, err, tc.code, tc.status)
		})
	}
}

func copyParams(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func TestSSEC_WriteValidation(t *testing.T) {
	p, _, blobs := newSSEProvider(t)
	key := newSSEKey(3)
	for _, tc := range []struct {
		name   string
		params map[string]any
		code   string
	}{
		{"bad algorithm", map[string]any{"_server_side_encryption_customer_algorithm": "DES3"}, "InvalidEncryptionAlgorithmError"},
		{"short key", map[string]any{
			"_server_side_encryption_customer_algorithm": "AES256",
			"_server_side_encryption_customer_key":       base64.StdEncoding.EncodeToString([]byte("short")),
		}, "InvalidArgument"},
		{"md5 mismatch", map[string]any{
			"_server_side_encryption_customer_algorithm": "AES256",
			"_server_side_encryption_customer_key":       key.b64,
			"_server_side_encryption_customer_key_md5":   newSSEKey(4).md5,
		}, "InvalidArgument"},
		{"sse and sse-c together", withSSEC(map[string]any{"_server_side_encryption": "AES256"}, "_", key), "InvalidArgument"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params := copyParams(tc.params)
			params["_bucket"], params["_key"], params["_body"] = "b", "rejected-"+tc.name, []byte("x")
			_, err := p.PutObject(context.Background(), &model.NormalizedRequest{Params: params})
			wantProviderError(t, err, tc.code, 400)
			if _, err := blobs.Get(context.Background(), "b", "rejected-"+tc.name); err == nil {
				t.Fatal("a rejected PutObject stored a blob")
			}
		})
	}
}

func TestSSEKMS_AndSSES3_RoundTrip(t *testing.T) {
	ctx := context.Background()
	p, _, _ := newSSEProvider(t)
	const kmsKey = "arn:aws:kms:us-east-1:000000000000:key/k1"
	streamingPut(t, p, map[string]any{
		"_bucket": "b", "_key": "kms",
		"_server_side_encryption":                "aws:kms",
		"_server_side_encryption_aws_kms_key_id": kmsKey,
	}, []byte("kms body"))
	streamingPut(t, p, map[string]any{"_bucket": "b", "_key": "s3"}, []byte("default body"))

	r, err := p.GetObject(ctx, makeNR("b", "kms"))
	if err != nil {
		t.Fatal(err)
	}
	if r.Data["_sse"] != "aws:kms" || r.Data["_sse_kms_key_id"] != kmsKey {
		t.Fatalf("GET lost SSE-KMS headers: %v", r.Data)
	}
	if got := readBody(t, r); string(got) != "kms body" {
		t.Fatalf("GET body %q", got)
	}
	h, err := p.HeadObject(ctx, makeNR("b", "s3"))
	if err != nil {
		t.Fatal(err)
	}
	if h.Data["_sse"] != "AES256" {
		t.Fatalf("HEAD default SSE: %v", h.Data)
	}
	// SSE-C headers on a non-SSE-C object are ignored on read.
	if _, err := p.GetObject(ctx, &model.NormalizedRequest{Params: withSSEC(map[string]any{"_bucket": "b", "_key": "s3"}, "_", newSSEKey(9))}); err != nil {
		t.Fatalf("GET of an SSE-S3 object with SSE-C headers: %v", err)
	}
}

func TestSSE_BucketDefaultKMSApplies(t *testing.T) {
	ctx := context.Background()
	p, _, _ := newSSEProvider(t)
	cfg := []byte(`<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault>` +
		`<SSEAlgorithm>aws:kms</SSEAlgorithm><KMSMasterKeyID>bucket-key</KMSMasterKeyID>` +
		`</ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>`)
	if _, err := p.PutBucketEncryption(ctx, &model.NormalizedRequest{Params: map[string]any{"_bucket": "b", "_body": cfg}}); err != nil {
		t.Fatal(err)
	}
	streamingPut(t, p, map[string]any{"_bucket": "b", "_key": "k"}, []byte("x"))
	h, err := p.HeadObject(ctx, makeNR("b", "k"))
	if err != nil {
		t.Fatal(err)
	}
	if h.Data["_sse"] != "aws:kms" || h.Data["_sse_kms_key_id"] != "bucket-key" {
		t.Fatalf("bucket default not applied: %v", h.Data)
	}
}

func TestCopyObject_StreamsAndKeepsChecksums(t *testing.T) {
	ctx := context.Background()
	p, meta, blobs := newSSEProvider(t)
	body := bytes.Repeat([]byte("0123456789abcdef"), 70_000) // ~1.1 MB
	streamingPut(t, p, map[string]any{"_bucket": "b", "_key": "src"}, body)
	srcMeta, _ := meta.GetObjectMeta(ctx, "b", "src")

	resp, err := p.CopyObject(ctx, &model.NormalizedRequest{Params: map[string]any{
		"_bucket": "dst", "_key": "copy", "_copy_source": "b/src",
	}})
	if err != nil {
		t.Fatalf("CopyObject: %v", err)
	}
	dstMeta, err := meta.GetObjectMeta(ctx, "dst", "copy")
	if err != nil {
		t.Fatal(err)
	}
	if dstMeta.ETag != srcMeta.ETag || dstMeta.CRC32 != srcMeta.CRC32 || dstMeta.Size != int64(len(body)) {
		t.Fatalf("copy checksums: src %s/%s dst %s/%s size %d", srcMeta.ETag, srcMeta.CRC32, dstMeta.ETag, dstMeta.CRC32, dstMeta.Size)
	}
	if got := resp.Data["CopyObjectResult"].(map[string]any)["ETag"]; got != srcMeta.ETag {
		t.Fatalf("CopyObjectResult ETag %v", got)
	}
	stored, _ := blobs.Get(ctx, "dst", "copy")
	if !bytes.Equal(stored, body) {
		t.Fatal("copied bytes differ")
	}
}

// failingPutBlob fails every PutStream after reading its input.
type failingPutBlob struct{ *blobfs.MemoryBlobStore }

func (f failingPutBlob) PutStream(_ context.Context, _, _ string, r io.Reader) (int64, error) {
	_, _ = io.Copy(io.Discard, r)
	return 0, errors.New("disk full")
}

func TestCopyObject_WriteErrorAndMissingSource(t *testing.T) {
	ctx := context.Background()
	meta := s3impl.NewMemoryS3ObjectMetaStore()
	mem := blobfs.NewMemoryBlobStore()
	p := New(meta, failingPutBlob{mem})
	_ = meta.CreateBucket(ctx, "b", nil)
	_ = meta.PutObjectMeta(ctx, "b", "src", objectstore.ObjectMeta{Key: "src", Size: 4})
	_ = mem.Put(ctx, "b", "src", []byte("data"))

	_, err := p.CopyObject(ctx, &model.NormalizedRequest{Params: map[string]any{
		"_bucket": "b", "_key": "dst", "_copy_source": "b/src",
	}})
	if err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Fatalf("want the write error, got %v", err)
	}
	if _, err := meta.GetObjectMeta(ctx, "b", "dst"); err == nil {
		t.Fatal("a failed copy wrote destination metadata")
	}

	// Metadata present but blob gone: the copy reports NoSuchKey.
	_ = meta.PutObjectMeta(ctx, "b", "ghost", objectstore.ObjectMeta{Key: "ghost"})
	_, err = p.CopyObject(ctx, &model.NormalizedRequest{Params: map[string]any{
		"_bucket": "b", "_key": "dst2", "_copy_source": "b/ghost",
	}})
	wantProviderError(t, err, "NoSuchKey", 404)
}

func TestCopyObject_SSECSourceRequiresCopySourceKey(t *testing.T) {
	ctx := context.Background()
	p, meta, _ := newSSEProvider(t)
	key, dstKey := newSSEKey(5), newSSEKey(6)
	streamingPut(t, p, withSSEC(map[string]any{"_bucket": "b", "_key": "src"}, "_", key), []byte("secret"))

	copyReq := func(extra map[string]any) error {
		params := map[string]any{"_bucket": "dst", "_key": "c", "_copy_source": "b/src"}
		for k, v := range extra {
			params[k] = v
		}
		_, err := p.CopyObject(ctx, &model.NormalizedRequest{Params: params})
		return err
	}
	wantProviderError(t, copyReq(nil), "InvalidRequest", 400)
	wantProviderError(t, copyReq(withSSEC(map[string]any{}, "_copy_source_", newSSEKey(7))), "AccessDenied", 403)

	// With the source key, and a new destination key, the copy succeeds and
	// the destination is readable only with the destination key.
	if err := copyReq(withSSEC(withSSEC(map[string]any{}, "_copy_source_", key), "_", dstKey)); err != nil {
		t.Fatalf("copy with source key: %v", err)
	}
	m, _ := meta.GetObjectMeta(ctx, "dst", "c")
	if m.SSECKeyMD5 != dstKey.md5 {
		t.Fatalf("destination SSE-C MD5 %q", m.SSECKeyMD5)
	}
	_, err := p.GetObject(ctx, &model.NormalizedRequest{Params: withSSEC(map[string]any{"_bucket": "dst", "_key": "c"}, "_", key)})
	wantProviderError(t, err, "AccessDenied", 403)
	r, err := p.GetObject(ctx, &model.NormalizedRequest{Params: withSSEC(map[string]any{"_bucket": "dst", "_key": "c"}, "_", dstKey)})
	if err != nil {
		t.Fatal(err)
	}
	if got := readBody(t, r); string(got) != "secret" {
		t.Fatalf("copied body %q", got)
	}
}

func TestMultipart_SSESelectedAtCreate(t *testing.T) {
	ctx := context.Background()
	p, _, _ := newSSEProvider(t)
	key := newSSEKey(8)
	const kmsKey = "arn:aws:kms:us-east-1:000000000000:key/mp"

	complete := func(objKey string, create map[string]any, partParams map[string]any) (*model.ProviderResponse, error) {
		create["_bucket"], create["_key"] = "b", objKey
		cr, err := p.CreateMultipartUpload(ctx, &model.NormalizedRequest{Params: create})
		if err != nil {
			return nil, err
		}
		uploadID := cr.Data["UploadId"].(string)
		pp := copyParams(partParams)
		pp["_bucket"], pp["_key"], pp["uploadId"], pp["partNumber"], pp["_body"] = "b", objKey, uploadID, "1", []byte("part one")
		if _, err := p.UploadPart(ctx, &model.NormalizedRequest{Params: pp}); err != nil {
			return nil, err
		}
		req, _ := http.NewRequest(http.MethodPost, "http://localhost/b/"+objKey, nil)
		return p.CompleteMultipartUpload(ctx, &model.NormalizedRequest{
			Params: map[string]any{"_bucket": "b", "_key": objKey, "uploadId": uploadID},
			Raw:    req,
		})
	}

	// SSE-KMS chosen at create survives a complete request with no SSE headers.
	resp, err := complete("kms", map[string]any{
		"_server_side_encryption":                "aws:kms",
		"_server_side_encryption_aws_kms_key_id": kmsKey,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Data["_sse"] != "aws:kms" || resp.Data["_sse_kms_key_id"] != kmsKey {
		t.Fatalf("complete lost SSE-KMS: %v", resp.Data)
	}

	// SSE-C: each part needs the key; the completed object needs it to read.
	if _, err := complete("ssec-nokey", withSSEC(map[string]any{}, "_", key), nil); err == nil {
		t.Fatal("UploadPart without the SSE-C key succeeded")
	} else {
		wantProviderError(t, err, "InvalidRequest", 400)
	}
	if _, err := complete("ssec", withSSEC(map[string]any{}, "_", key), withSSEC(map[string]any{}, "_", key)); err != nil {
		t.Fatal(err)
	}
	_, err = p.GetObject(ctx, makeNR("b", "ssec"))
	wantProviderError(t, err, "InvalidRequest", 400)
	r, err := p.GetObject(ctx, &model.NormalizedRequest{Params: withSSEC(map[string]any{"_bucket": "b", "_key": "ssec"}, "_", key)})
	if err != nil {
		t.Fatal(err)
	}
	if got := readBody(t, r); string(got) != "part one" {
		t.Fatalf("multipart body %q", got)
	}

	// An invalid SSE selection is rejected at create.
	_, err = complete("bad", map[string]any{"_server_side_encryption_customer_algorithm": "DES3"}, nil)
	wantProviderError(t, err, "InvalidEncryptionAlgorithmError", 400)
}

func TestUploadPartCopy_SSECSourceRequiresKey(t *testing.T) {
	ctx := context.Background()
	p, _, _ := newSSEProvider(t)
	key := newSSEKey(10)
	streamingPut(t, p, withSSEC(map[string]any{"_bucket": "b", "_key": "src"}, "_", key), []byte("0123456789"))
	cr, err := p.CreateMultipartUpload(ctx, &model.NormalizedRequest{Params: map[string]any{"_bucket": "b", "_key": "mp"}})
	if err != nil {
		t.Fatal(err)
	}
	uploadID := cr.Data["UploadId"].(string)
	partCopy := func(extra map[string]any) error {
		params := map[string]any{"_bucket": "b", "uploadId": uploadID, "partNumber": "1", "_copy_source": "b/src", "_copy_source_range": "bytes=2-5"}
		for k, v := range extra {
			params[k] = v
		}
		_, err := p.UploadPartCopy(ctx, &model.NormalizedRequest{Params: params})
		return err
	}
	wantProviderError(t, partCopy(nil), "InvalidRequest", 400)
	wantProviderError(t, partCopy(withSSEC(map[string]any{}, "_copy_source_", newSSEKey(11))), "AccessDenied", 403)
	if err := partCopy(withSSEC(map[string]any{}, "_copy_source_", key)); err != nil {
		t.Fatalf("UploadPartCopy with key: %v", err)
	}
	_, err = p.UploadPartCopy(ctx, &model.NormalizedRequest{Params: map[string]any{
		"_bucket": "b", "uploadId": uploadID, "partNumber": "2", "_copy_source": "b/missing",
	}})
	wantProviderError(t, err, "NoSuchKey", 404)
}

func TestPutObject_RejectedSSEKeepsExistingObject(t *testing.T) {
	ctx := context.Background()
	p, _, blobs := newSSEProvider(t)
	streamingPut(t, p, map[string]any{"_bucket": "b", "_key": "k"}, []byte("original"))

	_, err := p.PutObject(ctx, &model.NormalizedRequest{Params: map[string]any{
		"_bucket": "b", "_key": "k", "_body": []byte("replacement"),
		"_server_side_encryption_customer_algorithm": "DES3",
	}})
	wantProviderError(t, err, "InvalidEncryptionAlgorithmError", 400)
	_, err = p.PutObject(ctx, &model.NormalizedRequest{Params: map[string]any{
		"_bucket": "b", "_key": "k", "_body": []byte("replacement"), "_tagging": "a=" + strings.Repeat("v", 300),
	}})
	wantProviderError(t, err, "InvalidTag", 400)

	stored, _ := blobs.Get(ctx, "b", "k")
	if string(stored) != "original" {
		t.Fatalf("a rejected PutObject replaced the stored bytes: %q", stored)
	}
}

// TestSSEC_RangeReadRequiresKey: a ranged GET of an SSE-C object enforces the
// key like a full read and serves the window from the plaintext blob.
func TestSSEC_RangeReadRequiresKey(t *testing.T) {
	ctx := context.Background()
	p, _, _ := newSSEProvider(t)
	key := newSSEKey(12)
	streamingPut(t, p, withSSEC(map[string]any{"_bucket": "b", "_key": "k"}, "_", key), []byte("0123456789abcdef"))

	_, err := p.GetObject(ctx, &model.NormalizedRequest{Params: map[string]any{"_bucket": "b", "_key": "k", "_range": "bytes=4-7"}})
	wantProviderError(t, err, "InvalidRequest", 400)
	_, err = p.GetObject(ctx, &model.NormalizedRequest{Params: withSSEC(map[string]any{"_bucket": "b", "_key": "k", "_range": "bytes=4-7"}, "_", newSSEKey(13))})
	wantProviderError(t, err, "AccessDenied", 403)

	resp, err := p.GetObject(ctx, &model.NormalizedRequest{Params: withSSEC(map[string]any{"_bucket": "b", "_key": "k", "_range": "bytes=4-7"}, "_", key)})
	if err != nil {
		t.Fatal(err)
	}
	if got := readBody(t, resp); string(got) != "4567" {
		t.Fatalf("ranged SSE-C read %q, want %q", got, "4567")
	}
}

// TestMultipart_SSECWrongPartKeyAndPlaintextAtRest: a part sent with a
// different SSE-C key than the upload's is refused, and the completed object
// is stored as plaintext.
func TestMultipart_SSECWrongPartKeyAndPlaintextAtRest(t *testing.T) {
	ctx := context.Background()
	p, _, blobs := newSSEProvider(t)
	key := newSSEKey(14)
	cr, err := p.CreateMultipartUpload(ctx, &model.NormalizedRequest{Params: withSSEC(map[string]any{"_bucket": "b", "_key": "mp"}, "_", key)})
	if err != nil {
		t.Fatal(err)
	}
	uploadID := cr.Data["UploadId"].(string)
	part := func(n string, k sseKey, body string) error {
		params := withSSEC(map[string]any{"_bucket": "b", "_key": "mp", "uploadId": uploadID, "partNumber": n, "_body": []byte(body)}, "_", k)
		_, err := p.UploadPart(ctx, &model.NormalizedRequest{Params: params})
		return err
	}
	wantProviderError(t, part("1", newSSEKey(15), "x"), "AccessDenied", 403)
	if err := part("1", key, "hello world"); err != nil {
		t.Fatal(err)
	}
	req, _ := http.NewRequest(http.MethodPost, "http://localhost/b/mp", nil)
	if _, err := p.CompleteMultipartUpload(ctx, &model.NormalizedRequest{
		Params: map[string]any{"_bucket": "b", "_key": "mp", "uploadId": uploadID},
		Raw:    req,
	}); err != nil {
		t.Fatal(err)
	}
	stored, err := blobs.Get(ctx, "b", "mp")
	if err != nil || string(stored) != "hello world" {
		t.Fatalf("stored multipart object %q (err=%v), want plaintext", stored, err)
	}
	head, err := p.HeadObject(ctx, &model.NormalizedRequest{Params: withSSEC(map[string]any{"_bucket": "b", "_key": "mp"}, "_", key)})
	if err != nil {
		t.Fatal(err)
	}
	if head.Data["_ssec_key_md5"] != key.md5 {
		t.Fatalf("HEAD lost the SSE-C key MD5: %v", head.Data)
	}
}

// TestMultipart_CompleteLocationHonorsXForwardedProto verifies that the
// multipart Location uses the same external scheme as queue URLs: a request
// forwarded by a TLS-terminating proxy (X-Forwarded-Proto: https over plain
// HTTP) yields an https Location.
func TestMultipart_CompleteLocationHonorsXForwardedProto(t *testing.T) {
	ctx := context.Background()
	p, _, _ := newSSEProvider(t)
	cr, err := p.CreateMultipartUpload(ctx, &model.NormalizedRequest{Params: map[string]any{"_bucket": "b", "_key": "mp"}})
	if err != nil {
		t.Fatal(err)
	}
	uploadID := cr.Data["UploadId"].(string)
	if _, err := p.UploadPart(ctx, &model.NormalizedRequest{Params: map[string]any{
		"_bucket": "b", "_key": "mp", "uploadId": uploadID, "partNumber": "1", "_body": []byte("hello"),
	}}); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "http://s3.us-west-2.amazonaws.com/b/mp", nil)
	req.Host = "s3.us-west-2.amazonaws.com"
	req.Header.Set("X-Forwarded-Proto", "https")
	resp, err := p.CompleteMultipartUpload(ctx, &model.NormalizedRequest{
		Params: map[string]any{"_bucket": "b", "_key": "mp", "uploadId": uploadID},
		Raw:    req,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := resp.Data["Location"]; got != "https://s3.us-west-2.amazonaws.com/b/mp" {
		t.Fatalf("Location = %v, want https URL from X-Forwarded-Proto", got)
	}
}
