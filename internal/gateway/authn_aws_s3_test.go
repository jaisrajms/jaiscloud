package gateway

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	awss3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	v1aws "github.com/aws/aws-sdk-go/aws"
	v1s3 "github.com/aws/aws-sdk-go/service/s3"
	"github.com/aws/smithy-go"

	"jaiscloud/internal/adapter"
	awsadapter "jaiscloud/internal/aws/adapter"
	"jaiscloud/internal/aws/adapter/services"
	"jaiscloud/internal/aws/auth"
	objectprovider "jaiscloud/internal/aws/provider/object"
	s3store "jaiscloud/internal/aws/store/s3"
	stsprovider "jaiscloud/internal/aws/sts"
	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/config"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

func newSigV4S3Gateway(t *testing.T, now time.Time, withAuth bool) (*Server, *objectprovider.ObjectProvider) {
	t.Helper()
	meta := s3store.NewMemoryS3ObjectMetaStore()
	blobs := blobfs.NewMemoryBlobStore()
	objP := objectprovider.New(meta, blobs)
	adp := awsadapter.NewAdapter(map[string]adapter.Codec{
		"s3": &services.S3Codec{},
	})
	if withAuth {
		resolver := auth.NewResolver(store.NewMemoryResourceStore(), stsprovider.NewMemorySessionStore(), "000000000000")
		verifier := auth.NewVerifier(resolver)
		verifier.ExpectedRegion = "us-east-1"
		if !now.IsZero() {
			nowFn := func() time.Time { return now }
			resolver.Now = nowFn
			verifier.Now = nowFn
		}
		adp.SetSignatureValidator(verifier)
	}
	reg := provider.NewRegistry().Register(objP)
	s := &Server{
		cfg: &config.Config{
			Region:    "us-east-1",
			AccountID: "000000000000",
			LogLevel:  "error",
			Clock:     clock.RealClock{},
		},
		registry:     reg,
		cloudAdapter: adp,
	}
	return s, objP
}

func newSigV4S3ServerAt(t *testing.T, now time.Time, withAuth bool) (*httptest.Server, *objectprovider.ObjectProvider) {
	t.Helper()
	s, objP := newSigV4S3Gateway(t, now, withAuth)
	srv := httptest.NewServer(http.HandlerFunc(s.handleCloudRequest))
	t.Cleanup(srv.Close)
	return srv, objP
}

func newSigV4S3Server(t *testing.T, withAuth bool) (*httptest.Server, *objectprovider.ObjectProvider) {
	t.Helper()
	return newSigV4S3ServerAt(t, time.Time{}, withAuth)
}

func newSigV4S3TLSServer(t *testing.T, now time.Time, withAuth bool) (*httptest.Server, *objectprovider.ObjectProvider) {
	t.Helper()
	meta := s3store.NewMemoryS3ObjectMetaStore()
	blobs := blobfs.NewMemoryBlobStore()
	objP := objectprovider.New(meta, blobs)
	adp := awsadapter.NewAdapter(map[string]adapter.Codec{
		"s3": &services.S3Codec{},
	})
	if withAuth {
		resolver := auth.NewResolver(store.NewMemoryResourceStore(), stsprovider.NewMemorySessionStore(), "000000000000")
		verifier := auth.NewVerifier(resolver)
		verifier.ExpectedRegion = "us-east-1"
		if !now.IsZero() {
			nowFn := func() time.Time { return now }
			resolver.Now = nowFn
			verifier.Now = nowFn
		}
		adp.SetSignatureValidator(verifier)
	}
	reg := provider.NewRegistry().Register(objP)
	s := &Server{
		cfg: &config.Config{
			Region:    "us-east-1",
			AccountID: "000000000000",
			LogLevel:  "error",
			Clock:     clock.RealClock{},
		},
		registry:     reg,
		cloudAdapter: adp,
	}
	srv := httptest.NewTLSServer(http.HandlerFunc(s.handleCloudRequest))
	t.Cleanup(srv.Close)
	return srv, objP
}

func TestAWSSigV4S3SDKv2TLSTrailingChecksumUpload(t *testing.T) {
	srv, _ := newSigV4S3TLSServer(t, time.Time{}, true)
	ctx := context.Background()
	cfg := sigv4SDKConfig(t, srv.URL, "us-east-1", "test", "test", "")
	client := awss3.NewFromConfig(cfg, func(o *awss3.Options) {
		o.BaseEndpoint = aws.String(srv.URL)
		o.UsePathStyle = true
		o.HTTPClient = srv.Client()
	})
	if _, err := client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String("tls-bucket")}); err != nil {
		t.Fatalf("TLS CreateBucket: %v", err)
	}
	payload := bytes.Repeat([]byte("tls trailing checksum payload "), 2000)
	if _, err := client.PutObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String("tls-bucket"), Key: aws.String("trailer.bin"), Body: bytes.NewReader(payload),
	}); err != nil {
		t.Fatalf("TLS PutObject with trailing checksum: %v", err)
	}
	out, err := client.GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String("tls-bucket"), Key: aws.String("trailer.bin"),
	})
	if err != nil {
		t.Fatalf("TLS GetObject: %v", err)
	}
	got, _ := io.ReadAll(out.Body)
	out.Body.Close()
	if !bytes.Equal(got, payload) {
		t.Fatalf("TLS trailing body length = %d, want %d", len(got), len(payload))
	}
}

func s3SDKClient(t *testing.T, endpoint, key, secret string, pathStyle bool) *awss3.Client {
	t.Helper()
	cfg := sigv4SDKConfig(t, endpoint, "us-east-1", key, secret, "")
	return awss3.NewFromConfig(cfg, func(o *awss3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = pathStyle
	})
}

func sdkErrorCodeContains(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error containing code %q, got nil", want)
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		if apiErr.ErrorCode() != want {
			t.Fatalf("error code = %q, want %q (err=%v)", apiErr.ErrorCode(), want, err)
		}
		return
	}
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("error = %v, want code %q", err, want)
	}
}

func TestAWSSigV4S3SDKv2LifecycleAndStreaming(t *testing.T) {
	srv, _ := newSigV4S3Server(t, true)
	ctx := context.Background()
	client := s3SDKClient(t, srv.URL, "test", "test", true)

	if _, err := client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String("sig-bucket")}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}

	payload := []byte("hello signed s3 object")
	if _, err := client.PutObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("hello.txt"), Body: bytes.NewReader(payload),
	}); err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	getOut, err := client.GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("hello.txt"),
	})
	if err != nil {
		t.Fatalf("GetObject: %v", err)
	}
	got, _ := io.ReadAll(getOut.Body)
	getOut.Body.Close()
	if !bytes.Equal(got, payload) {
		t.Fatalf("GetObject body = %q, want %q", got, payload)
	}
	head, err := client.HeadObject(ctx, &awss3.HeadObjectInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("hello.txt"),
	})
	if err != nil {
		t.Fatalf("HeadObject: %v", err)
	}
	if aws.ToInt64(head.ContentLength) != int64(len(payload)) {
		t.Fatalf("HeadObject length = %d", aws.ToInt64(head.ContentLength))
	}

	// Multipart upload (UploadPart streams through the chunk-verifying path).
	mp, err := client.CreateMultipartUpload(ctx, &awss3.CreateMultipartUploadInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("multipart.bin"),
	})
	if err != nil {
		t.Fatalf("CreateMultipartUpload: %v", err)
	}
	partData := []byte("multipart part bytes")
	up, err := client.UploadPart(ctx, &awss3.UploadPartInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("multipart.bin"),
		UploadId: mp.UploadId, PartNumber: aws.Int32(1), Body: bytes.NewReader(partData),
	})
	if err != nil {
		t.Fatalf("UploadPart: %v", err)
	}
	if _, err := client.CompleteMultipartUpload(ctx, &awss3.CompleteMultipartUploadInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("multipart.bin"), UploadId: mp.UploadId,
		MultipartUpload: &awss3types.CompletedMultipartUpload{Parts: []awss3types.CompletedPart{
			{PartNumber: aws.Int32(1), ETag: up.ETag},
		}},
	}); err != nil {
		t.Fatalf("CompleteMultipartUpload: %v", err)
	}
	mpOut, err := client.GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("multipart.bin"),
	})
	if err != nil {
		t.Fatalf("GetObject multipart: %v", err)
	}
	mpBody, _ := io.ReadAll(mpOut.Body)
	mpOut.Body.Close()
	if !bytes.Equal(mpBody, partData) {
		t.Fatalf("multipart body = %q", mpBody)
	}

	// UploadPartCopy.
	mpCopy, err := client.CreateMultipartUpload(ctx, &awss3.CreateMultipartUploadInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("copy.bin"),
	})
	if err != nil {
		t.Fatalf("CreateMultipartUpload copy: %v", err)
	}
	upCopy, err := client.UploadPartCopy(ctx, &awss3.UploadPartCopyInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("copy.bin"),
		UploadId: mpCopy.UploadId, PartNumber: aws.Int32(1),
		CopySource: aws.String("sig-bucket/hello.txt"),
	})
	if err != nil {
		t.Fatalf("UploadPartCopy: %v", err)
	}
	if _, err := client.CompleteMultipartUpload(ctx, &awss3.CompleteMultipartUploadInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("copy.bin"), UploadId: mpCopy.UploadId,
		MultipartUpload: &awss3types.CompletedMultipartUpload{Parts: []awss3types.CompletedPart{
			{PartNumber: aws.Int32(1), ETag: upCopy.CopyPartResult.ETag},
		}},
	}); err != nil {
		t.Fatalf("CompleteMultipartUpload copy: %v", err)
	}
	copyOut, err := client.GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("copy.bin"),
	})
	if err != nil {
		t.Fatalf("GetObject copy: %v", err)
	}
	copyBody, _ := io.ReadAll(copyOut.Body)
	copyOut.Body.Close()
	if !bytes.Equal(copyBody, payload) {
		t.Fatalf("copy body = %q", copyBody)
	}

	// Wrong secret must fail with an S3 XML SignatureDoesNotMatch envelope.
	bad := s3SDKClient(t, srv.URL, "test", "wrong", true)
	_, err = bad.PutObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("bad.txt"), Body: bytes.NewReader(payload),
	})
	sdkErrorCodeContains(t, err, "SignatureDoesNotMatch")

	// Unknown access key.
	unknown := s3SDKClient(t, srv.URL, "AKIAUNKNOWNACCESSKEY", "wrong", true)
	_, err = unknown.GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("hello.txt"),
	})
	sdkErrorCodeContains(t, err, "InvalidAccessKeyId")
}

func TestAWSSigV4S3WeirdKeysAndVirtualHosted(t *testing.T) {
	srv, _ := newSigV4S3Server(t, true)
	ctx := context.Background()
	client := s3SDKClient(t, srv.URL, "test", "test", true)
	if _, err := client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String("sig-bucket")}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	keys := []string{
		"a/b/c/d/e.txt",
		"space key/plus+key.txt",
		"percent%2Fencoded.txt",
		"utf8-é.txt",
		"double//slash.txt",
		"trailing-slash/",
		"a/./b/../c.txt",
	}
	for _, key := range keys {
		body := []byte("data:" + key)
		if _, err := client.PutObject(ctx, &awss3.PutObjectInput{
			Bucket: aws.String("sig-bucket"), Key: aws.String(key), Body: bytes.NewReader(body),
		}); err != nil {
			t.Fatalf("PutObject(%q): %v", key, err)
		}
		out, err := client.GetObject(ctx, &awss3.GetObjectInput{
			Bucket: aws.String("sig-bucket"), Key: aws.String(key),
		})
		if err != nil {
			t.Fatalf("GetObject(%q): %v", key, err)
		}
		got, _ := io.ReadAll(out.Body)
		out.Body.Close()
		if !bytes.Equal(got, body) {
			t.Fatalf("GetObject(%q) = %q, want %q", key, got, body)
		}
	}

	// Virtual-hosted style: bucket in Host, key in path.
	now := time.Now().UTC()
	vhost := "sig-bucket.s3.us-east-1.amazonaws.com"
	req, _ := http.NewRequest(http.MethodPut, srv.URL+"/virtual/key.txt", strings.NewReader("virtual body"))
	req.Host = vhost
	req.Header.Set("X-Amz-Content-Sha256", auth.SHA256Hex([]byte("virtual body")))
	signRawHeaderRequest(t, req, auth.SHA256Hex([]byte("virtual body")), "test", "test", "s3", now)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("virtual PUT: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("virtual PUT status=%d body=%s", resp.StatusCode, body)
	}
	getReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/virtual/key.txt", nil)
	getReq.Host = vhost
	signRawHeaderRequest(t, getReq, auth.SHA256Hex(nil), "test", "test", "s3", now)
	getResp, err := http.DefaultClient.Do(getReq)
	if err != nil {
		t.Fatalf("virtual GET: %v", err)
	}
	got, _ := io.ReadAll(getResp.Body)
	getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK || string(got) != "virtual body" {
		t.Fatalf("virtual GET status=%d body=%q", getResp.StatusCode, got)
	}
}

func TestAWSSigV4S3PresignedGetPutAndPost(t *testing.T) {
	srv, _ := newSigV4S3Server(t, true)
	ctx := context.Background()
	client := s3SDKClient(t, srv.URL, "test", "test", true)
	if _, err := client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String("sig-bucket")}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	if _, err := client.PutObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("presigned.txt"), Body: bytes.NewReader([]byte("presigned get body")),
	}); err != nil {
		t.Fatalf("PutObject: %v", err)
	}

	presigner := awss3.NewPresignClient(client)
	presignedGet, err := presigner.PresignGetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("presigned.txt"),
	})
	if err != nil {
		t.Fatalf("PresignGetObject: %v", err)
	}
	resp, err := http.Get(presignedGet.URL)
	if err != nil {
		t.Fatalf("presigned GET: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "presigned get body" {
		t.Fatalf("presigned GET status=%d body=%q", resp.StatusCode, body)
	}

	presignedPut, err := presigner.PresignPutObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("put-by-url.txt"),
	})
	if err != nil {
		t.Fatalf("PresignPutObject: %v", err)
	}
	putReq, _ := http.NewRequest(http.MethodPut, presignedPut.URL, strings.NewReader("uploaded by presigned put"))
	putResp, err := http.DefaultClient.Do(putReq)
	if err != nil {
		t.Fatalf("presigned PUT: %v", err)
	}
	putBody, _ := io.ReadAll(putResp.Body)
	putResp.Body.Close()
	if putResp.StatusCode != http.StatusOK {
		t.Fatalf("presigned PUT status=%d body=%s", putResp.StatusCode, putBody)
	}
	getOut, err := client.GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("put-by-url.txt"),
	})
	if err != nil {
		t.Fatalf("GetObject after presigned PUT: %v", err)
	}
	got, _ := io.ReadAll(getOut.Body)
	getOut.Body.Close()
	if string(got) != "uploaded by presigned put" {
		t.Fatalf("presigned PUT stored %q", got)
	}

	post, err := presigner.PresignPostObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("posted.txt"),
	})
	if err != nil {
		t.Fatalf("PresignPostObject: %v", err)
	}
	postResp := sendPresignedPost(t, post.URL, post.Values, "file", "posted.txt", []byte("presigned post body"))
	if postResp.StatusCode != http.StatusNoContent {
		b, _ := io.ReadAll(postResp.Body)
		t.Fatalf("presigned POST status=%d body=%s", postResp.StatusCode, b)
	}
	postResp.Body.Close()
	getOut, err = client.GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("posted.txt"),
	})
	if err != nil {
		t.Fatalf("GetObject after presigned POST: %v", err)
	}
	got, _ = io.ReadAll(getOut.Body)
	getOut.Body.Close()
	if string(got) != "presigned post body" {
		t.Fatalf("presigned POST stored %q", got)
	}

	// Wrong-secret presigned POST is refused with an S3 XML auth error.
	badClient := s3SDKClient(t, srv.URL, "test", "wrong", true)
	badPost, err := awss3.NewPresignClient(badClient).PresignPostObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("bad-posted.txt"),
	})
	if err != nil {
		t.Fatalf("PresignPostObject bad: %v", err)
	}
	badResp := sendPresignedPost(t, badPost.URL, badPost.Values, "file", "bad-posted.txt", []byte("nope"))
	badBody, _ := io.ReadAll(badResp.Body)
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusForbidden || !bytes.Contains(badBody, []byte("SignatureDoesNotMatch")) {
		t.Fatalf("bad presigned POST status=%d body=%s", badResp.StatusCode, badBody)
	}
}

func sendPresignedPost(t *testing.T, endpoint string, fields map[string]string, fileField, filename string, content []byte) *http.Response {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	names := make([]string, 0, len(fields))
	for name := range fields {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if err := mw.WriteField(name, fields[name]); err != nil {
			t.Fatalf("write field %s: %v", name, err)
		}
	}
	fw, err := mw.CreateFormFile(fileField, filename)
	if err != nil {
		t.Fatalf("create file part: %v", err)
	}
	if _, err := fw.Write(content); err != nil {
		t.Fatalf("write file part: %v", err)
	}
	if err := mw.Close(); err != nil {
		t.Fatalf("close multipart: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, endpoint, &buf)
	if err != nil {
		t.Fatalf("new POST: %v", err)
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("presigned POST request: %v", err)
	}
	return resp
}

// Helpers used by the raw-request S3 tests below.

func signS3Raw(t *testing.T, req *http.Request, payloadHash string, extraSigned ...string) string {
	t.Helper()
	now := time.Now().UTC()
	return signS3RawAt(t, req, payloadHash, now, extraSigned...)
}

func signS3RawAt(t *testing.T, req *http.Request, payloadHash string, signedAt time.Time, extraSigned ...string) string {
	t.Helper()
	return signS3RawSecret(t, req, payloadHash, signedAt, "test", extraSigned...)
}

func TestAWSSigV4S3TamperedStreamingPayloadAndHeaders(t *testing.T) {
	srv, _ := newSigV4S3Server(t, true)
	ctx := context.Background()
	client := s3SDKClient(t, srv.URL, "test", "test", true)
	if _, err := client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String("sig-bucket")}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	original := []byte("original payload")
	declared := auth.SHA256Hex(original)
	req, _ := http.NewRequest(http.MethodPut, srv.URL+"/sig-bucket/tampered.txt", strings.NewReader("tampered payload"))
	req.Header.Set("X-Amz-Content-Sha256", declared)
	signS3Raw(t, req, declared, "content-length", "x-amz-content-sha256")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("tampered PUT: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest || !bytes.Contains(body, []byte("XAmzContentSHA256Mismatch")) {
		t.Fatalf("tampered payload status=%d body=%s", resp.StatusCode, body)
	}

	// Tampered signed header.
	good, _ := http.NewRequest(http.MethodGet, srv.URL+"/sig-bucket/tampered.txt", nil)
	good.Header.Set("X-Amz-Meta-Note", "signed-value")
	signS3Raw(t, good, auth.SHA256Hex(nil), "x-amz-meta-note")
	good.Header.Set("X-Amz-Meta-Note", "changed-value")
	resp2, err := http.DefaultClient.Do(good)
	if err != nil {
		t.Fatalf("tampered header GET: %v", err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusForbidden || !bytes.Contains(body2, []byte("SignatureDoesNotMatch")) {
		t.Fatalf("tampered header status=%d body=%s", resp2.StatusCode, body2)
	}
}

func TestAWSSigV4S3ExpiredPresignedURL(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	srv, _ := newSigV4S3ServerAt(t, now, true)
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/sig-bucket/key.txt?X-Amz-Expires=60", nil)
	signedURL, _, err := v4.NewSigner().PresignHTTP(context.Background(),
		aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"},
		req, auth.SHA256Hex(nil), "s3", "us-east-1", now.Add(-2*time.Minute))
	if err != nil {
		t.Fatalf("presign: %v", err)
	}
	resp, err := http.Get(signedURL)
	if err != nil {
		t.Fatalf("presigned GET: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden || !bytes.Contains(body, []byte("AccessDenied")) {
		t.Fatalf("expired presign status=%d body=%s", resp.StatusCode, body)
	}

	// A valid presigned URL does not verify on a different path.
	validReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/sig-bucket/key.txt?X-Amz-Expires=60", nil)
	validURL, _, err := v4.NewSigner().PresignHTTP(context.Background(),
		aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"},
		validReq, auth.SHA256Hex(nil), "s3", "us-east-1", now)
	if err != nil {
		t.Fatalf("presign valid: %v", err)
	}
	otherURL := strings.Replace(validURL, "/sig-bucket/key.txt", "/sig-bucket/other.txt", 1)
	resp2, err := http.Get(otherURL)
	if err != nil {
		t.Fatalf("replayed presign: %v", err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusForbidden || !bytes.Contains(body2, []byte("SignatureDoesNotMatch")) {
		t.Fatalf("path replay status=%d body=%s", resp2.StatusCode, body2)
	}
}

func TestAWSSigV4S3FlagOffParity(t *testing.T) {
	srv, _ := newSigV4S3Server(t, false)
	ctx := context.Background()
	client := s3SDKClient(t, srv.URL, "test", "wrong", true)
	if _, err := client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String("sig-bucket")}); err != nil {
		t.Fatalf("flag-off CreateBucket: %v", err)
	}
	if _, err := client.PutObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("k"), Body: bytes.NewReader([]byte("flag off body")),
	}); err != nil {
		t.Fatalf("flag-off wrong-secret PutObject should succeed: %v", err)
	}
	out, err := client.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String("sig-bucket"), Key: aws.String("k")})
	if err != nil {
		t.Fatalf("flag-off GetObject: %v", err)
	}
	got, _ := io.ReadAll(out.Body)
	out.Body.Close()
	if string(got) != "flag off body" {
		t.Fatalf("flag-off body = %q", got)
	}
}

func s3ChunkSignature(secret string, scope auth.CredentialScope, amzDate, prevSig, payloadHash string) string {
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256-PAYLOAD",
		amzDate,
		scope.CredentialScopeString(),
		prevSig,
		auth.SHA256Hex(nil),
		payloadHash,
	}, "\n")
	key := auth.DeriveSigningKey(secret, scope.Date, scope.Region, scope.Service)
	return hex.EncodeToString(auth.HMACSHA256(key, []byte(stringToSign)))
}

func buildS3SignedChunkedBody(payload []byte, chunkSize int, secret string, scope auth.CredentialScope, amzDate, seedSig string) (string, string) {
	var b strings.Builder
	prev := seedSig
	for off := 0; off < len(payload); off += chunkSize {
		end := off + chunkSize
		if end > len(payload) {
			end = len(payload)
		}
		chunk := payload[off:end]
		sig := s3ChunkSignature(secret, scope, amzDate, prev, auth.SHA256Hex(chunk))
		fmt.Fprintf(&b, "%x;chunk-signature=%s\r\n", len(chunk), sig)
		b.Write(chunk)
		b.WriteString("\r\n")
		prev = sig
	}
	finalSig := s3ChunkSignature(secret, scope, amzDate, prev, auth.SHA256Hex(nil))
	fmt.Fprintf(&b, "0;chunk-signature=%s\r\n\r\n", finalSig)
	return b.String(), finalSig
}

func newRawS3PUTRequest(t *testing.T, endpoint, path, body, payloadHash string, extraHeaders map[string]string) *http.Request {
	t.Helper()
	req, err := http.NewRequest(http.MethodPut, endpoint+path, strings.NewReader(body))
	if err != nil {
		t.Fatalf("new PUT: %v", err)
	}
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
	}
	return req
}

func TestAWSSigV4S3SignedAWSChunkedUpload(t *testing.T) {
	srv, _ := newSigV4S3Server(t, true)
	ctx := context.Background()
	client := s3SDKClient(t, srv.URL, "test", "test", true)
	if _, err := client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String("sig-bucket")}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	payload := []byte(strings.Repeat("chunked payload data ", 100))
	now := time.Now().UTC()
	amzDate := now.Format("20060102T150405Z")
	scope := auth.CredentialScope{AccessKeyID: "test", Date: amzDate[:8], Region: "us-east-1", Service: "s3"}
	// Sign the seed request with the streaming payload marker.
	seedReq := httptest.NewRequest(http.MethodPut, srv.URL+"/sig-bucket/chunked.bin", nil)
	seedReq.Header.Set("X-Amz-Content-Sha256", auth.StreamingPayloadSigned)
	seedReq.Header.Set("Content-Encoding", "aws-chunked")
	seedReq.Header.Set("X-Amz-Decoded-Content-Length", fmt.Sprintf("%d", len(payload)))
	seedSig := signS3RawAt(t, seedReq, auth.StreamingPayloadSigned, now,
		"x-amz-content-sha256", "content-encoding", "x-amz-decoded-content-length")
	chunkedBody, _ := buildS3SignedChunkedBody(payload, 300, "test", scope, amzDate, seedSig)

	req := newRawS3PUTRequest(t, srv.URL, "/sig-bucket/chunked.bin", chunkedBody, auth.StreamingPayloadSigned, map[string]string{
		"X-Amz-Content-Sha256":         auth.StreamingPayloadSigned,
		"Content-Encoding":             "aws-chunked",
		"X-Amz-Decoded-Content-Length": fmt.Sprintf("%d", len(payload)),
	})
	req.Header.Set("Authorization", seedReq.Header.Get("Authorization"))
	req.Header.Set("X-Amz-Date", amzDate)
	req.ContentLength = int64(len(chunkedBody))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("signed chunked PUT: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("signed chunked PUT status=%d body=%s", resp.StatusCode, body)
	}
	out, err := client.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String("sig-bucket"), Key: aws.String("chunked.bin")})
	if err != nil {
		t.Fatalf("GetObject chunked: %v", err)
	}
	got, _ := io.ReadAll(out.Body)
	out.Body.Close()
	if !bytes.Equal(got, payload) {
		t.Fatalf("chunked object length=%d want %d", len(got), len(payload))
	}

	// Tampered chunk data must be rejected and leave no object behind. The
	// seed signature is valid for this path; only the chunk signature breaks.
	tamperedBody := strings.Replace(chunkedBody, "chunked payload data", "Chunked payload data", 1)
	tamperedSeed := httptest.NewRequest(http.MethodPut, srv.URL+"/sig-bucket/tampered.bin", nil)
	tamperedSeed.Header.Set("X-Amz-Content-Sha256", auth.StreamingPayloadSigned)
	tamperedSeed.Header.Set("Content-Encoding", "aws-chunked")
	tamperedSeed.Header.Set("X-Amz-Decoded-Content-Length", fmt.Sprintf("%d", len(payload)))
	signS3RawAt(t, tamperedSeed, auth.StreamingPayloadSigned, now,
		"x-amz-content-sha256", "content-encoding", "x-amz-decoded-content-length")
	badReq := newRawS3PUTRequest(t, srv.URL, "/sig-bucket/tampered.bin", tamperedBody, auth.StreamingPayloadSigned, map[string]string{
		"X-Amz-Content-Sha256":         auth.StreamingPayloadSigned,
		"Content-Encoding":             "aws-chunked",
		"X-Amz-Decoded-Content-Length": fmt.Sprintf("%d", len(payload)),
	})
	badReq.Header.Set("Authorization", tamperedSeed.Header.Get("Authorization"))
	badReq.Header.Set("X-Amz-Date", amzDate)
	badReq.ContentLength = int64(len(tamperedBody))
	badResp, err := http.DefaultClient.Do(badReq)
	if err != nil {
		t.Fatalf("tampered chunked PUT: %v", err)
	}
	badOut, _ := io.ReadAll(badResp.Body)
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusForbidden || !bytes.Contains(badOut, []byte("SignatureDoesNotMatch")) {
		t.Fatalf("tampered chunk status=%d body=%s", badResp.StatusCode, badOut)
	}
	if _, err := client.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String("sig-bucket"), Key: aws.String("tampered.bin")}); err == nil {
		t.Fatal("tampered chunk upload persisted an object")
	}

	// Wrong seed secret.
	badSecretBody, _ := buildS3SignedChunkedBody(payload, 300, "wrong", scope, amzDate, seedSig)
	wrongSeed := httptest.NewRequest(http.MethodPut, srv.URL+"/sig-bucket/bad-secret.bin", nil)
	wrongSeed.Header.Set("X-Amz-Content-Sha256", auth.StreamingPayloadSigned)
	wrongSeed.Header.Set("Content-Encoding", "aws-chunked")
	wrongSeed.Header.Set("X-Amz-Decoded-Content-Length", fmt.Sprintf("%d", len(payload)))
	wrongSeedSig := signS3RawSecret(t, wrongSeed, auth.StreamingPayloadSigned, now, "wrong",
		"x-amz-content-sha256", "content-encoding", "x-amz-decoded-content-length")
	if wrongSeedSig == "" {
		t.Fatal("failed to sign wrong-secret seed request")
	}
	secretReq := newRawS3PUTRequest(t, srv.URL, "/sig-bucket/bad-secret.bin", badSecretBody, auth.StreamingPayloadSigned, map[string]string{
		"X-Amz-Content-Sha256":         auth.StreamingPayloadSigned,
		"Content-Encoding":             "aws-chunked",
		"X-Amz-Decoded-Content-Length": fmt.Sprintf("%d", len(payload)),
	})
	secretReq.Header.Set("Authorization", wrongSeed.Header.Get("Authorization"))
	secretReq.Header.Set("X-Amz-Date", amzDate)
	secretReq.ContentLength = int64(len(badSecretBody))
	secretResp, err := http.DefaultClient.Do(secretReq)
	if err != nil {
		t.Fatalf("wrong secret chunked PUT: %v", err)
	}
	secretOut, _ := io.ReadAll(secretResp.Body)
	secretResp.Body.Close()
	if secretResp.StatusCode != http.StatusForbidden || !bytes.Contains(secretOut, []byte("SignatureDoesNotMatch")) {
		t.Fatalf("wrong secret chunk status=%d body=%s", secretResp.StatusCode, secretOut)
	}
}

func signS3RawSecret(t *testing.T, req *http.Request, payloadHash string, signedAt time.Time, secret string, extraSigned ...string) string {
	t.Helper()
	amzDate := signedAt.UTC().Format("20060102T150405Z")
	req.Header.Set("X-Amz-Date", amzDate)
	headers := map[string]string{
		"host":       req.Host,
		"x-amz-date": amzDate,
	}
	for _, name := range extraSigned {
		lower := strings.ToLower(name)
		if lower == "host" || lower == "x-amz-date" {
			continue
		}
		if lower == "content-length" {
			if req.ContentLength >= 0 {
				headers[lower] = fmt.Sprintf("%d", req.ContentLength)
			}
			continue
		}
		headers[lower] = req.Header.Get(lower)
	}
	names := make([]string, 0, len(headers))
	for name := range headers {
		names = append(names, name)
	}
	sort.Strings(names)
	signedHeaders := strings.Join(names, ";")
	canonicalHeaders := auth.CanonicalHeaders(signedHeaders, func(name string) string { return headers[name] })
	rawPath := req.URL.EscapedPath()
	if rawPath == "" {
		rawPath = "/"
	}
	scope := auth.CredentialScope{AccessKeyID: "test", Date: amzDate[:8], Region: "us-east-1", Service: "s3"}
	canonical := req.Method + "\n" + auth.CanonicalURI("s3", rawPath) + "\n" +
		auth.CanonicalQueryString(req.URL.RawQuery, false) + "\n" +
		canonicalHeaders + "\n" + signedHeaders + "\n" + payloadHash
	toSign := auth.AlgorithmSigV4 + "\n" + amzDate + "\n" + scope.CredentialScopeString() + "\n" +
		auth.SHA256Hex([]byte(canonical))
	sig := hex.EncodeToString(auth.HMACSHA256(
		auth.DeriveSigningKey(secret, scope.Date, scope.Region, scope.Service), []byte(toSign)))
	req.Header.Set("Authorization", auth.AlgorithmSigV4+" Credential=test/"+scope.CredentialScopeString()+
		", SignedHeaders="+signedHeaders+", Signature="+sig)
	return sig
}

func TestAWSSigV4S3SignedTrailerChunkedUpload(t *testing.T) {
	srv, _ := newSigV4S3Server(t, true)
	ctx := context.Background()
	client := s3SDKClient(t, srv.URL, "test", "test", true)
	if _, err := client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String("sig-bucket")}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	payload := []byte("signed chunked trailer payload")
	sum := crc32.ChecksumIEEE(payload)
	var crcBytes [4]byte
	binary.BigEndian.PutUint32(crcBytes[:], sum)
	crc := base64.StdEncoding.EncodeToString(crcBytes[:])

	now := time.Now().UTC()
	amzDate := now.Format("20060102T150405Z")
	scope := auth.CredentialScope{AccessKeyID: "test", Date: amzDate[:8], Region: "us-east-1", Service: "s3"}
	seed := httptest.NewRequest(http.MethodPut, srv.URL+"/sig-bucket/trailer-signed.bin", nil)
	seed.Header.Set("X-Amz-Content-Sha256", auth.StreamingPayloadSignedTrailer)
	seed.Header.Set("Content-Encoding", "aws-chunked")
	seed.Header.Set("X-Amz-Decoded-Content-Length", fmt.Sprintf("%d", len(payload)))
	seed.Header.Set("X-Amz-Trailer", "x-amz-checksum-crc32")
	seedSig := signS3RawAt(t, seed, auth.StreamingPayloadSignedTrailer, now,
		"x-amz-content-sha256", "content-encoding", "x-amz-decoded-content-length", "x-amz-trailer")

	chunkSig := s3ChunkSignature("test", scope, amzDate, seedSig, auth.SHA256Hex(payload))
	zeroSig := s3ChunkSignature("test", scope, amzDate, chunkSig, auth.SHA256Hex(nil))
	canonicalTrailer := fmt.Sprintf("x-amz-checksum-crc32:%s\n", crc)
	trailerToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256-TRAILER", amzDate, scope.CredentialScopeString(), zeroSig,
		auth.SHA256Hex([]byte(canonicalTrailer)),
	}, "\n")
	trailerSig := hex.EncodeToString(auth.HMACSHA256(
		auth.DeriveSigningKey("test", scope.Date, scope.Region, scope.Service), []byte(trailerToSign)))
	body := fmt.Sprintf("%x;chunk-signature=%s\r\n%s\r\n0;chunk-signature=%s\r\n"+
		"x-amz-checksum-crc32:%s\r\nx-amz-trailer-signature:%s\r\n\r\n",
		len(payload), chunkSig, payload, zeroSig, crc, trailerSig)
	req := newRawS3PUTRequest(t, srv.URL, "/sig-bucket/trailer-signed.bin", body, auth.StreamingPayloadSignedTrailer, map[string]string{
		"X-Amz-Content-Sha256":         auth.StreamingPayloadSignedTrailer,
		"Content-Encoding":             "aws-chunked",
		"X-Amz-Decoded-Content-Length": fmt.Sprintf("%d", len(payload)),
		"X-Amz-Trailer":                "x-amz-checksum-crc32",
	})
	req.Header.Set("Authorization", seed.Header.Get("Authorization"))
	req.Header.Set("X-Amz-Date", amzDate)
	req.ContentLength = int64(len(body))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("signed trailer PUT: %v", err)
	}
	respBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("signed trailer status=%d body=%s", resp.StatusCode, respBody)
	}
	out, err := client.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String("sig-bucket"), Key: aws.String("trailer-signed.bin")})
	if err != nil {
		t.Fatalf("GetObject signed trailer: %v", err)
	}
	got, _ := io.ReadAll(out.Body)
	out.Body.Close()
	if !bytes.Equal(got, payload) {
		t.Fatalf("signed trailer object = %q", got)
	}

	// Tampering the trailer checksum while keeping its signature breaks the
	// trailer signature check.
	tampered := strings.Replace(body, crc, "AAAAAA==", 1)
	req2 := newRawS3PUTRequest(t, srv.URL, "/sig-bucket/trailer-signed.bin", tampered, auth.StreamingPayloadSignedTrailer, map[string]string{
		"X-Amz-Content-Sha256":         auth.StreamingPayloadSignedTrailer,
		"Content-Encoding":             "aws-chunked",
		"X-Amz-Decoded-Content-Length": fmt.Sprintf("%d", len(payload)),
		"X-Amz-Trailer":                "x-amz-checksum-crc32",
	})
	req2.Header.Set("Authorization", seed.Header.Get("Authorization"))
	req2.Header.Set("X-Amz-Date", amzDate)
	req2.ContentLength = int64(len(tampered))
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatalf("tampered trailer PUT: %v", err)
	}
	resp2Body, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusForbidden || !bytes.Contains(resp2Body, []byte("SignatureDoesNotMatch")) {
		t.Fatalf("tampered trailer status=%d body=%s", resp2.StatusCode, resp2Body)
	}
}

func TestAWSSigV4S3UnsignedTrailerChunkedUpload(t *testing.T) {
	srv, _ := newSigV4S3Server(t, true)
	ctx := context.Background()
	client := s3SDKClient(t, srv.URL, "test", "test", true)
	if _, err := client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String("sig-bucket")}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	payload := []byte("unsigned aws-chunked with trailing checksum")
	sum := crc32.ChecksumIEEE(payload)
	var crcBytes [4]byte
	binary.BigEndian.PutUint32(crcBytes[:], sum)
	crc := base64.StdEncoding.EncodeToString(crcBytes[:])

	build := func(checksum string) string {
		return fmt.Sprintf("%x\r\n%s\r\n0\r\nx-amz-checksum-crc32:%s\r\n\r\n", len(payload), payload, checksum)
	}
	now := time.Now().UTC()
	amzDate := now.Format("20060102T150405Z")
	send := func(key, checksum string) *http.Response {
		req := httptest.NewRequest(http.MethodPut, srv.URL+"/sig-bucket/"+key, nil)
		req.Header.Set("X-Amz-Content-Sha256", auth.StreamingUnsignedTrailer)
		req.Header.Set("Content-Encoding", "aws-chunked")
		req.Header.Set("X-Amz-Decoded-Content-Length", fmt.Sprintf("%d", len(payload)))
		req.Header.Set("X-Amz-Trailer", "x-amz-checksum-crc32")
		sig := signS3RawAt(t, req, auth.StreamingUnsignedTrailer, now,
			"x-amz-content-sha256", "content-encoding", "x-amz-decoded-content-length", "x-amz-trailer")
		body := build(checksum)
		rawReq := newRawS3PUTRequest(t, srv.URL, "/sig-bucket/"+key, body, auth.StreamingUnsignedTrailer, map[string]string{
			"X-Amz-Content-Sha256":         auth.StreamingUnsignedTrailer,
			"Content-Encoding":             "aws-chunked",
			"X-Amz-Decoded-Content-Length": fmt.Sprintf("%d", len(payload)),
			"X-Amz-Trailer":                "x-amz-checksum-crc32",
		})
		rawReq.Header.Set("Authorization", req.Header.Get("Authorization"))
		rawReq.Header.Set("X-Amz-Date", amzDate)
		rawReq.ContentLength = int64(len(body))
		resp, err := http.DefaultClient.Do(rawReq)
		if err != nil {
			t.Fatalf("unsigned trailer PUT: %v", err)
		}
		_ = sig
		return resp
	}
	okResp := send("trailer-ok.bin", crc)
	okBody, _ := io.ReadAll(okResp.Body)
	okResp.Body.Close()
	if okResp.StatusCode != http.StatusOK {
		t.Fatalf("unsigned trailer PUT status=%d body=%s", okResp.StatusCode, okBody)
	}
	out, err := client.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String("sig-bucket"), Key: aws.String("trailer-ok.bin")})
	if err != nil {
		t.Fatalf("GetObject trailer: %v", err)
	}
	got, _ := io.ReadAll(out.Body)
	out.Body.Close()
	if !bytes.Equal(got, payload) {
		t.Fatalf("trailer object = %q", got)
	}
	badResp := send("trailer-bad.bin", "AAAAAA==")
	badBody, _ := io.ReadAll(badResp.Body)
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest || !bytes.Contains(badBody, []byte("BadDigest")) {
		t.Fatalf("bad trailer status=%d body=%s", badResp.StatusCode, badBody)
	}
}

func TestAWSSigV4S3PresignedPostPolicyRejections(t *testing.T) {
	srv, _ := newSigV4S3Server(t, true)
	ctx := context.Background()
	client := s3SDKClient(t, srv.URL, "test", "test", true)
	if _, err := client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String("sig-bucket")}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	presigner := awss3.NewPresignClient(client)
	post, err := presigner.PresignPostObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("policy.txt"),
	})
	if err != nil {
		t.Fatalf("PresignPostObject: %v", err)
	}

	// Policy condition failure: key changed after signing.
	badKey := cloneFields(post.Values)
	badKey["key"] = "different.txt"
	resp := sendPresignedPost(t, post.URL, badKey, "file", "policy.txt", []byte("data"))
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden || !bytes.Contains(body, []byte("AccessDenied")) {
		t.Fatalf("bad key policy status=%d body=%s", resp.StatusCode, body)
	}

	// Tampered policy without re-signing.
	tampered := cloneFields(post.Values)
	decoded, _ := base64.StdEncoding.DecodeString(tampered["policy"])
	var doc map[string]any
	_ = json.Unmarshal(decoded, &doc)
	doc["expiration"] = time.Now().UTC().Add(time.Hour).Format(time.RFC3339)
	reencoded, _ := json.Marshal(doc)
	tampered["policy"] = base64.StdEncoding.EncodeToString(reencoded)
	resp = sendPresignedPost(t, post.URL, tampered, "file", "policy.txt", []byte("data"))
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden || !bytes.Contains(body, []byte("SignatureDoesNotMatch")) {
		t.Fatalf("tampered policy status=%d body=%s", resp.StatusCode, body)
	}

	// Expired policy with a valid signature over the expired document.
	expired := cloneFields(post.Values)
	doc["expiration"] = time.Now().UTC().Add(-time.Minute).Format(time.RFC3339)
	reencoded, _ = json.Marshal(doc)
	expiredPolicy := base64.StdEncoding.EncodeToString(reencoded)
	expired["policy"] = expiredPolicy
	cred := expired["X-Amz-Credential"]
	parts := strings.Split(cred, "/")
	signingKey := auth.DeriveSigningKey("test", parts[1], parts[2], parts[3])
	expired["X-Amz-Signature"] = hex.EncodeToString(auth.HMACSHA256(signingKey, []byte(expiredPolicy)))
	resp = sendPresignedPost(t, post.URL, expired, "file", "policy.txt", []byte("data"))
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden || !bytes.Contains(body, []byte("Policy expired")) {
		t.Fatalf("expired policy status=%d body=%s", resp.StatusCode, body)
	}

	// Missing signature.
	missing := cloneFields(post.Values)
	delete(missing, "X-Amz-Signature")
	resp = sendPresignedPost(t, post.URL, missing, "file", "policy.txt", []byte("data"))
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden || !bytes.Contains(body, []byte("AccessDenied")) {
		t.Fatalf("missing signature status=%d body=%s", resp.StatusCode, body)
	}

	// starts-with and content-length-range conditions.
	condPost, err := presigner.PresignPostObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("uploads/one.txt"),
	}, func(o *awss3.PresignPostOptions) {
		o.Conditions = []any{
			[]any{"starts-with", "$key", "uploads/"},
			[]any{"content-length-range", 1, 4},
		}
	})
	if err != nil {
		t.Fatalf("PresignPostObject conditions: %v", err)
	}
	okResp := sendPresignedPost(t, condPost.URL, condPost.Values, "file", "one.txt", []byte("tiny"))
	okResp.Body.Close()
	if okResp.StatusCode != http.StatusNoContent {
		t.Fatalf("policy accepted upload status=%d", okResp.StatusCode)
	}
	large := sendPresignedPost(t, condPost.URL, condPost.Values, "file", "one.txt", []byte("too large"))
	largeBody, _ := io.ReadAll(large.Body)
	large.Body.Close()
	if large.StatusCode != http.StatusBadRequest || !bytes.Contains(largeBody, []byte("EntityTooLarge")) {
		t.Fatalf("content-length-range status=%d body=%s", large.StatusCode, largeBody)
	}
	extraCond := cloneFields(condPost.Values)
	extraCond["key"] = "not-uploads/two.txt"
	badPrefix := sendPresignedPost(t, condPost.URL, extraCond, "file", "two.txt", []byte("a"))
	badPrefixBody, _ := io.ReadAll(badPrefix.Body)
	badPrefix.Body.Close()
	if badPrefix.StatusCode != http.StatusForbidden || !bytes.Contains(badPrefixBody, []byte("AccessDenied")) {
		t.Fatalf("starts-with status=%d body=%s", badPrefix.StatusCode, badPrefixBody)
	}
}

func cloneFields(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func TestAWSSigV4S3SDKv1Lifecycle(t *testing.T) {
	srv, _ := newSigV4S3Server(t, true)
	ctx := context.Background()
	good := v1s3.New(sigv4V1Session(srv.URL, "test", "test"))
	if _, err := good.CreateBucketWithContext(ctx, &v1s3.CreateBucketInput{Bucket: v1aws.String("sig-bucket")}); err != nil {
		t.Fatalf("v1 CreateBucket: %v", err)
	}
	payload := []byte("sdk v1 signed s3")
	if _, err := good.PutObjectWithContext(ctx, &v1s3.PutObjectInput{
		Bucket: v1aws.String("sig-bucket"), Key: v1aws.String("v1.txt"), Body: bytes.NewReader(payload),
	}); err != nil {
		t.Fatalf("v1 PutObject: %v", err)
	}
	getOut, err := good.GetObjectWithContext(ctx, &v1s3.GetObjectInput{
		Bucket: v1aws.String("sig-bucket"), Key: v1aws.String("v1.txt"),
	})
	if err != nil {
		t.Fatalf("v1 GetObject: %v", err)
	}
	got, _ := io.ReadAll(getOut.Body)
	getOut.Body.Close()
	if !bytes.Equal(got, payload) {
		t.Fatalf("v1 GetObject = %q", got)
	}
	if _, err := good.HeadObjectWithContext(ctx, &v1s3.HeadObjectInput{
		Bucket: v1aws.String("sig-bucket"), Key: v1aws.String("v1.txt"),
	}); err != nil {
		t.Fatalf("v1 HeadObject: %v", err)
	}
	mp, err := good.CreateMultipartUploadWithContext(ctx, &v1s3.CreateMultipartUploadInput{
		Bucket: v1aws.String("sig-bucket"), Key: v1aws.String("v1-mp.txt"),
	})
	if err != nil {
		t.Fatalf("v1 CreateMultipartUpload: %v", err)
	}
	partOut, err := good.UploadPartWithContext(ctx, &v1s3.UploadPartInput{
		Bucket: v1aws.String("sig-bucket"), Key: v1aws.String("v1-mp.txt"),
		UploadId: mp.UploadId, PartNumber: v1aws.Int64(1), Body: bytes.NewReader(payload),
	})
	if err != nil {
		t.Fatalf("v1 UploadPart: %v", err)
	}
	mpCopy, err := good.CreateMultipartUploadWithContext(ctx, &v1s3.CreateMultipartUploadInput{
		Bucket: v1aws.String("sig-bucket"), Key: v1aws.String("v1-copy.txt"),
	})
	if err != nil {
		t.Fatalf("v1 CreateMultipartUpload copy: %v", err)
	}
	copyPart, err := good.UploadPartCopyWithContext(ctx, &v1s3.UploadPartCopyInput{
		Bucket: v1aws.String("sig-bucket"), Key: v1aws.String("v1-copy.txt"),
		UploadId: mpCopy.UploadId, PartNumber: v1aws.Int64(1),
		CopySource: v1aws.String("sig-bucket/v1.txt"),
	})
	if err != nil {
		t.Fatalf("v1 UploadPartCopy: %v", err)
	}
	if _, err := good.CompleteMultipartUploadWithContext(ctx, &v1s3.CompleteMultipartUploadInput{
		Bucket: v1aws.String("sig-bucket"), Key: v1aws.String("v1-mp.txt"), UploadId: mp.UploadId,
		MultipartUpload: &v1s3.CompletedMultipartUpload{Parts: []*v1s3.CompletedPart{
			{PartNumber: v1aws.Int64(1), ETag: partOut.ETag},
		}},
	}); err != nil {
		t.Fatalf("v1 CompleteMultipartUpload: %v", err)
	}
	if _, err := good.CompleteMultipartUploadWithContext(ctx, &v1s3.CompleteMultipartUploadInput{
		Bucket: v1aws.String("sig-bucket"), Key: v1aws.String("v1-copy.txt"), UploadId: mpCopy.UploadId,
		MultipartUpload: &v1s3.CompletedMultipartUpload{Parts: []*v1s3.CompletedPart{
			{PartNumber: v1aws.Int64(1), ETag: copyPart.CopyPartResult.ETag},
		}},
	}); err != nil {
		t.Fatalf("v1 CompleteMultipartUpload copy: %v", err)
	}
	bad := v1s3.New(sigv4V1Session(srv.URL, "test", "wrong"))
	_, err = bad.PutObjectWithContext(ctx, &v1s3.PutObjectInput{
		Bucket: v1aws.String("sig-bucket"), Key: v1aws.String("v1-bad.txt"), Body: bytes.NewReader(payload),
	})
	if err == nil || sigv4V1ErrorCode(t, err) != "SignatureDoesNotMatch" {
		t.Fatalf("v1 wrong secret error = %v", err)
	}
}
