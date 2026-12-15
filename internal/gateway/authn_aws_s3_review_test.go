package gateway

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	awss3types "github.com/aws/aws-sdk-go-v2/service/s3/types"

	awsadapter "jaiscloud/internal/aws/adapter"
	"jaiscloud/internal/aws/auth"
)

func buildS3UnsignedChunkedBody(payload []byte, chunkSize int) string {
	var b strings.Builder
	for off := 0; off < len(payload); off += chunkSize {
		end := off + chunkSize
		if end > len(payload) {
			end = len(payload)
		}
		chunk := payload[off:end]
		fmt.Fprintf(&b, "%x\r\n", len(chunk))
		b.Write(chunk)
		b.WriteString("\r\n")
	}
	b.WriteString("0\r\n\r\n")
	return b.String()
}

func TestAWSSigV4S3AWSChunkedHexPayloadIntegrity(t *testing.T) {
	srv, _ := newSigV4S3Server(t, true)
	ctx := context.Background()
	client := s3SDKClient(t, srv.URL, "test", "test", true)
	if _, err := client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String("sig-bucket")}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	payload := []byte("aws-chunked framed payload content")
	declared := auth.SHA256Hex(payload)
	now := time.Now().UTC()
	amzDate := now.Format("20060102T150405Z")
	body := buildS3UnsignedChunkedBody(payload, 8)
	send := func(key, body string) *http.Response {
		seed := httptest.NewRequest(http.MethodPut, srv.URL+"/sig-bucket/"+key, nil)
		seed.Header.Set("X-Amz-Content-Sha256", declared)
		seed.Header.Set("Content-Encoding", "aws-chunked")
		seed.Header.Set("X-Amz-Decoded-Content-Length", fmt.Sprintf("%d", len(payload)))
		signS3RawAt(t, seed, declared, now,
			"x-amz-content-sha256", "content-encoding", "x-amz-decoded-content-length")
		req := newRawS3PUTRequest(t, srv.URL, "/sig-bucket/"+key, body, declared, map[string]string{
			"X-Amz-Content-Sha256":         declared,
			"Content-Encoding":             "aws-chunked",
			"X-Amz-Decoded-Content-Length": fmt.Sprintf("%d", len(payload)),
		})
		req.Header.Set("Authorization", seed.Header.Get("Authorization"))
		req.Header.Set("X-Amz-Date", amzDate)
		req.ContentLength = int64(len(body))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("chunked PUT: %v", err)
		}
		return resp
	}

	okResp := send("chunked-hex.bin", body)
	okBody, _ := io.ReadAll(okResp.Body)
	okResp.Body.Close()
	if okResp.StatusCode != http.StatusOK {
		t.Fatalf("valid aws-chunked hex PUT status=%d body=%s", okResp.StatusCode, okBody)
	}
	out, err := client.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String("sig-bucket"), Key: aws.String("chunked-hex.bin")})
	if err != nil {
		t.Fatalf("GetObject chunked hex: %v", err)
	}
	got, _ := io.ReadAll(out.Body)
	out.Body.Close()
	if !bytes.Equal(got, payload) {
		t.Fatalf("chunked hex stored %q, want %q", got, payload)
	}

	// Valid framing, tampered decoded payload -> XAmzContentSHA256Mismatch.
	tampered := strings.Replace(body, "aws-chun", "AWS-chun", 1)
	if tampered == body {
		t.Fatal("tamper did not change body")
	}
	badResp := send("chunked-hex-tampered.bin", tampered)
	badBody, _ := io.ReadAll(badResp.Body)
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest || !bytes.Contains(badBody, []byte("XAmzContentSHA256Mismatch")) {
		t.Fatalf("tampered chunked hex status=%d body=%s", badResp.StatusCode, badBody)
	}
	if _, err := client.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String("sig-bucket"), Key: aws.String("chunked-hex-tampered.bin")}); err == nil {
		t.Fatal("tampered chunked hex upload stored an object")
	}

	// Malformed chunk framing -> IncompleteBody 400.
	framing := "zz\r\n" + body
	framingResp := send("chunked-hex-framing.bin", framing)
	framingBody, _ := io.ReadAll(framingResp.Body)
	framingResp.Body.Close()
	if framingResp.StatusCode != http.StatusBadRequest || !bytes.Contains(framingBody, []byte("IncompleteBody")) {
		t.Fatalf("malformed chunk framing status=%d body=%s", framingResp.StatusCode, framingBody)
	}

	// Adding unsigned Content-Encoding: aws-chunked to a valid plain signed
	// request must not bypass payload verification or store attacker framing.
	plain := []byte("plain signed payload")
	plainHash := auth.SHA256Hex(plain)
	plainSeed := httptest.NewRequest(http.MethodPut, srv.URL+"/sig-bucket/plain-chunked.bin", nil)
	plainSeed.Header.Set("X-Amz-Content-Sha256", plainHash)
	signS3RawAt(t, plainSeed, plainHash, now, "x-amz-content-sha256")
	plainReq := newRawS3PUTRequest(t, srv.URL, "/sig-bucket/plain-chunked.bin", string(plain), plainHash, map[string]string{
		"X-Amz-Content-Sha256": plainHash,
		"Content-Encoding":     "aws-chunked",
	})
	plainReq.Header.Set("Authorization", plainSeed.Header.Get("Authorization"))
	plainReq.Header.Set("X-Amz-Date", amzDate)
	plainReq.ContentLength = int64(len(plain))
	plainResp, err := http.DefaultClient.Do(plainReq)
	if err != nil {
		t.Fatalf("plain aws-chunked PUT: %v", err)
	}
	plainBody, _ := io.ReadAll(plainResp.Body)
	plainResp.Body.Close()
	if plainResp.StatusCode != http.StatusBadRequest || !bytes.Contains(plainBody, []byte("IncompleteBody")) {
		t.Fatalf("unverified aws-chunked framing status=%d body=%s", plainResp.StatusCode, plainBody)
	}
}

func TestAWSSigV4S3ObjectXMLSubresourcesAuth(t *testing.T) {
	srv, _ := newSigV4S3Server(t, true)
	ctx := context.Background()
	client := s3SDKClient(t, srv.URL, "test", "test", true)
	if _, err := client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String("sig-bucket")}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	if _, err := client.PutObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("lock.txt"), Body: strings.NewReader("lock body"),
	}); err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	now := time.Now().UTC()
	amzDate := now.Format("20060102T150405Z")
	sendSignedBody := func(key, subresource, sendBody, declaredBody string, chunked bool) *http.Response {
		declared := auth.SHA256Hex([]byte(declaredBody))
		seed := httptest.NewRequest(http.MethodPut, srv.URL+"/sig-bucket/"+key+"?"+subresource, nil)
		seed.Header.Set("X-Amz-Content-Sha256", declared)
		if chunked {
			seed.Header.Set("Content-Encoding", "aws-chunked")
			seed.Header.Set("X-Amz-Decoded-Content-Length", fmt.Sprintf("%d", len(declaredBody)))
			signS3RawAt(t, seed, declared, now, "x-amz-content-sha256", "content-encoding", "x-amz-decoded-content-length")
		} else {
			signS3RawAt(t, seed, declared, now, "x-amz-content-sha256")
		}
		headers := map[string]string{"X-Amz-Content-Sha256": declared}
		if chunked {
			headers["Content-Encoding"] = "aws-chunked"
			headers["X-Amz-Decoded-Content-Length"] = fmt.Sprintf("%d", len(declaredBody))
		}
		req := newRawS3PUTRequest(t, srv.URL, "/sig-bucket/"+key+"?"+subresource, sendBody, declared, headers)
		req.Header.Set("Authorization", seed.Header.Get("Authorization"))
		req.Header.Set("X-Amz-Date", amzDate)
		req.ContentLength = int64(len(sendBody))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("signed %s PUT: %v", subresource, err)
		}
		return resp
	}

	legalXML := `<LegalHold xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>ON</Status></LegalHold>`
	ok := sendSignedBody("lock.txt", "legal-hold", legalXML, legalXML, false)
	okBody, _ := io.ReadAll(ok.Body)
	ok.Body.Close()
	if ok.StatusCode != http.StatusOK {
		t.Fatalf("valid legal-hold status=%d body=%s", ok.StatusCode, okBody)
	}
	// Tampered XML body with the original signed hash must be rejected.
	tamperedXML := strings.Replace(legalXML, ">ON<", ">NO<", 1)
	bad := sendSignedBody("lock.txt", "legal-hold", tamperedXML, legalXML, false)
	badBody, _ := io.ReadAll(bad.Body)
	bad.Body.Close()
	if bad.StatusCode != http.StatusBadRequest || !bytes.Contains(badBody, []byte("XAmzContentSHA256Mismatch")) {
		t.Fatalf("tampered legal-hold status=%d body=%s", bad.StatusCode, badBody)
	}
	holdOut, err := client.GetObjectLegalHold(ctx, &awss3.GetObjectLegalHoldInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("lock.txt"),
	})
	if err != nil || holdOut.LegalHold == nil || holdOut.LegalHold.Status != awss3types.ObjectLockLegalHoldStatusOn {
		t.Fatalf("GetObjectLegalHold after tampered body = %+v err=%v", holdOut, err)
	}

	// Valid aws-chunked legal-hold body (signed streamed chunks).
	scope := auth.CredentialScope{AccessKeyID: "test", Date: amzDate[:8], Region: "us-east-1", Service: "s3"}
	chunkSeed := httptest.NewRequest(http.MethodPut, srv.URL+"/sig-bucket/lock.txt?legal-hold", nil)
	chunkSeed.Header.Set("X-Amz-Content-Sha256", auth.StreamingPayloadSigned)
	chunkSeed.Header.Set("Content-Encoding", "aws-chunked")
	chunkSeed.Header.Set("X-Amz-Decoded-Content-Length", fmt.Sprintf("%d", len(legalXML)))
	chunkSeedSig := signS3RawAt(t, chunkSeed, auth.StreamingPayloadSigned, now,
		"x-amz-content-sha256", "content-encoding", "x-amz-decoded-content-length")
	chunkedBody, _ := buildS3SignedChunkedBody([]byte(legalXML), 8, "test", scope, amzDate, chunkSeedSig)
	chunkedReq := newRawS3PUTRequest(t, srv.URL, "/sig-bucket/lock.txt?legal-hold", chunkedBody, auth.StreamingPayloadSigned, map[string]string{
		"X-Amz-Content-Sha256":         auth.StreamingPayloadSigned,
		"Content-Encoding":             "aws-chunked",
		"X-Amz-Decoded-Content-Length": fmt.Sprintf("%d", len(legalXML)),
	})
	chunkedReq.Header.Set("Authorization", chunkSeed.Header.Get("Authorization"))
	chunkedReq.Header.Set("X-Amz-Date", amzDate)
	chunkedReq.ContentLength = int64(len(chunkedBody))
	chunkedOK, err := http.DefaultClient.Do(chunkedReq)
	if err != nil {
		t.Fatalf("chunked legal-hold PUT: %v", err)
	}
	chunkedOKBody, _ := io.ReadAll(chunkedOK.Body)
	chunkedOK.Body.Close()
	if chunkedOK.StatusCode != http.StatusOK {
		t.Fatalf("valid chunked legal-hold status=%d body=%s", chunkedOK.StatusCode, chunkedOKBody)
	}
	tamperedChunked := strings.Replace(chunkedBody, "<LegalHo", "<LegalHO", 1)
	if tamperedChunked == chunkedBody {
		t.Fatal("tampered chunked legal-hold did not change")
	}
	chunkedBadReq := newRawS3PUTRequest(t, srv.URL, "/sig-bucket/lock.txt?legal-hold", tamperedChunked, auth.StreamingPayloadSigned, map[string]string{
		"X-Amz-Content-Sha256":         auth.StreamingPayloadSigned,
		"Content-Encoding":             "aws-chunked",
		"X-Amz-Decoded-Content-Length": fmt.Sprintf("%d", len(legalXML)),
	})
	chunkedBadReq.Header.Set("Authorization", chunkSeed.Header.Get("Authorization"))
	chunkedBadReq.Header.Set("X-Amz-Date", amzDate)
	chunkedBadReq.ContentLength = int64(len(tamperedChunked))
	chunkedBad, err := http.DefaultClient.Do(chunkedBadReq)
	if err != nil {
		t.Fatalf("tampered chunked legal-hold PUT: %v", err)
	}
	chunkedBadBody, _ := io.ReadAll(chunkedBad.Body)
	chunkedBad.Body.Close()
	if chunkedBad.StatusCode != http.StatusForbidden || !bytes.Contains(chunkedBadBody, []byte("SignatureDoesNotMatch")) {
		t.Fatalf("tampered chunked legal-hold status=%d body=%s", chunkedBad.StatusCode, chunkedBadBody)
	}

	// Retention carries the same XML-body auth path.
	retentionXML := `<Retention xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Mode>GOVERNANCE</Mode><RetainUntilDate>2030-01-01T00:00:00Z</RetainUntilDate></Retention>`
	retOK := sendSignedBody("lock.txt", "retention", retentionXML, retentionXML, false)
	retOKBody, _ := io.ReadAll(retOK.Body)
	retOK.Body.Close()
	if retOK.StatusCode != http.StatusOK {
		t.Fatalf("valid retention status=%d body=%s", retOK.StatusCode, retOKBody)
	}
	retTampered := strings.Replace(retentionXML, "2030", "2031", 1)
	retBad := sendSignedBody("lock.txt", "retention", retTampered, retentionXML, false)
	retBadBody, _ := io.ReadAll(retBad.Body)
	retBad.Body.Close()
	if retBad.StatusCode != http.StatusBadRequest || !bytes.Contains(retBadBody, []byte("XAmzContentSHA256Mismatch")) {
		t.Fatalf("tampered retention status=%d body=%s", retBad.StatusCode, retBadBody)
	}
}

type postFormField struct {
	name  string
	value string
}

type postFormFile struct {
	field    string
	filename string
	data     []byte
}

func buildPostMultipart(t *testing.T, fields []postFormField, files []postFormFile) ([]byte, string) {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	for _, f := range fields {
		if err := mw.WriteField(f.name, f.value); err != nil {
			t.Fatalf("write field %s: %v", f.name, err)
		}
	}
	for _, f := range files {
		fw, err := mw.CreateFormFile(f.field, f.filename)
		if err != nil {
			t.Fatalf("create file part: %v", err)
		}
		if _, err := fw.Write(f.data); err != nil {
			t.Fatalf("write file part: %v", err)
		}
	}
	if err := mw.Close(); err != nil {
		t.Fatalf("close multipart: %v", err)
	}
	return buf.Bytes(), mw.FormDataContentType()
}

func orderedFieldsFromMap(fields map[string]string) []postFormField {
	names := make([]string, 0, len(fields))
	for name := range fields {
		names = append(names, name)
	}
	for i := 0; i < len(names); i++ {
		for j := i + 1; j < len(names); j++ {
			if names[j] < names[i] {
				names[i], names[j] = names[j], names[i]
			}
		}
	}
	out := make([]postFormField, 0, len(names))
	for _, name := range names {
		out = append(out, postFormField{name: name, value: fields[name]})
	}
	return out
}

func sendPostMultipart(t *testing.T, endpoint, host string, fields []postFormField, files []postFormFile) *http.Response {
	t.Helper()
	body, contentType := buildPostMultipart(t, fields, files)
	req, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("new POST: %v", err)
	}
	if host != "" {
		req.Host = host
	}
	req.Header.Set("Content-Type", contentType)
	req.ContentLength = int64(len(body))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST request: %v", err)
	}
	return resp
}

func TestAWSSigV4S3PostObjectStandardFieldsAndFilename(t *testing.T) {
	srv, _ := newSigV4S3Server(t, true)
	ctx := context.Background()
	client := s3SDKClient(t, srv.URL, "test", "test", true)
	if _, err := client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String("sig-bucket")}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	presigner := awss3.NewPresignClient(client)
	post, err := presigner.PresignPostObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("uploads/${filename}"),
	}, func(o *awss3.PresignPostOptions) {
		o.Conditions = []any{
			[]any{"starts-with", "$key", "uploads/"},
			map[string]string{"acl": "public-read"},
			map[string]string{"x-amz-meta-owner": "alice"},
			map[string]string{"tagging": "env=prod"},
			map[string]string{"Cache-Control": "max-age=60"},
			[]any{"starts-with", "$Content-Disposition", "attachment; filename=\"file name.txt\""},
			[]any{"starts-with", "$Content-Type", "text/"},
			map[string]string{"Content-Encoding": "identity"},
			map[string]string{"Expires": "Wed, 21 Oct 2026 07:28:00 GMT"},
			map[string]string{"x-amz-storage-class": "STANDARD_IA"},
			map[string]string{"website-redirect-location": "/other"},
			map[string]string{"success_action_status": "201"},
		}
	})
	if err != nil {
		t.Fatalf("PresignPostObject: %v", err)
	}
	fields := post.Values
	fields["acl"] = "public-read"
	fields["x-amz-meta-owner"] = "alice"
	fields["tagging"] = "env=prod"
	fields["Cache-Control"] = "max-age=60"
	fields["Content-Disposition"] = `attachment; filename="${filename}"`
	fields["Content-Type"] = "text/plain; charset=utf-8"
	fields["Content-Encoding"] = "identity"
	fields["Expires"] = "Wed, 21 Oct 2026 07:28:00 GMT"
	fields["x-amz-storage-class"] = "STANDARD_IA"
	fields["website-redirect-location"] = "/other"
	fields["success_action_status"] = "201"
	body := []byte("posted field object body")
	resp := sendPostMultipart(t, post.URL, "", orderedFieldsFromMap(fields), []postFormFile{
		{field: "file", filename: `dir\sub\file name.txt`, data: body},
	})
	respBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("standard fields POST status=%d body=%s", resp.StatusCode, respBody)
	}
	if !strings.Contains(string(respBody), "<PostResponse") || !strings.Contains(string(respBody), "uploads/file name.txt") {
		t.Fatalf("PostResponse body = %s", respBody)
	}
	key := "uploads/file name.txt"
	out, err := client.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String("sig-bucket"), Key: aws.String(key)})
	if err != nil {
		t.Fatalf("GetObject posted fields: %v", err)
	}
	got, _ := io.ReadAll(out.Body)
	out.Body.Close()
	if !bytes.Equal(got, body) {
		t.Fatalf("posted body = %q", got)
	}
	head, err := client.HeadObject(ctx, &awss3.HeadObjectInput{Bucket: aws.String("sig-bucket"), Key: aws.String(key)})
	if err != nil {
		t.Fatalf("HeadObject posted fields: %v", err)
	}
	if aws.ToString(head.CacheControl) != "max-age=60" ||
		aws.ToString(head.ContentDisposition) != `attachment; filename="file name.txt"` ||
		aws.ToString(head.ContentEncoding) != "identity" ||
		aws.ToString(head.ContentType) != "text/plain; charset=utf-8" ||
		aws.ToString(head.WebsiteRedirectLocation) != "/other" ||
		head.StorageClass != awss3types.StorageClassStandardIa ||
		head.Metadata["owner"] != "alice" ||
		head.Expires == nil {
		t.Fatalf("posted HeadObject = %+v", head)
	}
	aclOut, err := client.GetObjectAcl(ctx, &awss3.GetObjectAclInput{Bucket: aws.String("sig-bucket"), Key: aws.String(key)})
	if err != nil {
		t.Fatalf("GetObjectAcl posted: %v", err)
	}
	publicRead := false
	for _, g := range aclOut.Grants {
		if g.Grantee != nil && g.Grantee.URI != nil &&
			*g.Grantee.URI == "http://acs.amazonaws.com/groups/global/AllUsers" &&
			g.Permission == awss3types.PermissionRead {
			publicRead = true
		}
	}
	if !publicRead {
		t.Fatalf("posted ACL grants = %+v", aclOut.Grants)
	}
	tagOut, err := client.GetObjectTagging(ctx, &awss3.GetObjectTaggingInput{Bucket: aws.String("sig-bucket"), Key: aws.String(key)})
	if err != nil || len(tagOut.TagSet) != 1 || aws.ToString(tagOut.TagSet[0].Key) != "env" || aws.ToString(tagOut.TagSet[0].Value) != "prod" {
		t.Fatalf("posted tags = %+v err=%v", tagOut, err)
	}

	// Duplicate fields comma-join per AWS POST form semantics.
	dupPost, err := presigner.PresignPostObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("dup.txt"),
	}, func(o *awss3.PresignPostOptions) {
		o.Conditions = []any{map[string]string{"x-amz-meta-dup": "a,b"}}
	})
	if err != nil {
		t.Fatalf("PresignPostObject dup: %v", err)
	}
	dupFields := orderedFieldsFromMap(dupPost.Values)
	dupFields = append(dupFields,
		postFormField{name: "x-amz-meta-dup", value: "a"},
		postFormField{name: "x-amz-meta-dup", value: "b"},
	)
	dupResp := sendPostMultipart(t, dupPost.URL, "", dupFields, []postFormFile{{field: "file", filename: "dup.txt", data: []byte("dup")}})
	dupResp.Body.Close()
	if dupResp.StatusCode != http.StatusNoContent {
		t.Fatalf("duplicate field POST status=%d", dupResp.StatusCode)
	}
	dupHead, err := client.HeadObject(ctx, &awss3.HeadObjectInput{Bucket: aws.String("sig-bucket"), Key: aws.String("dup.txt")})
	if err != nil || dupHead.Metadata["dup"] != "a,b" {
		t.Fatalf("duplicate field metadata = %+v err=%v", dupHead, err)
	}
}

func TestAWSSigV4S3PostObjectFileOrderAndSingleFile(t *testing.T) {
	srv, _ := newSigV4S3Server(t, true)
	ctx := context.Background()
	client := s3SDKClient(t, srv.URL, "test", "test", true)
	if _, err := client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String("sig-bucket")}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	presigner := awss3.NewPresignClient(client)
	post, err := presigner.PresignPostObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("order.txt"),
	}, func(o *awss3.PresignPostOptions) {
		o.Conditions = []any{map[string]string{"acl": "private"}}
	})
	if err != nil {
		t.Fatalf("PresignPostObject: %v", err)
	}
	fields := orderedFieldsFromMap(post.Values)
	fields = append(fields, postFormField{name: "acl", value: "private"})

	// Two file parts are rejected.
	dupBody, ctype := buildPostMultipartWithRaw(t, fields, []struct {
		name, filename string
		data           []byte
	}{
		{"file", "one.txt", []byte("first")},
		{"file", "two.txt", []byte("second")},
	})
	req, _ := http.NewRequest(http.MethodPost, post.URL, bytes.NewReader(dupBody))
	req.Header.Set("Content-Type", ctype)
	req.ContentLength = int64(len(dupBody))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("two-file POST: %v", err)
	}
	respBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest || !bytes.Contains(respBody, []byte("InvalidArgument")) {
		t.Fatalf("two-file POST status=%d body=%s", resp.StatusCode, respBody)
	}
	if _, err := client.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String("sig-bucket"), Key: aws.String("order.txt")}); err == nil {
		t.Fatal("two-file POST stored an object")
	}

	// File part must be last: append a field after the file.
	bodyAfter := buildMultipartFieldAfterFile(t, fields, "file", "order.txt", "data", "acl", "private")
	req2, _ := http.NewRequest(http.MethodPost, post.URL, bytes.NewReader(bodyAfter.body))
	req2.Header.Set("Content-Type", bodyAfter.contentType)
	req2.ContentLength = int64(len(bodyAfter.body))
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatalf("field-after-file POST: %v", err)
	}
	resp2Body, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusBadRequest || !bytes.Contains(resp2Body, []byte("InvalidArgument")) {
		t.Fatalf("field-after-file POST status=%d body=%s", resp2.StatusCode, resp2Body)
	}
	if _, err := client.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String("sig-bucket"), Key: aws.String("order.txt")}); err == nil {
		t.Fatal("field-after-file POST stored an object")
	}
}

type rawPostBody struct {
	body        []byte
	contentType string
}

func buildPostMultipartWithRaw(t *testing.T, fields []postFormField, files []struct {
	name, filename string
	data           []byte
}) ([]byte, string) {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	for _, f := range fields {
		if err := mw.WriteField(f.name, f.value); err != nil {
			t.Fatalf("field: %v", err)
		}
	}
	for _, f := range files {
		fw, err := mw.CreateFormFile(f.name, f.filename)
		if err != nil {
			t.Fatalf("file: %v", err)
		}
		_, _ = fw.Write(f.data)
	}
	if err := mw.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	return buf.Bytes(), mw.FormDataContentType()
}

func buildMultipartFieldAfterFile(t *testing.T, fields []postFormField, fileField, filename, data, afterField, afterValue string) rawPostBody {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	for _, f := range fields {
		if err := mw.WriteField(f.name, f.value); err != nil {
			t.Fatalf("field: %v", err)
		}
	}
	fw, err := mw.CreateFormFile(fileField, filename)
	if err != nil {
		t.Fatalf("file: %v", err)
	}
	_, _ = fw.Write([]byte(data))
	if err := mw.WriteField(afterField, afterValue); err != nil {
		t.Fatalf("after field: %v", err)
	}
	if err := mw.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	return rawPostBody{body: buf.Bytes(), contentType: mw.FormDataContentType()}
}

type countingPostBody struct {
	r     *bytes.Reader
	read  int64
	total int64
}

func (c *countingPostBody) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.read += int64(n)
	return n, err
}
func (c *countingPostBody) Close() error { return nil }

func TestAWSSigV4S3PostObjectStreamingBoundedRange(t *testing.T) {
	s, _ := newSigV4S3Gateway(t, time.Time{}, true)
	srv := httptest.NewServer(http.HandlerFunc(s.handleCloudRequest))
	t.Cleanup(srv.Close)
	ctx := context.Background()
	client := s3SDKClient(t, srv.URL, "test", "test", true)
	if _, err := client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String("sig-bucket")}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	presigner := awss3.NewPresignClient(client)
	post, err := presigner.PresignPostObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("range.txt"),
	}, func(o *awss3.PresignPostOptions) {
		o.Conditions = []any{[]any{"content-length-range", 1, 4}}
	})
	if err != nil {
		t.Fatalf("PresignPostObject: %v", err)
	}
	large := bytes.Repeat([]byte("x"), 64*1024)
	body, ctype := buildPostMultipart(t, orderedFieldsFromMap(post.Values), []postFormFile{
		{field: "file", filename: "range.txt", data: large},
	})
	counter := &countingPostBody{r: bytes.NewReader(body), total: int64(len(body))}
	req := httptest.NewRequest(http.MethodPost, "http://localhost/sig-bucket", counter)
	req.Host = "localhost"
	req.Header.Set("Content-Type", ctype)
	req.ContentLength = int64(len(body))
	adp := s.cloudAdapter.(*awsadapter.AWSAdapter)
	nr, codec, err := adp.DetectAndDecode(req, nil)
	if err != nil {
		t.Fatalf("DetectAndDecode: %v", err)
	}
	pe := adp.AuthorizeRequest(req, nil, nr)
	if pe == nil || pe.Code != "EntityTooLarge" || pe.HTTPStatus != http.StatusBadRequest {
		t.Fatalf("AuthorizeRequest content-length-range = %+v", pe)
	}
	_ = codec
	// The policy rejection must happen before the file body is consumed.
	if counter.read >= int64(len(body))/4 {
		t.Fatalf("content-length-range consumed %d of %d bytes before rejecting", counter.read, len(body))
	}
	if _, err := client.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String("sig-bucket"), Key: aws.String("range.txt")}); err == nil {
		t.Fatal("rejected content-length-range POST stored an object")
	}
	// The same rejection through the full gateway handler leaves the large
	// body unread (the abandoned body is replaced so the drain does not buffer it).
	rec := httptest.NewRecorder()
	gatewayCounter := &countingPostBody{r: bytes.NewReader(body), total: int64(len(body))}
	req2 := httptest.NewRequest(http.MethodPost, "http://localhost/sig-bucket", gatewayCounter)
	req2.Host = "localhost"
	req2.Header.Set("Content-Type", ctype)
	req2.ContentLength = int64(len(body))
	s.handleCloudRequest(rec, req2)
	if rec.Code != http.StatusBadRequest || !bytes.Contains(rec.Body.Bytes(), []byte("EntityTooLarge")) {
		t.Fatalf("gateway content-length-range status=%d body=%s", rec.Code, rec.Body.String())
	}
	if gatewayCounter.read >= int64(len(body))/4 {
		t.Fatalf("gateway consumed %d of %d bytes for rejected POST", gatewayCounter.read, len(body))
	}
}

func TestAWSSigV4S3PostObjectVirtualHostedLocation(t *testing.T) {
	srv, _ := newSigV4S3Server(t, true)
	ctx := context.Background()
	client := s3SDKClient(t, srv.URL, "test", "test", true)
	if _, err := client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String("sig-bucket")}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	key := "dir/space key+plus.txt"
	post, err := awss3.NewPresignClient(client).PresignPostObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String(key),
	}, func(o *awss3.PresignPostOptions) {
		o.Conditions = []any{map[string]string{"success_action_status": "201"}}
	})
	if err != nil {
		t.Fatalf("PresignPostObject: %v", err)
	}
	fields := orderedFieldsFromMap(post.Values)
	fields = append(fields, postFormField{name: "success_action_status", value: "201"})
	vhost := "sig-bucket.s3.us-east-1.amazonaws.com"
	resp := sendPostMultipart(t, srv.URL+"/", vhost, fields, []postFormFile{{field: "file", filename: "ignored", data: []byte("vhost")}})
	respBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("virtual-hosted POST status=%d body=%s", resp.StatusCode, respBody)
	}
	wantLoc := "http://" + vhost + "/dir/space%20key%2Bplus.txt"
	if !strings.Contains(string(respBody), "<Location>"+wantLoc+"</Location>") {
		t.Fatalf("virtual-hosted PostResponse = %s, want location %s", respBody, wantLoc)
	}
	if strings.Contains(string(respBody), "/sig-bucket/"+key) || strings.Contains(string(respBody), "sig-bucket/sig-bucket") {
		t.Fatalf("virtual-hosted location duplicated bucket: %s", respBody)
	}
	out, err := client.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String("sig-bucket"), Key: aws.String(key)})
	if err != nil {
		t.Fatalf("GetObject virtual-hosted POST: %v", err)
	}
	got, _ := io.ReadAll(out.Body)
	out.Body.Close()
	if string(got) != "vhost" {
		t.Fatalf("virtual-hosted POST body = %q", got)
	}
}

func TestAWSSigV4S3PostFlagOffParity(t *testing.T) {
	srv, _ := newSigV4S3Server(t, false)
	// Flag-off unsigned multipart POST keeps the pre-existing UnknownService path.
	fields := []postFormField{{name: "key", value: "a"}, {name: "policy", value: "x"}}
	body, ctype := buildPostMultipart(t, fields, []postFormFile{{field: "file", filename: "a", data: []byte("a")}})
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/sig-bucket", bytes.NewReader(body))
	req.Header.Set("Content-Type", ctype)
	req.ContentLength = int64(len(body))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("flag-off POST: %v", err)
	}
	respBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest || !bytes.Contains(respBody, []byte("UnknownService")) {
		t.Fatalf("flag-off multipart POST status=%d body=%s", resp.StatusCode, respBody)
	}

	// A signed-looking POST with an Authorization header still follows the old
	// codec path when validation is disabled: it must not become PostObject.
	ctx := context.Background()
	client := s3SDKClient(t, srv.URL, "test", "wrong", true)
	if _, err := client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String("sig-bucket")}); err != nil {
		t.Fatalf("flag-off CreateBucket: %v", err)
	}
	body2, ctype2 := buildPostMultipart(t, []postFormField{{name: "key", value: "blocked.txt"}},
		[]postFormFile{{field: "file", filename: "blocked.txt", data: []byte("blocked")}})
	req2, _ := http.NewRequest(http.MethodPost, srv.URL+"/sig-bucket", bytes.NewReader(body2))
	req2.Header.Set("Content-Type", ctype2)
	req2.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=test/20261214/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=deadbeef")
	req2.ContentLength = int64(len(body2))
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatalf("flag-off signed POST: %v", err)
	}
	resp2Body, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK || !bytes.Contains(resp2Body, []byte("ListBucketResult")) || bytes.Contains(resp2Body, []byte("PostResponse")) {
		t.Fatalf("flag-off signed multipart POST status=%d body=%s", resp2.StatusCode, resp2Body)
	}
	if _, err := client.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String("sig-bucket"), Key: aws.String("blocked.txt")}); err == nil {
		t.Fatal("flag-off signed POST stored a PostObject")
	}
}

func TestAWSSigV4S3PostMalformedAuthRejected(t *testing.T) {
	srv, _ := newSigV4S3Server(t, true)
	ctx := context.Background()
	client := s3SDKClient(t, srv.URL, "test", "test", true)
	if _, err := client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String("sig-bucket")}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	presigner := awss3.NewPresignClient(client)
	post, err := presigner.PresignPostObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String("sig-bucket"), Key: aws.String("auth.txt"),
	})
	if err != nil {
		t.Fatalf("PresignPostObject: %v", err)
	}
	for name, mutate := range map[string]func(map[string]string){
		"policy only": func(f map[string]string) {
			delete(f, "X-Amz-Signature")
			delete(f, "X-Amz-Credential")
			delete(f, "X-Amz-Algorithm")
			delete(f, "X-Amz-Date")
		},
		"signature only": func(f map[string]string) {
			delete(f, "policy")
			delete(f, "X-Amz-Credential")
			delete(f, "X-Amz-Algorithm")
			delete(f, "X-Amz-Date")
		},
		"unconstrained field": func(f map[string]string) {
			f["x-amz-acl"] = "public-read"
		},
	} {
		t.Run(name, func(t *testing.T) {
			fields := cloneFields(post.Values)
			mutate(fields)
			resp := sendPostMultipart(t, post.URL, "", orderedFieldsFromMap(fields), []postFormFile{{field: "file", filename: "auth.txt", data: []byte("x")}})
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusForbidden || !bytes.Contains(body, []byte("AccessDenied")) {
				t.Fatalf("%s POST status=%d body=%s", name, resp.StatusCode, body)
			}
		})
	}
	if _, err := client.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String("sig-bucket"), Key: aws.String("auth.txt")}); err == nil {
		t.Fatal("malformed auth POST stored an object")
	}
}
