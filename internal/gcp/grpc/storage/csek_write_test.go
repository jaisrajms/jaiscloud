package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"io"
	"testing"

	storagepb "jaiscloud/internal/gcp/grpc/storage/storagepb"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestGRPCWriteObjectAppliesCSEK: the client-streaming WriteObject carries the
// CSEK on its first message, as BidiWriteObject does. The object must be stored
// under that key, so a read without it is refused and a read with it succeeds.
func TestGRPCWriteObjectAppliesCSEK(t *testing.T) {
	client, svc, cleanup := newStorageTestServer(t)
	defer cleanup()
	ctx := context.Background()
	createBucket(t, client, "bucket-a", "US")

	key := bytes.Repeat([]byte{0x3c}, 32)
	sum := sha256.Sum256(key)
	payload := []byte("client-streaming CSEK body")
	w, err := client.WriteObject(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Send(&storagepb.WriteObjectRequest{
		FirstMessage: &storagepb.WriteObjectRequest_WriteObjectSpec{
			WriteObjectSpec: &storagepb.WriteObjectSpec{Resource: &storagepb.Object{Name: "w", Bucket: testBucket}},
		},
		Data:                      &storagepb.WriteObjectRequest_ChecksummedData{ChecksummedData: &storagepb.ChecksummedData{Content: payload}},
		FinishWrite:               true,
		CommonObjectRequestParams: &storagepb.CommonObjectRequestParams{EncryptionAlgorithm: "AES256", EncryptionKeyBytes: key, EncryptionKeySha256Bytes: sum[:]},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := w.CloseAndRecv(); err != nil {
		t.Fatalf("WriteObject: %v", err)
	}

	if _, _, err := svc.provider.OpenObjectRange(ctx, "test-project", "bucket-a", "w", "", nil, 0, -1); err == nil {
		t.Fatal("read without key succeeded: WriteObject dropped the CSEK")
	}
	_, rc, err := svc.provider.OpenObjectRange(ctx, "test-project", "bucket-a", "w", "", key, 0, -1)
	if err != nil {
		t.Fatalf("read with key: %v", err)
	}
	got, _ := io.ReadAll(rc)
	rc.Close()
	if !bytes.Equal(got, payload) {
		t.Fatalf("read with key = %q, want %q", got, payload)
	}
}

// TestGRPCWritePathsRejectMalformedCSEK: every write RPC validates its
// CommonObjectRequestParams like the read RPCs do. A short key or a hash that
// is not the key's is InvalidArgument, never a silent fall back to the server
// key, and no object is created.
func TestGRPCWritePathsRejectMalformedCSEK(t *testing.T) {
	client, svc, cleanup := newStorageTestServer(t)
	defer cleanup()
	ctx := context.Background()
	createBucket(t, client, "bucket-a", "US")

	key := bytes.Repeat([]byte{0x3c}, 32)
	bad := map[string]*storagepb.CommonObjectRequestParams{
		"short key":     {EncryptionAlgorithm: "AES256", EncryptionKeyBytes: key[:16]},
		"hash mismatch": {EncryptionAlgorithm: "AES256", EncryptionKeyBytes: key, EncryptionKeySha256Bytes: bytes.Repeat([]byte{1}, 32)},
		"bad algorithm": {EncryptionAlgorithm: "DES", EncryptionKeyBytes: key},
	}
	spec := func(name string) *storagepb.WriteObjectSpec {
		return &storagepb.WriteObjectSpec{Resource: &storagepb.Object{Name: name, Bucket: testBucket}}
	}
	data := &storagepb.ChecksummedData{Content: []byte("x")}

	for name, cop := range bad {
		t.Run(name, func(t *testing.T) {
			// WriteObject.
			w, err := client.WriteObject(ctx)
			if err != nil {
				t.Fatal(err)
			}
			_ = w.Send(&storagepb.WriteObjectRequest{
				FirstMessage:              &storagepb.WriteObjectRequest_WriteObjectSpec{WriteObjectSpec: spec("wo")},
				Data:                      &storagepb.WriteObjectRequest_ChecksummedData{ChecksummedData: data},
				FinishWrite:               true,
				CommonObjectRequestParams: cop,
			})
			if _, err := w.CloseAndRecv(); status.Code(err) != codes.InvalidArgument {
				t.Errorf("WriteObject: err = %v, want InvalidArgument", err)
			}

			// BidiWriteObject.
			b, err := client.BidiWriteObject(ctx)
			if err != nil {
				t.Fatal(err)
			}
			_ = b.Send(&storagepb.BidiWriteObjectRequest{
				FirstMessage:              &storagepb.BidiWriteObjectRequest_WriteObjectSpec{WriteObjectSpec: spec("bwo")},
				Data:                      &storagepb.BidiWriteObjectRequest_ChecksummedData{ChecksummedData: data},
				FinishWrite:               true,
				CommonObjectRequestParams: cop,
			})
			if _, err := b.Recv(); status.Code(err) != codes.InvalidArgument {
				t.Errorf("BidiWriteObject: err = %v, want InvalidArgument", err)
			}

			// StartResumableWrite.
			if _, err := client.StartResumableWrite(ctx, &storagepb.StartResumableWriteRequest{
				WriteObjectSpec: spec("rw"), CommonObjectRequestParams: cop,
			}); status.Code(err) != codes.InvalidArgument {
				t.Errorf("StartResumableWrite: err = %v, want InvalidArgument", err)
			}

			for _, obj := range []string{"wo", "bwo"} {
				if _, err := svc.objects.GetObjectMeta(ctx, "bucket-a", obj); err == nil {
					t.Errorf("object %s was created despite a malformed key", obj)
				}
			}
		})
	}

	// ComposeObject validates too. The sources need not exist: the key is
	// checked before them (after the downscope check, which passes here).
	if _, err := client.ComposeObject(ctx, &storagepb.ComposeObjectRequest{
		Destination:               &storagepb.Object{Name: "dst", Bucket: testBucket},
		SourceObjects:             []*storagepb.ComposeObjectRequest_SourceObject{{Name: "a"}},
		CommonObjectRequestParams: bad["hash mismatch"],
	}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("ComposeObject: err = %v, want InvalidArgument", err)
	}
}

// TestGRPCResumedWriteChecksKey: a resumed write stream may omit the key (the
// session keeps the one StartResumableWrite was given), but a key it does send
// must be well formed and must be the session's.
func TestGRPCResumedWriteChecksKey(t *testing.T) {
	client, _, cleanup := newStorageTestServer(t)
	defer cleanup()
	ctx := context.Background()
	createBucket(t, client, "bucket-a", "US")

	key := bytes.Repeat([]byte{0x3c}, 32)
	start := func() string {
		resp, err := client.StartResumableWrite(ctx, &storagepb.StartResumableWriteRequest{
			WriteObjectSpec:           &storagepb.WriteObjectSpec{Resource: &storagepb.Object{Name: "r", Bucket: testBucket}},
			CommonObjectRequestParams: &storagepb.CommonObjectRequestParams{EncryptionAlgorithm: "AES256", EncryptionKeyBytes: key},
		})
		if err != nil {
			t.Fatal(err)
		}
		return resp.GetUploadId()
	}
	resume := func(id string, cop *storagepb.CommonObjectRequestParams) error {
		w, err := client.WriteObject(ctx)
		if err != nil {
			t.Fatal(err)
		}
		_ = w.Send(&storagepb.WriteObjectRequest{
			FirstMessage:              &storagepb.WriteObjectRequest_UploadId{UploadId: id},
			Data:                      &storagepb.WriteObjectRequest_ChecksummedData{ChecksummedData: &storagepb.ChecksummedData{Content: []byte("data")}},
			FinishWrite:               true,
			CommonObjectRequestParams: cop,
		})
		_, err = w.CloseAndRecv()
		return err
	}

	other := bytes.Repeat([]byte{0x11}, 32)
	if err := resume(start(), &storagepb.CommonObjectRequestParams{EncryptionAlgorithm: "AES256", EncryptionKeyBytes: other}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("different key: err = %v, want InvalidArgument", err)
	}
	if err := resume(start(), &storagepb.CommonObjectRequestParams{EncryptionKeyBytes: key[:8]}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("short key: err = %v, want InvalidArgument", err)
	}
	if err := resume(start(), &storagepb.CommonObjectRequestParams{EncryptionAlgorithm: "AES256", EncryptionKeyBytes: key}); err != nil {
		t.Errorf("same key: %v", err)
	}
	if err := resume(start(), nil); err != nil {
		t.Errorf("no key on resume: %v", err)
	}
}

// TestGRPCRewriteRejectsMalformedSourceKey: the rewrite source key gets the
// same checks as CommonObjectRequestParams, so a mismatched hash is
// INVALID_ARGUMENT rather than being read as "no source key".
func TestGRPCRewriteRejectsMalformedSourceKey(t *testing.T) {
	client, _, cleanup := newStorageTestServer(t)
	defer cleanup()
	ctx := context.Background()
	createBucket(t, client, "bucket-a", "US")
	writeChunked(t, client, "src", []byte("source"))

	key := bytes.Repeat([]byte{0x3c}, 32)
	for name, req := range map[string]*storagepb.RewriteObjectRequest{
		"hash mismatch": {CopySourceEncryptionKeyBytes: key, CopySourceEncryptionKeySha256Bytes: bytes.Repeat([]byte{1}, 32)},
		"short key":     {CopySourceEncryptionKeyBytes: key[:8]},
	} {
		req.SourceBucket, req.SourceObject = testBucket, "src"
		req.DestinationBucket, req.DestinationName = testBucket, "dst"
		if _, err := client.RewriteObject(ctx, req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: err = %v, want InvalidArgument", name, err)
		}
	}
}
