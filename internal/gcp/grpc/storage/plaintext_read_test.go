package storage

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	storagepb "jaiscloud/internal/gcp/grpc/storage/storagepb"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// patterned returns n bytes that differ by offset, so a misplaced chunk shows.
func patterned(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*7 + i/251)
	}
	return b
}

// writeChunked writes data with one WriteObject stream in 1 MiB messages, so
// objects larger than the gRPC message limit can be seeded.
func writeChunked(t *testing.T, client storagepb.StorageClient, object string, data []byte) {
	t.Helper()
	stream, err := client.WriteObject(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	const step = 1 << 20
	for off := 0; off < len(data); off += step {
		end := min(off+step, len(data))
		req := &storagepb.WriteObjectRequest{
			WriteOffset: int64(off),
			Data:        &storagepb.WriteObjectRequest_ChecksummedData{ChecksummedData: &storagepb.ChecksummedData{Content: data[off:end]}},
			FinishWrite: end == len(data),
		}
		if off == 0 {
			req.FirstMessage = &storagepb.WriteObjectRequest_WriteObjectSpec{
				WriteObjectSpec: &storagepb.WriteObjectSpec{Resource: &storagepb.Object{Name: object, Bucket: testBucket}},
			}
		}
		if err := stream.Send(req); err != nil {
			t.Fatalf("send at %d: %v", off, err)
		}
	}
	if _, err := stream.CloseAndRecv(); err != nil {
		t.Fatalf("WriteObject: %v", err)
	}
}

// TestReadObjectStreamsInBoundedChunks: a large object is served as several
// messages of at most readChunkSize, each with a correct CRC32C, and the
// pieces reassemble to the object.
func TestReadObjectStreamsInBoundedChunks(t *testing.T) {
	client, cleanup := storageTestService(t)
	defer cleanup()
	createBucket(t, client, "bucket-a", "US")
	payload := patterned(2*readChunkSize + 12345)
	writeChunked(t, client, "big", payload)

	stream, err := client.ReadObject(context.Background(), &storagepb.ReadObjectRequest{Bucket: testBucket, Object: "big"})
	if err != nil {
		t.Fatal(err)
	}
	var out []byte
	msgs := 0
	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		cd := msg.GetChecksummedData()
		if cd == nil || len(cd.GetContent()) == 0 {
			continue
		}
		msgs++
		if len(cd.GetContent()) > readChunkSize {
			t.Fatalf("message of %d bytes exceeds %d", len(cd.GetContent()), readChunkSize)
		}
		if cd.Crc32C == nil || cd.GetCrc32C() != crc32cOf(cd.GetContent()) {
			t.Fatalf("chunk %d CRC32C mismatch", msgs)
		}
		out = append(out, cd.GetContent()...)
	}
	if msgs != 3 {
		t.Fatalf("got %d data messages, want 3", msgs)
	}
	if !bytes.Equal(out, payload) {
		t.Fatal("reassembled object differs from what was written")
	}
}

// TestReadObjectRangeAcrossChunks: an offset/limit window that spans a chunk
// boundary is served exactly.
func TestReadObjectRangeAcrossChunks(t *testing.T) {
	client, cleanup := storageTestService(t)
	defer cleanup()
	createBucket(t, client, "bucket-a", "US")
	payload := patterned(readChunkSize + 4096)
	writeChunked(t, client, "win", payload)

	off, limit := int64(readChunkSize-100), int64(300)
	stream, err := client.ReadObject(context.Background(), &storagepb.ReadObjectRequest{
		Bucket: testBucket, Object: "win", ReadOffset: off, ReadLimit: limit,
	})
	if err != nil {
		t.Fatal(err)
	}
	var out []byte
	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, msg.GetChecksummedData().GetContent()...)
	}
	if !bytes.Equal(out, payload[off:off+limit]) {
		t.Fatalf("window: got %d bytes, want %d matching bytes", len(out), limit)
	}
}

// TestBidiReadLargeRangeEndsOnce: a range larger than one chunk is split, and
// only the final message carries range_end.
func TestBidiReadLargeRangeEndsOnce(t *testing.T) {
	client, cleanup := storageTestService(t)
	defer cleanup()
	createBucket(t, client, "bucket-a", "US")
	payload := patterned(readChunkSize + 777)
	writeChunked(t, client, "bidi-big", payload)

	stream, err := client.BidiReadObject(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	res := drainBidi(t, stream, &storagepb.BidiReadObjectRequest{
		ReadObjectSpec: bidiObjectSpec(testBucket, "bidi-big"),
		ReadRanges:     []*storagepb.ReadRange{{ReadOffset: 0, ReadId: 7}},
	})
	if res.dataMsgs != 2 {
		t.Fatalf("got %d data messages, want 2", res.dataMsgs)
	}
	if !bytes.Equal(res.data[7], payload) || !res.end[7] {
		t.Fatalf("range 7: %d bytes, end=%v", len(res.data[7]), res.end[7])
	}
}

// TestGRPCCSEKStoredPlaintextAndEnforced: a CSEK write over gRPC stores the
// plaintext, a read without the key or with the wrong key is refused, and a
// ranged read with the key is served.
func TestGRPCCSEKStoredPlaintextAndEnforced(t *testing.T) {
	client, svc, cleanup := newStorageTestServer(t)
	defer cleanup()
	ctx := context.Background()
	createBucket(t, client, "bucket-a", "US")

	key := bytes.Repeat([]byte{0x5a}, 32)
	payload := []byte("customer-supplied key object body")
	w, err := client.BidiWriteObject(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Send(&storagepb.BidiWriteObjectRequest{
		FirstMessage: &storagepb.BidiWriteObjectRequest_WriteObjectSpec{
			WriteObjectSpec: &storagepb.WriteObjectSpec{Resource: &storagepb.Object{Name: "c", Bucket: testBucket}},
		},
		Data:                      &storagepb.BidiWriteObjectRequest_ChecksummedData{ChecksummedData: &storagepb.ChecksummedData{Content: payload}},
		FinishWrite:               true,
		CommonObjectRequestParams: &storagepb.CommonObjectRequestParams{EncryptionAlgorithm: "AES256", EncryptionKeyBytes: key},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Recv(); err != nil {
		t.Fatal(err)
	}

	// Bytes at rest are the plaintext.
	meta, rc, err := svc.provider.OpenObjectRange(ctx, "test-project", "bucket-a", "c", "", key, 0, -1)
	if err != nil {
		t.Fatalf("OpenObjectRange with key: %v", err)
	}
	got, _ := io.ReadAll(rc)
	rc.Close()
	if !bytes.Equal(got, payload) || meta.CSEKeySHA256 == "" {
		t.Fatalf("provider read: %q, sha %q", got, meta.CSEKeySHA256)
	}
	if _, _, err := svc.provider.OpenObjectRange(ctx, "test-project", "bucket-a", "c", "", nil, 0, -1); err == nil {
		t.Fatal("OpenObjectRange without key succeeded on a CSEK object")
	}

	for name, k := range map[string][]byte{"no key": nil, "wrong key": bytes.Repeat([]byte{0x11}, 32)} {
		req := &storagepb.ReadObjectRequest{Bucket: testBucket, Object: "c"}
		if k != nil {
			req.CommonObjectRequestParams = &storagepb.CommonObjectRequestParams{EncryptionAlgorithm: "AES256", EncryptionKeyBytes: k}
		}
		stream, err := client.ReadObject(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := stream.Recv(); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("%s: err = %v, want InvalidArgument", name, err)
		}
	}

	stream, err := client.ReadObject(ctx, &storagepb.ReadObjectRequest{
		Bucket: testBucket, Object: "c", ReadOffset: 9, ReadLimit: 8,
		CommonObjectRequestParams: &storagepb.CommonObjectRequestParams{EncryptionAlgorithm: "AES256", EncryptionKeyBytes: key},
	})
	if err != nil {
		t.Fatal(err)
	}
	var out []byte
	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, msg.GetChecksummedData().GetContent()...)
	}
	if string(out) != string(payload[9:17]) {
		t.Fatalf("ranged CSEK read = %q, want %q", out, payload[9:17])
	}
}

// TestGRPCRewriteAndComposeStorePlaintext: rewrite and compose stream their
// sources into plaintext destinations.
func TestGRPCRewriteAndComposeStorePlaintext(t *testing.T) {
	client, svc, cleanup := newStorageTestServer(t)
	defer cleanup()
	ctx := context.Background()
	createBucket(t, client, "bucket-a", "US")
	writeSingleShot(t, client, testBucket, "a", "text/plain", []byte("alpha-"))
	writeSingleShot(t, client, testBucket, "b", "text/plain", []byte("beta"))

	if _, err := client.RewriteObject(ctx, &storagepb.RewriteObjectRequest{
		DestinationName: "a-copy", DestinationBucket: testBucket, SourceBucket: testBucket, SourceObject: "a",
	}); err != nil {
		t.Fatalf("RewriteObject: %v", err)
	}
	if _, err := client.ComposeObject(ctx, &storagepb.ComposeObjectRequest{
		Destination:   &storagepb.Object{Name: "ab", Bucket: testBucket},
		SourceObjects: []*storagepb.ComposeObjectRequest_SourceObject{{Name: "a"}, {Name: "b"}},
	}); err != nil {
		t.Fatalf("ComposeObject: %v", err)
	}
	for obj, want := range map[string]string{"a-copy": "alpha-", "ab": "alpha-beta"} {
		_, rc, err := svc.provider.OpenObjectRange(ctx, "test-project", "bucket-a", obj, "", nil, 0, -1)
		if err != nil {
			t.Fatalf("%s: %v", obj, err)
		}
		got, _ := io.ReadAll(rc)
		rc.Close()
		if string(got) != want {
			t.Fatalf("%s = %q, want %q", obj, got, want)
		}
	}
	// A compose naming a missing source fails without writing.
	if _, err := client.ComposeObject(ctx, &storagepb.ComposeObjectRequest{
		Destination:   &storagepb.Object{Name: "bad", Bucket: testBucket},
		SourceObjects: []*storagepb.ComposeObjectRequest_SourceObject{{Name: "a"}, {Name: "missing"}},
	}); status.Code(err) != codes.NotFound {
		t.Fatalf("compose with missing source err = %v, want NotFound", err)
	}
	if _, _, err := svc.provider.OpenObjectRange(ctx, "test-project", "bucket-a", "bad", "", nil, 0, -1); err == nil {
		t.Fatal("failed compose left a destination")
	}
}

// TestSendReadChunks covers the chunking helper directly: empty input sends
// nothing, a send error stops the loop, and a read error is returned.
func TestSendReadChunks(t *testing.T) {
	calls := 0
	if err := sendReadChunks(bytes.NewReader(nil), func([]byte, uint32) error { calls++; return nil }); err != nil || calls != 0 {
		t.Fatalf("empty: err %v, %d sends", err, calls)
	}
	stop := errors.New("client gone")
	calls = 0
	err := sendReadChunks(bytes.NewReader(patterned(3*readChunkSize)), func([]byte, uint32) error { calls++; return stop })
	if !errors.Is(err, stop) || calls != 1 {
		t.Fatalf("send error: err %v after %d sends", err, calls)
	}
	readErr := errors.New("disk")
	err = sendReadChunks(io.MultiReader(bytes.NewReader([]byte("x")), &failReader{readErr}), func([]byte, uint32) error { return nil })
	if err == nil {
		t.Fatal("read error swallowed")
	}
}

type failReader struct{ err error }

func (f *failReader) Read([]byte) (int, error) { return 0, f.err }
