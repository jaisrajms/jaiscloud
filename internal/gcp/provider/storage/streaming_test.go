package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"testing"

	"jaiscloud/internal/blobfs"
	kmsstore "jaiscloud/internal/gcp/store/kms"
	"jaiscloud/internal/gcp/wire"
	"jaiscloud/internal/model"
)

// multiChunkData builds a body that spans several 1 MiB records plus a short
// final one, so the chunk boundaries and the final record are exercised.
func multiChunkData(t *testing.T, chunks int, tail int) []byte {
	t.Helper()
	size := chunks*kmsstore.DefaultChunkSize + tail
	seed := []byte("jaiscloud-chunk-boundary ")
	return bytes.Repeat(seed, size/len(seed)+1)[:size]
}

func mediaGet(t *testing.T, p *Provider, bucket, object string) *model.ProviderResponse {
	t.Helper()
	nr := bucketParams()
	nr.Params["bucket"] = bucket
	nr.Params["object"] = object
	resp, err := p.ObjectsGetMedia(context.Background(), nr)
	if err != nil {
		t.Fatalf("get media: %v", err)
	}
	return resp
}

func rangedGet(t *testing.T, p *Provider, bucket, object, rng string) *model.ProviderResponse {
	t.Helper()
	nr := bucketParams()
	nr.Params["bucket"] = bucket
	nr.Params["object"] = object
	nr.Raw = &http.Request{Header: http.Header{"Range": []string{rng}}}
	resp, err := p.ObjectsGetMedia(context.Background(), nr)
	if err != nil {
		t.Fatalf("get media range %q: %v", rng, err)
	}
	return resp
}

func mediaHeadersOf(t *testing.T, resp *model.ProviderResponse) map[string]string {
	t.Helper()
	h, ok := resp.Data[wire.HeadersKey].(map[string]string)
	if !ok {
		t.Fatalf("media response carries no headers: %T", resp.Data[wire.HeadersKey])
	}
	return h
}

// TestMediaReadStreamsMultiChunk covers a full download and a byte range that
// crosses a record boundary: the body is streamed record by record and the
// range decrypts only the records it overlaps.
func TestMediaReadStreamsMultiChunk(t *testing.T) {
	ctx := context.Background()
	p := newBlobReadTestProvider(blobfs.NewMemoryBlobStore())
	data := multiChunkData(t, 3, 123)
	putTestObject(t, p, "bkt", "big", data)

	resp := mediaGet(t, p, "bkt", "big")
	h := mediaHeadersOf(t, resp)
	if got, want := h["Content-Length"], fmt.Sprint(len(data)); got != want {
		t.Fatalf("Content-Length = %q, want %q", got, want)
	}
	if got, _ := io.ReadAll(mustStream(t, resp)); !bytes.Equal(got, data) {
		t.Fatalf("full download mismatch: got %d bytes, want %d", len(got), len(data))
	}

	chunk := kmsstore.DefaultChunkSize
	start := chunk - 5
	end := chunk + 5
	resp = rangedGet(t, p, "bkt", "big", fmt.Sprintf("bytes=%d-%d", start, end))
	if resp.HTTPStatus != http.StatusPartialContent {
		t.Fatalf("range status = %d, want 206", resp.HTTPStatus)
	}
	h = mediaHeadersOf(t, resp)
	if got, want := h["Content-Range"], fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)); got != want {
		t.Fatalf("Content-Range = %q, want %q", got, want)
	}
	if got, _ := io.ReadAll(mustStream(t, resp)); !bytes.Equal(got, data[start:end+1]) {
		t.Fatalf("range bytes = %q, want %q", got, data[start:end+1])
	}

	// A range wholly inside the last (short) record.
	last := len(data) - 10
	resp = rangedGet(t, p, "bkt", "big", fmt.Sprintf("bytes=%d-", last))
	if got, _ := io.ReadAll(mustStream(t, resp)); !bytes.Equal(got, data[last:]) {
		t.Fatalf("tail range = %d bytes, want %d", len(got), len(data)-last)
	}

	// OpenObject (the server-side stream other services use) reads the same
	// object without materializing it.
	rc, err := p.OpenObject(ctx, "bkt", "big")
	if err != nil {
		t.Fatalf("open object: %v", err)
	}
	defer rc.Close()
	if got, err := io.ReadAll(rc); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("OpenObject = %d bytes, %v", len(got), err)
	}
}

func mustStream(t *testing.T, resp *model.ProviderResponse) io.ReadCloser {
	t.Helper()
	rc, ok := resp.Data["_stream"].(io.ReadCloser)
	if !ok {
		t.Fatalf("expected a stream, got %T", resp.Data["_stream"])
	}
	return rc
}

// TestLegacyWholeObjectBlobStillReads pins the dual read path: an object blob in
// the old iv||ct format (written before the chunked format) still serves a full
// read, a range and the server-side stream.
func TestLegacyWholeObjectBlobStillReads(t *testing.T) {
	ctx := context.Background()
	p := newBlobReadTestProvider(blobfs.NewMemoryBlobStore())
	data := bytes.Repeat([]byte("legacy blob "), 5000)
	meta := putTestObject(t, p, "bkt", "legacy", data)

	// Re-encrypt the plaintext with the object's own DEK in the legacy format
	// and overwrite the stored blob.
	dek, err := p.encryptor.Unwrap(ctx, "proj", meta.KmsKeyName, meta.WrappedDEK)
	if err != nil {
		t.Fatalf("unwrap dek: %v", err)
	}
	legacy, err := kmsstore.EncryptData(dek, data, nil)
	if err != nil {
		t.Fatalf("legacy encrypt: %v", err)
	}
	if kmsstore.IsChunkedBlob(legacy) {
		t.Fatal("legacy blob must not carry the chunked magic")
	}
	if err := p.blobs.Put(ctx, blobsNamespace, blobKey("bkt", "legacy", meta.Generation), legacy); err != nil {
		t.Fatalf("store legacy blob: %v", err)
	}

	if got, _ := io.ReadAll(mustStream(t, mediaGet(t, p, "bkt", "legacy"))); !bytes.Equal(got, data) {
		t.Fatalf("legacy media read mismatch")
	}
	_, got, err := p.GetObjectData(ctx, "proj", "bkt", "legacy", "", nil)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("legacy GetObjectData = %d bytes, %v", len(got), err)
	}
	resp := rangedGet(t, p, "bkt", "legacy", "bytes=10-19")
	if b, _ := io.ReadAll(mustStream(t, resp)); !bytes.Equal(b, data[10:20]) {
		t.Fatalf("legacy range = %q", b)
	}
	rc, err := p.OpenObject(ctx, "bkt", "legacy")
	if err != nil {
		t.Fatalf("legacy OpenObject: %v", err)
	}
	defer rc.Close()
	if b, _ := io.ReadAll(rc); !bytes.Equal(b, data) {
		t.Fatalf("legacy OpenObject mismatch")
	}
}

// TestObjectsInsertStreamedMultiChunk uploads an unknown-length body larger than
// one chunk and reads it back, so the writer's record rollover is exercised
// through the request path.
func TestObjectsInsertStreamedMultiChunk(t *testing.T) {
	ctx := context.Background()
	p := newBlobReadTestProvider(blobfs.NewMemoryBlobStore())
	data := multiChunkData(t, 2, 7)

	nr := bucketParams()
	nr.Params["body"] = map[string]any{"name": "bkt"}
	if _, err := p.BucketsInsert(ctx, nr); err != nil {
		t.Fatalf("insert bucket: %v", err)
	}
	nr = bucketParams()
	nr.Params["bucket"] = "bkt"
	nr.Params["object"] = "streamed-big"
	nr.Params[wire.StreamKey] = bytes.NewReader(data)
	if _, err := p.ObjectsInsert(ctx, nr); err != nil {
		t.Fatalf("streamed insert: %v", err)
	}
	_, got, err := p.GetObjectData(ctx, "proj", "bkt", "streamed-big", "", nil)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("read back = %d bytes, %v", len(got), err)
	}
}

// TestComposeStreamsMultiChunkSources composes bodies larger than one chunk and
// checks the concatenation and its CRC32C (computed over the stream, not a
// buffered copy).
func TestComposeStreamsMultiChunkSources(t *testing.T) {
	ctx := context.Background()
	p := newBlobReadTestProvider(blobfs.NewMemoryBlobStore())
	partA := multiChunkData(t, 2, 11)
	partB := multiChunkData(t, 1, 3)
	putTestObject(t, p, "bkt", "a.bin", partA)
	putTestObject(t, p, "bkt", "b.bin", partB)

	nr := bucketParams()
	nr.Params["bucket"] = "bkt"
	nr.Params["object"] = "ab.bin"
	nr.Params["body"] = map[string]any{
		"sourceObjects": []any{
			map[string]any{"name": "a.bin"},
			map[string]any{"name": "b.bin"},
		},
	}
	resp, err := p.ObjectsCompose(ctx, nr)
	if err != nil {
		t.Fatalf("compose: %v", err)
	}
	want := append(append([]byte(nil), partA...), partB...)
	if got, wantCRC := resp.Data["crc32c"], crc32cB64(want); got != wantCRC {
		t.Fatalf("compose crc32c = %v, want %s", got, wantCRC)
	}
	_, got, err := p.GetObjectData(ctx, "proj", "bkt", "ab.bin", "", nil)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("composed object = %d bytes, %v", len(got), err)
	}
}

// TestReadAllSized covers the materializing drain across metadata sizes that
// disagree with the body, which is the safety net for a stale size.
func TestReadAllSized(t *testing.T) {
	body := []byte("sized drain")
	for _, size := range []int64{0, -1, 1, int64(len(body)) - 3, int64(len(body)), int64(len(body)) + 100} {
		got, err := readAllSized(bytes.NewReader(body), size)
		if err != nil {
			t.Errorf("size %d: %v", size, err)
			continue
		}
		if !bytes.Equal(got, body) {
			t.Errorf("size %d: got %q, want %q", size, got, body)
		}
	}
	// A reader that fails after some data propagates the error.
	if _, err := readAllSized(io.MultiReader(bytes.NewReader(body), errReader{err: errors.New("boom")}), int64(len(body))); err == nil {
		t.Error("expected a trailing read error to propagate")
	}
}

// TestMultiReadCloser pins the compose reader: sources are consumed in order,
// closed as they end, and a source error propagates.
func TestMultiReadCloser(t *testing.T) {
	var closed int
	mk := func(data string) io.ReadCloser {
		return &countingCloser{Reader: bytes.NewReader([]byte(data)), closed: &closed}
	}
	m := &multiReadCloser{readers: []io.ReadCloser{mk("one"), mk("two")}}
	got, err := io.ReadAll(m)
	if err != nil || string(got) != "onetwo" {
		t.Fatalf("multi read = %q, %v", got, err)
	}
	if closed != 2 {
		t.Fatalf("closed %d sources, want 2", closed)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	if got, err := io.ReadAll(&multiReadCloser{}); err != nil || len(got) != 0 {
		t.Fatalf("empty multi read = %q, %v", got, err)
	}

	boom := errors.New("boom")
	m = &multiReadCloser{readers: []io.ReadCloser{io.NopCloser(bytes.NewReader(nil)), errReadCloser{err: boom}}}
	if _, err := io.ReadAll(m); !errors.Is(err, boom) {
		t.Fatalf("multi error = %v, want boom", err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("close after error: %v", err)
	}
}

type errReadCloser struct{ err error }

func (e errReadCloser) Read([]byte) (int, error) { return 0, e.err }
func (errReadCloser) Close() error               { return nil }

type countingCloser struct {
	io.Reader
	closed *int
}

func (c *countingCloser) Close() error {
	*c.closed++
	return nil
}

// TestMediaRangeMissingBlob keeps the range path's 404 contract when the blob
// vanished under a live metadata row.
func TestMediaRangeMissingBlob(t *testing.T) {
	ctx := context.Background()
	p := newBlobReadTestProvider(blobfs.NewMemoryBlobStore())
	data := multiChunkData(t, 1, 100)
	meta := putTestObject(t, p, "bkt", "ranged", data)
	if err := p.blobs.Delete(ctx, blobsNamespace, blobKey("bkt", "ranged", meta.Generation)); err != nil {
		t.Fatalf("delete blob: %v", err)
	}
	nr := bucketParams()
	nr.Params["bucket"] = "bkt"
	nr.Params["object"] = "ranged"
	nr.Raw = &http.Request{Header: http.Header{"Range": []string{"bytes=0-10"}}}
	if _, err := p.ObjectsGetMedia(ctx, nr); err == nil {
		t.Fatal("expected a 404 for a range read of a missing blob")
	}
}

// TestEmptyObjectReads covers the zero-byte object through the chunked format
// (a header plus one empty final record) on every read surface.
func TestEmptyObjectReads(t *testing.T) {
	ctx := context.Background()
	p := newBlobReadTestProvider(blobfs.NewMemoryBlobStore())
	putTestObject(t, p, "bkt", "empty", nil)

	resp := mediaGet(t, p, "bkt", "empty")
	if got := mustStream(t, resp); got != nil {
		b, err := io.ReadAll(got)
		if err != nil || len(b) != 0 {
			t.Fatalf("empty media = %q, %v", b, err)
		}
	}
	meta, got, err := p.GetObjectData(ctx, "proj", "bkt", "empty", "", nil)
	if err != nil || len(got) != 0 {
		t.Fatalf("empty GetObjectData = %d bytes, %v", len(got), err)
	}
	if meta.Size != 0 {
		t.Fatalf("empty object size = %d", meta.Size)
	}
	rc, err := p.OpenObject(ctx, "bkt", "empty")
	if err != nil {
		t.Fatalf("empty OpenObject: %v", err)
	}
	defer rc.Close()
	if b, err := io.ReadAll(rc); err != nil || len(b) != 0 {
		t.Fatalf("empty OpenObject = %q, %v", b, err)
	}
}
