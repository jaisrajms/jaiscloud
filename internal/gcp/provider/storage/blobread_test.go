package storage

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/gcp/crypto"
	"jaiscloud/internal/gcp/store/gcs"
	kms "jaiscloud/internal/gcp/store/kms"
	"jaiscloud/internal/gcp/wire"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

// gatedBlobStore wraps a BlobStore, counting GetStream calls and optionally
// holding the first one open, so a test can pin concurrent plaintext loads of
// the same object in flight and observe how many blob reads they cost.
type gatedBlobStore struct {
	blobfs.BlobStore
	mu      sync.Mutex
	calls   int
	entered chan struct{} // closed when the first GetStream arrives
	gate    chan struct{} // GetStream blocks until this is closed
	once    sync.Once
}

func (s *gatedBlobStore) GetStream(ctx context.Context, bucket, key string, offset, length int64) (io.ReadCloser, error) {
	s.mu.Lock()
	s.calls++
	s.mu.Unlock()
	if s.entered != nil {
		s.once.Do(func() { close(s.entered) })
	}
	if s.gate != nil {
		<-s.gate
	}
	return s.BlobStore.GetStream(ctx, bucket, key, offset, length)
}

func (s *gatedBlobStore) readCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func newBlobReadTestProvider(blobs blobfs.BlobStore) *Provider {
	return New(gcs.NewMemoryObjectStore(), store.NewMemoryResourceStore(), blobs, crypto.NewEnvelopeEncryptor(kms.NewMemoryStore()))
}

// putTestObject creates bucket, uploads object with data, and returns its stored
// metadata (which carries the generation and plaintext size the read path uses).
func putTestObject(t *testing.T, p *Provider, bucket, object string, data []byte) gcs.ObjectMeta {
	t.Helper()
	ctx := context.Background()
	nr := bucketParams()
	nr.Params["body"] = map[string]any{"name": bucket}
	if _, err := p.BucketsInsert(ctx, nr); err != nil {
		t.Fatalf("insert bucket: %v", err)
	}
	nr = bucketParams()
	nr.Params["bucket"] = bucket
	nr.Params["object"] = object
	nr.Params[wire.MediaKey] = data
	if _, err := p.ObjectsInsert(ctx, nr); err != nil {
		t.Fatalf("insert object: %v", err)
	}
	meta, err := p.objects.GetObjectMeta(ctx, bucket, object)
	if err != nil {
		t.Fatalf("get object meta: %v", err)
	}
	return meta
}

func TestReadSizedAcrossHints(t *testing.T) {
	body := []byte("the quick brown fox jumps over the lazy dog")
	cases := []struct {
		name string
		hint int64
	}{
		{"exact", int64(len(body))},
		{"too small", 7},
		{"much too small", 1},
		{"too large", int64(len(body)) + 4096},
		{"zero", 0},
		{"negative", -1},
	}
	// A one-byte reader exercises io.ReadFull's short-read loop as well as the
	// hint accounting.
	readers := []struct {
		name string
		new  func() io.Reader
	}{
		{"bytes.Reader", func() io.Reader { return bytes.NewReader(body) }},
		{"one-byte reader", func() io.Reader { return &oneByteReader{r: bytes.NewReader(body)} }},
	}
	for _, rd := range readers {
		for _, tc := range cases {
			got, err := readSized(rd.new(), tc.hint)
			if err != nil {
				t.Errorf("%s/%s: readSized: %v", rd.name, tc.name, err)
				continue
			}
			if !bytes.Equal(got, body) {
				t.Errorf("%s/%s: got %q, want %q", rd.name, tc.name, got, body)
			}
		}
	}

	if got, err := readSized(bytes.NewReader(nil), 0); err != nil || len(got) != 0 {
		t.Errorf("empty body: got %q, %v", got, err)
	}
	if got, err := readSized(bytes.NewReader(nil), 12); err != nil || len(got) != 0 {
		t.Errorf("empty body with a hint: got %q, %v", got, err)
	}
}

// oneByteReader returns at most one byte per Read.
type oneByteReader struct{ r io.Reader }

func (o *oneByteReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return o.r.Read(p[:1])
}

func TestReadStagedPlaintext(t *testing.T) {
	body := []byte("the bytes an upload stages")
	cases := []struct {
		name string
		hint int64
	}{
		{"exact", int64(len(body))},
		{"too small", 3},
		{"too large", int64(len(body)) + 100},
		{"zero", 0},
		{"negative", -1},
	}
	for _, tc := range cases {
		buf, plain, err := readStagedPlaintext(bytes.NewReader(body), tc.hint)
		if err != nil {
			t.Errorf("%s: readStagedPlaintext: %v", tc.name, err)
			continue
		}
		if !bytes.Equal(plain, body) {
			t.Errorf("%s: plaintext = %q, want %q", tc.name, plain, body)
		}
		if len(buf) != gcmIVLen+len(body) {
			t.Errorf("%s: buffer length = %d, want %d", tc.name, len(buf), gcmIVLen+len(body))
		}
		// The staged buffer must leave room for the tag so the encrypt seals in
		// place rather than falling back to a copy.
		if cap(buf) < len(buf)+gcmTagLen {
			t.Errorf("%s: spare capacity = %d, want >= %d", tc.name, cap(buf)-len(buf), gcmTagLen)
		}
	}
}

// TestLoadPlaintextSharesConcurrentReads pins the two halves of the coalescing
// contract: overlapping reads of one generation cost one blob read and share one
// buffer, and the sharing is not a cache (a later read re-reads).
func TestLoadPlaintextSharesConcurrentReads(t *testing.T) {
	ctx := context.Background()
	gate := make(chan struct{})
	blobs := &gatedBlobStore{
		BlobStore: blobfs.NewMemoryBlobStore(),
		entered:   make(chan struct{}),
		gate:      gate,
	}
	p := newBlobReadTestProvider(blobs)
	data := bytes.Repeat([]byte("shared large object "), 4096)
	meta := putTestObject(t, p, "bkt", "obj", data)
	id := blobKey("bkt", "obj", meta.Generation)

	const readers = 4
	var ready, done sync.WaitGroup
	ready.Add(readers)
	done.Add(readers)
	start := make(chan struct{})
	results := make([][]byte, readers)
	errs := make([]error, readers)
	for i := 0; i < readers; i++ {
		i := i
		go func() {
			defer done.Done()
			ready.Done()
			<-start
			results[i], errs[i] = p.loadPlaintext(ctx, "proj", meta, id, nil)
		}()
	}
	ready.Wait()
	close(start)
	// The first read is held open inside the blob store; give the other callers
	// time to join it through singleflight before it is allowed to finish.
	<-blobs.entered
	time.Sleep(50 * time.Millisecond)
	close(gate)
	done.Wait()

	if got := blobs.readCount(); got != 1 {
		t.Fatalf("blob reads = %d, want 1 (concurrent readers must coalesce)", got)
	}
	for i := range results {
		if errs[i] != nil {
			t.Fatalf("reader %d: %v", i, errs[i])
		}
		if !bytes.Equal(results[i], data) {
			t.Fatalf("reader %d: plaintext mismatch", i)
		}
		if len(results[i]) == 0 || &results[i][0] != &results[0][0] {
			t.Fatalf("reader %d did not share the single plaintext buffer", i)
		}
	}

	// Later reads are not served from a cache: they re-read the blob.
	after, err := p.loadPlaintext(ctx, "proj", meta, id, nil)
	if err != nil {
		t.Fatalf("later read: %v", err)
	}
	if !bytes.Equal(after, data) {
		t.Fatal("later read: plaintext mismatch")
	}
	if got := blobs.readCount(); got != 2 {
		t.Fatalf("blob reads after a later read = %d, want 2", got)
	}
	if &after[0] == &results[0][0] {
		t.Fatal("later read reused the previous buffer; the share must not be a cache")
	}
}

// TestLoadPlaintextBufferSizedFromMetadata proves the ciphertext read allocates
// exactly the stored size (plaintext size + IV + tag) rather than io.ReadAll's
// doubling growth: after the in-place decrypt the plaintext's capacity is the
// object size plus the tag.
func TestLoadPlaintextBufferSizedFromMetadata(t *testing.T) {
	ctx := context.Background()
	blobs := &gatedBlobStore{BlobStore: blobfs.NewMemoryBlobStore()}
	p := newBlobReadTestProvider(blobs)
	data := bytes.Repeat([]byte("sized "), 20000)
	meta := putTestObject(t, p, "bkt", "sized", data)

	plain, err := p.loadPlaintext(ctx, "proj", meta, blobKey("bkt", "sized", meta.Generation), nil)
	if err != nil {
		t.Fatalf("load plaintext: %v", err)
	}
	if len(plain) != len(data) {
		t.Fatalf("plaintext length = %d, want %d", len(plain), len(data))
	}
	if got, want := cap(plain), len(data)+gcmTagLen; got != want {
		t.Fatalf("plaintext capacity = %d, want %d (one buffer sized from metadata)", got, want)
	}

	// The stored blob is the ciphertext: plaintext size + IV + tag.
	ciphertext, err := blobs.BlobStore.Get(ctx, blobsNamespace, blobKey("bkt", "sized", meta.Generation))
	if err != nil {
		t.Fatalf("get stored blob: %v", err)
	}
	if got, want := len(ciphertext), len(data)+gcmOverhead; got != want {
		t.Fatalf("ciphertext length = %d, want %d", got, want)
	}
}

// TestGetObjectDataSharedPlaintextNotMutatedByWrite guards the shared-buffer
// contract: GetObjectData may hand out a buffer shared with concurrent readers,
// so a write that re-encrypts a source's bytes (copy/rewrite, gRPC WriteObject)
// must copy, never seal in place over it.
func TestGetObjectDataSharedPlaintextNotMutatedByWrite(t *testing.T) {
	ctx := context.Background()
	p := newBlobReadTestProvider(blobfs.NewMemoryBlobStore())
	source := []byte("bytes that a copy re-encrypts")
	putTestObject(t, p, "bkt", "src", source)

	srcMeta, plain, err := p.GetObjectData(ctx, "proj", "bkt", "src", "", nil)
	if err != nil {
		t.Fatalf("get object data: %v", err)
	}
	if !bytes.Equal(plain, source) {
		t.Fatalf("source plaintext mismatch: %q", plain)
	}
	before := append([]byte(nil), plain...)

	// Write the returned (possibly shared) buffer as a new object, exactly like
	// the copy/rewrite and gRPC write paths do.
	dst := srcMeta
	dst.Name = "dst"
	dst.Generation = p.NextGen()
	if _, err := p.PutObjectData(ctx, "proj", dst, plain, false, "", true, "", nil, "", nil); err != nil {
		t.Fatalf("put object data: %v", err)
	}
	if !bytes.Equal(plain, before) {
		t.Fatal("PutObjectData mutated the caller's plaintext buffer")
	}
	_, got, err := p.GetObjectData(ctx, "proj", "bkt", "dst", "", nil)
	if err != nil {
		t.Fatalf("get destination: %v", err)
	}
	if !bytes.Equal(got, source) {
		t.Fatalf("destination bytes = %q, want %q", got, source)
	}
	// The source still reads correctly after the copy.
	if _, got, err = p.GetObjectData(ctx, "proj", "bkt", "src", "", nil); err != nil || !bytes.Equal(got, source) {
		t.Fatalf("source after copy = %q, %v", got, err)
	}
}

func TestLoadPlaintextMissingBlob(t *testing.T) {
	ctx := context.Background()
	p := newBlobReadTestProvider(blobfs.NewMemoryBlobStore())
	meta := putTestObject(t, p, "bkt", "gone", []byte("bytes"))
	if err := p.blobs.Delete(ctx, blobsNamespace, blobKey("bkt", "gone", meta.Generation)); err != nil {
		t.Fatalf("delete blob: %v", err)
	}

	_, err := p.loadPlaintext(ctx, "proj", meta, blobKey("bkt", "gone", meta.Generation), nil)
	if !errors.Is(err, errBlobMissing) {
		t.Fatalf("loadPlaintext missing blob = %v, want errBlobMissing", err)
	}
	if _, err := p.OpenObject(ctx, "bkt", "gone"); !errors.Is(err, gcs.ErrNoSuchObject) {
		t.Fatalf("OpenObject missing blob = %v, want gcs.ErrNoSuchObject", err)
	}
	nr := bucketParams()
	nr.Params["bucket"] = "bkt"
	nr.Params["object"] = "gone"
	_, err = p.ObjectsGetMedia(ctx, nr)
	var perr *model.ProviderError
	if !errors.As(err, &perr) || perr.HTTPStatus != 404 {
		t.Fatalf("ObjectsGetMedia missing blob = %v, want 404", err)
	}
}

// TestObjectsInsertStreamedSealsInPlace covers the upload path end to end: a
// streamed body (XML PUT / multipart / resumable finalize) is read into a staged
// buffer and encrypted in place. Both a known Content-Length and an unknown one
// must produce a valid object.
func TestObjectsInsertStreamedSealsInPlace(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		raw     *http.Request
		useHint bool
	}{
		{"known content length", &http.Request{ContentLength: int64(len("streamed body bytes"))}, false},
		{"unknown content length", &http.Request{ContentLength: -1}, false},
		{"resumable session length", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newBlobReadTestProvider(blobfs.NewMemoryBlobStore())
			nr := bucketParams()
			nr.Params["body"] = map[string]any{"name": "bkt"}
			if _, err := p.BucketsInsert(ctx, nr); err != nil {
				t.Fatalf("insert bucket: %v", err)
			}
			body := []byte("streamed body bytes")
			nr = bucketParams()
			nr.Raw = tc.raw
			nr.Params["bucket"] = "bkt"
			nr.Params["object"] = "streamed.txt"
			nr.Params[wire.StreamKey] = bytes.NewReader(body)
			if tc.useHint {
				nr.Params[streamLengthKey] = int64(len(body))
			}
			if _, err := p.ObjectsInsert(ctx, nr); err != nil {
				t.Fatalf("insert streamed object: %v", err)
			}

			meta, err := p.objects.GetObjectMeta(ctx, "bkt", "streamed.txt")
			if err != nil {
				t.Fatalf("get meta: %v", err)
			}
			if meta.Size != int64(len(body)) {
				t.Fatalf("size = %d, want %d", meta.Size, len(body))
			}
			stored, err := p.blobs.Get(ctx, blobsNamespace, blobKey("bkt", "streamed.txt", meta.Generation))
			if err != nil {
				t.Fatalf("get stored blob: %v", err)
			}
			if len(stored) != len(body)+gcmOverhead {
				t.Fatalf("stored ciphertext length = %d, want %d", len(stored), len(body)+gcmOverhead)
			}

			_, plain, err := p.GetObjectData(ctx, "proj", "bkt", "streamed.txt", "", nil)
			if err != nil {
				t.Fatalf("read back: %v", err)
			}
			if !bytes.Equal(plain, body) {
				t.Fatalf("read back = %q, want %q", plain, body)
			}
		})
	}
}

// errReader fails on the first Read, so the read helpers must propagate the
// error instead of returning short data.
type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }

func TestReadHelpersPropagateErrors(t *testing.T) {
	boom := errors.New("boom")
	if _, err := readSized(errReader{err: boom}, 16); !errors.Is(err, boom) {
		t.Fatalf("readSized error = %v, want boom", err)
	}
	if _, err := readSized(errReader{err: boom}, 0); !errors.Is(err, boom) {
		t.Fatalf("readSized (unknown hint) error = %v, want boom", err)
	}
	if _, _, err := readStagedPlaintext(errReader{err: boom}, 16); !errors.Is(err, boom) {
		t.Fatalf("readStagedPlaintext error = %v, want boom", err)
	}
	if _, _, err := readStagedPlaintext(errReader{err: boom}, -1); !errors.Is(err, boom) {
		t.Fatalf("readStagedPlaintext (unknown hint) error = %v, want boom", err)
	}
}

// TestLoadPlaintextCanceledWaiter pins the context contract: a caller that gives
// up gets its own ctx error, while the read it was waiting on (started by
// another caller) still completes for everyone else.
func TestLoadPlaintextCanceledWaiter(t *testing.T) {
	gate := make(chan struct{})
	blobs := &gatedBlobStore{
		BlobStore: blobfs.NewMemoryBlobStore(),
		entered:   make(chan struct{}),
		gate:      gate,
	}
	p := newBlobReadTestProvider(blobs)
	data := []byte("cancel one waiter, serve the others")
	meta := putTestObject(t, p, "bkt", "cancel", data)
	id := blobKey("bkt", "cancel", meta.Generation)

	first := make(chan []byte, 1)
	firstErr := make(chan error, 1)
	go func() {
		plain, err := p.loadPlaintext(context.Background(), "proj", meta, id, nil)
		first <- plain
		firstErr <- err
	}()

	<-blobs.entered // the shared read is in flight inside the blob store
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := p.loadPlaintext(ctx, "proj", meta, id, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled waiter error = %v, want context.Canceled", err)
	}
	close(gate)
	if err := <-firstErr; err != nil {
		t.Fatalf("first reader: %v", err)
	}
	if got := <-first; !bytes.Equal(got, data) {
		t.Fatalf("first reader bytes = %q", got)
	}
}

// TestPutObjectDataIgnoresMismatchedStagedBuffer covers the defensive fallback:
// a staged buffer whose length does not match the plaintext must not be sealed.
func TestPutObjectDataIgnoresMismatchedStagedBuffer(t *testing.T) {
	ctx := context.Background()
	p := newBlobReadTestProvider(blobfs.NewMemoryBlobStore())
	putTestObject(t, p, "bkt", "anchor", []byte("anchor"))

	body := []byte("the real object bytes")
	meta := gcs.ObjectMeta{
		Bucket:         "bkt",
		Name:           "mismatched",
		Generation:     p.NextGen(),
		Metageneration: "1",
		ContentType:    "text/plain",
		StorageClass:   "STANDARD",
		TimeCreated:    time.Now(),
		Updated:        time.Now(),
	}
	staged := make([]byte, gcmIVLen+len(body)+1) // wrong: one byte too long
	if _, err := p.putObjectData(ctx, "proj", meta, writeBody{plain: body, staged: staged}, false, "", true, "", nil, "", nil); err != nil {
		t.Fatalf("put object data: %v", err)
	}
	if _, got, err := p.GetObjectData(ctx, "proj", "bkt", "mismatched", meta.Generation, nil); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("read back = %q, %v", got, err)
	}
}
