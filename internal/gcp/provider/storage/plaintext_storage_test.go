package storage

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/gcp/crypto"
	"jaiscloud/internal/gcp/store/gcs"
	kms "jaiscloud/internal/gcp/store/kms"
	"jaiscloud/internal/gcp/wire"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

// Tests for the plaintext-at-rest object format: bytes are stored unencrypted
// and streamed, encryption is enforced through metadata (CSEK SHA-256 check,
// CMEK unwrap at read), and legacy whole-object AES-GCM blobs stay readable.

const ptKMSKey = "projects/proj/locations/us/keyRings/r/cryptoKeys/k"

// newPlaintextFixture returns a provider with a bucket "bkt" and a usable
// CMEK key (ptKMSKey), plus the KMS store so tests can change key state.
func newPlaintextFixture(t *testing.T) (*Provider, *kms.MemoryStore) {
	t.Helper()
	ctx := context.Background()
	ks := kms.NewMemoryStore()
	p := New(gcs.NewMemoryObjectStore(), store.NewMemoryResourceStore(), blobfs.NewMemoryBlobStore(), crypto.NewEnvelopeEncryptor(ks))
	p.SetKMSStore(ks)
	if err := ks.CreateKeyRing(ctx, "proj", "us", "r", kms.KeyRing{ID: "r"}); err != nil {
		t.Fatal(err)
	}
	if err := ks.CreateCryptoKey(ctx, "proj", "us", "r", "k", kms.CryptoKey{ID: "k", Purpose: "ENCRYPT_DECRYPT"}); err != nil {
		t.Fatal(err)
	}
	nr := bucketParams()
	nr.Params["body"] = map[string]any{"name": "bkt"}
	if _, err := p.BucketsInsert(ctx, nr); err != nil {
		t.Fatalf("insert bucket: %v", err)
	}
	return p, ks
}

type encMode int

const (
	modeServer encMode = iota
	modeCSEK
	modeCMEK
)

func (m encMode) String() string {
	return [...]string{"server-dek", "csek", "cmek"}[m]
}

var ptCSEKKey = []byte("0123456789abcdef0123456789abcdef")

// withKey adds the request params a read or write needs for mode.
func withKey(nr *model.NormalizedRequest, m encMode) *model.NormalizedRequest {
	switch m {
	case modeCSEK:
		keyB64, sha := csekMaterial(ptCSEKKey)
		nr.Params[wire.CSEKAlgorithm] = "AES256"
		nr.Params[wire.CSEKKey] = keyB64
		nr.Params[wire.CSEKKeySHA256] = sha
	case modeCMEK:
		if _, ok := nr.Params["upload_id"]; !ok {
			nr.Params["kmsKeyName"] = ptKMSKey
		}
	}
	return nr
}

func objReq(object string) *model.NormalizedRequest {
	return bucketParamsWithObj("bkt", object)
}

func putPT(t *testing.T, p *Provider, object string, data []byte, m encMode) {
	t.Helper()
	nr := withKey(objReq(object), m)
	nr.Params[wire.MediaKey] = data
	nr.Params[wire.ContentTypeKey] = "application/octet-stream"
	if _, err := p.ObjectsInsert(context.Background(), nr); err != nil {
		t.Fatalf("insert %s (%s): %v", object, m, err)
	}
}

// readMedia reads an object through ObjectsGetMedia, with an optional Range
// header, applying the mode's read key (CMEK needs none).
func readMedia(p *Provider, object string, m encMode, rng string) (*model.ProviderResponse, []byte, error) {
	nr := objReq(object)
	if m == modeCSEK {
		withKey(nr, m)
	}
	if rng != "" {
		req := httptest.NewRequest("GET", "/download/storage/v1/b/bkt/o/"+object+"?alt=media", nil)
		req.Header.Set("Range", rng)
		nr.Raw = req
	}
	resp, err := p.ObjectsGetMedia(context.Background(), nr)
	if err != nil {
		return nil, nil, err
	}
	rc, ok := resp.Data["_stream"].(io.ReadCloser)
	if !ok {
		return resp, nil, nil
	}
	defer rc.Close()
	b, err := io.ReadAll(rc)
	return resp, b, err
}

func storedMeta(t *testing.T, p *Provider, object string) gcs.ObjectMeta {
	t.Helper()
	meta, err := p.getObjectForRead(context.Background(), "bkt", object, map[string]any{})
	if err != nil {
		t.Fatalf("get meta %s: %v", object, err)
	}
	return meta
}

func storedBytes(t *testing.T, p *Provider, meta gcs.ObjectMeta) []byte {
	t.Helper()
	rc, err := p.blobs.GetStream(context.Background(), blobsNamespace, blobKey(meta.Bucket, meta.Name, meta.Generation), 0, -1)
	if err != nil {
		t.Fatalf("read stored blob: %v", err)
	}
	defer rc.Close()
	b, _ := io.ReadAll(rc)
	return b
}

func overwriteBlob(t *testing.T, p *Provider, meta gcs.ObjectMeta, data []byte) {
	t.Helper()
	if err := p.blobs.Put(context.Background(), blobsNamespace, blobKey(meta.Bucket, meta.Name, meta.Generation), data); err != nil {
		t.Fatalf("overwrite blob: %v", err)
	}
}

func wantStatus(t *testing.T, err error, status int) {
	t.Helper()
	var pe *model.ProviderError
	if err == nil || !errors.As(err, &pe) || pe.HTTPStatus != status {
		t.Fatalf("want ProviderError %d, got %v", status, err)
	}
}

// TestPlaintextAtRest_AllModes: every encryption mode stores the object bytes
// unencrypted, records the key in metadata, and round-trips.
func TestPlaintextAtRest_AllModes(t *testing.T) {
	data := []byte("the quick brown fox jumps over the lazy dog")
	for _, m := range []encMode{modeServer, modeCSEK, modeCMEK} {
		t.Run(m.String(), func(t *testing.T) {
			p, _ := newPlaintextFixture(t)
			putPT(t, p, "o", data, m)
			meta := storedMeta(t, p, "o")
			if got := storedBytes(t, p, meta); !bytes.Equal(got, data) {
				t.Fatalf("stored bytes are not the plaintext: %q", got)
			}
			if meta.Size != int64(len(data)) {
				t.Fatalf("size %d, want %d", meta.Size, len(data))
			}
			switch m {
			case modeCSEK:
				if meta.CSEKeySHA256 == "" {
					t.Fatal("CSEK SHA-256 not recorded")
				}
			case modeCMEK:
				if !strings.HasPrefix(meta.KmsKeyName, ptKMSKey+"/cryptoKeyVersions/") || len(meta.WrappedDEK) == 0 {
					t.Fatalf("CMEK not recorded: key %q, wrapped %d bytes", meta.KmsKeyName, len(meta.WrappedDEK))
				}
			}
			_, got, err := readMedia(p, "o", m, "")
			if err != nil || !bytes.Equal(got, data) {
				t.Fatalf("round trip: %q, %v", got, err)
			}
		})
	}
}

// TestCSEKReadErrors covers the read-side key errors on a plaintext object.
func TestCSEKReadErrors(t *testing.T) {
	ctx := context.Background()
	p, _ := newPlaintextFixture(t)
	putPT(t, p, "c", []byte("secret"), modeCSEK)
	putPT(t, p, "plain", []byte("open"), modeServer)

	// No key.
	_, err := p.ObjectsGetMedia(ctx, objReq("c"))
	wantStatus(t, err, 400)
	if r := csekErrorReason(t, err); r != csekReasonResourceEncrypted {
		t.Fatalf("no key: reason %q", r)
	}

	// Wrong key (valid format and SHA, different key).
	other := []byte("fedcba9876543210fedcba9876543210")
	keyB64, sha := csekMaterial(other)
	nr := objReq("c")
	nr.Params[wire.CSEKAlgorithm] = "AES256"
	nr.Params[wire.CSEKKey] = keyB64
	nr.Params[wire.CSEKKeySHA256] = sha
	_, err = p.ObjectsGetMedia(ctx, nr)
	wantStatus(t, err, 400)
	if r := csekErrorReason(t, err); r != csekReasonKeyIncorrect {
		t.Fatalf("wrong key: reason %q", r)
	}

	// Key whose SHA header does not match the key.
	nr = withKey(objReq("c"), modeCSEK)
	nr.Params[wire.CSEKKeySHA256] = sha
	_, err = p.ObjectsGetMedia(ctx, nr)
	wantStatus(t, err, 400)
	if r := csekErrorReason(t, err); r != csekReasonKeySha256Invalid {
		t.Fatalf("bad sha: reason %q", r)
	}

	// Key supplied for an object that is not CSEK-encrypted.
	_, err = p.ObjectsGetMedia(ctx, withKey(objReq("plain"), modeCSEK))
	wantStatus(t, err, 400)
	if r := csekErrorReason(t, err); r != csekReasonResourceNotEncrypted {
		t.Fatalf("key on plain object: reason %q", r)
	}

	// A range read past the end still enforces the key before the 416.
	nr = objReq("c")
	req := httptest.NewRequest("GET", "/download/storage/v1/b/bkt/o/c?alt=media", nil)
	req.Header.Set("Range", "bytes=100-200")
	nr.Raw = req
	_, err = p.ObjectsGetMedia(ctx, nr)
	wantStatus(t, err, 400)
}

// TestCMEKKeyStateEnforcedOnRead: disabling the key version after the write
// makes the object unreadable; re-enabling restores access. A write under a
// disabled key fails.
func TestCMEKKeyStateEnforcedOnRead(t *testing.T) {
	ctx := context.Background()
	p, ks := newPlaintextFixture(t)
	putPT(t, p, "k", []byte("cmek data"), modeCMEK)

	if err := ks.UpdateVersionState(ctx, "proj", "us", "r", "k", "1", "DISABLED"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := readMedia(p, "k", modeCMEK, ""); err == nil {
		t.Fatal("read succeeded with the key version disabled")
	}
	nr := withKey(objReq("k2"), modeCMEK)
	nr.Params[wire.MediaKey] = []byte("x")
	if _, err := p.ObjectsInsert(ctx, nr); err == nil {
		t.Fatal("write succeeded with the key version disabled")
	}

	if err := ks.UpdateVersionState(ctx, "proj", "us", "r", "k", "1", "ENABLED"); err != nil {
		t.Fatal(err)
	}
	if _, got, err := readMedia(p, "k", modeCMEK, ""); err != nil || string(got) != "cmek data" {
		t.Fatalf("read after re-enable: %q, %v", got, err)
	}
}

// TestRangeReadsServeWindow covers 206 windows, open-ended and suffix ranges,
// and 416 for an unsatisfiable range, for a plaintext object.
func TestRangeReadsServeWindow(t *testing.T) {
	p, _ := newPlaintextFixture(t)
	data := []byte("0123456789abcdefghij")
	for _, m := range []encMode{modeServer, modeCSEK} {
		obj := "r-" + m.String()
		putPT(t, p, obj, data, m)
		for _, tc := range []struct{ rng, want string }{
			{"bytes=0-3", "0123"},
			{"bytes=5-9", "56789"},
			{"bytes=15-", "fghij"},
			{"bytes=-4", "ghij"},
			{"bytes=18-100", "ij"},
		} {
			resp, got, err := readMedia(p, obj, m, tc.rng)
			if err != nil {
				t.Fatalf("%s %s: %v", m, tc.rng, err)
			}
			if resp.HTTPStatus != 206 || string(got) != tc.want {
				t.Fatalf("%s %s: status %d body %q, want 206 %q", m, tc.rng, resp.HTTPStatus, got, tc.want)
			}
		}
		resp, _, err := readMedia(p, obj, m, "bytes=50-60")
		if err == nil && resp.HTTPStatus != 416 {
			t.Fatalf("%s unsatisfiable range: status %d", m, resp.HTTPStatus)
		}
	}
}

// legacyKey returns the key a legacy whole-object blob was sealed with.
func legacyKey(t *testing.T, p *Provider, meta gcs.ObjectMeta, m encMode) []byte {
	t.Helper()
	ctx := context.Background()
	switch m {
	case modeCSEK:
		return ptCSEKKey
	case modeCMEK:
		dek, err := p.encryptor.Unwrap(ctx, "proj", meta.KmsKeyName, meta.WrappedDEK)
		if err != nil {
			t.Fatal(err)
		}
		return dek
	default:
		dek, err := p.encryptor.Unwrap(ctx, "proj", "", nil)
		if err != nil {
			t.Fatal(err)
		}
		return dek
	}
}

// sealLegacy rewrites an object's stored bytes in the legacy whole-object
// AES-GCM format (IV + ciphertext + tag), as the previous release wrote them.
func sealLegacy(t *testing.T, p *Provider, object string, data []byte, m encMode) {
	t.Helper()
	meta := storedMeta(t, p, object)
	ct, err := kms.EncryptData(legacyKey(t, p, meta, m), data, nil)
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(ct)) != meta.Size+legacyEnvelopeOverhead {
		t.Fatalf("legacy blob is %d bytes, want size+%d", len(ct), legacyEnvelopeOverhead)
	}
	overwriteBlob(t, p, meta, ct)
}

// TestLegacyEncryptedBlobsStayReadable: objects written by the previous
// release (whole-object AES-GCM) read, range-read and copy correctly in every
// mode, and a copy is written in the new plaintext format.
func TestLegacyEncryptedBlobsStayReadable(t *testing.T) {
	ctx := context.Background()
	data := []byte("legacy object written before the plaintext format")
	for _, m := range []encMode{modeServer, modeCSEK, modeCMEK} {
		t.Run(m.String(), func(t *testing.T) {
			p, _ := newPlaintextFixture(t)
			putPT(t, p, "old", data, m)
			sealLegacy(t, p, "old", data, m)

			if _, got, err := readMedia(p, "old", m, ""); err != nil || !bytes.Equal(got, data) {
				t.Fatalf("full read: %q, %v", got, err)
			}
			resp, got, err := readMedia(p, "old", m, "bytes=7-12")
			if err != nil || resp.HTTPStatus != 206 || string(got) != string(data[7:13]) {
				t.Fatalf("range read: %q, %v", got, err)
			}

			nr := bucketParams()
			nr.Params["sourceBucket"] = "bkt"
			nr.Params["sourceObject"] = "old"
			nr.Params["destinationBucket"] = "bkt"
			nr.Params["destinationObject"] = "new"
			if m == modeCSEK {
				keyB64, sha := csekMaterial(ptCSEKKey)
				nr.Params[wire.CopySourceCSEKAlgorithm] = "AES256"
				nr.Params[wire.CopySourceCSEKKey] = keyB64
				nr.Params[wire.CopySourceCSEKKeySHA256] = sha
			}
			if _, err := p.ObjectsCopy(ctx, nr); err != nil {
				t.Fatalf("copy legacy object: %v", err)
			}
			if got := storedBytes(t, p, storedMeta(t, p, "new")); !bytes.Equal(got, data) {
				t.Fatalf("copy not stored as plaintext: %q", got)
			}
		})
	}
}

// TestLegacyCSEKBlobWrongKeyRejected: the CSEK check runs before the legacy
// decrypt, so a wrong key is the documented 400, not a decrypt failure.
func TestLegacyCSEKBlobWrongKeyRejected(t *testing.T) {
	p, _ := newPlaintextFixture(t)
	putPT(t, p, "old", []byte("legacy"), modeCSEK)
	sealLegacy(t, p, "old", []byte("legacy"), modeCSEK)

	keyB64, sha := csekMaterial([]byte("fedcba9876543210fedcba9876543210"))
	nr := objReq("old")
	nr.Params[wire.CSEKAlgorithm] = "AES256"
	nr.Params[wire.CSEKKey] = keyB64
	nr.Params[wire.CSEKKeySHA256] = sha
	_, err := p.ObjectsGetMedia(context.Background(), nr)
	wantStatus(t, err, 400)
}

// TestCorruptLegacyBlobFailsRead: a blob of legacy size whose tag does not
// verify is an error, never bytes.
func TestCorruptLegacyBlobFailsRead(t *testing.T) {
	p, _ := newPlaintextFixture(t)
	data := []byte("legacy")
	putPT(t, p, "old", data, modeServer)
	meta := storedMeta(t, p, "old")
	overwriteBlob(t, p, meta, bytes.Repeat([]byte{0xAA}, len(data)+legacyEnvelopeOverhead))
	if _, _, err := readMedia(p, "old", modeServer, ""); err == nil {
		t.Fatal("corrupt legacy blob read without error")
	}
}

// TestStoredSizeMismatchIs500: stored bytes whose size matches neither format
// are reported as a server error rather than served.
func TestStoredSizeMismatchIs500(t *testing.T) {
	p, _ := newPlaintextFixture(t)
	putPT(t, p, "o", []byte("twelve bytes"), modeServer)
	overwriteBlob(t, p, storedMeta(t, p, "o"), []byte("short"))
	_, _, err := readMedia(p, "o", modeServer, "")
	wantStatus(t, err, 500)
}

// TestMissingBlobIs404: metadata without bytes reads as not found.
func TestMissingBlobIs404(t *testing.T) {
	p, _ := newPlaintextFixture(t)
	putPT(t, p, "o", []byte("data"), modeServer)
	meta := storedMeta(t, p, "o")
	if err := p.blobs.Delete(context.Background(), blobsNamespace, blobKey(meta.Bucket, meta.Name, meta.Generation)); err != nil {
		t.Fatal(err)
	}
	_, _, err := readMedia(p, "o", modeServer, "")
	wantStatus(t, err, 404)
}

// startSession starts a resumable upload, applying the mode's key at start.
func startSession(t *testing.T, p *Provider, object string, m encMode) string {
	t.Helper()
	nr := withKey(objReq(object), m)
	nr.Params[wire.ContentTypeKey] = "application/octet-stream"
	start, err := p.ObjectsInsertStartResumable(context.Background(), nr)
	if err != nil {
		t.Fatalf("start resumable: %v", err)
	}
	return extractUploadID(t, start)
}

func sendChunk(p *Provider, id, cr string, chunk any) (*model.ProviderResponse, error) {
	nr := bucketParams()
	nr.Params["upload_id"] = id
	nr.Params["contentRange"] = cr
	switch c := chunk.(type) {
	case []byte:
		nr.Params[wire.MediaKey] = c
	case io.Reader:
		nr.Params[wire.StreamKey] = c
	}
	return p.ObjectsInsertResumable(context.Background(), nr)
}

// TestResumableCarriesEncryptionKey: the CSEK or kmsKeyName given at session
// start applies to the finalized object even though the chunk requests carry
// no key headers.
func TestResumableCarriesEncryptionKey(t *testing.T) {
	for _, m := range []encMode{modeCSEK, modeCMEK} {
		t.Run(m.String(), func(t *testing.T) {
			p, _ := newPlaintextFixture(t)
			id := startSession(t, p, "up", m)
			if resp, err := sendChunk(p, id, "bytes 0-4/*", []byte("hello")); err != nil || resp.HTTPStatus != 308 {
				t.Fatalf("chunk 1: %v", err)
			}
			if resp, err := sendChunk(p, id, "bytes 5-10/11", []byte(" world")); err != nil || resp.HTTPStatus != 200 {
				t.Fatalf("final chunk: %v", err)
			}
			meta := storedMeta(t, p, "up")
			switch m {
			case modeCSEK:
				if meta.CSEKeySHA256 == "" {
					t.Fatal("CSEK from session start was not applied")
				}
				if _, err := p.ObjectsGetMedia(context.Background(), objReq("up")); err == nil {
					t.Fatal("CSEK resumable object readable without the key")
				}
			case modeCMEK:
				if !strings.HasPrefix(meta.KmsKeyName, ptKMSKey) {
					t.Fatalf("kmsKeyName from session start was not applied: %q", meta.KmsKeyName)
				}
			}
			if _, got, err := readMedia(p, "up", m, ""); err != nil || string(got) != "hello world" {
				t.Fatalf("read: %q, %v", got, err)
			}
			if got := storedBytes(t, p, meta); string(got) != "hello world" {
				t.Fatalf("stored bytes not plaintext: %q", got)
			}
		})
	}
}

// TestResumableStartRejectsBadKey: an invalid CSEK or missing KMS key fails
// the session start, not the finalize.
func TestResumableStartRejectsBadKey(t *testing.T) {
	ctx := context.Background()
	p, _ := newPlaintextFixture(t)

	nr := withKey(objReq("x"), modeCSEK)
	nr.Params[wire.CSEKKey] = "bm90LWEta2V5"
	if _, err := p.ObjectsInsertStartResumable(ctx, nr); err == nil {
		t.Fatal("start accepted a malformed CSEK")
	}
	nr = objReq("x")
	nr.Params["kmsKeyName"] = "projects/proj/locations/us/keyRings/r/cryptoKeys/missing"
	if _, err := p.ObjectsInsertStartResumable(ctx, nr); err == nil {
		t.Fatal("start accepted a missing KMS key")
	}
}

// TestResumableStreamedChunk: a chunk passed as a stream (the gateway leaves
// the body unread) is appended like a buffered one.
func TestResumableStreamedChunk(t *testing.T) {
	p, _ := newPlaintextFixture(t)
	id := startSession(t, p, "s", modeServer)
	if _, err := sendChunk(p, id, "bytes 0-4/*", strings.NewReader("hello")); err != nil {
		t.Fatal(err)
	}
	if resp, err := sendChunk(p, id, "bytes 5-10/11", io.NopCloser(strings.NewReader(" world"))); err != nil || resp.HTTPStatus != 200 {
		t.Fatalf("final streamed chunk: %v", err)
	}
	if _, got, err := readMedia(p, "s", modeServer, ""); err != nil || string(got) != "hello world" {
		t.Fatalf("read: %q, %v", got, err)
	}
}

// TestResumableRejectsMalformedContentRange: a Content-Range that does not
// parse is a 400 and leaves the session's persisted bytes untouched, so the
// upload can continue.
func TestResumableRejectsMalformedContentRange(t *testing.T) {
	p, _ := newPlaintextFixture(t)
	id := startSession(t, p, "cr", modeServer)
	if _, err := sendChunk(p, id, "bytes 0-4/*", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	for _, cr := range []string{
		"bytes 5-10",                       // no total
		"bytes  5-10/11",                   // stray space
		"bytes 5-x/11",                     // non-numeric end
		"bytes a-10/11",                    // non-numeric start
		"bytes 5-10/abc",                   // non-numeric total
		"bytes +5-10/11",                   // signed number
		"bytes 10-5/11",                    // end before start
		"bytes 5-11/11",                    // end past total
		"bytes 5-99999999999999999999/100", // overflow
		"bytes -/11",                       // empty numbers
	} {
		_, err := sendChunk(p, id, cr, []byte(" world"))
		wantStatus(t, err, 400)
	}
	// Status query still reports the 5 persisted bytes.
	resp, err := sendChunk(p, id, "bytes */*", nil)
	if err != nil || resp.HTTPStatus != 308 {
		t.Fatalf("status query: %v", err)
	}
	if rng, _ := resp.Data[wire.RangeKey].(string); rng != "bytes=0-4" {
		t.Fatalf("persisted range %q after rejected chunks, want bytes=0-4", rng)
	}
	if resp, err := sendChunk(p, id, "bytes 5-10/11", []byte(" world")); err != nil || resp.HTTPStatus != 200 {
		t.Fatalf("finish after rejected chunks: %v", err)
	}
}

func TestParseContentRange(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want contentRange
		bad  bool
	}{
		{in: "", want: contentRange{}},
		{in: "bytes 0-9/10", want: contentRange{start: 0, end: 9, total: 10, hasTotal: true}},
		{in: "bytes 0-9/*", want: contentRange{start: 0, end: 9}},
		{in: "bytes */10", want: contentRange{total: 10, hasTotal: true, isStatus: true}},
		{in: "bytes */*", want: contentRange{isStatus: true}},
		{in: "bytes 0-*/10", want: contentRange{start: 0, total: 10, hasTotal: true, endUnknown: true}},
		{in: "bytes 0-9", bad: true},
		{in: "bytes 9-0/10", bad: true},
		{in: "bytes 0-10/10", bad: true},
		{in: "bytes -1-9/10", bad: true},
		{in: "bytes x-9/10", bad: true},
		{in: "bytes 0-9/-1", bad: true},
	} {
		got, err := parseContentRange(tc.in)
		if tc.bad {
			if err == nil {
				t.Errorf("%q: accepted as %+v", tc.in, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("%q: %v", tc.in, err)
			continue
		}
		if tc.want.isStatus || tc.want.endUnknown {
			if got.isStatus != tc.want.isStatus || got.endUnknown != tc.want.endUnknown ||
				got.hasTotal != tc.want.hasTotal || (got.hasTotal && got.total != tc.want.total) ||
				(tc.want.endUnknown && got.start != tc.want.start) {
				t.Errorf("%q: got %+v, want %+v", tc.in, got, tc.want)
			}
			continue
		}
		if got != tc.want {
			t.Errorf("%q: got %+v, want %+v", tc.in, got, tc.want)
		}
	}
}

// TestComposeStreamsMixedFormats: compose concatenates a plaintext source and
// a legacy encrypted source and writes plaintext.
func TestComposeStreamsMixedFormats(t *testing.T) {
	ctx := context.Background()
	p, _ := newPlaintextFixture(t)
	putPT(t, p, "a", []byte("first-"), modeServer)
	putPT(t, p, "b", []byte("second"), modeServer)
	sealLegacy(t, p, "b", []byte("second"), modeServer)

	nr := objReq("ab")
	nr.Params["destinationObject"] = "ab"
	nr.Params["body"] = map[string]any{
		"sourceObjects": []any{map[string]any{"name": "a"}, map[string]any{"name": "b"}},
	}
	if _, err := p.ObjectsCompose(ctx, nr); err != nil {
		t.Fatalf("compose: %v", err)
	}
	meta := storedMeta(t, p, "ab")
	if got := storedBytes(t, p, meta); string(got) != "first-second" {
		t.Fatalf("composed stored bytes %q", got)
	}
}

// TestComposeMissingSourceBlobFails: compose checks every source before it
// writes, so a source whose bytes are gone fails the call.
func TestComposeMissingSourceBlobFails(t *testing.T) {
	ctx := context.Background()
	p, _ := newPlaintextFixture(t)
	putPT(t, p, "a", []byte("first-"), modeServer)
	putPT(t, p, "b", []byte("second"), modeServer)
	overwriteBlob(t, p, storedMeta(t, p, "b"), []byte("x"))

	nr := objReq("ab")
	nr.Params["destinationObject"] = "ab"
	nr.Params["body"] = map[string]any{
		"sourceObjects": []any{map[string]any{"name": "a"}, map[string]any{"name": "b"}},
	}
	if _, err := p.ObjectsCompose(ctx, nr); err == nil {
		t.Fatal("compose succeeded with a corrupt source")
	}
	if _, err := p.getObjectForRead(ctx, "bkt", "ab", map[string]any{}); err == nil {
		t.Fatal("compose wrote a destination despite failing")
	}
}
