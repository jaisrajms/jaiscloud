package storage

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"io"

	"jaiscloud/internal/gcp/store/gcs"
	kmsstore "jaiscloud/internal/gcp/store/kms"
	"jaiscloud/internal/model"
)

// AES-GCM framing the legacy whole-object envelope path adds around a stored
// blob: a 12-byte IV in front of the ciphertext and a 16-byte tag after it. The
// plaintext size recorded in object metadata therefore implies a legacy blob
// size of size+gcmOverhead. Chunked blobs (kmsstore.ChunkedHeaderLen and one
// record per chunk) are self-describing.
const (
	gcmIVLen    = 12
	gcmTagLen   = 16
	gcmOverhead = gcmIVLen + gcmTagLen
)

// errBlobMissing reports an object whose metadata exists but whose bytes do
// not (a tombstoned/deleted version whose data was dropped, or a concurrent
// delete). It is mapped to each entry point's own contract: a 404 for the REST
// reads and gcs.ErrNoSuchObject for the server-side ones.
var errBlobMissing = errors.New("storage: object bytes missing")

// readSized reads r to EOF into one buffer preallocated from hint, the expected
// byte count. A matching hint costs one allocation; a hint that is too small or
// too large still yields the complete body, because the hint only sizes the
// allocation and never bounds the read:
//
//   - too large: the buffer is truncated to what was read,
//   - too small: the remainder is appended (one transient copy — the growth the
//     hint exists to avoid, not a correctness fallback),
//   - zero or negative: unknown size, falls back to io.ReadAll.
func readSized(r io.Reader, hint int64) ([]byte, error) {
	if hint <= 0 {
		return io.ReadAll(r)
	}
	buf := make([]byte, hint)
	n, err := io.ReadFull(r, buf)
	switch {
	case err == io.EOF || err == io.ErrUnexpectedEOF:
		return buf[:n], nil
	case err != nil:
		return nil, err
	}
	// The body is longer than the hint. io.ReadAll on the remainder grows only
	// the overflow, so a stale hint degrades to regrowth rather than truncation.
	rest, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	return append(buf, rest...), nil
}

// readCiphertext reads a legacy whole-object blob into one buffer sized from
// the plaintext size in its metadata (plaintextSize+gcmOverhead). The buffer is
// owned by the caller and may be decrypted in place.
func (p *Provider) readCiphertext(ctx context.Context, id string, plaintextSize int64) ([]byte, error) {
	rc, err := p.blobs.GetStream(ctx, blobsNamespace, id, 0, -1)
	if err != nil {
		return nil, errBlobMissing
	}
	defer rc.Close()
	hint := int64(-1)
	if plaintextSize >= 0 {
		hint = plaintextSize + gcmOverhead
	}
	return readSized(rc, hint)
}

// readAllSized drains a plaintext reader into one buffer sized from the
// object's metadata, avoiding io.ReadAll's doubling growth for the callers that
// need the bytes whole. A stale metadata size degrades to a grow, never to a
// truncation: a short body is returned as read, a long one is appended.
func readAllSized(r io.Reader, size int64) ([]byte, error) {
	if size <= 0 {
		return io.ReadAll(r)
	}
	buf := make([]byte, size)
	n, err := io.ReadFull(r, buf)
	switch {
	case err == io.EOF || err == io.ErrUnexpectedEOF:
		return buf[:n], nil
	case err != nil:
		return nil, err
	}
	var extra [1]byte
	k, rerr := r.Read(extra[:])
	if k == 0 {
		if rerr == io.EOF || rerr == nil {
			return buf, nil
		}
		return nil, rerr
	}
	rest, rerr := io.ReadAll(r)
	if rerr != nil {
		return nil, rerr
	}
	return append(append(buf, extra[:k]...), rest...), nil
}

// encryptionKeyFor resolves the key that protects a stored object: the
// customer-supplied key (validated against the stored hash) or the object's
// envelope DEK, unwrapped through the account's KMS. It maps every CSEK failure
// to the documented GCS reason, exactly as the read path always has.
func (p *Provider) encryptionKeyFor(ctx context.Context, project string, meta gcs.ObjectMeta, cseKey []byte) ([]byte, error) {
	if meta.CSEKeySHA256 == "" {
		if len(cseKey) != 0 {
			return nil, csekError(csekReasonResourceNotEncrypted,
				"the resource is not encrypted with a customer-supplied encryption key")
		}
		return p.encryptor.Unwrap(ctx, project, meta.KmsKeyName, meta.WrappedDEK)
	}
	if len(cseKey) != 32 {
		return nil, csekError(csekReasonKeyFormatInvalid,
			"invalid customer-supplied encryption key")
	}
	sum := sha256.Sum256(cseKey)
	if base64.StdEncoding.EncodeToString(sum[:]) != meta.CSEKeySHA256 {
		return nil, csekError(csekReasonKeyIncorrect,
			"the provided customer-supplied encryption key is incorrect")
	}
	return cseKey, nil
}

// openPlaintext opens one object generation's plaintext as a stream. A chunked
// blob is decrypted record by record (memory is one record, not one object);
// a legacy whole-object blob is read with one metadata-sized buffer and
// decrypted in place, then served from memory. The caller closes the reader.
//
// The returned stream is not shared between callers; use loadPlaintext for the
// shared, materialized form.
func (p *Provider) openPlaintext(ctx context.Context, project string, meta gcs.ObjectMeta, id string, cseKey []byte) (io.ReadCloser, error) {
	key, err := p.encryptionKeyFor(ctx, project, meta, cseKey)
	if err != nil {
		return nil, err
	}
	rc, err := p.blobs.GetStream(ctx, blobsNamespace, id, 0, -1)
	if err != nil {
		return nil, errBlobMissing
	}
	br := bufio.NewReaderSize(rc, 64<<10)
	head, _ := br.Peek(kmsstore.ChunkedHeaderLen)
	if len(head) == kmsstore.ChunkedHeaderLen && kmsstore.IsChunkedBlob(head) {
		dr, derr := kmsstore.NewChunkDecryptReader(br, key)
		if derr != nil {
			rc.Close()
			return nil, derr
		}
		return &readCloser{Reader: dr, close: rc.Close}, nil
	}
	// Legacy whole-object blob.
	ct, err := readSized(br, meta.Size+gcmOverhead)
	rc.Close()
	if err != nil {
		return nil, err
	}
	plain, err := kmsstore.DecryptDataInPlace(key, ct, nil)
	if err != nil {
		return nil, err
	}
	return io.NopCloser(bytes.NewReader(plain)), nil
}

// openPlaintextRange opens the plaintext bytes [start, end] (inclusive) of one
// object generation. For a chunked blob it seeks straight to the record
// containing start and decrypts only the records the range overlaps; a legacy
// whole-object blob cannot be partially decrypted, so it is materialized (the
// shared buffer) and sliced.
func (p *Provider) openPlaintextRange(ctx context.Context, project string, meta gcs.ObjectMeta, id string, cseKey []byte, start, end int64) (io.ReadCloser, error) {
	key, err := p.encryptionKeyFor(ctx, project, meta, cseKey)
	if err != nil {
		return nil, err
	}
	h, chunked, err := p.readChunkedHeader(ctx, id)
	if err != nil {
		return nil, err
	}
	if !chunked {
		plain, err := p.loadPlaintext(ctx, project, meta, id, cseKey)
		if err != nil {
			return nil, err
		}
		if end >= int64(len(plain)) {
			end = int64(len(plain)) - 1
		}
		if start < 0 || start > end {
			return io.NopCloser(bytes.NewReader(nil)), nil
		}
		return io.NopCloser(bytes.NewReader(plain[start : end+1])), nil
	}
	idx, skip := h.ChunkOf(start)
	rc, err := p.blobs.GetStream(ctx, blobsNamespace, id, h.RecordOffset(idx), -1)
	if err != nil {
		return nil, errBlobMissing
	}
	dr, err := kmsstore.NewChunkDecryptReaderAt(rc, key, h, idx, skip)
	if err != nil {
		rc.Close()
		return nil, err
	}
	return &readCloser{Reader: io.LimitReader(dr, end-start+1), close: rc.Close}, nil
}

// readChunkedHeader reads and parses a blob's chunked header from a small ranged
// read. chunked is false for a legacy whole-object blob.
func (p *Provider) readChunkedHeader(ctx context.Context, id string) (kmsstore.ChunkedHeader, bool, error) {
	rc, err := p.blobs.GetStream(ctx, blobsNamespace, id, 0, kmsstore.ChunkedHeaderLen)
	if err != nil {
		return kmsstore.ChunkedHeader{}, false, errBlobMissing
	}
	defer rc.Close()
	head := make([]byte, kmsstore.ChunkedHeaderLen)
	if _, err := io.ReadFull(rc, head); err != nil {
		// Shorter than a header: a legacy blob always carries at least an IV
		// and a tag, so this is a torn write; treat it as corrupt.
		return kmsstore.ChunkedHeader{}, false, kmsstore.ErrChunkedCorrupt
	}
	if !kmsstore.IsChunkedBlob(head) {
		return kmsstore.ChunkedHeader{}, false, nil
	}
	h, err := kmsstore.ParseChunkedHeader(head)
	if err != nil {
		return kmsstore.ChunkedHeader{}, false, err
	}
	return h, true, nil
}

// loadPlaintext returns one object generation's plaintext whole.
//
// Concurrent non-CSEK reads of the same generation coalesce through
// singleflight: the first caller reads and decrypts, the others share its
// buffer. This is not a cache — once every waiter has the result the buffer is
// dropped and a later read re-reads — and the returned slice is shared and
// read-only: callers must not write to it or hold it past their response.
//
// A CSEK-encrypted object is never shared, because its key is per request.
func (p *Provider) loadPlaintext(ctx context.Context, project string, meta gcs.ObjectMeta, id string, cseKey []byte) ([]byte, error) {
	if meta.CSEKeySHA256 != "" || len(cseKey) != 0 {
		return p.readPlaintext(ctx, project, meta, id, cseKey)
	}
	// The read must outlive the caller whose request started it: the first
	// caller disconnecting must not fail every other waiter, so the shared call
	// runs on a context that ignores cancellation (its values are kept).
	key := project + "\x00" + meta.KmsKeyName + "\x00" + id
	ch := p.reads.DoChan(key, func() (any, error) {
		return p.readPlaintext(context.WithoutCancel(ctx), project, meta, id, nil)
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return nil, res.Err
		}
		return res.Val.([]byte), nil
	}
}

// readPlaintext is the unshared half of loadPlaintext: open the plaintext
// stream and drain it into one metadata-sized buffer.
func (p *Provider) readPlaintext(ctx context.Context, project string, meta gcs.ObjectMeta, id string, cseKey []byte) ([]byte, error) {
	rc, err := p.openPlaintext(ctx, project, meta, id, cseKey)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	return readAllSized(rc, meta.Size)
}

// readCloser pairs a plaintext reader with the blob stream that backs it.
type readCloser struct {
	io.Reader
	close func() error
}

func (r *readCloser) Close() error {
	if r.close != nil {
		return r.close()
	}
	return nil
}

// openSourceStream opens a copy/move/compose source generation as a plaintext
// stream, resolving the source's customer-supplied key from srcParams (the
// x-goog-copy-source-encryption-* headers translated to the read keys). It
// returns the source metadata alongside the stream.
func (p *Provider) openSourceStream(ctx context.Context, project, bucket, object string, srcParams map[string]any) (gcs.ObjectMeta, io.ReadCloser, error) {
	meta, err := p.getObjectForRead(ctx, bucket, object, srcParams)
	if err != nil {
		return gcs.ObjectMeta{}, nil, err
	}
	key, err := csekKeyFor(&model.NormalizedRequest{AccountID: project, Params: srcParams}, meta)
	if err != nil {
		return gcs.ObjectMeta{}, nil, err
	}
	rc, err := p.openPlaintext(ctx, project, meta, blobKey(bucket, object, meta.Generation), key)
	if err != nil {
		return gcs.ObjectMeta{}, nil, err
	}
	return meta, rc, nil
}

// multiReadCloser concatenates readers, closing each as it is exhausted (and
// any remaining ones on Close), so a compose releases a source's blob stream as
// soon as its bytes have been written.
type multiReadCloser struct {
	readers []io.ReadCloser
}

func (m *multiReadCloser) Read(p []byte) (int, error) {
	for len(m.readers) > 0 {
		n, err := m.readers[0].Read(p)
		if n > 0 {
			if err == io.EOF {
				m.readers[0].Close()
				m.readers = m.readers[1:]
			}
			return n, nil
		}
		if err == io.EOF {
			m.readers[0].Close()
			m.readers = m.readers[1:]
			continue
		}
		if err != nil {
			return 0, err
		}
	}
	return 0, io.EOF
}

func (m *multiReadCloser) Close() error {
	var firstErr error
	for _, rc := range m.readers {
		if err := rc.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	m.readers = nil
	return firstErr
}
