package storage

import (
	"context"
	"errors"
	"io"

	"jaiscloud/internal/gcp/store/gcs"
)

// AES-GCM framing the envelope path adds around each stored blob: a 12-byte IV
// in front of the ciphertext and a 16-byte tag after it. The plaintext size
// recorded in object metadata therefore implies a ciphertext size of
// size+gcmOverhead.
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

// readCiphertext reads an object generation's stored ciphertext into one buffer
// sized from the plaintext size in its metadata (plaintextSize+gcmOverhead),
// avoiding io.ReadAll's doubling growth. The buffer is owned by the caller and
// may be decrypted in place.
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

// loadPlaintext reads and decrypts one object generation to its plaintext.
//
// Concurrent non-CSEK reads of the same generation coalesce through
// singleflight: the first caller reads and decrypts, the others share its
// buffer. This is not a cache — once every waiter has the result the buffer is
// dropped and a later read re-reads — and the returned slice is shared and
// read-only: callers must not write to it (it is also the buffer the in-place
// decrypt produced) or hold it past their response.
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

// readPlaintext is the unshared half of loadPlaintext: one ciphertext read
// followed by an in-place decrypt. The ciphertext buffer becomes the plaintext.
func (p *Provider) readPlaintext(ctx context.Context, project string, meta gcs.ObjectMeta, id string, cseKey []byte) ([]byte, error) {
	ciphertext, err := p.readCiphertext(ctx, id, meta.Size)
	if err != nil {
		return nil, err
	}
	return p.decryptObjectWithKey(ctx, project, meta, ciphertext, cseKey)
}

// readStagedPlaintext reads an upload body into a buffer staged for in-place
// encryption: gcmIVLen bytes of headroom (where EncryptDataInPlace writes the
// IV) followed by the plaintext, with gcmTagLen bytes of spare capacity after
// it. hint is the expected body length (Content-Length) and behaves as in
// readSized; the staged upload paths always know it, and the unknown case reads
// plainly and stages a copy.
//
// The two results alias each other and the caller owns the buffer.
func readStagedPlaintext(r io.Reader, hint int64) (buf, plain []byte, err error) {
	if hint <= 0 {
		p, rerr := readSized(r, -1)
		if rerr != nil {
			return nil, nil, rerr
		}
		buf := make([]byte, gcmIVLen, gcmIVLen+len(p)+gcmTagLen)
		buf = append(buf, p...)
		return buf, buf[gcmIVLen:], nil
	}
	buf = make([]byte, gcmIVLen, gcmIVLen+int(hint)+gcmTagLen)
	buf = buf[:gcmIVLen+int(hint)]
	n, rerr := io.ReadFull(r, buf[gcmIVLen:])
	switch {
	case rerr == io.EOF || rerr == io.ErrUnexpectedEOF:
		buf = buf[:gcmIVLen+n]
		return buf, buf[gcmIVLen:], nil
	case rerr != nil:
		return nil, nil, rerr
	}
	// The body is longer than the hint (a request Content-Length that covers a
	// multipart envelope, or a stale length): append the remainder and restore
	// the tag headroom a reallocation may not leave behind.
	rest, rerr := io.ReadAll(r)
	if rerr != nil {
		return nil, nil, rerr
	}
	buf = append(buf, rest...)
	if cap(buf) < len(buf)+gcmTagLen {
		grown := make([]byte, len(buf), len(buf)+gcmTagLen)
		copy(grown, buf)
		buf = grown
	}
	return buf, buf[gcmIVLen:], nil
}
