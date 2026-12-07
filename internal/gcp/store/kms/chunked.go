package kms

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// Chunked object-blob format.
//
// Whole-object AES-GCM (EncryptData / DecryptData) cannot stream: no plaintext
// byte can be released until the single tag over the whole ciphertext verifies,
// so a read or write must hold the object. The chunked format authenticates and
// releases fixed-size records, so memory is one record instead of one object
// and a range read decrypts only the records it overlaps.
//
// Layout:
//
//	header  magic(8) | version(1) | chunkSize(4, BE) | noncePrefix(8)   = 21
//	record  flag(1) | ciphertext | tag(16)
//
// flag is 0 for the final record and 1 for a non-final one, so a stream that
// ends without a final record is detected as truncated rather than silently
// short. Every record before the final one carries exactly chunkSize plaintext
// bytes (ciphertext chunkSize+16), which is what lets RecordOffset seek to a
// record without decrypting the ones before it.
//
// The nonce is noncePrefix||index (never reused because each object has its own
// DEK, and noncePrefix is fresh per write), and the associated data binds the
// record index and the final flag, so records cannot be reordered or promoted
// from non-final to final.
const (
	// DefaultChunkSize is the plaintext bytes per record (1 MiB).
	DefaultChunkSize = 1 << 20
	// maxChunkSize bounds a header's chunk size so a corrupt blob cannot make a
	// reader allocate without limit.
	maxChunkSize = 64 << 20

	// ChunkedHeaderLen is the fixed header size in bytes.
	ChunkedHeaderLen = 8 + 1 + 4 + 8

	chunkFormatVersion = 1
	recordFlagFinal    = 0x00
	recordFlagMore     = 0x01
)

// chunkMagic marks a blob as a chunked-formatted object. A legacy whole-object
// blob starts with its 12-byte random IV, so the chance of a false match is
// 2^-64.
var chunkMagic = [8]byte{'J', 'C', 'G', 'S', 'C', 'A', 'E', '1'}

// Errors a caller can test with errors.Is. Authentication failures and invalid
// headers are reported as ErrChunkedCorrupt; a stream that ends before its final
// record as ErrChunkedTruncated.
var (
	ErrChunkedTruncated = errors.New("kms: chunked blob is truncated")
	ErrChunkedCorrupt   = errors.New("kms: chunked blob is corrupt")
)

// ChunkedHeader is the parsed fixed header of a chunked blob.
type ChunkedHeader struct {
	Version     byte
	ChunkSize   int
	NoncePrefix [8]byte
}

// IsChunkedBlob reports whether head begins with the chunked-blob magic.
// A legacy whole-object blob does not.
func IsChunkedBlob(head []byte) bool {
	if len(head) < len(chunkMagic) {
		return false
	}
	for i := range chunkMagic {
		if head[i] != chunkMagic[i] {
			return false
		}
	}
	return true
}

// ParseChunkedHeader parses the fixed header from its first ChunkedHeaderLen
// bytes.
func ParseChunkedHeader(head []byte) (ChunkedHeader, error) {
	if len(head) < ChunkedHeaderLen {
		return ChunkedHeader{}, fmt.Errorf("%w: header shorter than %d bytes", ErrChunkedCorrupt, ChunkedHeaderLen)
	}
	if !IsChunkedBlob(head) {
		return ChunkedHeader{}, fmt.Errorf("%w: missing chunked magic", ErrChunkedCorrupt)
	}
	if v := head[8]; v != chunkFormatVersion {
		return ChunkedHeader{}, fmt.Errorf("%w: unsupported format version %d", ErrChunkedCorrupt, v)
	}
	size := binary.BigEndian.Uint32(head[9:13])
	if size == 0 || size > maxChunkSize {
		return ChunkedHeader{}, fmt.Errorf("%w: chunk size %d out of range", ErrChunkedCorrupt, size)
	}
	h := ChunkedHeader{Version: head[8], ChunkSize: int(size)}
	copy(h.NoncePrefix[:], head[13:ChunkedHeaderLen])
	return h, nil
}

// RecordOffset is the blob offset of record index, given that every earlier
// record is a full non-final one. It is how a range read seeks to the record
// containing its start offset without decrypting the prefix.
func (h ChunkedHeader) RecordOffset(index int64) int64 {
	return int64(ChunkedHeaderLen) + index*int64(1+h.ChunkSize+gcmTagLen)
}

// ChunkOf returns the record index and the byte offset inside that record's
// plaintext for a plaintext offset.
func (h ChunkedHeader) ChunkOf(offset int64) (index, skip int64) {
	if offset < 0 {
		offset = 0
	}
	index = offset / int64(h.ChunkSize)
	return index, offset - index*int64(h.ChunkSize)
}

func (h ChunkedHeader) encode() []byte {
	b := make([]byte, ChunkedHeaderLen)
	copy(b, chunkMagic[:])
	b[8] = chunkFormatVersion
	binary.BigEndian.PutUint32(b[9:13], uint32(h.ChunkSize))
	copy(b[13:ChunkedHeaderLen], h.NoncePrefix[:])
	return b
}

func (h ChunkedHeader) nonce(index uint32) []byte {
	var nonce [12]byte
	copy(nonce[:8], h.NoncePrefix[:])
	binary.BigEndian.PutUint32(nonce[8:], index)
	return nonce[:]
}

func recordAAD(index uint32, flag byte) []byte {
	var aad [5]byte
	binary.BigEndian.PutUint32(aad[:4], index)
	aad[4] = flag
	return aad[:]
}

// ChunkEncryptWriter encrypts a plaintext stream into the chunked format,
// buffering one record at a time. Close must be called to emit the final
// record; without it a reader sees the stream as truncated.
type ChunkEncryptWriter struct {
	w      io.Writer
	gcm    cipher.AEAD
	h      ChunkedHeader
	rec    []byte // flag byte followed by the record's plaintext window
	n      int    // plaintext bytes buffered in rec[1:]
	index  uint32
	err    error
	closed bool
}

// NewChunkEncryptWriter writes the blob header to w and returns a writer for
// the plaintext. key is a 32-byte AES key (the object's DEK, or a CSEK).
func NewChunkEncryptWriter(w io.Writer, key []byte) (*ChunkEncryptWriter, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	h := ChunkedHeader{Version: chunkFormatVersion, ChunkSize: DefaultChunkSize}
	if _, err := io.ReadFull(rand.Reader, h.NoncePrefix[:]); err != nil {
		return nil, err
	}
	if _, err := w.Write(h.encode()); err != nil {
		return nil, err
	}
	return &ChunkEncryptWriter{
		w:   w,
		gcm: gcm,
		h:   h,
		// One flag byte plus one full record window, with the tag's worth of
		// spare capacity so the seal happens in this same buffer.
		rec: make([]byte, 1+h.ChunkSize, 1+h.ChunkSize+gcmTagLen),
	}, nil
}

// Write buffers p and flushes full records to the underlying writer.
func (w *ChunkEncryptWriter) Write(p []byte) (int, error) {
	if w.err != nil {
		return 0, w.err
	}
	if w.closed {
		return 0, errors.New("kms: chunked writer is closed")
	}
	written := 0
	for len(p) > 0 {
		n := copy(w.rec[1+w.n:1+w.h.ChunkSize], p)
		w.n += n
		written += n
		p = p[n:]
		if w.n == w.h.ChunkSize {
			if err := w.flush(recordFlagMore); err != nil {
				return written, err
			}
		}
	}
	return written, nil
}

// Close emits the final record. It is safe to call once; the writer must not
// be used afterwards.
func (w *ChunkEncryptWriter) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	if w.err != nil {
		return w.err
	}
	return w.flush(recordFlagFinal)
}

func (w *ChunkEncryptWriter) flush(flag byte) error {
	if w.err != nil {
		return w.err
	}
	w.rec[0] = flag
	// Seal in place: the ciphertext replaces the buffered plaintext and the tag
	// lands in the spare capacity after it.
	sealed := w.gcm.Seal(w.rec[1:1], w.h.nonce(w.index), w.rec[1:1+w.n], recordAAD(w.index, flag))
	if _, err := w.w.Write(w.rec[:1+len(sealed)]); err != nil {
		w.err = err
		return err
	}
	w.index++
	w.n = 0
	return nil
}

// ChunkDecryptReader decrypts a chunked blob stream, holding at most one
// record's plaintext at a time. It is a plain io.Reader; the underlying blob
// stream's Close is the caller's.
type ChunkDecryptReader struct {
	r     io.Reader
	gcm   cipher.AEAD
	h     ChunkedHeader
	index uint32
	buf   []byte // current record's plaintext, or its unread remainder
	off   int
	skip  int64
	ct    []byte
	final bool
	err   error
}

// NewChunkDecryptReader reads and validates the header from r and returns a
// reader over the blob's plaintext.
func NewChunkDecryptReader(r io.Reader, key []byte) (*ChunkDecryptReader, error) {
	head := make([]byte, ChunkedHeaderLen)
	if _, err := io.ReadFull(r, head); err != nil {
		return nil, fmt.Errorf("%w: short header: %v", ErrChunkedCorrupt, err)
	}
	h, err := ParseChunkedHeader(head)
	if err != nil {
		return nil, err
	}
	return newChunkDecryptReader(r, key, h, 0, 0)
}

// NewChunkDecryptReaderAt continues a chunked blob at record startChunk, with r
// positioned at that record's first byte (see ChunkedHeader.RecordOffset) and
// skip plaintext bytes of that record to be discarded. It is how a range read
// decrypts only the records it overlaps; h comes from a previous
// ParseChunkedHeader.
func NewChunkDecryptReaderAt(r io.Reader, key []byte, h ChunkedHeader, startChunk int64, skip int64) (*ChunkDecryptReader, error) {
	if startChunk < 0 || skip < 0 || skip > int64(h.ChunkSize) {
		return nil, fmt.Errorf("%w: invalid chunk offset", ErrChunkedCorrupt)
	}
	return newChunkDecryptReader(r, key, h, uint32(startChunk), skip)
}

func newChunkDecryptReader(r io.Reader, key []byte, h ChunkedHeader, startChunk uint32, skip int64) (*ChunkDecryptReader, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &ChunkDecryptReader{
		r:     r,
		gcm:   gcm,
		h:     h,
		index: startChunk,
		skip:  skip,
		ct:    make([]byte, h.ChunkSize+gcmTagLen),
	}, nil
}

// Read returns the next plaintext bytes of the record stream.
func (d *ChunkDecryptReader) Read(p []byte) (int, error) {
	for {
		if d.off < len(d.buf) {
			n := copy(p, d.buf[d.off:])
			d.off += n
			return n, nil
		}
		if d.final {
			return 0, io.EOF
		}
		if d.err != nil {
			return 0, d.err
		}
		if err := d.next(); err != nil {
			d.err = err
			return 0, err
		}
	}
}

func (d *ChunkDecryptReader) next() error {
	var flag [1]byte
	if _, err := io.ReadFull(d.r, flag[:]); err != nil {
		if errors.Is(err, io.EOF) {
			return fmt.Errorf("%w: stream ended before a final record", ErrChunkedTruncated)
		}
		return err
	}
	ct := d.ct
	switch flag[0] {
	case recordFlagMore:
		if _, err := io.ReadFull(d.r, ct); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return fmt.Errorf("%w: short non-final record", ErrChunkedTruncated)
			}
			return err
		}
	case recordFlagFinal:
		n, err := io.ReadFull(d.r, ct)
		switch {
		case err == nil:
			ct = ct[:n]
		case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
			ct = ct[:n]
		default:
			return err
		}
		d.final = true
	default:
		return fmt.Errorf("%w: invalid record flag %#x", ErrChunkedCorrupt, flag[0])
	}
	if len(ct) < gcmTagLen {
		return fmt.Errorf("%w: record shorter than its tag", ErrChunkedCorrupt)
	}
	plain, err := d.gcm.Open(ct[:0], d.h.nonce(d.index), ct, recordAAD(d.index, flag[0]))
	if err != nil {
		return fmt.Errorf("%w: %v", ErrChunkedCorrupt, err)
	}
	d.index++
	d.buf = plain
	d.off = 0
	if d.skip > 0 {
		if d.skip >= int64(len(plain)) {
			d.skip -= int64(len(plain))
			d.buf = plain[:0]
			return nil
		}
		d.buf = plain[d.skip:]
		d.skip = 0
	}
	return nil
}
