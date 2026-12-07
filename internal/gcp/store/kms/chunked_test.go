package kms

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

// encryptChunked is the write half used by the tests.
func encryptChunked(t *testing.T, key, pt []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w, err := NewChunkEncryptWriter(&buf, key)
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}
	if _, err := w.Write(pt); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	return buf.Bytes()
}

func TestChunkedRoundTrip(t *testing.T) {
	key, _ := Generate32()
	sizes := []int{0, 1, DefaultChunkSize - 1, DefaultChunkSize, DefaultChunkSize + 1, 3*DefaultChunkSize + 7}
	for _, size := range sizes {
		pt := bytes.Repeat([]byte("jaiscloud"), size/9+1)[:size]
		blob := encryptChunked(t, key, pt)
		if !IsChunkedBlob(blob) {
			t.Fatalf("size %d: blob is not marked chunked", size)
		}
		r, err := NewChunkDecryptReader(bytes.NewReader(blob), key)
		if err != nil {
			t.Fatalf("size %d: new reader: %v", size, err)
		}
		got, err := io.ReadAll(r)
		if err != nil {
			t.Fatalf("size %d: read: %v", size, err)
		}
		if !bytes.Equal(got, pt) {
			t.Fatalf("size %d: round-trip mismatch (got %d bytes)", size, len(got))
		}
	}
}

func TestChunkedMagicDistinguishesLegacy(t *testing.T) {
	key, _ := Generate32()
	legacy, err := EncryptData(key, []byte("legacy blob"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if IsChunkedBlob(legacy) {
		t.Fatal("a legacy whole-object blob must not be classified as chunked")
	}
	if !IsChunkedBlob(encryptChunked(t, key, []byte("x"))) {
		t.Fatal("chunked blob not detected")
	}
}

func TestChunkedDetectsTruncation(t *testing.T) {
	key, _ := Generate32()
	pt := bytes.Repeat([]byte("t"), 2*DefaultChunkSize+3)
	blob := encryptChunked(t, key, pt)

	// Drop the final record entirely: only header + two full records remain.
	finalOffset := ChunkedHeaderLen + int64(2*(1+DefaultChunkSize+gcmTagLen))
	truncated := blob[:finalOffset]
	r, err := NewChunkDecryptReader(bytes.NewReader(truncated), key)
	if err != nil {
		t.Fatalf("new reader: %v", err)
	}
	if _, err := io.ReadAll(r); !errors.Is(err, ErrChunkedTruncated) {
		t.Fatalf("missing final record error = %v, want ErrChunkedTruncated", err)
	}

	// Chop one byte off the final record: authentication must fail.
	short := blob[:len(blob)-1]
	r, err = NewChunkDecryptReader(bytes.NewReader(short), key)
	if err != nil {
		t.Fatalf("new reader: %v", err)
	}
	if _, err := io.ReadAll(r); !errors.Is(err, ErrChunkedCorrupt) {
		t.Fatalf("short final record error = %v, want ErrChunkedCorrupt", err)
	}
}

func TestChunkedDetectsTampering(t *testing.T) {
	key, _ := Generate32()
	blob := encryptChunked(t, key, bytes.Repeat([]byte("t"), DefaultChunkSize+10))

	// Flip a ciphertext byte in the first record.
	blob[ChunkedHeaderLen+5] ^= 0xff
	r, err := NewChunkDecryptReader(bytes.NewReader(blob), key)
	if err != nil {
		t.Fatalf("new reader: %v", err)
	}
	if _, err := io.ReadAll(r); !errors.Is(err, ErrChunkedCorrupt) {
		t.Fatalf("tampered record error = %v, want ErrChunkedCorrupt", err)
	}

	// A bad magic/version/chunk size is rejected up front.
	if _, err := ParseChunkedHeader([]byte("nope")); !errors.Is(err, ErrChunkedCorrupt) {
		t.Fatalf("short header error = %v", err)
	}
	bad := encryptChunked(t, key, []byte("x"))
	bad[8] = 9
	if _, err := NewChunkDecryptReader(bytes.NewReader(bad), key); !errors.Is(err, ErrChunkedCorrupt) {
		t.Fatalf("bad version error = %v", err)
	}
	zeroChunk := encryptChunked(t, key, []byte("x"))
	zeroChunk[9], zeroChunk[10], zeroChunk[11], zeroChunk[12] = 0, 0, 0, 0
	if _, err := NewChunkDecryptReader(bytes.NewReader(zeroChunk), key); !errors.Is(err, ErrChunkedCorrupt) {
		t.Fatalf("zero chunk size error = %v", err)
	}
}

func TestChunkedRecordOffsetAndRangeRead(t *testing.T) {
	key, _ := Generate32()
	pt := bytes.Repeat([]byte("0123456789"), (3*DefaultChunkSize)/10+1)[:3*DefaultChunkSize]
	blob := encryptChunked(t, key, pt)

	h, err := ParseChunkedHeader(blob[:ChunkedHeaderLen])
	if err != nil {
		t.Fatalf("parse header: %v", err)
	}
	want := int64(ChunkedHeaderLen + 2*(1+DefaultChunkSize+gcmTagLen))
	if got := h.RecordOffset(2); got != want {
		t.Fatalf("RecordOffset(2) = %d, want %d", got, want)
	}

	// Start 5 bytes into record 2 and read to the end of record 2.
	start := int64(2*DefaultChunkSize + 5)
	idx, skip := h.ChunkOf(start)
	if idx != 2 || skip != 5 {
		t.Fatalf("ChunkOf(%d) = %d,%d, want 2,5", start, idx, skip)
	}
	r, err := NewChunkDecryptReaderAt(bytes.NewReader(blob[h.RecordOffset(idx):]), key, h, idx, skip)
	if err != nil {
		t.Fatalf("range reader: %v", err)
	}
	got, err := io.ReadAll(io.LimitReader(r, 1000))
	if err != nil {
		t.Fatalf("range read: %v", err)
	}
	if !bytes.Equal(got, pt[start:start+1000]) {
		t.Fatalf("range read mismatch")
	}

	// The last record is short; a range starting in it must not run past EOF.
	lastStart := int64(len(pt) - 10)
	idx, skip = h.ChunkOf(lastStart)
	r, err = NewChunkDecryptReaderAt(bytes.NewReader(blob[h.RecordOffset(idx):]), key, h, idx, skip)
	if err != nil {
		t.Fatalf("last range reader: %v", err)
	}
	got, err = io.ReadAll(r)
	if err != nil {
		t.Fatalf("last range read: %v", err)
	}
	if !bytes.Equal(got, pt[lastStart:]) {
		t.Fatalf("last range mismatch: got %d bytes, want %d", len(got), len(pt[lastStart:]))
	}
}

func TestChunkEncryptWriterClosed(t *testing.T) {
	key, _ := Generate32()
	var buf bytes.Buffer
	w, err := NewChunkEncryptWriter(&buf, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
	if _, err := w.Write([]byte("after close")); err == nil {
		t.Fatal("expected a write after close to fail")
	}
	// The empty final record still reads back as an empty object.
	r, err := NewChunkDecryptReader(bytes.NewReader(buf.Bytes()), key)
	if err != nil {
		t.Fatalf("new reader: %v", err)
	}
	if got, err := io.ReadAll(r); err != nil || len(got) != 0 {
		t.Fatalf("empty object = %q, %v", got, err)
	}
}
