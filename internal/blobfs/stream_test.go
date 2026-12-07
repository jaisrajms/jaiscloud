package blobfs

import (
	"bytes"
	"context"
	"crypto/md5"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"testing"
	"testing/iotest"
)

// stores returns a fresh MemoryBlobStore and LocalFSBlobStore so every helper
// is exercised against both implementations.
func stores(t *testing.T) map[string]BlobStore {
	t.Helper()
	fs, err := NewLocalFSBlobStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return map[string]BlobStore{"memory": NewMemoryBlobStore(), "localfs": fs}
}

func payload(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*7 + i/251)
	}
	return b
}

func TestPutStreamHashed(t *testing.T) {
	ctx := context.Background()
	for name, s := range stores(t) {
		for _, n := range []int{0, 1, 70_000, 3 << 20} {
			data := payload(n)
			md5h, crch := md5.New(), crc32.New(crc32.MakeTable(crc32.Castagnoli))
			got, err := PutStreamHashed(ctx, s, "b", "k", bytes.NewReader(data), md5h, crch)
			if err != nil {
				t.Fatalf("%s/%d: %v", name, n, err)
			}
			if got != int64(n) {
				t.Fatalf("%s/%d: wrote %d", name, n, got)
			}
			wantMD5 := md5.Sum(data)
			if !bytes.Equal(md5h.Sum(nil), wantMD5[:]) {
				t.Fatalf("%s/%d: md5 mismatch", name, n)
			}
			if crch.Sum32() != crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli)) {
				t.Fatalf("%s/%d: crc32c mismatch", name, n)
			}
			stored, err := s.Get(ctx, "b", "k")
			if err != nil || !bytes.Equal(stored, data) {
				t.Fatalf("%s/%d: stored bytes differ (err=%v)", name, n, err)
			}
		}
	}
}

func TestPutStreamHashedReaderErrorLeavesNothing(t *testing.T) {
	ctx := context.Background()
	for name, s := range stores(t) {
		r := io.MultiReader(bytes.NewReader(payload(1000)), iotest.ErrReader(errors.New("boom")))
		if _, err := PutStreamHashed(ctx, s, "b", "fail", r); err == nil {
			t.Fatalf("%s: want error", name)
		}
		if _, err := s.Get(ctx, "b", "fail"); err == nil {
			t.Fatalf("%s: failed write left a blob", name)
		}
	}
}

func TestCopyStream(t *testing.T) {
	ctx := context.Background()
	for name, s := range stores(t) {
		data := payload(200_000)
		if err := s.Put(ctx, "src", "a", data); err != nil {
			t.Fatal(err)
		}
		md5h := md5.New()
		n, err := CopyStream(ctx, s, "src", "a", "dst", "b", md5h)
		if err != nil || n != int64(len(data)) {
			t.Fatalf("%s: n=%d err=%v", name, n, err)
		}
		got, _ := s.Get(ctx, "dst", "b")
		if !bytes.Equal(got, data) {
			t.Fatalf("%s: copy differs", name)
		}
		want := md5.Sum(data)
		if !bytes.Equal(md5h.Sum(nil), want[:]) {
			t.Fatalf("%s: md5 mismatch", name)
		}
		if _, err := CopyStream(ctx, s, "src", "missing", "dst", "c"); err == nil {
			t.Fatalf("%s: copy of a missing blob succeeded", name)
		}
	}
}

func TestOpenConcat(t *testing.T) {
	ctx := context.Background()
	for name, s := range stores(t) {
		parts := [][]byte{payload(10), nil, payload(100_000), payload(1)}
		var want []byte
		keys := make([]string, len(parts))
		for i, p := range parts {
			keys[i] = string(rune('a' + i))
			if err := s.Put(ctx, "b", keys[i], p); err != nil {
				t.Fatal(err)
			}
			want = append(want, p...)
		}
		rc := OpenConcat(ctx, s, "b", keys)
		got, err := io.ReadAll(rc)
		rc.Close()
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("%s: concat differs (err=%v)", name, err)
		}

		empty := OpenConcat(ctx, s, "b", nil)
		if got, err := io.ReadAll(empty); err != nil || len(got) != 0 {
			t.Fatalf("%s: empty concat: %v %d", name, err, len(got))
		}

		missing := OpenConcat(ctx, s, "b", []string{"a", "nope"})
		if _, err := io.ReadAll(missing); err == nil {
			t.Fatalf("%s: concat with a missing key succeeded", name)
		}
		missing.Close()
	}
}

func TestSizeAndBlobSize(t *testing.T) {
	ctx := context.Background()
	for name, s := range stores(t) {
		if err := s.Put(ctx, "b", "dir/k", payload(1234)); err != nil {
			t.Fatal(err)
		}
		n, err := BlobSize(ctx, s, "b", "dir/k")
		if err != nil || n != 1234 {
			t.Fatalf("%s: size=%d err=%v", name, n, err)
		}
		if _, err := BlobSize(ctx, s, "b", "absent"); !errors.Is(err, ErrBlobNotFound) {
			t.Fatalf("%s: absent blob: %v", name, err)
		}
		if _, err := BlobSize(ctx, s, "b", "dir"); !errors.Is(err, ErrBlobNotFound) {
			t.Fatalf("%s: directory reported as blob: %v", name, err)
		}
	}
	// The fallback path (a store without Sizer) counts the stream.
	n, err := BlobSize(ctx, noSizer{NewMemoryBlobStore()}, "b", "absent")
	if !errors.Is(err, ErrBlobNotFound) || n != 0 {
		t.Fatalf("fallback absent: %d %v", n, err)
	}
	m := NewMemoryBlobStore()
	_ = m.Put(ctx, "b", "k", payload(99))
	if n, err := BlobSize(ctx, noSizer{m}, "b", "k"); err != nil || n != 99 {
		t.Fatalf("fallback size: %d %v", n, err)
	}
}

// noSizer hides the Sizer implementation of the wrapped store.
type noSizer struct{ BlobStore }

func TestSpoolInMemoryAndSpill(t *testing.T) {
	md5h := md5.New()
	s := NewSpool("jaiscloud-test-spool-*", 1024, md5h)
	defer s.Close()
	small := payload(500)
	if _, err := s.Write(small); err != nil {
		t.Fatal(err)
	}
	if s.Spilled() || s.Path() != "" {
		t.Fatal("spilled below threshold")
	}
	rest := payload(5000)
	if n, err := s.ReadFrom(bytes.NewReader(rest)); err != nil || n != int64(len(rest)) {
		t.Fatalf("ReadFrom: %d %v", n, err)
	}
	if !s.Spilled() || s.Path() == "" {
		t.Fatal("did not spill past threshold")
	}
	want := append(append([]byte{}, small...), rest...)
	if s.Size() != int64(len(want)) {
		t.Fatalf("size %d", s.Size())
	}
	got, err := io.ReadAll(s.Reader())
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("reader differs: %v", err)
	}
	// A second reader is independent of the first.
	got2, _ := io.ReadAll(s.Reader())
	if !bytes.Equal(got2, want) {
		t.Fatal("second reader differs")
	}
	ra, size := s.ReaderAt()
	tail := make([]byte, 10)
	if _, err := ra.ReadAt(tail, size-10); err != nil || !bytes.Equal(tail, want[len(want)-10:]) {
		t.Fatalf("ReaderAt tail: %v", err)
	}
	sum := md5.Sum(want)
	if !bytes.Equal(md5h.Sum(nil), sum[:]) {
		t.Fatal("hash mismatch")
	}
	path := s.Path()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("temp file not removed: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
	if _, err := s.Write([]byte("x")); err == nil {
		t.Fatal("write after close succeeded")
	}
}

func TestSpoolReadFromError(t *testing.T) {
	s := NewSpool("jaiscloud-test-spool-*", 0)
	defer s.Close()
	r := io.MultiReader(bytes.NewReader(payload(100)), iotest.ErrReader(errors.New("boom")))
	n, err := s.ReadFrom(r)
	if err == nil || n != 100 {
		t.Fatalf("ReadFrom: %d %v", n, err)
	}
}
