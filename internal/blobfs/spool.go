package blobfs

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
)

// DefaultSpoolThreshold is the in-memory size past which a Spool moves its
// bytes to a temp file.
const DefaultSpoolThreshold = 4 << 20 // 4 MiB

// Spool is an append-only byte buffer that keeps small content in memory and
// spills to a temp file once it grows past a threshold. Every appended byte is
// also fed to the spool's hashers (hash.Hash values), so a caller that accumulates an upload has
// its checksums ready when the upload completes.
//
// A Spool is not safe for concurrent use; callers serialize access (the
// resumable-upload sessions hold their provider lock).
type Spool struct {
	prefix    string
	threshold int64
	hashers   []io.Writer
	buf       []byte
	file      *os.File
	size      int64
	closed    bool
}

// NewSpool returns an empty Spool. prefix names its temp file
// (os.CreateTemp pattern, e.g. "jaiscloud-gcp-resumable-*"); threshold <= 0
// uses DefaultSpoolThreshold.
func NewSpool(prefix string, threshold int64, hs ...io.Writer) *Spool {
	if threshold <= 0 {
		threshold = DefaultSpoolThreshold
	}
	return &Spool{prefix: prefix, threshold: threshold, hashers: hs}
}

// errSpoolClosed is returned by operations on a closed Spool.
var errSpoolClosed = errors.New("blobfs: spool closed")

// Write appends p.
func (s *Spool) Write(p []byte) (int, error) {
	if s.closed {
		return 0, errSpoolClosed
	}
	if s.file == nil && s.size+int64(len(p)) > s.threshold {
		if err := s.spill(); err != nil {
			return 0, err
		}
	}
	var n int
	var err error
	if s.file != nil {
		n, err = s.file.Write(p)
	} else {
		s.buf = append(s.buf, p...)
		n = len(p)
	}
	for _, h := range s.hashers {
		h.Write(p[:n])
	}
	s.size += int64(n)
	return n, err
}

// ReadFrom appends everything read from r, in bounded chunks, and returns the
// number of bytes appended.
func (s *Spool) ReadFrom(r io.Reader) (int64, error) {
	buf := make([]byte, 32<<10)
	var total int64
	for {
		n, rerr := r.Read(buf)
		if n > 0 {
			w, werr := s.Write(buf[:n])
			total += int64(w)
			if werr != nil {
				return total, werr
			}
		}
		if rerr == io.EOF {
			return total, nil
		}
		if rerr != nil {
			return total, rerr
		}
	}
}

// spill moves the in-memory bytes to a new temp file.
func (s *Spool) spill() error {
	f, err := os.CreateTemp("", s.prefix)
	if err != nil {
		return fmt.Errorf("blobfs: create spool file: %w", err)
	}
	if _, err := f.Write(s.buf); err != nil {
		f.Close()
		os.Remove(f.Name())
		return fmt.Errorf("blobfs: flush spool file: %w", err)
	}
	s.file = f
	s.buf = nil
	return nil
}

// Size returns the number of bytes appended.
func (s *Spool) Size() int64 { return s.size }

// Spilled reports whether the content is file-backed.
func (s *Spool) Spilled() bool { return s.file != nil }

// Path returns the temp file path, or "" while the content is in memory.
func (s *Spool) Path() string {
	if s.file == nil {
		return ""
	}
	return s.file.Name()
}

// Reader returns a reader over the content from its first byte. Each call
// returns an independent reader; appending while one is in use is not
// supported.
func (s *Spool) Reader() io.Reader {
	r, _ := s.ReaderAt()
	return io.NewSectionReader(r, 0, s.size)
}

// ReaderAt returns random access over the content and its size.
func (s *Spool) ReaderAt() (io.ReaderAt, int64) {
	if s.file == nil {
		return bytes.NewReader(s.buf), s.size
	}
	return s.file, s.size
}

// Close releases the buffer and removes the temp file. It is idempotent.
func (s *Spool) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true
	s.buf = nil
	if s.file == nil {
		return nil
	}
	name := s.file.Name()
	cerr := s.file.Close()
	rerr := os.Remove(name)
	s.file = nil
	if cerr != nil {
		return cerr
	}
	if rerr != nil && !os.IsNotExist(rerr) {
		return rerr
	}
	return nil
}
