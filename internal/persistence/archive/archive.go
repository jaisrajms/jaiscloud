// Package archive reads and writes the JaisCloud snapshot archive (format 5):
// a zstd-compressed tar that is produced and consumed in a single pass with
// constant memory.
//
// Entry order:
//
//	manifest.json                        identity of the exporting instance
//	tables/<store>/_sequences.json       PostgreSQL sequence positions
//	tables/<store>/<table>/columns.json  column list of the rows that follow
//	tables/<store>/<table>/NNNNNN.ndjson rows, one JSON object per line
//	stores/<name>.json                   state of stores that are not table backed
//	blobs/<path>                         object payloads
//	dataplanes/<component>/<path>        data-plane captures
//	trailer.json                         entry count and digest; always last
//
// The trailer carries one SHA-256 running over every preceding entry's name,
// size and content, so verification costs no memory per entry. A transfer that
// is cut short has no trailer and is rejected.
package archive

import (
	"archive/tar"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"time"

	"github.com/klauspost/compress/zstd"
)

const (
	ManifestName = "manifest.json"
	TrailerName  = "trailer.json"

	// ContentType is the media type of an archive on the wire.
	ContentType = "application/zstd"

	// maxSmallEntry bounds the manifest and trailer.
	maxSmallEntry = 64 << 10
	// windowSize keeps both encoder and decoder buffers small.
	windowSize = 1 << 20
	// maxDecoderWindow rejects archives that would force a large allocation.
	maxDecoderWindow = 8 << 20
)

var (
	// ErrNotArchive means the input is not a snapshot archive.
	ErrNotArchive = errors.New("not a JaisCloud snapshot archive")
	// ErrCorrupt means the archive is truncated or fails verification.
	ErrCorrupt = errors.New("snapshot archive is corrupt or truncated")
	// ErrTooLarge means the decompressed archive exceeds the configured limit.
	ErrTooLarge = errors.New("snapshot archive exceeds the size limit")
)

// Manifest is the first entry of every archive.
type Manifest struct {
	Format     int       `json:"format"`
	Cloud      string    `json:"cloud,omitempty"`
	InstanceID string    `json:"instance_id,omitempty"`
	Region     string    `json:"region,omitempty"`
	AccountID  string    `json:"account_id,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
	// Scope is empty for a full snapshot, or names a partial one.
	Scope          string `json:"scope,omitempty"`
	KEKFingerprint string `json:"kek_fingerprint,omitempty"`
}

type trailer struct {
	Entries int64  `json:"entries"`
	SHA256  string `json:"sha256"`
}

type digest struct {
	h       hash.Hash
	entries int64
}

func newDigest() digest { return digest{h: sha256.New()} }

func (d *digest) entry(name string, size int64) {
	d.entries++
	fmt.Fprintf(d.h, "%q %d\n", name, size)
}

func (d *digest) sum() trailer {
	return trailer{Entries: d.entries, SHA256: fmt.Sprintf("%x", d.h.Sum(nil))}
}

// Writer produces an archive. It satisfies snapshottypes.TarWriter, so stores
// and data planes can append entries directly.
type Writer struct {
	zw *zstd.Encoder
	tw *tar.Writer
	d  digest
}

// NewWriter starts an archive on w and writes the manifest.
func NewWriter(w io.Writer, m Manifest) (*Writer, error) {
	zw, err := zstd.NewWriter(w,
		zstd.WithEncoderConcurrency(1),
		zstd.WithWindowSize(windowSize),
		zstd.WithLowerEncoderMem(true))
	if err != nil {
		return nil, fmt.Errorf("archive: new encoder: %w", err)
	}
	aw := &Writer{zw: zw, tw: tar.NewWriter(zw), d: newDigest()}
	data, err := json.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("archive: marshal manifest: %w", err)
	}
	if err := aw.WriteBytes(ManifestName, data); err != nil {
		return nil, err
	}
	return aw, nil
}

// WriteHeader starts the next entry. Exactly hdr.Size bytes must follow.
func (w *Writer) WriteHeader(hdr *tar.Header) error {
	if err := w.tw.WriteHeader(hdr); err != nil {
		return err
	}
	w.d.entry(hdr.Name, hdr.Size)
	return nil
}

// Write appends content to the current entry.
func (w *Writer) Write(p []byte) (int, error) {
	n, err := w.tw.Write(p)
	w.d.h.Write(p[:n])
	return n, err
}

// WriteBytes writes a whole entry from memory.
func (w *Writer) WriteBytes(name string, data []byte) error {
	hdr := &tar.Header{Name: name, Typeflag: tar.TypeReg, Size: int64(len(data)), Mode: 0o600}
	if err := w.WriteHeader(hdr); err != nil {
		return fmt.Errorf("archive: header %s: %w", name, err)
	}
	if _, err := w.Write(data); err != nil {
		return fmt.Errorf("archive: write %s: %w", name, err)
	}
	return nil
}

// Close writes the trailer and flushes the stream. An archive that is not
// closed is rejected by the reader, so callers simply skip Close on failure.
func (w *Writer) Close() error {
	data, err := json.Marshal(w.d.sum())
	if err != nil {
		return fmt.Errorf("archive: marshal trailer: %w", err)
	}
	hdr := &tar.Header{Name: TrailerName, Typeflag: tar.TypeReg, Size: int64(len(data)), Mode: 0o600}
	if err := w.tw.WriteHeader(hdr); err != nil {
		return fmt.Errorf("archive: trailer header: %w", err)
	}
	if _, err := w.tw.Write(data); err != nil {
		return fmt.Errorf("archive: trailer: %w", err)
	}
	if err := w.tw.Close(); err != nil {
		return fmt.Errorf("archive: close tar: %w", err)
	}
	if err := w.zw.Close(); err != nil {
		return fmt.Errorf("archive: close encoder: %w", err)
	}
	return nil
}

type limitReader struct {
	r    io.Reader
	left int64
}

func (l *limitReader) Read(p []byte) (int, error) {
	if l.left < 0 {
		return 0, ErrTooLarge
	}
	n, err := l.r.Read(p)
	l.left -= int64(n)
	if l.left < 0 {
		return n, ErrTooLarge
	}
	return n, err
}

// Reader consumes an archive entry by entry.
type Reader struct {
	Manifest Manifest

	zr   *zstd.Decoder
	in   io.Reader
	tr   *tar.Reader
	d    digest
	done bool
}

// NewReader opens an archive and reads its manifest. maxBytes bounds the
// decompressed size; zero or less means no limit.
func NewReader(r io.Reader, maxBytes int64) (*Reader, error) {
	zr, err := zstd.NewReader(r,
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderLowmem(true),
		zstd.WithDecoderMaxWindow(maxDecoderWindow))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrNotArchive, err)
	}
	var in io.Reader = zr
	if maxBytes > 0 {
		in = &limitReader{r: zr, left: maxBytes}
	}
	ar := &Reader{zr: zr, in: in, tr: tar.NewReader(in), d: newDigest()}
	name, size, err := ar.Next()
	if err != nil || name != ManifestName || size > maxSmallEntry {
		zr.Close()
		if errors.Is(err, ErrTooLarge) {
			return nil, err
		}
		return nil, ErrNotArchive
	}
	data, err := io.ReadAll(ar)
	if err != nil {
		zr.Close()
		return nil, fmt.Errorf("%w: manifest: %w", ErrCorrupt, err)
	}
	if err := json.Unmarshal(data, &ar.Manifest); err != nil {
		zr.Close()
		return nil, fmt.Errorf("%w: manifest: %w", ErrNotArchive, err)
	}
	return ar, nil
}

// Next advances to the following entry. It returns io.EOF only after the
// trailer has been verified and the compressed stream fully consumed.
func (r *Reader) Next() (string, int64, error) {
	if r.done {
		return "", 0, io.EOF
	}
	// Fold any unread content into the digest before moving on.
	if _, err := io.Copy(io.Discard, r); err != nil {
		return "", 0, err
	}
	hdr, err := r.tr.Next()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return "", 0, fmt.Errorf("%w: no trailer", ErrCorrupt)
		}
		return "", 0, wrapRead(err)
	}
	if hdr.Typeflag != tar.TypeReg {
		return "", 0, fmt.Errorf("%w: unexpected entry type for %q", ErrCorrupt, hdr.Name)
	}
	if hdr.Name != TrailerName {
		r.d.entry(hdr.Name, hdr.Size)
		return hdr.Name, hdr.Size, nil
	}
	if err := r.verify(hdr.Size); err != nil {
		return "", 0, err
	}
	r.done = true
	return "", 0, io.EOF
}

func (r *Reader) verify(size int64) error {
	if size > maxSmallEntry {
		return fmt.Errorf("%w: oversized trailer", ErrCorrupt)
	}
	data, err := io.ReadAll(r.tr)
	if err != nil {
		return wrapRead(err)
	}
	var got trailer
	if err := json.Unmarshal(data, &got); err != nil {
		return fmt.Errorf("%w: trailer: %w", ErrCorrupt, err)
	}
	if got != r.d.sum() {
		return fmt.Errorf("%w: digest mismatch", ErrCorrupt)
	}
	if _, err := r.tr.Next(); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: data after trailer", ErrCorrupt)
	}
	// Drain to the end of the compressed stream so the frame checksum is checked.
	if _, err := io.Copy(io.Discard, r.in); err != nil {
		return wrapRead(err)
	}
	return nil
}

// Read reads the current entry's content.
func (r *Reader) Read(p []byte) (int, error) {
	n, err := r.tr.Read(p)
	r.d.h.Write(p[:n])
	if err != nil && !errors.Is(err, io.EOF) {
		err = wrapRead(err)
	}
	return n, err
}

// Close releases decoder resources.
func (r *Reader) Close() { r.zr.Close() }

func wrapRead(err error) error {
	if errors.Is(err, ErrTooLarge) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrCorrupt, err)
}
