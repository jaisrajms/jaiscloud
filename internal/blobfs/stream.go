package blobfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
)

// Sizer is an optional BlobStore capability: it reports a blob's length
// without reading its bytes. Both built-in stores implement it; BlobSize falls
// back to reading the blob for a store that does not.
type Sizer interface {
	Size(ctx context.Context, bucket, key string) (int64, error)
}

// ErrBlobNotFound is returned by Size when the blob does not exist.
var ErrBlobNotFound = errors.New("blob not found")

// BlobSize returns the length of bucket/key. It uses the store's Sizer when
// available and otherwise counts the bytes of a full stream.
func BlobSize(ctx context.Context, s BlobStore, bucket, key string) (int64, error) {
	if sz, ok := s.(Sizer); ok {
		return sz.Size(ctx, bucket, key)
	}
	rc, err := s.GetStream(ctx, bucket, key, 0, -1)
	if err != nil {
		return 0, fmt.Errorf("%w: %s/%s", ErrBlobNotFound, bucket, key)
	}
	defer rc.Close()
	return io.Copy(io.Discard, rc)
}

// PutStreamHashed streams r into bucket/key and feeds every byte written to
// each of hs (hash.Hash values, or any io.Writer that never fails), so a provider computes its checksums in the same pass as the
// write. It returns the number of bytes stored. When the write fails the store
// leaves nothing at bucket/key (LocalFSBlobStore writes to a temp file and
// renames on success; MemoryBlobStore stores only after a full read).
//
// The hash encodings (hex ETag, base64 MD5/CRC32C) are wire formats and stay
// in each cloud's provider; this helper only drives the hashers.
func PutStreamHashed(ctx context.Context, s BlobStore, bucket, key string, r io.Reader, hs ...io.Writer) (int64, error) {
	if len(hs) > 0 {
		r = io.TeeReader(r, io.MultiWriter(hs...))
	}
	return s.PutStream(ctx, bucket, key, r)
}

// CopyStream copies srcBucket/srcKey to dstBucket/dstKey through hs without
// holding the blob in memory (with LocalFSBlobStore). It returns the number of
// bytes copied.
func CopyStream(ctx context.Context, s BlobStore, srcBucket, srcKey, dstBucket, dstKey string, hs ...io.Writer) (int64, error) {
	rc, err := s.GetStream(ctx, srcBucket, srcKey, 0, -1)
	if err != nil {
		return 0, err
	}
	defer rc.Close()
	return PutStreamHashed(ctx, s, dstBucket, dstKey, rc, hs...)
}

// OpenConcat returns one reader over the blobs bucket/keys[0], keys[1], … in
// order. Each blob is opened lazily when the previous one is exhausted, so at
// most one is open at a time. Close closes the blob currently open.
func OpenConcat(ctx context.Context, s BlobStore, bucket string, keys []string) io.ReadCloser {
	return &concatReader{ctx: ctx, blobs: s, bucket: bucket, keys: keys}
}

type concatReader struct {
	ctx     context.Context
	blobs   BlobStore
	bucket  string
	keys    []string
	idx     int
	current io.ReadCloser
}

func (c *concatReader) Read(p []byte) (int, error) {
	for {
		if c.current == nil {
			if c.idx >= len(c.keys) {
				return 0, io.EOF
			}
			key := c.keys[c.idx]
			c.idx++
			rc, err := c.blobs.GetStream(c.ctx, c.bucket, key, 0, -1)
			if err != nil {
				return 0, err
			}
			c.current = rc
		}
		n, err := c.current.Read(p)
		if err == io.EOF {
			c.current.Close()
			c.current = nil
			if n > 0 {
				return n, nil
			}
			continue
		}
		return n, err
	}
}

func (c *concatReader) Close() error {
	if c.current != nil {
		err := c.current.Close()
		c.current = nil
		return err
	}
	return nil
}

// Size implements Sizer.
func (s *MemoryBlobStore) Size(_ context.Context, bucket, key string) (int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, ok := s.data[blobKey(bucket, key)]
	if !ok {
		return 0, fmt.Errorf("%w: %s/%s", ErrBlobNotFound, bucket, key)
	}
	return int64(len(b)), nil
}

// Size implements Sizer with a stat of the blob's file.
func (s *LocalFSBlobStore) Size(_ context.Context, bucket, key string) (int64, error) {
	s.mu.RLock()
	p := s.resolveRead(s.path(bucket, key))
	info, err := os.Stat(p)
	s.mu.RUnlock()
	if err != nil {
		if os.IsNotExist(err) {
			return 0, fmt.Errorf("%w: %s/%s", ErrBlobNotFound, bucket, key)
		}
		return 0, err
	}
	if info.IsDir() {
		return 0, fmt.Errorf("%w: %s/%s", ErrBlobNotFound, bucket, key)
	}
	return info.Size(), nil
}
