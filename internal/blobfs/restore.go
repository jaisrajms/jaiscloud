package blobfs

import (
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"path"
	"path/filepath"
	"strings"

	"jaiscloud/internal/snapshottypes"
)

const (
	// importPrefix names the staging directory of an import. It lives inside
	// baseDir so that publishing is a rename on the same filesystem, even when
	// baseDir is itself a volume mount.
	importPrefix = ".jaiscloud_import-"

	copyBufferSize = 64 << 10
)

// writerOnly and readerOnly hide ReadFrom/WriteTo so io.CopyBuffer really uses
// the supplied buffer.
type writerOnly struct{ io.Writer }
type readerOnly struct{ io.Reader }

// cleanBlobPath validates a path taken from an archive.
func cleanBlobPath(rel string) (string, error) {
	clean := path.Clean(rel)
	if rel == "" || clean == "." || path.IsAbs(clean) || clean == ".." ||
		strings.HasPrefix(clean, "../") || strings.HasPrefix(clean, importPrefix) {
		return "", fmt.Errorf("blobfs: unsafe blob path %q", rel)
	}
	return clean, nil
}

type move struct{ from, to string }

// localRestore stages incoming blobs beside the live ones.
type localRestore struct {
	s       *LocalFSBlobStore
	dir     string
	staged  *LocalFSBlobStore // rooted at dir/new, for its key layout rules
	old     string
	journal []move
	buf     []byte
	nAside  int
}

// BeginRestore starts a staged replacement of the store's contents. Nothing is
// visible to readers until Publish.
func (s *LocalFSBlobStore) BeginRestore() (snapshottypes.BlobRestore, error) {
	if err := os.MkdirAll(s.baseDir, 0o755); err != nil {
		return nil, fmt.Errorf("blobfs: restore: %w", err)
	}
	dir, err := os.MkdirTemp(s.baseDir, importPrefix)
	if err != nil {
		return nil, fmt.Errorf("blobfs: restore staging: %w", err)
	}
	r := &localRestore{
		s:      s,
		dir:    dir,
		staged: &LocalFSBlobStore{baseDir: filepath.Join(dir, "new")},
		old:    filepath.Join(dir, "old"),
		buf:    make([]byte, copyBufferSize),
	}
	for _, d := range []string{r.staged.baseDir, r.old} {
		if err := os.Mkdir(d, 0o755); err != nil {
			os.RemoveAll(dir)
			return nil, fmt.Errorf("blobfs: restore staging: %w", err)
		}
	}
	return r, nil
}

// Put streams one blob into staging.
func (r *localRestore) Put(rel string, src io.Reader) error {
	// The archive may come from a memory store, which marks a trailing slash.
	clean, err := cleanBlobPath(strings.TrimSuffix(rel, slashMarker))
	if err != nil {
		return err
	}
	dst := filepath.Join(r.staged.baseDir, filepath.FromSlash(clean))
	if err := r.staged.ensureDir(filepath.Dir(dst)); err != nil {
		return fmt.Errorf("blobfs: restore %s: %w", rel, err)
	}
	target, err := r.staged.resolveWrite(dst)
	if err != nil {
		return fmt.Errorf("blobfs: restore %s: %w", rel, err)
	}
	f, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("blobfs: restore %s: %w", rel, err)
	}
	if _, err := io.CopyBuffer(writerOnly{f}, readerOnly{src}, r.buf); err != nil {
		f.Close()
		return fmt.Errorf("blobfs: restore %s: %w", rel, err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return fmt.Errorf("blobfs: restore %s: %w", rel, err)
	}
	return f.Close()
}

func (r *localRestore) rename(from, to string) error {
	if err := os.Rename(from, to); err != nil {
		return fmt.Errorf("blobfs: publish: %w", err)
	}
	r.journal = append(r.journal, move{from, to})
	return nil
}

func (r *localRestore) setAside(p string) error {
	r.nAside++
	return r.rename(p, filepath.Join(r.old, fmt.Sprint(r.nAside)))
}

// Publish makes the staged blobs live. With replace, existing blobs are set
// aside first; otherwise staged blobs are merged over them.
func (r *localRestore) Publish(replace bool) error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	if replace {
		entries, err := os.ReadDir(r.s.baseDir)
		if err != nil {
			return fmt.Errorf("blobfs: publish: %w", err)
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), importPrefix) {
				continue
			}
			if err := r.setAside(filepath.Join(r.s.baseDir, e.Name())); err != nil {
				return err
			}
		}
	}
	return r.merge(r.staged.baseDir, r.s.baseDir)
}

// merge moves the contents of from into to, renaming whole subtrees where
// possible so that the journal stays small.
func (r *localRestore) merge(from, to string) error {
	entries, err := os.ReadDir(from)
	if err != nil {
		return fmt.Errorf("blobfs: publish: %w", err)
	}
	for _, e := range entries {
		src, dst := filepath.Join(from, e.Name()), filepath.Join(to, e.Name())
		info, err := os.Lstat(dst)
		switch {
		case os.IsNotExist(err):
		case err != nil:
			return fmt.Errorf("blobfs: publish: %w", err)
		case info.IsDir() && e.IsDir():
			if err := r.merge(src, dst); err != nil {
				return err
			}
			continue
		default:
			if err := r.setAside(dst); err != nil {
				return err
			}
		}
		if err := r.rename(src, dst); err != nil {
			return err
		}
	}
	return nil
}

// Rollback undoes Publish and discards the staged blobs.
func (r *localRestore) Rollback() error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	for i := len(r.journal) - 1; i >= 0; i-- {
		if err := os.Rename(r.journal[i].to, r.journal[i].from); err != nil {
			// Keep the staging directory: it still holds the previous blobs.
			return fmt.Errorf("blobfs: rollback (previous blobs kept in %s): %w", r.dir, err)
		}
	}
	r.journal = nil
	return os.RemoveAll(r.dir)
}

// Finish discards the previous blobs after a successful import.
func (r *localRestore) Finish() {
	if err := os.RemoveAll(r.dir); err != nil {
		slog.Warn("blobfs: remove import staging", "dir", r.dir, "err", err)
	}
}

// recoverImport removes staging left by an interrupted import. If previous
// blobs were already set aside they are kept for manual recovery.
func recoverImport(dir string) {
	if entries, err := os.ReadDir(filepath.Join(dir, "old")); err == nil && len(entries) > 0 {
		slog.Warn("blobfs: an import was interrupted while replacing blobs; previous blobs kept", "dir", dir)
		return
	}
	_ = os.RemoveAll(dir)
}

// memoryRestore stages blobs for the in-memory store.
type memoryRestore struct {
	s       *MemoryBlobStore
	data    map[string][]byte
	dirObjs map[string]bool
	prev    map[string][]byte
}

// BeginRestore starts a staged replacement of the store's contents.
func (s *MemoryBlobStore) BeginRestore() (snapshottypes.BlobRestore, error) {
	return &memoryRestore{s: s, data: map[string][]byte{}, dirObjs: map[string]bool{}}, nil
}

// Put reads one blob into staging. Keys are kept exactly as named: in memory
// "a//b", "./c" and "d/../e" are distinct keys, not paths. It also accepts the
// on-disk dir-object layout, so archives from a disk-backed instance restore
// into memory.
func (r *memoryRestore) Put(rel string, src io.Reader) error {
	bucket, key, ok := strings.Cut(rel, "/")
	if !ok || bucket == "" || bucket == "." || bucket == ".." || key == "" {
		return fmt.Errorf("blobfs: unsafe blob path %q", rel)
	}
	if dir, found := strings.CutSuffix(key, "/"+dirObjFlag); found {
		r.dirObjs[blobKey(bucket, dir)] = true
		return nil
	}
	if dir, found := strings.CutSuffix(key, "/"+objMarker); found && r.dirObjs[blobKey(bucket, dir)] {
		key = dir
	}
	key = strings.TrimSuffix(key, slashMarker)
	data, err := io.ReadAll(src)
	if err != nil {
		return fmt.Errorf("blobfs: restore %s: %w", rel, err)
	}
	r.data[blobKey(bucket, key)] = data
	return nil
}

// Publish makes the staged blobs live.
func (r *memoryRestore) Publish(replace bool) error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	r.prev = r.s.data
	next := r.data
	if !replace {
		next = maps.Clone(r.prev)
		if next == nil {
			next = map[string][]byte{}
		}
		maps.Copy(next, r.data)
	}
	r.s.data = next
	return nil
}

// Rollback undoes Publish.
func (r *memoryRestore) Rollback() error {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	if r.prev != nil {
		r.s.data = r.prev
		r.prev = nil
	}
	return nil
}

// Finish releases the previous contents.
func (r *memoryRestore) Finish() { r.prev = nil }

var (
	_ snapshottypes.BlobStore = (*LocalFSBlobStore)(nil)
	_ snapshottypes.BlobStore = (*MemoryBlobStore)(nil)
)
