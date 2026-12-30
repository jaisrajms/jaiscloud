package blobfs

import (
	"archive/tar"
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"jaiscloud/internal/snapshottypes"
)

// restoreFrom copies src's snapshot into dst through the staged restore.
func restoreFrom(t *testing.T, src, dst snapshottypes.BlobStore) {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	require.NoError(t, src.CreateSnapshot(context.Background(), tw, nil))
	require.NoError(t, tw.Close())
	restore, err := dst.BeginRestore()
	require.NoError(t, err)
	tr := tar.NewReader(&buf)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		require.NoError(t, restore.Put(hdr.Name[len("blobs/"):], tr))
	}
	require.NoError(t, restore.Publish(true))
	restore.Finish()
}

// In memory, keys are names rather than paths, so none of these may collide.
func TestMemoryRestoreKeepsKeysVerbatim(t *testing.T) {
	ctx := context.Background()
	src, dst := NewMemoryBlobStore(), NewMemoryBlobStore()
	keys := []string{"x//y", "x/y", "./z", "z", "w/../v", "v", "folder/", "folder", "../../etc/x", "/lead"}
	for _, key := range keys {
		require.NoError(t, src.Put(ctx, "b", key, []byte("content of "+key)))
	}
	restoreFrom(t, src, dst)
	for _, key := range keys {
		got, err := dst.Get(ctx, "b", key)
		require.NoErrorf(t, err, "%q", key)
		require.Equal(t, "content of "+key, string(got))
	}
}

// Only the top-level staging directory is internal; the same name further down
// is a key somebody chose.
func TestLocalStoreKeepsKeysNamedLikeStaging(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := NewLocalFSBlobStore(dir)
	require.NoError(t, err)
	key := "a/" + importPrefix + "mine/file"
	require.NoError(t, store.Put(ctx, "bucket", key, []byte("kept")))

	reopened, err := NewLocalFSBlobStore(dir)
	require.NoError(t, err)
	got, err := reopened.Get(ctx, "bucket", key)
	require.NoError(t, err)
	require.Equal(t, "kept", string(got))

	other, err := NewLocalFSBlobStore(t.TempDir())
	require.NoError(t, err)
	restoreFrom(t, reopened, other)
	_, err = os.Stat(filepath.Join(other.BaseDir(), "bucket", filepath.FromSlash(key)))
	require.NoError(t, err)
}

// On disk "folder/" and "folder" are one file, as they are for live requests.
func TestLocalRestoreOfMemoryTrailingSlashKey(t *testing.T) {
	ctx := context.Background()
	src := NewMemoryBlobStore()
	require.NoError(t, src.Put(ctx, "b", "folder/", []byte("marker")))
	dst, err := NewLocalFSBlobStore(t.TempDir())
	require.NoError(t, err)
	restoreFrom(t, src, dst)
	got, err := dst.Get(ctx, "b", "folder/")
	require.NoError(t, err)
	require.Equal(t, "marker", string(got))
	_, err = os.Stat(filepath.Join(dst.BaseDir(), "b", "folder", slashMarker))
	require.Error(t, err)
}

// A key may look like a path, a bucket may not.
func TestRestoreRejectsPathLikeBuckets(t *testing.T) {
	local, err := NewLocalFSBlobStore(t.TempDir())
	require.NoError(t, err)
	for name, store := range map[string]snapshottypes.BlobStore{"memory": NewMemoryBlobStore(), "local": local} {
		restore, err := store.BeginRestore()
		require.NoError(t, err)
		for _, rel := range []string{"../../tmp/pwned", "../x", "./x", "/abs/x", "nobucket"} {
			err := restore.Put(rel, bytes.NewReader(nil))
			// On disk "./x" is just "x" inside the blob directory.
			if name == "local" && (rel == "./x" || rel == "nobucket") {
				continue
			}
			require.Errorf(t, err, "%s: %q", name, rel)
		}
		require.NoError(t, restore.Rollback())
	}
}
