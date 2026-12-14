package s3

import (
	"context"
	"testing"

	objectstore "jaiscloud/internal/aws/store/object"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func versionedBucket(t *testing.T) (*MemoryS3ObjectMetaStore, context.Context) {
	t.Helper()
	ctx := context.Background()
	store := NewMemoryS3ObjectMetaStore()
	require.NoError(t, store.CreateBucket(ctx, "bucket", nil))
	require.NoError(t, store.SetBucketVersioning(ctx, "bucket", objectstore.VersioningEnabled))
	return store, ctx
}

func putVersion(t *testing.T, store *MemoryS3ObjectMetaStore, ctx context.Context, key, body string) string {
	t.Helper()
	id, err := store.PutObjectVersion(ctx, "bucket", key, objectstore.ObjectMeta{
		Key: key, ETag: `"` + body + `"`, Size: int64(len(body)), VersionID: newVersionID(),
	})
	require.NoError(t, err)
	require.NoError(t, store.PutObjectMeta(ctx, "bucket", key, objectstore.ObjectMeta{
		Key: key, ETag: `"` + body + `"`, Size: int64(len(body)), VersionID: id,
	}))
	return id
}

func TestPutObjectVersion_DeleteMarkerRemovesCurrentObject(t *testing.T) {
	store, ctx := versionedBucket(t)
	putVersion(t, store, ctx, "k", "one")

	_, err := store.PutObjectVersion(ctx, "bucket", "k", objectstore.ObjectMeta{
		Key: "k", IsDeleteMarker: true,
	})
	require.NoError(t, err)

	_, err = store.GetObjectMeta(ctx, "bucket", "k")
	assert.Error(t, err, "a marker-latest key must not be in the current-object index")
	objs, _, _, _, err := store.ListObjectMeta(ctx, "bucket", "", "", "", 100)
	require.NoError(t, err)
	assert.Empty(t, objs)
}

func TestDeleteObjectVersion_DeleteMarkerPromotesPreviousVersion(t *testing.T) {
	store, ctx := versionedBucket(t)
	v1 := putVersion(t, store, ctx, "k", "one")
	markerID, err := store.PutObjectVersion(ctx, "bucket", "k", objectstore.ObjectMeta{
		Key: "k", IsDeleteMarker: true,
	})
	require.NoError(t, err)

	require.NoError(t, store.DeleteObjectVersion(ctx, "bucket", "k", markerID))

	m, err := store.GetObjectMeta(ctx, "bucket", "k")
	require.NoError(t, err)
	assert.Equal(t, v1, m.VersionID)
	objs, _, _, _, err := store.ListObjectMeta(ctx, "bucket", "", "", "", 100)
	require.NoError(t, err)
	require.Len(t, objs, 1)
	assert.Equal(t, v1, objs[0].VersionID)
}

func TestDeleteObjectVersion_LastVersionAllowsDeleteBucket(t *testing.T) {
	store, ctx := versionedBucket(t)
	v1 := putVersion(t, store, ctx, "a/b.txt", "one")
	v2 := putVersion(t, store, ctx, "stats/", "")

	require.NoError(t, store.DeleteObjectVersion(ctx, "bucket", "a/b.txt", v1))
	require.NoError(t, store.DeleteObjectVersion(ctx, "bucket", "stats/", v2))

	versions, _, err := store.ListObjectVersions(ctx, "bucket", "", "", "", 100)
	require.NoError(t, err)
	assert.Empty(t, versions)
	objs, _, _, _, err := store.ListObjectMeta(ctx, "bucket", "", "", "", 100)
	require.NoError(t, err)
	assert.Empty(t, objs)
	assert.NoError(t, store.DeleteBucket(ctx, "bucket"))
}

func TestDeleteObjectVersion_DeletingOlderVersionKeepsCurrent(t *testing.T) {
	store, ctx := versionedBucket(t)
	old := putVersion(t, store, ctx, "k", "old")
	current := putVersion(t, store, ctx, "k", "new")

	require.NoError(t, store.DeleteObjectVersion(ctx, "bucket", "k", old))

	m, err := store.GetObjectMeta(ctx, "bucket", "k")
	require.NoError(t, err)
	assert.Equal(t, current, m.VersionID)
}

func TestPutObjectVersion_SuspendedNullReplacesPreviousNull(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryS3ObjectMetaStore()
	require.NoError(t, store.CreateBucket(ctx, "bucket", nil))
	require.NoError(t, store.SetBucketVersioning(ctx, "bucket", objectstore.VersioningSuspended))

	_, err := store.PutObjectVersion(ctx, "bucket", "k", objectstore.ObjectMeta{
		Key: "k", VersionID: "null", ETag: `"old"`, Size: 3,
	})
	require.NoError(t, err)
	_, err = store.PutObjectVersion(ctx, "bucket", "k", objectstore.ObjectMeta{
		Key: "k", VersionID: "null", ETag: `"new"`, Size: 3,
	})
	require.NoError(t, err)

	versions, _, err := store.ListObjectVersions(ctx, "bucket", "", "", "", 100)
	require.NoError(t, err)
	require.Len(t, versions, 1)
	assert.Equal(t, `"new"`, versions[0].ETag)
}
