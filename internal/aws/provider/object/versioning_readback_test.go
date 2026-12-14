package object

import (
	"context"
	"testing"

	s3impl "jaiscloud/internal/aws/store/s3"
	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/model"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func versionedProvider(t *testing.T) (*ObjectProvider, *s3impl.MemoryS3ObjectMetaStore, context.Context) {
	t.Helper()
	ctx := context.Background()
	meta := s3impl.NewMemoryS3ObjectMetaStore()
	require.NoError(t, meta.CreateBucket(ctx, "b", nil))
	enableVersioning(t, ctx, meta, "b")
	return New(meta, blobfs.NewMemoryBlobStore()), meta, ctx
}

func putTestObject(t *testing.T, p *ObjectProvider, ctx context.Context, key string, body []byte) string {
	t.Helper()
	resp, err := p.PutObject(ctx, &model.NormalizedRequest{
		Params: map[string]any{"_bucket": "b", "_key": key, "_body": body},
	})
	require.NoError(t, err)
	return resp.Data["_version_id"].(string)
}

func listKeys(t *testing.T, resp *model.ProviderResponse) []string {
	t.Helper()
	contents, _ := resp.Data["Contents"].([]map[string]any)
	keys := make([]string, 0, len(contents))
	for _, c := range contents {
		keys = append(keys, c["Key"].(string))
	}
	return keys
}

func TestListObjects_OmitsDeleteMarkerLatest(t *testing.T) {
	p, _, ctx := versionedProvider(t)
	putTestObject(t, p, ctx, "a/b.txt", []byte("data"))
	_, err := p.DeleteObject(ctx, makeNR("b", "a/b.txt"))
	require.NoError(t, err)

	for name, call := range map[string]func(context.Context, *model.NormalizedRequest) (*model.ProviderResponse, error){
		"V1": p.ListObjectsV1,
		"V2": p.ListObjectsV2,
	} {
		t.Run(name, func(t *testing.T) {
			resp, err := call(ctx, makeNR("b", ""))
			require.NoError(t, err)
			assert.Empty(t, listKeys(t, resp))
		})
	}

	versions, err := p.ListObjectVersions(ctx, makeNR("b", ""))
	require.NoError(t, err)
	all, _ := versions.Data["Versions"].([]map[string]any)
	require.Len(t, all, 2, "one object version and one delete marker")
}

func TestDeleteAllVersionsThenDeleteBucket(t *testing.T) {
	p, _, ctx := versionedProvider(t)
	putTestObject(t, p, ctx, "a/b.txt", []byte("data"))
	putTestObject(t, p, ctx, "stats/", nil)

	for _, key := range []string{"a/b.txt", "stats/"} {
		_, err := p.DeleteObject(ctx, makeNR("b", key))
		require.NoError(t, err)
	}

	resp, err := p.ListObjectVersions(ctx, makeNR("b", ""))
	require.NoError(t, err)
	all, _ := resp.Data["Versions"].([]map[string]any)
	require.Len(t, all, 4)

	for _, v := range all {
		nr := &model.NormalizedRequest{Params: map[string]any{
			"_bucket": "b", "_key": v["Key"].(string), "versionId": v["VersionId"].(string),
		}}
		_, err := p.DeleteObject(ctx, nr)
		require.NoError(t, err)
	}

	empty, err := p.ListObjectVersions(ctx, makeNR("b", ""))
	require.NoError(t, err)
	emptyVersions, _ := empty.Data["Versions"].([]map[string]any)
	assert.Empty(t, emptyVersions)

	list, err := p.ListObjectsV2(ctx, makeNR("b", ""))
	require.NoError(t, err)
	assert.Empty(t, listKeys(t, list))

	_, err = p.DeleteBucket(ctx, makeNR("b", ""))
	assert.NoError(t, err, "an emptied versioned bucket must be deletable")
}

func TestHeadObject_DeleteMarkerLatestReportsMarker(t *testing.T) {
	p, _, ctx := versionedProvider(t)
	putTestObject(t, p, ctx, "k", []byte("data"))
	resp, err := p.DeleteObject(ctx, makeNR("b", "k"))
	require.NoError(t, err)
	markerID := resp.Data["_version_id"].(string)

	_, err = p.HeadObject(ctx, makeNR("b", "k"))
	require.Error(t, err)
	perr, ok := err.(*model.ProviderError)
	require.True(t, ok)
	assert.Equal(t, 404, perr.HTTPStatus)
	assert.Equal(t, true, perr.Data["_delete_marker"])
	assert.Equal(t, markerID, perr.Data["_version_id"])

	_, err = p.GetObject(ctx, makeNR("b", "k"))
	require.Error(t, err)
	perr, ok = err.(*model.ProviderError)
	require.True(t, ok)
	assert.Equal(t, 404, perr.HTTPStatus)

	copyNR := &model.NormalizedRequest{Params: map[string]any{
		"_bucket": "b", "_key": "copied", "_copy_source": "/b/k",
	}}
	_, err = p.CopyObject(ctx, copyNR)
	require.Error(t, err)
	perr, ok = err.(*model.ProviderError)
	require.True(t, ok)
	assert.Equal(t, 404, perr.HTTPStatus)
}

func TestDeleteObjects_WithVersionIds(t *testing.T) {
	p, _, ctx := versionedProvider(t)
	v1 := putTestObject(t, p, ctx, "k", []byte("one"))
	v2 := putTestObject(t, p, ctx, "k", []byte("two"))

	nr := &model.NormalizedRequest{Params: map[string]any{
		"_bucket": "b",
		"Delete": map[string]any{"Object": []any{
			map[string]any{"Key": "k", "VersionId": v1},
		}},
	}}
	resp, err := p.DeleteObjects(ctx, nr)
	require.NoError(t, err)
	deleted, _ := resp.Data["Deleted"].([]map[string]any)
	require.Len(t, deleted, 1)
	assert.Equal(t, v1, deleted[0]["VersionId"])

	versions, err := p.ListObjectVersions(ctx, makeNR("b", ""))
	require.NoError(t, err)
	all, _ := versions.Data["Versions"].([]map[string]any)
	require.Len(t, all, 1)
	assert.Equal(t, v2, all[0]["VersionId"])

	// Deleting the remaining version must clear the current-object index.
	nr.Params["Delete"] = map[string]any{"Object": []any{
		map[string]any{"Key": "k", "VersionId": v2},
	}}
	_, err = p.DeleteObjects(ctx, nr)
	require.NoError(t, err)
	list, err := p.ListObjectsV2(ctx, makeNR("b", ""))
	require.NoError(t, err)
	assert.Empty(t, listKeys(t, list))
	_, err = p.meta.GetObjectMeta(ctx, "b", "k")
	assert.Error(t, err, "current index entry must be gone")
}

func TestDeleteObjects_DeleteMarkerThenDeleteVersion(t *testing.T) {
	p, _, ctx := versionedProvider(t)
	v1 := putTestObject(t, p, ctx, "k", []byte("one"))
	resp, err := p.DeleteObject(ctx, makeNR("b", "k"))
	require.NoError(t, err)
	markerID := resp.Data["_version_id"].(string)

	nr := &model.NormalizedRequest{Params: map[string]any{
		"_bucket": "b",
		"Delete": map[string]any{"Object": []any{
			map[string]any{"Key": "k", "VersionId": markerID},
			map[string]any{"Key": "k", "VersionId": v1},
		}},
	}}
	delResp, err := p.DeleteObjects(ctx, nr)
	require.NoError(t, err)
	deleted, _ := delResp.Data["Deleted"].([]map[string]any)
	require.Len(t, deleted, 2)
	assert.Equal(t, true, deleted[0]["DeleteMarker"])

	versions, err := p.ListObjectVersions(ctx, makeNR("b", ""))
	require.NoError(t, err)
	all, _ := versions.Data["Versions"].([]map[string]any)
	assert.Empty(t, all)
	_, err = p.meta.GetObjectMeta(ctx, "b", "k")
	assert.Error(t, err)
}
