package object

import (
	"context"
	"io"
	"testing"

	s3impl "jaiscloud/internal/aws/store/s3"
	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/model"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func copyTestBody(t *testing.T, p *ObjectProvider, ctx context.Context, bucket, key string) (string, string) {
	t.Helper()
	resp, err := p.GetObject(ctx, makeNR(bucket, key))
	require.NoError(t, err)
	rc, ok := resp.Data["_stream"].(io.ReadCloser)
	require.True(t, ok)
	body, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.NoError(t, rc.Close())
	versionID, _ := resp.Data["_version_id"].(string)
	return string(body), versionID
}

func TestCopyObject_VersionedBucketResolvesLatestSource(t *testing.T) {
	p, _, ctx := versionedProvider(t)
	_ = putTestObject(t, p, ctx, "src", []byte("one"))
	latestID := putTestObject(t, p, ctx, "src", []byte("two"))

	resp, err := p.CopyObject(ctx, &model.NormalizedRequest{Params: map[string]any{
		"_bucket": "b", "_key": "dst", "_copy_source": "/b/src",
	}})
	require.NoError(t, err)
	result, ok := resp.Data["CopyObjectResult"].(map[string]any)
	require.True(t, ok)
	assert.NotEmpty(t, result["ETag"])
	dstVersion, _ := resp.Data["_version_id"].(string)
	require.NotEmpty(t, dstVersion)
	assert.NotEqual(t, latestID, dstVersion, "destination must get a new version id")

	body, gotVersion := copyTestBody(t, p, ctx, "b", "dst")
	assert.Equal(t, "two", body)
	assert.Equal(t, dstVersion, gotVersion)

	// The source remains at its latest version with the original version id.
	srcBody, gotSrcVersion := copyTestBody(t, p, ctx, "b", "src")
	assert.Equal(t, "two", srcBody)
	assert.Equal(t, latestID, gotSrcVersion)
}

func TestCopyObject_VersionedNamedSourceVersion(t *testing.T) {
	p, _, ctx := versionedProvider(t)
	oldID := putTestObject(t, p, ctx, "src", []byte("old"))
	putTestObject(t, p, ctx, "src", []byte("new"))

	resp, err := p.CopyObject(ctx, &model.NormalizedRequest{Params: map[string]any{
		"_bucket": "b", "_key": "dst", "_copy_source": "/b/src?versionId=" + oldID,
	}})
	require.NoError(t, err)
	dstVersion, _ := resp.Data["_version_id"].(string)
	require.NotEmpty(t, dstVersion)

	body, gotVersion := copyTestBody(t, p, ctx, "b", "dst")
	assert.Equal(t, "old", body)
	assert.Equal(t, dstVersion, gotVersion)

	// Missing named version is NoSuchVersion.
	_, err = p.CopyObject(ctx, &model.NormalizedRequest{Params: map[string]any{
		"_bucket": "b", "_key": "missing", "_copy_source": "/b/src?versionId=does-not-exist",
	}})
	require.Error(t, err)
	perr, ok := err.(*model.ProviderError)
	require.True(t, ok)
	assert.Equal(t, "NoSuchVersion", perr.Code)
	assert.Equal(t, 404, perr.HTTPStatus)
}

func TestCopyObject_UnversionedBucketIgnoresVersionId(t *testing.T) {
	ctx := context.Background()
	meta := s3impl.NewMemoryS3ObjectMetaStore()
	require.NoError(t, meta.CreateBucket(ctx, "b", nil))
	p := New(meta, blobfs.NewMemoryBlobStore())
	_, err := p.PutObject(ctx, &model.NormalizedRequest{Params: map[string]any{
		"_bucket": "b", "_key": "src", "_body": []byte("plain"),
	}})
	require.NoError(t, err)

	resp, err := p.CopyObject(ctx, &model.NormalizedRequest{Params: map[string]any{
		"_bucket": "b", "_key": "dst", "_copy_source": "/b/src?versionId=ignored",
	}})
	require.NoError(t, err)
	assert.NotContains(t, resp.Data, "_version_id")
	body, _ := copyTestBody(t, p, ctx, "b", "dst")
	assert.Equal(t, "plain", body)
}

func TestCopyObject_DeleteMarkerSourceReportsMarker(t *testing.T) {
	p, _, ctx := versionedProvider(t)
	oldID := putTestObject(t, p, ctx, "src", []byte("live"))
	delResp, err := p.DeleteObject(ctx, makeNR("b", "src"))
	require.NoError(t, err)
	markerID, _ := delResp.Data["_version_id"].(string)
	require.NotEmpty(t, markerID)

	_, err = p.CopyObject(ctx, &model.NormalizedRequest{Params: map[string]any{
		"_bucket": "b", "_key": "dst", "_copy_source": "/b/src",
	}})
	require.Error(t, err)
	perr, ok := err.(*model.ProviderError)
	require.True(t, ok)
	assert.Equal(t, "NoSuchKey", perr.Code)
	assert.Equal(t, 404, perr.HTTPStatus)
	assert.Equal(t, true, perr.Data["_delete_marker"])
	assert.Equal(t, markerID, perr.Data["_version_id"])

	// An older named version is still copyable while the latest is a marker.
	resp, err := p.CopyObject(ctx, &model.NormalizedRequest{Params: map[string]any{
		"_bucket": "b", "_key": "dst-old", "_copy_source": "/b/src?versionId=" + oldID,
	}})
	require.NoError(t, err)
	assert.NotEmpty(t, resp.Data["_version_id"])
	body, _ := copyTestBody(t, p, ctx, "b", "dst-old")
	assert.Equal(t, "live", body)
}

func TestUploadPartCopy_VersionedSource(t *testing.T) {
	p, _, ctx := versionedProvider(t)
	oldID := putTestObject(t, p, ctx, "src", []byte("part-old"))
	putTestObject(t, p, ctx, "src", []byte("part-new"))

	createResp, err := p.CreateMultipartUpload(ctx, &model.NormalizedRequest{Params: map[string]any{
		"_bucket": "b", "_key": "assembled",
	}})
	require.NoError(t, err)
	uploadID, _ := createResp.Data["UploadId"].(string)
	require.NotEmpty(t, uploadID)

	_, err = p.UploadPartCopy(ctx, &model.NormalizedRequest{Params: map[string]any{
		"_bucket": "b", "_key": "assembled", "uploadId": uploadID, "partNumber": 1,
		"_copy_source": "/b/src?versionId=" + oldID,
	}})
	require.NoError(t, err)

	rc, err := p.blobs.GetStream(ctx, "b/__parts__", uploadID+"/part1", 0, -1)
	require.NoError(t, err)
	partBody, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.NoError(t, rc.Close())
	assert.Equal(t, "part-old", string(partBody))

	// A missing named version reports NoSuchVersion.
	_, err = p.UploadPartCopy(ctx, &model.NormalizedRequest{Params: map[string]any{
		"_bucket": "b", "_key": "assembled", "uploadId": uploadID, "partNumber": 2,
		"_copy_source": "/b/src?versionId=missing",
	}})
	require.Error(t, err)
	perr, ok := err.(*model.ProviderError)
	require.True(t, ok)
	assert.Equal(t, "NoSuchVersion", perr.Code)
}
