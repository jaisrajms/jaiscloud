package integration_test

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithy "github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestS3CopyObject_VersionedBucketReturnsVersionAndBody(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newS3Client(t)

	bucket := "copy-versioned-bucket"
	_, err := c.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)
	_, err = c.PutBucketVersioning(ctx, &awss3.PutBucketVersioningInput{
		Bucket: aws.String(bucket),
		VersioningConfiguration: &types.VersioningConfiguration{
			Status: types.BucketVersioningStatusEnabled,
		},
	})
	require.NoError(t, err)

	oldPut, err := c.PutObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String("a/.x.tmp"),
		Body:   bytes.NewReader([]byte("old-body")),
	})
	require.NoError(t, err)
	oldVersion := aws.ToString(oldPut.VersionId)
	require.NotEmpty(t, oldVersion)

	latestPut, err := c.PutObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String("a/.x.tmp"),
		Body:   bytes.NewReader([]byte("latest-body")),
	})
	require.NoError(t, err)
	latestVersion := aws.ToString(latestPut.VersionId)
	require.NotEmpty(t, latestVersion)

	// No versionId: copy the latest version.
	copyOut, err := c.CopyObject(ctx, &awss3.CopyObjectInput{
		Bucket:     aws.String(bucket),
		Key:        aws.String("a/x"),
		CopySource: aws.String(bucket + "/a/.x.tmp"),
	})
	require.NoError(t, err)
	dstVersion := aws.ToString(copyOut.VersionId)
	require.NotEmpty(t, dstVersion, "CopyObject must return the destination VersionId")
	require.NotEqual(t, latestVersion, dstVersion, "destination gets a new version")
	require.NotNil(t, copyOut.CopyObjectResult)
	require.NotEmpty(t, aws.ToString(copyOut.CopyObjectResult.ETag))

	got, err := c.GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String("a/x"),
	})
	require.NoError(t, err)
	body, err := io.ReadAll(got.Body)
	require.NoError(t, err)
	require.NoError(t, got.Body.Close())
	assert.Equal(t, "latest-body", string(body))
	assert.Equal(t, dstVersion, aws.ToString(got.VersionId))

	// ?versionId= copies the named older version and gives the destination a new version.
	namedOut, err := c.CopyObject(ctx, &awss3.CopyObjectInput{
		Bucket:     aws.String(bucket),
		Key:        aws.String("a/x-old"),
		CopySource: aws.String(bucket + "/a/.x.tmp?versionId=" + oldVersion),
	})
	require.NoError(t, err)
	namedVersion := aws.ToString(namedOut.VersionId)
	require.NotEmpty(t, namedVersion)
	require.NotEqual(t, dstVersion, namedVersion)

	oldGot, err := c.GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String("a/x-old"),
	})
	require.NoError(t, err)
	oldBody, err := io.ReadAll(oldGot.Body)
	require.NoError(t, err)
	require.NoError(t, oldGot.Body.Close())
	assert.Equal(t, "old-body", string(oldBody))
	assert.Equal(t, namedVersion, aws.ToString(oldGot.VersionId))
}

func TestS3CopyObject_VersionedDeleteMarkerReportsMarker(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newS3Client(t)

	bucket := "copy-versioned-marker-bucket"
	_, err := c.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)
	_, err = c.PutBucketVersioning(ctx, &awss3.PutBucketVersioningInput{
		Bucket: aws.String(bucket),
		VersioningConfiguration: &types.VersioningConfiguration{
			Status: types.BucketVersioningStatusEnabled,
		},
	})
	require.NoError(t, err)
	_, err = c.PutObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String("src"),
		Body:   bytes.NewReader([]byte("live")),
	})
	require.NoError(t, err)
	delOut, err := c.DeleteObject(ctx, &awss3.DeleteObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String("src"),
	})
	require.NoError(t, err)
	markerID := aws.ToString(delOut.VersionId)
	require.NotEmpty(t, markerID)

	_, err = c.CopyObject(ctx, &awss3.CopyObjectInput{
		Bucket:     aws.String(bucket),
		Key:        aws.String("dst"),
		CopySource: aws.String(bucket + "/src"),
	})
	require.Error(t, err)
	var apiErr smithy.APIError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, "NoSuchKey", apiErr.ErrorCode())

	var respErr *smithyhttp.ResponseError
	if assert.ErrorAs(t, err, &respErr) {
		assert.Equal(t, "true", respErr.Response.Header.Get("x-amz-delete-marker"))
		assert.Equal(t, markerID, respErr.Response.Header.Get("x-amz-version-id"))
	}
}
