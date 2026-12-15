package iam_test

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestS3AnonymousAndUnknownCredentialAccess(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)

	const publicBucket = "iam-s3-public-read"
	const privateBucket = "iam-s3-private-read"
	const key = "directory/known-file.txt"
	const content = "anonymous read works"

	for _, bucket := range []string{publicBucket, privateBucket} {
		_, err := root.S3().CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String(bucket)})
		require.NoError(t, err)
		_, err = root.S3().PutObject(ctx, &awss3.PutObjectInput{
			Bucket: aws.String(bucket), Key: aws.String(key), Body: strings.NewReader(content),
		})
		require.NoError(t, err)
	}
	_, err := root.S3().DeletePublicAccessBlock(ctx, &awss3.DeletePublicAccessBlockInput{
		Bucket: aws.String(publicBucket),
	})
	require.NoError(t, err)

	publicReadPolicy := fmt.Sprintf(`{
		"Version":"2012-10-17",
		"Statement":[{
			"Effect":"Allow",
			"Principal":{"AWS":["*"]},
			"Action":["s3:GetObject","s3:ListBucket"],
			"Resource":["arn:aws:s3:::%s/*","arn:aws:s3:::%s"]
		}]
	}`, publicBucket, publicBucket)
	_, err = root.S3().PutBucketPolicy(ctx, &awss3.PutBucketPolicyInput{
		Bucket: aws.String(publicBucket),
		Policy: aws.String(publicReadPolicy),
	})
	require.NoError(t, err)

	// Anonymous public object read succeeds.
	status, _, body := hardEnv.request(t, http.MethodGet, "/"+publicBucket+"/"+key, nil, "")
	require.Equal(t, http.StatusOK, status, body)
	assert.Equal(t, content, body)

	// Anonymous public directory list succeeds.
	status, _, body = hardEnv.request(t, http.MethodGet, "/"+publicBucket+"?list-type=2&delimiter=/", nil, "")
	require.Equal(t, http.StatusOK, status, body)
	assert.Contains(t, body, "directory/")

	// Anonymous private object read and directory list fail.
	status, _, body = hardEnv.request(t, http.MethodGet, "/"+privateBucket+"/"+key, nil, "")
	require.Equal(t, http.StatusForbidden, status, body)
	assert.Contains(t, body, "AccessDenied")

	status, _, body = hardEnv.request(t, http.MethodGet, "/"+privateBucket+"?list-type=2&delimiter=/", nil, "")
	require.Equal(t, http.StatusForbidden, status, body)
	assert.Contains(t, body, "AccessDenied")

	// Unknown signed credentials are rejected even on public object and bucket
	// operations rather than being treated as anonymous.
	unknown := hardEnv.clients(t, testCreds{AccessKeyID: "bad-key", SecretAccessKey: "bad-secret"})
	_, err = unknown.S3().GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String(publicBucket), Key: aws.String(key),
	})
	requireAPIError(t, err, 403, "InvalidAccessKeyId")
	_, err = unknown.S3().ListObjectsV2(ctx, &awss3.ListObjectsV2Input{
		Bucket: aws.String(publicBucket),
	})
	requireAPIError(t, err, 403, "InvalidAccessKeyId")
}
