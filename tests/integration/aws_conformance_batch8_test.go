package integration_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	awslambda "github.com/aws/aws-sdk-go-v2/service/lambda"
	lambdatypes "github.com/aws/aws-sdk-go-v2/service/lambda/types"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func assertBatch8ErrorStatus(t *testing.T, err error, code string, status int) {
	t.Helper()
	require.Error(t, err)
	var apiErr smithy.APIError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, code, apiErr.ErrorCode())
	var httpErr interface{ HTTPStatusCode() int }
	require.ErrorAs(t, err, &httpErr)
	assert.Equal(t, status, httpErr.HTTPStatusCode())
}

func TestBatch8_LambdaUpdateStatusReadback(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newLambdaClient(t)

	created, err := c.CreateFunction(ctx, &awslambda.CreateFunctionInput{
		FunctionName: aws.String("batch8-fn"),
		Runtime:      lambdatypes.RuntimeNodejs20x,
		Role:         aws.String("arn:aws:iam::000000000000:role/lambda-role"),
		Handler:      aws.String("index.handler"),
		Code:         &lambdatypes.FunctionCode{ZipFile: []byte("batch8-zip")},
	})
	require.NoError(t, err)
	assert.Equal(t, lambdatypes.LastUpdateStatusSuccessful, created.LastUpdateStatus)
	require.NotNil(t, created.LastUpdateStatusReason)
	assert.Empty(t, aws.ToString(created.LastUpdateStatusReason))
	assert.Empty(t, string(created.LastUpdateStatusReasonCode))

	updated, err := c.UpdateFunctionConfiguration(ctx, &awslambda.UpdateFunctionConfigurationInput{
		FunctionName: aws.String("batch8-fn"),
		Description:  aws.String("batch8 changed"),
	})
	require.NoError(t, err)
	assert.Equal(t, lambdatypes.LastUpdateStatusInProgress, updated.LastUpdateStatus)

	// A second update while the first is in flight is the AWS conflict.
	_, err = c.UpdateFunctionConfiguration(ctx, &awslambda.UpdateFunctionConfigurationInput{
		FunctionName: aws.String("batch8-fn"),
		Description:  aws.String("batch8 second"),
	})
	assertBatch8ErrorStatus(t, err, "ResourceConflictException", 409)

	waitFor(t, 3*time.Second, func() bool {
		out, err := c.GetFunctionConfiguration(ctx, &awslambda.GetFunctionConfigurationInput{
			FunctionName: aws.String("batch8-fn"),
		})
		return err == nil &&
			out.LastUpdateStatus == lambdatypes.LastUpdateStatusSuccessful &&
			out.LastUpdateStatusReason != nil && aws.ToString(out.LastUpdateStatusReason) == "" &&
			out.LastUpdateStatusReasonCode == ""
	})

	fn, err := c.GetFunction(ctx, &awslambda.GetFunctionInput{FunctionName: aws.String("batch8-fn")})
	require.NoError(t, err)
	assert.Equal(t, lambdatypes.LastUpdateStatusSuccessful, fn.Configuration.LastUpdateStatus)
	require.NotNil(t, fn.Configuration.LastUpdateStatusReason)
	assert.Empty(t, aws.ToString(fn.Configuration.LastUpdateStatusReason))

	_, err = c.UpdateFunctionCode(ctx, &awslambda.UpdateFunctionCodeInput{
		FunctionName: aws.String("batch8-fn"),
		ZipFile:      []byte("batch8-new-code"),
	})
	require.NoError(t, err)
	waitFor(t, 3*time.Second, func() bool {
		out, err := c.GetFunctionConfiguration(ctx, &awslambda.GetFunctionConfigurationInput{
			FunctionName: aws.String("batch8-fn"),
		})
		return err == nil && out.LastUpdateStatus == lambdatypes.LastUpdateStatusSuccessful
	})
}

func TestBatch8_BucketNotificationRoundTrip(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	s3c := newS3Client(t)
	sqsc := newSQSClient(t)

	_, err := s3c.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String("batch8-notifications")})
	require.NoError(t, err)

	queueURL, err := sqsc.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String("batch8-notifications")})
	require.NoError(t, err)
	attrs, err := sqsc.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
		QueueUrl:       queueURL.QueueUrl,
		AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn},
	})
	require.NoError(t, err)
	queueARN := attrs.Attributes["QueueArn"]
	require.NotEmpty(t, queueARN)

	cfg := &s3types.NotificationConfiguration{
		QueueConfigurations: []s3types.QueueConfiguration{{
			Id:       aws.String("q1"),
			QueueArn: aws.String(queueARN),
			Events:   []s3types.Event{s3types.EventS3ObjectCreatedPut},
			Filter: &s3types.NotificationConfigurationFilter{
				Key: &s3types.S3KeyFilter{FilterRules: []s3types.FilterRule{
					{Name: s3types.FilterRuleNamePrefix, Value: aws.String("dev-")},
					{Name: s3types.FilterRuleNameSuffix, Value: aws.String(".json")},
				}},
			},
		}},
		TopicConfigurations: []s3types.TopicConfiguration{{
			Id:       aws.String("t1"),
			TopicArn: aws.String("arn:aws:sns:us-east-1:000000000000:topic"),
			Events:   []s3types.Event{s3types.EventS3ObjectRemoved},
		}},
		LambdaFunctionConfigurations: []s3types.LambdaFunctionConfiguration{{
			Id:                aws.String("l1"),
			LambdaFunctionArn: aws.String("arn:aws:lambda:us-east-1:000000000000:function:fn"),
			Events:            []s3types.Event{s3types.EventS3ObjectCreated},
		}},
		EventBridgeConfiguration: &s3types.EventBridgeConfiguration{},
	}
	_, err = s3c.PutBucketNotificationConfiguration(ctx, &awss3.PutBucketNotificationConfigurationInput{
		Bucket:                    aws.String("batch8-notifications"),
		NotificationConfiguration: cfg,
	})
	require.NoError(t, err)

	got, err := s3c.GetBucketNotificationConfiguration(ctx, &awss3.GetBucketNotificationConfigurationInput{
		Bucket: aws.String("batch8-notifications"),
	})
	require.NoError(t, err)
	require.Len(t, got.QueueConfigurations, 1)
	assert.Equal(t, "q1", aws.ToString(got.QueueConfigurations[0].Id))
	assert.Equal(t, queueARN, aws.ToString(got.QueueConfigurations[0].QueueArn))
	assert.Equal(t, []s3types.Event{s3types.EventS3ObjectCreatedPut}, got.QueueConfigurations[0].Events)
	require.NotNil(t, got.QueueConfigurations[0].Filter)
	require.NotNil(t, got.QueueConfigurations[0].Filter.Key)
	rules := got.QueueConfigurations[0].Filter.Key.FilterRules
	require.Len(t, rules, 2)
	assert.Equal(t, s3types.FilterRuleNamePrefix, rules[0].Name)
	assert.Equal(t, "dev-", aws.ToString(rules[0].Value))
	assert.Equal(t, s3types.FilterRuleNameSuffix, rules[1].Name)
	assert.Equal(t, ".json", aws.ToString(rules[1].Value))

	require.Len(t, got.TopicConfigurations, 1)
	assert.Equal(t, "t1", aws.ToString(got.TopicConfigurations[0].Id))
	require.Len(t, got.LambdaFunctionConfigurations, 1)
	assert.Equal(t, "l1", aws.ToString(got.LambdaFunctionConfigurations[0].Id))
	assert.NotNil(t, got.EventBridgeConfiguration)

	// A put with an empty configuration clears it.
	_, err = s3c.PutBucketNotificationConfiguration(ctx, &awss3.PutBucketNotificationConfigurationInput{
		Bucket:                    aws.String("batch8-notifications"),
		NotificationConfiguration: &s3types.NotificationConfiguration{},
	})
	require.NoError(t, err)
	got, err = s3c.GetBucketNotificationConfiguration(ctx, &awss3.GetBucketNotificationConfigurationInput{
		Bucket: aws.String("batch8-notifications"),
	})
	require.NoError(t, err)
	assert.Empty(t, got.QueueConfigurations)
	assert.Empty(t, got.TopicConfigurations)
	assert.Empty(t, got.LambdaFunctionConfigurations)
	assert.Nil(t, got.EventBridgeConfiguration)
}

func TestBatch8_VersionedDeleteMarkerListingAndBucketDelete(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newS3Client(t)
	bucket := aws.String("batch8-versioned")

	_, err := c.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: bucket})
	require.NoError(t, err)
	_, err = c.PutBucketVersioning(ctx, &awss3.PutBucketVersioningInput{
		Bucket: bucket,
		VersioningConfiguration: &s3types.VersioningConfiguration{
			Status: s3types.BucketVersioningStatusEnabled,
		},
	})
	require.NoError(t, err)

	for _, key := range []string{"a/b.txt", "stats/"} {
		body := []byte("data")
		if key == "stats/" {
			body = nil
		}
		_, err = c.PutObject(ctx, &awss3.PutObjectInput{
			Bucket: bucket,
			Key:    aws.String(key),
			Body:   bytes.NewReader(body),
		})
		require.NoError(t, err)
	}

	for _, key := range []string{"a/b.txt", "stats/"} {
		_, err = c.DeleteObject(ctx, &awss3.DeleteObjectInput{Bucket: bucket, Key: aws.String(key)})
		require.NoError(t, err)
	}

	// A delete marker is the latest version: the key is not a current object.
	list, err := c.ListObjectsV2(ctx, &awss3.ListObjectsV2Input{Bucket: bucket})
	require.NoError(t, err)
	assert.Empty(t, list.Contents)
	listV1, err := c.ListObjects(ctx, &awss3.ListObjectsInput{Bucket: bucket})
	require.NoError(t, err)
	assert.Empty(t, listV1.Contents)

	// HeadObject reports the delete marker through response headers.
	_, err = c.HeadObject(ctx, &awss3.HeadObjectInput{Bucket: bucket, Key: aws.String("a/b.txt")})
	require.Error(t, err)
	var respErr *awshttp.ResponseError
	require.ErrorAs(t, err, &respErr)
	assert.Equal(t, "true", respErr.Response.Header.Get("x-amz-delete-marker"))
	assert.NotEmpty(t, respErr.Response.Header.Get("x-amz-version-id"))

	versions, err := c.ListObjectVersions(ctx, &awss3.ListObjectVersionsInput{Bucket: bucket})
	require.NoError(t, err)
	require.Len(t, versions.Versions, 2)
	require.Len(t, versions.DeleteMarkers, 2)

	// Delete one version through DeleteObjects (the Terraform force-destroy
	// path), the rest one at a time with DeleteObject.
	objects := []s3types.ObjectIdentifier{{
		Key:       versions.Versions[0].Key,
		VersionId: versions.Versions[0].VersionId,
	}}
	_, err = c.DeleteObjects(ctx, &awss3.DeleteObjectsInput{
		Bucket: bucket,
		Delete: &s3types.Delete{Objects: objects},
	})
	require.NoError(t, err)

	versions, err = c.ListObjectVersions(ctx, &awss3.ListObjectVersionsInput{Bucket: bucket})
	require.NoError(t, err)
	for _, v := range versions.Versions {
		_, err = c.DeleteObject(ctx, &awss3.DeleteObjectInput{
			Bucket: bucket, Key: v.Key, VersionId: v.VersionId,
		})
		require.NoError(t, err)
	}
	for _, m := range versions.DeleteMarkers {
		_, err = c.DeleteObject(ctx, &awss3.DeleteObjectInput{
			Bucket: bucket, Key: m.Key, VersionId: m.VersionId,
		})
		require.NoError(t, err)
	}

	versions, err = c.ListObjectVersions(ctx, &awss3.ListObjectVersionsInput{Bucket: bucket})
	require.NoError(t, err)
	assert.Empty(t, versions.Versions)
	assert.Empty(t, versions.DeleteMarkers)
	list, err = c.ListObjectsV2(ctx, &awss3.ListObjectsV2Input{Bucket: bucket})
	require.NoError(t, err)
	assert.Empty(t, list.Contents)
	_, err = c.HeadObject(ctx, &awss3.HeadObjectInput{Bucket: bucket, Key: aws.String("a/b.txt")})
	assert.Error(t, err)

	_, err = c.DeleteBucket(ctx, &awss3.DeleteBucketInput{Bucket: bucket})
	assert.NoError(t, err)
}
