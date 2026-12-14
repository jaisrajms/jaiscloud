package integration_test

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awseb "github.com/aws/aws-sdk-go-v2/service/eventbridge"
	awsiam "github.com/aws/aws-sdk-go-v2/service/iam"
	awskms "github.com/aws/aws-sdk-go-v2/service/kms"
	awslambda "github.com/aws/aws-sdk-go-v2/service/lambda"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	awssm "github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	awssns "github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	awsssm "github.com/aws/aws-sdk-go-v2/service/ssm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// AC9: duplicate, missing, malformed, conflict and not-found cases return the
// AWS code (and, where the emulator sets it explicitly, the AWS HTTP status) for
// the services A1 touches. Not-found paths that still funnel through the shared
// 400 StoreNotFoundError helper assert the code only; those are recorded as a
// residual AC9 status gap in the conformance README rather than changed here.

func TestAWSCreateErrors_MalformedAndMissing(t *testing.T) {
	resetState(t)
	ctx := context.Background()

	t.Run("iam malformed policy", func(t *testing.T) {
		c := newIAMClient(t)
		_, err := c.CreateRole(ctx, &awsiam.CreateRoleInput{
			RoleName:                 aws.String("err-role"),
			AssumeRolePolicyDocument: aws.String(`not-json`),
		})
		assertAWSErrorStatus(t, err, "MalformedPolicyDocument", 400)
	})

	t.Run("sqs invalid queue name", func(t *testing.T) {
		c := newSQSClient(t)
		_, err := c.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String("bad name!")})
		assertAWSErrorStatus(t, err, "InvalidParameterValue", 400)
	})

	t.Run("eventbridge malformed pattern", func(t *testing.T) {
		c := newEventBridgeClient(t)
		_, err := c.PutRule(ctx, &awseb.PutRuleInput{
			Name:         aws.String("err-rule"),
			EventPattern: aws.String(`not-json`),
		})
		assertAWSErrorStatus(t, err, "InvalidEventPatternException", 400)
	})

	t.Run("sns invalid topic name", func(t *testing.T) {
		c := newSNSClient(t)
		_, err := c.CreateTopic(ctx, &awssns.CreateTopicInput{Name: aws.String("bad name!")})
		assertAWSErrorStatus(t, err, "InvalidParameter", 400)
	})

	t.Run("sns invalid platform application name", func(t *testing.T) {
		c := newSNSClient(t)
		_, err := c.CreatePlatformApplication(ctx, &awssns.CreatePlatformApplicationInput{
			Platform:   aws.String("GCM"),
			Name:       aws.String("push/app"),
			Attributes: map[string]string{"PlatformCredential": "cred"},
		})
		assertAWSErrorStatus(t, err, "InvalidParameter", 400)
	})

	t.Run("sns platform application without attributes", func(t *testing.T) {
		// The SDK refuses the missing required field client-side, so the
		// server-side validation is exercised over the raw Query protocol.
		status, body := snsQuery(t, "CreatePlatformApplication", "Platform=GCM&Name=no-attrs")
		assert.Equal(t, 400, status)
		assert.Contains(t, body, "<Code>InvalidParameter</Code>")
	})

	t.Run("sns malformed platform ARN", func(t *testing.T) {
		c := newSNSClient(t)
		_, err := c.GetPlatformApplicationAttributes(ctx, &awssns.GetPlatformApplicationAttributesInput{
			PlatformApplicationArn: aws.String("not-an-arn"),
		})
		assertAWSErrorStatus(t, err, "InvalidParameter", 400)
	})

	t.Run("kms malformed alias", func(t *testing.T) {
		c := newKMSClient(t)
		key, err := c.CreateKey(ctx, &awskms.CreateKeyInput{})
		require.NoError(t, err)
		_, err = c.CreateAlias(ctx, &awskms.CreateAliasInput{
			AliasName: aws.String("not-an-alias"), TargetKeyId: key.KeyMetadata.KeyId,
		})
		assertAWSErrorStatus(t, err, "ValidationException", 400)
	})

	t.Run("redshift serverless missing namespace", func(t *testing.T) {
		status, out := rssStatus(t, "CreateWorkgroup", map[string]any{
			"workgroupName": "err-wg", "namespaceName": "absent", "baseCapacity": 8,
		})
		require.Equal(t, 404, status)
		require.Equal(t, "ResourceNotFoundException", out["__type"])
	})
}

func TestAWSCreateErrors_NotFound(t *testing.T) {
	resetState(t)
	ctx := context.Background()

	t.Run("sns platform application", func(t *testing.T) {
		c := newSNSClient(t)
		_, err := c.GetPlatformApplicationAttributes(ctx, &awssns.GetPlatformApplicationAttributesInput{
			PlatformApplicationArn: aws.String("arn:aws:sns:us-east-1:000000000000:app/GCM/absent"),
		})
		assertAWSErrorStatus(t, err, "NotFound", 404)
	})

	t.Run("sns platform endpoint application", func(t *testing.T) {
		c := newSNSClient(t)
		_, err := c.CreatePlatformEndpoint(ctx, &awssns.CreatePlatformEndpointInput{
			PlatformApplicationArn: aws.String("arn:aws:sns:us-east-1:000000000000:app/GCM/absent"),
			Token:                  aws.String("token"),
		})
		assertAWSErrorStatus(t, err, "NotFound", 404)
	})

	t.Run("s3 bucket tags", func(t *testing.T) {
		c := newS3Client(t)
		_, err := c.GetBucketTagging(ctx, &awss3.GetBucketTaggingInput{Bucket: aws.String("absent-a1-bucket")})
		assertAWSErrorStatus(t, err, "NoSuchBucket", 404)
	})

	t.Run("eventbridge rule", func(t *testing.T) {
		c := newEventBridgeClient(t)
		_, err := c.DescribeRule(ctx, &awseb.DescribeRuleInput{Name: aws.String("absent-rule")})
		assertAWSErrorStatus(t, err, "ResourceNotFoundException", 400)
	})

	t.Run("kms key", func(t *testing.T) {
		c := newKMSClient(t)
		_, err := c.DescribeKey(ctx, &awskms.DescribeKeyInput{KeyId: aws.String("absent-key")})
		assertAWSErrorStatus(t, err, "NotFoundException", 400)
	})

	t.Run("ssm parameter", func(t *testing.T) {
		c := newSSMClient(t)
		_, err := c.GetParameter(ctx, &awsssm.GetParameterInput{Name: aws.String("/absent/param")})
		assertAWSErrorStatus(t, err, "ParameterNotFound", 400)
	})

	t.Run("secrets manager secret", func(t *testing.T) {
		c := newSMClient(t)
		_, err := c.DescribeSecret(ctx, &awssm.DescribeSecretInput{SecretId: aws.String("absent/secret")})
		assertAWSErrorStatus(t, err, "ResourceNotFoundException", 400)
	})

	t.Run("iam role", func(t *testing.T) {
		c := newIAMClient(t)
		_, err := c.GetRole(ctx, &awsiam.GetRoleInput{RoleName: aws.String("absent-role")})
		// IAM NoSuchEntity still rides the shared 400 not-found helper in this
		// tree; the code is pinned here and the status gap is recorded for A2.
		assertAWSError(t, err, "NoSuchEntity")
	})

	t.Run("lambda function", func(t *testing.T) {
		c := newLambdaClient(t)
		_, err := c.GetFunction(ctx, &awslambda.GetFunctionInput{
			FunctionName: aws.String("absent-fn"), Qualifier: aws.String("$LATEST"),
		})
		assertAWSError(t, err, "ResourceNotFoundException")
	})

}

// snsQuery sends one unsigned-but-scoped SNS Query request and returns the
// status and body, so server-side validation can be asserted where the SDK
// enforces a required member before the wire.
func snsQuery(t *testing.T, action, form string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, jaiscloudEndpoint+"/", strings.NewReader("Action="+action+"&"+form))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=test/20240101/us-east-1/sns/aws4_request, SignedHeaders=host, Signature=x")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, string(data)
}
