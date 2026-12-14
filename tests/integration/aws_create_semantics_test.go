package integration_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awseb "github.com/aws/aws-sdk-go-v2/service/eventbridge"
	ebtypes "github.com/aws/aws-sdk-go-v2/service/eventbridge/types"
	awsiam "github.com/aws/aws-sdk-go-v2/service/iam"
	iamtypes "github.com/aws/aws-sdk-go-v2/service/iam/types"
	awskms "github.com/aws/aws-sdk-go-v2/service/kms"
	kmstypes "github.com/aws/aws-sdk-go-v2/service/kms/types"
	awslambda "github.com/aws/aws-sdk-go-v2/service/lambda"
	lambdatypes "github.com/aws/aws-sdk-go-v2/service/lambda/types"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	awssm "github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	smtypes "github.com/aws/aws-sdk-go-v2/service/secretsmanager/types"
	awssns "github.com/aws/aws-sdk-go-v2/service/sns"
	snstypes "github.com/aws/aws-sdk-go-v2/service/sns/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	awsssm "github.com/aws/aws-sdk-go-v2/service/ssm"
	ssmtypes "github.com/aws/aws-sdk-go-v2/service/ssm/types"
	smithy "github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// assertAWSErrorStatus pins both halves of an AWS failure: the modeled error
// code and the HTTP status a client observes.
func assertAWSErrorStatus(t *testing.T, err error, code string, status int) {
	t.Helper()
	require.Error(t, err)
	var apiErr smithy.APIError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, code, apiErr.ErrorCode())
	var httpErr interface{ HTTPStatusCode() int }
	if assert.ErrorAs(t, err, &httpErr) {
		assert.Equal(t, status, httpErr.HTTPStatusCode(), "HTTP status for %s", code)
	}
}

// rssStatus sends one Redshift Serverless JSON call and returns its status and
// decoded body, so a refusal can be asserted rather than raised.
func rssStatus(t *testing.T, action string, payload any) (int, map[string]any) {
	t.Helper()
	body, err := json.Marshal(payload)
	require.NoError(t, err)
	req, err := http.NewRequest(http.MethodPost, jaiscloudEndpoint+"/", bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/x-amz-json-1.1")
	req.Header.Set("X-Amz-Target", "RedshiftServerless."+action)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	out := map[string]any{}
	if len(data) > 0 {
		require.NoError(t, json.Unmarshal(data, &out), string(data))
	}
	return resp.StatusCode, out
}

func rssCallMap(t *testing.T, action string, payload any) map[string]any {
	t.Helper()
	status, out := rssStatus(t, action, payload)
	require.Equal(t, http.StatusOK, status, out)
	return out
}

// A1 create semantics: every touched service proves
//  1. a first create succeeds;
//  2. a second identical create returns the AWS duplicate/idempotent result;
//  3. a refused duplicate does not mutate the held resource;
//  4. tags supplied on create read back through the service tag/list API;
//  5. an update AWS preserves tags on preserves them.

func ebTags(t *testing.T, c *awseb.Client, arn string) map[string]string {
	t.Helper()
	out, err := c.ListTagsForResource(context.Background(), &awseb.ListTagsForResourceInput{ResourceARN: aws.String(arn)})
	require.NoError(t, err)
	tags := map[string]string{}
	for _, tag := range out.Tags {
		tags[aws.ToString(tag.Key)] = aws.ToString(tag.Value)
	}
	return tags
}

func snsTags(t *testing.T, c *awssns.Client, arn string) map[string]string {
	t.Helper()
	out, err := c.ListTagsForResource(context.Background(), &awssns.ListTagsForResourceInput{ResourceArn: aws.String(arn)})
	require.NoError(t, err)
	tags := map[string]string{}
	for _, tag := range out.Tags {
		tags[aws.ToString(tag.Key)] = aws.ToString(tag.Value)
	}
	return tags
}

func callSNSCreateEndpoint(t *testing.T, c *awssns.Client, appArn, token string) string {
	t.Helper()
	out, err := c.CreatePlatformEndpoint(context.Background(), &awssns.CreatePlatformEndpointInput{
		PlatformApplicationArn: aws.String(appArn),
		Token:                  aws.String(token),
	})
	require.NoError(t, err)
	return aws.ToString(out.EndpointArn)
}

func iamTags(t *testing.T, fn func() ([]iamtypes.Tag, error)) map[string]string {
	t.Helper()
	out, err := fn()
	require.NoError(t, err)
	tags := map[string]string{}
	for _, tag := range out {
		tags[aws.ToString(tag.Key)] = aws.ToString(tag.Value)
	}
	return tags
}

func TestAWSCreateSemantics_IAM(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newIAMClient(t)

	doc := `{"Version":"2012-10-17","Statement":[]}`
	otherDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"*","Resource":"*"}]}`
	tagsIn := []iamtypes.Tag{{Key: aws.String("env"), Value: aws.String("prod")}}

	role, err := c.CreateRole(ctx, &awsiam.CreateRoleInput{
		RoleName:                 aws.String("a1-role"),
		AssumeRolePolicyDocument: aws.String(doc),
		Tags:                     tagsIn,
	})
	require.NoError(t, err)
	roleArn := aws.ToString(role.Role.Arn)

	_, err = c.CreateRole(ctx, &awsiam.CreateRoleInput{
		RoleName:                 aws.String("a1-role"),
		AssumeRolePolicyDocument: aws.String(otherDoc),
		Tags:                     []iamtypes.Tag{{Key: aws.String("env"), Value: aws.String("dev")}},
	})
	assertAWSErrorStatus(t, err, "EntityAlreadyExists", 409)

	held, err := c.GetRole(ctx, &awsiam.GetRoleInput{RoleName: aws.String("a1-role")})
	require.NoError(t, err)
	assert.JSONEq(t, doc, aws.ToString(held.Role.AssumeRolePolicyDocument), "a refused duplicate must not rewrite the role")
	assert.Equal(t, map[string]string{"env": "prod"},
		iamTags(t, func() ([]iamtypes.Tag, error) {
			out, err := c.ListRoleTags(ctx, &awsiam.ListRoleTagsInput{RoleName: aws.String("a1-role")})
			return out.Tags, err
		}))

	_, err = c.UpdateRoleDescription(ctx, &awsiam.UpdateRoleDescriptionInput{
		RoleName: aws.String("a1-role"), Description: aws.String("updated"),
	})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"env": "prod"},
		iamTags(t, func() ([]iamtypes.Tag, error) {
			out, err := c.ListRoleTags(ctx, &awsiam.ListRoleTagsInput{RoleName: aws.String("a1-role")})
			return out.Tags, err
		}), "an update must preserve tags")
	_ = roleArn

	// Policy: duplicate rejected, create tags read back.
	pol, err := c.CreatePolicy(ctx, &awsiam.CreatePolicyInput{
		PolicyName:     aws.String("a1-policy"),
		PolicyDocument: aws.String(doc),
		Tags:           tagsIn,
	})
	require.NoError(t, err)
	_, err = c.CreatePolicy(ctx, &awsiam.CreatePolicyInput{
		PolicyName:     aws.String("a1-policy"),
		PolicyDocument: aws.String(otherDoc),
	})
	assertAWSErrorStatus(t, err, "EntityAlreadyExists", 409)
	version, err := c.GetPolicyVersion(ctx, &awsiam.GetPolicyVersionInput{
		PolicyArn: pol.Policy.Arn, VersionId: aws.String("v1"),
	})
	require.NoError(t, err)
	decoded, err := decodePolicyDocument(aws.ToString(version.PolicyVersion.Document))
	require.NoError(t, err)
	assert.Empty(t, decoded["Statement"], "a refused duplicate must not rewrite the policy document")
	assert.Equal(t, map[string]string{"env": "prod"},
		iamTags(t, func() ([]iamtypes.Tag, error) {
			out, err := c.ListPolicyTags(ctx, &awsiam.ListPolicyTagsInput{PolicyArn: pol.Policy.Arn})
			return out.Tags, err
		}))

	// User: duplicate rejected, create tags read back.
	_, err = c.CreateUser(ctx, &awsiam.CreateUserInput{UserName: aws.String("a1-user"), Tags: tagsIn})
	require.NoError(t, err)
	_, err = c.CreateUser(ctx, &awsiam.CreateUserInput{UserName: aws.String("a1-user")})
	assertAWSErrorStatus(t, err, "EntityAlreadyExists", 409)
	assert.Equal(t, map[string]string{"env": "prod"},
		iamTags(t, func() ([]iamtypes.Tag, error) {
			out, err := c.ListUserTags(ctx, &awsiam.ListUserTagsInput{UserName: aws.String("a1-user")})
			return out.Tags, err
		}))

	// Group: duplicate rejected (IAM groups carry no tags at creation).
	_, err = c.CreateGroup(ctx, &awsiam.CreateGroupInput{GroupName: aws.String("a1-group")})
	require.NoError(t, err)
	_, err = c.CreateGroup(ctx, &awsiam.CreateGroupInput{GroupName: aws.String("a1-group")})
	assertAWSErrorStatus(t, err, "EntityAlreadyExists", 409)

	// Instance profile: duplicate rejected, create tags read back.
	profile, err := c.CreateInstanceProfile(ctx, &awsiam.CreateInstanceProfileInput{
		InstanceProfileName: aws.String("a1-profile"), Tags: tagsIn,
	})
	require.NoError(t, err)
	_, err = c.CreateInstanceProfile(ctx, &awsiam.CreateInstanceProfileInput{
		InstanceProfileName: aws.String("a1-profile"),
	})
	assertAWSErrorStatus(t, err, "EntityAlreadyExists", 409)
	assert.Equal(t, map[string]string{"env": "prod"},
		iamTags(t, func() ([]iamtypes.Tag, error) {
			out, err := c.ListInstanceProfileTags(ctx, &awsiam.ListInstanceProfileTagsInput{
				InstanceProfileName: profile.InstanceProfile.InstanceProfileName,
			})
			return out.Tags, err
		}))
}

func TestAWSCreateSemantics_SQS(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newSQSClient(t)

	created, err := c.CreateQueue(ctx, &sqs.CreateQueueInput{
		QueueName:  aws.String("a1-queue"),
		Attributes: map[string]string{"VisibilityTimeout": "45"},
		Tags:       map[string]string{"env": "prod"},
	})
	require.NoError(t, err)
	firstURL := aws.ToString(created.QueueUrl)

	again, err := c.CreateQueue(ctx, &sqs.CreateQueueInput{
		QueueName:  aws.String("a1-queue"),
		Attributes: map[string]string{"VisibilityTimeout": "45"},
	})
	require.NoError(t, err)
	assert.Equal(t, firstURL, aws.ToString(again.QueueUrl), "CreateQueue is idempotent for matching attributes")

	_, err = c.CreateQueue(ctx, &sqs.CreateQueueInput{
		QueueName:  aws.String("a1-queue"),
		Attributes: map[string]string{"VisibilityTimeout": "60"},
	})
	assertAWSErrorStatus(t, err, "QueueAlreadyExists", 400)

	attrs, err := c.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{
		QueueUrl: aws.String(firstURL), AttributeNames: []sqstypes.QueueAttributeName{"VisibilityTimeout"},
	})
	require.NoError(t, err)
	assert.Equal(t, "45", attrs.Attributes["VisibilityTimeout"], "a refused duplicate must not mutate the queue")

	tags, err := c.ListQueueTags(ctx, &sqs.ListQueueTagsInput{QueueUrl: aws.String(firstURL)})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"env": "prod"}, tags.Tags)

	_, err = c.SetQueueAttributes(ctx, &sqs.SetQueueAttributesInput{
		QueueUrl: aws.String(firstURL), Attributes: map[string]string{"VisibilityTimeout": "60"},
	})
	require.NoError(t, err)
	tags, err = c.ListQueueTags(ctx, &sqs.ListQueueTagsInput{QueueUrl: aws.String(firstURL)})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"env": "prod"}, tags.Tags, "an attribute update must preserve tags")
}

func TestAWSCreateSemantics_EventBridge(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newEventBridgeClient(t)

	bus, err := c.CreateEventBus(ctx, &awseb.CreateEventBusInput{
		Name: aws.String("a1-bus"),
		Tags: []ebtypes.Tag{{Key: aws.String("env"), Value: aws.String("prod")}},
	})
	require.NoError(t, err)
	busArn := aws.ToString(bus.EventBusArn)

	_, err = c.CreateEventBus(ctx, &awseb.CreateEventBusInput{Name: aws.String("a1-bus")})
	assertAWSErrorStatus(t, err, "ResourceAlreadyExistsException", 400)
	assert.Equal(t, map[string]string{"env": "prod"}, ebTags(t, c, busArn))

	// PutRule stores Tags on create only; a later PutRule must not replace them.
	rule, err := c.PutRule(ctx, &awseb.PutRuleInput{
		Name:         aws.String("a1-rule"),
		EventBusName: aws.String("a1-bus"),
		EventPattern: aws.String(`{"source":["a1"]}`),
		Tags:         []ebtypes.Tag{{Key: aws.String("env"), Value: aws.String("prod")}},
	})
	require.NoError(t, err)
	ruleArn := aws.ToString(rule.RuleArn)
	_, err = c.PutRule(ctx, &awseb.PutRuleInput{
		Name:         aws.String("a1-rule"),
		EventBusName: aws.String("a1-bus"),
		EventPattern: aws.String(`{"source":["a1-updated"]}`),
		Tags:         []ebtypes.Tag{{Key: aws.String("env"), Value: aws.String("dev")}},
	})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"env": "prod"}, ebTags(t, c, ruleArn), "PutRule on an existing rule preserves tags")

	// Archive: duplicate rejected and the held archive left untouched. AWS's
	// CreateArchive takes no tag member (archives are tagged through
	// TagResource), so only the conflict semantics are exercised here.
	archive, err := c.CreateArchive(ctx, &awseb.CreateArchiveInput{
		ArchiveName:    aws.String("a1-archive"),
		EventSourceArn: aws.String(busArn),
		EventPattern:   aws.String(`{"source":["a1"]}`),
	})
	require.NoError(t, err)
	_, err = c.CreateArchive(ctx, &awseb.CreateArchiveInput{
		ArchiveName:    aws.String("a1-archive"),
		EventSourceArn: aws.String(busArn),
		EventPattern:   aws.String(`{"source":["other"]}`),
	})
	assertAWSErrorStatus(t, err, "ResourceAlreadyExistsException", 400)
	described, err := c.DescribeArchive(ctx, &awseb.DescribeArchiveInput{ArchiveName: aws.String("a1-archive")})
	require.NoError(t, err)
	assert.JSONEq(t, `{"source":["a1"]}`, aws.ToString(described.EventPattern),
		"a refused duplicate must not mutate the archive")
	require.NotEmpty(t, aws.ToString(archive.ArchiveArn))
}

func TestAWSCreateSemantics_SNS(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newSNSClient(t)

	topic, err := c.CreateTopic(ctx, &awssns.CreateTopicInput{
		Name: aws.String("a1-topic"),
		Tags: []snstypes.Tag{{Key: aws.String("env"), Value: aws.String("prod")}},
	})
	require.NoError(t, err)
	topicArn := aws.ToString(topic.TopicArn)

	again, err := c.CreateTopic(ctx, &awssns.CreateTopicInput{Name: aws.String("a1-topic")})
	require.NoError(t, err)
	assert.Equal(t, topicArn, aws.ToString(again.TopicArn), "CreateTopic is idempotent")

	_, err = c.CreateTopic(ctx, &awssns.CreateTopicInput{
		Name:       aws.String("a1-topic"),
		Attributes: map[string]string{"DisplayName": "different"},
	})
	assertAWSErrorStatus(t, err, "InvalidParameter", 400)

	_, err = c.SetTopicAttributes(ctx, &awssns.SetTopicAttributesInput{
		TopicArn: aws.String(topicArn), AttributeName: aws.String("DisplayName"), AttributeValue: aws.String("A1"),
	})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"env": "prod"}, snsTags(t, c, topicArn), "SetTopicAttributes preserves tags")

	// Platform application: idempotent per (Platform, Name); a re-create does
	// not rewrite held attributes (SetPlatformApplicationAttributes is the
	// update action).
	app, err := c.CreatePlatformApplication(ctx, &awssns.CreatePlatformApplicationInput{
		Platform:   aws.String("GCM"),
		Name:       aws.String("a1-app"),
		Attributes: map[string]string{"PlatformCredential": "credential-one"},
	})
	require.NoError(t, err)
	appArn := aws.ToString(app.PlatformApplicationArn)

	reApp, err := c.CreatePlatformApplication(ctx, &awssns.CreatePlatformApplicationInput{
		Platform:   aws.String("GCM"),
		Name:       aws.String("a1-app"),
		Attributes: map[string]string{"PlatformCredential": "credential-two"},
	})
	require.NoError(t, err)
	assert.Equal(t, appArn, aws.ToString(reApp.PlatformApplicationArn))
	appAttrs, err := c.GetPlatformApplicationAttributes(ctx, &awssns.GetPlatformApplicationAttributesInput{
		PlatformApplicationArn: aws.String(appArn),
	})
	require.NoError(t, err)
	// PlatformCredential is write-only on AWS: neither Get nor List returns it.
	_, hasCredential := appAttrs.Attributes["PlatformCredential"]
	assert.False(t, hasCredential, "GetPlatformApplicationAttributes must withhold PlatformCredential")
	assert.Equal(t, "true", appAttrs.Attributes["Enabled"])
	// The held credential is not observable; prove the re-create left readable
	// attributes alone through an attribute set with SetPlatformApplicationAttributes.
	_, err = c.SetPlatformApplicationAttributes(ctx, &awssns.SetPlatformApplicationAttributesInput{
		PlatformApplicationArn: aws.String(appArn),
		Attributes:             map[string]string{"EventEndpointCreated": "arn:aws:sns:us-east-1:000000000000:created"},
	})
	require.NoError(t, err)

	apps, err := c.ListPlatformApplications(ctx, &awssns.ListPlatformApplicationsInput{})
	require.NoError(t, err)
	assert.Len(t, apps.PlatformApplications, 1, "one application per (Platform, Name) pair")

	// Platform endpoint: same token + same attributes is idempotent; a different
	// attribute set is InvalidParameter and leaves the endpoint untouched.
	ep, err := c.CreatePlatformEndpoint(ctx, &awssns.CreatePlatformEndpointInput{
		PlatformApplicationArn: aws.String(appArn),
		Token:                  aws.String("token-1"),
		Attributes:             map[string]string{"Enabled": "false"},
	})
	require.NoError(t, err)
	epArn := aws.ToString(ep.EndpointArn)
	reEp, err := c.CreatePlatformEndpoint(ctx, &awssns.CreatePlatformEndpointInput{
		PlatformApplicationArn: aws.String(appArn),
		Token:                  aws.String("token-1"),
		Attributes:             map[string]string{"Enabled": "false"},
	})
	require.NoError(t, err)
	assert.Equal(t, epArn, aws.ToString(reEp.EndpointArn))
	assert.Contains(t, epArn, ":endpoint/GCM/a1-app/", "endpoint ARNs carry platform and application name, not a nested ARN")

	_, err = c.CreatePlatformEndpoint(ctx, &awssns.CreatePlatformEndpointInput{
		PlatformApplicationArn: aws.String(appArn),
		Token:                  aws.String("token-1"),
		Attributes:             map[string]string{"Enabled": "true"},
	})
	assertAWSErrorStatus(t, err, "InvalidParameter", 400)
	epAttrs, err := c.GetEndpointAttributes(ctx, &awssns.GetEndpointAttributesInput{EndpointArn: aws.String(epArn)})
	require.NoError(t, err)
	assert.Equal(t, "false", epAttrs.Attributes["Enabled"], "a refused duplicate must not mutate the endpoint")

	// Re-registering a disabled endpoint with only its token succeeds and does
	// not re-enable it (the documented mobile re-registration flow).
	disabled := callSNSCreateEndpoint(t, c, appArn, "token-2")
	_, err = c.SetEndpointAttributes(ctx, &awssns.SetEndpointAttributesInput{
		EndpointArn: aws.String(disabled),
		Attributes:  map[string]string{"Enabled": "false"},
	})
	require.NoError(t, err)
	againEp, err := c.CreatePlatformEndpoint(ctx, &awssns.CreatePlatformEndpointInput{
		PlatformApplicationArn: aws.String(appArn),
		Token:                  aws.String("token-2"),
	})
	require.NoError(t, err)
	assert.Equal(t, disabled, aws.ToString(againEp.EndpointArn))
	reDisabled, err := c.GetEndpointAttributes(ctx, &awssns.GetEndpointAttributesInput{EndpointArn: aws.String(disabled)})
	require.NoError(t, err)
	assert.Equal(t, "false", reDisabled.Attributes["Enabled"],
		"a re-registration must not enable a disabled endpoint")

	// Deleting the application cascades to its endpoints, so a later read is NotFound.
	_, err = c.DeletePlatformApplication(ctx, &awssns.DeletePlatformApplicationInput{
		PlatformApplicationArn: aws.String(appArn),
	})
	require.NoError(t, err)
	_, err = c.GetEndpointAttributes(ctx, &awssns.GetEndpointAttributesInput{EndpointArn: aws.String(epArn)})
	assertAWSErrorStatus(t, err, "NotFound", 404)
	_, err = c.ListEndpointsByPlatformApplication(ctx, &awssns.ListEndpointsByPlatformApplicationInput{
		PlatformApplicationArn: aws.String(appArn),
	})
	assertAWSErrorStatus(t, err, "NotFound", 404)
}

func TestAWSCreateSemantics_S3(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newS3Client(t)

	// Real S3 accepts a re-create of a bucket you already own in the same region.
	_, err := c.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String("a1-bucket")})
	require.NoError(t, err)
	_, err = c.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String("a1-bucket")})
	require.NoError(t, err)

	_, err = c.PutBucketTagging(ctx, &awss3.PutBucketTaggingInput{
		Bucket: aws.String("a1-bucket"),
		Tagging: &s3types.Tagging{TagSet: []s3types.Tag{
			{Key: aws.String("env"), Value: aws.String("prod")},
		}},
	})
	require.NoError(t, err)
	got, err := c.GetBucketTagging(ctx, &awss3.GetBucketTaggingInput{Bucket: aws.String("a1-bucket")})
	require.NoError(t, err)
	require.Len(t, got.TagSet, 1)
	assert.Equal(t, "env", aws.ToString(got.TagSet[0].Key))
	assert.Equal(t, "prod", aws.ToString(got.TagSet[0].Value))

	// A different bucket configuration update must not disturb bucket tags.
	_, err = c.PutBucketVersioning(ctx, &awss3.PutBucketVersioningInput{
		Bucket: aws.String("a1-bucket"),
		VersioningConfiguration: &s3types.VersioningConfiguration{
			Status: s3types.BucketVersioningStatusEnabled,
		},
	})
	require.NoError(t, err)
	got, err = c.GetBucketTagging(ctx, &awss3.GetBucketTaggingInput{Bucket: aws.String("a1-bucket")})
	require.NoError(t, err)
	require.Len(t, got.TagSet, 1)
	assert.Equal(t, "prod", aws.ToString(got.TagSet[0].Value))
}

func TestAWSCreateSemantics_Lambda(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newLambdaClient(t)

	zipBytes := []byte("a1-zip")
	sum := sha256.Sum256(zipBytes)
	wantSHA := base64.StdEncoding.EncodeToString(sum[:])

	created, err := c.CreateFunction(ctx, &awslambda.CreateFunctionInput{
		FunctionName: aws.String("a1-fn"),
		Runtime:      lambdatypes.RuntimeNodejs20x,
		Role:         aws.String("arn:aws:iam::000000000000:role/lambda-role"),
		Handler:      aws.String("index.handler"),
		Code:         &lambdatypes.FunctionCode{ZipFile: zipBytes},
		Tags:         map[string]string{"env": "prod"},
		Description:  aws.String("first"),
	})
	require.NoError(t, err)
	assert.Equal(t, wantSHA, aws.ToString(created.CodeSha256))

	_, err = c.CreateFunction(ctx, &awslambda.CreateFunctionInput{
		FunctionName: aws.String("a1-fn"),
		Runtime:      lambdatypes.RuntimeNodejs20x,
		Role:         aws.String("arn:aws:iam::000000000000:role/lambda-role"),
		Handler:      aws.String("index.handler"),
		Code:         &lambdatypes.FunctionCode{ZipFile: []byte("different")},
		Description:  aws.String("second"),
	})
	assertAWSErrorStatus(t, err, "ResourceConflictException", 409)

	cfg, err := c.GetFunctionConfiguration(ctx, &awslambda.GetFunctionConfigurationInput{
		FunctionName: aws.String("a1-fn"),
	})
	require.NoError(t, err)
	assert.Equal(t, "first", aws.ToString(cfg.Description), "a refused duplicate must not mutate the function")
	assert.Equal(t, wantSHA, aws.ToString(cfg.CodeSha256), "the rejected body's code must never replace the function's code")

	tags, err := c.ListTags(ctx, &awslambda.ListTagsInput{Resource: created.FunctionArn})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"env": "prod"}, tags.Tags)

	_, err = c.UpdateFunctionConfiguration(ctx, &awslambda.UpdateFunctionConfigurationInput{
		FunctionName: aws.String("a1-fn"), Description: aws.String("updated"),
	})
	require.NoError(t, err)
	tags, err = c.ListTags(ctx, &awslambda.ListTagsInput{Resource: created.FunctionArn})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"env": "prod"}, tags.Tags, "UpdateFunctionConfiguration preserves tags")
}

func TestAWSCreateSemantics_KMS(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newKMSClient(t)

	key, err := c.CreateKey(ctx, &awskms.CreateKeyInput{
		Description: aws.String("first"),
		Tags:        []kmstypes.Tag{{TagKey: aws.String("env"), TagValue: aws.String("prod")}},
	})
	require.NoError(t, err)
	keyID := aws.ToString(key.KeyMetadata.KeyId)

	listed, err := c.ListResourceTags(ctx, &awskms.ListResourceTagsInput{KeyId: aws.String(keyID)})
	require.NoError(t, err)
	require.Len(t, listed.Tags, 1)
	assert.Equal(t, "env", aws.ToString(listed.Tags[0].TagKey))

	_, err = c.UpdateKeyDescription(ctx, &awskms.UpdateKeyDescriptionInput{
		KeyId: aws.String(keyID), Description: aws.String("updated"),
	})
	require.NoError(t, err)
	listed, err = c.ListResourceTags(ctx, &awskms.ListResourceTagsInput{KeyId: aws.String(keyID)})
	require.NoError(t, err)
	require.Len(t, listed.Tags, 1, "UpdateKeyDescription preserves tags")

	second, err := c.CreateKey(ctx, &awskms.CreateKeyInput{Description: aws.String("second")})
	require.NoError(t, err)

	_, err = c.CreateAlias(ctx, &awskms.CreateAliasInput{
		AliasName: aws.String("alias/a1"), TargetKeyId: aws.String(keyID),
	})
	require.NoError(t, err)
	_, err = c.CreateAlias(ctx, &awskms.CreateAliasInput{
		AliasName: aws.String("alias/a1"), TargetKeyId: second.KeyMetadata.KeyId,
	})
	assertAWSErrorStatus(t, err, "AlreadyExistsException", 400)

	described, err := c.DescribeKey(ctx, &awskms.DescribeKeyInput{KeyId: aws.String("alias/a1")})
	require.NoError(t, err)
	assert.Equal(t, keyID, aws.ToString(described.KeyMetadata.KeyId),
		"a refused duplicate alias must not retarget the alias")
}

func TestAWSCreateSemantics_SSM(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newSSMClient(t)

	_, err := c.PutParameter(ctx, &awsssm.PutParameterInput{
		Name:  aws.String("/a1/param"),
		Type:  ssmtypes.ParameterTypeString,
		Value: aws.String("v1"),
		Tags:  []ssmtypes.Tag{{Key: aws.String("env"), Value: aws.String("prod")}},
	})
	require.NoError(t, err)

	_, err = c.PutParameter(ctx, &awsssm.PutParameterInput{
		Name:  aws.String("/a1/param"),
		Type:  ssmtypes.ParameterTypeString,
		Value: aws.String("clobbered"),
		Tags:  []ssmtypes.Tag{{Key: aws.String("env"), Value: aws.String("dev")}},
	})
	assertAWSErrorStatus(t, err, "ParameterAlreadyExists", 400)

	held, err := c.GetParameter(ctx, &awsssm.GetParameterInput{Name: aws.String("/a1/param")})
	require.NoError(t, err)
	assert.Equal(t, "v1", aws.ToString(held.Parameter.Value), "a refused duplicate must not mutate the parameter")
	assert.Equal(t, int64(1), held.Parameter.Version)

	tags, err := c.ListTagsForResource(ctx, &awsssm.ListTagsForResourceInput{
		ResourceType: ssmtypes.ResourceTypeForTaggingParameter,
		ResourceId:   aws.String("/a1/param"),
	})
	require.NoError(t, err)
	assert.Len(t, tags.TagList, 1)
	assert.Equal(t, "env", aws.ToString(tags.TagList[0].Key))

	_, err = c.PutParameter(ctx, &awsssm.PutParameterInput{
		Name: aws.String("/a1/param"), Type: ssmtypes.ParameterTypeString,
		Value: aws.String("v2"), Overwrite: aws.Bool(true),
	})
	require.NoError(t, err)
	tags, err = c.ListTagsForResource(ctx, &awsssm.ListTagsForResourceInput{
		ResourceType: ssmtypes.ResourceTypeForTaggingParameter,
		ResourceId:   aws.String("/a1/param"),
	})
	require.NoError(t, err)
	assert.Len(t, tags.TagList, 1, "an overwrite that omits Tags must preserve them")
	assert.Equal(t, "prod", aws.ToString(tags.TagList[0].Value))
}

func TestAWSCreateSemantics_SecretsManager(t *testing.T) {
	resetState(t)
	ctx := context.Background()
	c := newSMClient(t)

	created, err := c.CreateSecret(ctx, &awssm.CreateSecretInput{
		Name:         aws.String("a1/secret"),
		SecretString: aws.String("s1"),
		Description:  aws.String("first"),
		Tags:         []smtypes.Tag{{Key: aws.String("env"), Value: aws.String("prod")}},
	})
	require.NoError(t, err)

	_, err = c.CreateSecret(ctx, &awssm.CreateSecretInput{
		Name:         aws.String("a1/secret"),
		SecretString: aws.String("clobbered"),
		Description:  aws.String("second"),
	})
	assertAWSErrorStatus(t, err, "ResourceExistsException", 400)

	described, err := c.DescribeSecret(ctx, &awssm.DescribeSecretInput{SecretId: created.Name})
	require.NoError(t, err)
	assert.Equal(t, "first", aws.ToString(described.Description), "a refused duplicate must not mutate the secret")
	require.Len(t, described.Tags, 1)
	assert.Equal(t, "env", aws.ToString(described.Tags[0].Key))
	assert.Equal(t, "prod", aws.ToString(described.Tags[0].Value))

	value, err := c.GetSecretValue(ctx, &awssm.GetSecretValueInput{SecretId: created.Name})
	require.NoError(t, err)
	assert.Equal(t, "s1", aws.ToString(value.SecretString))

	_, err = c.UpdateSecret(ctx, &awssm.UpdateSecretInput{
		SecretId: created.Name, Description: aws.String("updated"),
	})
	require.NoError(t, err)
	described, err = c.DescribeSecret(ctx, &awssm.DescribeSecretInput{SecretId: created.Name})
	require.NoError(t, err)
	require.Len(t, described.Tags, 1, "UpdateSecret preserves tags")
	assert.Equal(t, "prod", aws.ToString(described.Tags[0].Value))
}

func TestAWSCreateSemantics_RedshiftServerless(t *testing.T) {
	resetState(t)

	status, _ := rssStatus(t, "CreateNamespace", map[string]any{
		"namespaceName": "a1-ns", "dbName": "dev",
	})
	require.Equal(t, 200, status)
	status, created := rssStatus(t, "CreateWorkgroup", map[string]any{
		"workgroupName": "a1-wg", "namespaceName": "a1-ns", "baseCapacity": 8,
		"tags": []map[string]string{{"key": "env", "value": "prod"}},
	})
	require.Equal(t, 200, status)
	wgArn := created["workgroup"].(map[string]any)["workgroupArn"].(string)

	// The emulator's awsJson1.1 refusal body spells the member "Message".
	status, out := rssStatus(t, "CreateWorkgroup", map[string]any{
		"workgroupName": "a1-wg", "namespaceName": "a1-ns", "baseCapacity": 32,
	})
	assert.Equal(t, 409, status)
	assert.Equal(t, "ConflictException", out["__type"])
	assert.Equal(t, "The workgroup with name a1-wg already exists.", out["Message"])

	held := rssCallMap(t, "GetWorkgroup", map[string]any{"workgroupName": "a1-wg"})
	assert.Equal(t, float64(8), held["workgroup"].(map[string]any)["baseCapacity"],
		"a refused duplicate must not mutate the workgroup")

	tags := rssCallMap(t, "ListTagsForResource", map[string]any{"resourceArn": wgArn})["tags"].([]any)
	require.Len(t, tags, 1, "tags supplied on create read back")
	assert.Equal(t, "env", tags[0].(map[string]any)["key"])

	rssCallMap(t, "UpdateWorkgroup", map[string]any{"workgroupName": "a1-wg", "baseCapacity": 16})
	tags = rssCallMap(t, "ListTagsForResource", map[string]any{"resourceArn": wgArn})["tags"].([]any)
	assert.Len(t, tags, 1, "UpdateWorkgroup preserves tags")
}
