package iam_test

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsiam "github.com/aws/aws-sdk-go-v2/service/iam"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	awssts "github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCrossAccountAndServicePrincipalResourcePolicies(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	instanceID := fmt.Sprintf("iam-accept-xacct-%d", os.Getpid())
	port, err := freePort()
	require.NoError(t, err)
	t.Cleanup(func() {
		os.RemoveAll(filepath.Join(os.TempDir(), "jaiscloud-"+instanceID))
	})

	// Bootstrap account 222222222222 while authentication flags are off. The
	// 12-digit access key routes the request to that account; the created IAM
	// users and real AKIA access keys persist into the restarted server.
	boot, err := startServerAt(port, dir, instanceID, true)
	require.NoError(t, err)
	t.Cleanup(func() { boot.stop(true) })
	bRoot := boot.clients(t, testCreds{AccessKeyID: "222222222222", SecretAccessKey: "bootstrap-secret"})
	_, err = bRoot.IAM().CreateUser(ctx, &awsiam.CreateUserInput{UserName: aws.String("cross-sender")})
	require.NoError(t, err)
	_, err = bRoot.IAM().PutUserPolicy(ctx, &awsiam.PutUserPolicyInput{
		UserName:   aws.String("cross-sender"),
		PolicyName: aws.String("cross-actions"),
		PolicyDocument: aws.String(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow",` +
			`"Action":["sqs:SendMessage","s3:GetObject","sns:Publish"],"Resource":"*"}]}`),
	})
	require.NoError(t, err)
	senderKey, err := bRoot.IAM().CreateAccessKey(ctx, &awsiam.CreateAccessKeyInput{UserName: aws.String("cross-sender")})
	require.NoError(t, err)
	crossSender := testCreds{
		AccessKeyID:     aws.ToString(senderKey.AccessKey.AccessKeyId),
		SecretAccessKey: aws.ToString(senderKey.AccessKey.SecretAccessKey),
	}

	_, err = bRoot.IAM().CreateUser(ctx, &awsiam.CreateUserInput{UserName: aws.String("cross-no-identity")})
	require.NoError(t, err)
	noIdentityKey, err := bRoot.IAM().CreateAccessKey(ctx, &awsiam.CreateAccessKeyInput{UserName: aws.String("cross-no-identity")})
	require.NoError(t, err)
	noIdentity := testCreds{
		AccessKeyID:     aws.ToString(noIdentityKey.AccessKey.AccessKeyId),
		SecretAccessKey: aws.ToString(noIdentityKey.AccessKey.SecretAccessKey),
	}
	boot.stop(true)

	hard, err := startServerAt(port, dir, instanceID, true, "--aws-validate-signatures", "--aws-iam-enforcement")
	require.NoError(t, err)
	t.Cleanup(func() { hard.stop(true) })
	root := hard.root(t)

	// The restarted server authenticates the persisted account-B credential.
	gci, err := hard.clients(t, crossSender).STS().GetCallerIdentity(ctx, nil)
	require.NoError(t, err)
	assert.Equal(t, "222222222222", aws.ToString(gci.Account))
	assert.Contains(t, aws.ToString(gci.Arn), "user/cross-sender")

	// ─── Cross-account SQS ────────────────────────────────────────────────
	qOut, err := root.SQS().CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String("cross-queue")})
	require.NoError(t, err)
	queueURL := aws.ToString(qOut.QueueUrl)
	queueARN := "arn:aws:sqs:us-east-1:000000000000:cross-queue"
	setQueuePolicy := func(policy string) {
		t.Helper()
		_, err := root.SQS().SetQueueAttributes(ctx, &sqs.SetQueueAttributesInput{
			QueueUrl: aws.String(queueURL), Attributes: map[string]string{"Policy": policy},
		})
		require.NoError(t, err)
	}
	setQueuePolicy(policyDoc(fmt.Sprintf(`{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"sqs:SendMessage","Resource":%q}`, queueARN)))

	// Identity allow (account B) + resource policy allow (account A) => allowed.
	_, err = hard.clients(t, crossSender).SQS().SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl: aws.String(queueURL), MessageBody: aws.String("from-account-b"),
	})
	require.NoError(t, err)

	// Cross-account requires an identity allow even when the resource policy
	// delegates to the caller account.
	_, err = hard.clients(t, noIdentity).SQS().SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl: aws.String(queueURL), MessageBody: aws.String("no-identity"),
	})
	requireAPIError(t, err, 400, "AccessDeniedException", "sqs:SendMessage")

	// Explicit deny in the resource policy wins over the identity allow.
	setQueuePolicy(policyDoc(
		fmt.Sprintf(`{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"sqs:SendMessage","Resource":%q}`, queueARN),
		fmt.Sprintf(`{"Effect":"Deny","Principal":"*","Action":"sqs:SendMessage","Resource":%q}`, queueARN),
	))
	_, err = hard.clients(t, crossSender).SQS().SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl: aws.String(queueURL), MessageBody: aws.String("explicit-deny"),
	})
	requireAPIError(t, err, 400, "AccessDeniedException", "explicit deny in a resource-based policy", "sqs:SendMessage")
	// Restore the allow policy and confirm the earlier message was delivered.
	setQueuePolicy(policyDoc(fmt.Sprintf(`{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"sqs:SendMessage","Resource":%q}`, queueARN)))
	recvOut, err := root.SQS().ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl: aws.String(queueURL), MaxNumberOfMessages: 1,
	})
	require.NoError(t, err)
	require.NotEmpty(t, recvOut.Messages)
	assert.Equal(t, "from-account-b", aws.ToString(recvOut.Messages[0].Body))

	// ─── Cross-account S3 ─────────────────────────────────────────────────
	const bucket = "iam-cross-bucket"
	_, err = root.S3().CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)
	_, err = root.S3().PutObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("doc"), Body: strings.NewReader("cross-object"),
	})
	require.NoError(t, err)
	_, err = root.S3().PutBucketPolicy(ctx, &awss3.PutBucketPolicyInput{
		Bucket: aws.String(bucket),
		Policy: aws.String(policyDoc(fmt.Sprintf(
			`{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::%s/*"}`, bucket))),
	})
	require.NoError(t, err)

	// Identity allow + bucket-policy allow => allowed.
	objOut, err := hard.clients(t, crossSender).S3().GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("doc"),
	})
	require.NoError(t, err)
	data, err := io.ReadAll(objOut.Body)
	objOut.Body.Close()
	require.NoError(t, err)
	assert.Equal(t, "cross-object", string(data))

	// Bucket policy allow alone is insufficient without an identity allow.
	_, err = hard.clients(t, noIdentity).S3().GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("doc"),
	})
	requireAPIError(t, err, 403, "AccessDenied", "s3:GetObject")

	// Identity allow alone is insufficient without a bucket policy allow.
	const privateBucket = "iam-cross-private"
	_, err = root.S3().CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String(privateBucket)})
	require.NoError(t, err)
	_, err = root.S3().PutObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String(privateBucket), Key: aws.String("doc"), Body: strings.NewReader("private"),
	})
	require.NoError(t, err)
	_, err = hard.clients(t, crossSender).S3().GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String(privateBucket), Key: aws.String("doc"),
	})
	requireAPIError(t, err, 403, "AccessDenied", "s3:GetObject")

	// ─── Cross-account SNS ────────────────────────────────────────────────
	topicOut, err := root.SNS().CreateTopic(ctx, &sns.CreateTopicInput{Name: aws.String("cross-topic")})
	require.NoError(t, err)
	crossTopicARN := aws.ToString(topicOut.TopicArn)
	_, err = root.SNS().SetTopicAttributes(ctx, &sns.SetTopicAttributesInput{
		TopicArn:      aws.String(crossTopicARN),
		AttributeName: aws.String("Policy"),
		AttributeValue: aws.String(policyDoc(fmt.Sprintf(
			`{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"sns:Publish","Resource":%q}`, crossTopicARN))),
	})
	require.NoError(t, err)
	_, err = hard.clients(t, crossSender).SNS().Publish(ctx, &sns.PublishInput{
		TopicArn: aws.String(crossTopicARN), Message: aws.String("cross-publish"),
	})
	require.NoError(t, err)
	_, err = root.SNS().SetTopicAttributes(ctx, &sns.SetTopicAttributesInput{
		TopicArn:      aws.String(crossTopicARN),
		AttributeName: aws.String("Policy"),
		AttributeValue: aws.String(policyDoc(fmt.Sprintf(
			`{"Effect":"Deny","Principal":"*","Action":"sns:Publish","Resource":%q}`, crossTopicARN))),
	})
	require.NoError(t, err)
	_, err = hard.clients(t, crossSender).SNS().Publish(ctx, &sns.PublishInput{
		TopicArn: aws.String(crossTopicARN), Message: aws.String("cross-denied"),
	})
	requireAPIError(t, err, 403, "AuthorizationError", "explicit deny in a resource-based policy", "sns:Publish")

	// ─── Service principal with SourceArn/SourceAccount conditions ────────
	spTopicOut, err := root.SNS().CreateTopic(ctx, &sns.CreateTopicInput{Name: aws.String("sp-topic")})
	require.NoError(t, err)
	spTopicARN := aws.ToString(spTopicOut.TopicArn)
	allowQueueOut, err := root.SQS().CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String("sp-allow-queue")})
	require.NoError(t, err)
	allowQueueURL := aws.ToString(allowQueueOut.QueueUrl)
	allowQueueARN := "arn:aws:sqs:us-east-1:000000000000:sp-allow-queue"
	_, err = root.SQS().SetQueueAttributes(ctx, &sqs.SetQueueAttributesInput{
		QueueUrl: aws.String(allowQueueURL),
		Attributes: map[string]string{"Policy": policyDoc(fmt.Sprintf(
			`{"Effect":"Allow","Principal":{"Service":"sns.amazonaws.com"},"Action":"sqs:SendMessage","Resource":%q,`+
				`"Condition":{"StringEquals":{"aws:SourceArn":%q,"aws:SourceAccount":"000000000000"}}}`, allowQueueARN, spTopicARN))},
	})
	require.NoError(t, err)
	_, err = root.SNS().Subscribe(ctx, &sns.SubscribeInput{
		TopicArn: aws.String(spTopicARN), Protocol: aws.String("sqs"), Endpoint: aws.String(allowQueueARN),
	})
	require.NoError(t, err)
	_, err = root.SNS().Publish(ctx, &sns.PublishInput{
		TopicArn: aws.String(spTopicARN), Message: aws.String("service-allowed"),
	})
	require.NoError(t, err)
	msgOut, err := root.SQS().ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl: aws.String(allowQueueURL), MaxNumberOfMessages: 1,
	})
	require.NoError(t, err)
	require.NotEmpty(t, msgOut.Messages, "matching service-principal policy should deliver SNS->SQS")
	assert.Contains(t, aws.ToString(msgOut.Messages[0].Body), "service-allowed")

	spDenyTopicOut, err := root.SNS().CreateTopic(ctx, &sns.CreateTopicInput{Name: aws.String("sp-deny-topic")})
	require.NoError(t, err)
	spDenyTopicARN := aws.ToString(spDenyTopicOut.TopicArn)
	denyQueueOut, err := root.SQS().CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String("sp-deny-queue")})
	require.NoError(t, err)
	denyQueueURL := aws.ToString(denyQueueOut.QueueUrl)
	denyQueueARN := "arn:aws:sqs:us-east-1:000000000000:sp-deny-queue"
	_, err = root.SQS().SetQueueAttributes(ctx, &sqs.SetQueueAttributesInput{
		QueueUrl: aws.String(denyQueueURL),
		Attributes: map[string]string{"Policy": policyDoc(fmt.Sprintf(
			`{"Effect":"Allow","Principal":{"Service":"sns.amazonaws.com"},"Action":"sqs:SendMessage","Resource":%q,`+
				`"Condition":{"StringEquals":{"aws:SourceArn":"arn:aws:sns:us-east-1:000000000000:some-other-topic","aws:SourceAccount":"000000000000"}}}`, denyQueueARN))},
	})
	require.NoError(t, err)
	_, err = root.SNS().Subscribe(ctx, &sns.SubscribeInput{
		TopicArn: aws.String(spDenyTopicARN), Protocol: aws.String("sqs"), Endpoint: aws.String(denyQueueARN),
	})
	require.NoError(t, err)
	_, err = root.SNS().Publish(ctx, &sns.PublishInput{
		TopicArn: aws.String(spDenyTopicARN), Message: aws.String("service-denied"),
	})
	require.NoError(t, err)
	deniedMsgOut, err := root.SQS().ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl: aws.String(denyQueueURL), MaxNumberOfMessages: 1, WaitTimeSeconds: 0,
	})
	require.NoError(t, err)
	assert.Empty(t, deniedMsgOut.Messages, "mismatched aws:SourceArn must refuse SNS->SQS delivery")
}

func TestPersistentSTSSessionSurvivesRestartAndExpires(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	port, err := freePort()
	require.NoError(t, err)
	instanceID := fmt.Sprintf("iam-accept-sts-%d-%d", os.Getpid(), port)
	t.Cleanup(func() {
		os.RemoveAll(filepath.Join(os.TempDir(), "jaiscloud-"+instanceID))
	})
	flags := []string{"--aws-validate-signatures", "--aws-iam-enforcement"}

	first, err := startServerAt(port, dir, instanceID, true, flags...)
	require.NoError(t, err)
	t.Cleanup(func() { first.stop(true) })
	_, userCreds := first.createUser(t, "sts-restart-user",
		inline("list-users", allowPolicy("iam:ListUsers", "*")))
	sessionOut, err := first.clients(t, userCreds).STS().GetSessionToken(ctx, &awssts.GetSessionTokenInput{
		DurationSeconds: aws.Int32(900),
	})
	require.NoError(t, err)
	require.NotNil(t, sessionOut.Credentials)
	require.NotNil(t, sessionOut.Credentials.Expiration)
	expiration := *sessionOut.Credentials.Expiration
	sessionCreds := testCreds{
		AccessKeyID:     aws.ToString(sessionOut.Credentials.AccessKeyId),
		SecretAccessKey: aws.ToString(sessionOut.Credentials.SecretAccessKey),
		SessionToken:    aws.ToString(sessionOut.Credentials.SessionToken),
	}
	_, err = first.clients(t, sessionCreds).IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	require.NoError(t, err)
	first.stop(true)

	second, err := startServerAt(port, dir, instanceID, true, flags...)
	require.NoError(t, err)
	t.Cleanup(func() { second.stop(true) })

	// Both the static IAM access key and the STS session survive restart.
	_, err = second.clients(t, userCreds).IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	require.NoError(t, err)
	_, err = second.clients(t, sessionCreds).IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	require.NoError(t, err)

	// Advancing the emulator clock past the persisted expiration rejects the session.
	second.postClock(t, expiration.Add(time.Second))
	_, err = second.clients(t, sessionCreds).IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	requireAPIError(t, err, 403, "ExpiredTokenException")
}
