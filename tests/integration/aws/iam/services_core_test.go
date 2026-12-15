package iam_test

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscwl "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	awsdynamo "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamotypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	awsevents "github.com/aws/aws-sdk-go-v2/service/eventbridge"
	ebtypes "github.com/aws/aws-sdk-go-v2/service/eventbridge/types"
	awsiam "github.com/aws/aws-sdk-go-v2/service/iam"
	awskinesis "github.com/aws/aws-sdk-go-v2/service/kinesis"
	awskms "github.com/aws/aws-sdk-go-v2/service/kms"
	awslambda "github.com/aws/aws-sdk-go-v2/service/lambda"
	lambdatypes "github.com/aws/aws-sdk-go-v2/service/lambda/types"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	awssm "github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	awssfn "github.com/aws/aws-sdk-go-v2/service/sfn"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	awsssm "github.com/aws/aws-sdk-go-v2/service/ssm"
	"github.com/aws/aws-sdk-go-v2/service/ssm/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestS3EnforcementAllowDenyAndExplicitDeny(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)
	const bucket = "iam-accept-s3"
	_, err := root.S3().CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)
	for key, body := range map[string]string{"allowed.txt": "allowed-body", "secret/locked.txt": "secret-body"} {
		_, err = root.S3().PutObject(ctx, &awss3.PutObjectInput{
			Bucket: aws.String(bucket), Key: aws.String(key), Body: strings.NewReader(body),
		})
		require.NoError(t, err)
	}

	_, noDeny := hardEnv.createUser(t, "s3-reader",
		inline("read-object", allowPolicy("s3:GetObject", "arn:aws:s3:::"+bucket+"/*")))
	_, deniedCreds := hardEnv.createUser(t, "s3-denied")
	_, explicitCreds := hardEnv.createUser(t, "s3-explicit",
		inline("allow-deny", allowDenyPolicy("s3:*", "*", "s3:GetObject", "arn:aws:s3:::"+bucket+"/secret/*")))

	// Allow.
	allowedClients := hardEnv.clients(t, noDeny)
	out, err := allowedClients.S3().GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("allowed.txt")})
	require.NoError(t, err)
	data, err := io.ReadAll(out.Body)
	out.Body.Close()
	require.NoError(t, err)
	assert.Equal(t, "allowed-body", string(data))

	// Deny (implicit) with protocol-correct S3 XML envelope.
	_, err = hardEnv.clients(t, deniedCreds).S3().GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("allowed.txt")})
	requireAPIError(t, err, 403, "AccessDenied", "s3:GetObject", "not authorized")
	// The allowed user may not mutate objects.
	_, err = allowedClients.S3().PutObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String("denied.txt"), Body: strings.NewReader("x"),
	})
	requireAPIError(t, err, 403, "AccessDenied", "s3:PutObject")

	// Explicit deny wins over a wildcard allow.
	_, err = hardEnv.clients(t, explicitCreds).S3().GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("secret/locked.txt")})
	requireAPIError(t, err, 403, "AccessDenied", "explicit deny", "s3:GetObject")
	// The wildcard allow still covers other objects for the same user.
	_, err = hardEnv.clients(t, explicitCreds).S3().GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("allowed.txt")})
	require.NoError(t, err)
}

func TestSQSEnforcementAllowDenyAndExplicitDeny(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)
	qOut, err := root.SQS().CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String("iam-orders")})
	require.NoError(t, err)
	queueURL := aws.ToString(qOut.QueueUrl)
	queueARN := "arn:aws:sqs:us-east-1:000000000000:iam-orders"

	_, allowedCreds := hardEnv.createUser(t, "sqs-sender",
		inline("send", allowPolicy("sqs:SendMessage", queueARN)))
	_, deniedCreds := hardEnv.createUser(t, "sqs-denied")
	_, explicitCreds := hardEnv.createUser(t, "sqs-explicit",
		inline("allow-deny", allowDenyPolicy("sqs:*", "*", "sqs:SendMessage", queueARN)))

	_, err = hardEnv.clients(t, allowedCreds).SQS().SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl: aws.String(queueURL), MessageBody: aws.String("allowed"),
	})
	require.NoError(t, err)
	// Receiving is a separate action not granted by the send-only policy.
	_, err = hardEnv.clients(t, allowedCreds).SQS().ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: aws.String(queueURL)})
	requireAPIError(t, err, 400, "AccessDeniedException", "sqs:ReceiveMessage")

	_, err = hardEnv.clients(t, deniedCreds).SQS().SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl: aws.String(queueURL), MessageBody: aws.String("denied"),
	})
	requireAPIError(t, err, 400, "AccessDeniedException", "sqs:SendMessage", "not authorized")

	_, err = hardEnv.clients(t, explicitCreds).SQS().SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl: aws.String(queueURL), MessageBody: aws.String("explicit"),
	})
	requireAPIError(t, err, 400, "AccessDeniedException", "explicit deny", "sqs:SendMessage")
}

func TestSNSEnforcementAllowDenyAndExplicitDeny(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)
	tOut, err := root.SNS().CreateTopic(ctx, &sns.CreateTopicInput{Name: aws.String("iam-events")})
	require.NoError(t, err)
	topicARN := aws.ToString(tOut.TopicArn)
	// Replace the default topic policy (which grants same-account principals by
	// wildcard) with an account-root delegation statement so identity policies
	// and explicit denies decide access.
	_, err = root.SNS().SetTopicAttributes(ctx, &sns.SetTopicAttributesInput{
		TopicArn:       aws.String(topicARN),
		AttributeName:  aws.String("Policy"),
		AttributeValue: aws.String(policyDoc(fmt.Sprintf(`{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:root"},"Action":"sns:Publish","Resource":%q}`, topicARN))),
	})
	require.NoError(t, err)

	_, allowedCreds := hardEnv.createUser(t, "sns-publisher",
		inline("publish", allowPolicy("sns:Publish", topicARN)))
	_, deniedCreds := hardEnv.createUser(t, "sns-denied")
	_, explicitCreds := hardEnv.createUser(t, "sns-explicit",
		inline("allow-deny", allowDenyPolicy("sns:*", "*", "sns:Publish", topicARN)))

	_, err = hardEnv.clients(t, allowedCreds).SNS().Publish(ctx, &sns.PublishInput{
		TopicArn: aws.String(topicARN), Message: aws.String("hello"),
	})
	require.NoError(t, err)

	_, err = hardEnv.clients(t, deniedCreds).SNS().Publish(ctx, &sns.PublishInput{
		TopicArn: aws.String(topicARN), Message: aws.String("denied"),
	})
	requireAPIError(t, err, 403, "AuthorizationError", "sns:Publish", "not authorized")

	_, err = hardEnv.clients(t, explicitCreds).SNS().Publish(ctx, &sns.PublishInput{
		TopicArn: aws.String(topicARN), Message: aws.String("explicit"),
	})
	requireAPIError(t, err, 403, "AuthorizationError", "explicit deny", "sns:Publish")
}

func TestDynamoDBEnforcementAllowDenyAndExplicitDeny(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)
	const table = "iam-table"
	_, err := root.Dynamo().CreateTable(ctx, &awsdynamo.CreateTableInput{
		TableName: aws.String(table),
		KeySchema: []dynamotypes.KeySchemaElement{
			{AttributeName: aws.String("id"), KeyType: dynamotypes.KeyTypeHash},
		},
		AttributeDefinitions: []dynamotypes.AttributeDefinition{
			{AttributeName: aws.String("id"), AttributeType: dynamotypes.ScalarAttributeTypeS},
		},
		BillingMode: dynamotypes.BillingModePayPerRequest,
	})
	require.NoError(t, err)
	tableARN := "arn:aws:dynamodb:us-east-1:000000000000:table/" + table

	_, allowedCreds := hardEnv.createUser(t, "ddb-writer",
		inline("put", allowPolicy("dynamodb:PutItem", tableARN)))
	_, deniedCreds := hardEnv.createUser(t, "ddb-denied")
	_, explicitCreds := hardEnv.createUser(t, "ddb-explicit",
		inline("allow-deny", allowDenyPolicy("dynamodb:*", "*", "dynamodb:PutItem", tableARN)))

	put := func(creds testCreds) error {
		_, err := hardEnv.clients(t, creds).Dynamo().PutItem(ctx, &awsdynamo.PutItemInput{
			TableName: aws.String(table),
			Item: map[string]dynamotypes.AttributeValue{
				"id": &dynamotypes.AttributeValueMemberS{Value: "1"},
			},
		})
		return err
	}
	require.NoError(t, put(allowedCreds))
	// GetItem is not granted by the put-only policy.
	_, err = hardEnv.clients(t, allowedCreds).Dynamo().GetItem(ctx, &awsdynamo.GetItemInput{
		TableName: aws.String(table),
		Key: map[string]dynamotypes.AttributeValue{
			"id": &dynamotypes.AttributeValueMemberS{Value: "1"},
		},
	})
	requireAPIError(t, err, 400, "AccessDeniedException", "dynamodb:GetItem")

	requireAPIError(t, put(deniedCreds), 400, "AccessDeniedException", "dynamodb:PutItem", "not authorized")
	requireAPIError(t, put(explicitCreds), 400, "AccessDeniedException", "explicit deny", "dynamodb:PutItem")
}

func TestKinesisEnforcementAllowDenyAndExplicitDeny(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)
	const stream = "iam-stream"
	_, err := root.Kinesis().CreateStream(ctx, &awskinesis.CreateStreamInput{
		StreamName: aws.String(stream), ShardCount: aws.Int32(1),
	})
	require.NoError(t, err)
	streamARN := "arn:aws:kinesis:us-east-1:000000000000:stream/" + stream

	_, allowedCreds := hardEnv.createUser(t, "kinesis-writer",
		inline("put", allowPolicy("kinesis:PutRecord", streamARN)))
	_, deniedCreds := hardEnv.createUser(t, "kinesis-denied")
	_, explicitCreds := hardEnv.createUser(t, "kinesis-explicit",
		inline("allow-deny", allowDenyPolicy("kinesis:*", "*", "kinesis:PutRecord", streamARN)))

	put := func(creds testCreds, data string) error {
		_, err := hardEnv.clients(t, creds).Kinesis().PutRecord(ctx, &awskinesis.PutRecordInput{
			StreamName: aws.String(stream), PartitionKey: aws.String("pk"),
			Data: []byte(data),
		})
		return err
	}
	require.NoError(t, put(allowedCreds, "allowed"))
	requireAPIError(t, put(deniedCreds, "denied"), 400, "AccessDeniedException", "kinesis:PutRecord", "not authorized")
	requireAPIError(t, put(explicitCreds, "explicit"), 400, "AccessDeniedException", "explicit deny", "kinesis:PutRecord")
}

func TestSecretsManagerEnforcementAllowDenyAndExplicitDeny(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)
	secretOut, err := root.Secrets().CreateSecret(ctx, &awssm.CreateSecretInput{
		Name: aws.String("iam/secret"), SecretString: aws.String("secret-value"),
	})
	require.NoError(t, err)
	secretARN := aws.ToString(secretOut.ARN)

	_, allowedCreds := hardEnv.createUser(t, "secret-reader",
		inline("get", allowPolicy("secretsmanager:GetSecretValue", secretARN)))
	_, deniedCreds := hardEnv.createUser(t, "secret-denied")
	_, explicitCreds := hardEnv.createUser(t, "secret-explicit",
		inline("allow-deny", allowDenyPolicy("secretsmanager:*", "*", "secretsmanager:GetSecretValue", secretARN)))

	get := func(creds testCreds) error {
		_, err := hardEnv.clients(t, creds).Secrets().GetSecretValue(ctx, &awssm.GetSecretValueInput{
			SecretId: aws.String("iam/secret"),
		})
		return err
	}
	require.NoError(t, get(allowedCreds))
	requireAPIError(t, get(deniedCreds), 400, "AccessDeniedException", "secretsmanager:GetSecretValue", "not authorized")
	requireAPIError(t, get(explicitCreds), 400, "AccessDeniedException", "explicit deny", "secretsmanager:GetSecretValue")
}

func TestSSMParameterStoreEnforcementAllowDenyAndExplicitDeny(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)
	_, err := root.SSM().PutParameter(ctx, &awsssm.PutParameterInput{
		Name: aws.String("/iam/param"), Value: aws.String("v"), Type: types.ParameterTypeString, Overwrite: aws.Bool(true),
	})
	require.NoError(t, err)
	paramARN := "arn:aws:ssm:us-east-1:000000000000:parameter/iam/param"

	_, allowedCreds := hardEnv.createUser(t, "ssm-reader",
		inline("get", allowPolicy("ssm:GetParameter", paramARN)))
	_, deniedCreds := hardEnv.createUser(t, "ssm-denied")
	_, explicitCreds := hardEnv.createUser(t, "ssm-explicit",
		inline("allow-deny", allowDenyPolicy("ssm:*", "*", "ssm:GetParameter", paramARN)))

	get := func(creds testCreds) error {
		_, err := hardEnv.clients(t, creds).SSM().GetParameter(ctx, &awsssm.GetParameterInput{Name: aws.String("/iam/param")})
		return err
	}
	require.NoError(t, get(allowedCreds))
	requireAPIError(t, get(deniedCreds), 400, "AccessDeniedException", "ssm:GetParameter", "not authorized")
	requireAPIError(t, get(explicitCreds), 400, "AccessDeniedException", "explicit deny", "ssm:GetParameter")
}

func TestSSMParameterStoreGetParametersByPathPerParameterEnforcement(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)
	for _, name := range []string{"/iam/path/a", "/iam/path/b", "/iam/path/c", "/iam/path/d", "/iam/path/e"} {
		_, err := root.SSM().PutParameter(ctx, &awsssm.PutParameterInput{
			Name: aws.String(name), Value: aws.String("v-" + name), Type: types.ParameterTypeString, Overwrite: aws.Bool(true),
		})
		require.NoError(t, err)
	}
	prefix := "arn:aws:ssm:us-east-1:000000000000:parameter/iam/path/"
	_, creds := hardEnv.createUser(t, "ssm-path-reader",
		inline("path-deny", allowDenyPolicy("ssm:GetParametersByPath", prefix+"*", "ssm:GetParametersByPath", prefix+"c")))
	client := hardEnv.clients(t, creds).SSM()

	var all []string
	var next *string
	for {
		out, err := client.GetParametersByPath(ctx, &awsssm.GetParametersByPathInput{
			Path: aws.String("/iam/path/"), Recursive: aws.Bool(true), MaxResults: aws.Int32(2), NextToken: next,
		})
		require.NoError(t, err)
		for _, p := range out.Parameters {
			all = append(all, aws.ToString(p.Name))
		}
		if out.NextToken == nil || aws.ToString(out.NextToken) == "" {
			break
		}
		next = out.NextToken
	}
	require.Equal(t, []string{"/iam/path/a", "/iam/path/b", "/iam/path/d", "/iam/path/e"}, all)

	_, err := client.GetParametersByPath(ctx, &awsssm.GetParametersByPathInput{
		Path: aws.String("/iam/other/"),
	})
	requireAPIError(t, err, 400, "AccessDeniedException", "ssm:GetParametersByPath")

	_, err = client.GetParametersByPath(ctx, &awsssm.GetParametersByPathInput{
		Path: aws.String("/iam/path/"), Recursive: aws.Bool(true),
		ParameterFilters: []types.ParameterStringFilter{{
			Key: aws.String("Tier"), Option: aws.String("Equals"), Values: []string{"Advanced"},
		}},
	})
	requireAPIError(t, err, 400, "InvalidFilterKey")
}

func TestIAMManagementEnforcementAllowDenyAndExplicitDeny(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()

	_, allowedCreds := hardEnv.createUser(t, "iam-lister",
		inline("list", allowPolicy("iam:ListUsers", "*")))
	_, deniedCreds := hardEnv.createUser(t, "iam-denied")
	_, explicitCreds := hardEnv.createUser(t, "iam-explicit",
		inline("allow-deny", allowDenyPolicy("iam:*", "*", "iam:ListUsers", "*")))

	_, err := hardEnv.clients(t, allowedCreds).IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	require.NoError(t, err)
	_, err = hardEnv.clients(t, deniedCreds).IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	requireAPIError(t, err, 403, "AccessDenied", "iam:ListUsers", "not authorized")
	_, err = hardEnv.clients(t, explicitCreds).IAM().ListUsers(ctx, &awsiam.ListUsersInput{})
	requireAPIError(t, err, 403, "AccessDenied", "explicit deny", "iam:ListUsers")
}

func TestKMSEnforcementAllowDenyAndExplicitDeny(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)
	keyOut, err := root.KMS().CreateKey(ctx, &awskms.CreateKeyInput{})
	require.NoError(t, err)
	keyID := aws.ToString(keyOut.KeyMetadata.KeyId)
	keyARN := aws.ToString(keyOut.KeyMetadata.Arn)
	encOut, err := root.KMS().Encrypt(ctx, &awskms.EncryptInput{
		KeyId: aws.String(keyID), Plaintext: []byte("kms-plaintext"),
	})
	require.NoError(t, err)

	_, allowedCreds := hardEnv.createUser(t, "kms-reader",
		inline("decrypt", allowPolicy("kms:Decrypt", keyARN)))
	_, deniedCreds := hardEnv.createUser(t, "kms-denied")
	_, explicitCreds := hardEnv.createUser(t, "kms-explicit",
		inline("allow-deny", allowDenyPolicy("kms:*", "*", "kms:Decrypt", keyARN)))

	decrypt := func(creds testCreds) error {
		_, err := hardEnv.clients(t, creds).KMS().Decrypt(ctx, &awskms.DecryptInput{
			KeyId: aws.String(keyID), CiphertextBlob: encOut.CiphertextBlob,
		})
		return err
	}
	require.NoError(t, decrypt(allowedCreds))
	requireAPIError(t, decrypt(deniedCreds), 400, "AccessDeniedException", "kms:Decrypt", "not authorized")
	requireAPIError(t, decrypt(explicitCreds), 400, "AccessDeniedException", "explicit deny", "kms:Decrypt")
}

func TestLambdaEnforcementAllowDenyAndExplicitDeny(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)
	_, err := root.Lambda().CreateFunction(ctx, &awslambda.CreateFunctionInput{
		FunctionName: aws.String("iam-fn"),
		Runtime:      lambdatypes.RuntimeNodejs18x,
		Role:         aws.String("arn:aws:iam::000000000000:role/lambda-role"),
		Handler:      aws.String("index.handler"),
		Code:         &lambdatypes.FunctionCode{ZipFile: []byte("fake-zip")},
	})
	require.NoError(t, err)
	functionARN := "arn:aws:lambda:us-east-1:000000000000:function:iam-fn"

	_, allowedCreds := hardEnv.createUser(t, "lambda-invoker",
		inline("invoke", allowPolicy("lambda:InvokeFunction", functionARN)))
	_, deniedCreds := hardEnv.createUser(t, "lambda-denied")
	_, explicitCreds := hardEnv.createUser(t, "lambda-explicit",
		inline("allow-deny", allowDenyPolicy("lambda:*", "*", "lambda:InvokeFunction", functionARN)))

	invoke := func(creds testCreds) error {
		_, err := hardEnv.clients(t, creds).Lambda().Invoke(ctx, &awslambda.InvokeInput{
			FunctionName: aws.String("iam-fn"), Payload: []byte(`{"ping":true}`),
		})
		return err
	}
	require.NoError(t, invoke(allowedCreds))
	requireAPIError(t, invoke(deniedCreds), 403, "AccessDeniedException", "lambda:InvokeFunction", "not authorized")
	requireAPIError(t, invoke(explicitCreds), 403, "AccessDeniedException", "explicit deny", "lambda:InvokeFunction")
}

func TestLogsEnforcementAllowDenyAndExplicitDeny(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)
	const group = "/iam/logs"
	_, err := root.Logs().CreateLogGroup(ctx, &awscwl.CreateLogGroupInput{LogGroupName: aws.String(group)})
	require.NoError(t, err)
	groupARN := "arn:aws:logs:us-east-1:000000000000:log-group:" + group

	_, allowedCreds := hardEnv.createUser(t, "logs-maintainer",
		inline("retention", allowPolicy("logs:PutRetentionPolicy", groupARN)))
	_, deniedCreds := hardEnv.createUser(t, "logs-denied")
	_, explicitCreds := hardEnv.createUser(t, "logs-explicit",
		inline("allow-deny", allowDenyPolicy("logs:*", "*", "logs:PutRetentionPolicy", groupARN)))

	put := func(creds testCreds) error {
		_, err := hardEnv.clients(t, creds).Logs().PutRetentionPolicy(ctx, &awscwl.PutRetentionPolicyInput{
			LogGroupName: aws.String(group), RetentionInDays: aws.Int32(7),
		})
		return err
	}
	require.NoError(t, put(allowedCreds))
	requireAPIError(t, put(deniedCreds), 400, "AccessDeniedException", "logs:PutRetentionPolicy", "not authorized")
	requireAPIError(t, put(explicitCreds), 400, "AccessDeniedException", "explicit deny", "logs:PutRetentionPolicy")
}

func TestEventBridgeEnforcementAllowDenyAndExplicitDeny(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	ruleARN := "arn:aws:events:us-east-1:000000000000:rule/iam-rule"
	_, allowedCreds := hardEnv.createUser(t, "events-writer",
		inline("put-rule", allowPolicy("events:PutRule", ruleARN)))
	_, deniedCreds := hardEnv.createUser(t, "events-denied")
	_, explicitCreds := hardEnv.createUser(t, "events-explicit",
		inline("allow-deny", allowDenyPolicy("events:*", "*", "events:PutRule", ruleARN)))

	put := func(creds testCreds, name string) error {
		_, err := hardEnv.clients(t, creds).Events().PutRule(ctx, &awsevents.PutRuleInput{
			Name: aws.String(name), EventPattern: aws.String(`{"source":["app"]}`), State: ebtypes.RuleStateEnabled,
		})
		return err
	}
	require.NoError(t, put(allowedCreds, "iam-rule"))
	requireAPIError(t, put(deniedCreds, "denied-rule"), 400, "AccessDeniedException", "events:PutRule", "not authorized")
	requireAPIError(t, put(explicitCreds, "iam-rule"), 400, "AccessDeniedException", "explicit deny", "events:PutRule")
}

func TestStepFunctionsEnforcementAllowDenyAndExplicitDeny(t *testing.T) {
	hardEnv.reset(t)
	ctx := context.Background()
	root := hardEnv.root(t)
	const definition = `{"StartAt":"S1","States":{"S1":{"Type":"Pass","End":true}}}`
	smOut, err := root.SFN().CreateStateMachine(ctx, &awssfn.CreateStateMachineInput{
		Name: aws.String("iam-sm"), Definition: aws.String(definition),
		RoleArn: aws.String("arn:aws:iam::000000000000:role/sfn-role"),
	})
	require.NoError(t, err)
	smARN := aws.ToString(smOut.StateMachineArn)

	_, allowedCreds := hardEnv.createUser(t, "sfn-starter",
		inline("start", allowPolicy("states:StartExecution", smARN)))
	_, deniedCreds := hardEnv.createUser(t, "sfn-denied")
	_, explicitCreds := hardEnv.createUser(t, "sfn-explicit",
		inline("allow-deny", allowDenyPolicy("states:*", "*", "states:StartExecution", smARN)))

	start := func(creds testCreds) error {
		_, err := hardEnv.clients(t, creds).SFN().StartExecution(ctx, &awssfn.StartExecutionInput{
			StateMachineArn: aws.String(smARN), Input: aws.String("{}"),
		})
		return err
	}
	require.NoError(t, start(allowedCreds))
	requireAPIError(t, start(deniedCreds), 400, "AccessDeniedException", "states:StartExecution", "not authorized")
	requireAPIError(t, start(explicitCreds), 400, "AccessDeniedException", "explicit deny", "states:StartExecution")
}
