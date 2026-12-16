package exportimport_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"encoding/base32"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awsacm "github.com/aws/aws-sdk-go-v2/service/acm"
	awsapigw "github.com/aws/aws-sdk-go-v2/service/apigateway"
	awsathena "github.com/aws/aws-sdk-go-v2/service/athena"
	athenatypes "github.com/aws/aws-sdk-go-v2/service/athena/types"
	awsbackup "github.com/aws/aws-sdk-go-v2/service/backup"
	awscf "github.com/aws/aws-sdk-go-v2/service/cloudformation"
	cfntypes "github.com/aws/aws-sdk-go-v2/service/cloudformation/types"
	awscloudfront "github.com/aws/aws-sdk-go-v2/service/cloudfront"
	cftypes "github.com/aws/aws-sdk-go-v2/service/cloudfront/types"
	awscw "github.com/aws/aws-sdk-go-v2/service/cloudwatch"
	cwtypes "github.com/aws/aws-sdk-go-v2/service/cloudwatch/types"
	awscwl "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	cwltypes "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs/types"
	awscognitoidentity "github.com/aws/aws-sdk-go-v2/service/cognitoidentity"
	awscognitoidp "github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider"
	awsconfigservice "github.com/aws/aws-sdk-go-v2/service/configservice"
	configtypes "github.com/aws/aws-sdk-go-v2/service/configservice/types"
	awsdynamo "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamotypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	awsdynamostreams "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	streamstypes "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
	awsec2 "github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	awsecr "github.com/aws/aws-sdk-go-v2/service/ecr"
	ecrtypes "github.com/aws/aws-sdk-go-v2/service/ecr/types"
	awsecs "github.com/aws/aws-sdk-go-v2/service/ecs"
	ecstypes "github.com/aws/aws-sdk-go-v2/service/ecs/types"
	awselasticache "github.com/aws/aws-sdk-go-v2/service/elasticache"
	awselbv2 "github.com/aws/aws-sdk-go-v2/service/elasticloadbalancingv2"
	elbv2types "github.com/aws/aws-sdk-go-v2/service/elasticloadbalancingv2/types"
	awsemr "github.com/aws/aws-sdk-go-v2/service/emr"
	emrtypes "github.com/aws/aws-sdk-go-v2/service/emr/types"
	awsemrc "github.com/aws/aws-sdk-go-v2/service/emrcontainers"
	emrctypes "github.com/aws/aws-sdk-go-v2/service/emrcontainers/types"
	awseb "github.com/aws/aws-sdk-go-v2/service/eventbridge"
	ebtypes "github.com/aws/aws-sdk-go-v2/service/eventbridge/types"
	awsfirehose "github.com/aws/aws-sdk-go-v2/service/firehose"
	firehosetypes "github.com/aws/aws-sdk-go-v2/service/firehose/types"
	awsglue "github.com/aws/aws-sdk-go-v2/service/glue"
	gluetypes "github.com/aws/aws-sdk-go-v2/service/glue/types"
	awsiam "github.com/aws/aws-sdk-go-v2/service/iam"
	awsiamtypes "github.com/aws/aws-sdk-go-v2/service/iam/types"
	awskinesis "github.com/aws/aws-sdk-go-v2/service/kinesis"
	kinesistypes "github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	awskms "github.com/aws/aws-sdk-go-v2/service/kms"
	kmstypes "github.com/aws/aws-sdk-go-v2/service/kms/types"
	awslambda "github.com/aws/aws-sdk-go-v2/service/lambda"
	lambdatypes "github.com/aws/aws-sdk-go-v2/service/lambda/types"
	awsrds "github.com/aws/aws-sdk-go-v2/service/rds"
	awsresourcegroups "github.com/aws/aws-sdk-go-v2/service/resourcegroups"
	rgtypes "github.com/aws/aws-sdk-go-v2/service/resourcegroups/types"
	awstagging "github.com/aws/aws-sdk-go-v2/service/resourcegroupstaggingapi"
	awsroute53 "github.com/aws/aws-sdk-go-v2/service/route53"
	route53types "github.com/aws/aws-sdk-go-v2/service/route53/types"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	awssm "github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	smtypes "github.com/aws/aws-sdk-go-v2/service/secretsmanager/types"
	awsses "github.com/aws/aws-sdk-go-v2/service/ses"
	awssfn "github.com/aws/aws-sdk-go-v2/service/sfn"
	sfntypes "github.com/aws/aws-sdk-go-v2/service/sfn/types"
	awssns "github.com/aws/aws-sdk-go-v2/service/sns"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	awsssm "github.com/aws/aws-sdk-go-v2/service/ssm"
	ssmtypes "github.com/aws/aws-sdk-go-v2/service/ssm/types"
	awssts "github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/stretchr/testify/require"
)

var expectedAWSStores = []string{
	"resources",
	"sqs_messages",
	"dynamodb_items",
	"s3_objects",
	"dynamodb_streams",
	"keys",
	"secrets",
	"parameters",
	"sts-sessions",
	"kinesis",
	"ecr",
	"stepfunctions",
	"cw_logs",
	"cloudwatch_metrics",
}

func seedAllAWS(t *testing.T, s *server, sfx string) []resourceCheck {
	t.Helper()
	s.reset()
	seeds := []func(*testing.T, *server, string) resourceCheck{
		seedAWSSQS,
		seedAWSSNS,
		seedAWSDynamoDB,
		seedAWSS3,
		seedAWSLambda,
		seedAWSIAMSTS,
		seedAWSGlue,
		seedAWSEC2,
		seedAWSRoute53,
		seedAWSRDS,
		seedAWSElastiCache,
		seedAWSECS,
		seedAWSCloudFormation,
		seedAWSEMR,
		seedAWSEMRContainers,
		seedAWSEventBridge,
		seedAWSEKS,
		seedAWSKinesis,
		seedAWSECR,
		seedAWSStepFunctions,
		seedAWSKMS,
		seedAWSSecretsManager,
		seedAWSSSM,
		seedAWSAPIGateway,
		seedAWSCWLogs,
		seedAWSCW,
		seedAWSCognito,
		seedAWSCognitoIdentity,
		seedAWSACM,
		seedAWSACMPCA,
		seedAWSSES,
		seedAWSFirehose,
		seedAWSRedshiftServerless,
		seedAWSRedshiftData,
		seedAWSBackup,
		seedAWSELBv2,
		seedAWSConfig,
		seedAWSResourceGroups,
		seedAWSAthena,
		seedAWSLakeFormation,
		seedAWSTagging,
	}
	out := make([]resourceCheck, 0, len(seeds))
	for _, fn := range seeds {
		out = append(out, fn(t, s, sfx))
	}
	return out
}

func TestAWSExportImportAllResources(t *testing.T) {
	for _, mode := range allModes {
		mode := mode
		t.Run(mode, func(t *testing.T) {
			s := startServer(t, "aws", mode)
			sfx := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000_000)
			checks := seedAllAWS(t, s, sfx)

			tarball, env := s.export()
			requireStoresPresent(t, env, "aws", expectedAWSStores)

			require.Equal(t, http.StatusConflict, s.importTarball(tarball, ""),
				"import into a non-empty instance must be rejected")

			// reset_first=true on a populated instance must wipe and replace all
			// state in one import.
			require.Equal(t, http.StatusOK, s.importTarball(tarball, "?reset_first=true"),
				"reset_first import on a populated instance must succeed")
			for _, c := range checks {
				t.Run(c.name+"/restored", func(t *testing.T) { c.verify(t, s) })
			}

			s.reset()
			for _, c := range checks {
				if c.gone != nil {
					t.Run(c.name+"/gone-after-reset", func(t *testing.T) { c.gone(t, s) })
				}
			}
		})
	}
}

func TestAWSWrappedKEKExportImport(t *testing.T) {
	kek := testKEK(0x11)
	wrongKEK := testKEK(0x22)
	for _, mode := range allModes {
		mode := mode
		t.Run(mode, func(t *testing.T) {
			src := startServerWithEnv(t, "aws", mode, "JAISCLOUD_KMS_MASTER_KEY="+kek)
			sfx := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000_000)
			kmsCheck := seedAWSKMS(t, src, sfx)
			kmsCheck.verify(t, src)
			tarball, env := src.export()
			require.NotEmpty(t, env.KEKFingerprint)
			src.Stop()

			wrong := startServerWithEnv(t, "aws", mode, "JAISCLOUD_KMS_MASTER_KEY="+wrongKEK)
			require.Equal(t, http.StatusConflict, wrong.importTarball(tarball, ""),
				"import with a different KEK must be rejected")
			wrong.Stop()

			dst := startServerWithEnv(t, "aws", mode, "JAISCLOUD_KMS_MASTER_KEY="+kek)
			require.Equal(t, http.StatusOK, dst.importTarball(tarball, ""),
				"import with the same KEK into a fresh instance must succeed")
			kmsCheck.verify(t, dst)
		})
	}
}

func TestAWSFileModeRestartPreservesStateAndKMS(t *testing.T) {
	for _, tc := range []struct {
		name string
		kek  string
	}{
		{name: "plaintext-dek", kek: ""},
		{name: "wrapped-dek", kek: testKEK(0x33)},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			var s *server
			if tc.kek == "" {
				s = startServer(t, "aws", modeFile)
			} else {
				s = startServerWithEnv(t, "aws", modeFile, "JAISCLOUD_KMS_MASTER_KEY="+tc.kek)
			}
			sfx := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000_000)
			kmsCheck := seedAWSKMS(t, s, sfx)
			s3Check := seedAWSS3(t, s, sfx)
			dynamoCheck := seedAWSDynamoDB(t, s, sfx)
			for _, c := range []resourceCheck{kmsCheck, s3Check, dynamoCheck} {
				c := c
				t.Run(c.name+"/before-restart", func(t *testing.T) { c.verify(t, s) })
			}
			s.Restart(t)
			for _, c := range []resourceCheck{kmsCheck, s3Check, dynamoCheck} {
				c := c
				t.Run(c.name+"/after-restart", func(t *testing.T) { c.verify(t, s) })
			}
		})
	}
}

func TestAWSImportIntoFreshInstance(t *testing.T) {
	for _, mode := range allModes {
		mode := mode
		t.Run(mode, func(t *testing.T) {
			src := startServer(t, "aws", mode)
			sfx := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000_000)
			checks := seedAllAWS(t, src, sfx)
			tarball, env := src.export()
			requireStoresPresent(t, env, "aws", expectedAWSStores)
			src.Stop()

			dst := startServer(t, "aws", mode)
			require.Equal(t, http.StatusOK, dst.importTarball(tarball, ""),
				"import into an empty fresh instance must succeed")
			for _, c := range checks {
				t.Run(c.name+"/restored-in-fresh-instance", func(t *testing.T) { c.verify(t, dst) })
			}
		})
	}
}

func awsCfg(t *testing.T, s *server) aws.Config {
	t.Helper()
	cfg, err := awsconfig.LoadDefaultConfig(context.Background(),
		awsconfig.WithRegion("us-east-1"),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("test", "test", "")),
	)
	require.NoError(t, err)
	return cfg
}

func awsTargetCall(t *testing.T, s *server, target string, body any) (int, map[string]any) {
	t.Helper()
	raw, err := json.Marshal(body)
	require.NoError(t, err)
	req, err := http.NewRequest(http.MethodPost, s.base+"/", bytes.NewReader(raw))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/x-amz-json-1.1")
	req.Header.Set("X-Amz-Target", target)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	var out map[string]any
	if len(data) > 0 {
		_ = json.Unmarshal(data, &out)
	}
	return resp.StatusCode, out
}

func requireAWSJSON(t *testing.T, s *server, target string, body any) map[string]any {
	t.Helper()
	code, out := awsTargetCall(t, s, target, body)
	require.Equalf(t, http.StatusOK, code, "target %s: %v", target, out)
	return out
}

func seedAWSSQS(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awssqs.NewFromConfig(awsCfg(t, s), func(o *awssqs.Options) { o.BaseEndpoint = aws.String(s.base) })
	qname := "rt-sqs-" + sfx
	const body = "sqs-message-payload"
	out, err := c.CreateQueue(ctx, &awssqs.CreateQueueInput{
		QueueName: aws.String(qname),
		Attributes: map[string]string{
			"VisibilityTimeout":      "45",
			"MessageRetentionPeriod": "86400",
		},
	})
	require.NoError(t, err)
	qurl := aws.ToString(out.QueueUrl)
	_, err = c.SendMessage(ctx, &awssqs.SendMessageInput{
		QueueUrl:    aws.String(qurl),
		MessageBody: aws.String(body),
		MessageAttributes: map[string]sqstypes.MessageAttributeValue{
			"kind": {DataType: aws.String("String"), StringValue: aws.String("roundtrip")},
		},
	})
	require.NoError(t, err)
	return resourceCheck{
		name: "sqs",
		verify: func(t *testing.T, s *server) {
			ctx := context.Background()
			c := awssqs.NewFromConfig(awsCfg(t, s), func(o *awssqs.Options) { o.BaseEndpoint = aws.String(s.base) })
			attrs, err := c.GetQueueAttributes(ctx, &awssqs.GetQueueAttributesInput{
				QueueUrl: aws.String(qurl), AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameVisibilityTimeout},
			})
			require.NoError(t, err)
			require.Equal(t, "45", attrs.Attributes["VisibilityTimeout"])
			recv, err := c.ReceiveMessage(ctx, &awssqs.ReceiveMessageInput{
				QueueUrl: aws.String(qurl), MaxNumberOfMessages: 1,
				MessageAttributeNames: []string{"All"},
			})
			require.NoError(t, err)
			require.Len(t, recv.Messages, 1)
			require.Equal(t, body, aws.ToString(recv.Messages[0].Body))
			require.Equal(t, "roundtrip", aws.ToString(recv.Messages[0].MessageAttributes["kind"].StringValue))
		},
		gone: func(t *testing.T, s *server) {
			c := awssqs.NewFromConfig(awsCfg(t, s), func(o *awssqs.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.GetQueueUrl(context.Background(), &awssqs.GetQueueUrlInput{QueueName: aws.String(qname)})
			require.Error(t, err)
		},
	}
}

func seedAWSSNS(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awssns.NewFromConfig(awsCfg(t, s), func(o *awssns.Options) { o.BaseEndpoint = aws.String(s.base) })
	name := "rt-sns-" + sfx
	out, err := c.CreateTopic(ctx, &awssns.CreateTopicInput{Name: aws.String(name)})
	require.NoError(t, err)
	arn := aws.ToString(out.TopicArn)
	_, err = c.SetTopicAttributes(ctx, &awssns.SetTopicAttributesInput{
		TopicArn: aws.String(arn), AttributeName: aws.String("DisplayName"), AttributeValue: aws.String("RT Topic"),
	})
	require.NoError(t, err)
	sub, err := c.Subscribe(ctx, &awssns.SubscribeInput{
		TopicArn: aws.String(arn), Protocol: aws.String("email"), Endpoint: aws.String("rt@example.com"),
	})
	require.NoError(t, err)
	subArn := aws.ToString(sub.SubscriptionArn)
	return resourceCheck{
		name: "sns",
		verify: func(t *testing.T, s *server) {
			ctx := context.Background()
			c := awssns.NewFromConfig(awsCfg(t, s), func(o *awssns.Options) { o.BaseEndpoint = aws.String(s.base) })
			a, err := c.GetTopicAttributes(ctx, &awssns.GetTopicAttributesInput{TopicArn: aws.String(arn)})
			require.NoError(t, err)
			require.Equal(t, "RT Topic", a.Attributes["DisplayName"])
			subs, err := c.ListSubscriptionsByTopic(ctx, &awssns.ListSubscriptionsByTopicInput{TopicArn: aws.String(arn)})
			require.NoError(t, err)
			found := false
			for _, x := range subs.Subscriptions {
				if aws.ToString(x.SubscriptionArn) == subArn {
					require.Equal(t, "rt@example.com", aws.ToString(x.Endpoint))
					found = true
				}
			}
			require.True(t, found)
		},
		gone: func(t *testing.T, s *server) {
			c := awssns.NewFromConfig(awsCfg(t, s), func(o *awssns.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.GetTopicAttributes(context.Background(), &awssns.GetTopicAttributesInput{TopicArn: aws.String(arn)})
			require.Error(t, err)
		},
	}
}

func seedAWSDynamoDB(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	cfg := awsCfg(t, s)
	ddb := awsdynamo.NewFromConfig(cfg, func(o *awsdynamo.Options) { o.BaseEndpoint = aws.String(s.base) })
	table := "rt-ddb-" + sfx
	_, err := ddb.CreateTable(ctx, &awsdynamo.CreateTableInput{
		TableName: aws.String(table),
		AttributeDefinitions: []dynamotypes.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: dynamotypes.ScalarAttributeTypeS},
			{AttributeName: aws.String("sk"), AttributeType: dynamotypes.ScalarAttributeTypeS},
			{AttributeName: aws.String("gsiPk"), AttributeType: dynamotypes.ScalarAttributeTypeS},
			{AttributeName: aws.String("lsiSk"), AttributeType: dynamotypes.ScalarAttributeTypeN},
		},
		KeySchema: []dynamotypes.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: dynamotypes.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: dynamotypes.KeyTypeRange},
		},
		GlobalSecondaryIndexes: []dynamotypes.GlobalSecondaryIndex{{
			IndexName:  aws.String("gsi-pk"),
			KeySchema:  []dynamotypes.KeySchemaElement{{AttributeName: aws.String("gsiPk"), KeyType: dynamotypes.KeyTypeHash}},
			Projection: &dynamotypes.Projection{ProjectionType: dynamotypes.ProjectionTypeAll},
		}},
		LocalSecondaryIndexes: []dynamotypes.LocalSecondaryIndex{{
			IndexName: aws.String("lsi-sk"),
			KeySchema: []dynamotypes.KeySchemaElement{
				{AttributeName: aws.String("pk"), KeyType: dynamotypes.KeyTypeHash},
				{AttributeName: aws.String("lsiSk"), KeyType: dynamotypes.KeyTypeRange},
			},
			Projection: &dynamotypes.Projection{ProjectionType: dynamotypes.ProjectionTypeAll},
		}},
		StreamSpecification: &dynamotypes.StreamSpecification{
			StreamEnabled: aws.Bool(true), StreamViewType: dynamotypes.StreamViewTypeNewAndOldImages,
		},
		BillingMode: dynamotypes.BillingModePayPerRequest,
	})
	require.NoError(t, err)
	items := []map[string]dynamotypes.AttributeValue{
		{"pk": &dynamotypes.AttributeValueMemberS{Value: "p1"}, "sk": &dynamotypes.AttributeValueMemberS{Value: "a"}, "gsiPk": &dynamotypes.AttributeValueMemberS{Value: "g1"}, "lsiSk": &dynamotypes.AttributeValueMemberN{Value: "1"}},
		{"pk": &dynamotypes.AttributeValueMemberS{Value: "p1"}, "sk": &dynamotypes.AttributeValueMemberS{Value: "b"}, "gsiPk": &dynamotypes.AttributeValueMemberS{Value: "g1"}, "lsiSk": &dynamotypes.AttributeValueMemberN{Value: "2"}},
		{"pk": &dynamotypes.AttributeValueMemberS{Value: "p2"}, "sk": &dynamotypes.AttributeValueMemberS{Value: "a"}, "gsiPk": &dynamotypes.AttributeValueMemberS{Value: "g2"}, "lsiSk": &dynamotypes.AttributeValueMemberN{Value: "1"}},
	}
	for _, it := range items {
		_, err := ddb.PutItem(ctx, &awsdynamo.PutItemInput{TableName: aws.String(table), Item: it})
		require.NoError(t, err)
	}
	desc, err := ddb.DescribeTable(ctx, &awsdynamo.DescribeTableInput{TableName: aws.String(table)})
	require.NoError(t, err)
	streamARN := aws.ToString(desc.Table.LatestStreamArn)
	require.NotEmpty(t, streamARN)
	return resourceCheck{
		name: "dynamodb",
		verify: func(t *testing.T, s *server) {
			ctx := context.Background()
			cfg := awsCfg(t, s)
			ddb := awsdynamo.NewFromConfig(cfg, func(o *awsdynamo.Options) { o.BaseEndpoint = aws.String(s.base) })
			streams := awsdynamostreams.NewFromConfig(cfg, func(o *awsdynamostreams.Options) { o.BaseEndpoint = aws.String(s.base) })
			desc, err := ddb.DescribeTable(ctx, &awsdynamo.DescribeTableInput{TableName: aws.String(table)})
			require.NoError(t, err)
			require.Equal(t, table, aws.ToString(desc.Table.TableName))
			require.Len(t, desc.Table.GlobalSecondaryIndexes, 1)
			require.Len(t, desc.Table.LocalSecondaryIndexes, 1)

			got, err := ddb.GetItem(ctx, &awsdynamo.GetItemInput{
				TableName: aws.String(table),
				Key: map[string]dynamotypes.AttributeValue{
					"pk": &dynamotypes.AttributeValueMemberS{Value: "p1"},
					"sk": &dynamotypes.AttributeValueMemberS{Value: "b"},
				},
			})
			require.NoError(t, err)
			require.NotNil(t, got.Item)
			require.Equal(t, "2", got.Item["lsiSk"].(*dynamotypes.AttributeValueMemberN).Value)

			q, err := ddb.Query(ctx, &awsdynamo.QueryInput{
				TableName:                 aws.String(table),
				IndexName:                 aws.String("gsi-pk"),
				KeyConditionExpression:    aws.String("gsiPk = :g"),
				ExpressionAttributeValues: map[string]dynamotypes.AttributeValue{":g": &dynamotypes.AttributeValueMemberS{Value: "g1"}},
			})
			require.NoError(t, err)
			require.Len(t, q.Items, 2)

			lq, err := ddb.Query(ctx, &awsdynamo.QueryInput{
				TableName:              aws.String(table),
				IndexName:              aws.String("lsi-sk"),
				KeyConditionExpression: aws.String("pk = :p"),
				ExpressionAttributeValues: map[string]dynamotypes.AttributeValue{
					":p": &dynamotypes.AttributeValueMemberS{Value: "p1"},
				},
			})
			require.NoError(t, err)
			require.Len(t, lq.Items, 2)

			sd, err := streams.DescribeStream(ctx, &awsdynamostreams.DescribeStreamInput{StreamArn: aws.String(streamARN)})
			require.NoError(t, err)
			require.NotEmpty(t, sd.StreamDescription.Shards)
			it, err := streams.GetShardIterator(ctx, &awsdynamostreams.GetShardIteratorInput{
				StreamArn: aws.String(streamARN), ShardId: sd.StreamDescription.Shards[0].ShardId,
				ShardIteratorType: streamstypes.ShardIteratorTypeTrimHorizon,
			})
			require.NoError(t, err)
			recs, err := streams.GetRecords(ctx, &awsdynamostreams.GetRecordsInput{ShardIterator: it.ShardIterator})
			require.NoError(t, err)
			require.Len(t, recs.Records, 3)
			require.Equal(t, "p1", recs.Records[0].Dynamodb.Keys["pk"].(*streamstypes.AttributeValueMemberS).Value)
		},
		gone: func(t *testing.T, s *server) {
			ctx := context.Background()
			ddb := awsdynamo.NewFromConfig(awsCfg(t, s), func(o *awsdynamo.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := ddb.DescribeTable(ctx, &awsdynamo.DescribeTableInput{TableName: aws.String(table)})
			require.Error(t, err)
		},
	}
}

func seedAWSS3(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awss3.NewFromConfig(awsCfg(t, s), func(o *awss3.Options) {
		o.BaseEndpoint = aws.String(s.base)
		o.UsePathStyle = true
	})
	bucket := "rt-bucket-" + sfx
	key := "dir/object-" + sfx + ".txt"
	copiedKey := "dir/copied-" + sfx + ".txt"
	const body = "s3-object-payload-" + "rt"
	_, err := c.CreateBucket(ctx, &awss3.CreateBucketInput{
		Bucket: aws.String(bucket),
	})
	require.NoError(t, err)
	_, err = c.PutBucketVersioning(ctx, &awss3.PutBucketVersioningInput{
		Bucket: aws.String(bucket),
		VersioningConfiguration: &s3types.VersioningConfiguration{
			Status: s3types.BucketVersioningStatusEnabled,
		},
	})
	require.NoError(t, err)
	_, err = c.PutObject(ctx, &awss3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(key),
		Body: strings.NewReader(body), ContentType: aws.String("text/plain"),
		Metadata: map[string]string{"x-custom-meta": "meta-value"},
		Tagging:  aws.String("env=rt&owner=exportimport"),
	})
	require.NoError(t, err)
	// CopyObject from a versioned source bucket must produce a regular object
	// that also survives export/import.
	_, err = c.CopyObject(ctx, &awss3.CopyObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(copiedKey),
		CopySource: aws.String(bucket + "/" + key),
	})
	require.NoError(t, err)
	return resourceCheck{
		name: "s3",
		verify: func(t *testing.T, s *server) {
			ctx := context.Background()
			c := awss3.NewFromConfig(awsCfg(t, s), func(o *awss3.Options) {
				o.BaseEndpoint = aws.String(s.base)
				o.UsePathStyle = true
			})
			v, err := c.GetBucketVersioning(ctx, &awss3.GetBucketVersioningInput{Bucket: aws.String(bucket)})
			require.NoError(t, err)
			require.Equal(t, s3types.BucketVersioningStatusEnabled, v.Status)
			obj, err := c.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
			require.NoError(t, err)
			data, err := io.ReadAll(obj.Body)
			obj.Body.Close()
			require.NoError(t, err)
			require.Equal(t, body, string(data))
			require.Equal(t, "text/plain", aws.ToString(obj.ContentType))
			require.Equal(t, "meta-value", obj.Metadata["x-custom-meta"])
			tags, err := c.GetObjectTagging(ctx, &awss3.GetObjectTaggingInput{Bucket: aws.String(bucket), Key: aws.String(key)})
			require.NoError(t, err)
			got := map[string]string{}
			for _, tg := range tags.TagSet {
				got[aws.ToString(tg.Key)] = aws.ToString(tg.Value)
			}
			require.Equal(t, "exportimport", got["owner"])
			copied, err := c.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(copiedKey)})
			require.NoError(t, err)
			copiedData, err := io.ReadAll(copied.Body)
			copied.Body.Close()
			require.NoError(t, err)
			require.Equal(t, body, string(copiedData))
		},
		gone: func(t *testing.T, s *server) {
			c := awss3.NewFromConfig(awsCfg(t, s), func(o *awss3.Options) {
				o.BaseEndpoint = aws.String(s.base)
				o.UsePathStyle = true
			})
			_, err := c.HeadBucket(context.Background(), &awss3.HeadBucketInput{Bucket: aws.String(bucket)})
			require.Error(t, err)
		},
	}
}

func seedAWSLambda(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awslambda.NewFromConfig(awsCfg(t, s), func(o *awslambda.Options) { o.BaseEndpoint = aws.String(s.base) })
	name := "rt-fn-" + sfx
	_, err := c.CreateFunction(ctx, &awslambda.CreateFunctionInput{
		FunctionName: aws.String(name),
		Runtime:      lambdatypes.RuntimeNodejs18x,
		Role:         aws.String("arn:aws:iam::000000000000:role/rt-lambda-role"),
		Handler:      aws.String("index.handler"),
		Code:         &lambdatypes.FunctionCode{ZipFile: []byte("fake-zip-payload-" + sfx)},
		Environment:  &lambdatypes.Environment{Variables: map[string]string{"RT_ENV": "exportimport"}},
		Tags:         map[string]string{"suite": "exportimport"},
	})
	require.NoError(t, err)
	return resourceCheck{
		name: "lambda",
		verify: func(t *testing.T, s *server) {
			ctx := context.Background()
			c := awslambda.NewFromConfig(awsCfg(t, s), func(o *awslambda.Options) { o.BaseEndpoint = aws.String(s.base) })
			out, err := c.GetFunction(ctx, &awslambda.GetFunctionInput{FunctionName: aws.String(name)})
			require.NoError(t, err)
			require.Equal(t, name, aws.ToString(out.Configuration.FunctionName))
			require.Equal(t, "exportimport", out.Configuration.Environment.Variables["RT_ENV"])
			inv, err := c.Invoke(ctx, &awslambda.InvokeInput{
				FunctionName: aws.String(name), Payload: []byte(`{"hello":"lambda"}`),
			})
			require.NoError(t, err)
			require.Contains(t, string(inv.Payload), "lambda")
		},
		gone: func(t *testing.T, s *server) {
			c := awslambda.NewFromConfig(awsCfg(t, s), func(o *awslambda.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.GetFunction(context.Background(), &awslambda.GetFunctionInput{FunctionName: aws.String(name)})
			require.Error(t, err)
		},
	}
}

func seedAWSIAMSTS(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	cfg := awsCfg(t, s)
	iam := awsiam.NewFromConfig(cfg, func(o *awsiam.Options) { o.BaseEndpoint = aws.String(s.base) })
	roleName := "rt-role-" + sfx
	trust := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:root"},"Action":"sts:AssumeRole"}]}`
	_, err := iam.CreateRole(ctx, &awsiam.CreateRoleInput{
		RoleName: aws.String(roleName), AssumeRolePolicyDocument: aws.String(trust),
		Description: aws.String("exportimport role"),
		Tags:        []awsiamtypes.Tag{{Key: aws.String("suite"), Value: aws.String("exportimport")}},
	})
	require.NoError(t, err)
	roleARN := "arn:aws:iam::000000000000:role/" + roleName

	// Virtual MFA device state lives in the ResourceStore (IAM20); exercise
	// its persistence through export/import in every backend.
	userName := "rt-user-" + sfx
	_, err = iam.CreateUser(ctx, &awsiam.CreateUserInput{UserName: aws.String(userName)})
	require.NoError(t, err)
	fixed := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	code, clockResp := s.doJSON("POST", "/_jaiscloud/clock", map[string]any{
		"mode": "fixed", "time": fixed.Format(time.RFC3339Nano),
	})
	require.Equalf(t, http.StatusNoContent, code, "set fixed clock: %s", clockResp)
	mfaOut, err := iam.CreateVirtualMFADevice(ctx, &awsiam.CreateVirtualMFADeviceInput{
		VirtualMFADeviceName: aws.String("rt-mfa-" + sfx),
		Tags:                 []awsiamtypes.Tag{{Key: aws.String("suite"), Value: aws.String("exportimport")}},
	})
	require.NoError(t, err)
	mfaSerial := aws.ToString(mfaOut.VirtualMFADevice.SerialNumber)
	mfaSecret := string(mfaOut.VirtualMFADevice.Base32StringSeed)
	step := fixed.Unix() / 30
	_, err = iam.EnableMFADevice(ctx, &awsiam.EnableMFADeviceInput{
		UserName: aws.String(userName), SerialNumber: aws.String(mfaSerial),
		AuthenticationCode1: aws.String(exportimportTOTP(t, mfaSecret, step-1)),
		AuthenticationCode2: aws.String(exportimportTOTP(t, mfaSecret, step)),
	})
	require.NoError(t, err)
	code, clockResp = s.doJSON("POST", "/_jaiscloud/clock", map[string]any{"mode": "real"})
	require.Equalf(t, http.StatusNoContent, code, "restore real clock: %s", clockResp)

	sts := awssts.NewFromConfig(cfg, func(o *awssts.Options) { o.BaseEndpoint = aws.String(s.base) })
	assumed, err := sts.AssumeRole(ctx, &awssts.AssumeRoleInput{
		RoleArn: aws.String(roleARN), RoleSessionName: aws.String("rt-session"),
	})
	require.NoError(t, err)
	creds := assumed.Credentials
	return resourceCheck{
		name: "iam+sts",
		verify: func(t *testing.T, s *server) {
			ctx := context.Background()
			cfg := awsCfg(t, s)
			iam := awsiam.NewFromConfig(cfg, func(o *awsiam.Options) { o.BaseEndpoint = aws.String(s.base) })
			r, err := iam.GetRole(ctx, &awsiam.GetRoleInput{RoleName: aws.String(roleName)})
			require.NoError(t, err)
			require.Equal(t, "exportimport role", aws.ToString(r.Role.Description))
			_, err = iam.GetUser(ctx, &awsiam.GetUserInput{UserName: aws.String(userName)})
			require.NoError(t, err)
			devices, err := iam.ListVirtualMFADevices(ctx, &awsiam.ListVirtualMFADevicesInput{
				AssignmentStatus: awsiamtypes.AssignmentStatusTypeAssigned,
			})
			require.NoError(t, err)
			found := false
			for _, d := range devices.VirtualMFADevices {
				if aws.ToString(d.SerialNumber) == mfaSerial {
					require.NotNil(t, d.User)
					require.Equal(t, userName, aws.ToString(d.User.UserName))
					found = true
				}
			}
			require.True(t, found, "assigned virtual MFA device must survive export/import")
			tags, err := iam.ListMFADeviceTags(ctx, &awsiam.ListMFADeviceTagsInput{SerialNumber: aws.String(mfaSerial)})
			require.NoError(t, err)
			require.Len(t, tags.Tags, 1)
			require.Equal(t, "exportimport", aws.ToString(tags.Tags[0].Value))
			stsClient := awssts.NewFromConfig(cfg, func(o *awssts.Options) { o.BaseEndpoint = aws.String(s.base) })
			caller, err := stsClient.GetCallerIdentity(ctx, &awssts.GetCallerIdentityInput{}, func(o *awssts.Options) {
				o.Credentials = credentials.NewStaticCredentialsProvider(aws.ToString(creds.AccessKeyId), aws.ToString(creds.SecretAccessKey), aws.ToString(creds.SessionToken))
			})
			require.NoError(t, err)
			require.Contains(t, aws.ToString(caller.Arn), "assumed-role/"+roleName+"/rt-session")
		},
		gone: func(t *testing.T, s *server) {
			iam := awsiam.NewFromConfig(awsCfg(t, s), func(o *awsiam.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := iam.GetRole(context.Background(), &awsiam.GetRoleInput{RoleName: aws.String(roleName)})
			require.Error(t, err)
			_, err = iam.GetUser(context.Background(), &awsiam.GetUserInput{UserName: aws.String(userName)})
			require.Error(t, err)
			devices, err := iam.ListVirtualMFADevices(context.Background(), &awsiam.ListVirtualMFADevicesInput{})
			require.NoError(t, err)
			for _, d := range devices.VirtualMFADevices {
				require.NotEqual(t, mfaSerial, aws.ToString(d.SerialNumber))
			}
		},
	}
}

func exportimportTOTP(t *testing.T, secret string, step int64) string {
	t.Helper()
	key, err := base32.StdEncoding.WithPadding(base32.NoPadding).DecodeString(strings.TrimRight(strings.ToUpper(secret), "="))
	require.NoError(t, err)
	var counter [8]byte
	binary.BigEndian.PutUint64(counter[:], uint64(step))
	mac := hmac.New(sha1.New, key)
	mac.Write(counter[:])
	sum := mac.Sum(nil)
	offset := sum[len(sum)-1] & 0x0f
	code := (uint32(sum[offset])&0x7f)<<24 |
		(uint32(sum[offset+1])&0xff)<<16 |
		(uint32(sum[offset+2])&0xff)<<8 |
		(uint32(sum[offset+3]) & 0xff)
	return fmt.Sprintf("%06d", code%1000000)
}

func seedAWSGlue(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awsglue.NewFromConfig(awsCfg(t, s), func(o *awsglue.Options) { o.BaseEndpoint = aws.String(s.base) })
	db := "rt_db_" + sfx
	_, err := c.CreateDatabase(ctx, &awsglue.CreateDatabaseInput{
		DatabaseInput: &gluetypes.DatabaseInput{Name: aws.String(db), Description: aws.String("exportimport database")},
	})
	require.NoError(t, err)
	_, err = c.CreateTable(ctx, &awsglue.CreateTableInput{
		DatabaseName: aws.String(db),
		TableInput: &gluetypes.TableInput{
			Name: aws.String("events"), TableType: aws.String("EXTERNAL_TABLE"),
			StorageDescriptor: &gluetypes.StorageDescriptor{
				Location: aws.String("s3://rt/" + db + "/"),
				Columns:  []gluetypes.Column{{Name: aws.String("id"), Type: aws.String("bigint")}},
			},
		},
	})
	require.NoError(t, err)
	return resourceCheck{
		name: "glue",
		verify: func(t *testing.T, s *server) {
			ctx := context.Background()
			c := awsglue.NewFromConfig(awsCfg(t, s), func(o *awsglue.Options) { o.BaseEndpoint = aws.String(s.base) })
			out, err := c.GetDatabase(ctx, &awsglue.GetDatabaseInput{Name: aws.String(db)})
			require.NoError(t, err)
			require.Equal(t, "exportimport database", aws.ToString(out.Database.Description))
			tbl, err := c.GetTable(ctx, &awsglue.GetTableInput{DatabaseName: aws.String(db), Name: aws.String("events")})
			require.NoError(t, err)
			require.Equal(t, "s3://rt/"+db+"/", aws.ToString(tbl.Table.StorageDescriptor.Location))
		},
		gone: func(t *testing.T, s *server) {
			c := awsglue.NewFromConfig(awsCfg(t, s), func(o *awsglue.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.GetDatabase(context.Background(), &awsglue.GetDatabaseInput{Name: aws.String(db)})
			require.Error(t, err)
		},
	}
}

func seedAWSEC2(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awsec2.NewFromConfig(awsCfg(t, s), func(o *awsec2.Options) { o.BaseEndpoint = aws.String(s.base) })
	out, err := c.CreateVpc(ctx, &awsec2.CreateVpcInput{
		CidrBlock: aws.String("10.99.0.0/16"),
		TagSpecifications: []ec2types.TagSpecification{{
			ResourceType: ec2types.ResourceTypeVpc,
			Tags:         []ec2types.Tag{{Key: aws.String("suite"), Value: aws.String("exportimport")}},
		}},
	})
	require.NoError(t, err)
	vpcID := aws.ToString(out.Vpc.VpcId)
	return resourceCheck{
		name: "ec2",
		verify: func(t *testing.T, s *server) {
			ctx := context.Background()
			c := awsec2.NewFromConfig(awsCfg(t, s), func(o *awsec2.Options) { o.BaseEndpoint = aws.String(s.base) })
			desc, err := c.DescribeVpcs(ctx, &awsec2.DescribeVpcsInput{VpcIds: []string{vpcID}})
			require.NoError(t, err)
			require.Len(t, desc.Vpcs, 1)
			require.Equal(t, "10.99.0.0/16", aws.ToString(desc.Vpcs[0].CidrBlock))
			require.Len(t, desc.Vpcs[0].Tags, 1)
			require.Equal(t, "exportimport", aws.ToString(desc.Vpcs[0].Tags[0].Value))
		},
		gone: func(t *testing.T, s *server) {
			c := awsec2.NewFromConfig(awsCfg(t, s), func(o *awsec2.Options) { o.BaseEndpoint = aws.String(s.base) })
			out, err := c.DescribeVpcs(context.Background(), &awsec2.DescribeVpcsInput{VpcIds: []string{vpcID}})
			if err == nil {
				require.Empty(t, out.Vpcs)
			}
		},
	}
}

func seedAWSRoute53(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awsroute53.NewFromConfig(awsCfg(t, s), func(o *awsroute53.Options) { o.BaseEndpoint = aws.String(s.base) })
	zoneName := "rt-" + sfx + ".example.com"
	out, err := c.CreateHostedZone(ctx, &awsroute53.CreateHostedZoneInput{
		Name: aws.String(zoneName), CallerReference: aws.String("ref-" + sfx),
	})
	require.NoError(t, err)
	zoneID := aws.ToString(out.HostedZone.Id)
	_, err = c.ChangeResourceRecordSets(ctx, &awsroute53.ChangeResourceRecordSetsInput{
		HostedZoneId: aws.String(zoneID),
		ChangeBatch: &route53types.ChangeBatch{Changes: []route53types.Change{{
			Action: route53types.ChangeActionCreate,
			ResourceRecordSet: &route53types.ResourceRecordSet{
				Name: aws.String("www." + zoneName), Type: route53types.RRTypeA, TTL: aws.Int64(300),
				ResourceRecords: []route53types.ResourceRecord{{Value: aws.String("192.0.2.10")}},
			},
		}}},
	})
	require.NoError(t, err)
	return resourceCheck{
		name: "route53",
		verify: func(t *testing.T, s *server) {
			ctx := context.Background()
			c := awsroute53.NewFromConfig(awsCfg(t, s), func(o *awsroute53.Options) { o.BaseEndpoint = aws.String(s.base) })
			z, err := c.GetHostedZone(ctx, &awsroute53.GetHostedZoneInput{Id: aws.String(zoneID)})
			require.NoError(t, err)
			require.Contains(t, aws.ToString(z.HostedZone.Name), zoneName)
			rr, err := c.ListResourceRecordSets(ctx, &awsroute53.ListResourceRecordSetsInput{HostedZoneId: aws.String(zoneID)})
			require.NoError(t, err)
			found := false
			for _, r := range rr.ResourceRecordSets {
				if aws.ToString(r.Name) == "www."+zoneName {
					found = true
				}
			}
			require.True(t, found)
		},
		gone: func(t *testing.T, s *server) {
			c := awsroute53.NewFromConfig(awsCfg(t, s), func(o *awsroute53.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.GetHostedZone(context.Background(), &awsroute53.GetHostedZoneInput{Id: aws.String(zoneID)})
			require.Error(t, err)
		},
	}
}

func seedAWSRDS(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awsrds.NewFromConfig(awsCfg(t, s), func(o *awsrds.Options) { o.BaseEndpoint = aws.String(s.base) })
	id := "rt-db-" + sfx
	_, err := c.CreateDBInstance(ctx, &awsrds.CreateDBInstanceInput{
		DBInstanceIdentifier: aws.String(id), DBInstanceClass: aws.String("db.t3.micro"),
		Engine: aws.String("mysql"), MasterUsername: aws.String("admin"), MasterUserPassword: aws.String("password123"),
	})
	require.NoError(t, err)
	return resourceCheck{
		name: "rds",
		verify: func(t *testing.T, s *server) {
			c := awsrds.NewFromConfig(awsCfg(t, s), func(o *awsrds.Options) { o.BaseEndpoint = aws.String(s.base) })
			out, err := c.DescribeDBInstances(context.Background(), &awsrds.DescribeDBInstancesInput{DBInstanceIdentifier: aws.String(id)})
			require.NoError(t, err)
			require.Len(t, out.DBInstances, 1)
			require.Equal(t, "available", aws.ToString(out.DBInstances[0].DBInstanceStatus))
		},
		gone: func(t *testing.T, s *server) {
			c := awsrds.NewFromConfig(awsCfg(t, s), func(o *awsrds.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.DescribeDBInstances(context.Background(), &awsrds.DescribeDBInstancesInput{DBInstanceIdentifier: aws.String(id)})
			require.Error(t, err)
		},
	}
}

func seedAWSElastiCache(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awselasticache.NewFromConfig(awsCfg(t, s), func(o *awselasticache.Options) { o.BaseEndpoint = aws.String(s.base) })
	id := "rt-cache-" + sfx
	_, err := c.CreateCacheCluster(ctx, &awselasticache.CreateCacheClusterInput{
		CacheClusterId: aws.String(id), Engine: aws.String("redis"),
		CacheNodeType: aws.String("cache.t3.micro"), NumCacheNodes: aws.Int32(1),
	})
	require.NoError(t, err)
	return resourceCheck{
		name: "elasticache",
		verify: func(t *testing.T, s *server) {
			c := awselasticache.NewFromConfig(awsCfg(t, s), func(o *awselasticache.Options) { o.BaseEndpoint = aws.String(s.base) })
			out, err := c.DescribeCacheClusters(context.Background(), &awselasticache.DescribeCacheClustersInput{CacheClusterId: aws.String(id)})
			require.NoError(t, err)
			require.Len(t, out.CacheClusters, 1)
		},
		gone: func(t *testing.T, s *server) {
			c := awselasticache.NewFromConfig(awsCfg(t, s), func(o *awselasticache.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.DescribeCacheClusters(context.Background(), &awselasticache.DescribeCacheClustersInput{CacheClusterId: aws.String(id)})
			require.Error(t, err)
		},
	}
}

func seedAWSECS(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awsecs.NewFromConfig(awsCfg(t, s), func(o *awsecs.Options) { o.BaseEndpoint = aws.String(s.base) })
	name := "rt-ecs-" + sfx
	out, err := c.CreateCluster(ctx, &awsecs.CreateClusterInput{
		ClusterName: aws.String(name),
		Tags:        []ecstypes.Tag{{Key: aws.String("suite"), Value: aws.String("exportimport")}},
	})
	require.NoError(t, err)
	arn := aws.ToString(out.Cluster.ClusterArn)
	_, err = c.RegisterTaskDefinition(ctx, &awsecs.RegisterTaskDefinitionInput{
		Family: aws.String("rt-task-" + sfx),
		ContainerDefinitions: []ecstypes.ContainerDefinition{
			{Name: aws.String("app"), Image: aws.String("nginx:latest")},
		},
		Cpu: aws.String("256"), Memory: aws.String("512"),
	})
	require.NoError(t, err)
	return resourceCheck{
		name: "ecs",
		verify: func(t *testing.T, s *server) {
			ctx := context.Background()
			c := awsecs.NewFromConfig(awsCfg(t, s), func(o *awsecs.Options) { o.BaseEndpoint = aws.String(s.base) })
			d, err := c.DescribeClusters(ctx, &awsecs.DescribeClustersInput{Clusters: []string{arn}})
			require.NoError(t, err)
			require.Len(t, d.Clusters, 1)
			require.Equal(t, name, aws.ToString(d.Clusters[0].ClusterName))
			td, err := c.DescribeTaskDefinition(ctx, &awsecs.DescribeTaskDefinitionInput{TaskDefinition: aws.String("rt-task-" + sfx + ":1")})
			require.NoError(t, err)
			require.NotNil(t, td.TaskDefinition)
		},
		gone: func(t *testing.T, s *server) {
			c := awsecs.NewFromConfig(awsCfg(t, s), func(o *awsecs.Options) { o.BaseEndpoint = aws.String(s.base) })
			d, err := c.DescribeClusters(context.Background(), &awsecs.DescribeClustersInput{Clusters: []string{arn}})
			if err == nil {
				require.Empty(t, d.Clusters)
			}
		},
	}
}

const awsSimpleTemplate = `{
  "AWSTemplateFormatVersion": "2010-09-09",
  "Resources": {
    "MyBucket": {"Type": "AWS::S3::Bucket", "Properties": {}},
    "MyQueue": {"Type": "AWS::SQS::Queue", "Properties": {}}
  }
}`

func seedAWSCloudFormation(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awscf.NewFromConfig(awsCfg(t, s), func(o *awscf.Options) { o.BaseEndpoint = aws.String(s.base) })
	name := "rt-stack-" + sfx
	_, err := c.CreateStack(ctx, &awscf.CreateStackInput{
		StackName: aws.String(name), TemplateBody: aws.String(awsSimpleTemplate),
		Tags: []cfntypes.Tag{{Key: aws.String("suite"), Value: aws.String("exportimport")}},
	})
	require.NoError(t, err)
	return resourceCheck{
		name: "cloudformation",
		verify: func(t *testing.T, s *server) {
			ctx := context.Background()
			c := awscf.NewFromConfig(awsCfg(t, s), func(o *awscf.Options) { o.BaseEndpoint = aws.String(s.base) })
			out, err := c.DescribeStacks(ctx, &awscf.DescribeStacksInput{StackName: aws.String(name)})
			require.NoError(t, err)
			require.Len(t, out.Stacks, 1)
			require.Equal(t, cfntypes.StackStatusCreateComplete, out.Stacks[0].StackStatus)
		},
		gone: func(t *testing.T, s *server) {
			c := awscf.NewFromConfig(awsCfg(t, s), func(o *awscf.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.DescribeStacks(context.Background(), &awscf.DescribeStacksInput{StackName: aws.String(name)})
			require.Error(t, err)
		},
	}
}

func seedAWSEMR(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awsemr.NewFromConfig(awsCfg(t, s), func(o *awsemr.Options) { o.BaseEndpoint = aws.String(s.base) })
	name := "rt-emr-" + sfx
	out, err := c.RunJobFlow(ctx, &awsemr.RunJobFlowInput{
		Name: aws.String(name), ReleaseLabel: aws.String("emr-6.10.0"),
		Instances: &emrtypes.JobFlowInstancesConfig{
			MasterInstanceType: aws.String("m5.xlarge"), SlaveInstanceType: aws.String("m5.xlarge"),
			InstanceCount: aws.Int32(3), KeepJobFlowAliveWhenNoSteps: aws.Bool(true),
		},
		ServiceRole: aws.String("EMR_DefaultRole"), JobFlowRole: aws.String("EMR_EC2_DefaultRole"),
		Tags: []emrtypes.Tag{{Key: aws.String("suite"), Value: aws.String("exportimport")}},
	})
	require.NoError(t, err)
	id := aws.ToString(out.JobFlowId)
	return resourceCheck{
		name: "emr",
		verify: func(t *testing.T, s *server) {
			c := awsemr.NewFromConfig(awsCfg(t, s), func(o *awsemr.Options) { o.BaseEndpoint = aws.String(s.base) })
			d, err := c.DescribeCluster(context.Background(), &awsemr.DescribeClusterInput{ClusterId: aws.String(id)})
			require.NoError(t, err)
			require.Equal(t, name, aws.ToString(d.Cluster.Name))
			require.Equal(t, emrtypes.ClusterStateWaiting, d.Cluster.Status.State)
		},
		gone: func(t *testing.T, s *server) {
			c := awsemr.NewFromConfig(awsCfg(t, s), func(o *awsemr.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.DescribeCluster(context.Background(), &awsemr.DescribeClusterInput{ClusterId: aws.String(id)})
			require.Error(t, err)
		},
	}
}

func seedAWSEMRContainers(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awsemrc.NewFromConfig(awsCfg(t, s), func(o *awsemrc.Options) { o.BaseEndpoint = aws.String(s.base) })
	name := "rt-emrc-" + sfx
	out, err := c.CreateVirtualCluster(ctx, &awsemrc.CreateVirtualClusterInput{
		Name: aws.String(name),
		ContainerProvider: &emrctypes.ContainerProvider{
			Type: emrctypes.ContainerProviderTypeEks, Id: aws.String("rt-eks-cluster"),
			Info: &emrctypes.ContainerInfoMemberEksInfo{Value: emrctypes.EksInfo{Namespace: aws.String("emr")}},
		},
	})
	require.NoError(t, err)
	id := aws.ToString(out.Id)
	return resourceCheck{
		name: "emrcontainers",
		verify: func(t *testing.T, s *server) {
			c := awsemrc.NewFromConfig(awsCfg(t, s), func(o *awsemrc.Options) { o.BaseEndpoint = aws.String(s.base) })
			d, err := c.DescribeVirtualCluster(context.Background(), &awsemrc.DescribeVirtualClusterInput{Id: aws.String(id)})
			require.NoError(t, err)
			require.Equal(t, name, aws.ToString(d.VirtualCluster.Name))
			require.Equal(t, emrctypes.VirtualClusterStateRunning, d.VirtualCluster.State)
		},
		gone: func(t *testing.T, s *server) {
			c := awsemrc.NewFromConfig(awsCfg(t, s), func(o *awsemrc.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.DescribeVirtualCluster(context.Background(), &awsemrc.DescribeVirtualClusterInput{Id: aws.String(id)})
			require.Error(t, err)
		},
	}
}

func seedAWSEventBridge(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awseb.NewFromConfig(awsCfg(t, s), func(o *awseb.Options) { o.BaseEndpoint = aws.String(s.base) })
	name := "rt-rule-" + sfx
	_, err := c.PutRule(ctx, &awseb.PutRuleInput{
		Name: aws.String(name), EventPattern: aws.String(`{"source":["aws.emr"]}`),
		State: ebtypes.RuleStateEnabled, Description: aws.String("exportimport rule"),
	})
	require.NoError(t, err)
	_, err = c.PutTargets(ctx, &awseb.PutTargetsInput{
		Rule:    aws.String(name),
		Targets: []ebtypes.Target{{Id: aws.String("t1"), Arn: aws.String("arn:aws:sqs:us-east-1:000000000000:rt-target")}},
	})
	require.NoError(t, err)
	archive := "rt-archive-" + sfx
	_, err = c.CreateArchive(ctx, &awseb.CreateArchiveInput{
		ArchiveName: aws.String(archive), EventSourceArn: aws.String("arn:aws:events:us-east-1:000000000000:event-bus/default"),
		Description: aws.String("exportimport archive"),
	})
	require.NoError(t, err)
	return resourceCheck{
		name: "eventbridge",
		verify: func(t *testing.T, s *server) {
			ctx := context.Background()
			c := awseb.NewFromConfig(awsCfg(t, s), func(o *awseb.Options) { o.BaseEndpoint = aws.String(s.base) })
			r, err := c.DescribeRule(ctx, &awseb.DescribeRuleInput{Name: aws.String(name)})
			require.NoError(t, err)
			require.Equal(t, "exportimport rule", aws.ToString(r.Description))
			tg, err := c.ListTargetsByRule(ctx, &awseb.ListTargetsByRuleInput{Rule: aws.String(name)})
			require.NoError(t, err)
			require.Len(t, tg.Targets, 1)
			a, err := c.DescribeArchive(ctx, &awseb.DescribeArchiveInput{ArchiveName: aws.String(archive)})
			require.NoError(t, err)
			require.Equal(t, "exportimport archive", aws.ToString(a.Description))
		},
		gone: func(t *testing.T, s *server) {
			c := awseb.NewFromConfig(awsCfg(t, s), func(o *awseb.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.DescribeRule(context.Background(), &awseb.DescribeRuleInput{Name: aws.String(name)})
			require.Error(t, err)
		},
	}
}

func seedAWSEKS(t *testing.T, s *server, sfx string) resourceCheck {
	name := "rt-eks-" + sfx
	do := func(s *server, method, path string, body any) (int, map[string]any) {
		var rd io.Reader
		if body != nil {
			b, err := json.Marshal(body)
			require.NoError(t, err)
			rd = bytes.NewReader(b)
		}
		req, err := http.NewRequest(method, s.base+path, rd)
		require.NoError(t, err)
		req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=test/20240101/us-east-1/eks/aws4_request, SignedHeaders=host, Signature=abc")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		var out map[string]any
		_ = json.Unmarshal(data, &out)
		return resp.StatusCode, out
	}
	code, out := do(s, "POST", "/clusters", map[string]any{
		"name": name, "version": "1.29",
		"resourcesVpcConfig": map[string]any{"subnetIds": []string{"subnet-1", "subnet-2"}},
	})
	require.Equalf(t, http.StatusOK, code, "create EKS cluster: %v", out)
	return resourceCheck{
		name: "eks",
		verify: func(t *testing.T, s *server) {
			code, out := do(s, "GET", "/clusters/"+name, nil)
			require.Equalf(t, http.StatusOK, code, "get EKS cluster: %v", out)
			cl, _ := out["cluster"].(map[string]any)
			require.Equal(t, name, cl["name"])
			require.Equal(t, "ACTIVE", cl["status"])
		},
		gone: func(t *testing.T, s *server) {
			code, _ := do(s, "GET", "/clusters/"+name, nil)
			require.NotEqual(t, http.StatusOK, code)
		},
	}
}

func seedAWSKinesis(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awskinesis.NewFromConfig(awsCfg(t, s), func(o *awskinesis.Options) { o.BaseEndpoint = aws.String(s.base) })
	name := "rt-kinesis-" + sfx
	_, err := c.CreateStream(ctx, &awskinesis.CreateStreamInput{
		StreamName: aws.String(name), ShardCount: aws.Int32(2),
		Tags: map[string]string{"suite": "exportimport"},
	})
	require.NoError(t, err)
	partKey := "pk1"
	data := []byte("kinesis-payload-" + sfx)
	_, err = c.PutRecord(ctx, &awskinesis.PutRecordInput{
		StreamName: aws.String(name), PartitionKey: aws.String(partKey), Data: data,
	})
	require.NoError(t, err)
	return resourceCheck{
		name: "kinesis",
		verify: func(t *testing.T, s *server) {
			ctx := context.Background()
			c := awskinesis.NewFromConfig(awsCfg(t, s), func(o *awskinesis.Options) { o.BaseEndpoint = aws.String(s.base) })
			d, err := c.DescribeStream(ctx, &awskinesis.DescribeStreamInput{StreamName: aws.String(name)})
			require.NoError(t, err)
			require.Equal(t, kinesistypes.StreamStatusActive, d.StreamDescription.StreamStatus)
			require.Len(t, d.StreamDescription.Shards, 2)
			found := false
			for _, sh := range d.StreamDescription.Shards {
				it, err := c.GetShardIterator(ctx, &awskinesis.GetShardIteratorInput{
					StreamName: aws.String(name), ShardId: sh.ShardId,
					ShardIteratorType: kinesistypes.ShardIteratorTypeTrimHorizon,
				})
				require.NoError(t, err)
				recs, err := c.GetRecords(ctx, &awskinesis.GetRecordsInput{ShardIterator: it.ShardIterator})
				require.NoError(t, err)
				for _, r := range recs.Records {
					if string(r.Data) == string(data) {
						found = true
					}
				}
			}
			require.True(t, found, "put record must survive export/import")
		},
		gone: func(t *testing.T, s *server) {
			c := awskinesis.NewFromConfig(awsCfg(t, s), func(o *awskinesis.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.DescribeStream(context.Background(), &awskinesis.DescribeStreamInput{StreamName: aws.String(name)})
			require.Error(t, err)
		},
	}
}

func seedAWSECR(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awsecr.NewFromConfig(awsCfg(t, s), func(o *awsecr.Options) { o.BaseEndpoint = aws.String(s.base) })
	name := "rt-ecr-" + sfx
	_, err := c.CreateRepository(ctx, &awsecr.CreateRepositoryInput{
		RepositoryName:             aws.String(name),
		ImageScanningConfiguration: &ecrtypes.ImageScanningConfiguration{ScanOnPush: true},
		Tags:                       []ecrtypes.Tag{{Key: aws.String("suite"), Value: aws.String("exportimport")}},
	})
	require.NoError(t, err)
	manifest := `{"schemaVersion":2,"mediaType":"application/vnd.docker.distribution.manifest.v2+json","layers":[]}`
	_, err = c.PutImage(ctx, &awsecr.PutImageInput{
		RepositoryName: aws.String(name), ImageManifest: aws.String(manifest), ImageTag: aws.String("v1"),
	})
	require.NoError(t, err)
	registryPolicy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"000000000000"},"Action":"ecr:GetRepositoryPolicy","Resource":"arn:aws:ecr:us-east-1:000000000000:repository/*"}]}`
	_, err = c.PutRegistryPolicy(ctx, &awsecr.PutRegistryPolicyInput{PolicyText: aws.String(registryPolicy)})
	require.NoError(t, err)
	return resourceCheck{
		name: "ecr",
		verify: func(t *testing.T, s *server) {
			ctx := context.Background()
			c := awsecr.NewFromConfig(awsCfg(t, s), func(o *awsecr.Options) { o.BaseEndpoint = aws.String(s.base) })
			d, err := c.DescribeRepositories(ctx, &awsecr.DescribeRepositoriesInput{RepositoryNames: []string{name}})
			require.NoError(t, err)
			require.Len(t, d.Repositories, 1)
			require.True(t, d.Repositories[0].ImageScanningConfiguration.ScanOnPush)
			imgs, err := c.ListImages(ctx, &awsecr.ListImagesInput{RepositoryName: aws.String(name)})
			require.NoError(t, err)
			require.Len(t, imgs.ImageIds, 1)
			_, err = c.BatchGetImage(ctx, &awsecr.BatchGetImageInput{
				RepositoryName: aws.String(name), ImageIds: []ecrtypes.ImageIdentifier{{ImageTag: aws.String("v1")}},
			})
			require.NoError(t, err)
			pol, err := c.GetRegistryPolicy(ctx, &awsecr.GetRegistryPolicyInput{})
			require.NoError(t, err)
			require.Equal(t, registryPolicy, aws.ToString(pol.PolicyText))
		},
		gone: func(t *testing.T, s *server) {
			c := awsecr.NewFromConfig(awsCfg(t, s), func(o *awsecr.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.DescribeRepositories(context.Background(), &awsecr.DescribeRepositoriesInput{RepositoryNames: []string{name}})
			require.Error(t, err)
		},
	}
}

func seedAWSStepFunctions(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awssfn.NewFromConfig(awsCfg(t, s), func(o *awssfn.Options) { o.BaseEndpoint = aws.String(s.base) })
	name := "rt-sfn-" + sfx
	def := `{"StartAt":"Pass","States":{"Pass":{"Type":"Pass","End":true}}}`
	out, err := c.CreateStateMachine(ctx, &awssfn.CreateStateMachineInput{
		Name: aws.String(name), Definition: aws.String(def),
		RoleArn: aws.String("arn:aws:iam::000000000000:role/sfn-rt"),
		Tags:    []sfntypes.Tag{{Key: aws.String("suite"), Value: aws.String("exportimport")}},
	})
	require.NoError(t, err)
	arn := aws.ToString(out.StateMachineArn)
	execOut, err := c.StartExecution(ctx, &awssfn.StartExecutionInput{
		StateMachineArn: aws.String(arn), Name: aws.String("rt-exec-" + sfx), Input: aws.String(`{"n":1}`),
	})
	require.NoError(t, err)
	execARN := aws.ToString(execOut.ExecutionArn)
	return resourceCheck{
		name: "stepfunctions",
		verify: func(t *testing.T, s *server) {
			ctx := context.Background()
			c := awssfn.NewFromConfig(awsCfg(t, s), func(o *awssfn.Options) { o.BaseEndpoint = aws.String(s.base) })
			sm, err := c.DescribeStateMachine(ctx, &awssfn.DescribeStateMachineInput{StateMachineArn: aws.String(arn)})
			require.NoError(t, err)
			require.Equal(t, name, aws.ToString(sm.Name))
			ex, err := c.DescribeExecution(ctx, &awssfn.DescribeExecutionInput{ExecutionArn: aws.String(execARN)})
			require.NoError(t, err)
			require.Equal(t, "rt-exec-"+sfx, aws.ToString(ex.Name))
		},
		gone: func(t *testing.T, s *server) {
			c := awssfn.NewFromConfig(awsCfg(t, s), func(o *awssfn.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.DescribeStateMachine(context.Background(), &awssfn.DescribeStateMachineInput{StateMachineArn: aws.String(arn)})
			require.Error(t, err)
		},
	}
}

func seedAWSKMS(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awskms.NewFromConfig(awsCfg(t, s), func(o *awskms.Options) { o.BaseEndpoint = aws.String(s.base) })
	keyOut, err := c.CreateKey(ctx, &awskms.CreateKeyInput{
		Description: aws.String("exportimport kms key"),
		KeyUsage:    kmstypes.KeyUsageTypeEncryptDecrypt,
		Tags:        []kmstypes.Tag{{TagKey: aws.String("suite"), TagValue: aws.String("exportimport")}},
	})
	require.NoError(t, err)
	keyID := aws.ToString(keyOut.KeyMetadata.KeyId)
	alias := "alias/rt-" + sfx
	_, err = c.CreateAlias(ctx, &awskms.CreateAliasInput{AliasName: aws.String(alias), TargetKeyId: aws.String(keyID)})
	require.NoError(t, err)
	const plaintext = "kms-export-import-plaintext"
	enc, err := c.Encrypt(ctx, &awskms.EncryptInput{KeyId: aws.String(keyID), Plaintext: []byte(plaintext)})
	require.NoError(t, err)
	return resourceCheck{
		name: "kms",
		verify: func(t *testing.T, s *server) {
			ctx := context.Background()
			c := awskms.NewFromConfig(awsCfg(t, s), func(o *awskms.Options) { o.BaseEndpoint = aws.String(s.base) })
			d, err := c.DescribeKey(ctx, &awskms.DescribeKeyInput{KeyId: aws.String(keyID)})
			require.NoError(t, err)
			require.Equal(t, "exportimport kms key", aws.ToString(d.KeyMetadata.Description))
			a, err := c.ListAliases(ctx, &awskms.ListAliasesInput{KeyId: aws.String(keyID)})
			require.NoError(t, err)
			found := false
			for _, al := range a.Aliases {
				if aws.ToString(al.AliasName) == alias {
					found = true
				}
			}
			require.True(t, found)
			dec, err := c.Decrypt(ctx, &awskms.DecryptInput{CiphertextBlob: enc.CiphertextBlob})
			require.NoError(t, err, "restored key material must still decrypt")
			require.Equal(t, plaintext, string(dec.Plaintext))
		},
		gone: func(t *testing.T, s *server) {
			c := awskms.NewFromConfig(awsCfg(t, s), func(o *awskms.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.DescribeKey(context.Background(), &awskms.DescribeKeyInput{KeyId: aws.String(keyID)})
			require.Error(t, err)
		},
	}
}

func seedAWSSecretsManager(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awssm.NewFromConfig(awsCfg(t, s), func(o *awssm.Options) { o.BaseEndpoint = aws.String(s.base) })
	name := "rt-secret-" + sfx
	out, err := c.CreateSecret(ctx, &awssm.CreateSecretInput{
		Name: aws.String(name), SecretString: aws.String("secret-one"),
		Tags: []smtypes.Tag{{Key: aws.String("suite"), Value: aws.String("exportimport")}},
	})
	require.NoError(t, err)
	secretID := aws.ToString(out.ARN)
	_, err = c.PutSecretValue(ctx, &awssm.PutSecretValueInput{SecretId: aws.String(secretID), SecretString: aws.String("secret-two")})
	require.NoError(t, err)
	return resourceCheck{
		name: "secretsmanager",
		verify: func(t *testing.T, s *server) {
			ctx := context.Background()
			c := awssm.NewFromConfig(awsCfg(t, s), func(o *awssm.Options) { o.BaseEndpoint = aws.String(s.base) })
			got, err := c.GetSecretValue(ctx, &awssm.GetSecretValueInput{SecretId: aws.String(name)})
			require.NoError(t, err)
			require.Equal(t, "secret-two", aws.ToString(got.SecretString))
			d, err := c.DescribeSecret(ctx, &awssm.DescribeSecretInput{SecretId: aws.String(name)})
			require.NoError(t, err)
			require.Len(t, d.Tags, 1)
			versions, err := c.ListSecretVersionIds(ctx, &awssm.ListSecretVersionIdsInput{SecretId: aws.String(name)})
			require.NoError(t, err)
			require.Len(t, versions.Versions, 2)
		},
		gone: func(t *testing.T, s *server) {
			c := awssm.NewFromConfig(awsCfg(t, s), func(o *awssm.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.GetSecretValue(context.Background(), &awssm.GetSecretValueInput{SecretId: aws.String(name)})
			require.Error(t, err)
		},
	}
}

func seedAWSSSM(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awsssm.NewFromConfig(awsCfg(t, s), func(o *awsssm.Options) { o.BaseEndpoint = aws.String(s.base) })
	name := "/rt/param-" + sfx
	_, err := c.PutParameter(ctx, &awsssm.PutParameterInput{
		Name: aws.String(name), Value: aws.String("value-v1"), Type: ssmtypes.ParameterTypeString,
		Tags: []ssmtypes.Tag{{Key: aws.String("suite"), Value: aws.String("exportimport")}},
	})
	require.NoError(t, err)
	_, err = c.PutParameter(ctx, &awsssm.PutParameterInput{
		Name: aws.String(name), Value: aws.String("value-v2"), Type: ssmtypes.ParameterTypeString, Overwrite: aws.Bool(true),
	})
	require.NoError(t, err)
	_, err = c.LabelParameterVersion(ctx, &awsssm.LabelParameterVersionInput{
		Name: aws.String(name), ParameterVersion: aws.Int64(2), Labels: []string{"prod"},
	})
	require.NoError(t, err)
	return resourceCheck{
		name: "ssm",
		verify: func(t *testing.T, s *server) {
			ctx := context.Background()
			c := awsssm.NewFromConfig(awsCfg(t, s), func(o *awsssm.Options) { o.BaseEndpoint = aws.String(s.base) })
			p, err := c.GetParameter(ctx, &awsssm.GetParameterInput{Name: aws.String(name)})
			require.NoError(t, err)
			require.Equal(t, "value-v2", aws.ToString(p.Parameter.Value))
			hist, err := c.GetParameterHistory(ctx, &awsssm.GetParameterHistoryInput{Name: aws.String(name)})
			require.NoError(t, err)
			require.Len(t, hist.Parameters, 1)
			require.Equal(t, "value-v1", aws.ToString(hist.Parameters[0].Value))
			lbl, err := c.GetParameter(ctx, &awsssm.GetParameterInput{Name: aws.String(name + ":prod")})
			require.NoError(t, err)
			require.Equal(t, "value-v2", aws.ToString(lbl.Parameter.Value))
		},
		gone: func(t *testing.T, s *server) {
			c := awsssm.NewFromConfig(awsCfg(t, s), func(o *awsssm.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.GetParameter(context.Background(), &awsssm.GetParameterInput{Name: aws.String(name)})
			require.Error(t, err)
		},
	}
}

func seedAWSAPIGateway(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awsapigw.NewFromConfig(awsCfg(t, s), func(o *awsapigw.Options) { o.BaseEndpoint = aws.String(s.base) })
	out, err := c.CreateRestApi(ctx, &awsapigw.CreateRestApiInput{
		Name: aws.String("rt-api-" + sfx), Description: aws.String("exportimport api"),
	})
	require.NoError(t, err)
	id := aws.ToString(out.Id)
	return resourceCheck{
		name: "apigateway",
		verify: func(t *testing.T, s *server) {
			c := awsapigw.NewFromConfig(awsCfg(t, s), func(o *awsapigw.Options) { o.BaseEndpoint = aws.String(s.base) })
			got, err := c.GetRestApi(context.Background(), &awsapigw.GetRestApiInput{RestApiId: aws.String(id)})
			require.NoError(t, err)
			require.Equal(t, "rt-api-"+sfx, aws.ToString(got.Name))
		},
		gone: func(t *testing.T, s *server) {
			c := awsapigw.NewFromConfig(awsCfg(t, s), func(o *awsapigw.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.GetRestApi(context.Background(), &awsapigw.GetRestApiInput{RestApiId: aws.String(id)})
			require.Error(t, err)
		},
	}
}

func seedAWSCWLogs(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awscwl.NewFromConfig(awsCfg(t, s), func(o *awscwl.Options) { o.BaseEndpoint = aws.String(s.base) })
	group := "/rt/logs-" + sfx
	stream := "main"
	_, err := c.CreateLogGroup(ctx, &awscwl.CreateLogGroupInput{
		LogGroupName: aws.String(group), Tags: map[string]string{"suite": "exportimport"},
	})
	require.NoError(t, err)
	_, err = c.PutRetentionPolicy(ctx, &awscwl.PutRetentionPolicyInput{LogGroupName: aws.String(group), RetentionInDays: aws.Int32(7)})
	require.NoError(t, err)
	_, err = c.CreateLogStream(ctx, &awscwl.CreateLogStreamInput{LogGroupName: aws.String(group), LogStreamName: aws.String(stream)})
	require.NoError(t, err)
	now := time.Now().UnixMilli()
	_, err = c.PutLogEvents(ctx, &awscwl.PutLogEventsInput{
		LogGroupName: aws.String(group), LogStreamName: aws.String(stream),
		LogEvents: []cwltypes.InputLogEvent{
			{Timestamp: aws.Int64(now), Message: aws.String("INFO started")},
			{Timestamp: aws.Int64(now + 1), Message: aws.String("ERROR failed")},
		},
	})
	require.NoError(t, err)
	_, err = c.PutQueryDefinition(ctx, &awscwl.PutQueryDefinitionInput{
		Name: aws.String("rt-query-" + sfx), QueryString: aws.String("fields @message"), LogGroupNames: []string{group},
	})
	require.NoError(t, err)
	qOut, err := c.StartQuery(ctx, &awscwl.StartQueryInput{
		LogGroupName: aws.String(group), StartTime: aws.Int64(now - 1000), EndTime: aws.Int64(now + 1000),
		QueryString: aws.String("fields @message"),
	})
	require.NoError(t, err)
	queryID := aws.ToString(qOut.QueryId)
	expOut, err := c.CreateExportTask(ctx, &awscwl.CreateExportTaskInput{
		TaskName: aws.String("rt-export-" + sfx), LogGroupName: aws.String(group),
		From: aws.Int64(now - 1000), To: aws.Int64(now + 1000),
		Destination: aws.String("rt-export-bucket"), DestinationPrefix: aws.String("logs/"),
	})
	require.NoError(t, err)
	exportID := aws.ToString(expOut.TaskId)
	return resourceCheck{
		name: "cw_logs",
		verify: func(t *testing.T, s *server) {
			ctx := context.Background()
			c := awscwl.NewFromConfig(awsCfg(t, s), func(o *awscwl.Options) { o.BaseEndpoint = aws.String(s.base) })
			groups, err := c.DescribeLogGroups(ctx, &awscwl.DescribeLogGroupsInput{LogGroupNamePrefix: aws.String(group)})
			require.NoError(t, err)
			require.Len(t, groups.LogGroups, 1)
			require.Equal(t, int32(7), aws.ToInt32(groups.LogGroups[0].RetentionInDays))
			ev, err := c.GetLogEvents(ctx, &awscwl.GetLogEventsInput{LogGroupName: aws.String(group), LogStreamName: aws.String(stream)})
			require.NoError(t, err)
			require.Len(t, ev.Events, 2)
			require.Equal(t, "ERROR failed", aws.ToString(ev.Events[1].Message))
			if _, err := c.GetQueryResults(ctx, &awscwl.GetQueryResultsInput{QueryId: aws.String(queryID)}); err != nil {
				require.NoError(t, err, "started query must survive export/import")
			}
			tasks, err := c.DescribeExportTasks(ctx, &awscwl.DescribeExportTasksInput{TaskId: aws.String(exportID)})
			require.NoError(t, err)
			require.Len(t, tasks.ExportTasks, 1)
			require.Equal(t, group, aws.ToString(tasks.ExportTasks[0].LogGroupName))
		},
		gone: func(t *testing.T, s *server) {
			c := awscwl.NewFromConfig(awsCfg(t, s), func(o *awscwl.Options) { o.BaseEndpoint = aws.String(s.base) })
			groups, err := c.DescribeLogGroups(context.Background(), &awscwl.DescribeLogGroupsInput{LogGroupNamePrefix: aws.String(group)})
			require.NoError(t, err)
			require.Empty(t, groups.LogGroups)
		},
	}
}

func seedAWSCW(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awscw.NewFromConfig(awsCfg(t, s), func(o *awscw.Options) { o.BaseEndpoint = aws.String(s.base) })
	alarm := "rt-alarm-" + sfx
	_, err := c.PutMetricAlarm(ctx, &awscw.PutMetricAlarmInput{
		AlarmName: aws.String(alarm), ComparisonOperator: cwtypes.ComparisonOperatorGreaterThanThreshold,
		EvaluationPeriods: aws.Int32(1), MetricName: aws.String("Errors"), Namespace: aws.String("RT/Test"),
		Period: aws.Int32(60), Statistic: cwtypes.StatisticSum, Threshold: aws.Float64(1),
	})
	require.NoError(t, err)
	dashboard := "rt-dash-" + sfx
	_, err = c.PutDashboard(ctx, &awscw.PutDashboardInput{
		DashboardName: aws.String(dashboard), DashboardBody: aws.String(`{"widgets":[]}`),
	})
	require.NoError(t, err)
	now := time.Now()
	_, err = c.PutMetricData(ctx, &awscw.PutMetricDataInput{
		Namespace: aws.String("RT/Test"),
		MetricData: []cwtypes.MetricDatum{{
			MetricName: aws.String("Errors"), Value: aws.Float64(3), Unit: cwtypes.StandardUnitCount, Timestamp: aws.Time(now),
		}},
	})
	require.NoError(t, err)
	return resourceCheck{
		name: "cloudwatch",
		verify: func(t *testing.T, s *server) {
			ctx := context.Background()
			c := awscw.NewFromConfig(awsCfg(t, s), func(o *awscw.Options) { o.BaseEndpoint = aws.String(s.base) })
			a, err := c.DescribeAlarms(ctx, &awscw.DescribeAlarmsInput{AlarmNames: []string{alarm}})
			require.NoError(t, err)
			require.Len(t, a.MetricAlarms, 1)
			require.Equal(t, "RT/Test", aws.ToString(a.MetricAlarms[0].Namespace))
			lm, err := c.ListMetrics(ctx, &awscw.ListMetricsInput{Namespace: aws.String("RT/Test")})
			require.NoError(t, err)
			require.NotEmpty(t, lm.Metrics, "restored metric must be visible to ListMetrics (account preserved)")
			d, err := c.GetDashboard(ctx, &awscw.GetDashboardInput{DashboardName: aws.String(dashboard)})
			require.NoError(t, err)
			require.Equal(t, `{"widgets":[]}`, aws.ToString(d.DashboardBody))
			m, err := c.GetMetricStatistics(ctx, &awscw.GetMetricStatisticsInput{
				Namespace: aws.String("RT/Test"), MetricName: aws.String("Errors"),
				StartTime: aws.Time(now.Add(-time.Hour)), EndTime: aws.Time(now.Add(time.Hour)),
				Period: aws.Int32(60), Statistics: []cwtypes.Statistic{cwtypes.StatisticSum},
			})
			require.NoError(t, err)
			require.NotEmpty(t, m.Datapoints, "metric data must survive export/import")
		},
		gone: func(t *testing.T, s *server) {
			c := awscw.NewFromConfig(awsCfg(t, s), func(o *awscw.Options) { o.BaseEndpoint = aws.String(s.base) })
			a, err := c.DescribeAlarms(context.Background(), &awscw.DescribeAlarmsInput{AlarmNames: []string{alarm}})
			require.NoError(t, err)
			require.Empty(t, a.MetricAlarms)
		},
	}
}

func seedAWSCognito(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awscognitoidp.NewFromConfig(awsCfg(t, s), func(o *awscognitoidp.Options) { o.BaseEndpoint = aws.String(s.base) })
	out, err := c.CreateUserPool(ctx, &awscognitoidp.CreateUserPoolInput{
		PoolName: aws.String("rt-pool-" + sfx),
	})
	require.NoError(t, err)
	poolID := aws.ToString(out.UserPool.Id)
	return resourceCheck{
		name: "cognito",
		verify: func(t *testing.T, s *server) {
			c := awscognitoidp.NewFromConfig(awsCfg(t, s), func(o *awscognitoidp.Options) { o.BaseEndpoint = aws.String(s.base) })
			p, err := c.DescribeUserPool(context.Background(), &awscognitoidp.DescribeUserPoolInput{UserPoolId: aws.String(poolID)})
			require.NoError(t, err)
			require.Equal(t, "rt-pool-"+sfx, aws.ToString(p.UserPool.Name))
		},
		gone: func(t *testing.T, s *server) {
			c := awscognitoidp.NewFromConfig(awsCfg(t, s), func(o *awscognitoidp.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.DescribeUserPool(context.Background(), &awscognitoidp.DescribeUserPoolInput{UserPoolId: aws.String(poolID)})
			require.Error(t, err)
		},
	}
}

func seedAWSCognitoIdentity(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awscognitoidentity.NewFromConfig(awsCfg(t, s), func(o *awscognitoidentity.Options) { o.BaseEndpoint = aws.String(s.base) })
	out, err := c.CreateIdentityPool(ctx, &awscognitoidentity.CreateIdentityPoolInput{
		IdentityPoolName: aws.String("rt-idpool-" + sfx), AllowUnauthenticatedIdentities: true,
	})
	require.NoError(t, err)
	poolID := aws.ToString(out.IdentityPoolId)
	return resourceCheck{
		name: "cognitoidentity",
		verify: func(t *testing.T, s *server) {
			c := awscognitoidentity.NewFromConfig(awsCfg(t, s), func(o *awscognitoidentity.Options) { o.BaseEndpoint = aws.String(s.base) })
			p, err := c.DescribeIdentityPool(context.Background(), &awscognitoidentity.DescribeIdentityPoolInput{IdentityPoolId: aws.String(poolID)})
			require.NoError(t, err)
			require.True(t, p.AllowUnauthenticatedIdentities)
		},
		gone: func(t *testing.T, s *server) {
			c := awscognitoidentity.NewFromConfig(awsCfg(t, s), func(o *awscognitoidentity.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.DescribeIdentityPool(context.Background(), &awscognitoidentity.DescribeIdentityPoolInput{IdentityPoolId: aws.String(poolID)})
			require.Error(t, err)
		},
	}
}

func seedAWSACM(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awsacm.NewFromConfig(awsCfg(t, s), func(o *awsacm.Options) { o.BaseEndpoint = aws.String(s.base) })
	domain := "rt-" + sfx + ".example.com"
	out, err := c.RequestCertificate(ctx, &awsacm.RequestCertificateInput{
		DomainName: aws.String(domain), SubjectAlternativeNames: []string{"san1." + domain, "san2." + domain},
	})
	require.NoError(t, err)
	arn := aws.ToString(out.CertificateArn)
	return resourceCheck{
		name: "acm",
		verify: func(t *testing.T, s *server) {
			c := awsacm.NewFromConfig(awsCfg(t, s), func(o *awsacm.Options) { o.BaseEndpoint = aws.String(s.base) })
			d, err := c.DescribeCertificate(context.Background(), &awsacm.DescribeCertificateInput{CertificateArn: aws.String(arn)})
			require.NoError(t, err)
			require.Equal(t, domain, aws.ToString(d.Certificate.DomainName))
			require.Len(t, d.Certificate.SubjectAlternativeNames, 2)
		},
		gone: func(t *testing.T, s *server) {
			c := awsacm.NewFromConfig(awsCfg(t, s), func(o *awsacm.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.DescribeCertificate(context.Background(), &awsacm.DescribeCertificateInput{CertificateArn: aws.String(arn)})
			require.Error(t, err)
		},
	}
}

func seedAWSACMPCA(t *testing.T, s *server, sfx string) resourceCheck {
	created := requireAWSJSON(t, s, "ACMPrivateCA.CreateCertificateAuthority", map[string]any{
		"CertificateAuthorityConfiguration": map[string]any{
			"KeyAlgorithm": "RSA_2048", "SigningAlgorithm": "SHA256WITHRSA",
			"Subject": map[string]any{"CommonName": "rt-ca-" + sfx, "Organization": "JaisCloud"},
		},
		"CertificateAuthorityType": "ROOT",
		"Tags":                     []map[string]any{{"Key": "suite", "Value": "exportimport"}},
	})
	arn, _ := created["CertificateAuthorityArn"].(string)
	require.NotEmpty(t, arn)
	return resourceCheck{
		name: "acmpca",
		verify: func(t *testing.T, s *server) {
			out := requireAWSJSON(t, s, "ACMPrivateCA.DescribeCertificateAuthority", map[string]any{"CertificateAuthorityArn": arn})
			ca, _ := out["CertificateAuthority"].(map[string]any)
			require.Equal(t, "PENDING_CERTIFICATE", ca["Status"])
			cfg, _ := ca["CertificateAuthorityConfiguration"].(map[string]any)
			subj, _ := cfg["Subject"].(map[string]any)
			require.Equal(t, "rt-ca-"+sfx, subj["CommonName"])
		},
		gone: func(t *testing.T, s *server) {
			code, _ := awsTargetCall(t, s, "ACMPrivateCA.DescribeCertificateAuthority", map[string]any{"CertificateAuthorityArn": arn})
			require.NotEqual(t, http.StatusOK, code)
		},
	}
}

func seedAWSSES(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awsses.NewFromConfig(awsCfg(t, s), func(o *awsses.Options) { o.BaseEndpoint = aws.String(s.base) })
	email := "rt-" + sfx + "@example.com"
	_, err := c.VerifyEmailIdentity(ctx, &awsses.VerifyEmailIdentityInput{EmailAddress: aws.String(email)})
	require.NoError(t, err)
	return resourceCheck{
		name: "ses",
		verify: func(t *testing.T, s *server) {
			c := awsses.NewFromConfig(awsCfg(t, s), func(o *awsses.Options) { o.BaseEndpoint = aws.String(s.base) })
			out, err := c.ListIdentities(context.Background(), &awsses.ListIdentitiesInput{})
			require.NoError(t, err)
			require.Contains(t, out.Identities, email)
			attrs, err := c.GetIdentityVerificationAttributes(context.Background(), &awsses.GetIdentityVerificationAttributesInput{Identities: []string{email}})
			require.NoError(t, err)
			require.Equal(t, "Success", string(attrs.VerificationAttributes[email].VerificationStatus))
		},
		gone: func(t *testing.T, s *server) {
			c := awsses.NewFromConfig(awsCfg(t, s), func(o *awsses.Options) { o.BaseEndpoint = aws.String(s.base) })
			out, err := c.ListIdentities(context.Background(), &awsses.ListIdentitiesInput{})
			require.NoError(t, err)
			require.NotContains(t, out.Identities, email)
		},
	}
}

func seedAWSFirehose(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	cfg := awsCfg(t, s)
	s3c := awss3.NewFromConfig(cfg, func(o *awss3.Options) { o.BaseEndpoint = aws.String(s.base); o.UsePathStyle = true })
	bucket := "rt-fh-" + sfx
	_, err := s3c.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)
	c := awsfirehose.NewFromConfig(cfg, func(o *awsfirehose.Options) { o.BaseEndpoint = aws.String(s.base) })
	name := "rt-fh-stream-" + sfx
	_, err = c.CreateDeliveryStream(ctx, &awsfirehose.CreateDeliveryStreamInput{
		DeliveryStreamName: aws.String(name),
		S3DestinationConfiguration: &firehosetypes.S3DestinationConfiguration{
			BucketARN: aws.String("arn:aws:s3:::" + bucket),
			RoleARN:   aws.String("arn:aws:iam::000000000000:role/firehose-rt"),
		},
	})
	require.NoError(t, err)
	return resourceCheck{
		name: "firehose",
		verify: func(t *testing.T, s *server) {
			c := awsfirehose.NewFromConfig(awsCfg(t, s), func(o *awsfirehose.Options) { o.BaseEndpoint = aws.String(s.base) })
			d, err := c.DescribeDeliveryStream(context.Background(), &awsfirehose.DescribeDeliveryStreamInput{DeliveryStreamName: aws.String(name)})
			require.NoError(t, err)
			require.Equal(t, name, aws.ToString(d.DeliveryStreamDescription.DeliveryStreamName))
			require.Equal(t, firehosetypes.DeliveryStreamStatusActive, d.DeliveryStreamDescription.DeliveryStreamStatus)
		},
		gone: func(t *testing.T, s *server) {
			c := awsfirehose.NewFromConfig(awsCfg(t, s), func(o *awsfirehose.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.DescribeDeliveryStream(context.Background(), &awsfirehose.DescribeDeliveryStreamInput{DeliveryStreamName: aws.String(name)})
			require.Error(t, err)
		},
	}
}

func seedAWSRedshiftServerless(t *testing.T, s *server, sfx string) resourceCheck {
	nsName := "rt-rss-ns-" + sfx
	wgName := "rt-rss-wg-" + sfx
	requireAWSJSON(t, s, "RedshiftServerless.CreateNamespace", map[string]any{
		"namespaceName": nsName, "adminUsername": "admin", "dbName": "dev",
	})
	requireAWSJSON(t, s, "RedshiftServerless.CreateWorkgroup", map[string]any{
		"workgroupName": wgName, "namespaceName": nsName, "baseCapacity": 32,
	})
	return resourceCheck{
		name: "redshift-serverless",
		verify: func(t *testing.T, s *server) {
			out := requireAWSJSON(t, s, "RedshiftServerless.GetNamespace", map[string]any{"namespaceName": nsName})
			ns, _ := out["namespace"].(map[string]any)
			require.Equal(t, nsName, ns["namespaceName"])
			wg := requireAWSJSON(t, s, "RedshiftServerless.GetWorkgroup", map[string]any{"workgroupName": wgName})
			require.Equal(t, nsName, wg["workgroup"].(map[string]any)["namespaceName"])
		},
		gone: func(t *testing.T, s *server) {
			code, _ := awsTargetCall(t, s, "RedshiftServerless.GetNamespace", map[string]any{"namespaceName": nsName})
			require.NotEqual(t, http.StatusOK, code)
		},
	}
}

func seedAWSRedshiftData(t *testing.T, s *server, sfx string) resourceCheck {
	out := requireAWSJSON(t, s, "RedshiftData.ExecuteStatement", map[string]any{
		"Sql": "select 1", "Database": "dev", "WorkgroupName": "rt-wg-" + sfx, "DbUser": "admin",
	})
	id, _ := out["Id"].(string)
	require.NotEmpty(t, id)
	return resourceCheck{
		name: "redshift-data",
		verify: func(t *testing.T, s *server) {
			desc := requireAWSJSON(t, s, "RedshiftData.DescribeStatement", map[string]any{"Id": id})
			require.Equal(t, id, desc["Id"])
			require.Equal(t, "FINISHED", desc["Status"])
		},
		gone: func(t *testing.T, s *server) {
			code, _ := awsTargetCall(t, s, "RedshiftData.DescribeStatement", map[string]any{"Id": id})
			require.NotEqual(t, http.StatusOK, code)
		},
	}
}

func seedAWSBackup(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awsbackup.NewFromConfig(awsCfg(t, s), func(o *awsbackup.Options) { o.BaseEndpoint = aws.String(s.base) })
	name := "rt-vault-" + sfx
	_, err := c.CreateBackupVault(ctx, &awsbackup.CreateBackupVaultInput{
		BackupVaultName: aws.String(name), BackupVaultTags: map[string]string{"suite": "exportimport"},
	})
	require.NoError(t, err)
	return resourceCheck{
		name: "backup",
		verify: func(t *testing.T, s *server) {
			c := awsbackup.NewFromConfig(awsCfg(t, s), func(o *awsbackup.Options) { o.BaseEndpoint = aws.String(s.base) })
			d, err := c.DescribeBackupVault(context.Background(), &awsbackup.DescribeBackupVaultInput{BackupVaultName: aws.String(name)})
			require.NoError(t, err)
			require.Equal(t, name, aws.ToString(d.BackupVaultName))
		},
		gone: func(t *testing.T, s *server) {
			c := awsbackup.NewFromConfig(awsCfg(t, s), func(o *awsbackup.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.DescribeBackupVault(context.Background(), &awsbackup.DescribeBackupVaultInput{BackupVaultName: aws.String(name)})
			require.Error(t, err)
		},
	}
}

func seedAWSELBv2(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awselbv2.NewFromConfig(awsCfg(t, s), func(o *awselbv2.Options) { o.BaseEndpoint = aws.String(s.base) })
	name := "rt-tg-" + sfx
	out, err := c.CreateTargetGroup(ctx, &awselbv2.CreateTargetGroupInput{
		Name: aws.String(name), Protocol: elbv2types.ProtocolEnumHttp, Port: aws.Int32(80),
		VpcId: aws.String("vpc-12345678"), TargetType: elbv2types.TargetTypeEnumInstance,
	})
	require.NoError(t, err)
	arn := aws.ToString(out.TargetGroups[0].TargetGroupArn)
	_, err = c.RegisterTargets(ctx, &awselbv2.RegisterTargetsInput{
		TargetGroupArn: aws.String(arn), Targets: []elbv2types.TargetDescription{{Id: aws.String("i-0123456789abcdef0")}},
	})
	require.NoError(t, err)
	return resourceCheck{
		name: "elbv2",
		verify: func(t *testing.T, s *server) {
			c := awselbv2.NewFromConfig(awsCfg(t, s), func(o *awselbv2.Options) { o.BaseEndpoint = aws.String(s.base) })
			d, err := c.DescribeTargetGroups(context.Background(), &awselbv2.DescribeTargetGroupsInput{TargetGroupArns: []string{arn}})
			require.NoError(t, err)
			require.Len(t, d.TargetGroups, 1)
			th, err := c.DescribeTargetHealth(context.Background(), &awselbv2.DescribeTargetHealthInput{TargetGroupArn: aws.String(arn)})
			require.NoError(t, err)
			require.Len(t, th.TargetHealthDescriptions, 1)
		},
		gone: func(t *testing.T, s *server) {
			c := awselbv2.NewFromConfig(awsCfg(t, s), func(o *awselbv2.Options) { o.BaseEndpoint = aws.String(s.base) })
			out, err := c.DescribeTargetGroups(context.Background(), &awselbv2.DescribeTargetGroupsInput{TargetGroupArns: []string{arn}})
			if err == nil {
				require.Empty(t, out.TargetGroups)
			}
		},
	}
}

func seedAWSConfig(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awsconfigservice.NewFromConfig(awsCfg(t, s), func(o *awsconfigservice.Options) { o.BaseEndpoint = aws.String(s.base) })
	name := "rt-recorder-" + sfx
	_, err := c.PutConfigurationRecorder(ctx, &awsconfigservice.PutConfigurationRecorderInput{
		ConfigurationRecorder: &configtypes.ConfigurationRecorder{
			Name: aws.String(name), RoleARN: aws.String("arn:aws:iam::000000000000:role/config-rt"),
			RecordingGroup: &configtypes.RecordingGroup{AllSupported: true},
		},
	})
	require.NoError(t, err)
	return resourceCheck{
		name: "config",
		verify: func(t *testing.T, s *server) {
			c := awsconfigservice.NewFromConfig(awsCfg(t, s), func(o *awsconfigservice.Options) { o.BaseEndpoint = aws.String(s.base) })
			d, err := c.DescribeConfigurationRecorders(context.Background(), &awsconfigservice.DescribeConfigurationRecordersInput{ConfigurationRecorderNames: []string{name}})
			require.NoError(t, err)
			require.Len(t, d.ConfigurationRecorders, 1)
			require.Equal(t, name, aws.ToString(d.ConfigurationRecorders[0].Name))
		},
		gone: func(t *testing.T, s *server) {
			c := awsconfigservice.NewFromConfig(awsCfg(t, s), func(o *awsconfigservice.Options) { o.BaseEndpoint = aws.String(s.base) })
			d, err := c.DescribeConfigurationRecorders(context.Background(), &awsconfigservice.DescribeConfigurationRecordersInput{ConfigurationRecorderNames: []string{name}})
			if err == nil {
				require.Empty(t, d.ConfigurationRecorders)
			}
		},
	}
}

func seedAWSAthena(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awsathena.NewFromConfig(awsCfg(t, s), func(o *awsathena.Options) { o.BaseEndpoint = aws.String(s.base) })
	wg := "rt-wg-" + sfx
	_, err := c.CreateWorkGroup(ctx, &awsathena.CreateWorkGroupInput{
		Name: aws.String(wg), Description: aws.String("exportimport workgroup"),
	})
	require.NoError(t, err)
	q, err := c.StartQueryExecution(ctx, &awsathena.StartQueryExecutionInput{
		QueryString: aws.String("SELECT 1"), WorkGroup: aws.String(wg),
	})
	require.NoError(t, err)
	qid := aws.ToString(q.QueryExecutionId)
	return resourceCheck{
		name: "athena",
		verify: func(t *testing.T, s *server) {
			ctx := context.Background()
			c := awsathena.NewFromConfig(awsCfg(t, s), func(o *awsathena.Options) { o.BaseEndpoint = aws.String(s.base) })
			w, err := c.GetWorkGroup(ctx, &awsathena.GetWorkGroupInput{WorkGroup: aws.String(wg)})
			require.NoError(t, err)
			require.Equal(t, "exportimport workgroup", aws.ToString(w.WorkGroup.Description))
			ex, err := c.GetQueryExecution(ctx, &awsathena.GetQueryExecutionInput{QueryExecutionId: aws.String(qid)})
			require.NoError(t, err)
			require.Equal(t, athenatypes.QueryExecutionStateSucceeded, ex.QueryExecution.Status.State)
		},
		gone: func(t *testing.T, s *server) {
			c := awsathena.NewFromConfig(awsCfg(t, s), func(o *awsathena.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.GetWorkGroup(context.Background(), &awsathena.GetWorkGroupInput{WorkGroup: aws.String(wg)})
			require.Error(t, err)
		},
	}
}

func seedAWSCloudFront(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awscloudfront.NewFromConfig(awsCfg(t, s), func(o *awscloudfront.Options) { o.BaseEndpoint = aws.String(s.base) })
	ref := "rt-ref-" + sfx
	out, err := c.CreateDistribution(ctx, &awscloudfront.CreateDistributionInput{
		DistributionConfig: &cftypes.DistributionConfig{
			CallerReference: aws.String(ref),
			Comment:         aws.String("exportimport distribution"),
			Enabled:         aws.Bool(true),
			DefaultCacheBehavior: &cftypes.DefaultCacheBehavior{
				ViewerProtocolPolicy: cftypes.ViewerProtocolPolicyAllowAll,
				TargetOriginId:       aws.String("origin-1"),
				ForwardedValues: &cftypes.ForwardedValues{
					QueryString: aws.Bool(false),
					Cookies:     &cftypes.CookiePreference{Forward: cftypes.ItemSelectionNone},
				},
				MinTTL: aws.Int64(0),
			},
			Origins: &cftypes.Origins{
				Quantity: aws.Int32(1),
				Items: []cftypes.Origin{{
					Id: aws.String("origin-1"), DomainName: aws.String("example.com"),
					S3OriginConfig: &cftypes.S3OriginConfig{OriginAccessIdentity: aws.String("")},
				}},
			},
		},
	})
	require.NoError(t, err)
	id := aws.ToString(out.Distribution.Id)
	require.NotEmpty(t, id)
	return resourceCheck{
		name: "cloudfront",
		verify: func(t *testing.T, s *server) {
			c := awscloudfront.NewFromConfig(awsCfg(t, s), func(o *awscloudfront.Options) { o.BaseEndpoint = aws.String(s.base) })
			d, err := c.GetDistribution(context.Background(), &awscloudfront.GetDistributionInput{Id: aws.String(id)})
			require.NoError(t, err)
			require.Equal(t, id, aws.ToString(d.Distribution.Id))
			require.Equal(t, "exportimport distribution", aws.ToString(d.Distribution.DistributionConfig.Comment))
		},
		gone: func(t *testing.T, s *server) {
			c := awscloudfront.NewFromConfig(awsCfg(t, s), func(o *awscloudfront.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.GetDistribution(context.Background(), &awscloudfront.GetDistributionInput{Id: aws.String(id)})
			require.Error(t, err)
		},
	}
}

func seedAWSLakeFormation(t *testing.T, s *server, sfx string) resourceCheck {
	call := func(s *server, method, path string, body any) (int, map[string]any) {
		var rd io.Reader
		if body != nil {
			b, err := json.Marshal(body)
			require.NoError(t, err)
			rd = bytes.NewReader(b)
		}
		req, err := http.NewRequest(method, s.base+path, rd)
		require.NoError(t, err)
		req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=test/20240101/us-east-1/lakeformation/aws4_request, SignedHeaders=host, Signature=abc")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		var out map[string]any
		_ = json.Unmarshal(data, &out)
		return resp.StatusCode, out
	}
	admin := "arn:aws:iam::000000000000:role/rt-lf-admin-" + sfx
	code, out := call(s, "POST", "/PutDataLakeSettings", map[string]any{
		"DataLakeSettings": map[string]any{
			"DataLakeAdmins":             []any{map[string]any{"DataLakePrincipalIdentifier": admin}},
			"AllowExternalDataFiltering": true,
			"Parameters":                 map[string]any{"CROSS_ACCOUNT_VERSION": "3"},
		},
	})
	require.Equalf(t, http.StatusOK, code, "put lakeformation settings: %v", out)
	return resourceCheck{
		name: "lakeformation",
		verify: func(t *testing.T, s *server) {
			code, out := call(s, "POST", "/GetDataLakeSettings", map[string]any{})
			require.Equalf(t, http.StatusOK, code, "get lakeformation settings: %v", out)
			settings, _ := out["DataLakeSettings"].(map[string]any)
			require.Equal(t, true, settings["AllowExternalDataFiltering"])
			raw, _ := json.Marshal(settings["DataLakeAdmins"])
			require.Contains(t, string(raw), admin)
		},
		gone: func(t *testing.T, s *server) {
			code, out := call(s, "POST", "/GetDataLakeSettings", map[string]any{})
			require.Equalf(t, http.StatusOK, code, "get lakeformation settings: %v", out)
			settings, _ := out["DataLakeSettings"].(map[string]any)
			require.Equal(t, false, settings["AllowExternalDataFiltering"])
		},
	}
}

func seedAWSTagging(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awstagging.NewFromConfig(awsCfg(t, s), func(o *awstagging.Options) { o.BaseEndpoint = aws.String(s.base) })
	arn := "arn:aws:s3:::rt-tag-bucket-" + sfx
	_, err := c.TagResources(ctx, &awstagging.TagResourcesInput{
		ResourceARNList: []string{arn}, Tags: map[string]string{"suite": "exportimport"},
	})
	require.NoError(t, err)
	return resourceCheck{
		name: "tagging",
		verify: func(t *testing.T, s *server) {
			c := awstagging.NewFromConfig(awsCfg(t, s), func(o *awstagging.Options) { o.BaseEndpoint = aws.String(s.base) })
			out, err := c.GetResources(context.Background(), &awstagging.GetResourcesInput{ResourceARNList: []string{arn}})
			require.NoError(t, err)
			require.Len(t, out.ResourceTagMappingList, 1)
			tags := map[string]string{}
			for _, tg := range out.ResourceTagMappingList[0].Tags {
				tags[aws.ToString(tg.Key)] = aws.ToString(tg.Value)
			}
			require.Equal(t, "exportimport", tags["suite"])
		},
		gone: func(t *testing.T, s *server) {
			c := awstagging.NewFromConfig(awsCfg(t, s), func(o *awstagging.Options) { o.BaseEndpoint = aws.String(s.base) })
			out, err := c.GetResources(context.Background(), &awstagging.GetResourcesInput{ResourceARNList: []string{arn}})
			require.NoError(t, err)
			require.Empty(t, out.ResourceTagMappingList)
		},
	}
}

func seedAWSResourceGroups(t *testing.T, s *server, sfx string) resourceCheck {
	ctx := context.Background()
	c := awsresourcegroups.NewFromConfig(awsCfg(t, s), func(o *awsresourcegroups.Options) { o.BaseEndpoint = aws.String(s.base) })
	name := "rt-rg-" + sfx
	_, err := c.CreateGroup(ctx, &awsresourcegroups.CreateGroupInput{
		Name: aws.String(name), Description: aws.String("exportimport group"),
		ResourceQuery: &rgtypes.ResourceQuery{
			Type:  rgtypes.QueryTypeTagFilters10,
			Query: aws.String(`{"ResourceTypeFilters":["AWS::AllSupported"],"TagFilters":[]}`),
		},
	})
	require.NoError(t, err)
	return resourceCheck{
		name: "resourcegroups",
		verify: func(t *testing.T, s *server) {
			c := awsresourcegroups.NewFromConfig(awsCfg(t, s), func(o *awsresourcegroups.Options) { o.BaseEndpoint = aws.String(s.base) })
			g, err := c.GetGroup(context.Background(), &awsresourcegroups.GetGroupInput{Group: aws.String(name)})
			require.NoError(t, err)
			require.Equal(t, "exportimport group", aws.ToString(g.Group.Description))
		},
		gone: func(t *testing.T, s *server) {
			c := awsresourcegroups.NewFromConfig(awsCfg(t, s), func(o *awsresourcegroups.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := c.GetGroup(context.Background(), &awsresourcegroups.GetGroupInput{Group: aws.String(name)})
			require.Error(t, err)
		},
	}
}
