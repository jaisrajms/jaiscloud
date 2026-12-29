package exportimport_test

// Resources-only export: definitions and configuration travel, contents do not.

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscwlogs "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	cwltypes "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs/types"
	awsdynamo "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamotypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	awskinesis "github.com/aws/aws-sdk-go-v2/service/kinesis"
	kinesistypes "github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	awslambda "github.com/aws/aws-sdk-go-v2/service/lambda"
	lambdatypes "github.com/aws/aws-sdk-go-v2/service/lambda/types"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	awssfn "github.com/aws/aws-sdk-go-v2/service/sfn"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/stretchr/testify/require"

	"jaiscloud/internal/persistence/archive/archivetest"
)

func (s *server) exportResourcesOnly() []byte {
	s.t.Helper()
	code, body := s.do("GET", "/_jaiscloud/export?resources_only=true", nil, "")
	require.Equalf(s.t, http.StatusOK, code, "export: %s", truncate(string(body)))
	return body
}

// requireNoData fails if marker appears in any entry, in any encoding the
// stores use for contents.
func requireNoData(t *testing.T, body []byte, marker string) {
	t.Helper()
	_, entries, err := archivetest.Read(body)
	require.NoError(t, err)
	forms := []string{marker, base64.StdEncoding.EncodeToString([]byte(marker)), hex.EncodeToString([]byte(marker))}
	for _, e := range entries {
		for _, form := range forms {
			require.NotContainsf(t, string(e.Data), form, "data leaked into %s", e.Name)
		}
	}
}

func containsData(t *testing.T, body []byte, marker string) bool {
	t.Helper()
	_, entries, err := archivetest.Read(body)
	require.NoError(t, err)
	encoded := base64.StdEncoding.EncodeToString([]byte(marker))
	for _, e := range entries {
		if strings.Contains(string(e.Data), marker) || strings.Contains(string(e.Data), encoded) {
			return true
		}
	}
	return false
}

func TestAWSResourcesOnlyExport(t *testing.T) {
	for _, mode := range allModes {
		t.Run(mode, func(t *testing.T) {
			src := startServer(t, "aws", mode)
			sfx := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000_000)
			// Every service at once: whatever they hold must import cleanly.
			seedAllAWS(t, src, sfx)
			kms := seedAWSKMS(t, src, "only-"+sfx)
			secrets := seedAWSSecretsManager(t, src, "only-"+sfx)
			ssm := seedAWSSSM(t, src, "only-"+sfx)

			ctx := context.Background()
			cfg := awsCfg(t, src)
			base := aws.String(src.base)
			marker := "DATAMARKER" + sfx
			name := "only-" + sfx

			sqs := awssqs.NewFromConfig(cfg, func(o *awssqs.Options) { o.BaseEndpoint = base })
			q, err := sqs.CreateQueue(ctx, &awssqs.CreateQueueInput{
				QueueName: aws.String(name), Attributes: map[string]string{"VisibilityTimeout": "45"},
			})
			require.NoError(t, err)
			queueURL := aws.ToString(q.QueueUrl)
			_, err = sqs.SendMessage(ctx, &awssqs.SendMessageInput{QueueUrl: &queueURL, MessageBody: aws.String(marker)})
			require.NoError(t, err)

			ddb := awsdynamo.NewFromConfig(cfg, func(o *awsdynamo.Options) { o.BaseEndpoint = base })
			_, err = ddb.CreateTable(ctx, &awsdynamo.CreateTableInput{
				TableName: aws.String(name),
				AttributeDefinitions: []dynamotypes.AttributeDefinition{
					{AttributeName: aws.String("pk"), AttributeType: dynamotypes.ScalarAttributeTypeS},
					{AttributeName: aws.String("g"), AttributeType: dynamotypes.ScalarAttributeTypeS},
				},
				KeySchema: []dynamotypes.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: dynamotypes.KeyTypeHash}},
				GlobalSecondaryIndexes: []dynamotypes.GlobalSecondaryIndex{{
					IndexName:  aws.String("by-g"),
					KeySchema:  []dynamotypes.KeySchemaElement{{AttributeName: aws.String("g"), KeyType: dynamotypes.KeyTypeHash}},
					Projection: &dynamotypes.Projection{ProjectionType: dynamotypes.ProjectionTypeAll},
				}},
				BillingMode: dynamotypes.BillingModePayPerRequest,
			})
			require.NoError(t, err)
			item := func(v string) map[string]dynamotypes.AttributeValue {
				return map[string]dynamotypes.AttributeValue{
					"pk": &dynamotypes.AttributeValueMemberS{Value: v},
					"g":  &dynamotypes.AttributeValueMemberS{Value: "group"},
				}
			}
			_, err = ddb.PutItem(ctx, &awsdynamo.PutItemInput{TableName: &name, Item: item(marker)})
			require.NoError(t, err)

			s3Client := func(cfg aws.Config, base *string) *awss3.Client {
				return awss3.NewFromConfig(cfg, func(o *awss3.Options) { o.BaseEndpoint = base; o.UsePathStyle = true })
			}
			s3 := s3Client(cfg, base)
			_, err = s3.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: &name})
			require.NoError(t, err)
			_, err = s3.PutBucketVersioning(ctx, &awss3.PutBucketVersioningInput{
				Bucket:                  &name,
				VersioningConfiguration: &s3types.VersioningConfiguration{Status: s3types.BucketVersioningStatusEnabled},
			})
			require.NoError(t, err)
			_, err = s3.PutObject(ctx, &awss3.PutObjectInput{Bucket: &name, Key: aws.String("o"), Body: strings.NewReader(marker)})
			require.NoError(t, err)

			kin := awskinesis.NewFromConfig(cfg, func(o *awskinesis.Options) { o.BaseEndpoint = base })
			_, err = kin.CreateStream(ctx, &awskinesis.CreateStreamInput{StreamName: &name, ShardCount: aws.Int32(1)})
			require.NoError(t, err)
			_, err = kin.PutRecord(ctx, &awskinesis.PutRecordInput{StreamName: &name, PartitionKey: aws.String("k"), Data: []byte(marker)})
			require.NoError(t, err)

			logs := awscwlogs.NewFromConfig(cfg, func(o *awscwlogs.Options) { o.BaseEndpoint = base })
			_, err = logs.CreateLogGroup(ctx, &awscwlogs.CreateLogGroupInput{LogGroupName: &name})
			require.NoError(t, err)
			_, err = logs.CreateLogStream(ctx, &awscwlogs.CreateLogStreamInput{LogGroupName: &name, LogStreamName: aws.String("s")})
			require.NoError(t, err)
			putLog := func(c *awscwlogs.Client, msg string) error {
				_, err := c.PutLogEvents(ctx, &awscwlogs.PutLogEventsInput{
					LogGroupName: &name, LogStreamName: aws.String("s"),
					LogEvents: []cwltypes.InputLogEvent{{Message: &msg, Timestamp: aws.Int64(time.Now().UnixMilli())}},
				})
				return err
			}
			require.NoError(t, putLog(logs, marker))

			sfn := awssfn.NewFromConfig(cfg, func(o *awssfn.Options) { o.BaseEndpoint = base })
			machine, err := sfn.CreateStateMachine(ctx, &awssfn.CreateStateMachineInput{
				Name:       &name,
				Definition: aws.String(`{"StartAt":"P","States":{"P":{"Type":"Pass","End":true}}}`),
				RoleArn:    aws.String("arn:aws:iam::000000000000:role/r"),
			})
			require.NoError(t, err)
			_, err = sfn.StartExecution(ctx, &awssfn.StartExecutionInput{
				StateMachineArn: machine.StateMachineArn, Input: aws.String(`{"v":"` + marker + `"}`),
			})
			require.NoError(t, err)

			fn := awslambda.NewFromConfig(cfg, func(o *awslambda.Options) { o.BaseEndpoint = base })
			_, err = fn.CreateFunction(ctx, &awslambda.CreateFunctionInput{
				FunctionName: &name, Runtime: lambdatypes.RuntimeNodejs18x, Handler: aws.String("index.handler"),
				Role: aws.String("arn:aws:iam::000000000000:role/r"),
				Code: &lambdatypes.FunctionCode{ZipFile: []byte("zip-" + sfx)},
			})
			require.NoError(t, err)

			full, _ := src.export()
			require.True(t, containsData(t, full, marker), "a full export must hold the data, or the check below proves nothing")

			// Let debounced state writers settle before the second export.
			time.Sleep(time.Second)
			body := src.exportResourcesOnly()
			requireNoData(t, body, marker)
			m, entries, err := archivetest.Read(body)
			require.NoError(t, err)
			require.Equal(t, "resources", m.Scope)
			codeKept := false
			for _, e := range entries {
				if strings.HasPrefix(e.Name, "blobs/") {
					require.Truef(t, strings.HasPrefix(e.Name, "blobs/lambda-code/"), "unexpected blob %s", e.Name)
					codeKept = true
				}
			}
			require.True(t, codeKept, "function code is part of the function definition")
			src.Stop()

			dst := startServer(t, "aws", mode)
			require.Equal(t, http.StatusOK, dst.importTarball(body, ""))
			cfg, base = awsCfg(t, dst), aws.String(dst.base)

			// Definitions and keys are intact.
			kms.verify(t, dst)
			secrets.verify(t, dst)
			ssm.verify(t, dst)

			sqs = awssqs.NewFromConfig(cfg, func(o *awssqs.Options) { o.BaseEndpoint = base })
			attrs, err := sqs.GetQueueAttributes(ctx, &awssqs.GetQueueAttributesInput{QueueUrl: &queueURL, AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameAll}})
			require.NoError(t, err)
			require.Equal(t, "45", attrs.Attributes["VisibilityTimeout"])
			got, err := sqs.ReceiveMessage(ctx, &awssqs.ReceiveMessageInput{QueueUrl: &queueURL})
			require.NoError(t, err)
			require.Empty(t, got.Messages)
			_, err = sqs.SendMessage(ctx, &awssqs.SendMessageInput{QueueUrl: &queueURL, MessageBody: aws.String("new")})
			require.NoError(t, err)
			got, err = sqs.ReceiveMessage(ctx, &awssqs.ReceiveMessageInput{QueueUrl: &queueURL})
			require.NoError(t, err)
			require.Len(t, got.Messages, 1)

			ddb = awsdynamo.NewFromConfig(cfg, func(o *awsdynamo.Options) { o.BaseEndpoint = base })
			scan, err := ddb.Scan(ctx, &awsdynamo.ScanInput{TableName: &name})
			require.NoError(t, err)
			require.Empty(t, scan.Items)
			_, err = ddb.PutItem(ctx, &awsdynamo.PutItemInput{TableName: &name, Item: item("new")})
			require.NoError(t, err)
			query, err := ddb.Query(ctx, &awsdynamo.QueryInput{
				TableName: &name, IndexName: aws.String("by-g"),
				KeyConditionExpression:    aws.String("g = :g"),
				ExpressionAttributeValues: map[string]dynamotypes.AttributeValue{":g": &dynamotypes.AttributeValueMemberS{Value: "group"}},
			})
			require.NoError(t, err)
			require.Len(t, query.Items, 1)

			s3 = s3Client(cfg, base)
			versioning, err := s3.GetBucketVersioning(ctx, &awss3.GetBucketVersioningInput{Bucket: &name})
			require.NoError(t, err)
			require.Equal(t, s3types.BucketVersioningStatusEnabled, versioning.Status)
			list, err := s3.ListObjectsV2(ctx, &awss3.ListObjectsV2Input{Bucket: &name})
			require.NoError(t, err)
			require.Empty(t, list.Contents)
			_, err = s3.PutObject(ctx, &awss3.PutObjectInput{Bucket: &name, Key: aws.String("o"), Body: strings.NewReader("new")})
			require.NoError(t, err)
			_, err = s3.GetObject(ctx, &awss3.GetObjectInput{Bucket: &name, Key: aws.String("o")})
			require.NoError(t, err)

			kin = awskinesis.NewFromConfig(cfg, func(o *awskinesis.Options) { o.BaseEndpoint = base })
			shards, err := kin.ListShards(ctx, &awskinesis.ListShardsInput{StreamName: &name})
			require.NoError(t, err)
			require.Len(t, shards.Shards, 1)
			records := func() int {
				it, err := kin.GetShardIterator(ctx, &awskinesis.GetShardIteratorInput{
					StreamName: &name, ShardId: shards.Shards[0].ShardId,
					ShardIteratorType: kinesistypes.ShardIteratorTypeTrimHorizon,
				})
				require.NoError(t, err)
				out, err := kin.GetRecords(ctx, &awskinesis.GetRecordsInput{ShardIterator: it.ShardIterator})
				require.NoError(t, err)
				return len(out.Records)
			}
			require.Zero(t, records())
			_, err = kin.PutRecord(ctx, &awskinesis.PutRecordInput{StreamName: &name, PartitionKey: aws.String("k"), Data: []byte("new")})
			require.NoError(t, err)
			require.Equal(t, 1, records())

			logs = awscwlogs.NewFromConfig(cfg, func(o *awscwlogs.Options) { o.BaseEndpoint = base })
			events := func() int {
				out, err := logs.GetLogEvents(ctx, &awscwlogs.GetLogEventsInput{LogGroupName: &name, LogStreamName: aws.String("s")})
				require.NoError(t, err)
				return len(out.Events)
			}
			require.Zero(t, events())
			require.NoError(t, putLog(logs, "new"))
			require.Equal(t, 1, events())

			sfn = awssfn.NewFromConfig(cfg, func(o *awssfn.Options) { o.BaseEndpoint = base })
			execs, err := sfn.ListExecutions(ctx, &awssfn.ListExecutionsInput{StateMachineArn: machine.StateMachineArn})
			require.NoError(t, err)
			require.Empty(t, execs.Executions)
			_, err = sfn.StartExecution(ctx, &awssfn.StartExecutionInput{StateMachineArn: machine.StateMachineArn})
			require.NoError(t, err)

			fn = awslambda.NewFromConfig(cfg, func(o *awslambda.Options) { o.BaseEndpoint = base })
			_, err = fn.Invoke(ctx, &awslambda.InvokeInput{FunctionName: &name, Payload: []byte(`{}`)})
			require.NoError(t, err)
		})
	}
}

func TestGCPResourcesOnlyExport(t *testing.T) {
	for _, mode := range allModes {
		t.Run(mode, func(t *testing.T) {
			src := startServer(t, "gcp", mode)
			sfx := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000_000)
			seedAllGCP(t, src, sfx)
			kms := seedGCPKMS(t, src, "only-"+sfx)
			secrets := seedGCPSecretManager(t, src, "only-"+sfx)

			marker := "DATAMARKER" + sfx
			encoded := base64.StdEncoding.EncodeToString([]byte(marker))
			name := "only-" + sfx
			project := "/v1/projects/" + gcpProject

			bucket := "/storage/v1/b/" + name
			gcpMust(t, src, "POST", "/storage/v1/b?project="+gcpProject, map[string]any{"name": name})
			upload := func(s *server, content string) {
				code, resp := s.do("POST", "/upload"+bucket+"/o?uploadType=media&name=o", []byte(content), "text/plain")
				require.Equalf(t, http.StatusOK, code, "upload: %s", resp)
			}
			upload(src, marker)

			topic, sub := project+"/topics/"+name, project+"/subscriptions/"+name
			gcpMust(t, src, "PUT", topic, "{}")
			gcpMust(t, src, "PUT", sub, map[string]any{"topic": "projects/" + gcpProject + "/topics/" + name})
			publish := func(s *server, data string) {
				gcpMust(t, s, "POST", topic+":publish", map[string]any{"messages": []any{map[string]any{"data": data}}})
			}
			publish(src, encoded)

			coll := project + "/databases/(default)/documents/" + name
			createDoc := func(s *server, value string) {
				gcpMust(t, s, "POST", coll+"?documentId="+url.QueryEscape("d"),
					map[string]any{"fields": map[string]any{"v": map[string]any{"stringValue": value}}})
			}
			createDoc(src, marker)

			datasets := "/bigquery/v2/projects/" + gcpProject + "/datasets"
			dataset := "only_" + sfx
			table := datasets + "/" + dataset + "/tables/t"
			gcpMust(t, src, "POST", datasets, map[string]any{"datasetReference": map[string]any{"datasetId": dataset}})
			gcpMust(t, src, "POST", datasets+"/"+dataset+"/tables", map[string]any{
				"tableReference": map[string]any{"tableId": "t"},
				"schema":         map[string]any{"fields": []any{map[string]any{"name": "v", "type": "STRING"}}},
			})
			insert := func(s *server, value string) {
				gcpMust(t, s, "POST", table+"/insertAll",
					map[string]any{"rows": []any{map[string]any{"json": map[string]any{"v": value}}}})
			}
			insert(src, marker)

			// Logging configuration is a definition, not a log entry.
			logBuckets := "/v2/projects/" + gcpProject + "/locations/global/buckets"
			logBucket := logBuckets + "/only-" + sfx
			gcpMust(t, src, "POST", logBuckets+"?bucketId=only-"+sfx, map[string]any{"retentionDays": 7})

			queues := fmt.Sprintf("/v2/projects/%s/locations/%s/queues", gcpProject, gcpLocation)
			queue := queues + "/" + name
			fullQueue := strings.TrimPrefix(queue, "/v2/")
			gcpMust(t, src, "POST", queues, map[string]any{"name": fullQueue})
			gcpMust(t, src, "POST", queue+"/tasks", map[string]any{
				"name":        fullQueue + "/tasks/t",
				"httpRequest": map[string]any{"url": "http://example.test/" + marker, "httpMethod": "GET"},
				// Far in the future so that it is still queued at export time.
				"scheduleTime": time.Now().Add(20 * 24 * time.Hour).UTC().Format(time.RFC3339),
			})

			full, _ := src.export()
			require.True(t, containsData(t, full, marker), "a full export must hold the data, or the check below proves nothing")

			body := src.exportResourcesOnly()
			requireNoData(t, body, marker)
			requireNoData(t, body, "rt-log-entry-"+sfx)
			m, entries, err := archivetest.Read(body)
			require.NoError(t, err)
			require.Equal(t, "resources", m.Scope)
			for _, e := range entries {
				if strings.HasPrefix(e.Name, "blobs/") {
					require.Truef(t, strings.HasPrefix(e.Name, "blobs/functions-source/"), "unexpected blob %s", e.Name)
				}
			}
			src.Stop()

			dst := startServer(t, "gcp", mode)
			require.Equal(t, http.StatusOK, dst.importTarball(body, ""))

			kms.verify(t, dst)
			secrets.verify(t, dst)
			gcpMust(t, dst, "GET", logBucket, nil)

			gcpMust(t, dst, "GET", bucket, nil)
			gcpExpectStatus(t, dst, "GET", bucket+"/o/o", nil, http.StatusNotFound)
			upload(dst, "new")
			_, media := gcpDo(t, dst, "GET", bucket+"/o/o?alt=media", nil)
			require.Equal(t, "new", string(media))

			gcpMust(t, dst, "GET", topic, nil)
			pull := func() int {
				var out struct {
					ReceivedMessages []json.RawMessage `json:"receivedMessages"`
				}
				require.NoError(t, json.Unmarshal(gcpMust(t, dst, "POST", sub+":pull", map[string]any{"maxMessages": 10}), &out))
				return len(out.ReceivedMessages)
			}
			require.Zero(t, pull())
			publish(dst, "bmV3")
			require.Equal(t, 1, pull())

			gcpExpectStatus(t, dst, "GET", coll+"/d", nil, http.StatusNotFound)
			createDoc(dst, "new")
			gcpMust(t, dst, "GET", coll+"/d", nil)

			rows := func() string {
				return string(gcpMust(t, dst, "GET", table+"/data", nil))
			}
			gcpMust(t, dst, "GET", table, nil)
			require.NotContains(t, rows(), marker)
			insert(dst, "new-row")
			require.Contains(t, rows(), "new-row")

			gcpMust(t, dst, "GET", queue, nil)
			gcpExpectStatus(t, dst, "GET", queue+"/tasks/t", nil, http.StatusNotFound)
			gcpMust(t, dst, "POST", queue+"/tasks", map[string]any{
				"name":        fullQueue + "/tasks/t2",
				"httpRequest": map[string]any{"url": "http://example.test/new", "httpMethod": "GET"},
			})
		})
	}
}
