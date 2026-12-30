package exportimport_test

// The data of these services lives in jc_records with PostgreSQL and in memory
// otherwise. Both must behave the same.

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatch"
	cwtypes "github.com/aws/aws-sdk-go-v2/service/cloudwatch/types"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	streamtypes "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
	"github.com/aws/aws-sdk-go-v2/service/ecr"
	ecrtypes "github.com/aws/aws-sdk-go-v2/service/ecr/types"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	ebtypes "github.com/aws/aws-sdk-go-v2/service/eventbridge/types"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	kintypes "github.com/aws/aws-sdk-go-v2/service/kinesis/types"
	"github.com/aws/aws-sdk-go-v2/service/ses"
	sestypes "github.com/aws/aws-sdk-go-v2/service/ses/types"
	"github.com/aws/aws-sdk-go-v2/service/sfn"
	sfntypes "github.com/aws/aws-sdk-go-v2/service/sfn/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type clients struct {
	kinesis *kinesis.Client
	sfn     *sfn.Client
	ecr     *ecr.Client
	ddb     *dynamodb.Client
	streams *dynamodbstreams.Client
	events  *eventbridge.Client
	sqs     *sqs.Client
	cw      *cloudwatch.Client
	ses     *ses.Client
}

func newClients(t *testing.T, s *server) clients {
	cfg := awsCfg(t, s)
	url := aws.String(s.base)
	return clients{
		kinesis: kinesis.NewFromConfig(cfg, func(o *kinesis.Options) { o.BaseEndpoint = url }),
		sfn:     sfn.NewFromConfig(cfg, func(o *sfn.Options) { o.BaseEndpoint = url }),
		ecr:     ecr.NewFromConfig(cfg, func(o *ecr.Options) { o.BaseEndpoint = url }),
		ddb:     dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) { o.BaseEndpoint = url }),
		streams: dynamodbstreams.NewFromConfig(cfg, func(o *dynamodbstreams.Options) { o.BaseEndpoint = url }),
		events:  eventbridge.NewFromConfig(cfg, func(o *eventbridge.Options) { o.BaseEndpoint = url }),
		sqs:     sqs.NewFromConfig(cfg, func(o *sqs.Options) { o.BaseEndpoint = url }),
		cw:      cloudwatch.NewFromConfig(cfg, func(o *cloudwatch.Options) { o.BaseEndpoint = url }),
		ses:     ses.NewFromConfig(cfg, func(o *ses.Options) { o.BaseEndpoint = url }),
	}
}

var bg = context.Background()

// ── Kinesis ──────────────────────────────────────────────────────────────────

const streamName = "records-stream"

func putRecords(t *testing.T, c clients, data ...string) (seqs []string) {
	t.Helper()
	for _, d := range data {
		out, err := c.kinesis.PutRecord(bg, &kinesis.PutRecordInput{
			StreamName: aws.String(streamName), Data: []byte(d), PartitionKey: aws.String("k"),
		})
		require.NoError(t, err)
		seqs = append(seqs, aws.ToString(out.SequenceNumber))
	}
	return seqs
}

func shardIterator(t *testing.T, c clients, in kinesis.GetShardIteratorInput) *string {
	t.Helper()
	in.StreamName, in.ShardId = aws.String(streamName), aws.String("shardId-000000000000")
	out, err := c.kinesis.GetShardIterator(bg, &in)
	require.NoError(t, err)
	return out.ShardIterator
}

// drain reads from it until a page is empty.
func drain(t *testing.T, c clients, it *string, limit int32) (data []string, next *string) {
	t.Helper()
	for {
		out, err := c.kinesis.GetRecords(bg, &kinesis.GetRecordsInput{ShardIterator: it, Limit: aws.Int32(limit)})
		require.NoError(t, err)
		it = out.NextShardIterator
		if len(out.Records) == 0 {
			return data, it
		}
		for _, r := range out.Records {
			data = append(data, string(r.Data))
		}
	}
}

func allRecords(t *testing.T, c clients) []string {
	t.Helper()
	data, _ := drain(t, c, shardIterator(t, c, kinesis.GetShardIteratorInput{ShardIteratorType: kintypes.ShardIteratorTypeTrimHorizon}), 3)
	return data
}

// ── Step Functions ───────────────────────────────────────────────────────────

func runMachine(t *testing.T, c clients) (machine, execution string) {
	t.Helper()
	m, err := c.sfn.CreateStateMachine(bg, &sfn.CreateStateMachineInput{
		Name:       aws.String("records-machine"),
		RoleArn:    aws.String("arn:aws:iam::000000000000:role/r"),
		Definition: aws.String(`{"StartAt":"P","States":{"P":{"Type":"Pass","End":true}}}`),
	})
	require.NoError(t, err)
	machine = aws.ToString(m.StateMachineArn)
	e, err := c.sfn.StartExecution(bg, &sfn.StartExecutionInput{
		StateMachineArn: &machine, Name: aws.String("run-1"), Input: aws.String(`{"n":1}`),
	})
	require.NoError(t, err)
	execution = aws.ToString(e.ExecutionArn)
	require.Eventually(t, func() bool {
		d, err := c.sfn.DescribeExecution(bg, &sfn.DescribeExecutionInput{ExecutionArn: &execution})
		return err == nil && d.Status == sfntypes.ExecutionStatusSucceeded
	}, 10*time.Second, 20*time.Millisecond)
	return machine, execution
}

type runState struct {
	Output  string
	History []string
	Listed  []string
}

func readExecution(t *testing.T, c clients, machine, execution string) runState {
	t.Helper()
	d, err := c.sfn.DescribeExecution(bg, &sfn.DescribeExecutionInput{ExecutionArn: &execution})
	require.NoError(t, err)
	out := runState{Output: aws.ToString(d.Output)}
	require.Eventually(t, func() bool { // the last event is written after the status
		h, err := c.sfn.GetExecutionHistory(bg, &sfn.GetExecutionHistoryInput{ExecutionArn: &execution})
		require.NoError(t, err)
		out.History = nil
		for _, e := range h.Events {
			out.History = append(out.History, fmt.Sprintf("%d %s", e.Id, e.Type))
		}
		return len(h.Events) > 0 && h.Events[len(h.Events)-1].Type == sfntypes.HistoryEventTypeExecutionSucceeded
	}, 5*time.Second, 20*time.Millisecond)
	list, err := c.sfn.ListExecutions(bg, &sfn.ListExecutionsInput{StateMachineArn: &machine})
	require.NoError(t, err)
	for _, e := range list.Executions {
		out.Listed = append(out.Listed, aws.ToString(e.ExecutionArn)+" "+string(e.Status))
	}
	return out
}

// ── ECR ──────────────────────────────────────────────────────────────────────

const repoName = "records-repo"

func manifestOf(i int) string {
	return fmt.Sprintf(`{"schemaVersion":2,"layers":[{"digest":"sha256:%064d","size":%d}]}`, i, i+1)
}

func pushImage(t *testing.T, c clients, manifest, tag string) string {
	t.Helper()
	out, err := c.ecr.PutImage(bg, &ecr.PutImageInput{
		RepositoryName: aws.String(repoName), ImageManifest: &manifest, ImageTag: &tag,
	})
	require.NoError(t, err)
	return aws.ToString(out.Image.ImageId.ImageDigest)
}

func manifestByTag(t *testing.T, c clients, tag string) string {
	t.Helper()
	out, err := c.ecr.BatchGetImage(bg, &ecr.BatchGetImageInput{
		RepositoryName: aws.String(repoName), ImageIds: []ecrtypes.ImageIdentifier{{ImageTag: &tag}},
	})
	require.NoError(t, err)
	if len(out.Images) == 0 {
		return ""
	}
	return aws.ToString(out.Images[0].ImageManifest)
}

// ── DynamoDB Streams ─────────────────────────────────────────────────────────

func createStreamedTable(t *testing.T, c clients, table string) (streamARN string) {
	t.Helper()
	out, err := c.ddb.CreateTable(bg, &dynamodb.CreateTableInput{
		TableName:            &table,
		KeySchema:            []ddbtypes.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: ddbtypes.KeyTypeHash}},
		AttributeDefinitions: []ddbtypes.AttributeDefinition{{AttributeName: aws.String("pk"), AttributeType: ddbtypes.ScalarAttributeTypeS}},
		BillingMode:          ddbtypes.BillingModePayPerRequest,
		StreamSpecification: &ddbtypes.StreamSpecification{
			StreamEnabled: aws.Bool(true), StreamViewType: ddbtypes.StreamViewTypeNewImage},
	})
	require.NoError(t, err)
	return aws.ToString(out.TableDescription.LatestStreamArn)
}

func putKey(t *testing.T, c clients, table, key, value string) {
	t.Helper()
	_, err := c.ddb.PutItem(bg, &dynamodb.PutItemInput{TableName: &table, Item: map[string]ddbtypes.AttributeValue{
		"pk": &ddbtypes.AttributeValueMemberS{Value: key},
		"v":  &ddbtypes.AttributeValueMemberS{Value: value},
		"b":  &ddbtypes.AttributeValueMemberB{Value: []byte{0, 1, 255}},
	}})
	require.NoError(t, err)
}

// streamKeys pages through a stream two records at a time.
func streamKeys(t *testing.T, c clients, streamARN string) (keys []string) {
	t.Helper()
	it, err := c.streams.GetShardIterator(bg, &dynamodbstreams.GetShardIteratorInput{
		StreamArn: &streamARN, ShardId: aws.String("shardId-00000000000000000001"),
		ShardIteratorType: streamtypes.ShardIteratorTypeTrimHorizon,
	})
	require.NoError(t, err)
	next := it.ShardIterator
	for {
		out, err := c.streams.GetRecords(bg, &dynamodbstreams.GetRecordsInput{ShardIterator: next, Limit: aws.Int32(2)})
		require.NoError(t, err)
		if len(out.Records) == 0 {
			return keys
		}
		for _, r := range out.Records {
			keys = append(keys, r.Dynamodb.Keys["pk"].(*streamtypes.AttributeValueMemberS).Value)
		}
		next = out.NextShardIterator
	}
}

// ── EventBridge ──────────────────────────────────────────────────────────────

const archiveName = "records-archive"

// receive collects the "n" of n event details delivered to the queue.
func receive(t *testing.T, c clients, queue *string, n int) []string {
	t.Helper()
	var got []string
	deadline := time.Now().Add(15 * time.Second)
	for len(got) < n && time.Now().Before(deadline) {
		out, err := c.sqs.ReceiveMessage(bg, &sqs.ReceiveMessageInput{QueueUrl: queue, MaxNumberOfMessages: 10, WaitTimeSeconds: 1})
		require.NoError(t, err)
		for _, m := range out.Messages {
			body := aws.ToString(m.Body)
			i := strings.Index(body, `"n":"`)
			require.GreaterOrEqual(t, i, 0, body)
			got = append(got, body[i+5:i+8])
			_, err := c.sqs.DeleteMessage(bg, &sqs.DeleteMessageInput{QueueUrl: queue, ReceiptHandle: m.ReceiptHandle})
			require.NoError(t, err)
		}
	}
	sort.Strings(got)
	return got
}

// ── CloudWatch ───────────────────────────────────────────────────────────────

func putMetric(t *testing.T, c clients, name string, values ...float64) {
	t.Helper()
	data := make([]cwtypes.MetricDatum, len(values))
	for i, v := range values {
		data[i] = cwtypes.MetricDatum{MetricName: &name, Value: aws.Float64(v), Timestamp: aws.Time(time.Now()),
			Dimensions: []cwtypes.Dimension{{Name: aws.String("d"), Value: aws.String("x")}}}
	}
	_, err := c.cw.PutMetricData(bg, &cloudwatch.PutMetricDataInput{Namespace: aws.String("records"), MetricData: data})
	require.NoError(t, err)
}

func metricSum(t *testing.T, c clients, name string) float64 {
	t.Helper()
	out, err := c.cw.GetMetricStatistics(bg, &cloudwatch.GetMetricStatisticsInput{
		Namespace: aws.String("records"), MetricName: &name, Period: aws.Int32(86400),
		Dimensions: []cwtypes.Dimension{{Name: aws.String("d"), Value: aws.String("x")}},
		StartTime:  aws.Time(time.Now().Add(-time.Hour)), EndTime: aws.Time(time.Now().Add(time.Hour)),
		Statistics: []cwtypes.Statistic{cwtypes.StatisticSum},
	})
	require.NoError(t, err)
	sum := 0.0
	for _, d := range out.Datapoints {
		sum += aws.ToFloat64(d.Sum)
	}
	return sum
}

// ── Tests ────────────────────────────────────────────────────────────────────

func TestServiceData(t *testing.T) {
	for _, mode := range allModes {
		t.Run(mode, func(t *testing.T) {
			s := startServer(t, "aws", mode)
			c := newClients(t, s)

			// Kinesis.
			_, err := c.kinesis.CreateStream(bg, &kinesis.CreateStreamInput{StreamName: aws.String(streamName), ShardCount: aws.Int32(1)})
			require.NoError(t, err)
			records := []string{"r0", "r1", "r2", "r3", "r4", "r5", "r6"}
			seqs := putRecords(t, c, records...)
			require.Equal(t, records, allRecords(t, c))
			after, _ := drain(t, c, shardIterator(t, c, kinesis.GetShardIteratorInput{
				ShardIteratorType: kintypes.ShardIteratorTypeAfterSequenceNumber, StartingSequenceNumber: &seqs[4]}), 100)
			require.Equal(t, records[5:], after)
			at, _ := drain(t, c, shardIterator(t, c, kinesis.GetShardIteratorInput{
				ShardIteratorType: kintypes.ShardIteratorTypeAtSequenceNumber, StartingSequenceNumber: &seqs[4]}), 100)
			require.Equal(t, records[4:], at)
			old, _ := drain(t, c, shardIterator(t, c, kinesis.GetShardIteratorInput{
				ShardIteratorType: kintypes.ShardIteratorTypeAtTimestamp, Timestamp: aws.Time(time.Now().Add(-time.Hour))}), 100)
			require.Equal(t, records, old)
			future, _ := drain(t, c, shardIterator(t, c, kinesis.GetShardIteratorInput{
				ShardIteratorType: kintypes.ShardIteratorTypeAtTimestamp, Timestamp: aws.Time(time.Now().Add(time.Hour))}), 100)
			require.Empty(t, future)
			none, latest := drain(t, c, shardIterator(t, c, kinesis.GetShardIteratorInput{ShardIteratorType: kintypes.ShardIteratorTypeLatest}), 100)
			require.Empty(t, none)
			putRecords(t, c, "r7")
			records = append(records, "r7")
			newest, _ := drain(t, c, latest, 100)
			require.Equal(t, []string{"r7"}, newest)

			// Step Functions.
			machine, execution := runMachine(t, c)
			run := readExecution(t, c, machine, execution)
			require.JSONEq(t, `{"n":1}`, run.Output)
			require.Equal(t, []string{execution + " SUCCEEDED"}, run.Listed)
			require.Equal(t, "1 ExecutionStarted", run.History[0])

			// ECR.
			_, err = c.ecr.CreateRepository(bg, &ecr.CreateRepositoryInput{RepositoryName: aws.String(repoName)})
			require.NoError(t, err)
			digest := pushImage(t, c, manifestOf(1), "one")
			pushImage(t, c, manifestOf(2), "two")
			require.Equal(t, manifestOf(1), manifestByTag(t, c, "one"))

			// DynamoDB Streams.
			table := "records-table"
			arn := createStreamedTable(t, c, table)
			keys := []string{"a", "b", "c", "d", "e"}
			for _, k := range keys {
				putKey(t, c, table, k, "v")
			}
			require.Equal(t, keys, streamKeys(t, c, arn))

			// EventBridge: more events than a replay reads at once.
			q, err := c.sqs.CreateQueue(bg, &sqs.CreateQueueInput{QueueName: aws.String("records-events")})
			require.NoError(t, err)
			pattern := aws.String(`{"source":["records"]}`)
			_, err = c.events.PutRule(bg, &eventbridge.PutRuleInput{Name: aws.String("records-rule"), EventPattern: pattern})
			require.NoError(t, err)
			_, err = c.events.PutTargets(bg, &eventbridge.PutTargetsInput{Rule: aws.String("records-rule"), Targets: []ebtypes.Target{
				{Id: aws.String("q"), Arn: aws.String("arn:aws:sqs:us-east-1:000000000000:records-events")}}})
			require.NoError(t, err)
			archive, err := c.events.CreateArchive(bg, &eventbridge.CreateArchiveInput{ArchiveName: aws.String(archiveName),
				EventSourceArn: aws.String("arn:aws:events:us-east-1:000000000000:event-bus/default"), EventPattern: pattern})
			require.NoError(t, err)
			var events []ebtypes.PutEventsRequestEntry
			var numbers []string
			for i := range 25 {
				n := fmt.Sprintf("%03d", i)
				numbers = append(numbers, n)
				events = append(events, ebtypes.PutEventsRequestEntry{Source: aws.String("records"),
					DetailType: aws.String("t"), Detail: aws.String(`{"n":"` + n + `"}`)})
			}
			for _, batch := range [][]ebtypes.PutEventsRequestEntry{events[:10], events[10:20], events[20:]} {
				_, err = c.events.PutEvents(bg, &eventbridge.PutEventsInput{Entries: batch})
				require.NoError(t, err)
			}
			require.Equal(t, numbers, receive(t, c, q.QueueUrl, 25))
			replay := func(name string) {
				_, err := c.events.StartReplay(bg, &eventbridge.StartReplayInput{
					ReplayName: aws.String(name), EventSourceArn: archive.ArchiveArn,
					EventStartTime: aws.Time(time.Now().Add(-time.Hour)), EventEndTime: aws.Time(time.Now().Add(time.Hour)),
					Destination: &ebtypes.ReplayDestination{Arn: aws.String("arn:aws:events:us-east-1:000000000000:event-bus/default")},
				})
				require.NoError(t, err)
			}
			replay("first")
			require.Equal(t, numbers, receive(t, c, q.QueueUrl, 25))

			// CloudWatch keeps the newest 256 datapoints of a series.
			putMetric(t, c, "small", 1, 2, 3)
			require.Equal(t, 6.0, metricSum(t, c, "small"))
			for range 3 {
				ones := make([]float64, 100)
				for i := range ones {
					ones[i] = 1
				}
				putMetric(t, c, "full", ones...)
			}
			require.Equal(t, 256.0, metricSum(t, c, "full"))
			listed, err := c.cw.ListMetrics(bg, &cloudwatch.ListMetricsInput{Namespace: aws.String("records")})
			require.NoError(t, err)
			require.Len(t, listed.Metrics, 2)
			values, err := c.cw.GetMetricData(bg, &cloudwatch.GetMetricDataInput{
				StartTime: aws.Time(time.Now().Add(-time.Hour)), EndTime: aws.Time(time.Now().Add(time.Hour)),
				MetricDataQueries: []cwtypes.MetricDataQuery{{Id: aws.String("q"), MetricStat: &cwtypes.MetricStat{
					Period: aws.Int32(60), Stat: aws.String("Sum"),
					Metric: &cwtypes.Metric{Namespace: aws.String("records"), MetricName: aws.String("small"),
						Dimensions: []cwtypes.Dimension{{Name: aws.String("d"), Value: aws.String("x")}}}}}},
			})
			require.NoError(t, err)
			require.Equal(t, []float64{1, 2, 3}, values.MetricDataResults[0].Values)

			// SES.
			_, err = c.ses.VerifyEmailIdentity(bg, &ses.VerifyEmailIdentityInput{EmailAddress: aws.String("a@example.com")})
			require.NoError(t, err)
			_, err = c.ses.SendEmail(bg, &ses.SendEmailInput{Source: aws.String("a@example.com"),
				Destination: &sestypes.Destination{ToAddresses: []string{"b@example.com"}},
				Message: &sestypes.Message{Subject: &sestypes.Content{Data: aws.String("s")},
					Body: &sestypes.Body{Text: &sestypes.Content{Data: aws.String("hello")}}}})
			require.NoError(t, err)

			// check reads everything back.
			check := func(c clients) {
				assert.Equal(t, records, allRecords(t, c), "kinesis")
				assert.Equal(t, run, readExecution(t, c, machine, execution), "step functions")
				assert.Equal(t, manifestOf(1), manifestByTag(t, c, "one"), "ecr")
				assert.Equal(t, manifestOf(2), manifestByTag(t, c, "two"), "ecr")
				assert.Equal(t, keys, streamKeys(t, c, arn), "dynamodb streams")
				assert.Equal(t, 6.0, metricSum(t, c, "small"), "cloudwatch")
				assert.Equal(t, 256.0, metricSum(t, c, "full"), "cloudwatch")
				require.False(t, t.Failed())
			}

			body, _ := s.export()
			require.Equal(t, http.StatusOK, s.importTarball(body, "?reset_first=true"))
			check(c)

			if mode != modeMemory {
				s.Restart(t)
				c = newClients(t, s)
				check(c)
				// New data follows the old.
				putKey(t, c, table, "f", "v")
				keys = append(keys, "f")
				require.Equal(t, keys, streamKeys(t, c, arn))
				putRecords(t, c, "r8")
				records = append(records, "r8")
				require.Equal(t, records, allRecords(t, c))
			}
			if mode == modePostgres {
				replay("after-restart")
				require.Equal(t, numbers, receive(t, c, q.QueueUrl, 25))
			}
			if mode != modeMemory {
				// An export taken before the services have read their state,
				// imported once they have.
				s.Restart(t)
				untouched, _ := s.export()
				c = newClients(t, s)
				check(c)
				require.Equal(t, http.StatusOK, s.importTarball(untouched, "?reset_first=true"))
				check(c)
			}

			// Deleted data does not come back with a resource of the same name.
			_, err = c.kinesis.DeleteStream(bg, &kinesis.DeleteStreamInput{StreamName: aws.String(streamName)})
			require.NoError(t, err)
			_, err = c.kinesis.CreateStream(bg, &kinesis.CreateStreamInput{StreamName: aws.String(streamName), ShardCount: aws.Int32(1)})
			require.NoError(t, err)
			require.Empty(t, allRecords(t, c))
			_, err = c.ecr.BatchDeleteImage(bg, &ecr.BatchDeleteImageInput{
				RepositoryName: aws.String(repoName), ImageIds: []ecrtypes.ImageIdentifier{{ImageDigest: &digest}}})
			require.NoError(t, err)
			require.Empty(t, manifestByTag(t, c, "one"))
			_, err = c.events.DeleteArchive(bg, &eventbridge.DeleteArchiveInput{ArchiveName: aws.String(archiveName)})
			require.NoError(t, err)

			if mode != modePostgres {
				s.reset()
				return
			}
			// PostgreSQL holds the data as rows, not in the saved state.
			conn, err := pgx.Connect(bg, postgresDSN(t))
			require.NoError(t, err)
			defer conn.Close(bg)
			count := func(sql string) (n int) {
				require.NoError(t, conn.QueryRow(bg, sql).Scan(&n))
				return n
			}
			for _, kind := range []string{"sfn-execution", "sfn-history", "ecr-manifest", "ddb-record", "ddb-stream", "cw-metric", "ses-sent"} {
				assert.Positive(t, count(`SELECT count(*) FROM aws.jc_records WHERE kind = '`+kind+`'`), kind)
			}
			assert.Zero(t, count(`SELECT count(*) FROM aws.jc_records WHERE kind IN ('eb-archive', 'kinesis')`))
			assert.Zero(t, count(`SELECT count(*) FROM aws.jc_resources
				WHERE resource_type = 'sfn_state' AND data::jsonb -> 'executions' <> '{}'::jsonb`))
			assert.Zero(t, count(`SELECT count(*) FROM aws.jc_resources
				WHERE resource_type = 'ecr_state' AND convert_from(convert_to(data::text, 'UTF8'), 'UTF8') LIKE '%schemaVersion%'`))
			s.reset()
			assert.Zero(t, count(`SELECT count(*) FROM aws.jc_records`))
		})
	}
}

// None of these services' data may stay in the server's memory.
func TestServiceDataMemoryIsBounded(t *testing.T) {
	const items, allowed = 150, 96 << 20
	s := startServer(t, "aws", modePostgres)
	c := newClients(t, s)
	big := strings.Repeat("z", 100_000)

	_, err := c.kinesis.CreateStream(bg, &kinesis.CreateStreamInput{StreamName: aws.String(streamName), ShardCount: aws.Int32(1)})
	require.NoError(t, err)
	_, err = c.ecr.CreateRepository(bg, &ecr.CreateRepositoryInput{RepositoryName: aws.String(repoName)})
	require.NoError(t, err)
	arn := createStreamedTable(t, c, "big-table")
	machine, _ := runMachine(t, c)
	_, err = c.events.CreateArchive(bg, &eventbridge.CreateArchiveInput{ArchiveName: aws.String(archiveName),
		EventSourceArn: aws.String("arn:aws:events:us-east-1:000000000000:event-bus/default")})
	require.NoError(t, err)
	idle := peakRSS(t, s)

	for i := range items { // 15 MB per service
		putRecords(t, c, big)
		pushImage(t, c, fmt.Sprintf(`{"schemaVersion":2,"n":%d,"pad":"%s"}`, i, big), fmt.Sprint("t", i))
		putKey(t, c, "big-table", fmt.Sprintf("k%04d", i), big)
		_, err := c.sfn.StartExecution(bg, &sfn.StartExecutionInput{StateMachineArn: &machine,
			Name: aws.String(fmt.Sprint("big-", i)), Input: aws.String(`{"pad":"` + big + `"}`)})
		require.NoError(t, err)
		_, err = c.events.PutEvents(bg, &eventbridge.PutEventsInput{Entries: []ebtypes.PutEventsRequestEntry{
			{Source: aws.String("big"), DetailType: aws.String("t"), Detail: aws.String(`{"pad":"` + big + `"}`)}}})
		require.NoError(t, err)
	}
	require.Len(t, allRecords(t, c), items)
	require.Len(t, streamKeys(t, c, arn), items)
	body, _ := s.export()
	require.Equal(t, http.StatusOK, s.importTarball(body, "?reset_first=true"))
	require.Len(t, allRecords(t, c), items)

	grown := peakRSS(t, s) - idle
	require.Lessf(t, grown, allowed, "the server grew by %d bytes", grown)
}
