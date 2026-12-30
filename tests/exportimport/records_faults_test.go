package exportimport_test

// Restarts, scoped resets, recreated resources and database faults must not
// lose service data, bring it back or skip over it.

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	streamtypes "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"

	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	"github.com/aws/aws-sdk-go-v2/service/ecr"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/lambda"
	lambdatypes "github.com/aws/aws-sdk-go-v2/service/lambda/types"
	"github.com/aws/aws-sdk-go-v2/service/sfn"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const otherAccount = "111111111111"

// clientsFor returns clients signing as an account.
func clientsFor(t *testing.T, s *server, account string) clients {
	t.Helper()
	cfg := awsCfg(t, s)
	cfg.Credentials = credentials.NewStaticCredentialsProvider(account, "secret", "")
	url := aws.String(s.base)
	return clients{
		kinesis: kinesis.NewFromConfig(cfg, func(o *kinesis.Options) { o.BaseEndpoint = url }),
		ecr:     ecr.NewFromConfig(cfg, func(o *ecr.Options) { o.BaseEndpoint = url }),
	}
}

func createRecordStream(t *testing.T, c clients) {
	t.Helper()
	_, err := c.kinesis.CreateStream(bg, &kinesis.CreateStreamInput{StreamName: aws.String(streamName), ShardCount: aws.Int32(1)})
	require.NoError(t, err)
}

func createRepo(t *testing.T, c clients) {
	t.Helper()
	_, err := c.ecr.CreateRepository(bg, &ecr.CreateRepositoryInput{RepositoryName: aws.String(repoName)})
	require.NoError(t, err)
}

// keysIn returns the "pk" of every record carried by the messages that arrive on
// the queue within the given time.
func keysIn(t *testing.T, c clients, queue *string, wait time.Duration) (keys []string) {
	t.Helper()
	deadline := time.Now().Add(wait)
	for time.Now().Before(deadline) {
		out, err := c.sqs.ReceiveMessage(bg, &sqs.ReceiveMessageInput{QueueUrl: queue, MaxNumberOfMessages: 10, WaitTimeSeconds: 1})
		require.NoError(t, err)
		for _, m := range out.Messages {
			body := aws.ToString(m.Body)
			for _, k := range []string{"first", "second", "third"} {
				if containsKey(body, k) {
					keys = append(keys, k)
				}
			}
			_, err := c.sqs.DeleteMessage(bg, &sqs.DeleteMessageInput{QueueUrl: queue, ReceiptHandle: m.ReceiptHandle})
			require.NoError(t, err)
		}
	}
	return keys
}

func TestServiceDataRecreatedTable(t *testing.T) {
	for _, mode := range allModes {
		t.Run(mode, func(t *testing.T) {
			s := startServer(t, "aws", mode)
			c := newClients(t, s)
			createStreamedTable(t, c, "again")
			putKey(t, c, "again", "old", "1")
			_, err := c.ddb.DeleteTable(bg, &dynamodb.DeleteTableInput{TableName: aws.String("again")})
			require.NoError(t, err)
			if mode != modeMemory {
				s.Restart(t)
				c = newClients(t, s)
			}
			arn := createStreamedTable(t, c, "again")
			assert.Empty(t, streamKeys(t, c, arn))
			putKey(t, c, "again", "new", "2")
			assert.Equal(t, []string{"new"}, streamKeys(t, c, arn))
		})
	}
}

func TestServiceDataStreamMappingAfterRestart(t *testing.T) {
	for _, mode := range []string{modeFile, modePostgres} {
		t.Run(mode, func(t *testing.T) {
			s := startServer(t, "aws", mode)
			c := newClients(t, s)
			fn := lambda.NewFromConfig(awsCfg(t, s), func(o *lambda.Options) { o.BaseEndpoint = aws.String(s.base) })
			_, err := fn.CreateFunction(bg, &lambda.CreateFunctionInput{
				FunctionName: aws.String("reader"), Runtime: lambdatypes.RuntimeNodejs18x,
				Role: aws.String("arn:aws:iam::000000000000:role/r"), Handler: aws.String("index.handler"),
				Code: &lambdatypes.FunctionCode{ZipFile: []byte("zip")},
			})
			require.NoError(t, err)
			q, err := c.sqs.CreateQueue(bg, &sqs.CreateQueueInput{QueueName: aws.String("delivered")})
			require.NoError(t, err)
			attrs, err := c.sqs.GetQueueAttributes(bg, &sqs.GetQueueAttributesInput{
				QueueUrl: q.QueueUrl, AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn}})
			require.NoError(t, err)

			arn := createStreamedTable(t, c, "mapped")
			_, err = fn.CreateEventSourceMapping(bg, &lambda.CreateEventSourceMappingInput{
				FunctionName: aws.String("reader"), EventSourceArn: &arn,
				StartingPosition: lambdatypes.EventSourcePositionTrimHorizon,
				DestinationConfig: &lambdatypes.DestinationConfig{OnSuccess: &lambdatypes.OnSuccess{
					Destination: aws.String(attrs.Attributes[string(sqstypes.QueueAttributeNameQueueArn)])}},
			})
			require.NoError(t, err)

			putKey(t, c, "mapped", "first", "1") // sequence number 0
			assert.Equal(t, []string{"first"}, keysIn(t, c, q.QueueUrl, 5*time.Second))

			s.Restart(t)
			c = newClients(t, s)
			assert.Empty(t, keysIn(t, c, q.QueueUrl, 4*time.Second), "delivered again after a restart")
			putKey(t, c, "mapped", "second", "2")
			assert.Equal(t, []string{"second"}, keysIn(t, c, q.QueueUrl, 5*time.Second))
		})
	}
}

func TestServiceDataScopedReset(t *testing.T) {
	s := startServer(t, "aws", modePostgres)
	mine, theirs := newClients(t, s), clientsFor(t, s, otherAccount)
	for _, c := range []clients{mine, theirs} {
		createRecordStream(t, c)
		putRecords(t, c, "kept")
		createRepo(t, c)
		pushImage(t, c, manifestOf(1), "v1")
	}

	// Repositories belong to no region, so a reset of one must leave their images.
	s.must(http.MethodPost, "/_jaiscloud/reset?account=000000000000&region=us-east-1", nil, http.StatusOK)
	s.Restart(t)
	mine, theirs = newClients(t, s), clientsFor(t, s, otherAccount)
	assert.Equal(t, manifestOf(1), manifestByTag(t, mine, "v1"))
	assert.Equal(t, []string{"kept"}, allRecords(t, theirs))

	s.must(http.MethodPost, "/_jaiscloud/reset?account=000000000000", nil, http.StatusOK)
	s.Restart(t)
	mine, theirs = newClients(t, s), clientsFor(t, s, otherAccount)

	assert.Equal(t, []string{"kept"}, allRecords(t, theirs))
	assert.Equal(t, manifestOf(1), manifestByTag(t, theirs, "v1"))
	_, err := mine.kinesis.DescribeStream(bg, &kinesis.DescribeStreamInput{StreamName: aws.String(streamName)})
	assert.Error(t, err)

	conn := recordsConn(t, s)
	rows, err := conn.Query(bg, `SELECT DISTINCT split_part(owner, '/', 1) FROM aws.jc_records`)
	require.NoError(t, err)
	owners, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	assert.Equal(t, []string{otherAccount}, owners)
}

// A read that fails must not move an iterator past the records.
func TestServiceDataDatabaseFault(t *testing.T) {
	s := startServer(t, "aws", modePostgres)
	c := newClients(t, s)
	arn := createStreamedTable(t, c, "faulty")
	putKey(t, c, "faulty", "first", "1")
	machine, execution := runMachine(t, c)
	it, err := c.streams.GetShardIterator(bg, &dynamodbstreams.GetShardIteratorInput{
		StreamArn: &arn, ShardId: aws.String("shardId-00000000000000000001"),
		ShardIteratorType: streamtypes.ShardIteratorTypeTrimHorizon,
	})
	require.NoError(t, err)

	conn := recordsConn(t, s)
	_, err = conn.Exec(bg, `ALTER TABLE aws.jc_records RENAME TO jc_records_away`)
	require.NoError(t, err)
	once := func(o *dynamodbstreams.Options) { o.RetryMaxAttempts = 1 }
	_, err = c.streams.GetRecords(bg, &dynamodbstreams.GetRecordsInput{ShardIterator: it.ShardIterator}, once)
	assert.Error(t, err)
	_, err = c.sfn.ListExecutions(bg, &sfn.ListExecutionsInput{StateMachineArn: &machine},
		func(o *sfn.Options) { o.RetryMaxAttempts = 1 })
	assert.Error(t, err)
	_, err = c.sfn.GetExecutionHistory(bg, &sfn.GetExecutionHistoryInput{ExecutionArn: &execution},
		func(o *sfn.Options) { o.RetryMaxAttempts = 1 })
	assert.Error(t, err)
	_, err = conn.Exec(bg, `ALTER TABLE aws.jc_records_away RENAME TO jc_records`)
	require.NoError(t, err)

	out, err := c.streams.GetRecords(bg, &dynamodbstreams.GetRecordsInput{ShardIterator: it.ShardIterator})
	require.NoError(t, err)
	assert.Len(t, out.Records, 1)
}

func recordsConn(t *testing.T, s *server) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(bg, postgresDSN(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(bg) })
	return conn
}

func containsKey(body, key string) bool { return strings.Contains(body, key) }
