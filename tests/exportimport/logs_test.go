package exportimport_test

// CloudWatch Logs events live in a table with PostgreSQL and in memory
// otherwise. Both must behave the same.

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awslogs "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	logstypes "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs/types"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func logsClient(t *testing.T, s *server) *awslogs.Client {
	t.Helper()
	return awslogs.NewFromConfig(awsCfg(t, s), func(o *awslogs.Options) { o.BaseEndpoint = aws.String(s.base) })
}

func createStream(t *testing.T, c *awslogs.Client, group, stream string) {
	t.Helper()
	ctx := context.Background()
	_, _ = c.CreateLogGroup(ctx, &awslogs.CreateLogGroupInput{LogGroupName: &group})
	_, err := c.CreateLogStream(ctx, &awslogs.CreateLogStreamInput{LogGroupName: &group, LogStreamName: &stream})
	require.NoError(t, err)
}

func putEvents(t *testing.T, c *awslogs.Client, group, stream string, first int64, messages ...string) {
	t.Helper()
	events := make([]logstypes.InputLogEvent, len(messages))
	for i, m := range messages {
		events[i] = logstypes.InputLogEvent{Timestamp: aws.Int64(first + int64(i)), Message: aws.String(m)}
	}
	_, err := c.PutLogEvents(context.Background(), &awslogs.PutLogEventsInput{
		LogGroupName: &group, LogStreamName: &stream, LogEvents: events,
	})
	require.NoError(t, err)
}

// readStream pages through a stream from the oldest event.
func readStream(t *testing.T, c *awslogs.Client, group, stream string, limit int32) (messages []string, pages int) {
	t.Helper()
	var token *string
	for {
		out, err := c.GetLogEvents(context.Background(), &awslogs.GetLogEventsInput{
			LogGroupName: &group, LogStreamName: &stream, StartFromHead: aws.Bool(true),
			Limit: aws.Int32(limit), NextToken: token,
		})
		require.NoError(t, err)
		if len(out.Events) == 0 {
			return messages, pages
		}
		pages++
		for _, e := range out.Events {
			messages = append(messages, aws.ToString(e.Message))
		}
		token = out.NextForwardToken
	}
}

func filterEvents(t *testing.T, c *awslogs.Client, group, pattern string, limit int32) (messages []string) {
	t.Helper()
	var token *string
	for {
		in := &awslogs.FilterLogEventsInput{LogGroupName: &group, Limit: aws.Int32(limit), NextToken: token}
		if pattern != "" {
			in.FilterPattern = &pattern
		}
		out, err := c.FilterLogEvents(context.Background(), in)
		require.NoError(t, err)
		for _, e := range out.Events {
			messages = append(messages, aws.ToString(e.LogStreamName)+":"+aws.ToString(e.Message))
		}
		if token = out.NextToken; token == nil {
			return messages
		}
	}
}

func TestLogEvents(t *testing.T) {
	for _, mode := range allModes {
		t.Run(mode, func(t *testing.T) {
			s := startServer(t, "aws", mode)
			c := logsClient(t, s)
			const group = "events-group"
			createStream(t, c, group, "b-stream")
			createStream(t, c, group, "B-stream")
			putEvents(t, c, group, "b-stream", 1000, "b0 ERROR", "b1", "b2 ERROR", "b3")
			putEvents(t, c, group, "B-stream", 1000, "B0", "B1 ERROR", "nul\x00 and ünï")

			got, pages := readStream(t, c, group, "b-stream", 3)
			require.Equal(t, []string{"b0 ERROR", "b1", "b2 ERROR", "b3"}, got)
			require.Equal(t, 2, pages)

			// Merged by time, ties broken by stream name in byte order.
			all := []string{"B-stream:B0", "b-stream:b0 ERROR", "B-stream:B1 ERROR", "b-stream:b1",
				"B-stream:nul\x00 and ünï", "b-stream:b2 ERROR", "b-stream:b3"}
			require.Equal(t, all, filterEvents(t, c, group, "", 2))
			require.Equal(t, []string{"b-stream:b0 ERROR", "B-stream:B1 ERROR", "b-stream:b2 ERROR"},
				filterEvents(t, c, group, "ERROR", 2))

			newest, err := c.GetLogEvents(context.Background(), &awslogs.GetLogEventsInput{
				LogGroupName: aws.String(group), LogStreamName: aws.String("b-stream"),
				Limit: aws.Int32(2), StartTime: aws.Int64(1001), EndTime: aws.Int64(1003),
			})
			require.NoError(t, err)
			require.Len(t, newest.Events, 2)

			// A response holds at most 1 MB, so large events take several pages.
			createStream(t, c, "big-group", "s")
			big := strings.Repeat("x", 200_000)
			for i := range 3 {
				putEvents(t, c, "big-group", "s", int64(2000+10*i), big, big, big, big)
			}
			got, pages = readStream(t, c, "big-group", "s", 10000)
			require.Len(t, got, 12)
			require.Equal(t, 3, pages)
			require.Len(t, filterEvents(t, c, "big-group", "", 10000), 12)
			require.Len(t, filterEvents(t, c, "big-group", "xxx", 10000), 12)

			// Each stream keeps its newest 10,000 events.
			createStream(t, c, "trim-group", "s")
			batch := make([]string, 6000)
			for i := range 2 {
				for j := range batch {
					batch[j] = fmt.Sprintf("%05d", i*6000+j)
				}
				putEvents(t, c, "trim-group", "s", int64(1+i*6000), batch...)
			}
			got, _ = readStream(t, c, "trim-group", "s", 10000)
			require.Len(t, got, 10000)
			require.Equal(t, "02000", got[0])
			require.Equal(t, "11999", got[len(got)-1])

			// Export and import keep the events.
			body, _ := s.export()
			require.Equal(t, http.StatusOK, s.importTarball(body, "?reset_first=true"))
			require.Equal(t, all, filterEvents(t, c, group, "", 100))

			// So does a restart, except in memory mode.
			if mode != modeMemory {
				s.Restart(t)
				c = logsClient(t, s)
				require.Equal(t, all, filterEvents(t, c, group, "", 100))
			}

			// Deleted events do not come back with a stream of the same name.
			_, err = c.DeleteLogStream(context.Background(), &awslogs.DeleteLogStreamInput{
				LogGroupName: aws.String(group), LogStreamName: aws.String("B-stream"),
			})
			require.NoError(t, err)
			createStream(t, c, group, "B-stream")
			got, _ = readStream(t, c, group, "B-stream", 100)
			require.Empty(t, got)
			_, err = c.DeleteLogGroup(context.Background(), &awslogs.DeleteLogGroupInput{LogGroupName: aws.String(group)})
			require.NoError(t, err)
			createStream(t, c, group, "b-stream")
			got, _ = readStream(t, c, group, "b-stream", 100)
			require.Empty(t, got)

			s.reset()
			createStream(t, c, "trim-group", "s")
			got, _ = readStream(t, c, "trim-group", "s", 100)
			require.Empty(t, got)
		})
	}
}

// Events saved inside the state document by earlier releases move to the table.
func TestLogEventsMoveToTheirTable(t *testing.T) {
	s := startServer(t, "aws", modePostgres)
	c := logsClient(t, s)
	createStream(t, c, "old-group", "s")
	s.Stop()

	ctx := context.Background()
	conn, err := pgx.Connect(ctx, postgresDSN(t))
	require.NoError(t, err)
	defer conn.Close(ctx)
	tag, err := conn.Exec(ctx, `UPDATE aws.jc_resources SET data = jsonb_set(data::jsonb, '{events}', $1::jsonb)
		WHERE resource_type = 'logs_state'`,
		`{"old-group":{"s":[{"Timestamp":1,"Message":"first","IngestionTime":1},{"Timestamp":2,"Message":"second","IngestionTime":2}]}}`)
	require.NoError(t, err)
	require.EqualValues(t, 1, tag.RowsAffected())

	s.launch(t)
	c = logsClient(t, s)
	for range 2 {
		got, _ := readStream(t, c, "old-group", "s", 10)
		require.Equal(t, []string{"first", "second"}, got)
		var rows, inDocument int
		require.NoError(t, conn.QueryRow(ctx, `SELECT count(*) FROM aws.jc_log_events`).Scan(&rows))
		require.NoError(t, conn.QueryRow(ctx, `SELECT count(*) FROM aws.jc_resources
			WHERE resource_type = 'logs_state' AND data::jsonb -> 'events' <> '{}'::jsonb`).Scan(&inDocument))
		require.Equal(t, 2, rows)
		require.Zero(t, inDocument)
		s.Restart(t)
		c = logsClient(t, s)
	}
}

// Neither many streams nor much data may stay in the server's memory.
func TestLogMemoryIsBounded(t *testing.T) {
	const streams, batches, allowed = 500, 40, 64 << 20
	s := startServer(t, "aws", modePostgres)
	c := logsClient(t, s)
	createStream(t, c, "many", "seed")
	idle := peakRSS(t, s)
	for i := range streams {
		createStream(t, c, "many", fmt.Sprintf("s%03d", i))
		putEvents(t, c, "many", fmt.Sprintf("s%03d", i), 1, "hello")
	}
	message := strings.Repeat("y", 200_000)
	for i := range batches { // 40 MB in one stream
		putEvents(t, c, "many", "seed", int64(10*i+1), message, message, message, message, message)
	}
	got, _ := readStream(t, c, "many", "seed", 10000)
	require.Len(t, got, batches*5)
	body, _ := s.export()
	require.Equal(t, http.StatusOK, s.importTarball(body, "?reset_first=true"))
	grown := peakRSS(t, s) - idle
	require.Lessf(t, grown, allowed, "the server grew by %d bytes", grown)
}
