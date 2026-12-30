package queue_test

import (
	"context"
	"fmt"
	"os"
	"testing"

	"jaiscloud/internal/aws/provider/queue"
	awsstore "jaiscloud/internal/aws/store"
	sqsstore "jaiscloud/internal/aws/store/sqs"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/events"
	"jaiscloud/internal/store"
)

// BenchmarkGetQueueAttributesPostgres compares a config-only request with one
// that counts messages, at several queue depths. It needs a disposable database:
//
//	JAISCLOUD_BENCH_DSN=postgres://... go test -run '^$' \
//	  -bench GetQueueAttributesPostgres ./internal/aws/provider/queue
func BenchmarkGetQueueAttributesPostgres(b *testing.B) {
	dsn := os.Getenv("JAISCLOUD_BENCH_DSN")
	if dsn == "" {
		b.Skip("JAISCLOUD_BENCH_DSN is not set")
	}
	ctx := context.Background()
	rs, err := store.NewPostgresResourceStore(ctx, dsn, "aws")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(rs.Pool().Close)
	if err := store.RunMigrations(ctx, rs.Pool(), "aws", awsstore.MigrationFS, "aws"); err != nil {
		b.Fatal(err)
	}
	p := queue.New(rs, sqsstore.NewPostgresSQSMessageStore(rs.Pool()), events.NewEventBus())
	routes := p.Routes()

	for _, depth := range []int{0, 1_000, 10_000, 100_000} {
		name := fmt.Sprintf("bench-%d-%d", depth, clock.RealNow().UnixNano())
		resp, err := routes["Queue.CreateQueue"](ctx, nr(map[string]any{"QueueName": name}))
		if err != nil {
			b.Fatal(err)
		}
		url := resp.Data["QueueUrl"].(string)
		if _, err := rs.Pool().Exec(ctx, `
			INSERT INTO jc_sqs_messages (account_id, region, queue_url, id, body, md5_of_body, sent_at)
			SELECT '000000000000', 'us-east-1', $1, i::text, 'x', 'x', now()
			FROM generate_series(1, $2::int) AS i`, url, depth); err != nil {
			b.Fatal(err)
		}
		if _, err := rs.Pool().Exec(ctx, `ANALYZE jc_sqs_messages`); err != nil {
			b.Fatal(err)
		}
		for _, attr := range []string{"QueueArn", "All"} {
			b.Run(fmt.Sprintf("depth=%d/%s", depth, attr), func(b *testing.B) {
				req := nr(map[string]any{"QueueUrl": url, "AttributeNames": []any{attr}})
				for b.Loop() {
					if _, err := routes["Queue.GetQueueAttributes"](ctx, req); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
		b.Cleanup(func() {
			if _, err := routes["Queue.DeleteQueue"](ctx, nr(map[string]any{"QueueUrl": url})); err != nil {
				b.Error(err)
			}
		})
	}
}
