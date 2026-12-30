package logs

import (
	"context"
	"encoding/json"
	"fmt"
	"io"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const eventsTable = "jc_log_events"

// PostgresEventStore keeps log events in their own table, one row each. It also
// takes part in export and import as a table store.
type PostgresEventStore struct{ pool *pgxpool.Pool }

// NewPostgresEventStore returns an event store on pool.
func NewPostgresEventStore(pool *pgxpool.Pool) *PostgresEventStore {
	return &PostgresEventStore{pool: pool}
}

func copyEvents(ctx context.Context, tx pgx.Tx, group, stream string, events []LogEvent) error {
	_, err := tx.CopyFrom(ctx, pgx.Identifier{eventsTable},
		[]string{"log_group", "log_stream", "ts", "ingestion_ts", "message"},
		pgx.CopyFromSlice(len(events), func(i int) ([]any, error) {
			e := events[i]
			// Bytes, not text: a message may hold characters text refuses.
			return []any{group, stream, e.Timestamp, e.IngestionTime, []byte(e.Message)}, nil
		}))
	return err
}

// Append implements eventStore.
func (s *PostgresEventStore) Append(ctx context.Context, group, stream string, events []LogEvent) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := copyEvents(ctx, tx, group, stream, events); err != nil {
			return fmt.Errorf("logs: append events: %w", err)
		}
		_, err := tx.Exec(ctx, `
			DELETE FROM jc_log_events WHERE log_group = $1 AND log_stream = $2 AND seq <= (
				SELECT seq FROM jc_log_events WHERE log_group = $1 AND log_stream = $2
				ORDER BY seq DESC OFFSET $3 LIMIT 1)`, group, stream, maxEventsPerStream)
		if err != nil {
			return fmt.Errorf("logs: trim events: %w", err)
		}
		return nil
	})
}

// adopt stores events carried by a state document written before events had a
// table. A stream that already has rows was adopted before.
func (s *PostgresEventStore) adopt(ctx context.Context, group, stream string, events []LogEvent) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM jc_log_events WHERE log_group = $1 AND log_stream = $2)`,
			group, stream).Scan(&exists); err != nil || exists {
			return err
		}
		return copyEvents(ctx, tx, group, stream, events)
	})
}

// Scan implements eventStore. Rows are read one at a time.
func (s *PostgresEventStore) Scan(ctx context.Context, q eventQuery, yield func(string, LogEvent) bool) error {
	order := "ts, log_stream, seq"
	if q.descending {
		order = "ts DESC, log_stream DESC, seq DESC"
	}
	var limit any
	if q.limit > 0 {
		limit = q.limit
	}
	streams := q.streams
	if streams == nil {
		streams = []string{}
	}
	rows, err := s.pool.Query(ctx, `
		SELECT log_stream, ts, ingestion_ts, message FROM jc_log_events
		WHERE log_group = $1 AND log_stream = ANY($2)
		  AND ($3::bigint = 0 OR ts >= $3) AND ($4::bigint = 0 OR ts < $4)
		ORDER BY `+order+` OFFSET $5 LIMIT $6`, q.group, streams, q.start, q.end, q.skip, limit)
	if err != nil {
		return fmt.Errorf("logs: read events: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var stream string
		var e LogEvent
		var message []byte
		if err := rows.Scan(&stream, &e.Timestamp, &e.IngestionTime, &message); err != nil {
			return fmt.Errorf("logs: read events: %w", err)
		}
		e.Message = string(message)
		if !yield(stream, e) {
			return nil
		}
	}
	return rows.Err()
}

// DeleteStream implements eventStore.
func (s *PostgresEventStore) DeleteStream(ctx context.Context, group, stream string) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM jc_log_events WHERE log_group = $1 AND log_stream = $2`, group, stream)
	return err
}

// DeleteGroup implements eventStore.
func (s *PostgresEventStore) DeleteGroup(ctx context.Context, group string) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM jc_log_events WHERE log_group = $1`, group)
	return err
}

// Clear implements eventStore.
func (s *PostgresEventStore) Clear(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM jc_log_events`)
	return err
}

// IsEmpty implements snapshottypes.Snapshotter.
func (s *PostgresEventStore) IsEmpty(ctx context.Context) (bool, error) {
	var exists bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM jc_log_events)`).Scan(&exists)
	return !exists, err
}

// Snapshot implements snapshottypes.Snapshotter. Export copies the table
// instead, so this only reports that the store has no document.
func (s *PostgresEventStore) Snapshot(_ context.Context, w io.Writer) error {
	return json.NewEncoder(w).Encode(struct{}{})
}

// Restore implements snapshottypes.Snapshotter. Import fills the table instead.
func (s *PostgresEventStore) Restore(context.Context, io.Reader) error { return nil }
