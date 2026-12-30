// Package records keeps in PostgreSQL the data that services otherwise hold in
// memory: stream records, execution histories, manifests and so on. A row
// belongs to a kind (the service's data set), an owner and, within it, a part,
// and rows are ordered by sequence number. An owner starts with the account and
// region it belongs to (see Owner), which is what a scoped reset goes by.
package records

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Store reads and writes jc_records. It takes part in export and import as a
// table store.
type Store struct{ pool *pgxpool.Pool }

// New returns a store on pool.
func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// MetricKind is the kind of CloudWatch datapoints.
const MetricKind = "cw-metric"

// Owner builds the owner of a row. region is empty for data that has none.
func Owner(account, region, name string) string { return account + "/" + region + "/" + name }

// ARNOwner is Owner for a resource named by its ARN.
func ARNOwner(arn string) string {
	account, region := ARNScope(arn)
	return Owner(account, region, arn)
}

// ARNScope returns the account and region of an ARN, empty if it is not one.
func ARNScope(arn string) (account, region string) {
	f := strings.SplitN(arn, ":", 6)
	if len(f) < 6 {
		return "", ""
	}
	return f[4], f[3]
}

// Row is one record.
type Row struct {
	Owner, Part string
	Seq         int64
	Data        []byte
}

// Query selects rows of one kind, ordered by sequence number.
type Query struct {
	Kind       string
	Owner      string  // empty means every owner
	Part       *string // nil means every part
	From       int64   // lowest sequence number
	Since      time.Time
	Descending bool
	Limit      int // 0 means no limit
}

// Add appends a row, numbering it after every earlier one.
func (s *Store) Add(ctx context.Context, kind, owner, part string, at time.Time, data []byte) error {
	_, err := s.pool.Exec(ctx, `INSERT INTO jc_records (kind, owner, part, ts, data) VALUES ($1, $2, $3, $4, $5)`,
		kind, owner, part, at.UnixNano(), data)
	if err != nil {
		return fmt.Errorf("records: add %s: %w", kind, err)
	}
	return nil
}

// Put writes the row with the given sequence number, replacing any earlier one.
func (s *Store) Put(ctx context.Context, kind, owner, part string, seq int64, at time.Time, data []byte) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO jc_records (kind, owner, part, seq, ts, data) VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (kind, owner, part, seq) DO UPDATE SET ts = EXCLUDED.ts, data = EXCLUDED.data`,
		kind, owner, part, seq, at.UnixNano(), data)
	if err != nil {
		return fmt.Errorf("records: put %s: %w", kind, err)
	}
	return nil
}

// Keep writes the row unless one with that sequence number exists. It is how
// data found in an older state document moves here: the row is the newer copy.
func (s *Store) Keep(ctx context.Context, kind, owner, part string, seq int64, at time.Time, data []byte) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO jc_records (kind, owner, part, seq, ts, data) VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (kind, owner, part, seq) DO NOTHING`,
		kind, owner, part, seq, at.UnixNano(), data)
	if err != nil {
		return fmt.Errorf("records: keep %s: %w", kind, err)
	}
	return nil
}

// Scan yields the rows q selects, one at a time, until yield returns false.
// yield must not call the store.
func (s *Store) Scan(ctx context.Context, q Query, yield func(Row) bool) error {
	sql := `SELECT owner, part, seq, data FROM jc_records WHERE kind = $1 AND seq >= $2`
	args := []any{q.Kind, q.From}
	cond := func(expr string, value any) {
		args = append(args, value)
		sql += fmt.Sprintf(" AND "+expr, len(args))
	}
	if q.Owner != "" {
		cond("owner = $%d", q.Owner)
	}
	if q.Part != nil {
		cond("part = $%d", *q.Part)
	}
	if !q.Since.IsZero() {
		cond("ts >= $%d", q.Since.UnixNano())
	}
	sql += " ORDER BY seq"
	if q.Descending {
		sql += " DESC"
	}
	if q.Limit > 0 {
		sql += fmt.Sprintf(" LIMIT %d", q.Limit)
	}
	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return fmt.Errorf("records: read %s: %w", q.Kind, err)
	}
	defer rows.Close()
	for rows.Next() {
		var r Row
		if err := rows.Scan(&r.Owner, &r.Part, &r.Seq, &r.Data); err != nil {
			return fmt.Errorf("records: read %s: %w", q.Kind, err)
		}
		if !yield(r) {
			return nil
		}
	}
	return rows.Err()
}

// First returns the first row q selects.
func (s *Store) First(ctx context.Context, q Query) (row Row, found bool, err error) {
	q.Limit = 1
	err = s.Scan(ctx, q, func(r Row) bool {
		row, found = r, true
		return false
	})
	return row, found, err
}

// Parts returns the distinct parts of an owner, sorted.
func (s *Store) Parts(ctx context.Context, kind, owner string) ([]string, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT DISTINCT part FROM jc_records WHERE kind = $1 AND owner = $2 ORDER BY part`, kind, owner)
	if err != nil {
		return nil, fmt.Errorf("records: list %s: %w", kind, err)
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func (s *Store) exec(ctx context.Context, sql string, args ...any) error {
	if _, err := s.pool.Exec(ctx, sql, args...); err != nil {
		return fmt.Errorf("records: %w", err)
	}
	return nil
}

// Delete removes every row of an owner.
func (s *Store) Delete(ctx context.Context, kind, owner string) error {
	return s.exec(ctx, `DELETE FROM jc_records WHERE kind = $1 AND owner = $2`, kind, owner)
}

// DeletePart removes every row of one part.
func (s *Store) DeletePart(ctx context.Context, kind, owner, part string) error {
	return s.exec(ctx, `DELETE FROM jc_records WHERE kind = $1 AND owner = $2 AND part = $3`, kind, owner, part)
}

// KeepNewest removes all but the n newest rows of a part.
func (s *Store) KeepNewest(ctx context.Context, kind, owner, part string, n int) error {
	return s.exec(ctx, `
		DELETE FROM jc_records WHERE kind = $1 AND owner = $2 AND part = $3 AND seq <= (
			SELECT seq FROM jc_records WHERE kind = $1 AND owner = $2 AND part = $3
			ORDER BY seq DESC OFFSET $4 LIMIT 1)`, kind, owner, part, n)
}

// DropBefore removes the oldest rows of a part, up to the first one written at
// or after t.
func (s *Store) DropBefore(ctx context.Context, kind, owner, part string, t time.Time) error {
	return s.exec(ctx, `
		DELETE FROM jc_records WHERE kind = $1 AND owner = $2 AND part = $3 AND seq < (
			SELECT seq FROM jc_records WHERE kind = $1 AND owner = $2 AND part = $3 AND ts >= $4
			ORDER BY seq LIMIT 1)`, kind, owner, part, t.UnixNano())
}

// Clear removes every row of the given kinds.
func (s *Store) Clear(ctx context.Context, kinds ...string) error {
	return s.exec(ctx, `DELETE FROM jc_records WHERE kind = ANY($1)`, kinds)
}

// IsEmpty implements snapshottypes.Snapshotter.
func (s *Store) IsEmpty(ctx context.Context) (bool, error) {
	var exists bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM jc_records)`).Scan(&exists)
	return !exists, err
}

// Snapshot implements snapshottypes.Snapshotter. Export copies the table
// instead, so this only reports that the store has no document.
func (s *Store) Snapshot(_ context.Context, w io.Writer) error {
	return json.NewEncoder(w).Encode(struct{}{})
}

// Restore implements snapshottypes.Snapshotter. Import fills the table instead.
func (s *Store) Restore(context.Context, io.Reader) error { return nil }

// Reset implements admin.Resetter.
func (s *Store) Reset(ctx context.Context) { s.reset(ctx, `DELETE FROM jc_records`) }

// ResetAccount implements admin.ScopedResetter.
func (s *Store) ResetAccount(account string) {
	s.reset(context.Background(), `DELETE FROM jc_records WHERE starts_with(owner, $1)`, account+"/")
}

// ResetScope implements admin.ScopedResetter. Data with no region stays, as the
// definitions that refer to it do (ECR repositories), except metrics, which are
// not kept apart by region.
func (s *Store) ResetScope(account, region string) {
	s.reset(context.Background(),
		`DELETE FROM jc_records WHERE starts_with(owner, $1) OR (kind = $2 AND starts_with(owner, $3))`,
		Owner(account, region, ""), MetricKind, Owner(account, "", ""))
}

func (s *Store) reset(ctx context.Context, sql string, args ...any) {
	if err := s.exec(ctx, sql, args...); err != nil {
		slog.Error("records: reset", "err", err)
	}
}
