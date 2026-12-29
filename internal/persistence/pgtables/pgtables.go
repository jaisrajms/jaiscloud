// Package pgtables streams PostgreSQL tables into and out of snapshot archives.
//
// Rows travel as one JSON object per line with every column rendered as text,
// so each value round-trips exactly: a stored JSON null stays distinct from SQL
// NULL, bytea (ciphertext, wrapped keys) keeps every byte, and numerics and
// timestamps keep full precision. PostgreSQL does all encoding and decoding;
// the emulator only relays bytes, so memory use does not depend on table size.
package pgtables

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
)

// Table is one table belonging to a store.
type Table struct {
	Name string
	// Merge keeps rows already present and upserts on the primary key instead
	// of replacing the table's contents.
	Merge bool
	// Data marks contents (messages, items, objects) rather than definitions. A
	// resources-only export writes the table without rows.
	Data bool
}

// Dynamic describes tables a store creates at runtime.
// Runtime tables hold only data (see Table.Data).
type Dynamic struct {
	// Match reports whether name is one of the store's runtime tables. Names
	// coming from an archive are checked with it before any DDL runs.
	Match func(name string) bool
	// List returns the runtime tables that currently exist.
	List func(ctx context.Context, tx pgx.Tx) ([]string, error)
	// Create creates the named table if it does not exist.
	Create func(ctx context.Context, tx pgx.Tx, name string) error
}

// Schema lists everything a store contributes to a snapshot.
type Schema struct {
	// Tables in insert order: referenced tables come before referencing ones.
	Tables []Table
	// Sequences that are not owned by a serial column.
	Sequences []string
	Dynamic   *Dynamic
}

// Lookup returns the table spec for name.
func (s Schema) Lookup(name string) (Table, bool) {
	for _, t := range s.Tables {
		if t.Name == name {
			return t, true
		}
	}
	if s.Dynamic != nil && s.Dynamic.Match(name) {
		return Table{Name: name}, true
	}
	return Table{}, false
}

// Column describes one writable column.
type Column struct {
	Name     string
	Type     string
	Identity bool // GENERATED ALWAYS AS IDENTITY
	Sequence string
}

// copyOptions use control bytes that JSON always escapes, so PostgreSQL never
// needs to quote or re-escape a line.
const copyOptions = ` WITH (FORMAT csv, QUOTE E'\x01', DELIMITER E'\x02')`

// SessionSettings pins the text formats used on both sides of a transfer.
func SessionSettings(ctx context.Context, tx pgx.Tx) error {
	for _, stmt := range []string{
		`SET LOCAL DateStyle = 'ISO, YMD'`,
		`SET LOCAL TimeZone = 'UTC'`,
		`SET LOCAL IntervalStyle = 'postgres'`,
		`SET LOCAL bytea_output = 'hex'`,
		`SET LOCAL extra_float_digits = 3`,
	} {
		if _, err := tx.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("pgtables: %s: %w", stmt, err)
		}
	}
	return nil
}

func quote(name string) string { return pgx.Identifier{name}.Sanitize() }

// Columns returns the writable columns of table, sorted by name.
func Columns(ctx context.Context, tx pgx.Tx, table string) ([]Column, error) {
	rows, err := tx.Query(ctx, `
		SELECT a.attname, format_type(a.atttypid, a.atttypmod), a.attidentity = 'a',
		       COALESCE(pg_get_serial_sequence($1, a.attname), '')
		FROM pg_attribute a
		WHERE a.attrelid = to_regclass($1) AND a.attnum > 0
		  AND NOT a.attisdropped AND a.attgenerated = ''
		ORDER BY a.attname`, quote(table))
	if err != nil {
		return nil, fmt.Errorf("pgtables: columns of %s: %w", table, err)
	}
	cols, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Column, error) {
		var c Column
		err := row.Scan(&c.Name, &c.Type, &c.Identity, &c.Sequence)
		return c, err
	})
	if err != nil {
		return nil, fmt.Errorf("pgtables: columns of %s: %w", table, err)
	}
	if len(cols) == 0 {
		return nil, fmt.Errorf("pgtables: table %s does not exist", table)
	}
	return cols, nil
}

// Names returns the column names.
func Names(cols []Column) []string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = c.Name
	}
	return out
}

// chunker collects COPY output and emits it in chunks that end on a row.
type chunker struct {
	buf   []byte
	limit int
	rows  int64
	emit  func([]byte) error
}

// Write receives one CopyData message, which carries at most one row.
func (c *chunker) Write(p []byte) (int, error) {
	c.buf = append(c.buf, p...)
	if len(p) > 0 && p[len(p)-1] == '\n' {
		c.rows++
		if len(c.buf) >= c.limit {
			if err := c.flush(); err != nil {
				return 0, err
			}
		}
	}
	return len(p), nil
}

func (c *chunker) flush() error {
	if len(c.buf) == 0 {
		return nil
	}
	err := c.emit(c.buf)
	c.buf = c.buf[:0]
	return err
}

// Export streams table as NDJSON chunks of roughly chunkBytes and returns the
// row count.
func Export(ctx context.Context, tx pgx.Tx, table string, cols []Column, chunkBytes int, emit func([]byte) error) (int64, error) {
	exprs := make([]string, len(cols))
	for i, c := range cols {
		exprs[i] = quote(c.Name) + "::text AS " + quote(c.Name)
	}
	query := "COPY (SELECT row_to_json(r) FROM (SELECT " + strings.Join(exprs, ", ") +
		" FROM " + quote(table) + ") r) TO STDOUT" + copyOptions
	c := &chunker{limit: chunkBytes, emit: emit}
	if _, err := tx.Conn().PgConn().CopyTo(ctx, c, query); err != nil {
		return 0, fmt.Errorf("pgtables: export %s: %w", table, err)
	}
	if err := c.flush(); err != nil {
		return 0, err
	}
	return c.rows, nil
}

// Stage holds uploaded rows in a temporary table until the whole archive has
// been verified. Nothing here touches or locks a live table.
type Stage struct {
	current int
}

// NewStage creates the staging table inside tx.
func NewStage(ctx context.Context, tx pgx.Tx) (*Stage, error) {
	_, err := tx.Exec(ctx, `CREATE TEMP TABLE jc_stage (t int NOT NULL DEFAULT 0, doc json NOT NULL) ON COMMIT DROP`)
	if err != nil {
		return nil, fmt.Errorf("pgtables: create stage: %w", err)
	}
	return &Stage{}, nil
}

// Load appends one NDJSON chunk to the staged table identified by id.
func (s *Stage) Load(ctx context.Context, tx pgx.Tx, id int, r io.Reader) error {
	if id != s.current {
		if _, err := tx.Exec(ctx, fmt.Sprintf(`ALTER TABLE jc_stage ALTER COLUMN t SET DEFAULT %d`, id)); err != nil {
			return fmt.Errorf("pgtables: switch stage: %w", err)
		}
		s.current = id
	}
	if _, err := tx.Conn().PgConn().CopyFrom(ctx, r, "COPY jc_stage (doc) FROM STDIN"+copyOptions); err != nil {
		return fmt.Errorf("pgtables: load rows: %w", err)
	}
	return nil
}

// Index makes per-table reads of the stage cheap once loading is done.
func (s *Stage) Index(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, `CREATE INDEX ON jc_stage (t)`); err != nil {
		return fmt.Errorf("pgtables: index stage: %w", err)
	}
	return nil
}

func literal(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

func cast(c Column) string { return "(doc ->> " + literal(c.Name) + ")::" + c.Type }

func casts(cols []Column) string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = cast(c)
	}
	return strings.Join(out, ", ")
}

// Check loads the staged rows of id into an empty copy of table, so that types,
// NOT NULL, CHECK and uniqueness are verified without locking or changing the
// live rows.
func (s *Stage) Check(ctx context.Context, tx pgx.Tx, id int, table string, cols []Column) error {
	clone := fmt.Sprintf("jc_check_%d", id)
	if _, err := tx.Exec(ctx, "CREATE TEMP TABLE "+clone+" (LIKE "+quote(table)+" INCLUDING ALL) ON COMMIT DROP"); err != nil {
		return fmt.Errorf("pgtables: check %s: %w", table, err)
	}
	if _, err := tx.Exec(ctx, insertStaged(clone, cols), id); err != nil {
		return fmt.Errorf("pgtables: invalid row data: %w", err)
	}
	return nil
}

func insertStaged(table string, cols []Column) string {
	names := make([]string, len(cols))
	overriding := ""
	for i, c := range cols {
		names[i] = quote(c.Name)
		if c.Identity {
			overriding = " OVERRIDING SYSTEM VALUE"
		}
	}
	return "INSERT INTO " + quote(table) + " (" + strings.Join(names, ", ") + ")" + overriding +
		" SELECT " + casts(cols) + " FROM jc_stage WHERE t = $1"
}

// Apply moves the staged rows of id into table.
func (s *Stage) Apply(ctx context.Context, tx pgx.Tx, id int, table Table, cols []Column) error {
	query := insertStaged(table.Name, cols)
	if table.Merge {
		conflict, err := onConflict(ctx, tx, table.Name, cols)
		if err != nil {
			return err
		}
		query += conflict
	}
	if _, err := tx.Exec(ctx, query, id); err != nil {
		return fmt.Errorf("pgtables: restore %s: %w", table.Name, err)
	}
	// Keep serial columns ahead of the restored values.
	for _, c := range cols {
		if c.Sequence == "" {
			continue
		}
		q := "SELECT setval($1::regclass, GREATEST((SELECT COALESCE(max(" + quote(c.Name) + "), 1) FROM " +
			quote(table.Name) + "), (SELECT last_value FROM " + c.Sequence + ")))"
		if _, err := tx.Exec(ctx, q, c.Sequence); err != nil {
			return fmt.Errorf("pgtables: advance sequence %s: %w", c.Sequence, err)
		}
	}
	return nil
}

// CopyBack inserts every row of from, a copy of table, into table.
func CopyBack(ctx context.Context, tx pgx.Tx, table, from string) error {
	cols, err := Columns(ctx, tx, table)
	if err != nil {
		return err
	}
	overriding := ""
	for _, c := range cols {
		if c.Identity {
			overriding = " OVERRIDING SYSTEM VALUE"
		}
	}
	list := make([]string, len(cols))
	for i, c := range cols {
		list[i] = quote(c.Name)
	}
	names := strings.Join(list, ", ")
	query := "INSERT INTO " + quote(table) + " (" + names + ")" + overriding + " SELECT " + names + " FROM " + quote(from)
	if _, err := tx.Exec(ctx, query); err != nil {
		return fmt.Errorf("pgtables: put back %s: %w", table, err)
	}
	return nil
}

func onConflict(ctx context.Context, tx pgx.Tx, table string, cols []Column) (string, error) {
	rows, err := tx.Query(ctx, `
		SELECT a.attname FROM pg_index i
		JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
		WHERE i.indrelid = to_regclass($1) AND i.indisprimary`, quote(table))
	if err != nil {
		return "", fmt.Errorf("pgtables: primary key of %s: %w", table, err)
	}
	pk, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return "", fmt.Errorf("pgtables: primary key of %s: %w", table, err)
	}
	if len(pk) == 0 {
		return "", fmt.Errorf("pgtables: table %s has no primary key", table)
	}
	sort.Strings(pk)
	key := map[string]bool{}
	quoted := make([]string, len(pk))
	for i, c := range pk {
		key[c] = true
		quoted[i] = quote(c)
	}
	var sets []string
	for _, c := range cols {
		if !key[c.Name] {
			sets = append(sets, quote(c.Name)+" = EXCLUDED."+quote(c.Name))
		}
	}
	if len(sets) == 0 {
		return " ON CONFLICT (" + strings.Join(quoted, ", ") + ") DO NOTHING", nil
	}
	return " ON CONFLICT (" + strings.Join(quoted, ", ") + ") DO UPDATE SET " + strings.Join(sets, ", "), nil
}

// Clear deletes every row of table.
func Clear(ctx context.Context, tx pgx.Tx, table string) error {
	if _, err := tx.Exec(ctx, "DELETE FROM "+quote(table)); err != nil {
		return fmt.Errorf("pgtables: clear %s: %w", table, err)
	}
	return nil
}

// Drop removes a runtime table.
func Drop(ctx context.Context, tx pgx.Tx, table string) error {
	if _, err := tx.Exec(ctx, "DROP TABLE IF EXISTS "+quote(table)); err != nil {
		return fmt.Errorf("pgtables: drop %s: %w", table, err)
	}
	return nil
}

// Identifier quotes a plain name for use as SQL text.
func Identifier(name string) string { return quote(name) }

// SequenceValue reads the current position of a sequence. seq is SQL identifier
// text: a serial Column.Sequence, or Identifier(name).
func SequenceValue(ctx context.Context, tx pgx.Tx, seq string) (int64, error) {
	var v int64
	if err := tx.QueryRow(ctx, "SELECT last_value FROM "+seq).Scan(&v); err != nil {
		return 0, fmt.Errorf("pgtables: sequence %s: %w", seq, err)
	}
	return v, nil
}

// AdvanceSequence moves a sequence forward to at least value. It never moves
// one backwards, so it is safe even if the surrounding transaction rolls back.
func AdvanceSequence(ctx context.Context, tx pgx.Tx, seq string, value int64) error {
	if value < 1 {
		return errors.New("pgtables: invalid sequence value")
	}
	q := "SELECT setval($1::regclass, GREATEST($2::bigint, (SELECT last_value FROM " + seq + ")))"
	if _, err := tx.Exec(ctx, q, seq, value); err != nil {
		return fmt.Errorf("pgtables: advance sequence %s: %w", seq, err)
	}
	return nil
}
