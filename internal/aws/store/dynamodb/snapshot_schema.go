package dynamodb

import (
	"context"
	"fmt"
	"regexp"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"jaiscloud/internal/persistence/pgtables"
)

// indexTableName matches the per-table GSI and LSI tables (see pgSuffix).
var indexTableName = regexp.MustCompile(`^jc_dt_([0-9a-f]{12})_(gsi|lsi)$`)

// SnapshotPool returns the pool holding the tables of SnapshotSchema.
func (s *PostgresDynamoDBItemStore) SnapshotPool() *pgxpool.Pool { return s.pool }

// SnapshotSchema lists the tables exported and restored for this store.
func (s *PostgresDynamoDBItemStore) SnapshotSchema() pgtables.Schema {
	return pgtables.Schema{
		Tables: []pgtables.Table{{Name: "jc_dynamodb_items", Data: true}},
		Dynamic: &pgtables.Dynamic{
			Match:  indexTableName.MatchString,
			List:   listIndexTables,
			Create: createIndexTable,
		},
	}
}

func listIndexTables(ctx context.Context, tx pgx.Tx) ([]string, error) {
	rows, err := tx.Query(ctx, `
		SELECT tablename FROM pg_tables
		WHERE schemaname = current_schema() AND tablename LIKE 'jc\_dt\_%'
		ORDER BY tablename`)
	if err != nil {
		return nil, fmt.Errorf("dynamodb: list index tables: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func createIndexTable(ctx context.Context, tx pgx.Tx, name string) error {
	m := indexTableName.FindStringSubmatch(name)
	if m == nil {
		return fmt.Errorf("dynamodb: invalid index table name %q", name)
	}
	if _, err := tx.Exec(ctx, indexTableDDL(m[1])); err != nil {
		return fmt.Errorf("dynamodb: create index table %s: %w", name, err)
	}
	return nil
}
