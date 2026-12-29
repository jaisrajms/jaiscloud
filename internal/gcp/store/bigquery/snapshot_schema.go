package bigquery

import (
	"github.com/jackc/pgx/v5/pgxpool"

	"jaiscloud/internal/persistence/pgtables"
)

// SnapshotPool returns the pool holding the tables of SnapshotSchema.
func (s *PostgresStore) SnapshotPool() *pgxpool.Pool { return s.pool }

// SnapshotSchema lists the tables exported and restored for this store.
func (s *PostgresStore) SnapshotSchema() pgtables.Schema {
	return pgtables.Schema{
		Tables: []pgtables.Table{
			{Name: "jc_bq_datasets"},
			{Name: "jc_bq_tables"},
			{Name: "jc_bq_jobs", Data: true},
			{Name: "jc_bq_routines"},
			{Name: "jc_bq_row_access_policies"},
			{Name: "jc_bq_rows", Data: true},
		},
	}
}
