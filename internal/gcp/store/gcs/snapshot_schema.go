package gcs

import (
	"github.com/jackc/pgx/v5/pgxpool"

	"jaiscloud/internal/persistence/pgtables"
)

// SnapshotPool returns the pool holding the tables of SnapshotSchema.
func (s *PostgresObjectStore) SnapshotPool() *pgxpool.Pool { return s.pool }

// SnapshotSchema lists the tables exported and restored for this store.
func (s *PostgresObjectStore) SnapshotSchema() pgtables.Schema {
	return pgtables.Schema{
		Tables: []pgtables.Table{
			{Name: "jc_gcs_buckets"},
			{Name: "jc_gcs_objects", Data: true},
			{Name: "jc_gcs_resumable_sessions", Data: true},
		},
	}
}
