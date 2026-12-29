package dataproc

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
			{Name: "jc_dataproc_clusters"},
			{Name: "jc_dataproc_jobs", Data: true},
			{Name: "jc_dataproc_operations", Data: true},
			{Name: "jc_dataproc_workflow_templates"},
		},
	}
}
