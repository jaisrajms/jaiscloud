package workflows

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
			{Name: "jc_workflows"},
			{Name: "jc_workflow_revisions"},
			{Name: "jc_workflow_executions", Data: true},
			{Name: "jc_workflow_operations", Data: true},
		},
	}
}
