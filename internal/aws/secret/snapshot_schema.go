package secret

import (
	"github.com/jackc/pgx/v5/pgxpool"

	"jaiscloud/internal/persistence/pgtables"
)

// SnapshotPool returns the pool holding the tables of SnapshotSchema.
func (s *PostgresSecretStore) SnapshotPool() *pgxpool.Pool { return s.pool }

// SnapshotSchema lists the tables exported and restored for this store.
func (s *PostgresSecretStore) SnapshotSchema() pgtables.Schema {
	return pgtables.Schema{
		Tables: []pgtables.Table{
			{Name: "jc_sm_secrets"},
			{Name: "jc_sm_versions"},
		},
	}
}
