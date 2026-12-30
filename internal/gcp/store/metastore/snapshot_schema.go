package metastore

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
			{Name: "jc_metastore_services"},
			{Name: "jc_metastore_backups"},
			{Name: "jc_metastore_metadata_imports"},
			{Name: "jc_metastore_federations"},
			{Name: "jc_metastore_operations", Data: true},
		},
	}
}
