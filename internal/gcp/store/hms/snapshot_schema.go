package hms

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
			{Name: "jc_hms_databases"},
			{Name: "jc_hms_tables"},
			{Name: "jc_hms_partitions"},
		},
	}
}

// SnapshotPool returns the pool holding the tables of SnapshotSchema.
func (c *PostgresCatalogs) SnapshotPool() *pgxpool.Pool { return c.pool }

// SnapshotSchema lists the tables exported and restored for this store.
func (c *PostgresCatalogs) SnapshotSchema() pgtables.Schema {
	return pgtables.Schema{
		Tables: []pgtables.Table{
			{Name: "jc_hms_databases"},
			{Name: "jc_hms_tables"},
			{Name: "jc_hms_partitions"},
		},
	}
}
