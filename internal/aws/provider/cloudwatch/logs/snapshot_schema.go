package logs

import (
	"github.com/jackc/pgx/v5/pgxpool"

	"jaiscloud/internal/persistence/pgtables"
)

// SnapshotPool returns the pool holding the tables of SnapshotSchema.
func (s *PostgresEventStore) SnapshotPool() *pgxpool.Pool { return s.pool }

// SnapshotSchema lists the tables exported and restored for this store.
func (s *PostgresEventStore) SnapshotSchema() pgtables.Schema {
	return pgtables.Schema{Tables: []pgtables.Table{{Name: "jc_log_events", Data: true}}}
}
