package pubsub

import (
	"github.com/jackc/pgx/v5/pgxpool"

	"jaiscloud/internal/persistence/pgtables"
)

// SnapshotPool returns the pool holding the tables of SnapshotSchema.
func (s *PostgresMessages) SnapshotPool() *pgxpool.Pool { return s.pool }

// SnapshotSchema lists the tables exported and restored for this store.
func (s *PostgresMessages) SnapshotSchema() pgtables.Schema {
	return pgtables.Schema{
		Tables: []pgtables.Table{
			{Name: "jc_pubsub_messages", Data: true},
		},
		Sequences: []string{"jc_pubsub_msg_seq"},
	}
}
