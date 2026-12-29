package s3

import (
	"github.com/jackc/pgx/v5/pgxpool"

	"jaiscloud/internal/persistence/pgtables"
)

// SnapshotPool returns the pool holding the tables of SnapshotSchema.
func (s *PostgresS3ObjectMetaStore) SnapshotPool() *pgxpool.Pool { return s.pool }

// SnapshotSchema lists the tables exported and restored for this store.
func (s *PostgresS3ObjectMetaStore) SnapshotSchema() pgtables.Schema {
	return pgtables.Schema{
		Tables: []pgtables.Table{
			{Name: "jc_s3_buckets"},
			{Name: "jc_s3_objects", Data: true},
			{Name: "jc_s3_object_versions", Data: true},
			{Name: "jc_s3_multipart_uploads", Data: true},
			{Name: "jc_s3_multipart_parts", Data: true},
		},
	}
}
