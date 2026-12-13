package rds

import "strings"

// postgresStaticParameters is the subset of RDS for PostgreSQL (and Aurora
// PostgreSQL) parameters whose ApplyType is "static". The list is taken from
// the RDS parameter tables; unknown parameters default to "dynamic".
var postgresStaticParameters = map[string]bool{
	"autovacuum_freeze_max_age":              true,
	"autovacuum_max_workers":                 true,
	"logging_collector":                      true,
	"max_connections":                        true,
	"max_files_per_process":                  true,
	"max_locks_per_transaction":              true,
	"max_pred_locks_per_transaction":         true,
	"max_prepared_transactions":              true,
	"rds.local_volume_spill_enabled":         true,
	"rds.rds_superuser_reserved_connections": true,
	"rds.restrict_password_commands":         true,
	"shared_buffers":                         true,
	"shared_preload_libraries":               true,
	"track_activity_query_size":              true,
	"wal_buffers":                            true,
}

// applyTypeFor returns the AWS ApplyType for a parameter in the given
// parameter-group family. Only PostgreSQL is catalogued; other engines default
// to dynamic.
func applyTypeFor(family, name string) string {
	lower := strings.ToLower(family)
	if strings.HasPrefix(lower, "postgres") || strings.HasPrefix(lower, "aurora-postgresql") {
		if postgresStaticParameters[name] {
			return "static"
		}
	}
	return "dynamic"
}
