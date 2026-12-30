package monitoring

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
			{Name: "jc_monitoring_metric_descriptors"},
			{Name: "jc_monitoring_time_series", Data: true},
			{Name: "jc_monitoring_alert_policies"},
			{Name: "jc_monitoring_notification_channels"},
			{Name: "jc_monitoring_incidents", Data: true},
			{Name: "jc_monitoring_services"},
			{Name: "jc_monitoring_service_level_objectives"},
		},
	}
}
