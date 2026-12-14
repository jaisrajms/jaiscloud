package rds_test

import (
	"testing"

	"jaiscloud/internal/aws/provider/rds"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestDBClusterCloudwatchLogsCanBeDisabled pins AC7 on ModifyDBCluster: a cluster
// must be able to drop a log type it previously enabled, and to add a new one.
func TestDBClusterCloudwatchLogsCanBeDisabled(t *testing.T) {
	p := rds.New(store.NewMemoryResourceStore())
	routes := p.Routes()

	callRDS(t, routes, "CreateDBCluster", map[string]any{
		"DBClusterIdentifier":                  "logs-cluster",
		"Engine":                               "aurora-postgresql",
		"EnableCloudwatchLogsExports.member.1": "error",
		"EnableCloudwatchLogsExports.member.2": "slowquery",
		"EnableCloudwatchLogsExports.member.3": "postgresql",
	})

	read := func() []string {
		out := callRDS(t, routes, "DescribeDBClusters", map[string]any{
			"DBClusterIdentifier": "logs-cluster",
		})
		cluster := out["DBClusters"].([]map[string]any)[0]
		switch raw := cluster["EnabledCloudwatchLogsExports"].(type) {
		case []string:
			return raw
		case []any:
			logs := make([]string, 0, len(raw))
			for _, v := range raw {
				logs = append(logs, v.(string))
			}
			return logs
		}
		return nil
	}

	require.Equal(t, []string{"error", "slowquery", "postgresql"}, read())

	// DisableLogTypes removes exactly the named types and keeps the rest.
	callRDS(t, routes, "ModifyDBCluster", map[string]any{
		"DBClusterIdentifier": "logs-cluster",
		"CloudwatchLogsExportConfiguration.DisableLogTypes.member.1": "slowquery",
	})
	assert.Equal(t, []string{"error", "postgresql"}, read())

	// EnableLogTypes adds one back.
	callRDS(t, routes, "ModifyDBCluster", map[string]any{
		"DBClusterIdentifier": "logs-cluster",
		"CloudwatchLogsExportConfiguration.EnableLogTypes.member.1": "audit",
	})
	assert.Equal(t, []string{"audit"}, read(), "EnableLogTypes replaces the enabled set, as RDS does")

	// Disabling every remaining type leaves the list empty, not stale.
	callRDS(t, routes, "ModifyDBCluster", map[string]any{
		"DBClusterIdentifier": "logs-cluster",
		"CloudwatchLogsExportConfiguration.DisableLogTypes.member.1": "audit",
	})
	assert.Empty(t, read())
}
