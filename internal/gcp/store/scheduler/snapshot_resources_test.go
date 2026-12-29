package scheduler

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Scheduler jobs are configuration, so a resources-only export keeps them.
func TestJobsAreNotData(t *testing.T) {
	tables := (&PostgresStore{}).SnapshotSchema().Tables
	require.NotEmpty(t, tables)
	for _, table := range tables {
		require.Falsef(t, table.Data, "%s", table.Name)
	}
}
