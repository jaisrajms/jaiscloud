package tasks

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"jaiscloud/internal/persistence/prune"
)

func TestResourcesOnlySnapshotKeepsQueuesNotTasks(t *testing.T) {
	ctx := context.Background()
	src := NewMemoryStore()
	require.NoError(t, src.CreateQueue(ctx, "p", "l", Queue{Name: "q"}))
	require.NoError(t, src.CreateTask(ctx, "p", "l", "q", Task{Name: "t", Target: TargetHTTP, HTTP: &HttpRequest{URL: "http://x"}}))
	var full bytes.Buffer
	require.NoError(t, src.Snapshot(ctx, &full))
	doc, err := prune.Empty(full.Bytes(), src.SnapshotDataPaths()...)
	require.NoError(t, err)

	dst := NewMemoryStore()
	require.NoError(t, dst.Restore(ctx, bytes.NewReader(doc)))
	_, err = dst.GetQueue(ctx, "p", "l", "q")
	require.NoError(t, err)
	_, err = dst.GetTask(ctx, "p", "l", "q", "t")
	require.ErrorIs(t, err, ErrNoSuchTask)

	// The Postgres schema draws the same line.
	for _, table := range (&PostgresStore{}).SnapshotSchema().Tables {
		require.Equalf(t, table.Name == "jc_tasks_tasks", table.Data, "%s", table.Name)
	}
}
