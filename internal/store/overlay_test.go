package store_test

import (
	"context"
	"testing"

	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOverlayWritesAndDeletesStayInOverlay(t *testing.T) {
	ctx := context.Background()
	base := store.NewMemoryResourceStore()
	require.NoError(t, base.Create(ctx, "acct", "region", store.ResourceEntry{Type: "thing", ID: "base", Data: []byte(`"base"`)}))
	require.NoError(t, base.Create(ctx, "acct", "region", store.ResourceEntry{Type: "thing", ID: "removed", Data: []byte(`"removed"`)}))

	overlay := store.NewOverlay(base)
	require.NoError(t, overlay.Create(ctx, "acct", "region", store.ResourceEntry{Type: "thing", ID: "new", Data: []byte(`"new"`)}))
	require.NoError(t, overlay.Update(ctx, "acct", "region", store.ResourceEntry{Type: "thing", ID: "base", Data: []byte(`"changed"`)}))
	require.NoError(t, overlay.Delete(ctx, "acct", "region", "thing", "removed"))
	require.NoError(t, overlay.Create(ctx, "acct", "region", store.ResourceEntry{Type: "thing", ID: "removed", Data: []byte(`"recreated"`)}))

	entries, err := overlay.List(ctx, "acct", "region", "thing", "")
	require.NoError(t, err)
	require.Len(t, entries, 3)
	assert.Equal(t, "base", entries[0].ID)
	assert.JSONEq(t, `"changed"`, string(entries[0].Data))
	assert.Equal(t, "new", entries[1].ID)
	assert.Equal(t, "removed", entries[2].ID)
	assert.JSONEq(t, `"recreated"`, string(entries[2].Data))

	baseEntries, err := base.List(ctx, "acct", "region", "thing", "")
	require.NoError(t, err)
	require.Len(t, baseEntries, 2)
	assert.JSONEq(t, `"base"`, string(baseEntries[0].Data))
	assert.Equal(t, "removed", baseEntries[1].ID)
}

func TestOverlayUpsertAtomicAndPurgeDoNotCommit(t *testing.T) {
	ctx := context.Background()
	base := store.NewMemoryResourceStore()
	require.NoError(t, base.Create(ctx, "acct", "region", store.ResourceEntry{Type: "thing", ID: "one", Data: []byte(`"one"`)}))

	overlay := store.NewOverlay(base)
	next, err := overlay.UpsertAtomic(ctx, "acct", "region", "thing", "one", func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
		require.True(t, exists)
		return store.ResourceEntry{Type: current.Type, ID: current.ID, Data: []byte(`"atomic"`)}, nil
	})
	require.NoError(t, err)
	assert.JSONEq(t, `"atomic"`, string(next.Data))

	require.NoError(t, overlay.Purge(ctx, "acct", "region", "thing"))
	entries, err := overlay.List(ctx, "acct", "region", "thing", "")
	require.NoError(t, err)
	assert.Empty(t, entries)

	got, err := base.Get(ctx, "acct", "region", "thing", "one")
	require.NoError(t, err)
	assert.JSONEq(t, `"one"`, string(got.Data))
}
