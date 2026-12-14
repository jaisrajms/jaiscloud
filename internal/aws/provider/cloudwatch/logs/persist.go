package logs

import (
	"bytes"
	"context"

	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

const rtLogsState = "logs_state"

// ensureLoaded restores the persisted snapshot on the first request. The logs
// store is not account-scoped (a pre-existing limitation), so one snapshot is
// kept per account under the global region.
func (p *Provider) ensureLoaded(ctx context.Context, nr *model.NormalizedRequest) {
	if p.resources == nil {
		return
	}
	p.loadMu.Lock()
	defer p.loadMu.Unlock()
	if p.loaded {
		return
	}
	// An admin import restores the store directly; do not overwrite it with a
	// staler ResourceStore snapshot.
	if empty, err := p.store.IsEmpty(ctx); err == nil && !empty {
		p.loaded = true
		return
	}
	p.loaded = true
	e, err := p.resources.Get(ctx, nr.AccountID, store.GlobalRegion, rtLogsState, "state")
	if err != nil {
		return
	}
	_ = p.store.Restore(ctx, bytes.NewReader(e.Data))
}

// persist writes the current in-memory snapshot through the ResourceStore.
func (p *Provider) persist(ctx context.Context, nr *model.NormalizedRequest) {
	if p.resources == nil {
		return
	}
	var buf bytes.Buffer
	if err := p.store.Snapshot(ctx, &buf); err != nil {
		return
	}
	_ = p.resources.Upsert(ctx, nr.AccountID, store.GlobalRegion, store.ResourceEntry{
		Type: rtLogsState,
		ID:   "state",
		Data: buf.Bytes(),
	})
}
