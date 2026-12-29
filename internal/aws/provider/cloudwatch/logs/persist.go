package logs

import (
	"bytes"
	"context"
	"log/slog"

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
	if err := p.store.Restore(ctx, bytes.NewReader(e.Data)); err != nil {
		slog.Error("logs: load state", "err", err)
		return
	}
	adopted, err := p.adoptEvents(ctx)
	if err != nil {
		// Keep the old document as it is and try again on the next request.
		slog.Error("logs: move events to their table", "err", err)
		p.store.Reset(ctx)
		p.loaded = false
		return
	}
	if adopted {
		p.persist(ctx, nr)
	}
}

// adoptEvents moves events found in a loaded state document to the database.
func (p *Provider) adoptEvents(ctx context.Context) (bool, error) {
	pg, ok := p.events.(*PostgresEventStore)
	if !ok {
		return false, nil
	}
	p.store.mu.Lock()
	defer p.store.mu.Unlock()
	adopted := false
	for group, streams := range p.store.events {
		for stream, ring := range streams {
			if ring.size == 0 {
				continue
			}
			if err := pg.adopt(ctx, group, stream, ring.Slice()); err != nil {
				return false, err
			}
			adopted = true
		}
	}
	clear(p.store.events)
	return adopted, nil
}

// persist writes the current in-memory snapshot through the ResourceStore.
func (p *Provider) persist(ctx context.Context, nr *model.NormalizedRequest) {
	if p.resources == nil {
		return
	}
	var buf bytes.Buffer
	// Events are not part of it: the database store has its own table, and in
	// memory the provider's snapshot already carries them.
	if err := p.store.snapshot(&buf, false); err != nil {
		return
	}
	_ = p.resources.Upsert(ctx, nr.AccountID, store.GlobalRegion, store.ResourceEntry{
		Type: rtLogsState,
		ID:   "state",
		Data: buf.Bytes(),
	})
}
