package stepfunctions

import (
	"bytes"
	"context"
	"sync"
	"time"

	sfnstore "jaiscloud/internal/aws/store/stepfunctions"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

// rtSFNState is the ResourceStore entry type. The "sfn_" prefix lets the
// existing stepfunctions service resetter (purge "sfn_") remove it.
const rtSFNState = "sfn_state"

// sfnPersistDebounce coalesces bursts of store mutations (especially the
// per-event history appends made by a running execution) into one snapshot
// write. It is also the minimum interval between two writes.
const sfnPersistDebounce = 100 * time.Millisecond

// sfnPersistence owns the durable snapshot of the (global) Step Functions
// store. The store keeps every account and region in one snapshot, so one blob
// is written per account under the global region, matching the Logs and ECR
// providers.
type sfnPersistence struct {
	store     *sfnstore.MemoryStepFunctionsStore
	resources store.ResourceStore

	// loadMu guards loaded and account. account is the account the snapshot is
	// read from and written to; it is fixed on the first Step Functions request
	// (the store itself is not account-scoped).
	loadMu  sync.Mutex
	loaded  bool
	account string

	// mu guards the debounced writer state. The writer goroutine is tracked by
	// wg so Reset and Flush can wait for an in-flight snapshot.
	mu        sync.Mutex
	dirty     bool
	scheduled bool
	closed    bool
	wg        sync.WaitGroup
}

// WithResourceStore makes the provider durable through a ResourceStore. It is
// attached in every mode: Step Functions has no external blob plane (unlike
// ECR full mode), so the whole store snapshot is the source of truth.
func (p *Provider) WithResourceStore(resources store.ResourceStore) *Provider {
	if resources == nil {
		return p
	}
	p.persist = &sfnPersistence{store: p.store, resources: resources}
	p.store.SetMutationHook(p.persist.markDirty)
	return p
}

// ensureLoaded restores the persisted snapshot on the first request. An admin
// import restores the store directly; a non-empty store wins over a staler
// ResourceStore blob.
func (p *Provider) ensureLoaded(ctx context.Context, nr *model.NormalizedRequest) {
	ps := p.persist
	if ps == nil {
		return
	}
	ps.loadMu.Lock()
	defer ps.loadMu.Unlock()
	if ps.account == "" {
		ps.account = nr.AccountID
	}
	if ps.loaded {
		return
	}
	ps.loaded = true
	if empty, err := ps.store.IsEmpty(ctx); err == nil && !empty {
		return
	}
	if ps.account == "" {
		return
	}
	e, err := ps.resources.Get(ctx, ps.account, store.GlobalRegion, rtSFNState, "state")
	if err != nil {
		return
	}
	_ = ps.store.Restore(ctx, bytes.NewReader(e.Data))
}

// markDirty records that the store changed and schedules one snapshot write
// after the debounce interval. It is called from the store mutation hook, which
// runs after the store lock is released.
func (ps *sfnPersistence) markDirty() {
	ps.mu.Lock()
	if ps.closed {
		ps.mu.Unlock()
		return
	}
	ps.dirty = true
	if ps.scheduled {
		ps.mu.Unlock()
		return
	}
	ps.scheduled = true
	ps.wg.Add(1)
	ps.mu.Unlock()

	go func() {
		defer ps.wg.Done()
		for {
			time.Sleep(sfnPersistDebounce)
			ps.mu.Lock()
			if !ps.dirty {
				ps.scheduled = false
				ps.mu.Unlock()
				return
			}
			ps.dirty = false
			ps.mu.Unlock()

			ps.loadMu.Lock()
			account := ps.account
			ps.loadMu.Unlock()
			ps.writeSnapshot(context.Background(), account)
		}
	}()
}

// writeSnapshot serialises the whole store (state machines with definitions,
// tags, versions and aliases; executions with status, input/output and full
// history; activities and tags) into one entry. Nothing is capped or dropped.
func (ps *sfnPersistence) writeSnapshot(ctx context.Context, account string) {
	if account == "" {
		return
	}
	var buf bytes.Buffer
	if err := ps.store.Snapshot(ctx, &buf); err != nil {
		return
	}
	_ = ps.resources.Upsert(ctx, account, store.GlobalRegion, store.ResourceEntry{
		Type: rtSFNState,
		ID:   "state",
		Data: buf.Bytes(),
	})
}

// Flush stops the debounced writer, waits for any in-flight snapshot, and
// writes the latest state synchronously. Call it during graceful shutdown after
// the execution engine has stopped.
func (p *Provider) Flush(ctx context.Context) {
	ps := p.persist
	if ps == nil {
		return
	}
	ps.mu.Lock()
	ps.closed = true
	ps.dirty = false
	ps.mu.Unlock()
	ps.wg.Wait()

	ps.loadMu.Lock()
	account := ps.account
	ps.loadMu.Unlock()
	ps.writeSnapshot(ctx, account)
}

// Reset wipes the in-memory store and the persisted blob. It stops the writer
// first so a snapshot taken before the reset cannot land after the delete.
func (p *Provider) Reset(ctx context.Context) {
	ps := p.persist
	if ps != nil {
		ps.mu.Lock()
		ps.closed = true
		ps.dirty = false
		ps.mu.Unlock()
		ps.wg.Wait()
	}

	p.store.Reset(ctx)

	if ps != nil {
		_ = ps.resources.DeleteByTypePrefix(ctx, rtSFNState)
		ps.loadMu.Lock()
		ps.loaded = false
		ps.loadMu.Unlock()
		ps.mu.Lock()
		ps.closed = false
		ps.mu.Unlock()
	}
}
