package stepfunctions

import (
	"bytes"
	"context"
	"errors"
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
// store. The store keeps every account and region in one snapshot, so the blob
// is replicated under each account that has used the provider (under the
// global region), matching the Logs and ECR providers while keeping restarts
// independent of which account's request arrives first.
type sfnPersistence struct {
	store     *sfnstore.MemoryStepFunctionsStore
	resources store.ResourceStore

	// loadMu guards loaded and accounts. loaded is set only after the snapshot
	// has been successfully restored (or the store is already non-empty).
	// accounts records every account scope observed so writes replicate the
	// snapshot for each of them.
	loadMu   sync.Mutex
	loaded   bool
	accounts map[string]struct{}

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
	p.persist = &sfnPersistence{
		store:     p.store,
		resources: resources,
		accounts:  map[string]struct{}{},
	}
	p.store.SetMutationHook(p.persist.markDirty)
	return p
}

// ensureLoaded restores the persisted snapshot on the first request. An admin
// import restores the store directly; a non-empty store wins over a staler
// ResourceStore blob.
func (p *Provider) ensureLoaded(ctx context.Context, nr *model.NormalizedRequest) {
	_ = p.ensureLoadedForAccount(ctx, nr.AccountID)
}

// ensureLoadedForAccount restores the persisted snapshot for account before a
// lookup that has no NormalizedRequest (for example authorization tag
// resolution). Store/restore errors are returned so callers can fail closed,
// and loaded is only set after a successful restore so a retry still fails
// closed after an earlier error. A missing snapshot for one account does not
// mark the store loaded, so a later account's first lookup can still load it.
func (p *Provider) ensureLoadedForAccount(ctx context.Context, account string) error {
	ps := p.persist
	if ps == nil {
		return nil
	}
	ps.loadMu.Lock()
	defer ps.loadMu.Unlock()
	if account != "" {
		if ps.accounts == nil {
			ps.accounts = map[string]struct{}{}
		}
		ps.accounts[account] = struct{}{}
	}
	if ps.loaded {
		return nil
	}
	empty, err := ps.store.IsEmpty(ctx)
	if err != nil {
		return err
	}
	if !empty {
		ps.loaded = true
		return nil
	}
	if account == "" {
		return nil
	}
	e, err := ps.resources.Get(ctx, account, store.GlobalRegion, rtSFNState, "state")
	if errors.Is(err, store.ErrNotFound) {
		// The snapshot may have been written under another account (legacy
		// single-blob state or a different first request); fall back to the
		// cross-scope listing so any account can load the global store state.
		entries, lerr := ps.resources.List(ctx, "", "", rtSFNState, "state")
		if lerr != nil {
			return lerr
		}
		if len(entries) == 0 {
			return nil
		}
		e = entries[0]
		for _, candidate := range entries[1:] {
			if candidate.UpdatedAt.After(e.UpdatedAt) {
				e = candidate
			}
		}
	} else if err != nil {
		return err
	}
	if err := ps.store.Restore(ctx, bytes.NewReader(e.Data)); err != nil {
		return err
	}
	ps.loaded = true
	return nil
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

			ps.writeSnapshot(context.Background())
		}
	}()
}

// writeSnapshot serialises the whole store (state machines with definitions,
// tags, versions and aliases; executions with status, input/output and full
// history; activities and tags) into one entry replicated under every observed
// account scope. Nothing is capped or dropped.
func (ps *sfnPersistence) writeSnapshot(ctx context.Context) {
	ps.loadMu.Lock()
	accounts := make([]string, 0, len(ps.accounts))
	for account := range ps.accounts {
		if account != "" {
			accounts = append(accounts, account)
		}
	}
	ps.loadMu.Unlock()
	if len(accounts) == 0 {
		return
	}
	var buf bytes.Buffer
	if err := ps.store.Snapshot(ctx, &buf); err != nil {
		return
	}
	for _, account := range accounts {
		_ = ps.resources.Upsert(ctx, account, store.GlobalRegion, store.ResourceEntry{
			Type: rtSFNState,
			ID:   "state",
			Data: buf.Bytes(),
		})
	}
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
	ps.writeSnapshot(ctx)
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
		ps.accounts = map[string]struct{}{}
		ps.loadMu.Unlock()
		ps.mu.Lock()
		ps.closed = false
		ps.mu.Unlock()
	}
}

// Name identifies the post-restore hook.
func (p *Provider) Name() string { return "stepfunctions" }

// OnRestore makes the next request read the imported state: the store's own
// document is empty if the source had not loaded it when it was exported.
func (p *Provider) OnRestore(context.Context) error {
	if ps := p.persist; ps != nil {
		ps.loadMu.Lock()
		defer ps.loadMu.Unlock()
		ps.loaded = false
	}
	return nil
}
