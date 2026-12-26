package stepfunctions

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	sfnstore "jaiscloud/internal/aws/store/stepfunctions"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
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
	// wg so Reset and Flush can wait for an in-flight snapshot. Atomic flags
	// keep the mutation hook free of receiver-assignment bypasses.
	mu        sync.Mutex
	dirty     atomic.Bool
	dirtyGen  atomic.Uint64
	scheduled atomic.Bool
	closed    atomic.Bool
	virtual   atomic.Bool
	writeMu   sync.Mutex
	wg        sync.WaitGroup
}

// SetVirtualMode toggles virtual snapshot persistence. In virtual mode the
// debounced wall-clock sleep goroutine is not used: the store hook only marks
// dirty state and the engine/provider explicitly flushes the snapshot through a
// tracked, bounded effect before returning/acknowledging, so snapshots are
// ordered ahead of slot quiescence and fail closed as incomplete on error.
func (ps *sfnPersistence) SetVirtualMode(on bool) {
	ps.virtual.Store(on)
}

// VirtualMode reports whether virtual snapshot flushing is active.
func (ps *sfnPersistence) VirtualMode() bool { return ps != nil && ps.virtual.Load() }

// HasDirty reports whether a snapshot write is pending.
func (ps *sfnPersistence) HasDirty() bool { return ps != nil && ps.dirty.Load() }

// WithResourceStore makes the provider durable through a ResourceStore. It is
// attached in every mode: Step Functions has no external blob plane (unlike
// ECR full mode), so the whole store snapshot is the source of truth.
func (p *Provider) WithResourceStore(resources store.ResourceStore) *Provider {
	if resources == nil {
		return p
	}
	p.vtMu.Lock()
	virtual := p.vt != nil
	p.vtMu.Unlock()
	_ = p.mutate(context.Background(), "stepfunctions.Provider.WithResourceStore", func() error {
		p.persist = &sfnPersistence{
			store:     p.store,
			resources: resources,
			accounts:  map[string]struct{}{},
		}
		p.persist.virtual.Store(virtual)
		return nil
	})
	if p.persist != nil {
		p.store.SetMutationHook(p.persist.markDirty)
	}
	if p.engine != nil {
		p.engine.SetPersistenceFlush(p.flushPersistenceTx)
	}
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

// markDirty records that the store changed. Default wall-clock mode keeps the
// historical debounced writer; virtual mode only marks dirty state (the
// snapshot write is performed by an explicit tracked/bounded flush owned by
// the provider/engine operation that mutated state).
func (ps *sfnPersistence) markDirty() {
	ps.mu.Lock()
	if ps.closed.Load() {
		ps.mu.Unlock()
		return
	}
	ps.dirty.Store(true)
	ps.dirtyGen.Add(1)
	if ps.virtual.Load() {
		ps.mu.Unlock()
		return
	}
	if ps.scheduled.Load() {
		ps.mu.Unlock()
		return
	}
	ps.scheduled.Store(true)
	ps.wg.Add(1)
	ps.mu.Unlock()

	go ps.runDebounceLoop()
}

// runDebounceLoop is the default wall-clock persistence debounce. It is not
// started in virtual mode; virtual persistence is flushed synchronously through
// the EffectBoundary.
func (ps *sfnPersistence) runDebounceLoop() {
	defer ps.wg.Done()
	for {
		// Default wall-clock debounce wait (real-time infrastructure).
		ctx, cancel := context.WithTimeout(context.Background(), sfnPersistDebounce)
		<-ctx.Done()
		cancel()
		ps.mu.Lock()
		if !ps.dirty.Load() {
			ps.scheduled.Store(false)
			ps.mu.Unlock()
			return
		}
		ps.dirty.Store(false)
		ps.mu.Unlock()

		_ = ps.writeSnapshot(context.Background())
	}
}

// writeSnapshot serialises the whole store (state machines with definitions,
// tags, versions and aliases; executions with status, input/output and full
// history; activities and tags) into one entry replicated under every observed
// account scope. Nothing is capped or dropped.
func (ps *sfnPersistence) writeSnapshot(ctx context.Context) error {
	ps.writeMu.Lock()
	defer ps.writeMu.Unlock()
	ps.loadMu.Lock()
	accounts := make([]string, 0, len(ps.accounts))
	for account := range ps.accounts {
		if account != "" {
			accounts = append(accounts, account)
		}
	}
	ps.loadMu.Unlock()
	if len(accounts) == 0 {
		return nil
	}
	var buf bytes.Buffer
	if err := ps.store.Snapshot(ctx, &buf); err != nil {
		return err
	}
	var errs []error
	for _, account := range accounts {
		if err := ps.resources.Upsert(ctx, account, store.GlobalRegion, store.ResourceEntry{
			Type: rtSFNState,
			ID:   "state",
			Data: buf.Bytes(),
		}); err != nil {
			errs = append(errs, fmt.Errorf("stepfunctions: persist snapshot for account %s: %w", account, err))
		}
	}
	return errors.Join(errs...)
}

// flushVirtual writes the pending snapshot in virtual mode and clears dirty
// only when no newer mutation occurred while the snapshot was in flight.
func (ps *sfnPersistence) flushVirtual(ctx context.Context) error {
	if ps == nil || !ps.virtual.Load() {
		return nil
	}
	if !ps.dirty.Load() {
		return nil
	}
	gen := ps.dirtyGen.Load()
	if err := ps.writeSnapshot(ctx); err != nil {
		return err
	}
	ps.mu.Lock()
	if ps.dirtyGen.Load() == gen {
		ps.dirty.Store(false)
	}
	ps.mu.Unlock()
	return nil
}

func (p *Provider) virtualAckTimeout() time.Duration {
	p.vtMu.Lock()
	vt := p.vt
	p.vtMu.Unlock()
	if vt != nil {
		lim := vt.EffectiveLimits().WithDefaults()
		if lim.AckTimeoutMS > 0 {
			return time.Duration(lim.AckTimeoutMS) * time.Millisecond
		}
	}
	return time.Duration((virtualtime.Limits{}).WithDefaults().AckTimeoutMS) * time.Millisecond
}

func sfnAckDeliveryBound(ackTimeout time.Duration) time.Duration {
	if ackTimeout <= 0 {
		return 0
	}
	margin := ackTimeout / 5
	if margin > time.Second {
		margin = time.Second
	}
	if margin < time.Millisecond {
		margin = time.Millisecond
	}
	bound := ackTimeout - margin
	if bound <= 0 {
		bound = ackTimeout / 2
	}
	if bound <= 0 {
		bound = ackTimeout
	}
	return bound
}

// flushPersistenceTx persists a pending virtual snapshot through the guarded
// EffectBoundary with a delivery context strictly below the authority
// AckTimeout. A slow or failing ResourceStore returns VirtualTimeIncomplete and
// leaves the tracked effect pending until it genuinely settles.
func (p *Provider) flushPersistenceTx(ctx context.Context) error {
	ps := p.persist
	if ps == nil || !ps.VirtualMode() || !ps.HasDirty() {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return p.effect(ctx, "stepfunctions.Provider.persistSnapshot", func() error {
		return p.runBoundedPersist(ctx, ps)
	})
}

func (p *Provider) runBoundedPersist(ctx context.Context, ps *sfnPersistence) error {
	ack := p.virtualAckTimeout()
	bound := sfnAckDeliveryBound(ack)
	deliveryCtx := ctx
	cancelDelivery := func() {}
	if bound > 0 {
		// Intentional real-time wait: snapshot persistence I/O is bounded below
		// the authority AckTimeout so a slow ResourceStore cannot block a wake.
		deliveryCtx, cancelDelivery = context.WithTimeout(ctx, bound)
		defer cancelDelivery()
	}

	var tracked *virtualtime.TrackedTask
	if b := p.currentBoundary(); b != nil {
		if tr := b.CurrentTracker(); tr != nil {
			tt, err := tr.Begin(ctx, virtualtime.TaskEffect, "stepfunctions.persistSnapshot")
			if err != nil {
				return virtualtime.NewError(virtualtime.CodeIncomplete, "stepfunctions: track persistence effect: "+err.Error())
			}
			tracked = tt
		}
	}
	done := make(chan error, 1)
	go func() {
		defer func() {
			_ = recover()
			if tracked != nil {
				tracked.End()
			}
		}()
		done <- ps.flushVirtual(deliveryCtx)
	}()
	select {
	case err := <-done:
		return sfnPersistResult(deliveryCtx, err)
	case <-deliveryCtx.Done():
		grace := (ack - bound) / 2
		if grace > 25*time.Millisecond {
			grace = 25 * time.Millisecond
		}
		if grace <= 0 {
			grace = time.Millisecond
		}
		graceCtx, cancelGrace := context.WithTimeout(context.Background(), grace)
		defer cancelGrace()
		select {
		case err := <-done:
			return sfnPersistResult(deliveryCtx, err)
		case <-graceCtx.Done():
			return virtualtime.NewError(virtualtime.CodeIncomplete,
				"stepfunctions: persist snapshot did not settle before ack timeout")
		}
	}
}

func sfnPersistResult(deliveryCtx context.Context, err error) error {
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || deliveryCtx.Err() != nil {
			return virtualtime.NewError(virtualtime.CodeIncomplete,
				"stepfunctions: persist snapshot did not settle before deadline: "+err.Error())
		}
		return virtualtime.NewError(virtualtime.CodeIncomplete, "stepfunctions: persist snapshot failed: "+err.Error())
	}
	if ctxErr := deliveryCtx.Err(); ctxErr != nil {
		return virtualtime.NewError(virtualtime.CodeIncomplete,
			"stepfunctions: persist snapshot did not settle before deadline: "+ctxErr.Error())
	}
	return nil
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
	ps.closed.Store(true)
	ps.dirty.Store(false)
	ps.mu.Unlock()
	ps.wg.Wait()
	_ = ps.writeSnapshot(ctx)
}

// ResetVirtualState clears virtual timer and execution continuation state on
// the execution engine and returns any cancellation error. The durable store
// and persisted blob are wiped by Reset separately.
func (p *Provider) ResetVirtualState(ctx context.Context) error {
	if p == nil || p.engine == nil {
		return nil
	}
	return p.engine.ResetVirtualState(ctx)
}

// Reset wipes the in-memory store and the persisted blob. It stops the writer
// first so a snapshot taken before the reset cannot land after the delete.
func (p *Provider) Reset(ctx context.Context) {
	if err := p.ResetVirtualState(ctx); err != nil {
		return
	}
	if p.engine != nil {
		p.engine.Reset(ctx)
	}
	ps := p.persist
	if ps != nil {
		ps.mu.Lock()
		ps.closed.Store(true)
		ps.dirty.Store(false)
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
		ps.closed.Store(false)
		ps.mu.Unlock()
	}
}
