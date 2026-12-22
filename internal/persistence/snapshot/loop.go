package snapshot

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/persistence/version"
	"jaiscloud/internal/snapshottypes"
	"jaiscloud/internal/virtualtime"
)

// SnapshotLoopConfig holds the configuration for the periodic snapshot loop.
type SnapshotLoopConfig struct {
	Barrier     *Barrier
	Stores      map[string]snapshottypes.Snapshotter
	BlobStore   *blobfs.LocalFSBlobStore
	DataDir     string
	Interval    time.Duration
	Clock       clock.Clock
	SaveTimeout time.Duration // default 10s if zero

	// Virtual, when non-nil, gates periodic snapshots on virtual-time
	// healthy-idle/quiescence, runs saves inside the virtual effect-boundary
	// idle fence, annotates state.json with non-secret virtual-time metadata,
	// and validates that metadata on startup restore.
	Virtual *VirtualTimeSnapshotPolicy
}

// VirtualTimeSnapshotPolicy hooks the snapshot loop into virtual-time mode.
type VirtualTimeSnapshotPolicy struct {
	// WithIdle runs fn inside the virtual-time effect-boundary idle
	// transaction so a slot cannot bind mid-snapshot.
	WithIdle func(ctx context.Context, fn func(context.Context) error) error
	// CanSnapshot rejects saves in non-healthy-idle/quiescent states.
	CanSnapshot func(ctx context.Context) error
	// Metadata returns the sanitized virtual-time metadata to embed in
	// state.json.
	Metadata func(ctx context.Context) (json.RawMessage, error)
	// ValidateMetadata validates restored state.json metadata against the
	// current world/participant/epoch/committed instant and source preflight.
	ValidateMetadata func(ctx context.Context, raw json.RawMessage) error
}

// StateEnvelope is state.json's top-level shape: the schema envelope plus an
// optional virtual-time metadata section. Default mode emits no virtual_time
// field, preserving the existing file shape.
type StateEnvelope struct {
	version.Envelope
	VirtualTime json.RawMessage `json:"virtual_time,omitempty"`
}

// SnapshotLoop periodically persists all registered store state to
// <DataDir>/state.json using atomic writes.
type SnapshotLoop struct {
	cfg    SnapshotLoopConfig
	saving atomic.Bool
	stopCh chan struct{}
	doneCh chan struct{}
	mu     sync.Mutex
}

// NewSnapshotLoop creates a new SnapshotLoop. Call Start to begin periodic saves.
func NewSnapshotLoop(cfg SnapshotLoopConfig) *SnapshotLoop {
	if cfg.SaveTimeout == 0 {
		cfg.SaveTimeout = 10 * time.Second
	}
	if cfg.Interval == 0 {
		cfg.Interval = 30 * time.Second
	}
	return &SnapshotLoop{
		cfg:    cfg,
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
}

// Start launches the periodic save goroutine. The loop runs until Stop is called
// or ctx is cancelled.
func (loop *SnapshotLoop) Start(ctx context.Context) {
	go func() {
		defer close(loop.doneCh)
		ticker := time.NewTicker(loop.cfg.Interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-loop.stopCh:
				return
			case <-ticker.C:
				saveCtx, cancel := context.WithTimeout(ctx, loop.cfg.SaveTimeout)
				if err := loop.periodicSave(saveCtx); err != nil {
					slog.Warn("snapshot loop: periodic save failed", "err", err)
				}
				cancel()
			}
		}
	}()
}

// Stop signals the loop to stop and waits for the goroutine to exit.
// It then runs a final SaveNow with context.Background() to capture the
// last state before shutdown.
func (loop *SnapshotLoop) Stop() {
	loop.mu.Lock()
	select {
	case <-loop.stopCh:
		// already closed
	default:
		close(loop.stopCh)
	}
	loop.mu.Unlock()
	<-loop.doneCh

	// Final save on graceful shutdown.
	saveCtx, cancel := context.WithTimeout(context.Background(), loop.cfg.SaveTimeout)
	defer cancel()
	if err := loop.SaveNow(saveCtx); err != nil {
		slog.Warn("snapshot loop: final save on shutdown failed", "err", err)
	}
}

// SaveNow performs a single snapshot save, blocking until any in-progress
// reset/import releases the write lock. If a save is already in progress,
// it returns nil immediately (at-most-once semantics).
//
// ctx must carry a deadline or be cancellable by the caller, since SaveNow
// may block indefinitely if the barrier is held by a long-running reset,
// import or context.Background() is used.
func (loop *SnapshotLoop) SaveNow(ctx context.Context) error {
	if loop.cfg.DataDir == "" {
		return fmt.Errorf("snapshot loop: DataDir not set")
	}
	if !loop.saving.CompareAndSwap(false, true) {
		return nil // another save already in progress
	}
	defer loop.saving.Store(false)

	// Block until any in-progress reset/import finishes.
	if loop.cfg.Barrier != nil {
		release, err := loop.cfg.Barrier.ReadBegin(ctx)
		if err != nil {
			return fmt.Errorf("snapshot loop: acquire barrier: %w", err)
		}
		defer release()
	}

	return loop.doSave(ctx)
}

// periodicSave is called from the ticker goroutine. It uses non-blocking
// TryReadBegin so that ticks are skipped rather than queued when a reset or
// import holds the write lock — the state is about to change anyway.
func (loop *SnapshotLoop) periodicSave(ctx context.Context) error {
	if loop.cfg.DataDir == "" {
		return fmt.Errorf("snapshot loop: DataDir not set")
	}
	if !loop.saving.CompareAndSwap(false, true) {
		return nil
	}
	defer loop.saving.Store(false)

	if loop.cfg.Barrier != nil {
		release, ok := loop.cfg.Barrier.TryReadBegin()
		if !ok {
			slog.Warn("snapshot loop: skipping periodic save, reset/import in progress")
			return nil
		}
		defer release()
	}

	err := loop.doSave(ctx)
	if err != nil && loop.cfg.Virtual != nil {
		var ve *virtualtime.Error
		if errors.As(err, &ve) {
			// A slot fence or non-healthy virtual state suppresses this tick
			// rather than snapshotting mid-slot.
			slog.Debug("snapshot loop: skipping periodic save during virtual-time lifecycle state", "code", ve.Code)
			return nil
		}
	}
	return err
}

// doSave snapshots all stores and writes state.json atomically.
// Callers must check DataDir and hold any necessary barrier lock before calling.
func (loop *SnapshotLoop) doSave(ctx context.Context) error {
	run := func(sctx context.Context) error {
		if v := loop.cfg.Virtual; v != nil && v.CanSnapshot != nil {
			if err := v.CanSnapshot(sctx); err != nil {
				return err
			}
		}
		// Snapshot all stores.
		stores := make(map[string]json.RawMessage, len(loop.cfg.Stores))
		for name, s := range loop.cfg.Stores {
			var buf bytes.Buffer
			if err := s.Snapshot(sctx, &buf); err != nil {
				return fmt.Errorf("snapshot loop: snapshot %s: %w", name, err)
			}
			stores[name] = json.RawMessage(buf.Bytes())
		}

		env := StateEnvelope{
			Envelope: version.Envelope{
				SchemaVersion: version.CodeSnapshotVersion,
				CreatedAt:     clock.RealNow(),
				Stores:        stores,
			},
		}
		if v := loop.cfg.Virtual; v != nil && v.Metadata != nil {
			meta, err := v.Metadata(sctx)
			if err != nil {
				return fmt.Errorf("snapshot loop: virtual-time metadata: %w", err)
			}
			env.VirtualTime = meta
		}
		data, err := json.Marshal(env)
		if err != nil {
			return fmt.Errorf("snapshot loop: marshal: %w", err)
		}

		dst := loop.cfg.DataDir + "/state.json"
		if err := WriteAtomic(dst, data); err != nil {
			return fmt.Errorf("snapshot loop: write %s: %w", dst, err)
		}
		slog.Info("snapshot loop: state saved", "path", dst, "stores", len(stores), "virtual_time", env.VirtualTime != nil)
		return nil
	}
	if v := loop.cfg.Virtual; v != nil && v.WithIdle != nil {
		return v.WithIdle(ctx, run)
	}
	return run(ctx)
}
