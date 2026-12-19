// Package snapshottypes defines shared interfaces for snapshot/restore operations.
// It exists as a separate package to avoid import cycles between internal/admin
// and internal/persistence/snapshot.
package snapshottypes

import (
	"archive/tar"
	"context"
	"io"
)

// Snapshotter is implemented by stores that support export/import.
type Snapshotter interface {
	// Snapshot writes deterministic JSON state to w. Keys must be sorted.
	Snapshot(ctx context.Context, w io.Writer) error
	// Restore reads JSON state from r, replacing the store's contents atomically.
	Restore(ctx context.Context, r io.Reader) error
	// IsEmpty returns true when the store holds no externally-visible state.
	// Must NOT acquire the barrier — it is called inside WriteBegin.
	IsEmpty(ctx context.Context) (bool, error)
}

// Resetter is implemented by any store that can wipe its state.
type Resetter interface {
	Reset(ctx context.Context)
}

// PostRestoreHook is called after all stores have been restored from a snapshot.
type PostRestoreHook interface {
	Name() string
	OnRestore(ctx context.Context) error
}

// DataPlaneSnapshotter is implemented by services that carry data-plane state
// (e.g. AlloyDB managed PostgreSQL) in export/import/named-snapshot tarballs.
type DataPlaneSnapshotter interface {
	// Name is the dataplanes/<name>/ directory owner (e.g. "alloydb").
	Name() string
	// CreateSnapshot writes dataplanes/<name>/... entries into tw. When
	// metadataOnly is true no data-plane entries are written.
	CreateSnapshot(ctx context.Context, tw *tar.Writer, metadataOnly bool) error
	// InspectSnapshot validates staged dataplanes/<name>/ entries read-only.
	InspectSnapshot(ctx context.Context, stagedDir string) (map[string]any, error)
	// ValidateRestore checks mode/runtime/image/checksum before stores mutate.
	ValidateRestore(ctx context.Context, stagedDir string, metadataOnly bool) error
	// Restore applies staged data-plane entries after stores are restored.
	Restore(ctx context.Context, stagedDir string) error
	// CleanupRestore removes resources created by a failed restore.
	CleanupRestore(ctx context.Context)
}

// DataPlaneSnapshotLocker lets the admin snapshot flow hold the service's
// data-plane mutation lock across metadata capture and DB capture.
type DataPlaneSnapshotLocker interface {
	LockSnapshot() func()
}
