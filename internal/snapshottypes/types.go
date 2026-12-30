// Package snapshottypes defines shared interfaces for snapshot/restore operations.
// It exists as a separate package to avoid import cycles between internal/admin
// and internal/persistence/snapshot.
package snapshottypes

import (
	"archive/tar"
	"context"
	"io"

	"github.com/jackc/pgx/v5/pgxpool"

	"jaiscloud/internal/persistence/pgtables"
)

// TarWriter is the part of *tar.Writer that snapshot producers use.
type TarWriter interface {
	WriteHeader(hdr *tar.Header) error
	Write(p []byte) (int, error)
}

// BlobStore is implemented by any blob store that takes part in export/import.
type BlobStore interface {
	// CreateSnapshot writes blobs as "blobs/<path>" entries. include selects
	// buckets by name; nil selects all.
	CreateSnapshot(ctx context.Context, tw TarWriter, include func(bucket string) bool) error
	BeginRestore() (BlobRestore, error)
}

// BlobRestore is an in-progress, reversible replacement of a store's blobs.
type BlobRestore interface {
	// Put stages one blob; rel is the entry name without the "blobs/" prefix.
	Put(rel string, r io.Reader) error
	// Publish makes staged blobs live, dropping existing ones when replace is set.
	Publish(replace bool) error
	// Rollback undoes Publish and discards staged blobs.
	Rollback() error
	// Finish discards what Publish replaced.
	Finish()
}

// TableStore is a PostgreSQL-backed store. Export and import stream its tables
// directly instead of calling Snapshot and Restore, so memory use does not grow
// with the number of rows, and all tables are restored in one transaction.
type TableStore interface {
	Snapshotter
	SnapshotPool() *pgxpool.Pool
	SnapshotSchema() pgtables.Schema
}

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
	CreateSnapshot(ctx context.Context, tw TarWriter, metadataOnly bool) error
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

// DataPathsProvider is implemented by a memory-backed Snapshotter whose snapshot
// mixes definitions with data. The paths (see package prune) name the data,
// which a resources-only export empties. A store without it is all definitions.
type DataPathsProvider interface {
	SnapshotDataPaths() []string
}

// ResourcePolicy tells a resources-only export what is data among the things
// that are not marked by the stores themselves. Each cloud provides its own.
type ResourcePolicy struct {
	// Records maps a shared-resource-store type to its rule; unlisted types are
	// definitions and are exported whole.
	Records map[string]ResourceRule
	// CodeBuckets are the blob buckets that hold part of a definition (function
	// code). All other blobs are data.
	CodeBuckets []string
}

// ResourceRule describes the data held by one resource type.
type ResourceRule struct {
	// Drop omits the records entirely.
	Drop bool
	// DataPaths empties parts of each record's document (see package prune).
	DataPaths []string
}
