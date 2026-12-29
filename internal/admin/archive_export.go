package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sort"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/persistence/archive"
	"jaiscloud/internal/persistence/pgtables"
	"jaiscloud/internal/persistence/version"
	"jaiscloud/internal/snapshottypes"
)

// defaultChunkBytes is the target size of one batch of rows in an archive.
const defaultChunkBytes = 1 << 20

// SetSnapshotLimits tunes export batching and bounds the decompressed size of an
// import. Zero keeps the default (1 MiB batches, unlimited import).
func (h *Handler) SetSnapshotLimits(chunkBytes int, maxImportBytes int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if chunkBytes > 0 {
		h.chunkBytes = chunkBytes
	}
	h.maxImportBytes = maxImportBytes
}

// Archive entry layout (see package archive).
const (
	tablesPrefix    = "tables/"
	storesPrefix    = "stores/"
	blobsPrefix     = "blobs/"
	dataPlanePrefix = "dataplanes/"
	sequencesEntry  = "_sequences.json"
	columnsEntry    = "columns.json"
)

type columnsFile struct {
	Columns []string `json:"columns"`
}

// sequencePosition is either a named sequence or the one owned by a serial column.
type sequencePosition struct {
	Name   string `json:"name,omitempty"`
	Table  string `json:"table,omitempty"`
	Column string `json:"column,omitempty"`
	Value  int64  `json:"value"`
}

// tablePool returns the pool shared by the table-backed stores, or nil when
// every store is memory backed.
func tablePool(snapshotters map[string]Snapshotter) *pgxpool.Pool {
	for _, s := range snapshotters {
		if ts, ok := s.(snapshottypes.TableStore); ok {
			return ts.SnapshotPool()
		}
	}
	return nil
}

func sortedNames(m map[string]Snapshotter) []string {
	out := make([]string, 0, len(m))
	for name := range m {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

type exportOptions struct {
	// metadataOnly omits data-plane captures.
	metadataOnly bool
	// resourcesOnly exports definitions and their configuration but no contents.
	resourcesOnly bool
}

func exportOptionsFrom(r *http.Request) exportOptions {
	q := r.URL.Query()
	return exportOptions{
		metadataOnly:  q.Get("metadata_only") == "true",
		resourcesOnly: q.Get("resources_only") == "true",
	}
}

// exportError carries the status to report if nothing has been sent yet.
type exportError struct {
	status int
	err    error
}

func (e *exportError) Error() string { return e.err.Error() }
func (e *exportError) Unwrap() error { return e.err }

// writeArchive streams a consistent snapshot of every store, blob and data plane
// into w and returns per-store record counts. Memory use does not depend on the
// amount of table or blob data.
func (h *Handler) writeArchive(ctx context.Context, w io.Writer, opts exportOptions) (map[string]int, error) {
	h.mu.Lock()
	snapshotters := make(map[string]Snapshotter, len(h.snapshotters))
	for name, s := range h.snapshotters {
		snapshotters[name] = s
	}
	meta := h.meta
	blobStore := h.blobStore
	dataPlanes := append([]snapshottypes.DataPlaneSnapshotter(nil), h.dataPlaneSnapshotters...)
	kekFP := h.kekFingerprint
	chunkBytes := h.chunkBytes
	barrier := h.barrier
	policy := h.resourcePolicy
	h.mu.Unlock()

	var scope string
	var includeBucket func(string) bool
	if opts.resourcesOnly {
		scope = scopeResources
		includeBucket = codeBucketFilter(policy)
		// Database volumes are contents.
		opts.metadataOnly = true
	}

	// A shared read lock keeps reset and import out while stores and blobs are read.
	if barrier != nil {
		release, err := barrier.ReadBegin(ctx)
		if err != nil {
			return nil, &exportError{http.StatusServiceUnavailable, fmt.Errorf("acquire barrier: %w", err)}
		}
		defer release()
	}
	for _, c := range dataPlanes {
		if locker, ok := c.(snapshottypes.DataPlaneSnapshotLocker); ok {
			defer locker.LockSnapshot()()
		}
	}

	// One repeatable-read transaction gives every table the same point in time.
	var tx pgx.Tx
	var runtimeTables map[string][]string
	if pool := tablePool(snapshotters); pool != nil {
		var err error
		if tx, runtimeTables, err = beginExport(ctx, pool, snapshotters); err != nil {
			return nil, err
		}
		defer tx.Rollback(context.WithoutCancel(ctx))
	}

	aw, err := archive.NewWriter(w, archive.Manifest{
		Format:     version.CodeArchiveVersion,
		Cloud:      meta.Cloud,
		InstanceID: meta.InstanceID,
		Region:     meta.Region,
		AccountID:  meta.AccountID,
		// Wall time, not the emulated service time.
		CreatedAt:      clock.RealNow(),
		KEKFingerprint: kekFP,
		Scope:          scope,
	})
	if err != nil {
		return nil, err
	}

	counts := make(map[string]int, len(snapshotters))
	for _, name := range sortedNames(snapshotters) {
		s := snapshotters[name]
		if ts, ok := s.(snapshottypes.TableStore); ok {
			n, err := exportTables(ctx, tx, aw, name, ts.SnapshotSchema(), runtimeTables[name], chunkBytes, opts.resourcesOnly, policy)
			if err != nil {
				return nil, fmt.Errorf("snapshot %s: %w", name, err)
			}
			counts[name] = n
			continue
		}
		var buf bytes.Buffer
		if err := s.Snapshot(ctx, &buf); err != nil {
			return nil, fmt.Errorf("snapshot %s: %w", name, err)
		}
		doc := buf.Bytes()
		if opts.resourcesOnly {
			var err error
			if doc, err = resourcesOnlyDoc(name, s, doc, policy); err != nil {
				return nil, fmt.Errorf("snapshot %s: %w", name, err)
			}
		}
		if err := aw.WriteBytes(storesPrefix+name+".json", doc); err != nil {
			return nil, err
		}
		// Approximate count: top-level JSON keys.
		counts[name] = topLevelKeys(doc)
	}

	if blobStore != nil {
		if err := blobStore.CreateSnapshot(ctx, aw, includeBucket); err != nil {
			return nil, fmt.Errorf("write blobs: %w", err)
		}
	}
	for _, c := range dataPlanes {
		if err := c.CreateSnapshot(ctx, aw, opts.metadataOnly); err != nil {
			return nil, fmt.Errorf("write dataplane %s: %w", c.Name(), err)
		}
	}
	if err := aw.Close(); err != nil {
		return nil, err
	}
	return counts, nil
}

func exportTables(ctx context.Context, tx pgx.Tx, aw *archive.Writer, store string, schema pgtables.Schema, runtime []string,
	chunkBytes int, resourcesOnly bool, policy snapshottypes.ResourcePolicy) (int, error) {
	names := make([]string, 0, len(schema.Tables))
	for _, t := range schema.Tables {
		names = append(names, t.Name)
	}
	names = append(names, runtime...)

	columns := make(map[string][]pgtables.Column, len(names))
	var sequences []sequencePosition
	for _, table := range names {
		cols, err := pgtables.Columns(ctx, tx, table)
		if err != nil {
			return 0, err
		}
		columns[table] = cols
		for _, c := range cols {
			if c.Sequence == "" {
				continue
			}
			v, err := pgtables.SequenceValue(ctx, tx, c.Sequence)
			if err != nil {
				return 0, err
			}
			sequences = append(sequences, sequencePosition{Table: table, Column: c.Name, Value: v})
		}
	}
	for _, name := range schema.Sequences {
		v, err := pgtables.SequenceValue(ctx, tx, pgtables.Identifier(name))
		if err != nil {
			return 0, err
		}
		sequences = append(sequences, sequencePosition{Name: name, Value: v})
	}
	prefix := tablesPrefix + store + "/"
	if len(sequences) > 0 {
		data, err := json.Marshal(sequences)
		if err != nil {
			return 0, err
		}
		if err := aw.WriteBytes(prefix+sequencesEntry, data); err != nil {
			return 0, err
		}
	}

	total := 0
	for _, table := range names {
		data, err := json.Marshal(columnsFile{Columns: pgtables.Names(columns[table])})
		if err != nil {
			return 0, err
		}
		if err := aw.WriteBytes(prefix+table+"/"+columnsEntry, data); err != nil {
			return 0, err
		}
		// A data table is written without rows, so that it is still created
		// and emptied on import.
		spec, _ := schema.Lookup(table)
		if resourcesOnly && (spec.Data || (schema.Dynamic != nil && schema.Dynamic.Match(table))) {
			continue
		}
		chunk, dropped := 0, 0
		rows, err := pgtables.Export(ctx, tx, table, columns[table], chunkBytes, func(b []byte) error {
			if resourcesOnly && table == resourcesTable {
				filtered, n, err := filterRows(b, policy)
				if err != nil {
					return err
				}
				dropped += n
				if len(filtered) == 0 {
					return nil
				}
				b = filtered
			}
			name := fmt.Sprintf("%s%s/%06d.ndjson", prefix, table, chunk)
			chunk++
			return aw.WriteBytes(name, b)
		})
		if err != nil {
			return 0, err
		}
		total += int(rows) - dropped
	}
	return total, nil
}

// countingWriter wraps an http.ResponseWriter and counts bytes written.
type countingWriter struct {
	http.ResponseWriter
	n int64
}

func (cw *countingWriter) Write(p []byte) (int, error) {
	n, err := cw.ResponseWriter.Write(p)
	cw.n += int64(n)
	return n, err
}

// Export handles GET /_jaiscloud/export: it streams a snapshot archive.
//
// Query params: ?metadata_only=true omits data-plane captures;
// ?resources_only=true exports definitions without their contents.
func (h *Handler) Export(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	softLimit := h.exportSoftLimit
	h.mu.Unlock()

	cw := &countingWriter{ResponseWriter: w}
	w.Header().Set("Content-Type", archive.ContentType)
	_, err := h.writeArchive(r.Context(), cw, exportOptionsFrom(r))
	if err != nil {
		slog.Error("admin: export failed", "err", err)
		if cw.n == 0 {
			status := http.StatusInternalServerError
			var ee *exportError
			if errors.As(err, &ee) {
				status = ee.status
			}
			http.Error(w, "export: "+err.Error(), status)
			return
		}
		// The status line is already sent; dropping the connection is the only
		// way to tell the client the archive is incomplete.
		panic(http.ErrAbortHandler)
	}
	if softLimit > 0 && cw.n > softLimit {
		slog.Warn("admin: export size exceeds soft limit", "bytes", cw.n, "limit", softLimit)
	}
}

// SnapshotCreate handles POST /_jaiscloud/snapshot
// Body: {"name":"<n>","description":"<d>"}
func (h *Handler) SnapshotCreate(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name        string `json:"name"`
		Description string `json:"description"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Name == "" {
		http.Error(w, "body must be JSON with non-empty 'name'", http.StatusBadRequest)
		return
	}
	if !isValidSnapshotName(req.Name) {
		http.Error(w, "name must contain only letters, digits, hyphens, and underscores", http.StatusBadRequest)
		return
	}

	h.mu.Lock()
	dataDir := h.dataDir
	cloud := h.meta.Cloud
	h.mu.Unlock()

	if dataDir == "" {
		http.Error(w, "snapshot management requires --data-dir to be set", http.StatusPreconditionFailed)
		return
	}

	opts := exportOptionsFrom(r)
	size, counts, err := h.writeSnapshotFile(r.Context(), dataDir, req.Name, opts)
	if err != nil {
		slog.Error("snapshot create failed", "name", req.Name, "err", err)
		http.Error(w, "snapshot "+req.Name+": "+err.Error(), http.StatusInternalServerError)
		return
	}

	meta := SnapshotMetadata{
		Name:          req.Name,
		Description:   req.Description,
		CreatedAt:     clock.RealNow(),
		SchemaVersion: version.CodeArchiveVersion,
		Cloud:         cloud,
		SizeBytes:     size,
		StoreCounts:   counts,
		ResourcesOnly: opts.resourcesOnly,
	}
	if err := writeSnapshotMeta(dataDir, req.Name, meta); err != nil {
		slog.Warn("snapshot create: write metadata failed", "err", err)
	}

	slog.Info("snapshot created", "name", req.Name, "size_bytes", size)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(meta)
}

// writeSnapshotFile writes the archive beside its destination and renames it
// into place, so a failed attempt never damages an existing snapshot.
func (h *Handler) writeSnapshotFile(ctx context.Context, dataDir, name string, opts exportOptions) (int64, map[string]int, error) {
	dst := snapshotTarball(dataDir, name)
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		return 0, nil, err
	}
	f, err := os.CreateTemp(filepath.Dir(dst), ".snapshot-*.tmp")
	if err != nil {
		return 0, nil, err
	}
	defer os.Remove(f.Name()) // no-op after the rename
	defer f.Close()

	counts, err := h.writeArchive(ctx, f, opts)
	if err != nil {
		return 0, nil, err
	}
	if err := f.Sync(); err != nil {
		return 0, nil, err
	}
	info, err := f.Stat()
	if err != nil {
		return 0, nil, err
	}
	if err := f.Close(); err != nil {
		return 0, nil, err
	}
	if err := os.Rename(f.Name(), dst); err != nil {
		return 0, nil, err
	}
	return info.Size(), counts, nil
}
