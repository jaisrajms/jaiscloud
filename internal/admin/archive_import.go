package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/config"
	"jaiscloud/internal/persistence/archive"
	"jaiscloud/internal/persistence/pgtables"
	"jaiscloud/internal/persistence/version"
	"jaiscloud/internal/snapshottypes"
)

const (
	// maxMetadataEntry bounds column and sequence lists.
	maxMetadataEntry = 1 << 20
	// keysStore is the registry name of both clouds' KMS key store.
	keysStore = "keys"
)

type importOptions struct {
	dryRun       bool
	resetFirst   bool
	newInstance  bool
	metadataOnly bool
}

func importOptionsFrom(r *http.Request) importOptions {
	q := r.URL.Query()
	return importOptions{
		dryRun:       q.Get("dry_run") == "true",
		resetFirst:   q.Get("reset_first") == "true",
		newInstance:  q.Get("new_instance") == "true",
		metadataOnly: q.Get("metadata_only") == "true",
	}
}

// importError is a rejected or failed import. body, when set, is sent as JSON.
type importError struct {
	status int
	msg    string
	body   any
}

func (e *importError) Error() string { return e.msg }

func fail(status int, format string, args ...any) error {
	return &importError{status: status, msg: fmt.Sprintf(format, args...)}
}

func failJSON(status int, code, message string) error {
	return &importError{status: status, msg: message, body: map[string]string{"error": code, "message": message}}
}

// inputError classifies a failure while consuming the archive.
func inputError(what string, err error) error {
	switch {
	case errors.Is(err, archive.ErrTooLarge):
		return fail(http.StatusRequestEntityTooLarge, "%s: %v", what, err)
	case errors.Is(err, archive.ErrCorrupt), errors.Is(err, archive.ErrNotArchive):
		return fail(http.StatusBadRequest, "%s: %v", what, err)
	default:
		return fail(http.StatusInternalServerError, "%s: %v", what, err)
	}
}

type stagedTable struct {
	store   string
	name    string
	spec    pgtables.Table
	columns []string
	id      int
}

// stagedImport holds everything read from an archive before anything live is
// changed: rows in a temporary table, blobs and data planes in staging
// directories, and memory-backed store state.
type stagedImport struct {
	snapshotters map[string]Snapshotter
	blobStore    SnapshotBlobStore
	manifest     archive.Manifest

	tx        pgx.Tx
	stage     *pgtables.Stage
	tables    []*stagedTable
	byPath    map[string]*stagedTable
	sequences map[string][]sequencePosition // by store

	stores     map[string][]byte
	blobs      snapshottypes.BlobRestore
	dpDir      string
	components []string
	hasKeys    bool
}

// abort ends the import transaction and puts the previous blobs back.
func (s *stagedImport) abort(ctx context.Context) {
	if s.tx != nil {
		if err := s.tx.Rollback(context.WithoutCancel(ctx)); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
			slog.Warn("admin: import rollback", "err", err)
		}
		s.tx = nil
	}
	if s.blobs != nil {
		if err := s.blobs.Rollback(); err != nil {
			slog.Error("admin: import blob rollback", "err", err)
		}
		s.blobs = nil
	}
}

func (s *stagedImport) discard(ctx context.Context) {
	s.abort(ctx)
	if s.dpDir != "" {
		os.RemoveAll(s.dpDir)
		s.dpDir = ""
	}
}

func (s *stagedImport) begin(ctx context.Context) error {
	if s.tx != nil {
		return nil
	}
	tx, err := tablePool(s.snapshotters).Begin(ctx)
	if err != nil {
		return fail(http.StatusInternalServerError, "begin import transaction: %v", err)
	}
	s.tx = tx
	if err := pgtables.SessionSettings(ctx, tx); err != nil {
		return fail(http.StatusInternalServerError, "%v", err)
	}
	s.stage, err = pgtables.NewStage(ctx, tx)
	if err != nil {
		return fail(http.StatusInternalServerError, "%v", err)
	}
	return nil
}

func readSmall(r io.Reader, size, limit int64, name string) ([]byte, error) {
	if size > limit {
		return nil, fail(http.StatusRequestEntityTooLarge, "entry %s is larger than %d bytes", name, limit)
	}
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, inputError("read "+name, err)
	}
	return data, nil
}

func (s *stagedImport) add(ctx context.Context, ar *archive.Reader, name string, size int64) error {
	switch {
	case strings.HasPrefix(name, tablesPrefix):
		return s.addTableEntry(ctx, ar, name, size)
	case strings.HasPrefix(name, storesPrefix):
		return s.addStore(ar, name, size)
	case strings.HasPrefix(name, blobsPrefix):
		return s.addBlob(ar, name)
	case strings.HasPrefix(name, dataPlanePrefix):
		return s.addDataPlane(ar, name)
	}
	return fail(http.StatusBadRequest, "unknown archive entry %q", name)
}

func (s *stagedImport) addTableEntry(ctx context.Context, ar *archive.Reader, name string, size int64) error {
	parts := strings.Split(strings.TrimPrefix(name, tablesPrefix), "/")
	if len(parts) < 2 || len(parts) > 3 {
		return fail(http.StatusBadRequest, "malformed table entry %q", name)
	}
	store := parts[0]
	current, ok := s.snapshotters[store]
	if !ok {
		return fail(http.StatusConflict, "snapshot contains data for unregistered store %q", store)
	}
	ts, ok := current.(snapshottypes.TableStore)
	if !ok {
		return fail(http.StatusConflict, "store %q was exported from a PostgreSQL-backed instance and cannot be imported into a memory-backed one", store)
	}
	if err := s.begin(ctx); err != nil {
		return err
	}

	if len(parts) == 2 {
		if parts[1] != sequencesEntry {
			return fail(http.StatusBadRequest, "malformed table entry %q", name)
		}
		data, err := readSmall(ar, size, maxMetadataEntry, name)
		if err != nil {
			return err
		}
		var seqs []sequencePosition
		if err := json.Unmarshal(data, &seqs); err != nil {
			return fail(http.StatusBadRequest, "parse %s: %v", name, err)
		}
		s.sequences[store] = seqs
		return nil
	}

	table, file := parts[1], parts[2]
	key := store + "/" + table
	if file == columnsEntry {
		spec, known := ts.SnapshotSchema().Lookup(table)
		if !known {
			return fail(http.StatusConflict, "store %q has no table %q", store, table)
		}
		if s.byPath[key] != nil {
			return fail(http.StatusBadRequest, "duplicate table %q", key)
		}
		data, err := readSmall(ar, size, maxMetadataEntry, name)
		if err != nil {
			return err
		}
		var cf columnsFile
		if err := json.Unmarshal(data, &cf); err != nil || len(cf.Columns) == 0 {
			return fail(http.StatusBadRequest, "parse %s: invalid column list", name)
		}
		t := &stagedTable{store: store, name: table, spec: spec, columns: cf.Columns, id: len(s.tables) + 1}
		s.tables = append(s.tables, t)
		s.byPath[key] = t
		return nil
	}

	t := s.byPath[key]
	if t == nil || !strings.HasSuffix(file, ".ndjson") {
		return fail(http.StatusBadRequest, "unexpected table entry %q", name)
	}
	if store == keysStore && table != "jc_kms_dek" {
		s.hasKeys = true
	}
	if err := s.stage.Load(ctx, s.tx, t.id, ar); err != nil {
		if errors.Is(err, archive.ErrCorrupt) || errors.Is(err, archive.ErrTooLarge) {
			return inputError(name, err)
		}
		return fail(http.StatusBadRequest, "%s: %v", name, err)
	}
	return nil
}

func (s *stagedImport) addStore(ar *archive.Reader, name string, size int64) error {
	store, ok := strings.CutSuffix(strings.TrimPrefix(name, storesPrefix), ".json")
	if !ok || store == "" || strings.Contains(store, "/") {
		return fail(http.StatusBadRequest, "malformed store entry %q", name)
	}
	current, registered := s.snapshotters[store]
	// The key section is read even when unused: new_instance must still see it.
	if !registered && store != keysStore {
		slog.Warn("admin: import skips store that is not registered here", "store", store)
		return nil
	}
	if _, table := current.(snapshottypes.TableStore); table {
		return fail(http.StatusConflict, "store %q was exported from a memory-backed instance and cannot be imported into a PostgreSQL-backed one", store)
	}
	data, err := readSmall(ar, size, math.MaxInt64, name)
	if err != nil {
		return err
	}
	if !json.Valid(data) {
		return fail(http.StatusBadRequest, "%s is not valid JSON", name)
	}
	if store == keysStore {
		s.hasKeys = s.hasKeys || snapshotHasKMSMaterial(map[string][]byte{store: data})
	}
	if !registered {
		slog.Warn("admin: import skips store that is not registered here", "store", store)
		return nil
	}
	s.stores[store] = data
	return nil
}

func (s *stagedImport) addBlob(ar *archive.Reader, name string) error {
	if s.blobStore == nil {
		return nil
	}
	if s.blobs == nil {
		blobs, err := s.blobStore.BeginRestore()
		if err != nil {
			return fail(http.StatusInternalServerError, "%v", err)
		}
		s.blobs = blobs
	}
	if err := s.blobs.Put(strings.TrimPrefix(name, blobsPrefix), ar); err != nil {
		if errors.Is(err, archive.ErrCorrupt) || errors.Is(err, archive.ErrTooLarge) {
			return inputError(name, err)
		}
		if strings.Contains(err.Error(), "unsafe blob path") {
			return fail(http.StatusBadRequest, "%v", err)
		}
		return fail(http.StatusInternalServerError, "%v", err)
	}
	return nil
}

func (s *stagedImport) addDataPlane(ar *archive.Reader, name string) error {
	comp, rest, ok := strings.Cut(strings.TrimPrefix(name, dataPlanePrefix), "/")
	if !ok || rest == "" {
		return fail(http.StatusBadRequest, "malformed dataplane entry %q", name)
	}
	if !validDataPlaneComponent(comp) {
		return fail(http.StatusBadRequest, "unsafe dataplane component %q", comp)
	}
	clean := path.Clean(rest)
	if clean == "." || clean == ".." || path.IsAbs(clean) || strings.HasPrefix(clean, "../") {
		return fail(http.StatusBadRequest, "unsafe dataplane path %q", name)
	}
	if s.dpDir == "" {
		dir, err := os.MkdirTemp("", "jaiscloud-snapshot-dp-")
		if err != nil {
			return fail(http.StatusInternalServerError, "stage dataplane: %v", err)
		}
		s.dpDir = dir
	}
	if !slices.Contains(s.components, comp) {
		s.components = append(s.components, comp)
	}
	dst := filepath.Join(s.dpDir, comp, filepath.FromSlash(clean))
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		return fail(http.StatusInternalServerError, "stage dataplane: %v", err)
	}
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fail(http.StatusInternalServerError, "stage dataplane: %v", err)
	}
	defer out.Close()
	if _, err := io.Copy(out, ar); err != nil {
		return inputError("stage dataplane "+name, err)
	}
	if err := out.Close(); err != nil {
		return fail(http.StatusInternalServerError, "stage dataplane: %v", err)
	}
	return nil
}

// tablesOf returns the staged tables of one store in archive (insert) order.
func (s *stagedImport) tablesOf(store string) []*stagedTable {
	var out []*stagedTable
	for _, t := range s.tables {
		if t.store == store {
			out = append(out, t)
		}
	}
	return out
}

func (s *stagedImport) tableStores() []string {
	var out []string
	for _, t := range s.tables {
		if !slices.Contains(out, t.store) {
			out = append(out, t.store)
		}
	}
	return out
}

func (s *stagedImport) schema(store string) pgtables.Schema {
	return s.snapshotters[store].(snapshottypes.TableStore).SnapshotSchema()
}

// columns resolves the archive's column names against the live table.
func (s *stagedImport) columns(ctx context.Context, t *stagedTable) ([]pgtables.Column, error) {
	live, err := pgtables.Columns(ctx, s.tx, t.name)
	if err != nil {
		return nil, err
	}
	byName := make(map[string]pgtables.Column, len(live))
	for _, c := range live {
		byName[c.Name] = c
	}
	out := make([]pgtables.Column, 0, len(t.columns))
	for _, name := range t.columns {
		c, ok := byName[name]
		if !ok {
			return nil, fail(http.StatusConflict, "table %q has no column %q in this version", t.name, name)
		}
		out = append(out, c)
	}
	return out, nil
}

// applyTables replaces the live tables with the staged rows. With wipe, every
// table of every store is emptied first, which is what a reset leaves behind.
func (s *stagedImport) applyTables(ctx context.Context, wipe bool) error {
	stores := s.tableStores()
	if wipe {
		for _, name := range sortedNames(s.snapshotters) {
			if _, ok := s.snapshotters[name].(snapshottypes.TableStore); !ok {
				continue
			}
			schema := s.schema(name)
			if err := s.dropDynamic(ctx, schema); err != nil {
				return err
			}
			tables := schema.Tables
			for i := len(tables) - 1; i >= 0; i-- {
				if err := pgtables.Clear(ctx, s.tx, tables[i].Name); err != nil {
					return err
				}
			}
		}
	}
	for _, store := range stores {
		schema := s.schema(store)
		if err := s.dropDynamic(ctx, schema); err != nil {
			return err
		}
		// Referencing tables are emptied before the tables they reference.
		for i := len(schema.Tables) - 1; i >= 0; i-- {
			if !schema.Tables[i].Merge {
				if err := pgtables.Clear(ctx, s.tx, schema.Tables[i].Name); err != nil {
					return err
				}
			}
		}
		for _, t := range s.tablesOf(store) {
			if err := s.ensureDynamic(ctx, schema, t.name); err != nil {
				return err
			}
			cols, err := s.columns(ctx, t)
			if err != nil {
				return err
			}
			if err := s.stage.Apply(ctx, s.tx, t.id, t.spec, cols); err != nil {
				return err
			}
		}
		if err := s.applySequences(ctx, store, schema); err != nil {
			return err
		}
	}
	return nil
}

func (s *stagedImport) dropDynamic(ctx context.Context, schema pgtables.Schema) error {
	if schema.Dynamic == nil {
		return nil
	}
	existing, err := schema.Dynamic.List(ctx, s.tx)
	if err != nil {
		return err
	}
	for _, name := range existing {
		if err := pgtables.Drop(ctx, s.tx, name); err != nil {
			return err
		}
	}
	return nil
}

func (s *stagedImport) ensureDynamic(ctx context.Context, schema pgtables.Schema, table string) error {
	if schema.Dynamic == nil || !schema.Dynamic.Match(table) {
		return nil
	}
	return schema.Dynamic.Create(ctx, s.tx, table)
}

func (s *stagedImport) applySequences(ctx context.Context, store string, schema pgtables.Schema) error {
	for _, p := range s.sequences[store] {
		var seq string
		if p.Name != "" {
			if !slices.Contains(schema.Sequences, p.Name) {
				return fail(http.StatusBadRequest, "store %q has no sequence %q", store, p.Name)
			}
			seq = pgtables.Identifier(p.Name)
		} else {
			t := s.byPath[store+"/"+p.Table]
			if t == nil {
				return fail(http.StatusBadRequest, "sequence for unknown table %q", p.Table)
			}
			cols, err := s.columns(ctx, t)
			if err != nil {
				return err
			}
			for _, c := range cols {
				if c.Name == p.Column {
					seq = c.Sequence
				}
			}
			if seq == "" {
				return fail(http.StatusBadRequest, "column %s.%s has no sequence", p.Table, p.Column)
			}
		}
		if err := pgtables.AdvanceSequence(ctx, s.tx, seq, p.Value); err != nil {
			return err
		}
	}
	return nil
}

// savepoint runs fn and then undoes everything it did, releasing its locks.
func (s *stagedImport) savepoint(ctx context.Context, fn func() error) error {
	if _, err := s.tx.Exec(ctx, `SAVEPOINT jc_rehearsal`); err != nil {
		return err
	}
	ferr := fn()
	if _, err := s.tx.Exec(ctx, `ROLLBACK TO SAVEPOINT jc_rehearsal`); err != nil {
		return errors.Join(ferr, err)
	}
	return ferr
}

// checkTables verifies columns, values and constraints without touching live rows.
func (s *stagedImport) checkTables(ctx context.Context) error {
	if s.tx == nil {
		return nil
	}
	return s.savepoint(ctx, func() error {
		for _, t := range s.tables {
			if err := s.ensureDynamic(ctx, s.schema(t.store), t.name); err != nil {
				return err
			}
			cols, err := s.columns(ctx, t)
			if err != nil {
				return err
			}
			if err := s.stage.Check(ctx, s.tx, t.id, t.name, cols); err != nil {
				return fail(http.StatusBadRequest, "table %s: %v", t.name, err)
			}
		}
		return nil
	})
}

func (s *stagedImport) rowError(err error) error {
	var ie *importError
	if errors.As(err, &ie) {
		return ie
	}
	return fail(http.StatusInternalServerError, "restore: %v", err)
}

// readArchive stages the whole archive and verifies it. Nothing live changes.
func (h *Handler) readArchive(ctx context.Context, body io.Reader, s *stagedImport) error {
	h.mu.Lock()
	maxBytes := h.maxImportBytes
	cloud := h.meta.Cloud
	kekFP := h.kekFingerprint
	h.mu.Unlock()

	ar, err := archive.NewReader(body, maxBytes)
	if err != nil {
		return inputError("read snapshot", err)
	}
	defer ar.Close()
	s.manifest = ar.Manifest

	if s.manifest.Format != version.CodeArchiveVersion {
		return failJSON(http.StatusConflict, "schema_version_mismatch",
			fmt.Sprintf("snapshot format %d is not supported; this binary reads format %d", s.manifest.Format, version.CodeArchiveVersion))
	}
	if cloud != "" && s.manifest.Cloud != "" && s.manifest.Cloud != cloud {
		e := &CloudMismatchError{
			Code:          "cloud_mismatch",
			Message:       fmt.Sprintf("snapshot cloud %q does not match this binary (%s). Use jaiscloud-%s to import this snapshot.", s.manifest.Cloud, cloud, s.manifest.Cloud),
			EnvelopeCloud: s.manifest.Cloud,
			InstanceCloud: cloud,
		}
		return &importError{status: http.StatusConflict, msg: e.Message, body: e}
	}
	if s.manifest.KEKFingerprint != "" {
		if err := version.CheckKEKFingerprint(s.manifest.KEKFingerprint, kekFP); err != nil {
			return failJSON(http.StatusConflict, "kek_mismatch", err.Error())
		}
	}

	for {
		name, size, err := ar.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return inputError("read snapshot", err)
		}
		if err := s.add(ctx, ar, name, size); err != nil {
			return err
		}
	}
	if s.tx != nil {
		if err := s.stage.Index(ctx, s.tx); err != nil {
			return fail(http.StatusInternalServerError, "%v", err)
		}
	}
	return nil
}

func validateDataPlanes(ctx context.Context, dir string, planes []snapshottypes.DataPlaneSnapshotter, metadataOnly bool) error {
	for _, c := range planes {
		if err := c.ValidateRestore(ctx, filepath.Join(dir, c.Name()), metadataOnly); err != nil {
			return fail(http.StatusConflict, "dataplane validate %s: %v", c.Name(), err)
		}
	}
	return nil
}

// importArchive restores a snapshot archive. The input is staged and verified
// first, while the emulator keeps serving; only then are live tables, blobs and
// stores replaced under the write barrier.
func (h *Handler) importArchive(ctx context.Context, body io.Reader, opts importOptions) (map[string]any, error) {
	select {
	case h.importing <- struct{}{}:
		defer func() { <-h.importing }()
	case <-ctx.Done():
		return nil, fail(http.StatusServiceUnavailable, "another import is running: %v", ctx.Err())
	}

	h.mu.Lock()
	s := &stagedImport{
		snapshotters: make(map[string]Snapshotter, len(h.snapshotters)),
		blobStore:    h.blobStore,
		byPath:       map[string]*stagedTable{},
		sequences:    map[string][]sequencePosition{},
		stores:       map[string][]byte{},
	}
	for name, st := range h.snapshotters {
		s.snapshotters[name] = st
	}
	dpByName := make(map[string]snapshottypes.DataPlaneSnapshotter, len(h.dataPlaneSnapshotters))
	for _, c := range h.dataPlaneSnapshotters {
		dpByName[c.Name()] = c
	}
	barrier := h.barrier
	stateDir := h.meta.StateDir
	h.mu.Unlock()

	defer s.discard(ctx)
	if err := h.readArchive(ctx, body, s); err != nil {
		return nil, err
	}

	var dataPlanes []snapshottypes.DataPlaneSnapshotter
	for _, name := range s.components {
		c, ok := dpByName[name]
		if !ok {
			return nil, fail(http.StatusConflict, "snapshot contains dataplane data for unregistered component %s", name)
		}
		dataPlanes = append(dataPlanes, c)
	}

	if opts.dryRun {
		return h.dryRun(ctx, s, dataPlanes)
	}

	if opts.newInstance && s.hasKeys {
		return nil, fail(http.StatusConflict,
			"snapshot contains KMS key material that cannot be decrypted under a new instance identity. "+
				"Import without --new-instance (rollback workflow) or strip kms_key rows from the snapshot first.")
	}

	// Checked before the barrier too, so a bad snapshot never stops traffic.
	if err := validateDataPlanes(ctx, s.dpDir, dataPlanes, opts.metadataOnly); err != nil {
		return nil, err
	}

	if barrier != nil {
		release, err := barrier.WriteBegin(ctx)
		if err != nil {
			return nil, fail(http.StatusServiceUnavailable, "import: acquire barrier: %v", err)
		}
		// Traffic resumes only once a failed import has been undone.
		defer func() {
			s.discard(ctx)
			release()
		}()
	}
	if err := ctx.Err(); err != nil {
		return nil, fail(http.StatusBadRequest, "import cancelled: %v", err)
	}
	// From here on a client disconnect must not leave a half-applied state.
	ctx = context.WithoutCancel(ctx)

	if err := validateDataPlanes(ctx, s.dpDir, dataPlanes, opts.metadataOnly); err != nil {
		return nil, err
	}

	if !opts.resetFirst {
		if err := nonEmptyGuard(ctx, s.snapshotters); err != nil {
			return nil, err
		}
	} else if s.tx != nil {
		// Resetting stops engines, which cannot be undone, so first prove that
		// the rows will apply.
		if err := s.savepoint(ctx, func() error { return s.applyTables(ctx, true) }); err != nil {
			return nil, s.rowError(err)
		}
	}

	saved, err := takeRestorePoint(ctx, s.snapshotters, stateDir)
	if err != nil {
		return nil, fail(http.StatusInternalServerError, "%v", err)
	}
	defer saved.close(ctx)

	result, err := h.apply(ctx, s, dataPlanes, opts, stateDir)
	if err != nil {
		return nil, h.undo(ctx, s, saved, dataPlanes, err)
	}
	if s.blobs != nil {
		s.blobs.Finish()
		s.blobs = nil
	}
	return result, nil
}

// apply replaces the live state with the staged one.
func (h *Handler) apply(ctx context.Context, s *stagedImport, dataPlanes []snapshottypes.DataPlaneSnapshotter, opts importOptions, stateDir string) (map[string]any, error) {
	if opts.resetFirst {
		h.resetExceptBlobs(ctx, s.blobStore)
	}
	if s.tx != nil {
		// With resetFirst, also empty the tables no resetter owns.
		if err := s.applyTables(ctx, opts.resetFirst); err != nil {
			return nil, s.rowError(err)
		}
	}
	// Publishing blobs is reversible until Finish.
	if s.blobs == nil && opts.resetFirst && s.blobStore != nil {
		// The snapshot holds no blobs: replace the current ones with nothing.
		blobs, err := s.blobStore.BeginRestore()
		if err != nil {
			return nil, fail(http.StatusInternalServerError, "restore blobs: %v", err)
		}
		s.blobs = blobs
	}
	if s.blobs != nil {
		if err := s.blobs.Publish(opts.resetFirst); err != nil {
			return nil, fail(http.StatusInternalServerError, "restore blobs: %v", err)
		}
	}
	if s.tx != nil {
		if err := s.tx.Commit(ctx); err != nil {
			return nil, fail(http.StatusInternalServerError, "commit import: %v", err)
		}
		s.tx = nil
	}
	return h.finishImport(ctx, s, dataPlanes, opts, stateDir)
}

// undo returns the instance to the restore point after a failed apply.
func (h *Handler) undo(ctx context.Context, s *stagedImport, saved *restorePoint, dataPlanes []snapshottypes.DataPlaneSnapshotter, cause error) error {
	s.abort(ctx) // releases the transaction's locks
	for _, c := range dataPlanes {
		c.CleanupRestore(ctx)
	}
	if err := saved.restore(ctx); err != nil {
		slog.Error("admin: import failed and the previous state could not be restored", "cause", cause, "err", err)
		return fail(http.StatusInternalServerError,
			"%v; restoring the previous state also failed, so reset and import again: %v", cause, err)
	}
	// Caches and derived state follow the restored stores.
	for _, hook := range h.restoreHooks() {
		if err := hook.OnRestore(ctx); err != nil {
			slog.Warn("admin: post-restore hook after undoing an import", "hook", hook.Name(), "err", err)
		}
	}
	return cause
}

func (h *Handler) restoreHooks() []PostRestoreHook {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]PostRestoreHook(nil), h.postRestoreHooks...)
}

// finishImport runs the steps that follow the database commit: the instance
// ID, memory-backed stores, post-restore hooks and data planes.
func (h *Handler) finishImport(ctx context.Context, s *stagedImport, dataPlanes []snapshottypes.DataPlaneSnapshotter, opts importOptions, stateDir string) (map[string]any, error) {
	if id := s.manifest.InstanceID; id != "" && stateDir != "" {
		if opts.newInstance {
			newID, ierr := config.GenerateNewInstanceID(stateDir)
			if ierr != nil {
				return nil, fail(http.StatusInternalServerError, "generate new instance id: %v", ierr)
			}
			slog.Info("admin: import --new-instance; assigned fresh instance id", "old", id, "new", newID)
		} else {
			if ierr := config.WriteInstanceID(stateDir, id); ierr != nil {
				return nil, fail(http.StatusInternalServerError, "write instance id: %v", ierr)
			}
			slog.Info("admin: import preserved snapshot instance id", "id", id)
		}
	}

	restored := len(s.tableStores())
	for _, name := range sortedNames(s.snapshotters) {
		data, ok := s.stores[name]
		if !ok {
			continue
		}
		if rerr := s.snapshotters[name].Restore(ctx, bytes.NewReader(data)); rerr != nil {
			return nil, fail(http.StatusInternalServerError, "restore %s: %v", name, rerr)
		}
		restored++
	}

	for _, hook := range h.restoreHooks() {
		if herr := hook.OnRestore(ctx); herr != nil {
			return nil, fail(http.StatusInternalServerError, "post-restore %s: %v", hook.Name(), herr)
		}
	}

	planes := 0
	if !opts.metadataOnly {
		for _, c := range dataPlanes {
			if derr := c.Restore(ctx, filepath.Join(s.dpDir, c.Name())); derr != nil {
				return nil, fail(http.StatusInternalServerError, "restore dataplane %s: %v", c.Name(), derr)
			}
			planes++
		}
	}

	clock.SetGlobalClock(clock.RealClock{})
	h.mu.Lock()
	h.clockMode = "real"
	h.mu.Unlock()
	result := map[string]any{
		"status":               "imported",
		"stores_restored":      restored,
		"data_planes_restored": planes,
	}
	if s.manifest.Scope != "" {
		result["scope"] = s.manifest.Scope
	}
	return result, nil
}

// resetExceptBlobs runs every resetter. The blob store named by keep is left
// alone: its replacement is published from staging.
func (h *Handler) resetExceptBlobs(ctx context.Context, keep SnapshotBlobStore) {
	h.mu.Lock()
	resetters := append([]Resetter(nil), h.resetters...)
	h.mu.Unlock()
	for _, rs := range resetters {
		if keep != nil && any(rs) == any(keep) {
			continue
		}
		rs.Reset(ctx)
	}
}

func nonEmptyGuard(ctx context.Context, snapshotters map[string]Snapshotter) error {
	var nonEmpty []string
	for _, name := range sortedNames(snapshotters) {
		empty, err := snapshotters[name].IsEmpty(ctx)
		if err != nil {
			return fail(http.StatusInternalServerError, "isempty %s: %v", name, err)
		}
		if !empty {
			nonEmpty = append(nonEmpty, name)
		}
	}
	if len(nonEmpty) == 0 {
		return nil
	}
	e := &NonEmptyStateError{
		Code:           "non_empty_state",
		Message:        "existing state found in stores: " + fmt.Sprintf("%v", nonEmpty) + ". Clear state first using one of:\n  1. POST /_jaiscloud/import?reset_first=true\n  2. POST /_jaiscloud/reset (then retry import)\n  3. Restart the server with --fresh-start",
		NonEmptyStores: nonEmpty,
	}
	return &importError{status: http.StatusConflict, msg: e.Message, body: e}
}

func (h *Handler) dryRun(ctx context.Context, s *stagedImport, dataPlanes []snapshottypes.DataPlaneSnapshotter) (map[string]any, error) {
	if err := s.checkTables(ctx); err != nil {
		return nil, s.rowError(err)
	}
	instanceEmpty := true
	for _, st := range s.snapshotters {
		if empty, _ := st.IsEmpty(ctx); !empty {
			instanceEmpty = false
			break
		}
	}
	dpInfo := map[string]any{}
	dataPlanesValid := true
	for _, c := range dataPlanes {
		info, err := c.InspectSnapshot(ctx, filepath.Join(s.dpDir, c.Name()))
		if err != nil {
			dpInfo[c.Name()] = map[string]any{"valid": false, "error": err.Error()}
			dataPlanesValid = false
			continue
		}
		dpInfo[c.Name()] = info
		if v, ok := info["valid"].(bool); ok && !v {
			dataPlanesValid = false
		}
	}
	return map[string]any{
		"scope":            s.manifest.Scope,
		"dry_run":          true,
		"valid":            dataPlanesValid,
		"schema_version":   s.manifest.Format,
		"cloud":            s.manifest.Cloud,
		"kek_match":        true,
		"stores_parseable": len(s.stores) + len(s.tableStores()),
		"instance_empty":   instanceEmpty,
		"data_planes":      dpInfo,
	}, nil
}

// Import handles POST /_jaiscloud/import — restores state from a snapshot
// archive (see package archive).
//
// Returns 409 if the archive's cloud or KEK fingerprint does not match, or if
// any store already has state. Query params: ?dry_run=true validates only;
// ?reset_first=true replaces existing state; ?metadata_only=true skips data
// planes; ?new_instance=true assigns a fresh instance ID and refuses archives
// containing KMS key material.
func (h *Handler) Import(w http.ResponseWriter, r *http.Request) {
	result, err := h.importArchive(r.Context(), r.Body, importOptionsFrom(r))
	if err != nil {
		// Read the rest of the upload so the client receives the response
		// instead of a broken pipe.
		_, _ = io.Copy(io.Discard, r.Body)
	}
	writeImportResult(w, result, err)
}

func writeImportResult(w http.ResponseWriter, result map[string]any, err error) {
	if err != nil {
		var ie *importError
		if !errors.As(err, &ie) {
			ie = &importError{status: http.StatusInternalServerError, msg: err.Error()}
		}
		slog.Warn("admin: import failed", "status", ie.status, "err", ie.msg)
		if ie.body == nil {
			http.Error(w, ie.msg, ie.status)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(ie.status)
		if err := json.NewEncoder(w).Encode(ie.body); err != nil {
			slog.Warn("admin: import error encode failed", "err", err)
		}
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(result); err != nil {
		slog.Warn("admin: import encode failed", "err", err)
	}
}

// SnapshotRevert handles POST /_jaiscloud/snapshot/{name}/revert
// Query param ?reset_first=true atomically resets then restores.
func (h *Handler) SnapshotRevert(w http.ResponseWriter, r *http.Request) {
	name := chi.URLParam(r, "name")
	if !isValidSnapshotName(name) {
		http.Error(w, "invalid snapshot name", http.StatusBadRequest)
		return
	}

	h.mu.Lock()
	dataDir := h.dataDir
	h.mu.Unlock()

	if dataDir == "" {
		http.Error(w, "snapshot management requires --data-dir to be set", http.StatusPreconditionFailed)
		return
	}

	f, err := os.Open(snapshotTarball(dataDir, name))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			http.Error(w, "snapshot not found: "+name, http.StatusNotFound)
			return
		}
		http.Error(w, "read snapshot: "+err.Error(), http.StatusInternalServerError)
		return
	}
	defer f.Close()

	opts := importOptionsFrom(r)
	opts.dryRun, opts.newInstance = false, false
	result, err := h.importArchive(r.Context(), f, opts)
	writeImportResult(w, result, err)
}

func validDataPlaneComponent(c string) bool {
	if c == "" || len(c) > 64 {
		return false
	}
	for i, r := range c {
		if !((r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_') {
			return false
		}
		if i == 0 && !(r >= 'a' && r <= 'z') {
			return false
		}
	}
	return true
}

// snapshotHasKMSMaterial reports whether the memory-backed KMS store section
// holds keys. Table-backed key rows are tracked while they are staged.
func snapshotHasKMSMaterial(stores map[string][]byte) bool {
	data, ok := stores[keysStore]
	if !ok {
		return false
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return true // fail-safe: unparseable → treat as having material
	}
	return len(raw) > 0
}
