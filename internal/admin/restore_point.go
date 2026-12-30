package admin

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"jaiscloud/internal/config"
	"jaiscloud/internal/persistence/pgtables"
	"jaiscloud/internal/snapshottypes"
)

// restorePoint is the state of the instance just before an import changes it.
// Resetters and store restores write on their own connections, outside the
// import transaction, so this is what makes a failed import undo them.
//
// Table rows are copied inside PostgreSQL, memory-backed stores are written to
// disk. Blobs are not copied: their replacement is reversible until the import
// is finished. Data planes cannot be captured.
type restorePoint struct {
	conn   *pgxpool.Conn // owns the temporary copies
	tables []savedTable
	copied map[string]bool
	// dynamic lists the schemas whose runtime tables have to be recreated.
	dynamic []*pgtables.Dynamic

	dir    string
	stores []savedStore

	stateDir   string
	instanceID []byte // nil when there was none
}

type savedTable struct {
	name, temp string
	dynamic    *pgtables.Dynamic
}

type savedStore struct {
	name  string
	store Snapshotter
	path  string
}

func takeRestorePoint(ctx context.Context, snapshotters map[string]Snapshotter, stateDir string) (rp *restorePoint, err error) {
	dir, err := os.MkdirTemp("", "jaiscloud-restore-point-")
	if err != nil {
		return nil, fmt.Errorf("restore point: %w", err)
	}
	rp = &restorePoint{dir: dir, copied: map[string]bool{}, stateDir: stateDir}
	defer func() {
		if err != nil {
			rp.close(ctx)
		}
	}()
	if stateDir != "" {
		if data, rerr := os.ReadFile(filepath.Join(stateDir, "instance-id")); rerr == nil {
			rp.instanceID = data
		}
	}

	for i, name := range sortedNames(snapshotters) {
		s := snapshotters[name]
		if _, table := s.(snapshottypes.TableStore); table {
			continue
		}
		path := filepath.Join(dir, fmt.Sprintf("%d.json", i))
		if err := snapshotToFile(ctx, s, path); err != nil {
			return nil, fmt.Errorf("restore point %s: %w", name, err)
		}
		rp.stores = append(rp.stores, savedStore{name: name, store: s, path: path})
	}

	pool := tablePool(snapshotters)
	if pool == nil {
		return rp, nil
	}
	if rp.conn, err = pool.Acquire(ctx); err != nil {
		return nil, fmt.Errorf("restore point: %w", err)
	}
	for _, name := range sortedNames(snapshotters) {
		ts, ok := snapshotters[name].(snapshottypes.TableStore)
		if !ok {
			continue
		}
		schema := ts.SnapshotSchema()
		for _, t := range schema.Tables {
			if err := rp.copyTable(ctx, t.Name, nil); err != nil {
				return nil, err
			}
		}
		if schema.Dynamic == nil {
			continue
		}
		rp.dynamic = append(rp.dynamic, schema.Dynamic)
		var runtime []string
		if err := pgx.BeginFunc(ctx, rp.conn, func(tx pgx.Tx) error {
			runtime, err = schema.Dynamic.List(ctx, tx)
			return err
		}); err != nil {
			return nil, fmt.Errorf("restore point: %w", err)
		}
		for _, t := range runtime {
			if err := rp.copyTable(ctx, t, schema.Dynamic); err != nil {
				return nil, err
			}
		}
	}
	return rp, nil
}

func snapshotToFile(ctx context.Context, s Snapshotter, path string) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := s.Snapshot(ctx, f); err != nil {
		return err
	}
	return f.Close()
}

// copyTable copies one table, once: several stores may share it.
func (rp *restorePoint) copyTable(ctx context.Context, name string, dynamic *pgtables.Dynamic) error {
	if rp.copied[name] {
		return nil
	}
	temp := fmt.Sprintf("jc_restore_point_%d", len(rp.tables))
	// A copy left on this pooled connection by an earlier import is stale.
	for _, stmt := range []string{
		"DROP TABLE IF EXISTS " + temp,
		"CREATE TEMP TABLE " + temp + " AS SELECT * FROM " + pgtables.Identifier(name),
	} {
		if _, err := rp.conn.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("restore point %s: %w", name, err)
		}
	}
	rp.copied[name] = true
	rp.tables = append(rp.tables, savedTable{name: name, temp: temp, dynamic: dynamic})
	return nil
}

// restore puts the saved state back. It tries every part even if one fails.
// The import transaction must already have ended.
func (rp *restorePoint) restore(ctx context.Context) error {
	var errs []error
	if rp.conn != nil {
		if err := pgx.BeginFunc(ctx, rp.conn, func(tx pgx.Tx) error { return rp.restoreTables(ctx, tx) }); err != nil {
			errs = append(errs, fmt.Errorf("tables: %w", err))
		}
	}
	for _, s := range rp.stores {
		if err := restoreFromFile(ctx, s.store, s.path); err != nil {
			errs = append(errs, fmt.Errorf("store %s: %w", s.name, err))
		}
	}
	if rp.stateDir != "" {
		var err error
		if rp.instanceID != nil {
			err = config.WriteInstanceID(rp.stateDir, strings.TrimSpace(string(rp.instanceID)))
		} else if err = os.Remove(filepath.Join(rp.stateDir, "instance-id")); errors.Is(err, os.ErrNotExist) {
			err = nil
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("instance id: %w", err))
		}
	}
	return errors.Join(errs...)
}

func restoreFromFile(ctx context.Context, s Snapshotter, path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return s.Restore(ctx, io.Reader(f))
}

func (rp *restorePoint) restoreTables(ctx context.Context, tx pgx.Tx) error {
	for _, d := range rp.dynamic {
		current, err := d.List(ctx, tx)
		if err != nil {
			return err
		}
		for _, name := range current {
			if err := pgtables.Drop(ctx, tx, name); err != nil {
				return err
			}
		}
	}
	// Referencing tables were saved after the tables they reference.
	for i := len(rp.tables) - 1; i >= 0; i-- {
		if rp.tables[i].dynamic == nil {
			if err := pgtables.Clear(ctx, tx, rp.tables[i].name); err != nil {
				return err
			}
		}
	}
	for _, t := range rp.tables {
		if t.dynamic != nil {
			if err := t.dynamic.Create(ctx, tx, t.name); err != nil {
				return err
			}
		}
		if err := pgtables.CopyBack(ctx, tx, t.name, t.temp); err != nil {
			return err
		}
	}
	return nil
}

// close discards the saved state.
func (rp *restorePoint) close(ctx context.Context) {
	if rp.conn != nil {
		for _, t := range rp.tables {
			if _, err := rp.conn.Exec(context.WithoutCancel(ctx), "DROP TABLE IF EXISTS "+t.temp); err != nil {
				slog.Warn("admin: drop restore point copy", "table", t.temp, "err", err)
				break
			}
		}
		rp.conn.Release()
		rp.conn = nil
	}
	if err := os.RemoveAll(rp.dir); err != nil {
		slog.Warn("admin: remove restore point", "dir", rp.dir, "err", err)
	}
}
