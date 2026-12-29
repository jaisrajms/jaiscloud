package admin

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"jaiscloud/internal/persistence/pgtables"
	"jaiscloud/internal/snapshottypes"
)

const exportAttempts = 5

// beginExport opens the repeatable-read transaction of an export and returns the
// runtime tables to read, by store. Live traffic creates and drops those tables
// (a DynamoDB table's indexes), so each one is locked against being dropped;
// one that is already gone is left out.
func beginExport(ctx context.Context, pool *pgxpool.Pool, snapshotters map[string]Snapshotter) (pgx.Tx, map[string][]string, error) {
	var err error
	for range exportAttempts {
		var tx pgx.Tx
		var tables map[string][]string
		if tx, tables, err = tryBeginExport(ctx, pool, snapshotters); err == nil {
			return tx, tables, nil
		}
		// A deadlock with concurrent table creation is worth another try.
		var pg *pgconn.PgError
		if !errors.As(err, &pg) || pg.Code != "40P01" {
			break
		}
	}
	return nil, nil, fmt.Errorf("begin snapshot transaction: %w", err)
}

func runtimeTables(ctx context.Context, tx pgx.Tx, snapshotters map[string]Snapshotter) (map[string][]string, error) {
	out := map[string][]string{}
	for _, name := range sortedNames(snapshotters) {
		ts, ok := snapshotters[name].(snapshottypes.TableStore)
		if !ok {
			continue
		}
		if d := ts.SnapshotSchema().Dynamic; d != nil {
			tables, err := d.List(ctx, tx)
			if err != nil {
				return nil, err
			}
			out[name] = tables
		}
	}
	return out, nil
}

// lockTable takes the weakest lock, which only blocks dropping or altering the
// table. It reports false when the table no longer exists.
func lockTable(ctx context.Context, tx pgx.Tx, name string) (bool, error) {
	err := pgx.BeginFunc(ctx, tx, func(sp pgx.Tx) error {
		_, err := sp.Exec(ctx, "LOCK TABLE "+pgtables.Identifier(name)+" IN ACCESS SHARE MODE")
		return err
	})
	var pg *pgconn.PgError
	if errors.As(err, &pg) && pg.Code == "42P01" {
		return false, nil
	}
	return err == nil, err
}

func tryBeginExport(ctx context.Context, pool *pgxpool.Pool, snapshotters map[string]Snapshotter) (_ pgx.Tx, _ map[string][]string, err error) {
	// Listed outside the export transaction: locks must precede its snapshot,
	// which the first query takes.
	var before map[string][]string
	if err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		before, err = runtimeTables(ctx, tx, snapshotters)
		return err
	}); err != nil {
		return nil, nil, err
	}

	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, nil, err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback(context.WithoutCancel(ctx))
		}
	}()
	if err = pgtables.SessionSettings(ctx, tx); err != nil {
		return nil, nil, err
	}
	locked := map[string]bool{}
	lockAll := func(tables map[string][]string) error {
		for _, names := range tables {
			for _, name := range names {
				if locked[name] {
					continue
				}
				ok, err := lockTable(ctx, tx, name)
				if err != nil {
					return err
				}
				locked[name] = ok
			}
		}
		return nil
	}
	if err = lockAll(before); err != nil {
		return nil, nil, err
	}
	current, err := runtimeTables(ctx, tx, snapshotters)
	if err != nil {
		return nil, nil, err
	}
	if err = lockAll(current); err != nil {
		return nil, nil, err
	}
	for store, names := range current {
		kept := names[:0]
		for _, name := range names {
			if locked[name] {
				kept = append(kept, name)
			}
		}
		current[store] = kept
	}
	return tx, current, nil
}
