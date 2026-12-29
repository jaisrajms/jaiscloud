package dynamodb

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresDynamoDBItemStore implements DynamoDBItemStore against PostgreSQL.
// Main item data lives in jc_dynamodb_items (legacy global table).
// Per-table GSI/LSI index rows live in jc_dt_{suffix}_gsi and jc_dt_{suffix}_lsi.
type PostgresDynamoDBItemStore struct {
	pool *pgxpool.Pool
}

func NewPostgresDynamoDBItemStore(pool *pgxpool.Pool) *PostgresDynamoDBItemStore {
	return &PostgresDynamoDBItemStore{pool: pool}
}

// pgSuffix builds the per-DDB-table physical-table suffix.
// The hash includes account+region+tableName so two accounts using
// the same DDB table name get distinct physical tables.
func pgSuffix(account, region, tableName string) string {
	h := sha256.Sum256([]byte(account + ":" + region + ":" + tableName))
	return hex.EncodeToString(h[:])[:12]
}

func hashKey(table string, item map[string]any) string {
	b, _ := json.Marshal(item)
	return fmt.Sprintf("%x", sha256.Sum256([]byte(table+":"+string(b))))
}

// ─── Data-plane methods ───────────────────────────────────────────────────────

func (s *PostgresDynamoDBItemStore) PutItem(ctx context.Context, account, region, table, pkHash string, item map[string]any, cond ConditionSpec) (map[string]any, error) {
	h := pkHash
	if h == "" {
		h = hashKey(table, item)
	}
	var oldItem map[string]any
	if cond.ConditionExpression != "" || cond.ReturnValues == "ALL_OLD" {
		oldItem, _ = s.GetItem(ctx, account, region, table, h)
		if cond.ConditionExpression != "" {
			existing := oldItem
			if existing == nil {
				existing = map[string]any{}
			}
			ok, err := matchesFilter(existing, cond.ConditionExpression, cond.ExpressionAttributeNames, cond.ExpressionAttributeValues)
			if err != nil {
				return nil, err
			}
			if !ok {
				return nil, &conditionFailedError{}
			}
		}
	}
	raw, _ := json.Marshal(item)
	_, err := s.pool.Exec(ctx, `
		INSERT INTO jc_dynamodb_items (account_id, region, table_name, pk_hash, item)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (account_id, region, table_name, pk_hash) DO UPDATE
			SET item=$5, updated_at=now()
	`, account, region, table, h, json.RawMessage(raw))
	if err != nil {
		return nil, err
	}
	// Maintain GSI/LSI index rows when schema is available.
	if cond.Schema != nil {
		if upsertErr := s.upsertIndexRows(ctx, account, region, table, h, item, cond.Schema); upsertErr != nil {
			return nil, fmt.Errorf("index maintenance failed for table %s: %w", table, upsertErr)
		}
	}
	if cond.ReturnValues == "ALL_OLD" {
		return oldItem, nil
	}
	return nil, nil
}

func (s *PostgresDynamoDBItemStore) GetItem(ctx context.Context, account, region, table, pkHash string) (map[string]any, error) {
	var raw []byte
	err := s.pool.QueryRow(ctx, `
		SELECT item FROM jc_dynamodb_items WHERE account_id=$1 AND region=$2 AND table_name=$3 AND pk_hash=$4
	`, account, region, table, pkHash).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var item map[string]any
	return item, json.Unmarshal(raw, &item)
}

func (s *PostgresDynamoDBItemStore) DeleteItem(ctx context.Context, account, region, table, pkHash string, cond ConditionSpec) (map[string]any, error) {
	var oldItem map[string]any
	if cond.ConditionExpression != "" || cond.ReturnValues == "ALL_OLD" || cond.Schema != nil {
		oldItem, _ = s.GetItem(ctx, account, region, table, pkHash)
		if cond.ConditionExpression != "" {
			existing := oldItem
			if existing == nil {
				existing = map[string]any{}
			}
			ok, err := matchesFilter(existing, cond.ConditionExpression, cond.ExpressionAttributeNames, cond.ExpressionAttributeValues)
			if err != nil {
				return nil, err
			}
			if !ok {
				return nil, &conditionFailedError{}
			}
		}
	}
	if cond.Schema != nil {
		s.deleteIndexRows(ctx, account, region, table, pkHash)
	}
	_, err := s.pool.Exec(ctx, `
		DELETE FROM jc_dynamodb_items WHERE account_id=$1 AND region=$2 AND table_name=$3 AND pk_hash=$4
	`, account, region, table, pkHash)
	if err != nil {
		return nil, err
	}
	if cond.ReturnValues == "ALL_OLD" {
		return oldItem, nil
	}
	return nil, nil
}

func (s *PostgresDynamoDBItemStore) UpdateItem(ctx context.Context, account, region, table, pkHash string, item map[string]any, spec UpdateSpec) (map[string]any, error) {
	existing, err := s.GetItem(ctx, account, region, table, pkHash)
	if err != nil {
		return nil, err
	}
	if spec.ConditionExpression != "" {
		check := existing
		if check == nil {
			check = map[string]any{}
		}
		ok, err := matchesFilter(check, spec.ConditionExpression, spec.ExpressionAttributeNames, spec.ExpressionAttributeValues)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, &conditionFailedError{}
		}
	}
	if existing == nil {
		existing = copyItem(item)
	}
	if spec.UpdateExpression != "" {
		if err := applyUpdateExpression(existing, spec.UpdateExpression, spec.ExpressionAttributeNames, spec.ExpressionAttributeValues); err != nil {
			return nil, err
		}
	} else {
		for k, v := range item {
			existing[k] = v
		}
	}
	// PutItem will maintain indexes via cond.Schema.
	putCond := ConditionSpec{Schema: spec.Schema}
	if _, err := s.PutItem(ctx, account, region, table, pkHash, existing, putCond); err != nil {
		return nil, err
	}
	return existing, nil
}

func (s *PostgresDynamoDBItemStore) Query(ctx context.Context, account, region, table string, q QuerySpec) ([]map[string]any, int, string, error) {
	if q.IndexSchema != nil {
		return s.queryIndex(ctx, account, region, table, q)
	}
	rows, err := s.pool.Query(ctx, `
		SELECT item FROM jc_dynamodb_items WHERE account_id=$1 AND region=$2 AND table_name=$3 ORDER BY pk_hash
	`, account, region, table)
	if err != nil {
		return nil, 0, "", err
	}
	defer rows.Close()
	return s.filterRows(rows, q.KeyConditionExpression, q.FilterExpression, q.ExpressionAttributeNames, q.ExpressionAttributeValues, q.ExclusiveStartKey, q.Limit)
}

func (s *PostgresDynamoDBItemStore) Scan(ctx context.Context, account, region, table string, sc ScanSpec) ([]map[string]any, int, string, error) {
	if sc.IndexSchema != nil {
		return s.scanIndex(ctx, account, region, table, sc)
	}
	rows, err := s.pool.Query(ctx, `
		SELECT item FROM jc_dynamodb_items WHERE account_id=$1 AND region=$2 AND table_name=$3 ORDER BY pk_hash
	`, account, region, table)
	if err != nil {
		return nil, 0, "", err
	}
	defer rows.Close()
	return s.filterRows(rows, "", sc.FilterExpression, sc.ExpressionAttributeNames, sc.ExpressionAttributeValues, sc.ExclusiveStartKey, sc.Limit)
}

func (s *PostgresDynamoDBItemStore) filterRows(rows pgx.Rows, keyExpr, filterExpr string, names map[string]string, values map[string]any, exclusiveStartKey string, limit int) ([]map[string]any, int, string, error) {
	// Collect items matching key condition.
	var keyMatched []map[string]any
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, 0, "", err
		}
		var item map[string]any
		if err := json.Unmarshal(raw, &item); err != nil {
			continue
		}
		ok, err := matchesKeyCondition(item, keyExpr, names, values)
		if err != nil {
			return nil, 0, "", err
		}
		if !ok {
			continue
		}
		keyMatched = append(keyMatched, item)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, "", err
	}

	// Paginate on key-condition-matched items; scannedCount = items in page.
	page := paginateItems(keyMatched, exclusiveStartKey, limit)
	scannedCount := len(page)

	var lastKey string
	if limit > 0 && len(page) == limit {
		b, _ := json.Marshal(page[len(page)-1])
		lastKey = string(b)
	}

	// Apply FilterExpression on the page.
	var result []map[string]any
	for _, item := range page {
		if filterExpr == "" {
			result = append(result, item)
			continue
		}
		ok, err := matchesFilter(item, filterExpr, names, values)
		if err != nil {
			return nil, 0, "", err
		}
		if ok {
			result = append(result, item)
		}
	}
	if result == nil {
		result = []map[string]any{}
	}
	return result, scannedCount, lastKey, nil
}

func (s *PostgresDynamoDBItemStore) BatchWriteItems(ctx context.Context, account, region string, reqs []BatchWriteRequest) ([]BatchWriteRequest, error) {
	for _, req := range reqs {
		if req.PutItem != nil {
			cond := ConditionSpec{Schema: req.Schema}
			if _, err := s.PutItem(ctx, account, region, req.Table, req.PutHash, req.PutItem, cond); err != nil {
				return nil, err
			}
		} else if req.DeleteKey != nil {
			h := req.DeleteHash
			if h == "" {
				h = hashKey(req.Table, req.DeleteKey)
			}
			deleteCond := ConditionSpec{Schema: req.Schema}
			if _, err := s.DeleteItem(ctx, account, region, req.Table, h, deleteCond); err != nil {
				return nil, err
			}
		}
	}
	return nil, nil
}

func (s *PostgresDynamoDBItemStore) BatchGetItems(ctx context.Context, account, region string, reqs []BatchGetRequest) (map[string][]map[string]any, error) {
	result := make(map[string][]map[string]any)
	for _, req := range reqs {
		for _, key := range req.Keys {
			h := itemPKHash(key)
			item, err := s.GetItem(ctx, account, region, req.Table, h)
			if err != nil {
				return nil, err
			}
			if item != nil {
				result[req.Table] = append(result[req.Table], item)
			}
		}
	}
	return result, nil
}

// isSerializationFailure returns true when err is a PostgreSQL serialization
// failure (SQLSTATE 40001 — could not serialize access).
func isSerializationFailure(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == "40001"
	}
	return false
}

// TransactWriteItems runs all condition checks and writes in a single Serializable transaction.
// SELECT ... FOR UPDATE locks each row during condition evaluation to prevent TOCTOU races.
// A PostgreSQL serialization failure (40001) is surfaced as TransactionConflict.
func (s *PostgresDynamoDBItemStore) TransactWriteItems(ctx context.Context, account, region string, ops []TransactWriteOp) ([]CancellationReason, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable})
	if err != nil {
		if isSerializationFailure(err) {
			reasons := make([]CancellationReason, len(ops))
			for i := range reasons {
				reasons[i] = CancellationReason{Code: CancelCodeTransactionConflict, Message: "Transaction conflict"}
			}
			return reasons, nil
		}
		return nil, err
	}
	defer tx.Rollback(ctx)

	// Phase 1: evaluate all conditions under SELECT … FOR UPDATE.
	reasons := make([]CancellationReason, len(ops))
	anyFailed := false
	for i, op := range ops {
		var raw []byte
		err := tx.QueryRow(ctx,
			`SELECT item FROM jc_dynamodb_items WHERE account_id=$1 AND region=$2 AND table_name=$3 AND pk_hash=$4 FOR UPDATE`,
			account, region, op.Table, op.PKHash,
		).Scan(&raw)
		var item map[string]any
		if err == nil {
			json.Unmarshal(raw, &item)
		} else if !errors.Is(err, pgx.ErrNoRows) {
			if isSerializationFailure(err) {
				// Populate all remaining reasons as TransactionConflict.
				for j := range reasons {
					reasons[j] = CancellationReason{Code: CancelCodeTransactionConflict, Message: "Transaction conflict"}
				}
				return reasons, nil
			}
			return nil, err
		}
		if item == nil {
			item = map[string]any{}
		}
		condExpr := op.Cond.ConditionExpression
		if condExpr != "" {
			ok, ferr := matchesFilter(item, condExpr, op.Cond.ExpressionAttributeNames, op.Cond.ExpressionAttributeValues)
			if ferr != nil {
				return nil, ferr
			}
			if !ok {
				reason := CancellationReason{Code: CancelCodeConditionalCheckFailed, Message: "The conditional request failed"}
				if op.ReturnValuesOnConditionCheckFailure == "ALL_OLD" && len(raw) > 0 {
					// Attach the current item that was just fetched.
					var cur map[string]any
					if json.Unmarshal(raw, &cur) == nil {
						reason.Item = cur
					}
				}
				reasons[i] = reason
				anyFailed = true
				continue
			}
		}
		reasons[i] = CancellationReason{Code: CancelCodeNone}
	}
	if anyFailed {
		return reasons, nil
	}

	// Phase 2: apply all writes within the same transaction.
	for _, op := range ops {
		switch op.Type {
		case "Put":
			raw, _ := json.Marshal(op.Item)
			if _, err := tx.Exec(ctx, `
				INSERT INTO jc_dynamodb_items (account_id, region, table_name, pk_hash, item)
				VALUES ($1, $2, $3, $4, $5)
				ON CONFLICT (account_id, region, table_name, pk_hash) DO UPDATE
					SET item=$5, updated_at=now()
			`, account, region, op.Table, op.PKHash, json.RawMessage(raw)); err != nil {
				if isSerializationFailure(err) {
					for j := range reasons {
						reasons[j] = CancellationReason{Code: CancelCodeTransactionConflict, Message: "Transaction conflict"}
					}
					return reasons, nil
				}
				return nil, err
			}
		case "Delete":
			if _, err := tx.Exec(ctx, `
				DELETE FROM jc_dynamodb_items WHERE account_id=$1 AND region=$2 AND table_name=$3 AND pk_hash=$4
			`, account, region, op.Table, op.PKHash); err != nil {
				if isSerializationFailure(err) {
					for j := range reasons {
						reasons[j] = CancellationReason{Code: CancelCodeTransactionConflict, Message: "Transaction conflict"}
					}
					return reasons, nil
				}
				return nil, err
			}
		case "Update":
			var existingRaw []byte
			err := tx.QueryRow(ctx,
				`SELECT item FROM jc_dynamodb_items WHERE account_id=$1 AND region=$2 AND table_name=$3 AND pk_hash=$4`,
				account, region, op.Table, op.PKHash,
			).Scan(&existingRaw)
			var existing map[string]any
			if err == nil {
				json.Unmarshal(existingRaw, &existing)
			} else if !errors.Is(err, pgx.ErrNoRows) {
				if isSerializationFailure(err) {
					for j := range reasons {
						reasons[j] = CancellationReason{Code: CancelCodeTransactionConflict, Message: "Transaction conflict"}
					}
					return reasons, nil
				}
				return nil, err
			}
			if existing == nil {
				existing = copyItem(op.Key)
			}
			if op.Update.UpdateExpression != "" {
				if err := applyUpdateExpression(existing, op.Update.UpdateExpression, op.Update.ExpressionAttributeNames, op.Update.ExpressionAttributeValues); err != nil {
					return nil, err
				}
			} else {
				for k, v := range op.Item {
					existing[k] = v
				}
			}
			raw, _ := json.Marshal(existing)
			if _, err := tx.Exec(ctx, `
				INSERT INTO jc_dynamodb_items (account_id, region, table_name, pk_hash, item)
				VALUES ($1, $2, $3, $4, $5)
				ON CONFLICT (account_id, region, table_name, pk_hash) DO UPDATE
					SET item=$5, updated_at=now()
			`, account, region, op.Table, op.PKHash, json.RawMessage(raw)); err != nil {
				if isSerializationFailure(err) {
					for j := range reasons {
						reasons[j] = CancellationReason{Code: CancelCodeTransactionConflict, Message: "Transaction conflict"}
					}
					return reasons, nil
				}
				return nil, err
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		if isSerializationFailure(err) {
			for j := range reasons {
				reasons[j] = CancellationReason{Code: CancelCodeTransactionConflict, Message: "Transaction conflict"}
			}
			return reasons, nil
		}
		return nil, err
	}
	return nil, nil
}

func (s *PostgresDynamoDBItemStore) Reset(ctx context.Context) {
	s.pool.Exec(ctx, `DELETE FROM jc_dynamodb_items`)
	// Drop all per-table index tables created by CreateTableSchema.
	rows, err := s.pool.Query(ctx, `
		SELECT tablename FROM pg_tables
		WHERE schemaname=current_schema() AND tablename LIKE 'jc_dt_%'
	`)
	if err != nil {
		return
	}
	var names []string
	for rows.Next() {
		var n string
		if rows.Scan(&n) == nil {
			names = append(names, n)
		}
	}
	rows.Close()
	for _, n := range names {
		s.pool.Exec(ctx, fmt.Sprintf(`DROP TABLE IF EXISTS %s`, n))
	}
}

func (s *PostgresDynamoDBItemStore) ResetScope(account, region string) {
	ctx := context.Background()
	s.dropIndexTables(ctx, account, region)
	s.pool.Exec(ctx, `DELETE FROM jc_dynamodb_items WHERE account_id=$1 AND region=$2`, account, region)
}

func (s *PostgresDynamoDBItemStore) ResetAccount(account string) {
	ctx := context.Background()
	rows, err := s.pool.Query(ctx,
		`SELECT DISTINCT region, table_name FROM jc_dynamodb_items WHERE account_id=$1`, account)
	if err == nil {
		type entry struct{ region, table string }
		var entries []entry
		for rows.Next() {
			var e entry
			if rows.Scan(&e.region, &e.table) == nil {
				entries = append(entries, e)
			}
		}
		rows.Close()
		for _, e := range entries {
			suffix := pgSuffix(account, e.region, e.table)
			s.pool.Exec(ctx, fmt.Sprintf(`DROP TABLE IF EXISTS jc_dt_%s_lsi`, suffix))
			s.pool.Exec(ctx, fmt.Sprintf(`DROP TABLE IF EXISTS jc_dt_%s_gsi`, suffix))
		}
	}
	s.pool.Exec(ctx, `DELETE FROM jc_dynamodb_items WHERE account_id=$1`, account)
}

// dropIndexTables drops all GSI/LSI index tables for items in the given (account, region).
func (s *PostgresDynamoDBItemStore) dropIndexTables(ctx context.Context, account, region string) {
	rows, err := s.pool.Query(ctx,
		`SELECT DISTINCT table_name FROM jc_dynamodb_items WHERE account_id=$1 AND region=$2`,
		account, region)
	if err != nil {
		return
	}
	var tables []string
	for rows.Next() {
		var n string
		if rows.Scan(&n) == nil {
			tables = append(tables, n)
		}
	}
	rows.Close()
	for _, t := range tables {
		suffix := pgSuffix(account, region, t)
		s.pool.Exec(ctx, fmt.Sprintf(`DROP TABLE IF EXISTS jc_dt_%s_lsi`, suffix))
		s.pool.Exec(ctx, fmt.Sprintf(`DROP TABLE IF EXISTS jc_dt_%s_gsi`, suffix))
	}
}

// ─── Table-lifecycle methods ──────────────────────────────────────────────────

// CreateTableSchema creates GSI and LSI index tables for a DynamoDB table.
func (s *PostgresDynamoDBItemStore) CreateTableSchema(ctx context.Context, account, region string, schema TableSchema) error {
	_, err := s.pool.Exec(ctx, indexTableDDL(pgSuffix(account, region, schema.TableName)))
	return err
}

// indexTableDDL creates the GSI and LSI index tables of one DynamoDB table.
func indexTableDDL(suffix string) string {
	main := "jc_dt_" + suffix
	return fmt.Sprintf(`
CREATE TABLE IF NOT EXISTS %s_gsi (
    index_name TEXT NOT NULL,
    gsi_pk_val TEXT NOT NULL,
    gsi_sk_val TEXT NOT NULL DEFAULT '',
    gsi_sk_num NUMERIC,
    pk_hash    TEXT NOT NULL,
    PRIMARY KEY (index_name, pk_hash)
);
CREATE INDEX IF NOT EXISTS %s_gsi_q ON %s_gsi (index_name, gsi_pk_val, gsi_sk_val);
CREATE TABLE IF NOT EXISTS %s_lsi (
    index_name TEXT NOT NULL,
    pk_val     TEXT NOT NULL,
    lsi_sk_val TEXT NOT NULL DEFAULT '',
    lsi_sk_num NUMERIC,
    pk_hash    TEXT NOT NULL,
    PRIMARY KEY (index_name, pk_hash)
);
CREATE INDEX IF NOT EXISTS %s_lsi_q ON %s_lsi (index_name, pk_val, lsi_sk_val);
`, main, main, main, main, main, main)
}

// DropTableSchema drops per-table index tables and removes items from jc_dynamodb_items.
func (s *PostgresDynamoDBItemStore) DropTableSchema(ctx context.Context, account, region, tableName string) error {
	suffix := pgSuffix(account, region, tableName)
	main := "jc_dt_" + suffix
	ddl := fmt.Sprintf(`
DROP TABLE IF EXISTS %s_lsi;
DROP TABLE IF EXISTS %s_gsi;
`, main, main)
	if _, err := s.pool.Exec(ctx, ddl); err != nil {
		return err
	}
	_, err := s.pool.Exec(ctx, `DELETE FROM jc_dynamodb_items WHERE account_id=$1 AND region=$2 AND table_name=$3`, account, region, tableName)
	return err
}

// AddGSI backfills GSI index rows from existing items in jc_dynamodb_items.
func (s *PostgresDynamoDBItemStore) AddGSI(ctx context.Context, account, region, tableName string, schema TableSchema, idx IndexDef) error {
	suffix := pgSuffix(account, region, tableName)
	gsiTable := "jc_dt_" + suffix + "_gsi"

	rows, err := s.pool.Query(ctx, `SELECT pk_hash, item FROM jc_dynamodb_items WHERE account_id=$1 AND region=$2 AND table_name=$3`, account, region, tableName)
	if err != nil {
		return err
	}
	defer rows.Close()

	type gsiRow struct {
		indexName string
		pkVal     string
		skVal     string
		skNum     *float64
		pkHash    string
	}

	const batchSize = 200
	batch := make([]gsiRow, 0, batchSize)

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		placeholders := make([]string, 0, len(batch))
		args := make([]any, 0, len(batch)*5)
		for i, r := range batch {
			base := i * 5
			placeholders = append(placeholders, fmt.Sprintf("($%d,$%d,$%d,$%d,$%d)", base+1, base+2, base+3, base+4, base+5))
			args = append(args, r.indexName, r.pkVal, r.skVal, r.skNum, r.pkHash)
		}
		_, err := s.pool.Exec(ctx, fmt.Sprintf(
			`INSERT INTO %s (index_name, gsi_pk_val, gsi_sk_val, gsi_sk_num, pk_hash) VALUES %s
			 ON CONFLICT (index_name, pk_hash) DO UPDATE
			   SET gsi_pk_val=EXCLUDED.gsi_pk_val, gsi_sk_val=EXCLUDED.gsi_sk_val, gsi_sk_num=EXCLUDED.gsi_sk_num`,
			gsiTable, strings.Join(placeholders, ",")), args...)
		batch = batch[:0]
		return err
	}

	for rows.Next() {
		var pkHash string
		var raw []byte
		if err := rows.Scan(&pkHash, &raw); err != nil {
			continue
		}
		var item map[string]any
		if err := json.Unmarshal(raw, &item); err != nil {
			continue
		}
		gsiPKVal, ok := AttrVal(item[idx.PKAttr])
		if !ok {
			continue
		}
		gsiSKVal := ""
		var gsiSKNum *float64
		if idx.SKAttr != "" {
			gsiSKVal, _ = AttrVal(item[idx.SKAttr])
			if idx.SKType == "N" {
				if n, ok2 := ParseNumeric(item[idx.SKAttr]); ok2 {
					gsiSKNum = &n
				}
			}
		}
		batch = append(batch, gsiRow{idx.IndexName, gsiPKVal, gsiSKVal, gsiSKNum, pkHash})
		if len(batch) >= batchSize {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return flush()
}

// DeleteGSI removes all rows for the named GSI.
func (s *PostgresDynamoDBItemStore) DeleteGSI(ctx context.Context, account, region, tableName string, schema TableSchema, indexName string) error {
	suffix := pgSuffix(account, region, tableName)
	gsiTable := "jc_dt_" + suffix + "_gsi"
	_, err := s.pool.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE index_name=$1`, gsiTable), indexName)
	return err
}

// ─── Index write helpers ──────────────────────────────────────────────────────

func (s *PostgresDynamoDBItemStore) upsertIndexRows(ctx context.Context, account, region, table, pkHash string, item map[string]any, schema *TableSchema) error {
	if schema == nil {
		return nil
	}
	suffix := pgSuffix(account, region, table)
	main := "jc_dt_" + suffix

	s.pool.Exec(ctx, fmt.Sprintf(`DELETE FROM %s_gsi WHERE pk_hash=$1`, main), pkHash)
	s.pool.Exec(ctx, fmt.Sprintf(`DELETE FROM %s_lsi WHERE pk_hash=$1`, main), pkHash)

	for _, gsi := range schema.GSIs {
		gsiPKVal, ok := AttrVal(item[gsi.PKAttr])
		if !ok {
			continue
		}
		gsiSKVal := ""
		var gsiSKNum *float64
		if gsi.SKAttr != "" {
			gsiSKVal, _ = AttrVal(item[gsi.SKAttr])
			if gsi.SKType == "N" {
				if n, ok2 := ParseNumeric(item[gsi.SKAttr]); ok2 {
					gsiSKNum = &n
				}
			}
		}
		_, err := s.pool.Exec(ctx, fmt.Sprintf(`
			INSERT INTO %s_gsi (index_name, gsi_pk_val, gsi_sk_val, gsi_sk_num, pk_hash)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (index_name, pk_hash) DO UPDATE
				SET gsi_pk_val=$2, gsi_sk_val=$3, gsi_sk_num=$4
		`, main), gsi.IndexName, gsiPKVal, gsiSKVal, gsiSKNum, pkHash)
		if err != nil {
			return err
		}
	}

	pkVal, _ := AttrVal(item[schema.PKAttr])
	for _, lsi := range schema.LSIs {
		lsiSKVal := ""
		var lsiSKNum *float64
		if lsi.SKAttr != "" {
			lsiSKVal, _ = AttrVal(item[lsi.SKAttr])
			if lsi.SKType == "N" {
				if n, ok2 := ParseNumeric(item[lsi.SKAttr]); ok2 {
					lsiSKNum = &n
				}
			}
		}
		_, err := s.pool.Exec(ctx, fmt.Sprintf(`
			INSERT INTO %s_lsi (index_name, pk_val, lsi_sk_val, lsi_sk_num, pk_hash)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (index_name, pk_hash) DO UPDATE
				SET pk_val=$2, lsi_sk_val=$3, lsi_sk_num=$4
		`, main), lsi.IndexName, pkVal, lsiSKVal, lsiSKNum, pkHash)
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *PostgresDynamoDBItemStore) deleteIndexRows(ctx context.Context, account, region, table, pkHash string) {
	suffix := pgSuffix(account, region, table)
	main := "jc_dt_" + suffix
	s.pool.Exec(ctx, fmt.Sprintf(`DELETE FROM %s_gsi WHERE pk_hash=$1`, main), pkHash)
	s.pool.Exec(ctx, fmt.Sprintf(`DELETE FROM %s_lsi WHERE pk_hash=$1`, main), pkHash)
}

// ─── Index query helpers ──────────────────────────────────────────────────────

func (s *PostgresDynamoDBItemStore) queryIndex(ctx context.Context, account, region, table string, q QuerySpec) ([]map[string]any, int, string, error) {
	idx := q.IndexSchema
	suffix := pgSuffix(account, region, table)
	main := "jc_dt_" + suffix

	var pkHashes []string
	var err error

	lsiOrder := lsiSortOrder(idx)
	gsiOrder := gsiSortOrder(idx)

	if idx.IsLSI {
		pkVal, _ := extractEqValue(q.KeyConditionExpression, idx.PKAttr, q.ExpressionAttributeNames, q.ExpressionAttributeValues)
		if pkVal == "" {
			pkHashes, err = s.collectPKHashes(ctx,
				fmt.Sprintf(`SELECT pk_hash FROM %s_lsi WHERE index_name=$1 ORDER BY %s`, main, lsiOrder),
				idx.IndexName)
		} else {
			pkHashes, err = s.collectPKHashes(ctx,
				fmt.Sprintf(`SELECT pk_hash FROM %s_lsi WHERE index_name=$1 AND pk_val=$2 ORDER BY %s`, main, lsiOrder),
				idx.IndexName, pkVal)
		}
	} else {
		gsiPKVal, _ := extractEqValue(q.KeyConditionExpression, idx.PKAttr, q.ExpressionAttributeNames, q.ExpressionAttributeValues)
		if gsiPKVal == "" {
			pkHashes, err = s.collectPKHashes(ctx,
				fmt.Sprintf(`SELECT pk_hash FROM %s_gsi WHERE index_name=$1 ORDER BY %s`, main, gsiOrder),
				idx.IndexName)
		} else {
			pkHashes, err = s.collectPKHashes(ctx,
				fmt.Sprintf(`SELECT pk_hash FROM %s_gsi WHERE index_name=$1 AND gsi_pk_val=$2 ORDER BY %s`, main, gsiOrder),
				idx.IndexName, gsiPKVal)
		}
	}
	if err != nil {
		return nil, 0, "", err
	}

	items, err := s.fetchByPKHashes(ctx, account, region, table, pkHashes)
	if err != nil {
		return nil, 0, "", err
	}
	items = sortByIndexSK(items, idx, q.ScanIndexForward)
	return s.filterAndPaginate(items, q.KeyConditionExpression, q.FilterExpression, q.ExpressionAttributeNames, q.ExpressionAttributeValues, q.ExclusiveStartKey, q.Limit)
}

func lsiSortOrder(idx *IndexKeyRef) string {
	if idx != nil && idx.SKType == "N" {
		return "lsi_sk_num NULLS LAST, pk_hash"
	}
	return "lsi_sk_val, pk_hash"
}

func gsiSortOrder(idx *IndexKeyRef) string {
	if idx != nil && idx.SKType == "N" {
		return "gsi_sk_num NULLS LAST, pk_hash"
	}
	return "gsi_sk_val, pk_hash"
}

func sortByIndexSK(items []map[string]any, idx *IndexKeyRef, scanFwd bool) []map[string]any {
	if idx == nil || idx.SKAttr == "" || len(items) == 0 {
		return items
	}
	sort.SliceStable(items, func(i, j int) bool {
		vi := items[i][idx.SKAttr]
		vj := items[j][idx.SKAttr]
		ni, iIsN := ParseNumeric(vi)
		nj, jIsN := ParseNumeric(vj)
		var less bool
		if idx.SKType == "N" && iIsN && jIsN {
			less = ni < nj
		} else {
			si, _ := AttrVal(vi)
			sj, _ := AttrVal(vj)
			less = si < sj
		}
		if !scanFwd {
			return !less
		}
		return less
	})
	return items
}

func (s *PostgresDynamoDBItemStore) scanIndex(ctx context.Context, account, region, table string, sc ScanSpec) ([]map[string]any, int, string, error) {
	idx := sc.IndexSchema
	suffix := pgSuffix(account, region, table)
	main := "jc_dt_" + suffix

	var pkHashes []string
	var err error
	if idx.IsLSI {
		pkHashes, err = s.collectPKHashes(ctx,
			fmt.Sprintf(`SELECT pk_hash FROM %s_lsi WHERE index_name=$1 ORDER BY %s`, main, lsiSortOrder(idx)),
			idx.IndexName)
	} else {
		pkHashes, err = s.collectPKHashes(ctx,
			fmt.Sprintf(`SELECT pk_hash FROM %s_gsi WHERE index_name=$1 ORDER BY %s`, main, gsiSortOrder(idx)),
			idx.IndexName)
	}
	if err != nil {
		return nil, 0, "", err
	}

	items, err := s.fetchByPKHashes(ctx, account, region, table, pkHashes)
	if err != nil {
		return nil, 0, "", err
	}
	return s.filterAndPaginate(items, "", sc.FilterExpression, sc.ExpressionAttributeNames, sc.ExpressionAttributeValues, sc.ExclusiveStartKey, sc.Limit)
}

func (s *PostgresDynamoDBItemStore) collectPKHashes(ctx context.Context, query string, args ...any) ([]string, error) {
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var hashes []string
	for rows.Next() {
		var h string
		if err := rows.Scan(&h); err != nil {
			continue
		}
		hashes = append(hashes, h)
	}
	return hashes, rows.Err()
}

func (s *PostgresDynamoDBItemStore) fetchByPKHashes(ctx context.Context, account, region, table string, hashes []string) ([]map[string]any, error) {
	if len(hashes) == 0 {
		return nil, nil
	}
	args := make([]any, 0, len(hashes)+3)
	args = append(args, account, region, table)
	placeholders := make([]string, len(hashes))
	for i, h := range hashes {
		args = append(args, h)
		placeholders[i] = fmt.Sprintf("$%d", i+4)
	}
	query := fmt.Sprintf(`SELECT item FROM jc_dynamodb_items WHERE account_id=$1 AND region=$2 AND table_name=$3 AND pk_hash IN (%s)`,
		strings.Join(placeholders, ","))
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var items []map[string]any
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			continue
		}
		var item map[string]any
		if json.Unmarshal(raw, &item) == nil {
			items = append(items, item)
		}
	}
	return items, rows.Err()
}

func (s *PostgresDynamoDBItemStore) filterAndPaginate(items []map[string]any, keyExpr, filterExpr string, names map[string]string, values map[string]any, exclusiveStartKey string, limit int) ([]map[string]any, int, string, error) {
	var keyMatched []map[string]any
	for _, item := range items {
		if keyExpr != "" {
			ok, err := matchesKeyCondition(item, keyExpr, names, values)
			if err != nil {
				return nil, 0, "", err
			}
			if !ok {
				continue
			}
		}
		keyMatched = append(keyMatched, item)
	}

	page := paginateItems(keyMatched, exclusiveStartKey, limit)
	scannedCount := len(page)

	var lastKey string
	if limit > 0 && len(page) == limit {
		b, _ := json.Marshal(page[len(page)-1])
		lastKey = string(b)
	}

	var result []map[string]any
	for _, item := range page {
		if filterExpr == "" {
			result = append(result, item)
			continue
		}
		ok, err := matchesFilter(item, filterExpr, names, values)
		if err != nil {
			return nil, 0, "", err
		}
		if ok {
			result = append(result, item)
		}
	}
	if result == nil {
		result = []map[string]any{}
	}
	return result, scannedCount, lastKey, nil
}

// ─── Snapshotter ─────────────────────────────────────────────────────────────

type pgDynamoRow struct {
	AccountID string          `json:"account_id"`
	Region    string          `json:"region"`
	TableName string          `json:"table_name"`
	PKHash    string          `json:"pk_hash"`
	Item      json.RawMessage `json:"item"`
}

type pgDynamoSnap struct {
	Items       []pgDynamoRow        `json:"items"`
	IndexTables []pgDynamoIndexTable `json:"index_tables,omitempty"`
}

type pgDynamoIndexTable struct {
	Suffix string     `json:"suffix"`
	GSI    []pgGSIRow `json:"gsi,omitempty"`
	LSI    []pgLSIRow `json:"lsi,omitempty"`
}

type pgGSIRow struct {
	IndexName string   `json:"index_name"`
	GSIPKVal  string   `json:"gsi_pk_val"`
	GSISKVal  string   `json:"gsi_sk_val"`
	GSISKNum  *float64 `json:"gsi_sk_num"`
	PKHash    string   `json:"pk_hash"`
}

type pgLSIRow struct {
	IndexName string   `json:"index_name"`
	PKVal     string   `json:"pk_val"`
	LSISKVal  string   `json:"lsi_sk_val"`
	LSISKNum  *float64 `json:"lsi_sk_num"`
	PKHash    string   `json:"pk_hash"`
}

func (s *PostgresDynamoDBItemStore) IsEmpty(ctx context.Context) (bool, error) {
	var count int
	if err := s.pool.QueryRow(ctx, `SELECT COUNT(*) FROM jc_dynamodb_items`).Scan(&count); err != nil {
		return false, err
	}
	return count == 0, nil
}

func (s *PostgresDynamoDBItemStore) Snapshot(ctx context.Context, w io.Writer) error {
	rows, err := s.pool.Query(ctx, `
		SELECT account_id, region, table_name, pk_hash, item
		FROM jc_dynamodb_items
		ORDER BY account_id, region, table_name, pk_hash
	`)
	if err != nil {
		return fmt.Errorf("snapshot dynamodb query: %w", err)
	}
	defer rows.Close()

	var snap pgDynamoSnap
	for rows.Next() {
		var r pgDynamoRow
		var raw []byte
		if err := rows.Scan(&r.AccountID, &r.Region, &r.TableName, &r.PKHash, &raw); err != nil {
			return fmt.Errorf("snapshot dynamodb scan: %w", err)
		}
		r.Item = json.RawMessage(raw)
		snap.Items = append(snap.Items, r)
	}
	if err := rows.Err(); err != nil {
		return err
	}

	// Snapshot GSI and LSI index tables grouped by suffix.
	idxRows, err := s.pool.Query(ctx, `
		SELECT tablename FROM pg_tables
		WHERE schemaname=current_schema() AND tablename LIKE 'jc_dt_%'
		ORDER BY tablename
	`)
	if err != nil {
		return fmt.Errorf("snapshot dynamodb list index tables: %w", err)
	}
	suffixSet := make(map[string]struct{})
	for idxRows.Next() {
		var tname string
		if idxRows.Scan(&tname) == nil {
			// Extract suffix from jc_dt_{suffix}_gsi or jc_dt_{suffix}_lsi.
			if after, ok := strings.CutPrefix(tname, "jc_dt_"); ok {
				if suf, _, found := strings.Cut(after, "_"); found {
					suffixSet[suf] = struct{}{}
				}
			}
		}
	}
	idxRows.Close()

	for suf := range suffixSet {
		var entry pgDynamoIndexTable
		entry.Suffix = suf
		gsiTable := "jc_dt_" + suf + "_gsi"
		grows, err := s.pool.Query(ctx, fmt.Sprintf(
			`SELECT index_name, gsi_pk_val, gsi_sk_val, gsi_sk_num, pk_hash FROM %s ORDER BY index_name, pk_hash`, gsiTable))
		if err == nil {
			for grows.Next() {
				var g pgGSIRow
				if grows.Scan(&g.IndexName, &g.GSIPKVal, &g.GSISKVal, &g.GSISKNum, &g.PKHash) == nil {
					entry.GSI = append(entry.GSI, g)
				}
			}
			grows.Close()
		}
		lsiTable := "jc_dt_" + suf + "_lsi"
		lrows, err := s.pool.Query(ctx, fmt.Sprintf(
			`SELECT index_name, pk_val, lsi_sk_val, lsi_sk_num, pk_hash FROM %s ORDER BY index_name, pk_hash`, lsiTable))
		if err == nil {
			for lrows.Next() {
				var l pgLSIRow
				if lrows.Scan(&l.IndexName, &l.PKVal, &l.LSISKVal, &l.LSISKNum, &l.PKHash) == nil {
					entry.LSI = append(entry.LSI, l)
				}
			}
			lrows.Close()
		}
		snap.IndexTables = append(snap.IndexTables, entry)
	}

	return json.NewEncoder(w).Encode(snap)
}

func (s *PostgresDynamoDBItemStore) Restore(ctx context.Context, r io.Reader) error {
	var snap pgDynamoSnap
	if err := json.NewDecoder(r).Decode(&snap); err != nil {
		return err
	}

	// Collect existing index table names before opening the transaction.
	idxRows, err := s.pool.Query(ctx, `
		SELECT tablename FROM pg_tables
		WHERE schemaname=current_schema() AND tablename LIKE 'jc_dt_%'
	`)
	var existingIndexTables []string
	if err == nil {
		for idxRows.Next() {
			var n string
			if idxRows.Scan(&n) == nil {
				existingIndexTables = append(existingIndexTables, n)
			}
		}
		idxRows.Close()
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("restore dynamodb begin tx: %w", err)
	}
	defer tx.Rollback(ctx)

	// Drop all existing per-table index tables.
	for _, n := range existingIndexTables {
		if _, err := tx.Exec(ctx, fmt.Sprintf(`DROP TABLE IF EXISTS %s`, n)); err != nil {
			return fmt.Errorf("restore dynamodb drop index table %s: %w", n, err)
		}
	}

	if _, err := tx.Exec(ctx, `DELETE FROM jc_dynamodb_items`); err != nil {
		return fmt.Errorf("restore dynamodb delete items: %w", err)
	}

	// Recreate index tables from the snapshot and insert their rows.
	for _, entry := range snap.IndexTables {
		suf := entry.Suffix
		main := "jc_dt_" + suf
		ddl := fmt.Sprintf(`
CREATE TABLE IF NOT EXISTS %s_gsi (
    index_name TEXT NOT NULL,
    gsi_pk_val TEXT NOT NULL,
    gsi_sk_val TEXT NOT NULL DEFAULT '',
    gsi_sk_num NUMERIC,
    pk_hash    TEXT NOT NULL,
    PRIMARY KEY (index_name, pk_hash)
);
CREATE INDEX IF NOT EXISTS %s_gsi_q ON %s_gsi (index_name, gsi_pk_val, gsi_sk_val);
CREATE TABLE IF NOT EXISTS %s_lsi (
    index_name TEXT NOT NULL,
    pk_val     TEXT NOT NULL,
    lsi_sk_val TEXT NOT NULL DEFAULT '',
    lsi_sk_num NUMERIC,
    pk_hash    TEXT NOT NULL,
    PRIMARY KEY (index_name, pk_hash)
);
CREATE INDEX IF NOT EXISTS %s_lsi_q ON %s_lsi (index_name, pk_val, lsi_sk_val);
`, main, main, main, main, main, main)
		if _, err := tx.Exec(ctx, ddl); err != nil {
			return fmt.Errorf("restore dynamodb recreate index tables for %s: %w", suf, err)
		}
	}

	// Insert items.
	for _, row := range snap.Items {
		if _, err := tx.Exec(ctx, `
			INSERT INTO jc_dynamodb_items (account_id, region, table_name, pk_hash, item)
			VALUES ($1, $2, $3, $4, $5)
		`, row.AccountID, row.Region, row.TableName, row.PKHash, json.RawMessage(row.Item),
		); err != nil {
			return fmt.Errorf("restore dynamodb insert item: %w", err)
		}
	}

	// Insert GSI/LSI index rows.
	for _, entry := range snap.IndexTables {
		suf := entry.Suffix
		gsiTable := "jc_dt_" + suf + "_gsi"
		for _, g := range entry.GSI {
			if _, err := tx.Exec(ctx, fmt.Sprintf(
				`INSERT INTO %s (index_name, gsi_pk_val, gsi_sk_val, gsi_sk_num, pk_hash) VALUES ($1,$2,$3,$4,$5)`,
				gsiTable), g.IndexName, g.GSIPKVal, g.GSISKVal, g.GSISKNum, g.PKHash,
			); err != nil {
				return fmt.Errorf("restore dynamodb insert gsi row: %w", err)
			}
		}
		lsiTable := "jc_dt_" + suf + "_lsi"
		for _, l := range entry.LSI {
			if _, err := tx.Exec(ctx, fmt.Sprintf(
				`INSERT INTO %s (index_name, pk_val, lsi_sk_val, lsi_sk_num, pk_hash) VALUES ($1,$2,$3,$4,$5)`,
				lsiTable), l.IndexName, l.PKVal, l.LSISKVal, l.LSISKNum, l.PKHash,
			); err != nil {
				return fmt.Errorf("restore dynamodb insert lsi row: %w", err)
			}
		}
	}

	return tx.Commit(ctx)
}
