package sqs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/virtualtime"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

type fakePGDB struct {
	mu         sync.Mutex
	rows       []fakePGRow
	dedup      map[string]pgSQSDedupRow
	resources  map[string]int
	commits    int
	failCommit error
}

type fakePGRow struct {
	account, region, queueURL, id, receiptHandle, body, md5, group, dedup, seq string
	attrs                                                                      []byte
	sentAt                                                                     time.Time
	delayUntil, visibleAt                                                      *time.Time
	receiveCount                                                               int
	firstReceivedAt                                                            *time.Time
}

func (r fakePGRow) clone() fakePGRow {
	cp := r
	if r.delayUntil != nil {
		t := *r.delayUntil
		cp.delayUntil = &t
	}
	if r.visibleAt != nil {
		t := *r.visibleAt
		cp.visibleAt = &t
	}
	if r.firstReceivedAt != nil {
		t := *r.firstReceivedAt
		cp.firstReceivedAt = &t
	}
	if r.attrs != nil {
		cp.attrs = append([]byte(nil), r.attrs...)
	}
	return cp
}

func newFakePGDB() *fakePGDB {
	return &fakePGDB{dedup: make(map[string]pgSQSDedupRow), resources: make(map[string]int)}
}

func (db *fakePGDB) begin(ctx context.Context) (sqsPGTx, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	tx := &fakePGTx{db: db, dedup: make(map[string]pgSQSDedupRow, len(db.dedup)), resources: make(map[string]int, len(db.resources))}
	for _, r := range db.rows {
		tx.rows = append(tx.rows, r.clone())
	}
	for k, v := range db.dedup {
		tx.dedup[k] = v
	}
	for k, v := range db.resources {
		tx.resources[k] = v
	}
	return tx, nil
}

type fakePGTx struct {
	db         *fakePGDB
	rows       []fakePGRow
	dedup      map[string]pgSQSDedupRow
	resources  map[string]int
	committed  bool
	rolledBack bool
}

func (tx *fakePGTx) Commit(context.Context) error {
	tx.db.mu.Lock()
	defer tx.db.mu.Unlock()
	if tx.db.failCommit != nil {
		return tx.db.failCommit
	}
	tx.db.rows = tx.rows
	tx.db.dedup = tx.dedup
	tx.db.resources = tx.resources
	tx.db.commits++
	tx.committed = true
	return nil
}

func (tx *fakePGTx) Rollback(context.Context) error {
	tx.rolledBack = true
	return nil
}

func (tx *fakePGTx) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	switch {
	case strings.Contains(sql, "INSERT INTO jc_sqs_messages"):
		var row fakePGRow
		if strings.Contains(sql, "(account_id, region, queue_url, id") && !strings.Contains(sql, "ON CONFLICT") {
			row = fakePGRow{
				account:         strArg(args, 0),
				region:          strArg(args, 1),
				queueURL:        strArg(args, 2),
				id:              strArg(args, 3),
				receiptHandle:   strArg(args, 4),
				body:            strArg(args, 5),
				md5:             strArg(args, 6),
				visibleAt:       timePtrArg(args, 11),
				sentAt:          timeArg(args, 12),
				delayUntil:      timePtrArg(args, 13),
				firstReceivedAt: timePtrArg(args, 15),
			}
			if raw, ok := args[7].([]byte); ok {
				row.attrs = append([]byte(nil), raw...)
			}
		} else {
			row = fakePGRow{
				account:       strArg(args, 0),
				region:        strArg(args, 1),
				id:            strArg(args, 2),
				queueURL:      strArg(args, 3),
				receiptHandle: strArg(args, 4),
				body:          strArg(args, 5),
				md5:           strArg(args, 6),
				group:         strArg(args, 7),
				dedup:         strArg(args, 8),
				seq:           strArg(args, 9),
				sentAt:        timeArg(args, 10),
				delayUntil:    timePtrArg(args, 11),
				visibleAt:     timePtrArg(args, 12),
			}
			if len(args) > 13 {
				if attrs, ok := args[13].([]byte); ok {
					row.attrs = append([]byte(nil), attrs...)
				}
			}
		}
		found := false
		for i := range tx.rows {
			if tx.rows[i].account == row.account && tx.rows[i].region == row.region && tx.rows[i].queueURL == row.queueURL && tx.rows[i].id == row.id {
				found = true
				break
			}
		}
		if !found {
			tx.rows = append(tx.rows, row)
		}
		return pgconn.NewCommandTag("INSERT 0 1"), nil
	case strings.Contains(sql, "INSERT INTO jc_sqs_dedup"):
		return pgconn.NewCommandTag("INSERT 0 1"), nil
	case strings.Contains(sql, "DELETE FROM jc_sqs_messages") && strings.Contains(sql, "receipt_handle=$4"):
		account, region, queueURL, receipt := strArg(args, 0), strArg(args, 1), strArg(args, 2), strArg(args, 3)
		var kept []fakePGRow
		for _, r := range tx.rows {
			if r.account == account && r.region == region && r.queueURL == queueURL && r.receiptHandle == receipt {
				continue
			}
			kept = append(kept, r)
		}
		deleted := len(tx.rows) - len(kept)
		tx.rows = kept
		return pgconn.NewCommandTag(fmt.Sprintf("DELETE %d", deleted)), nil
	case strings.Contains(sql, "DELETE FROM jc_sqs_messages") && strings.Contains(sql, "queue_url=$3") && strings.Contains(sql, "id=$4"):
		account, region, queueURL, id := strArg(args, 0), strArg(args, 1), strArg(args, 2), strArg(args, 3)
		var kept []fakePGRow
		for _, r := range tx.rows {
			if r.account == account && r.region == region && r.queueURL == queueURL && r.id == id {
				continue
			}
			kept = append(kept, r)
		}
		deleted := len(tx.rows) - len(kept)
		tx.rows = kept
		return pgconn.NewCommandTag(fmt.Sprintf("DELETE %d", deleted)), nil
	case strings.Contains(sql, "DELETE FROM jc_sqs_messages") && strings.Contains(sql, "queue_url=$3"):
		account, region, queueURL := strArg(args, 0), strArg(args, 1), strArg(args, 2)
		var kept []fakePGRow
		for _, r := range tx.rows {
			if r.account == account && r.region == region && r.queueURL == queueURL {
				continue
			}
			kept = append(kept, r)
		}
		tx.rows = kept
		return pgconn.NewCommandTag("DELETE 1"), nil
	case strings.Contains(sql, "DELETE FROM jc_sqs_messages") && strings.Contains(sql, "account_id=$1") && strings.Contains(sql, "region=$2"):
		account, region := strArg(args, 0), strArg(args, 1)
		var kept []fakePGRow
		for _, r := range tx.rows {
			if r.account == account && r.region == region {
				continue
			}
			kept = append(kept, r)
		}
		tx.rows = kept
		return pgconn.NewCommandTag("DELETE 1"), nil
	case strings.Contains(sql, "DELETE FROM jc_sqs_messages") && strings.Contains(sql, "account_id=$1"):
		account := strArg(args, 0)
		var kept []fakePGRow
		for _, r := range tx.rows {
			if r.account == account {
				continue
			}
			kept = append(kept, r)
		}
		tx.rows = kept
		return pgconn.NewCommandTag("DELETE 1"), nil
	case strings.Contains(sql, "DELETE FROM jc_sqs_messages"):
		tx.rows = nil
		return pgconn.NewCommandTag("DELETE 1"), nil
	case strings.Contains(sql, "DELETE FROM jc_sqs_dedup"):
		tx.dedup = make(map[string]pgSQSDedupRow)
		return pgconn.NewCommandTag("DELETE 1"), nil
	case strings.Contains(sql, "UPDATE jc_sqs_messages") && strings.Contains(sql, "SET receipt_handle=$1, receive_count=receive_count+1, visible_at=$2"):
		handle := strArg(args, 0)
		visibleAt := timePtrArg(args, 1)
		now := timeArg(args, 2)
		account, region, id, queueURL := strArg(args, 3), strArg(args, 4), strArg(args, 5), strArg(args, 6)
		for i := range tx.rows {
			r := &tx.rows[i]
			if r.account == account && r.region == region && r.id == id && r.queueURL == queueURL {
				r.receiptHandle = handle
				r.receiveCount++
				if visibleAt != nil {
					t := *visibleAt
					r.visibleAt = &t
				}
				if r.firstReceivedAt == nil {
					t := now
					r.firstReceivedAt = &t
				}
				return pgconn.NewCommandTag("UPDATE 1"), nil
			}
		}
		return pgconn.NewCommandTag("UPDATE 0"), nil
	case strings.Contains(sql, "UPDATE jc_sqs_messages") && strings.Contains(sql, "SET visible_at=$1"):
		visibleAt := timePtrArg(args, 0)
		account, region, queueURL, receipt := strArg(args, 1), strArg(args, 2), strArg(args, 3), strArg(args, 4)
		for i := range tx.rows {
			r := &tx.rows[i]
			if r.account == account && r.region == region && r.queueURL == queueURL && r.receiptHandle == receipt {
				if visibleAt == nil {
					r.visibleAt = nil
				} else {
					t := *visibleAt
					r.visibleAt = &t
				}
				return pgconn.NewCommandTag("UPDATE 1"), nil
			}
		}
		return pgconn.NewCommandTag("UPDATE 0"), nil
	case strings.Contains(sql, "UPDATE jc_resources"):
		account, region, queueURL := strArg(args, 0), strArg(args, 1), strArg(args, 2)
		ret, err := strconv.Atoi(strArg(args, 3))
		if err != nil {
			return pgconn.CommandTag{}, err
		}
		tx.resources[sqsRetentionOverrideKey(account, region, queueURL)] = ret
		return pgconn.NewCommandTag("UPDATE 1"), nil
	case strings.Contains(sql, "DELETE FROM jc_sqs_messages m"):
		slot := timeArg(args, 0)
		var kept []fakePGRow
		for _, r := range tx.rows {
			ret := tx.resources[sqsRetentionOverrideKey(r.account, r.region, r.queueURL)]
			if ret <= 0 {
				ret = defaultRetentionSecs
			}
			threshold := slot.Add(-time.Duration(ret) * time.Second)
			if r.sentAt.Before(threshold) {
				continue
			}
			kept = append(kept, r)
		}
		tx.rows = kept
		return pgconn.NewCommandTag("DELETE 1"), nil
	case strings.Contains(sql, "jc_sqs_dedup WHERE expires_at"):
		tx.dedup = make(map[string]pgSQSDedupRow)
		return pgconn.NewCommandTag("DELETE 1"), nil
	default:
		return pgconn.NewCommandTag("OK 1"), nil
	}
}

func (tx *fakePGTx) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	if strings.Contains(sql, "FROM jc_sqs_messages m") {
		rows := make([][]any, 0, len(tx.rows))
		for _, r := range tx.rows {
			var d, v any
			if r.delayUntil != nil {
				d = *r.delayUntil
			}
			if r.visibleAt != nil {
				v = *r.visibleAt
			}
			ret := tx.resources[sqsRetentionOverrideKey(r.account, r.region, r.queueURL)]
			if ret <= 0 {
				ret = defaultRetentionSecs
			}
			rows = append(rows, []any{r.account, r.region, r.queueURL, r.id, r.sentAt, d, v, ret})
		}
		return &fakePGRows{rows: rows, idx: -1}, nil
	}
	if strings.Contains(sql, "SELECT id, receipt_handle") {
		rows := make([][]any, 0, len(tx.rows))
		for _, r := range tx.rows {
			var d, v, f any
			if r.delayUntil != nil {
				d = *r.delayUntil
			}
			if r.visibleAt != nil {
				v = *r.visibleAt
			}
			if r.firstReceivedAt != nil {
				f = *r.firstReceivedAt
			}
			rows = append(rows, []any{r.id, r.receiptHandle, r.body, r.md5, r.group, r.dedup, r.seq, r.sentAt, d, v, r.receiveCount, f, r.attrs})
		}
		return &fakePGRows{rows: rows, idx: -1}, nil
	}
	return &fakePGRows{idx: -1}, nil
}

func (tx *fakePGTx) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	if strings.Contains(sql, "SELECT message_id FROM jc_sqs_dedup") {
		return fakePGRowScanner{err: pgx.ErrNoRows}
	}
	if strings.Contains(sql, "SELECT nextval") {
		return fakePGRowScanner{vals: []any{"1"}}
	}
	return fakePGRowScanner{err: pgx.ErrNoRows}
}

type fakePGRowScanner struct {
	vals []any
	err  error
}

func (r fakePGRowScanner) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	for i, d := range dest {
		if i < len(r.vals) {
			if err := fakeAssign(d, r.vals[i]); err != nil {
				return err
			}
		}
	}
	return nil
}

type fakePGRows struct {
	rows [][]any
	idx  int
}

func (r *fakePGRows) Close()                                       {}
func (r *fakePGRows) Err() error                                   { return nil }
func (r *fakePGRows) CommandTag() pgconn.CommandTag                { return pgconn.NewCommandTag("SELECT 1") }
func (r *fakePGRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (r *fakePGRows) Next() bool {
	r.idx++
	return r.idx < len(r.rows)
}
func (r *fakePGRows) Values() ([]any, error) { return r.rows[r.idx], nil }
func (r *fakePGRows) RawValues() [][]byte    { return nil }
func (r *fakePGRows) Conn() *pgx.Conn        { return nil }
func (r *fakePGRows) TypeMap() *pgtype.Map   { return nil }
func (r *fakePGRows) Scan(dest ...any) error {
	for i, d := range dest {
		if i < len(r.rows[r.idx]) {
			if err := fakeAssign(d, r.rows[r.idx][i]); err != nil {
				return err
			}
		}
	}
	return nil
}

func fakeAssign(dest, val any) error {
	if val == nil {
		switch d := dest.(type) {
		case **time.Time:
			*d = nil
			return nil
		case *[]byte:
			*d = nil
			return nil
		}
	}
	switch d := dest.(type) {
	case *string:
		*d = fmt.Sprint(val)
	case *int:
		switch v := val.(type) {
		case int:
			*d = v
		case int64:
			*d = int(v)
		default:
			*d = 0
		}
	case *time.Time:
		*d = val.(time.Time)
	case **time.Time:
		switch v := val.(type) {
		case time.Time:
			t := v
			*d = &t
		case *time.Time:
			t := *v
			*d = &t
		}
	case *[]byte:
		if b, ok := val.([]byte); ok {
			*d = append([]byte(nil), b...)
		}
	default:
		return fmt.Errorf("fakeAssign unsupported dest %T", dest)
	}
	return nil
}

func strArg(args []any, i int) string {
	if i >= len(args) || args[i] == nil {
		return ""
	}
	if s, ok := args[i].(string); ok {
		return s
	}
	return fmt.Sprint(args[i])
}

func timeArg(args []any, i int) time.Time {
	if i < len(args) {
		if t, ok := args[i].(time.Time); ok {
			return t
		}
	}
	return time.Time{}
}

func timePtrArg(args []any, i int) *time.Time {
	if i >= len(args) || args[i] == nil {
		return nil
	}
	switch v := args[i].(type) {
	case *time.Time:
		if v == nil {
			return nil
		}
		t := *v
		return &t
	case time.Time:
		t := v
		return &t
	}
	return nil
}

func newTransactionalPGStore(t *testing.T, db *fakePGDB, vt sqsVirtualTimerClient) *PostgresSQSMessageStore {
	t.Helper()
	s := &PostgresSQSMessageStore{
		timers:  make(map[string]sqsVirtualTimerState),
		handled: make(map[string]virtualtime.WakeResult),
	}
	s.beginTx = db.begin
	if vt != nil {
		s.vt = vt
	}
	return s
}

func TestPostgresSendRegisterTimerFailureRollsBackDBAndTimers(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	db := newFakePGDB()
	vt := newFakeSQSVirtualClient(nil)
	s := newTransactionalPGStore(t, db, vt)
	ctx := context.Background()
	msg := SQSMessage{MessageID: "m1", QueueURL: "q1", Body: "b"}

	vt.setRegisterErr(errors.New("injected register failure"))
	if _, _, err := s.Send(ctx, "a", "r", msg); err == nil {
		t.Fatal("Send succeeded despite register failure")
	}
	if len(db.rows) != 0 {
		t.Fatalf("rolled-back Send left DB rows: %+v", db.rows)
	}
	if len(vt.PendingTimers()) != 0 || len(s.timers) != 0 {
		t.Fatalf("rolled-back Send left timers: pending=%d local=%d", len(vt.PendingTimers()), len(s.timers))
	}

	vt.setRegisterErr(nil)
	if _, _, err := s.Send(ctx, "a", "r", msg); err != nil {
		t.Fatalf("Send retry: %v", err)
	}
	if len(db.rows) != 1 || db.rows[0].id != "m1" {
		t.Fatalf("committed rows = %+v", db.rows)
	}
	if len(vt.PendingTimers()) != 1 || len(s.timers) != 1 {
		t.Fatalf("timers after send: pending=%d local=%d", len(vt.PendingTimers()), len(s.timers))
	}
}

func TestPostgresDeleteCancelFailureRollsBackDBAndKeepsTimer(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	db := newFakePGDB()
	vt := newFakeSQSVirtualClient(nil)
	s := newTransactionalPGStore(t, db, vt)
	ctx := context.Background()
	if _, _, err := s.Send(ctx, "a", "r", SQSMessage{MessageID: "m1", QueueURL: "q1", Body: "b"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	handle := db.rows[0].receiptHandle
	vt.setCancelErr(errors.New("injected cancel failure"))
	if err := s.Delete(ctx, "a", "r", "q1", handle); err == nil {
		t.Fatal("Delete succeeded despite cancel failure")
	}
	if len(db.rows) != 1 {
		t.Fatalf("failed Delete removed DB row: %+v", db.rows)
	}
	if len(vt.PendingTimers()) != 1 || len(s.timers) != 1 {
		t.Fatalf("failed Delete changed timers: pending=%d local=%d", len(vt.PendingTimers()), len(s.timers))
	}
	vt.setCancelErr(nil)
	if err := s.Delete(ctx, "a", "r", "q1", handle); err != nil {
		t.Fatalf("Delete retry: %v", err)
	}
	if len(db.rows) != 0 || len(vt.PendingTimers()) != 0 || len(s.timers) != 0 {
		t.Fatalf("after delete rows=%d pending=%d local=%d", len(db.rows), len(vt.PendingTimers()), len(s.timers))
	}
}

func TestPostgresChangeVisibilityRegisterFailureRollsBackAndRecovers(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	db := newFakePGDB()
	vt := newFakeSQSVirtualClient(nil)
	s := newTransactionalPGStore(t, db, vt)
	ctx := context.Background()
	if _, _, err := s.Send(ctx, "a", "r", SQSMessage{MessageID: "m1", QueueURL: "q1", Body: "b"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	handle := db.rows[0].receiptHandle
	now := base.Add(time.Second)
	vt.setRegisterErr(errors.New("injected register failure"))
	if err := s.ChangeVisibility(ctx, "a", "r", "q1", handle, 30, now); err == nil {
		t.Fatal("ChangeVisibility succeeded despite register failure")
	}
	if db.rows[0].visibleAt != nil {
		t.Fatalf("failed ChangeVisibility left visibleAt=%v", *db.rows[0].visibleAt)
	}
	if len(vt.PendingTimers()) != 1 || len(s.timers) != 1 {
		t.Fatalf("failed ChangeVisibility changed timers: pending=%d local=%d", len(vt.PendingTimers()), len(s.timers))
	}
	vt.setRegisterErr(nil)
	if err := s.ChangeVisibility(ctx, "a", "r", "q1", handle, 30, now); err != nil {
		t.Fatalf("ChangeVisibility retry: %v", err)
	}
	if db.rows[0].visibleAt == nil || !db.rows[0].visibleAt.Equal(now.Add(30*time.Second)) {
		t.Fatalf("visibleAt = %v, want %v", db.rows[0].visibleAt, now.Add(30*time.Second))
	}
	if len(vt.PendingTimers()) != 2 || len(s.timers) != 2 {
		t.Fatalf("timers after visibility: pending=%d local=%d, want 2", len(vt.PendingTimers()), len(s.timers))
	}
}

func TestPostgresPurgeCancelFailureRollsBackDBAndTimers(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	db := newFakePGDB()
	vt := newFakeSQSVirtualClient(nil)
	s := newTransactionalPGStore(t, db, vt)
	ctx := context.Background()
	if _, _, err := s.Send(ctx, "a", "r", SQSMessage{MessageID: "m1", QueueURL: "q1", Body: "b"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	vt.setCancelErr(errors.New("injected cancel failure"))
	if err := s.Purge(ctx, "a", "r", "q1"); err == nil {
		t.Fatal("Purge succeeded despite cancel failure")
	}
	if len(db.rows) != 1 || len(vt.PendingTimers()) != 1 || len(s.timers) != 1 {
		t.Fatalf("failed Purge state rows=%d pending=%d local=%d", len(db.rows), len(vt.PendingTimers()), len(s.timers))
	}
	vt.setCancelErr(nil)
	if err := s.Purge(ctx, "a", "r", "q1"); err != nil {
		t.Fatalf("Purge retry: %v", err)
	}
	if len(db.rows) != 0 || len(vt.PendingTimers()) != 0 || len(s.timers) != 0 {
		t.Fatalf("after purge rows=%d pending=%d local=%d", len(db.rows), len(vt.PendingTimers()), len(s.timers))
	}
}

func TestPostgresRestoreRegisterFailureRollsBackDBAndTimers(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	db := newFakePGDB()
	vt := newFakeSQSVirtualClient(nil)
	s := newTransactionalPGStore(t, db, vt)
	ctx := context.Background()
	if _, _, err := s.Send(ctx, "a", "r", SQSMessage{MessageID: "old", QueueURL: "q1", Body: "old"}); err != nil {
		t.Fatalf("Send old: %v", err)
	}
	snap := pgSQSSnap{
		Messages: []pgSQSMsgRow{{
			AccountID: "a", Region: "r", QueueURL: "q1", ID: "new", ReceiptHandle: "h2",
			Body: "new", MD5OfBody: "deadbeef", SentAt: base, ReceiveCount: 0,
		}},
	}
	data, _ := json.Marshal(snap)
	vt.setRegisterErr(errors.New("injected register failure"))
	if err := s.Restore(ctx, bytes.NewReader(data)); err == nil {
		t.Fatal("Restore succeeded despite register failure")
	}
	if len(db.rows) != 1 || db.rows[0].id != "old" {
		t.Fatalf("failed Restore changed DB rows: %+v", db.rows)
	}
	if len(vt.PendingTimers()) != 1 || len(s.timers) != 1 {
		t.Fatalf("failed Restore changed timers: pending=%d local=%d", len(vt.PendingTimers()), len(s.timers))
	}
	vt.setRegisterErr(nil)
	if err := s.Restore(ctx, bytes.NewReader(data)); err != nil {
		t.Fatalf("Restore retry: %v", err)
	}
	if len(db.rows) != 1 || db.rows[0].id != "new" {
		t.Fatalf("restored rows = %+v", db.rows)
	}
	if len(vt.PendingTimers()) != 1 || len(s.timers) != 1 {
		t.Fatalf("restored timers: pending=%d local=%d", len(vt.PendingTimers()), len(s.timers))
	}
}

func TestPostgresReceiveRegisterFailureRollsBackReceiveStateAndTimers(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	db := newFakePGDB()
	vt := newFakeSQSVirtualClient(nil)
	s := newTransactionalPGStore(t, db, vt)
	ctx := context.Background()
	if _, _, err := s.Send(ctx, "a", "r", SQSMessage{MessageID: "m1", QueueURL: "q1", Body: "b"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	origHandle := db.rows[0].receiptHandle
	now := base.Add(time.Second)
	vt.setRegisterErr(errors.New("injected visibility register failure"))
	if _, err := s.Receive(ctx, "a", "r", "q1", 1, now); err == nil {
		t.Fatal("Receive succeeded despite visibility timer register failure")
	}
	row := db.rows[0]
	if row.receiptHandle != origHandle || row.receiveCount != 0 || row.visibleAt != nil || row.firstReceivedAt != nil {
		t.Fatalf("failed Receive left partial DB state: %+v", row)
	}
	if len(vt.PendingTimers()) != 1 || len(s.timers) != 1 {
		t.Fatalf("failed Receive changed timers: pending=%d local=%d", len(vt.PendingTimers()), len(s.timers))
	}
	vt.setRegisterErr(nil)
	msgs, err := s.Receive(ctx, "a", "r", "q1", 1, now)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("Receive retry msgs=%+v err=%v", msgs, err)
	}
	row = db.rows[0]
	if row.receiveCount != 1 || row.visibleAt == nil || !row.visibleAt.Equal(now.Add(30*time.Second)) {
		t.Fatalf("received row = %+v, want receiveCount=1 visibleAt=%v", row, now.Add(30*time.Second))
	}
	if len(vt.PendingTimers()) != 2 || len(s.timers) != 2 {
		t.Fatalf("timers after Receive: pending=%d local=%d, want 2", len(vt.PendingTimers()), len(s.timers))
	}
}

func TestPostgresMutationAndTimerSyncHoldIdleReservationAgainstSlotBind(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	db := newFakePGDB()
	vt := newFakeSQSVirtualClient(nil)
	s := newTransactionalPGStore(t, db, vt)
	b := virtualtime.NewEffectBoundary()
	s.SetEffectBoundary(b)
	ctx := context.Background()

	started := make(chan struct{})
	release := make(chan struct{})
	vt.setRegisterHook(func(req virtualtime.TimerRegisterRequest) error {
		close(started)
		<-release
		return nil
	})
	done := make(chan error, 1)
	go func() {
		_, _, err := s.Send(ctx, "a", "r", SQSMessage{MessageID: "m1", QueueURL: "q1", Body: "b"})
		done <- err
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("Postgres Send did not reach timer registration")
	}
	tr := virtualtime.NewVirtualTaskTracker("S-pg-bind", base.Add(time.Second))
	bound := make(chan struct{})
	go func() {
		b.BindSlot(tr)
		close(bound)
	}()
	select {
	case <-bound:
		t.Fatal("BindSlot completed while Postgres mutation+timer sync was in flight")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Send: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Postgres Send did not finish")
	}
	select {
	case <-bound:
	case <-time.After(time.Second):
		t.Fatal("BindSlot did not complete after Postgres reservation drained")
	}
	if len(db.rows) != 1 || len(vt.PendingTimers()) != 1 || len(s.timers) != 1 {
		t.Fatalf("state rows=%d pending=%d local=%d, want 1/1/1", len(db.rows), len(vt.PendingTimers()), len(s.timers))
	}
	if tr.Poisoned() || !tr.Quiescent() {
		t.Fatalf("tracker = %+v, want clean quiescent", tr.Snapshot())
	}
	b.ClearSlot(tr)
	tr.Close()
}

func TestPostgresSetQueueRetentionReconcilesTimersAndWakeExpiry(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	db := newFakePGDB()
	key := sqsRetentionOverrideKey("a", "r", "q1")
	db.resources[key] = 60
	vt := newFakeSQSVirtualClient(nil)
	s := newTransactionalPGStore(t, db, vt)
	ctx := context.Background()
	if _, _, err := s.Send(ctx, "a", "r", SQSMessage{MessageID: "m1", QueueURL: "q1", Body: "b"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	oldTimer := vt.PendingTimers()
	if len(oldTimer) != 1 || !oldTimer[0].DueTime.Time.Equal(base.Add(60*time.Second)) {
		t.Fatalf("initial timers = %+v, want one due +60s", oldTimer)
	}

	if err := s.SetQueueRetention(ctx, "a", "r", "q1", 120); err != nil {
		t.Fatalf("SetQueueRetention: %v", err)
	}
	db.mu.Lock()
	gotRet := db.resources[key]
	db.mu.Unlock()
	if gotRet != 120 {
		t.Fatalf("persisted retention = %d, want 120", gotRet)
	}
	pending := vt.PendingTimers()
	if len(pending) != 1 || !pending[0].DueTime.Time.Equal(base.Add(120*time.Second)) {
		t.Fatalf("timers after change = %+v, want one due +120s", pending)
	}
	if len(s.timers) != 1 {
		t.Fatalf("local timers = %d, want 1", len(s.timers))
	}
	if got := vt.cancelsCopy(); len(got) != 1 || got[0] != oldTimer[0].TimerID {
		t.Fatalf("canceled timers = %v, want old %s", got, oldTimer[0].TimerID)
	}

	timer := pending[0]
	slot := base.Add(120 * time.Second)
	res, err := s.HandleVirtualWake(ctx, virtualtime.WakeEvent{
		WakeID: "W1", SlotID: "S1", TimerID: timer.TimerID, LeaseToken: timer.LeaseToken,
		DueTime: virtualtime.NewTimestamp(timer.DueTime.Time), SlotTime: virtualtime.NewTimestamp(slot),
	})
	if err != nil {
		t.Fatalf("HandleVirtualWake: %v", err)
	}
	if res.Result != virtualtime.AckOK {
		t.Fatalf("wake result = %+v, want ok", res)
	}
	if len(db.rows) != 0 {
		t.Fatalf("wake at new retention expiry left rows: %+v", db.rows)
	}
	if len(s.timers) != 0 {
		t.Fatalf("local timers after wake = %d, want 0", len(s.timers))
	}
}

func TestPostgresSetQueueRetentionTimerFailureRollsBackResourceAndTimers(t *testing.T) {
	base := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	clock.SetGlobalClock(clock.FixedClock{T: base})
	t.Cleanup(func() { clock.SetGlobalClock(clock.RealClock{}) })
	db := newFakePGDB()
	key := sqsRetentionOverrideKey("a", "r", "q1")
	db.resources[key] = 60
	vt := newFakeSQSVirtualClient(nil)
	s := newTransactionalPGStore(t, db, vt)
	ctx := context.Background()
	if _, _, err := s.Send(ctx, "a", "r", SQSMessage{MessageID: "m1", QueueURL: "q1", Body: "b"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	oldTimer := vt.PendingTimers()[0]

	// RegisterTimer failure rolls back resource attribute, SQL tx, and timers.
	vt.setRegisterErr(errors.New("injected register failure"))
	if err := s.SetQueueRetention(ctx, "a", "r", "q1", 120); err == nil {
		t.Fatal("SetQueueRetention succeeded despite register failure")
	}
	db.mu.Lock()
	if db.resources[key] != 60 {
		t.Fatalf("register failure changed retention: got %d, want 60", db.resources[key])
	}
	db.mu.Unlock()
	pending := vt.PendingTimers()
	if len(pending) != 1 || pending[0].TimerID != oldTimer.TimerID || !pending[0].DueTime.Time.Equal(base.Add(60*time.Second)) {
		t.Fatalf("timers after register failure = %+v, want old timer", pending)
	}
	if len(s.timers) != 1 {
		t.Fatalf("local timers after register failure = %d, want 1", len(s.timers))
	}
	vt.setRegisterErr(nil)

	// CancelTimer failure after registering the new timer also compensates both.
	cancelCalls := 0
	vt.setCancelHook(func(string) error {
		cancelCalls++
		if cancelCalls == 1 {
			return errors.New("injected cancel failure")
		}
		return nil
	})
	if err := s.SetQueueRetention(ctx, "a", "r", "q1", 120); err == nil {
		t.Fatal("SetQueueRetention succeeded despite cancel failure")
	}
	vt.setCancelHook(nil)
	db.mu.Lock()
	if db.resources[key] != 60 {
		t.Fatalf("cancel failure changed retention: got %d, want 60", db.resources[key])
	}
	db.mu.Unlock()
	pending = vt.PendingTimers()
	if len(pending) != 1 || pending[0].TimerID != oldTimer.TimerID {
		t.Fatalf("timers after cancel failure = %+v, want old timer only", pending)
	}
	if len(s.timers) != 1 {
		t.Fatalf("local timers after cancel failure = %d, want 1", len(s.timers))
	}

	// Retry succeeds and moves the timer to the new expiry.
	if err := s.SetQueueRetention(ctx, "a", "r", "q1", 120); err != nil {
		t.Fatalf("SetQueueRetention retry: %v", err)
	}
	pending = vt.PendingTimers()
	if len(pending) != 1 || !pending[0].DueTime.Time.Equal(base.Add(120*time.Second)) {
		t.Fatalf("retried timers = %+v, want one due +120s", pending)
	}
}
