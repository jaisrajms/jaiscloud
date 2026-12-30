package stream

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"jaiscloud/internal/aws/store/records"
	"jaiscloud/internal/clock"
)

const (
	// DynamoDB Streams keeps records for 24 hours.
	retention = 24 * time.Hour

	// A record is one row, owned by its table, numbered by its sequence number.
	recordKind = "ddb-record"
	// Which tables have a stream, one row each.
	infoKind = "ddb-stream"
)

// SetRecords keeps records, and which tables have a stream, in rows. Call it
// before serving.
func (s *MemoryStreamStore) SetRecords(ctx context.Context, rows *records.Store) error {
	var infos []StreamInfo
	if err := rows.Scan(ctx, records.Query{Kind: infoKind}, func(row records.Row) bool {
		var info StreamInfo
		if err := json.Unmarshal(row.Data, &info); err != nil {
			slog.Error("dynamodb streams: unreadable stream", "table", row.Owner, "err", err)
			return true
		}
		infos = append(infos, info)
		return true
	}); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rows = rows
	for _, info := range infos {
		ts := &tableStream{info: info}
		last, found, err := rows.First(ctx, records.Query{Kind: recordKind, Owner: info.TableName, Descending: true})
		if err != nil {
			return err
		}
		if found {
			ts.nextSeq = int(last.Seq) + 1
		}
		s.streams[info.TableName] = ts
	}
	return nil
}

func (s *MemoryStreamStore) saveInfo(ctx context.Context, info StreamInfo) {
	if s.rows == nil {
		return
	}
	data, err := json.Marshal(info)
	if err == nil {
		err = s.rows.Put(ctx, infoKind, info.TableName, "", 0, clock.Now(), data)
	}
	if err != nil {
		slog.Error("dynamodb streams: save stream", "table", info.TableName, "err", err)
	}
}

func (s *MemoryStreamStore) putRow(ctx context.Context, table string, r Record) error {
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return s.rows.Put(ctx, recordKind, table, "", int64(r.SequenceNumber), r.ApproximateCreationDateTime, data)
}

func (s *MemoryStreamStore) keepRow(ctx context.Context, table string, r Record) error {
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return s.rows.Keep(ctx, recordKind, table, "", int64(r.SequenceNumber), r.ApproximateCreationDateTime, data)
}

func (s *MemoryStreamStore) appendRow(ctx context.Context, table string, r Record, cutoff time.Time) {
	err := s.putRow(ctx, table, r)
	if err == nil {
		err = s.rows.DropBefore(ctx, recordKind, table, "", cutoff)
	}
	if err != nil {
		slog.Error("dynamodb streams: append record", "table", table, "err", err)
	}
}

func (s *MemoryStreamStore) readRows(ctx context.Context, table string, afterSeq, limit int) []Record {
	var out []Record
	q := records.Query{Kind: recordKind, Owner: table, From: int64(max(afterSeq+1, 0)), Limit: limit}
	err := s.rows.Scan(ctx, q, func(row records.Row) bool {
		var r Record
		if err := json.Unmarshal(row.Data, &r); err != nil {
			slog.Error("dynamodb streams: unreadable record", "table", table, "seq", row.Seq, "err", err)
			return true
		}
		out = append(out, r)
		return true
	})
	if err != nil {
		slog.Error("dynamodb streams: read records", "table", table, "err", err)
	}
	return out
}

func (s *MemoryStreamStore) clearRows(ctx context.Context) {
	if s.rows == nil {
		return
	}
	for _, kind := range []string{recordKind, infoKind} {
		if err := s.rows.Clear(ctx, kind); err != nil {
			slog.Error("dynamodb streams: reset records", "err", err)
		}
	}
}
