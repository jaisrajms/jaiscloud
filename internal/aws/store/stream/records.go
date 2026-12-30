package stream

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"jaiscloud/internal/aws/store/records"
	"jaiscloud/internal/clock"
)

const (
	// DynamoDB Streams keeps records for 24 hours.
	retention = 24 * time.Hour

	// A record is one row, owned by its stream, numbered by its sequence number.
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
		ts := &tableStream{info: info, nextSeq: info.FirstSeq}
		last, found, err := rows.First(ctx, recordQuery(info.Owner, true))
		if err != nil {
			return err
		}
		if found {
			ts.nextSeq = max(ts.nextSeq, int(last.Seq)+1)
		}
		s.streams[info.TableName] = ts
	}
	return nil
}

func ownerOf(streamArn, table string) string {
	account, region := records.ARNScope(streamArn)
	return records.Owner(account, region, table)
}

// recordQuery selects the records of a stream, in the order of the key.
func recordQuery(owner string, descending bool) records.Query {
	part := ""
	return records.Query{Kind: recordKind, Owner: owner, Part: &part, Descending: descending}
}

func (s *MemoryStreamStore) saveInfo(ctx context.Context, info StreamInfo) error {
	if s.rows == nil {
		return nil
	}
	data, err := json.Marshal(info)
	if err != nil {
		return err
	}
	return s.rows.Put(ctx, infoKind, info.Owner, "", 0, clock.Now(), data)
}

func (s *MemoryStreamStore) putRow(ctx context.Context, owner string, r Record) error {
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return s.rows.Put(ctx, recordKind, owner, "", int64(r.SequenceNumber), r.ApproximateCreationDateTime, data)
}

func (s *MemoryStreamStore) keepRow(ctx context.Context, owner string, r Record) error {
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return s.rows.Keep(ctx, recordKind, owner, "", int64(r.SequenceNumber), r.ApproximateCreationDateTime, data)
}

func (s *MemoryStreamStore) appendRow(ctx context.Context, owner string, r Record, cutoff time.Time) error {
	if err := s.putRow(ctx, owner, r); err != nil {
		return err
	}
	// The record is stored; failing to trim old ones does not undo that.
	if err := s.rows.DropBefore(ctx, recordKind, owner, "", cutoff); err != nil {
		slog.Error("dynamodb streams: trim records", "stream", owner, "err", err)
	}
	return nil
}

func (s *MemoryStreamStore) readRows(ctx context.Context, owner string, afterSeq, limit int) ([]Record, error) {
	var out []Record
	q := recordQuery(owner, false)
	q.From, q.Limit = int64(max(afterSeq+1, 0)), limit
	var bad error
	err := s.rows.Scan(ctx, q, func(row records.Row) bool {
		var r Record
		if bad = json.Unmarshal(row.Data, &r); bad != nil {
			return false
		}
		out = append(out, r)
		return true
	})
	if err == nil {
		err = bad
	}
	if err != nil {
		return nil, fmt.Errorf("dynamodb streams: read records: %w", err)
	}
	return out, nil
}
