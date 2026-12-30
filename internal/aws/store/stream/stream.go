// Package stream implements an in-memory DynamoDB Streams record store.
package stream

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"slices"
	"sync"
	"time"

	"jaiscloud/internal/aws/store/records"
	"jaiscloud/internal/clock"
)

// UserIdentity identifies who caused a stream event.
// For TTL-expired items: Type="Service", PrincipalId="dynamodb.amazonaws.com".
type UserIdentity struct {
	Type        string
	PrincipalId string
}

// Record represents a single DynamoDB Streams record.
type Record struct {
	SequenceNumber              int
	EventID                     string
	EventName                   string // INSERT, MODIFY, REMOVE
	ApproximateCreationDateTime time.Time
	Keys                        map[string]any
	NewImage                    map[string]any
	OldImage                    map[string]any
	UserIdentity                *UserIdentity // non-nil for service-initiated events (e.g. TTL expiry)
}

// StreamInfo holds metadata about a single stream.
type StreamInfo struct {
	StreamArn   string
	TableName   string
	StreamLabel string
	Enabled     bool
	// Owner is where the stream's rows are kept, fixed when the stream is made.
	Owner string `json:",omitempty"`
	// FirstSeq is the lowest number the next record may get, so that numbers are
	// not reused once records have been discarded.
	FirstSeq int `json:",omitempty"`
}

// MemoryStreamStore holds stream records per table.
type MemoryStreamStore struct {
	mu      sync.RWMutex
	streams map[string]*tableStream // keyed by tableName
	// rows holds the records when PostgreSQL does; tableStream then keeps none.
	rows *records.Store
}

type tableStream struct {
	info    StreamInfo
	records []Record
	nextSeq int
}

func NewMemoryStreamStore() *MemoryStreamStore {
	return &MemoryStreamStore{streams: make(map[string]*tableStream)}
}

// Enable turns a table's stream on.
func (s *MemoryStreamStore) Enable(tableName, streamArn string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ts, ok := s.streams[tableName]
	if !ok {
		ts = &tableStream{info: StreamInfo{
			TableName:   tableName,
			StreamLabel: fmt.Sprintf("%d", clock.Now().UnixNano()),
			Owner:       ownerOf(streamArn, tableName),
		}}
	}
	info := ts.info
	info.Enabled, info.StreamArn = true, streamArn
	if err := s.saveInfo(context.Background(), info); err != nil {
		return err
	}
	ts.info, s.streams[tableName] = info, ts
	return nil
}

// Disable turns a table's stream off; its records stay readable.
func (s *MemoryStreamStore) Disable(tableName string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ts, ok := s.streams[tableName]
	if !ok {
		return nil
	}
	info := ts.info
	info.Enabled = false
	if err := s.saveInfo(context.Background(), info); err != nil {
		return err
	}
	ts.info = info
	return nil
}

// Discard drops the records of an earlier table of this name, for a table that
// is being created in the same account and region.
func (s *MemoryStreamStore) Discard(tableName, account, region string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ts, ok := s.streams[tableName]
	if !ok || !inScope(ts.info, account, region) {
		return nil
	}
	info := ts.info
	info.Enabled, info.FirstSeq = false, ts.nextSeq
	if s.rows != nil {
		ctx := context.Background()
		if err := s.saveInfo(ctx, info); err != nil {
			return err
		}
		if err := s.rows.Delete(ctx, recordKind, info.Owner); err != nil {
			return err
		}
	}
	ts.info, ts.records = info, nil
	return nil
}

// inScope reports whether a stream belongs to the account and, unless it is
// empty, the region.
func inScope(info StreamInfo, account, region string) bool {
	a, r := records.ARNScope(info.StreamArn)
	return a == account && (region == "" || r == region)
}

func (s *MemoryStreamStore) IsEnabled(tableName string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ts, ok := s.streams[tableName]
	return ok && ts.info.Enabled
}

func (s *MemoryStreamStore) GetStreamARN(tableName string) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if ts, ok := s.streams[tableName]; ok {
		return ts.info.StreamArn
	}
	return ""
}

func (s *MemoryStreamStore) GetStreamInfo(tableName string) (StreamInfo, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ts, ok := s.streams[tableName]
	if !ok {
		return StreamInfo{}, false
	}
	return ts.info, true
}

// Append adds a record to a table's stream, if it has one that is enabled.
func (s *MemoryStreamStore) Append(tableName string, record Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ts, ok := s.streams[tableName]
	if !ok || !ts.info.Enabled {
		return nil
	}
	record.SequenceNumber = ts.nextSeq
	record.ApproximateCreationDateTime = clock.Now()
	cutoff := record.ApproximateCreationDateTime.Add(-retention)
	if s.rows != nil {
		if err := s.appendRow(context.Background(), ts.info.Owner, record, cutoff); err != nil {
			return err
		}
		ts.nextSeq++
		return nil
	}
	ts.nextSeq++
	expired := 0
	for expired < len(ts.records) && ts.records[expired].ApproximateCreationDateTime.Before(cutoff) {
		expired++
	}
	ts.records = append(slices.Delete(ts.records, 0, expired), record)
	return nil
}

// GetRecords returns up to limit records after (exclusive) the given sequence
// number, and the sequence number the next record will get.
func (s *MemoryStreamStore) GetRecords(tableName string, afterSeq, limit int) ([]Record, int, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ts, ok := s.streams[tableName]
	if !ok {
		return nil, 0, nil
	}
	if s.rows != nil {
		out, err := s.readRows(context.Background(), ts.info.Owner, afterSeq, limit)
		return out, ts.nextSeq, err
	}
	var out []Record
	for _, r := range ts.records {
		if len(out) == limit {
			break
		}
		if r.SequenceNumber > afterSeq {
			out = append(out, r)
		}
	}
	return out, ts.nextSeq, nil
}

func (s *MemoryStreamStore) ListStreams() []StreamInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []StreamInfo
	for _, ts := range s.streams {
		if ts.info.Enabled {
			out = append(out, ts.info)
		}
	}
	return out
}

// Reset forgets every stream. Their rows are reset with the records store.
func (s *MemoryStreamStore) Reset(context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.streams = make(map[string]*tableStream)
}

// ResetAccount implements admin.ScopedResetter.
func (s *MemoryStreamStore) ResetAccount(account string) { s.ResetScope(account, "") }

// ResetScope implements admin.ScopedResetter. An empty region means every one.
func (s *MemoryStreamStore) ResetScope(account, region string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	maps.DeleteFunc(s.streams, func(_ string, ts *tableStream) bool { return inScope(ts.info, account, region) })
}

// ─── Snapshotter ─────────────────────────────────────────────────────────────

type streamSnap struct {
	Info    StreamInfo `json:"info"`
	Records []Record   `json:"records"`
	NextSeq int        `json:"next_seq"`
}

func (s *MemoryStreamStore) IsEmpty(_ context.Context) (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.streams) == 0, nil
}

func (s *MemoryStreamStore) Snapshot(_ context.Context, w io.Writer) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	snaps := make(map[string]streamSnap, len(s.streams))
	for k, ts := range s.streams {
		snaps[k] = streamSnap{Info: ts.info, Records: ts.records, NextSeq: ts.nextSeq}
	}
	return json.NewEncoder(w).Encode(snaps)
}

func (s *MemoryStreamStore) Restore(ctx context.Context, r io.Reader) error {
	var snaps map[string]streamSnap
	if err := json.NewDecoder(r).Decode(&snaps); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	streams := make(map[string]*tableStream, len(snaps))
	for k, v := range snaps {
		ts := v
		info := ts.Info
		if info.Owner == "" {
			info.Owner = ownerOf(info.StreamArn, k)
		}
		streams[k] = &tableStream{info: info, records: ts.Records, nextSeq: ts.NextSeq}
		if s.rows != nil {
			for _, rec := range ts.Records {
				if err := s.keepRow(ctx, info.Owner, rec); err != nil {
					return err
				}
			}
			streams[k].records = nil
			// The rows may be absent (a resources-only export).
			info.FirstSeq = max(info.FirstSeq, ts.NextSeq)
			streams[k].info = info
			if err := s.saveInfo(ctx, info); err != nil {
				return err
			}
		}
	}
	s.streams = streams
	return nil
}

// SnapshotDataPaths names the contents a resources-only export empties.
func (s *MemoryStreamStore) SnapshotDataPaths() []string {
	return []string{"*/records"}
}
