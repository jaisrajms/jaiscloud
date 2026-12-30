// Package stream implements an in-memory DynamoDB Streams record store.
package stream

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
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

func (s *MemoryStreamStore) Enable(tableName, streamArn string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.streams[tableName]; !ok {
		s.streams[tableName] = &tableStream{
			info: StreamInfo{
				StreamArn:   streamArn,
				TableName:   tableName,
				StreamLabel: fmt.Sprintf("%d", clock.Now().UnixNano()),
				Enabled:     true,
			},
		}
	} else {
		s.streams[tableName].info.Enabled = true
		s.streams[tableName].info.StreamArn = streamArn
	}
	s.saveInfo(context.Background(), s.streams[tableName].info)
}

func (s *MemoryStreamStore) Disable(tableName string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ts, ok := s.streams[tableName]; ok {
		ts.info.Enabled = false
		s.saveInfo(context.Background(), ts.info)
	}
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

func (s *MemoryStreamStore) Append(tableName string, record Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ts, ok := s.streams[tableName]
	if !ok || !ts.info.Enabled {
		return
	}
	record.SequenceNumber = ts.nextSeq
	record.ApproximateCreationDateTime = clock.Now()
	cutoff := record.ApproximateCreationDateTime.Add(-retention)
	ts.nextSeq++
	if s.rows != nil {
		s.appendRow(context.Background(), tableName, record, cutoff)
		return
	}
	expired := 0
	for expired < len(ts.records) && ts.records[expired].ApproximateCreationDateTime.Before(cutoff) {
		expired++
	}
	ts.records = append(slices.Delete(ts.records, 0, expired), record)
}

// GetRecords returns up to limit records after (exclusive) the given sequence
// number, and the sequence number the next record will get.
func (s *MemoryStreamStore) GetRecords(tableName string, afterSeq, limit int) ([]Record, int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ts, ok := s.streams[tableName]
	if !ok {
		return nil, 0
	}
	if s.rows != nil {
		return s.readRows(context.Background(), tableName, afterSeq, limit), ts.nextSeq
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
	return out, ts.nextSeq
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

func (s *MemoryStreamStore) Reset(ctx context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.streams = make(map[string]*tableStream)
	s.clearRows(ctx)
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
		streams[k] = &tableStream{info: ts.Info, records: ts.Records, nextSeq: ts.NextSeq}
		if s.rows != nil {
			for _, rec := range ts.Records {
				if err := s.keepRow(ctx, k, rec); err != nil {
					return err
				}
			}
			streams[k].records = nil
			s.saveInfo(ctx, ts.Info)
		}
	}
	s.streams = streams
	return nil
}

// SnapshotDataPaths names the contents a resources-only export empties.
func (s *MemoryStreamStore) SnapshotDataPaths() []string {
	return []string{"*/records"}
}
