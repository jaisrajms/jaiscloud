package kinesis

import (
	"context"
	"encoding/json"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"jaiscloud/internal/aws/store/records"
	"jaiscloud/internal/clock"
)

const (
	recordKind   = "kinesis"
	iteratorTTL  = 5 * time.Minute
	maxReadBytes = 10 * 1024 * 1024
)

// SetRecords keeps records in rows instead of memory. Call it before serving.
// An iterator position is then a sequence number rather than a slice index.
func (s *MemoryKinesisStore) SetRecords(rows *records.Store) { s.rows = rows }

func internalError(err error) error {
	slog.Error("kinesis: records", "err", err)
	return &KinesisError{Code: "InternalFailure", Message: "The request could not be completed", Status: 500}
}

func (s *MemoryKinesisStore) addRecord(st *streamState, shard *shardState, rec Record) error {
	if s.rows == nil {
		shard.Records = append(shard.Records, rec)
		return nil
	}
	data, err := json.Marshal(rec)
	if err != nil {
		return internalError(err)
	}
	ctx := context.Background()
	arn, id := records.ARNOwner(st.Stream.ARN), shard.Shard.ShardID
	if err := s.rows.Put(ctx, recordKind, arn, id, int64(shard.NextSeq), rec.ApproximateArrivalTime, data); err != nil {
		return internalError(err)
	}
	retention := time.Duration(st.Stream.RetentionPeriodHours) * time.Hour
	if err := s.rows.DropBefore(ctx, recordKind, arn, id, clock.Now().Add(-retention)); err != nil {
		return internalError(err)
	}
	return nil
}

func (s *MemoryKinesisStore) dropRecords(arn string) error {
	if s.rows == nil {
		return nil
	}
	if err := s.rows.Delete(context.Background(), recordKind, records.ARNOwner(arn)); err != nil {
		return internalError(err)
	}
	return nil
}

// position returns where an iterator of the given type starts reading.
func (s *MemoryKinesisStore) position(arn string, ss *shardState, iterType ShardIteratorType, seq string, timestamp *time.Time) (int, error) {
	after := 0
	switch iterType {
	case IterTrimHorizon:
		return 0, nil
	case IterLatest:
		if s.rows == nil {
			return len(ss.Records), nil
		}
		return int(ss.NextSeq) + 1, nil
	case IterAtSequenceNumber, IterAfterSequenceNumber:
		if seq == "" {
			return 0, &KinesisError{Code: "InvalidArgumentException", Message: "SequenceNumber required", Status: 400}
		}
		if iterType == IterAfterSequenceNumber {
			after = 1
		}
		if s.rows == nil {
			return findSeqPosition(ss.Records, seq, after == 1), nil
		}
		n, err := strconv.Atoi(strings.TrimLeft(seq, "0"))
		if err != nil {
			return int(ss.NextSeq) + 1, nil
		}
		return n + after, nil
	case IterAtTimestamp:
		if timestamp == nil {
			return 0, nil
		}
		if s.rows == nil {
			return findTimestampPosition(ss.Records, *timestamp), nil
		}
		row, found, err := s.rows.First(context.Background(),
			records.Query{Kind: recordKind, Owner: records.ARNOwner(arn), Part: &ss.Shard.ShardID, Since: *timestamp})
		if err != nil {
			return 0, internalError(err)
		}
		if !found {
			return int(ss.NextSeq) + 1, nil
		}
		return int(row.Seq), nil
	}
	return 0, &KinesisError{Code: "InvalidArgumentException", Message: "Unknown iterator type: " + string(iterType), Status: 400}
}

// read returns the records from pos on, the position after them, how far that is
// behind the newest record and whether records remain.
func (s *MemoryKinesisStore) read(st *streamState, ss *shardState, pos, limit int) (out []Record, next int, millisBehind int64, more bool, err error) {
	retention := time.Duration(st.Stream.RetentionPeriodHours) * time.Hour
	cutoff := clock.Now().Add(-retention)
	pos = max(pos, 0)
	next = pos

	size := 0
	take := func(r Record) bool {
		if size+len(r.Data) > maxReadBytes {
			return false
		}
		out = append(out, r)
		size += len(r.Data)
		return true
	}

	var latest time.Time
	if s.rows == nil {
		for i := pos; i < len(ss.Records) && len(out) < limit; i++ {
			r := ss.Records[i]
			if !r.ApproximateArrivalTime.Before(cutoff) && !take(r) {
				break
			}
			next = i + 1
		}
		more = next < len(ss.Records)
		if len(ss.Records) > 0 {
			latest = ss.Records[len(ss.Records)-1].ApproximateArrivalTime
		}
	} else {
		ctx := context.Background()
		q := records.Query{Kind: recordKind, Owner: records.ARNOwner(st.Stream.ARN), Part: &ss.Shard.ShardID,
			From: int64(pos), Since: cutoff, Limit: limit}
		var bad error
		if err = s.rows.Scan(ctx, q, func(row records.Row) bool {
			var r Record
			if bad = json.Unmarshal(row.Data, &r); bad != nil || !take(r) {
				return false
			}
			next = int(row.Seq) + 1
			return true
		}); err == nil {
			err = bad
		}
		if err != nil {
			return nil, 0, 0, false, internalError(err)
		}
		row, found, lerr := s.rows.First(ctx, records.Query{Kind: recordKind, Owner: records.ARNOwner(st.Stream.ARN),
			Part: &ss.Shard.ShardID, Since: cutoff, Descending: true})
		if lerr != nil {
			return nil, 0, 0, false, internalError(lerr)
		}
		if found {
			var r Record
			if uerr := json.Unmarshal(row.Data, &r); uerr != nil {
				return nil, 0, 0, false, internalError(uerr)
			}
			latest, more = r.ApproximateArrivalTime, row.Seq >= int64(next)
		}
	}

	if !latest.IsZero() {
		if len(out) == 0 {
			millisBehind = clock.Now().Sub(latest).Milliseconds()
		} else if d := latest.Sub(out[len(out)-1].ApproximateArrivalTime); d > 0 {
			millisBehind = d.Milliseconds()
		}
	}
	return out, next, millisBehind, more, nil
}

// adopt moves records carried by a state document into rows.
func (s *MemoryKinesisStore) adopt(ctx context.Context, snap *snapshotData) error {
	if s.rows == nil {
		return nil
	}
	for arn, st := range snap.Streams {
		for _, sh := range st.Shards {
			for _, rec := range sh.Records {
				seq, err := strconv.ParseInt(strings.TrimLeft(rec.SequenceNumber, "0"), 10, 64)
				if err != nil {
					continue
				}
				data, err := json.Marshal(rec)
				if err != nil {
					return err
				}
				if err := s.rows.Keep(ctx, recordKind, records.ARNOwner(arn), sh.Shard.ShardID, seq, rec.ApproximateArrivalTime, data); err != nil {
					return err
				}
			}
			if len(sh.Records) > 0 {
				// Positions of its iterators counted records held in memory.
				for id, it := range snap.Iterators {
					if it.StreamARN == arn {
						delete(snap.Iterators, id)
					}
				}
			}
			sh.Records = nil
			// The saved counter may be behind the rows if the server stopped
			// between writing a record and saving the state.
			last, found, err := s.rows.First(ctx,
				records.Query{Kind: recordKind, Owner: records.ARNOwner(arn), Part: &sh.Shard.ShardID, Descending: true})
			if err != nil {
				return err
			}
			if found {
				sh.NextSeq = max(sh.NextSeq, uint64(last.Seq))
			}
		}
	}
	return nil
}
