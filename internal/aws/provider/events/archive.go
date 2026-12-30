package events

import (
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"time"

	"jaiscloud/internal/aws/store/records"
	"jaiscloud/internal/clock"
)

// An archived event is one row, owned by its archive.
const archiveKind = "eb-archive"

// archiveKey identifies an archive's events: names repeat across accounts and
// regions.
func archiveKey(account, region, name string) string { return records.Owner(account, region, name) }

// SetRecords keeps archived events in rows instead of memory. Call it before
// serving.
func (p *EventBridgeProvider) SetRecords(rows *records.Store) { p.rows = rows }

func (p *EventBridgeProvider) archiveEvent(ctx context.Context, key string, arch ebArchive, envelope map[string]any) {
	if p.rows == nil {
		p.archiveMu.Lock()
		p.archiveEvents[key] = append(p.archiveEvents[key], envelope)
		p.archiveMu.Unlock()
		return
	}
	data, err := json.Marshal(envelope)
	if err == nil {
		err = p.rows.Add(ctx, archiveKind, key, "", clock.Now(), data)
	}
	if err == nil && arch.RetentionDays > 0 {
		cutoff := clock.Now().Add(-time.Duration(arch.RetentionDays) * 24 * time.Hour)
		err = p.rows.DropBefore(ctx, archiveKind, key, "", cutoff)
	}
	if err != nil {
		slog.Error("eventbridge: archive event", "archive", arch.Name, "err", err)
	}
}

// forArchivedEvents calls fn for each event the archive holds now, oldest first.
// Rows are read a few at a time, and none while fn runs.
func (p *EventBridgeProvider) forArchivedEvents(ctx context.Context, key string, fn func(map[string]any)) error {
	if p.rows == nil {
		p.archiveMu.Lock()
		events := slices.Clone(p.archiveEvents[key])
		p.archiveMu.Unlock()
		for _, e := range events {
			fn(e)
		}
		return nil
	}
	last, found, err := p.rows.First(ctx, archiveQuery(key, true))
	if err != nil {
		return err
	}
	for from := int64(0); found && from <= last.Seq; {
		q := archiveQuery(key, false)
		q.From, q.Limit = from, 10
		var batch [][]byte
		err := p.rows.Scan(ctx, q, func(row records.Row) bool {
			if row.Seq > last.Seq {
				return false
			}
			batch = append(batch, row.Data)
			from = row.Seq + 1
			return true
		})
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			break
		}
		for _, data := range batch {
			var e map[string]any
			if err := json.Unmarshal(data, &e); err != nil {
				return err
			}
			fn(e)
		}
	}
	return nil
}

// archiveQuery selects the events of an archive, in the order of the key.
func archiveQuery(key string, descending bool) records.Query {
	part := ""
	return records.Query{Kind: archiveKind, Owner: key, Part: &part, Descending: descending}
}

func (p *EventBridgeProvider) dropArchive(ctx context.Context, name string) {
	if p.rows == nil {
		p.archiveMu.Lock()
		delete(p.archiveEvents, name)
		p.archiveMu.Unlock()
		return
	}
	if err := p.rows.Delete(ctx, archiveKind, name); err != nil {
		slog.Error("eventbridge: delete archive", "archive", name, "err", err)
	}
}
