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
func archiveKey(account, region, name string) string { return account + "/" + region + "/" + name }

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
func (p *EventBridgeProvider) forArchivedEvents(ctx context.Context, name string, fn func(map[string]any)) {
	if p.rows == nil {
		p.archiveMu.Lock()
		events := slices.Clone(p.archiveEvents[name])
		p.archiveMu.Unlock()
		for _, e := range events {
			fn(e)
		}
		return
	}
	last, found, err := p.rows.First(ctx, records.Query{Kind: archiveKind, Owner: name, Descending: true})
	if err != nil {
		slog.Error("eventbridge: replay", "archive", name, "err", err)
		return
	}
	for from := int64(0); found && from <= last.Seq; {
		var batch [][]byte
		err := p.rows.Scan(ctx, records.Query{Kind: archiveKind, Owner: name, From: from, Limit: 10},
			func(row records.Row) bool {
				if row.Seq > last.Seq {
					return false
				}
				batch = append(batch, row.Data)
				from = row.Seq + 1
				return true
			})
		if err != nil {
			slog.Error("eventbridge: replay", "archive", name, "err", err)
			return
		}
		if len(batch) == 0 {
			return
		}
		for _, data := range batch {
			var e map[string]any
			if err := json.Unmarshal(data, &e); err != nil {
				slog.Error("eventbridge: unreadable archived event", "archive", name, "err", err)
				continue
			}
			fn(e)
		}
	}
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

func (p *EventBridgeProvider) clearArchives(ctx context.Context) {
	if p.rows == nil {
		return
	}
	if err := p.rows.Clear(ctx, archiveKind); err != nil {
		slog.Error("eventbridge: reset archives", "err", err)
	}
}
