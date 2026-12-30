package ses

import (
	"context"
	"encoding/json"
	"log/slog"

	"jaiscloud/internal/aws/store/records"
)

// A sent email is one row; the newest maxSentRing of each account and region
// are kept.
const sentKind = "ses-sent"

// SetRecords keeps sent emails in rows instead of memory. Call it before serving.
func (p *Provider) SetRecords(rows *records.Store) { p.rows = rows }

func (p *Provider) addSentRow(account, region string, email sentEmail) {
	ctx := context.Background()
	owner := records.Owner(account, region, "")
	data, err := json.Marshal(email)
	if err == nil {
		err = p.rows.Add(ctx, sentKind, owner, "", email.SentAt, data)
	}
	if err == nil {
		err = p.rows.KeepNewest(ctx, sentKind, owner, "", maxSentRing)
	}
	if err != nil {
		slog.Error("ses: record sent email", "err", err)
	}
}

func (p *Provider) sentRows() []sentEmail {
	var out []sentEmail
	err := p.rows.Scan(context.Background(), records.Query{Kind: sentKind}, func(row records.Row) bool {
		var e sentEmail
		if err := json.Unmarshal(row.Data, &e); err != nil {
			slog.Error("ses: unreadable sent email", "err", err)
			return true
		}
		out = append(out, e)
		return true
	})
	if err != nil {
		slog.Error("ses: read sent emails", "err", err)
	}
	return out
}
