package cloudwatch

import (
	"context"
	"encoding/json"
	"log/slog"

	"jaiscloud/internal/aws/store/records"
	"jaiscloud/internal/model"
)

// A datapoint is one row, owned by its account; the part names its series. A
// series keeps the newest ringSize datapoints, as the in-memory ring does.
const pointKind = "cw-metric"

type seriesName struct{ namespace, name string }

// SetRecords keeps datapoints in rows instead of memory. Call it before serving.
func (p *Provider) SetRecords(rows *records.Store) { p.rows = rows }

func seriesPart(ns, name string, dims map[string]string) string {
	part, _ := json.Marshal([]string{ns, name, ringKey(ns, name, dims)})
	return string(part)
}

func pointsFailed(err error) error {
	slog.Error("cloudwatch: datapoints", "err", err)
	return &model.ProviderError{Code: "InternalServiceError", Message: "The request could not be completed", HTTPStatus: 500}
}

// The methods below are called with p.mu held.

func (p *Provider) addPoint(ctx context.Context, account, ns, name string, dp datapoint) error {
	if p.rows == nil {
		key := account + "\x00" + ringKey(ns, name, dp.Dims)
		ring, exists := p.metrics[key]
		if !exists {
			ring = &metricRing{account: account, namespace: ns, name: name}
			p.metrics[key] = ring
		}
		ring.add(dp)
		return nil
	}
	data, err := json.Marshal(dp)
	if err != nil {
		return pointsFailed(err)
	}
	if err := p.rows.Add(ctx, pointKind, account, seriesPart(ns, name, dp.Dims), dp.Timestamp, data); err != nil {
		return pointsFailed(err)
	}
	return nil
}

// trimSeries drops datapoints beyond the newest ringSize of a series.
func (p *Provider) trimSeries(ctx context.Context, account, part string) error {
	if err := p.rows.KeepNewest(ctx, pointKind, account, part, ringSize); err != nil {
		return pointsFailed(err)
	}
	return nil
}

// points returns the datapoints of a series and whether it exists.
func (p *Provider) points(ctx context.Context, account, ns, name string, dims map[string]string) ([]datapoint, bool, error) {
	if p.rows == nil {
		ring, ok := p.metrics[account+"\x00"+ringKey(ns, name, dims)]
		if !ok {
			return nil, false, nil
		}
		return ring.points, true, nil
	}
	part := seriesPart(ns, name, dims)
	var out []datapoint
	err := p.rows.Scan(ctx, records.Query{Kind: pointKind, Owner: account, Part: &part}, func(row records.Row) bool {
		var dp datapoint
		if err := json.Unmarshal(row.Data, &dp); err != nil {
			slog.Error("cloudwatch: unreadable datapoint", "series", part, "err", err)
			return true
		}
		out = append(out, dp)
		return true
	})
	if err != nil {
		return nil, false, pointsFailed(err)
	}
	return out, len(out) > 0, nil
}

// series returns the series of an account.
func (p *Provider) series(ctx context.Context, account string) ([]seriesName, error) {
	var out []seriesName
	if p.rows == nil {
		for _, r := range p.metrics {
			if r.account == account {
				out = append(out, seriesName{r.namespace, r.name})
			}
		}
		return out, nil
	}
	parts, err := p.rows.Parts(ctx, pointKind, account)
	if err != nil {
		return nil, pointsFailed(err)
	}
	for _, part := range parts {
		var fields []string
		if err := json.Unmarshal([]byte(part), &fields); err != nil || len(fields) != 3 {
			slog.Error("cloudwatch: unreadable series", "series", part)
			continue
		}
		out = append(out, seriesName{fields[0], fields[1]})
	}
	return out, nil
}

func (p *Provider) clearPoints(ctx context.Context) {
	if p.rows == nil {
		return
	}
	if err := p.rows.Clear(ctx, pointKind); err != nil {
		slog.Error("cloudwatch: reset datapoints", "err", err)
	}
}

// add appends a datapoint, overwriting the oldest once the ring is full.
func (r *metricRing) add(dp datapoint) {
	if len(r.points) < ringSize {
		r.points = append(r.points, dp)
	} else {
		r.points[r.idx] = dp
	}
	r.idx = (r.idx + 1) % ringSize
}
