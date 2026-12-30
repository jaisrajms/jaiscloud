package cloudwatch

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
)

// metricRingSnapshot is the JSON form of one in-memory metric ring. The ring's
// fields are unexported, so snapshot/restore goes through this DTO.
type metricRingSnapshot struct {
	Account   string      `json:"account"`
	Namespace string      `json:"namespace"`
	Name      string      `json:"name"`
	Points    []datapoint `json:"points"`
	Idx       int         `json:"idx"`
}

type cloudwatchSnapshot struct {
	Rings map[string]metricRingSnapshot `json:"rings"`
}

// IsEmpty implements admin.Snapshotter. Alarms and dashboards live in the
// ResourceStore (the "resources" snapshotter); this Snapshotter owns the
// metric-data rings only.
func (p *Provider) IsEmpty(_ context.Context) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.metrics) == 0, nil
}

// Snapshot implements admin.Snapshotter. It serializes every metric-data ring
// so export/import (and the file-backend state.json loop) preserves them.
func (p *Provider) Snapshot(_ context.Context, w io.Writer) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	snap := cloudwatchSnapshot{Rings: make(map[string]metricRingSnapshot, len(p.metrics))}
	for key, ring := range p.metrics {
		if ring == nil {
			continue
		}
		points := make([]datapoint, len(ring.points))
		copy(points, ring.points)
		snap.Rings[key] = metricRingSnapshot{
			Account:   ring.account,
			Namespace: ring.namespace,
			Name:      ring.name,
			Points:    points,
			Idx:       ring.idx,
		}
	}
	return json.NewEncoder(w).Encode(snap)
}

// Restore implements admin.Snapshotter, replacing all metric rings atomically.
func (p *Provider) Restore(ctx context.Context, r io.Reader) error {
	var snap cloudwatchSnapshot
	if err := json.NewDecoder(r).Decode(&snap); err != nil {
		return fmt.Errorf("cloudwatch snapshot decode: %w", err)
	}
	// Build and validate the replacement rings first so an invalid payload
	// cannot partially mutate live state.
	next := make(map[string]*metricRing, len(snap.Rings))
	for key, rs := range snap.Rings {
		if len(rs.Points) > ringSize {
			return fmt.Errorf("cloudwatch snapshot ring %q has %d points (max %d)", key, len(rs.Points), ringSize)
		}
		points := append([]datapoint(nil), rs.Points...)
		idx := len(points) % ringSize
		if len(points) == ringSize {
			idx = (rs.Idx%ringSize + ringSize) % ringSize
		}
		next[key] = &metricRing{
			account:   rs.Account,
			namespace: rs.Namespace,
			name:      rs.Name,
			points:    points,
			idx:       idx,
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.rows != nil {
		// Datapoints in a state document move to their rows.
		for _, ring := range next {
			for _, dp := range ring.points {
				if dp.Timestamp.IsZero() {
					continue
				}
				if err := p.addPoint(ctx, ring.account, ring.namespace, ring.name, dp); err != nil {
					return err
				}
				if err := p.trimSeries(ctx, ring.account, seriesPart(ring.namespace, ring.name, dp.Dims)); err != nil {
					return err
				}
			}
		}
		next = map[string]*metricRing{}
	}
	p.metrics = next
	return nil
}

// SnapshotDataPaths names the contents a resources-only export empties: every
// metric ring holds datapoints.
func (p *Provider) SnapshotDataPaths() []string {
	return []string{"rings"}
}
