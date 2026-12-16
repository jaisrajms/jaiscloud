package cloudwatch

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"jaiscloud/internal/model"
)

func TestProviderSnapshotMetricDataRoundTrip(t *testing.T) {
	ctx := context.Background()
	p := New(nil, nil)
	empty, err := p.IsEmpty(ctx)
	require.NoError(t, err)
	require.True(t, empty)

	ts := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	_, err = p.PutMetricData(ctx, &model.NormalizedRequest{AccountID: "000000000000", Params: map[string]any{
		"Namespace":                      "RT/Test",
		"MetricData.member.1.MetricName": "Errors",
		"MetricData.member.1.Value":      10.0,
		"MetricData.member.1.Unit":       "Count",
		"MetricData.member.1.Timestamp":  ts.Format(time.RFC3339),
		"MetricData.member.2.MetricName": "Errors",
		"MetricData.member.2.Value":      5.0,
		"MetricData.member.2.Unit":       "Count",
		"MetricData.member.2.Timestamp":  ts.Add(time.Second).Format(time.RFC3339),
	}})
	require.NoError(t, err)
	empty, err = p.IsEmpty(ctx)
	require.NoError(t, err)
	require.False(t, empty)

	var buf bytes.Buffer
	require.NoError(t, p.Snapshot(ctx, &buf))

	p2 := New(nil, nil)
	require.NoError(t, p2.Restore(ctx, &buf))
	stats, err := p2.GetMetricStatistics(ctx, &model.NormalizedRequest{AccountID: "000000000000", Params: map[string]any{
		"Namespace":           "RT/Test",
		"MetricName":          "Errors",
		"StartTime":           ts.Add(-time.Minute).Format(time.RFC3339),
		"EndTime":             ts.Add(time.Minute).Format(time.RFC3339),
		"Period":              60.0,
		"Statistics.member.1": "Sum",
	}})
	require.NoError(t, err)
	dps, _ := stats.Data["Datapoints"].([]any)
	require.Len(t, dps, 1)
	require.Equal(t, 15.0, dps[0].(map[string]any)["Sum"])

	// ListMetrics filters by ring.account; restored rings must keep it.
	listed, err := p2.ListMetrics(ctx, &model.NormalizedRequest{AccountID: "000000000000", Params: map[string]any{}})
	require.NoError(t, err)
	metrics, _ := listed.Data["Metrics"].([]any)
	require.Len(t, metrics, 1)
	require.Equal(t, "RT/Test", metrics[0].(map[string]any)["Namespace"])

	// Multiple accounts stay isolated across restore.
	_, err = p2.PutMetricData(ctx, &model.NormalizedRequest{AccountID: "111111111111", Params: map[string]any{
		"Namespace":                      "Other/NS",
		"MetricData.member.1.MetricName": "Requests",
		"MetricData.member.1.Value":      1.0,
		"MetricData.member.1.Timestamp":  ts.Format(time.RFC3339),
	}})
	require.NoError(t, err)
	var multiBuf bytes.Buffer
	require.NoError(t, p2.Snapshot(ctx, &multiBuf))
	p3 := New(nil, nil)
	require.NoError(t, p3.Restore(ctx, &multiBuf))
	listedOther, err := p3.ListMetrics(ctx, &model.NormalizedRequest{AccountID: "111111111111", Params: map[string]any{}})
	require.NoError(t, err)
	otherMetrics, _ := listedOther.Data["Metrics"].([]any)
	require.Len(t, otherMetrics, 1)
	require.Equal(t, "Other/NS", otherMetrics[0].(map[string]any)["Namespace"])

	// Invalid restore payloads must leave existing state untouched.
	before := len(p3.metrics)
	tooMany := make([]datapoint, ringSize+1)
	bad := cloudwatchSnapshot{Rings: map[string]metricRingSnapshot{
		"x": {Account: "000000000000", Namespace: "Bad", Name: "Bad", Points: tooMany},
	}}
	badRaw, err := json.Marshal(bad)
	require.NoError(t, err)
	require.Error(t, p3.Restore(ctx, bytes.NewReader(badRaw)))
	require.Len(t, p3.metrics, before)

	p3.Reset(ctx)
	empty, err = p3.IsEmpty(ctx)
	require.NoError(t, err)
	require.True(t, empty)
}
