package logs

import (
	"context"
	"testing"

	"jaiscloud/internal/model"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func persistNR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "logs",
		Region:    "us-east-1",
		AccountID: "000000000000",
		Params:    params,
		ResourceID: func(_, name string) string {
			return "arn:aws:logs:us-east-1:000000000000:log-group:" + name
		},
	}
}

func callLogsP(t *testing.T, p *Provider, action string, params map[string]any) map[string]any {
	t.Helper()
	resp, err := p.Routes()["CloudWatchLogs."+action](context.Background(), persistNR(params))
	require.NoError(t, err)
	return resp.Data
}

func TestLogsStatePersistsThroughResourceStore(t *testing.T) {
	rs := store.NewMemoryResourceStore()
	first := NewWithStore(rs)

	callLogsP(t, first, "CreateLogGroup", map[string]any{
		"logGroupName": "/persist/group",
		"tags":         map[string]any{"env": "prod"},
	})
	callLogsP(t, first, "PutRetentionPolicy", map[string]any{
		"logGroupName":    "/persist/group",
		"retentionInDays": float64(7),
	})
	callLogsP(t, first, "PutSubscriptionFilter", map[string]any{
		"logGroupName":   "/persist/group",
		"filterName":     "sub",
		"filterPattern":  "",
		"destinationArn": "arn:aws:lambda:us-east-1:000000000000:function:dest",
	})
	callLogsP(t, first, "PutMetricFilter", map[string]any{
		"logGroupName":  "/persist/group",
		"filterName":    "errors",
		"filterPattern": "ERROR",
		"metricTransformations": []any{
			map[string]any{"metricName": "ErrorCount", "metricNamespace": "App", "metricValue": "1"},
		},
	})

	// A fresh provider over the same ResourceStore simulates a restart.
	second := NewWithStore(rs)
	groups := callLogsP(t, second, "DescribeLogGroups", map[string]any{})
	list := groups["logGroups"].([]any)
	require.Len(t, list, 1)
	group := list[0].(map[string]any)
	assert.Equal(t, "/persist/group", group["logGroupName"])
	assert.Equal(t, 7, group["retentionInDays"])

	tags := callLogsP(t, second, "ListTagsLogGroup", map[string]any{"logGroupName": "/persist/group"})
	assert.Equal(t, "prod", tags["tags"].(map[string]any)["env"])

	subs := callLogsP(t, second, "DescribeSubscriptionFilters", map[string]any{"logGroupName": "/persist/group"})
	require.Len(t, subs["subscriptionFilters"], 1)

	metrics := callLogsP(t, second, "DescribeMetricFilters", map[string]any{"logGroupName": "/persist/group"})
	require.Len(t, metrics["metricFilters"], 1)
}

func TestLogsResetClearsPersistedState(t *testing.T) {
	ctx := context.Background()
	rs := store.NewMemoryResourceStore()
	p := NewWithStore(rs)
	callLogsP(t, p, "CreateLogGroup", map[string]any{"logGroupName": "/persist/reset"})
	p.Reset(ctx)

	restarted := NewWithStore(rs)
	groups := callLogsP(t, restarted, "DescribeLogGroups", map[string]any{})
	assert.Empty(t, groups["logGroups"].([]any))
}
