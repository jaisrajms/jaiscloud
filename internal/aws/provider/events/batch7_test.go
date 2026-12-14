package events

import (
	"context"
	"testing"

	ev "jaiscloud/internal/events"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func ebRequest(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		AccountID: "000000000000",
		Region:    "us-east-1",
		Cloud:     model.CloudAWS,
		Params:    params,
		ResourceID: func(kind, name string) string {
			return "arn:aws:events:us-east-1:000000000000:" + kind + "/" + name
		},
	}
}

func listRuleTags(t *testing.T, p *EventBridgeProvider, ctx context.Context, arn string) map[string]string {
	t.Helper()
	resp, err := p.ListTagsForResource(ctx, ebRequest(map[string]any{"ResourceARN": arn}))
	require.NoError(t, err)
	out := map[string]string{}
	for _, raw := range resp.Data["Tags"].([]map[string]any) {
		out[raw["Key"].(string)] = raw["Value"].(string)
	}
	return out
}

func TestPutRuleStoresCreateTagsOnly(t *testing.T) {
	p := New(store.NewMemoryResourceStore(), nil, ev.NewEventBus())
	ctx := context.Background()
	arn := "arn:aws:events:us-east-1:000000000000:events-rule/r"

	_, err := p.PutRule(ctx, ebRequest(map[string]any{
		"Name": "r",
		"Tags": []any{
			map[string]any{"Key": "team", "Value": "a"},
		},
	}))
	require.NoError(t, err)
	tags := listRuleTags(t, p, ctx, arn)
	assert.Equal(t, map[string]string{"team": "a"}, tags)

	// PutRule on an existing rule does not replace its tags.
	_, err = p.PutRule(ctx, ebRequest(map[string]any{
		"Name": "r",
		"Tags": []any{
			map[string]any{"Key": "team", "Value": "b"},
			map[string]any{"Key": "env", "Value": "prod"},
		},
	}))
	require.NoError(t, err)
	tags = listRuleTags(t, p, ctx, arn)
	assert.Equal(t, map[string]string{"team": "a"}, tags)
}

func TestCreateEventBusAndArchiveStoreTags(t *testing.T) {
	p := New(store.NewMemoryResourceStore(), nil, ev.NewEventBus())
	ctx := context.Background()

	_, err := p.CreateEventBus(ctx, ebRequest(map[string]any{
		"Name": "custom",
		"Tags": []any{map[string]any{"Key": "bus", "Value": "yes"}},
	}))
	require.NoError(t, err)
	busARN := "arn:aws:events:us-east-1:000000000000:events-bus/custom"
	assert.Equal(t, map[string]string{"bus": "yes"}, listRuleTags(t, p, ctx, busARN))

	_, err = p.CreateArchive(ctx, ebRequest(map[string]any{
		"ArchiveName":    "a",
		"EventSourceArn": "arn:aws:events:us-east-1:000000000000:event-bus/default",
		"Tags":           []any{map[string]any{"Key": "archive", "Value": "yes"}},
	}))
	require.NoError(t, err)
	archiveARN := "arn:aws:events:us-east-1:000000000000:events-archive/a"
	assert.Equal(t, map[string]string{"archive": "yes"}, listRuleTags(t, p, ctx, archiveARN))
}
