package events

import (
	"context"
	"encoding/json"
	"testing"

	ev "jaiscloud/internal/events"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestRuleARNIncludesCustomBus pins the AWS rule-ARN shape: a rule on the
// default bus is "rule/<name>", a rule on a custom bus is
// "rule/<busName>/<name>". The test helper's ResourceID keeps the resource kind
// verbatim, so the assertion is against "events-rule/<bus>/<name>".
func TestRuleARNIncludesCustomBus(t *testing.T) {
	p := New(store.NewMemoryResourceStore(), nil, ev.NewEventBus())
	ctx := context.Background()

	_, err := p.PutRule(ctx, ebRequest(map[string]any{
		"Name":         "r",
		"EventBusName": "my-bus",
	}))
	require.NoError(t, err)

	desc, err := p.DescribeRule(ctx, ebRequest(map[string]any{
		"Name":         "r",
		"EventBusName": "my-bus",
	}))
	require.NoError(t, err)
	assert.Equal(t, "arn:aws:events:us-east-1:000000000000:events-rule/my-bus/r", desc.Data["Arn"])

	// The bus may be named by ARN wherever AWS accepts "name or ARN".
	busARN := "arn:aws:events:us-east-1:000000000000:event-bus/my-bus"
	byARN, err := p.DescribeRule(ctx, ebRequest(map[string]any{
		"Name":         "r",
		"EventBusName": busARN,
	}))
	require.NoError(t, err)
	assert.Equal(t, "r", byARN.Data["Name"])

	// A default-bus rule keeps the short form.
	_, err = p.PutRule(ctx, ebRequest(map[string]any{"Name": "default-rule"}))
	require.NoError(t, err)
	def, err := p.DescribeRule(ctx, ebRequest(map[string]any{"Name": "default-rule"}))
	require.NoError(t, err)
	assert.Equal(t, "arn:aws:events:us-east-1:000000000000:events-rule/default-rule", def.Data["Arn"])
}

// TestUpdateArchiveClearsDescription verifies an explicit empty Description
// clears an archive description instead of being ignored (AC7).
func TestUpdateArchiveClearsDescription(t *testing.T) {
	p := New(store.NewMemoryResourceStore(), nil, ev.NewEventBus())
	ctx := context.Background()

	_, err := p.CreateArchive(ctx, ebRequest(map[string]any{
		"ArchiveName":    "a1",
		"EventSourceArn": "arn:aws:events:us-east-1:000000000000:event-bus/default",
		"Description":    "archive description",
	}))
	require.NoError(t, err)

	_, err = p.UpdateArchive(ctx, ebRequest(map[string]any{
		"ArchiveName": "a1",
		"Description": "",
	}))
	require.NoError(t, err)

	got, err := p.DescribeArchive(ctx, ebRequest(map[string]any{"ArchiveName": "a1"}))
	require.NoError(t, err)
	archive := got.Data["Archive"]
	raw, _ := json.Marshal(archive)
	var m map[string]any
	require.NoError(t, json.Unmarshal(raw, &m))
	assert.True(t, m["Description"] == nil || m["Description"] == "",
		"a cleared description must not read back as the old value: %#v", m["Description"])
}
