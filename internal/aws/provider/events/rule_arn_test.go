package events

import (
	"context"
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
