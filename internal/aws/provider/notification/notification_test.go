package notification_test

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/provider/notification"
	sqsstore "jaiscloud/internal/aws/store/sqs"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/events"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setupSNS(t *testing.T) (*notification.SNSProvider, string) {
	t.Helper()
	rs := store.NewMemoryResourceStore()
	ms := sqsstore.NewMemoryMessageStore()
	p := notification.New(rs, ms, events.NewEventBus())
	arn := "arn:aws:sns:us-east-1:000000000000:t.fifo"
	return p, arn
}

func snsNR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "sns",
		Region:    "us-east-1",
		AccountID: "000000000000",
		Clock:     clock.RealClock{},
		Params:    params,
		ResourceID: func(resourceType, name string) string {
			return "arn:aws:sns:us-east-1:000000000000:" + name
		},
	}
}

func callSNS(t *testing.T, routes map[string]provider.HandlerFunc, action string, params map[string]any) map[string]any {
	t.Helper()
	resp, err := routes["Notification."+action](context.Background(), snsNR(params))
	require.NoError(t, err)
	return resp.Data
}

func TestCreateTopic_AppliesAttributesAndTags(t *testing.T) {
	p, arn := setupSNS(t)
	routes := p.Routes()

	callSNS(t, routes, "CreateTopic", map[string]any{
		"Name":       "t.fifo",
		"Attributes": map[string]string{"FifoTopic": "true", "ContentBasedDeduplication": "true"},
		"Tags":       []any{map[string]any{"Key": "a", "Value": "b"}},
	})

	attrs := callSNS(t, routes, "GetTopicAttributes", map[string]any{"TopicArn": arn})
	topicAttrs := attrs["Attributes"].(map[string]string)
	assert.Equal(t, "true", topicAttrs["ContentBasedDeduplication"])

	tags := callSNS(t, routes, "ListTagsForResource", map[string]any{"ResourceArn": arn})
	assert.Equal(t, []map[string]any{{"Key": "a", "Value": "b"}}, tags["Tags"])
}
