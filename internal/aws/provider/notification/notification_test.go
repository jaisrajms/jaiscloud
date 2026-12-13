package notification_test

import (
	"context"
	"encoding/json"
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

const testAccount = "000000000000"

func testTopicARN(name string) string {
	return "arn:aws:sns:us-east-1:" + testAccount + ":" + name
}

func createTopic(t *testing.T, routes map[string]provider.HandlerFunc, params map[string]any) string {
	t.Helper()
	data := callSNS(t, routes, "CreateTopic", params)
	return data["TopicArn"].(string)
}

func topicAttrs(t *testing.T, routes map[string]provider.HandlerFunc, arn string) map[string]string {
	t.Helper()
	data := callSNS(t, routes, "GetTopicAttributes", map[string]any{"TopicArn": arn})
	return data["Attributes"].(map[string]string)
}

// A topic created without DisplayName must report an empty DisplayName, never
// the topic name. Real SNS returns the key with an empty value.
func TestCreateTopic_DisplayNameIsEmptyWhenNotSupplied(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()

	arn := createTopic(t, routes, map[string]any{"Name": "plain-topic"})

	got, ok := topicAttrs(t, routes, arn)["DisplayName"]
	assert.True(t, ok, "DisplayName must be present, matching real SNS")
	assert.Equal(t, "", got)
}

func TestCreateTopic_KeepsExplicitDisplayName(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()

	arn := createTopic(t, routes, map[string]any{
		"Name":       "named-topic",
		"Attributes": map[string]string{"DisplayName": "hello"},
	})

	assert.Equal(t, "hello", topicAttrs(t, routes, arn)["DisplayName"])
}

func TestSetTopicAttributes_DisplayNameEmptyClears(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()

	arn := createTopic(t, routes, map[string]any{"Name": "clear-topic"})
	callSNS(t, routes, "SetTopicAttributes", map[string]any{
		"TopicArn":       arn,
		"AttributeName":  "DisplayName",
		"AttributeValue": "",
	})

	assert.Equal(t, "", topicAttrs(t, routes, arn)["DisplayName"])
}

// CreateTopic is idempotent and must not rewrite an existing topic: the
// DisplayName set through SetTopicAttributes survives a re-create.
func TestCreateTopic_IdempotentPreservesAttributes(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()

	arn := createTopic(t, routes, map[string]any{"Name": "idem-topic"})
	callSNS(t, routes, "SetTopicAttributes", map[string]any{
		"TopicArn":       arn,
		"AttributeName":  "DisplayName",
		"AttributeValue": "kept",
	})

	again := createTopic(t, routes, map[string]any{"Name": "idem-topic"})
	assert.Equal(t, arn, again)
	assert.Equal(t, "kept", topicAttrs(t, routes, arn)["DisplayName"])
}

func TestCreateTopic_RecreateKeepsTags(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()

	arn := createTopic(t, routes, map[string]any{
		"Name": "tagged-topic",
		"Tags": []any{map[string]any{"Key": "env", "Value": "prod"}},
	})
	createTopic(t, routes, map[string]any{"Name": "tagged-topic"})

	tags := callSNS(t, routes, "ListTagsForResource", map[string]any{"ResourceArn": arn})
	assert.Equal(t, []map[string]any{{"Key": "env", "Value": "prod"}}, tags["Tags"])
}

func TestCreateTopic_RejectsConflictingDisplayName(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()

	createTopic(t, routes, map[string]any{
		"Name":       "conflict-topic",
		"Attributes": map[string]string{"DisplayName": "hello"},
	})

	_, err := routes["Notification.CreateTopic"](context.Background(), snsNR(map[string]any{
		"Name":       "conflict-topic",
		"Attributes": map[string]string{"DisplayName": "other"},
	}))
	require.Error(t, err)
	var perr *model.ProviderError
	require.ErrorAs(t, err, &perr)
	assert.Equal(t, "InvalidParameter", perr.Code)
	assert.Equal(t, 400, perr.HTTPStatus)
	assert.Contains(t, perr.Message, "already exists with different attributes")
}

func TestCreateTopic_FIFODisplayNameIsEmptyWhenNotSupplied(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()

	arn := createTopic(t, routes, map[string]any{
		"Name":       "orders.fifo",
		"Attributes": map[string]string{"FifoTopic": "true"},
	})

	attrs := topicAttrs(t, routes, arn)
	assert.Equal(t, "", attrs["DisplayName"])
	assert.Equal(t, "true", attrs["FifoTopic"])
}

// FIFO topics created through Terraform can be re-created with FifoTopic=false
// absent from storage; that is not a conflict.
func TestCreateTopic_FifoTopicFalseIsNotAConflict(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()

	arn := createTopic(t, routes, map[string]any{"Name": "standard-topic"})
	again := createTopic(t, routes, map[string]any{
		"Name":       "standard-topic",
		"Attributes": map[string]string{"FifoTopic": "false"},
	})
	assert.Equal(t, arn, again)
}

func TestCreateTopic_DefaultPolicyAndOwner(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()

	arn := createTopic(t, routes, map[string]any{"Name": "owned-topic"})
	attrs := topicAttrs(t, routes, arn)

	assert.Equal(t, testAccount, attrs["Owner"])
	var policy struct {
		Statement []struct {
			Principal struct {
				AWS string `json:"AWS"`
			} `json:"Principal"`
			Resource string `json:"Resource"`
		} `json:"Statement"`
	}
	require.NoError(t, json.Unmarshal([]byte(attrs["Policy"]), &policy))
	require.Len(t, policy.Statement, 1)
	assert.Equal(t, "*", policy.Statement[0].Principal.AWS)
	assert.Equal(t, arn, policy.Statement[0].Resource)
}
