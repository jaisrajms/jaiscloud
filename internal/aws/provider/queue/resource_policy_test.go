package queue_test

import (
	"context"
	"errors"
	"testing"

	"jaiscloud/internal/aws/provider/queue"
	sqsstore "jaiscloud/internal/aws/store/sqs"
	"jaiscloud/internal/events"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestQueueProvider_ResourcePolicyAndTagsLookup(t *testing.T) {
	p, _, _ := setup(t)
	routes := p.Routes()
	policy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"sns.amazonaws.com"},"Action":"sqs:SendMessage","Resource":"*"}]}`
	if _, err := routes["Queue.CreateQueue"](context.Background(), nr(map[string]any{
		"QueueName":  testQueueName,
		"Attributes": map[string]string{"Policy": policy},
	})); err != nil {
		t.Fatal(err)
	}
	if _, err := routes["Queue.TagQueue"](context.Background(), nr(map[string]any{
		"QueueUrl": testQueueURL,
		"Tags":     map[string]string{"team": "data"},
	})); err != nil {
		t.Fatal(err)
	}
	arn := "arn:aws:sqs:us-east-1:000000000000:" + testQueueName
	got, err := p.ResourcePolicyDocument(context.Background(), arn)
	require.NoError(t, err)
	assert.Equal(t, policy, got)
	tags, err := p.ResourceTagsForARN(context.Background(), arn)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"team": "data"}, tags)

	if _, err := routes["Queue.AddPermission"](context.Background(), nr(map[string]any{
		"QueueUrl":     testQueueURL,
		"Label":        "publish",
		"ActionName":   []string{"SendMessage"},
		"AWSAccountId": []string{"222222222222"},
	})); err != nil {
		t.Fatal(err)
	}
	got, err = p.ResourcePolicyDocument(context.Background(), arn)
	require.NoError(t, err)
	assert.Contains(t, got, `"AWS":["222222222222"]`)
	assert.Contains(t, got, `"sqs:SendMessage"`)
}

type failingListStore struct {
	store.ResourceStore
	err error
}

func (s failingListStore) List(context.Context, string, string, string, string) ([]store.ResourceEntry, error) {
	return nil, s.err
}

func TestQueueProvider_ResourcePolicyLookupPropagatesStoreErrors(t *testing.T) {
	rs := store.NewMemoryResourceStore()
	ms := sqsstore.NewMemoryMessageStore()
	p := queue.New(failingListStore{ResourceStore: rs, err: errors.New("store offline")}, ms, events.NewEventBus())
	arn := "arn:aws:sqs:us-east-1:000000000000:orders"
	if _, err := p.ResourcePolicyDocument(context.Background(), arn); err == nil {
		t.Fatal("ResourcePolicyDocument should propagate non-not-found store errors")
	}
	if _, err := p.ResourceTagsForARN(context.Background(), arn); err == nil {
		t.Fatal("ResourceTagsForARN should propagate non-not-found store errors")
	}
	if _, err := p.RedriveSourceQueueARNs(context.Background(), arn); err == nil {
		t.Fatal("RedriveSourceQueueARNs should propagate store errors")
	}
}
