package table_test

import (
	"context"
	"errors"
	"testing"

	"jaiscloud/internal/aws/provider/table"
	dynamostore "jaiscloud/internal/aws/store/dynamodb"
	streamstore "jaiscloud/internal/aws/store/stream"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTableProvider_ResourcePolicyAndTagsLookup(t *testing.T) {
	p, arn := setupTable(t)
	routes := p.Routes()
	callTable(t, routes, "CreateTable", map[string]any{
		"TableName":            "test",
		"KeySchema":            []any{map[string]any{"AttributeName": "id", "KeyType": "HASH"}},
		"AttributeDefinitions": []any{map[string]any{"AttributeName": "id", "AttributeType": "S"}},
		"BillingMode":          "PAY_PER_REQUEST",
		"Tags":                 []any{map[string]any{"Key": "team", "Value": "data"}},
	})
	policy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"dynamodb:GetItem","Resource":"` + arn + `"}]}`
	put := callTable(t, routes, "PutResourcePolicy", map[string]any{"ResourceArn": arn, "Policy": policy})
	assert.NotEmpty(t, put["RevisionId"])
	got := callTable(t, routes, "GetResourcePolicy", map[string]any{"ResourceArn": arn})
	assert.Equal(t, policy, got["Policy"])

	doc, err := p.ResourcePolicyDocument(context.Background(), arn)
	require.NoError(t, err)
	assert.Equal(t, policy, doc)
	// Index ARN resolves the owning table's policy and tags.
	indexARN := arn + "/index/by-status"
	doc, err = p.ResourcePolicyDocument(context.Background(), indexARN)
	require.NoError(t, err)
	assert.Equal(t, policy, doc)
	tags, err := p.ResourceTagsForARN(context.Background(), arn)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"team": "data"}, tags)

	callTable(t, routes, "DeleteResourcePolicy", map[string]any{"ResourceArn": arn})
	doc, err = p.ResourcePolicyDocument(context.Background(), arn)
	require.NoError(t, err)
	assert.Empty(t, doc)
}

type failingGetStore struct {
	store.ResourceStore
	err error
}

func (s failingGetStore) Get(context.Context, string, string, string, string) (store.ResourceEntry, error) {
	return store.ResourceEntry{}, s.err
}

func TestTableProvider_ResourcePolicyScopedToARN(t *testing.T) {
	p, arn := setupTable(t)
	routes := p.Routes()
	callTable(t, routes, "CreateTable", map[string]any{
		"TableName": "test",
		"KeySchema": []any{map[string]any{"AttributeName": "id", "KeyType": "HASH"}},
		"AttributeDefinitions": []any{
			map[string]any{"AttributeName": "id", "AttributeType": "S"},
		},
		"BillingMode": "PAY_PER_REQUEST",
	})
	policy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"dynamodb:GetItem","Resource":"` + arn + `"}]}`
	caller := tableNR(map[string]any{"ResourceArn": arn, "Policy": policy})
	caller.AccountID = "999999999999"
	caller.Region = "eu-west-1"
	if _, err := routes["Table.PutResourcePolicy"](context.Background(), caller); err != nil {
		t.Fatalf("PutResourcePolicy with ARN scope: %v", err)
	}
	getNR := tableNR(map[string]any{"ResourceArn": arn})
	getNR.AccountID = "999999999999"
	getNR.Region = "eu-west-1"
	resp, err := routes["Table.GetResourcePolicy"](context.Background(), getNR)
	require.NoError(t, err)
	assert.Equal(t, policy, resp.Data["Policy"])
	doc, err := p.ResourcePolicyDocument(context.Background(), arn)
	require.NoError(t, err)
	assert.Equal(t, policy, doc)

	bad := tableNR(map[string]any{"ResourceArn": "arn:aws:sqs:us-east-1:000000000000:q", "Policy": policy})
	if _, err := routes["Table.PutResourcePolicy"](context.Background(), bad); err == nil {
		t.Fatal("non-DynamoDB ResourceArn should be rejected")
	}
}

func TestTableProvider_ResourcePolicyLookupPropagatesStoreErrors(t *testing.T) {
	rs := failingGetStore{ResourceStore: store.NewMemoryResourceStore(), err: errors.New("store offline")}
	p := table.New(rs, dynamostore.NewMemoryDynamoDBItemStore())
	arn := "arn:aws:dynamodb:us-east-1:000000000000:table/test"
	if _, err := p.ResourcePolicyDocument(context.Background(), arn); err == nil {
		t.Fatal("ResourcePolicyDocument should propagate store errors")
	}
	if _, err := p.ResourceTagsForARN(context.Background(), arn); err == nil {
		t.Fatal("ResourceTagsForARN should propagate store errors")
	}
}

func TestTableProvider_ResolveStreamARNForIterator(t *testing.T) {
	rs := store.NewMemoryResourceStore()
	streams := streamstore.NewMemoryStreamStore()
	p := table.NewWithStreams(rs, dynamostore.NewMemoryDynamoDBItemStore(), streams)
	routes := p.Routes()
	create := callTable(t, routes, "CreateTable", map[string]any{
		"TableName": "orders",
		"KeySchema": []any{map[string]any{"AttributeName": "id", "KeyType": "HASH"}},
		"AttributeDefinitions": []any{
			map[string]any{"AttributeName": "id", "AttributeType": "S"},
		},
		"BillingMode":         "PAY_PER_REQUEST",
		"StreamSpecification": map[string]any{"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"},
	})
	_ = create
	desc, err := routes["Table.DescribeTable"](context.Background(), tableNR(map[string]any{"TableName": "orders"}))
	require.NoError(t, err)
	tableData := desc.Data["Table"].(map[string]any)
	streamARN, _ := tableData["LatestStreamArn"].(string)
	require.NotEmpty(t, streamARN)

	iterResp, err := p.StreamRoutes()["Streams.GetShardIterator"](context.Background(), tableNR(map[string]any{
		"StreamArn": streamARN, "ShardIteratorType": "TRIM_HORIZON",
	}))
	require.NoError(t, err)
	token, _ := iterResp.Data["ShardIterator"].(string)
	require.NotEmpty(t, token)

	got, err := p.ResolveStreamARNForIterator(context.Background(), token, "000000000000", "us-east-1")
	require.NoError(t, err)
	assert.Equal(t, streamARN, got)
	got, err = p.ResolveStreamARNForIterator(context.Background(), "not-a-token", "000000000000", "us-east-1")
	require.NoError(t, err)
	assert.Empty(t, got)
}

func TestTableProvider_ResourcePolicySurvivesRestart(t *testing.T) {
	ctx := context.Background()
	rs := store.NewMemoryResourceStore()
	items := dynamostore.NewMemoryDynamoDBItemStore()
	first := table.New(rs, items)
	if _, err := first.Routes()["Table.CreateTable"](ctx, tableNR(map[string]any{
		"TableName": "orders",
		"KeySchema": []any{map[string]any{"AttributeName": "id", "KeyType": "HASH"}},
		"AttributeDefinitions": []any{
			map[string]any{"AttributeName": "id", "AttributeType": "S"},
		},
		"BillingMode": "PAY_PER_REQUEST",
	})); err != nil {
		t.Fatal(err)
	}
	arn := "arn:aws:dynamodb:us-east-1:000000000000:table/orders"
	policy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"dynamodb:GetItem","Resource":"` + arn + `"}]}`
	if _, err := first.Routes()["Table.PutResourcePolicy"](ctx, tableNR(map[string]any{"ResourceArn": arn, "Policy": policy})); err != nil {
		t.Fatal(err)
	}
	restarted := table.New(rs, dynamostore.NewMemoryDynamoDBItemStore())
	doc, err := restarted.ResourcePolicyDocument(ctx, arn)
	require.NoError(t, err)
	assert.Equal(t, policy, doc)
}
