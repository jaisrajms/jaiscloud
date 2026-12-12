package table_test

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/provider/table"
	dynamostore "jaiscloud/internal/aws/store/dynamodb"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setupTable(t *testing.T) (*table.TableProvider, string) {
	t.Helper()
	rs := store.NewMemoryResourceStore()
	items := dynamostore.NewMemoryDynamoDBItemStore()
	p := table.New(rs, items)
	arn := "arn:aws:dynamodb:us-east-1:000000000000:table/test"
	return p, arn
}

func tableNR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "dynamodb",
		Region:    "us-east-1",
		AccountID: "000000000000",
		Clock:     clock.RealClock{},
		Params:    params,
		ResourceID: func(resourceType, name string) string {
			return "arn:aws:dynamodb:us-east-1:000000000000:table/" + name
		},
	}
}

func callTable(t *testing.T, routes map[string]provider.HandlerFunc, action string, params map[string]any) map[string]any {
	t.Helper()
	resp, err := routes["Table."+action](context.Background(), tableNR(params))
	require.NoError(t, err)
	return resp.Data
}

func TestCreateTable_AppliesTags(t *testing.T) {
	p, arn := setupTable(t)
	routes := p.Routes()

	callTable(t, routes, "CreateTable", map[string]any{
		"TableName": "test",
		"KeySchema": []any{
			map[string]any{"AttributeName": "id", "KeyType": "HASH"},
		},
		"AttributeDefinitions": []any{
			map[string]any{"AttributeName": "id", "AttributeType": "S"},
		},
		"BillingMode": "PAY_PER_REQUEST",
		"Tags": []any{
			map[string]any{"Key": "a", "Value": "b"},
		},
	})

	tags := callTable(t, routes, "ListTagsOfResource", map[string]any{"ResourceArn": arn})
	assert.Equal(t, []map[string]any{{"Key": "a", "Value": "b"}}, tags["Tags"])
}
