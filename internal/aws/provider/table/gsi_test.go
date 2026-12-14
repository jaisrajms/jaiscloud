package table_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGSIDescriptionAndValidation(t *testing.T) {
	p, _ := setupTable(t)
	routes := p.Routes()

	callTable(t, routes, "CreateTable", map[string]any{
		"TableName":   "t",
		"BillingMode": "PAY_PER_REQUEST",
		"KeySchema": []any{
			map[string]any{"AttributeName": "pk", "KeyType": "HASH"},
		},
		"AttributeDefinitions": []any{
			map[string]any{"AttributeName": "pk", "AttributeType": "S"},
			map[string]any{"AttributeName": "namespace", "AttributeType": "S"},
			map[string]any{"AttributeName": "identifier", "AttributeType": "S"},
		},
		"GlobalSecondaryIndexes": []any{
			map[string]any{
				"IndexName": "namespace-identifier",
				"KeySchema": []any{
					map[string]any{"AttributeName": "namespace", "KeyType": "HASH"},
					map[string]any{"AttributeName": "identifier", "KeyType": "RANGE"},
				},
				"Projection": map[string]any{
					"ProjectionType":   "INCLUDE",
					"NonKeyAttributes": []any{"p.metadata_location", "p.table_type"},
				},
			},
		},
	})

	desc := callTable(t, routes, "DescribeTable", map[string]any{"TableName": "t"})
	table := desc["Table"].(map[string]any)
	gsis := table["GlobalSecondaryIndexes"].([]map[string]any)
	require.Len(t, gsis, 1)
	g := gsis[0]
	assert.Equal(t, "ACTIVE", g["IndexStatus"])
	assert.Contains(t, g, "ProvisionedThroughput")
	assert.Equal(t, int64(0), g["IndexSizeBytes"])
	assert.Equal(t, int64(0), g["ItemCount"])
	assert.Contains(t, g["IndexArn"], "/index/namespace-identifier")
	pt := g["ProvisionedThroughput"].(map[string]any)
	assert.Equal(t, int64(0), pt["NumberOfDecreasesToday"])
	assert.Equal(t, int64(0), pt["ReadCapacityUnits"])
	assert.Equal(t, int64(0), pt["WriteCapacityUnits"])
	proj := g["Projection"].(map[string]any)
	assert.Equal(t, []string{"p.metadata_location", "p.table_type"}, proj["NonKeyAttributes"])

	// Creating an existing index fails with ValidationException and does not duplicate it.
	_, err := routes["Table.UpdateTable"](context.Background(), tableNR(map[string]any{
		"TableName": "t",
		"GlobalSecondaryIndexUpdates": []any{
			map[string]any{"Create": map[string]any{
				"IndexName": "namespace-identifier",
				"KeySchema": []any{
					map[string]any{"AttributeName": "namespace", "KeyType": "HASH"},
				},
				"Projection": map[string]any{"ProjectionType": "ALL"},
			}},
		},
	}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "already exists")
	desc = callTable(t, routes, "DescribeTable", map[string]any{"TableName": "t"})
	assert.Len(t, desc["Table"].(map[string]any)["GlobalSecondaryIndexes"].([]map[string]any), 1)

	// Deleting a missing index is rejected.
	_, err = routes["Table.UpdateTable"](context.Background(), tableNR(map[string]any{
		"TableName": "t",
		"GlobalSecondaryIndexUpdates": []any{
			map[string]any{"Delete": map[string]any{"IndexName": "missing"}},
		},
	}))
	require.Error(t, err)

	// Deleting the existing index succeeds.
	callTable(t, routes, "UpdateTable", map[string]any{
		"TableName": "t",
		"GlobalSecondaryIndexUpdates": []any{
			map[string]any{"Delete": map[string]any{"IndexName": "namespace-identifier"}},
		},
	})
	desc = callTable(t, routes, "DescribeTable", map[string]any{"TableName": "t"})
	assert.Empty(t, desc["Table"].(map[string]any)["GlobalSecondaryIndexes"])
}
