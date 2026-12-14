package table_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestDescribeTableComputedAndOptionalFields pins the members the AWS SDK
// round-trip harness found missing from DescribeTable: TableId,
// ProvisionedThroughput, DeletionProtectionEnabled and their update path.
func TestDescribeTableComputedAndOptionalFields(t *testing.T) {
	p, _ := setupTable(t)
	routes := p.Routes()

	callTable(t, routes, "CreateTable", map[string]any{
		"TableName": "desc-table",
		"KeySchema": []any{
			map[string]any{"AttributeName": "id", "KeyType": "HASH"},
		},
		"AttributeDefinitions": []any{
			map[string]any{"AttributeName": "id", "AttributeType": "S"},
		},
		"BillingMode":               "PROVISIONED",
		"DeletionProtectionEnabled": true,
		"ProvisionedThroughput": map[string]any{
			"ReadCapacityUnits":  float64(5),
			"WriteCapacityUnits": float64(5),
		},
	})

	desc := callTable(t, routes, "DescribeTable", map[string]any{"TableName": "desc-table"})
	table := desc["Table"].(map[string]any)
	assert.NotEmpty(t, table["TableId"], "TableId must be populated")
	assert.Equal(t, true, table["DeletionProtectionEnabled"])

	throughput, ok := table["ProvisionedThroughput"].(map[string]any)
	require.True(t, ok, "ProvisionedThroughput must be returned for a PROVISIONED table")
	assert.Equal(t, int64(5), toInt64(throughput["ReadCapacityUnits"]))
	assert.Equal(t, int64(5), toInt64(throughput["WriteCapacityUnits"]))

	callTable(t, routes, "UpdateTable", map[string]any{
		"TableName":                 "desc-table",
		"DeletionProtectionEnabled": false,
		"ProvisionedThroughput": map[string]any{
			"ReadCapacityUnits":  float64(10),
			"WriteCapacityUnits": float64(10),
		},
	})
	desc = callTable(t, routes, "DescribeTable", map[string]any{"TableName": "desc-table"})
	table = desc["Table"].(map[string]any)
	assert.Equal(t, false, table["DeletionProtectionEnabled"])
	throughput = table["ProvisionedThroughput"].(map[string]any)
	assert.Equal(t, int64(10), toInt64(throughput["ReadCapacityUnits"]))
	assert.Equal(t, int64(10), toInt64(throughput["WriteCapacityUnits"]))
}

func toInt64(v any) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case float64:
		return int64(n)
	}
	return 0
}
