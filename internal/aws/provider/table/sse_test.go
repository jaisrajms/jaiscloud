package table_test

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/provider/table"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeTableKMS struct{ arn string }

func (f fakeTableKMS) ResolveKeyARN(context.Context, string, string, string) (string, error) {
	return f.arn, nil
}

func createSSETable(t *testing.T, p *table.TableProvider, name string, sse map[string]any) map[string]any {
	t.Helper()
	return callTable(t, p.Routes(), "CreateTable", map[string]any{
		"TableName": name,
		"KeySchema": []any{
			map[string]any{"AttributeName": "id", "KeyType": "HASH"},
		},
		"AttributeDefinitions": []any{
			map[string]any{"AttributeName": "id", "AttributeType": "S"},
		},
		"BillingMode":      "PAY_PER_REQUEST",
		"SSESpecification": sse,
	})
}

func TestTableSSERoundTrip(t *testing.T) {
	p, _ := setupTable(t)
	p.SetKMSResolver(fakeTableKMS{arn: "arn:aws:kms:us-east-1:000000000000:key/resolved"})

	created := createSSETable(t, p, "encrypted", map[string]any{
		"Enabled":        true,
		"SSEType":        "KMS",
		"KMSMasterKeyId": "alias/aws/dynamodb",
	})
	sse := created["TableDescription"].(map[string]any)["SSEDescription"].(map[string]any)
	assert.Equal(t, "ENABLED", sse["Status"])
	assert.Equal(t, "KMS", sse["SSEType"])
	assert.Equal(t, "arn:aws:kms:us-east-1:000000000000:key/resolved", sse["KMSMasterKeyArn"])

	got := callTable(t, p.Routes(), "DescribeTable", map[string]any{"TableName": "encrypted"})
	assert.Equal(t, "arn:aws:kms:us-east-1:000000000000:key/resolved",
		got["Table"].(map[string]any)["SSEDescription"].(map[string]any)["KMSMasterKeyArn"])

	// Update to a second key.
	p.SetKMSResolver(fakeTableKMS{arn: "arn:aws:kms:us-east-1:000000000000:key/second"})
	callTable(t, p.Routes(), "UpdateTable", map[string]any{
		"TableName": "encrypted",
		"SSESpecification": map[string]any{
			"Enabled":        true,
			"SSEType":        "KMS",
			"KMSMasterKeyId": "arn:aws:kms:us-east-1:000000000000:key/second",
		},
	})
	got = callTable(t, p.Routes(), "DescribeTable", map[string]any{"TableName": "encrypted"})
	assert.Equal(t, "arn:aws:kms:us-east-1:000000000000:key/second",
		got["Table"].(map[string]any)["SSEDescription"].(map[string]any)["KMSMasterKeyArn"])

	// Disabling removes the description.
	callTable(t, p.Routes(), "UpdateTable", map[string]any{
		"TableName":        "encrypted",
		"SSESpecification": map[string]any{"Enabled": false},
	})
	got = callTable(t, p.Routes(), "DescribeTable", map[string]any{"TableName": "encrypted"})
	_, hasSSE := got["Table"].(map[string]any)["SSEDescription"]
	assert.False(t, hasSSE)
}

func TestTableWithoutSSEHasNoDescription(t *testing.T) {
	p, _ := setupTable(t)
	created := callTable(t, p.Routes(), "CreateTable", map[string]any{
		"TableName": "plain",
		"KeySchema": []any{
			map[string]any{"AttributeName": "id", "KeyType": "HASH"},
		},
		"AttributeDefinitions": []any{
			map[string]any{"AttributeName": "id", "AttributeType": "S"},
		},
		"BillingMode": "PAY_PER_REQUEST",
	})
	_, hasSSE := created["TableDescription"].(map[string]any)["SSEDescription"]
	require.False(t, hasSSE)
}
