package dynamodb_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"

	dynamostore "jaiscloud/internal/aws/store/dynamodb"
)

func TestMemoryDynamoRestoresPostgresRowArrays(t *testing.T) {
	body := `{
	  "items": [
	    {"account_id":"000000000000","region":"us-east-1","table_name":"Orders","pk_hash":"h1","item":{"id":{"S":"1"},"v":{"S":"a"}}},
	    {"account_id":"000000000000","region":"us-east-1","table_name":"Orders","pk_hash":"h2","item":{"id":{"S":"2"},"v":{"S":"b"}}}
	  ],
	  "index_tables": [{
	    "suffix":"8c1f3e0a1b2c",
	    "gsi":[{"index_name":"byV","gsi_pk_val":"a","gsi_sk_val":"","gsi_sk_num":null,"pk_hash":"h1"}]
	  }]
	}`
	// Compute the suffix for account/region/table by restoring with the real
	// suffix helper expectation: derive via a small probe using the package's
	// fixed formula (sha256(account:region:table)[:12] hex).
	suffix := sha256Hex12("000000000000:us-east-1:Orders")
	body = strings.ReplaceAll(body, "8c1f3e0a1b2c", suffix)

	ctx := context.Background()
	bundled := dynamostore.NewBundledDynamoDBItemStore()
	if err := bundled.Restore(ctx, strings.NewReader(body)); err != nil {
		t.Fatalf("bundled Restore: %v", err)
	}
	item, err := bundled.GetItem(ctx, "000000000000", "us-east-1", "Orders", "h1")
	if err != nil || item == nil || item["v"].(map[string]any)["S"] != "a" {
		t.Fatalf("GetItem h1 = %v err=%v", item, err)
	}
	if _, err := bundled.GetItem(ctx, "000000000000", "us-east-1", "Orders", "missing"); err != nil {
		t.Fatalf("GetItem missing: %v", err)
	}
	// GSI-backed Scan should find the restored index entry.
	scanned, _, _, err := bundled.Scan(ctx, "000000000000", "us-east-1", "Orders", dynamostore.ScanSpec{
		IndexSchema: &dynamostore.IndexKeyRef{IndexName: "byV", PKAttr: "v", PKType: "S"},
	})
	if err != nil {
		t.Fatalf("GSI Scan: %v", err)
	}
	if len(scanned) != 1 || scanned[0]["id"].(map[string]any)["S"] != "1" {
		t.Errorf("GSI scan = %v", scanned)
	}

	// Direct memory store.
	direct := dynamostore.NewMemoryDynamoDBItemStore()
	if err := direct.Restore(ctx, strings.NewReader(body)); err != nil {
		t.Fatalf("direct Restore: %v", err)
	}
	item, err = direct.GetItem(ctx, "", "", "Orders", "h2")
	if err != nil || item == nil || item["v"].(map[string]any)["S"] != "b" {
		t.Fatalf("direct GetItem = %v err=%v", item, err)
	}
}

func sha256Hex12(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])[:12]
}
