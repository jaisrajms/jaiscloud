//go:build roundtrip

package roundtrip

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
)

// newConfig builds an AWS SDK v2 config pointing at the emulator.
func newConfig(t *testing.T) aws.Config {
	t.Helper()
	cfg, err := config.LoadDefaultConfig(context.Background(),
		config.WithRegion("us-east-1"),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("test", "test", "")),
	)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	return cfg
}

// TestRoundTrip runs every scenario and verifies the coverage contract.
func TestRoundTrip(t *testing.T) {
	requireHost(t)
	checklist, err := LoadChecklist()
	if err != nil {
		t.Fatalf("load checklist: %v", err)
	}
	tr := NewTracker()
	ctx := context.Background()

	t.Run("ssm", func(t *testing.T) { scenarioSSM(t, ctx, tr) })
	t.Run("secretsmanager", func(t *testing.T) { scenarioSecretsManager(t, ctx, tr) })
	t.Run("sns", func(t *testing.T) { scenarioSNS(t, ctx, tr) })
	t.Run("sqs", func(t *testing.T) { scenarioSQS(t, ctx, tr) })
	t.Run("events", func(t *testing.T) { scenarioEventBridge(t, ctx, tr) })
	t.Run("kms", func(t *testing.T) { scenarioKMS(t, ctx, tr) })
	t.Run("ecr", func(t *testing.T) { scenarioECR(t, ctx, tr) })
	t.Run("iam", func(t *testing.T) { scenarioIAM(t, ctx, tr) })
	t.Run("dynamodb", func(t *testing.T) { scenarioDynamoDB(t, ctx, tr) })

	if missing := tr.Verify(checklist); len(missing) > 0 {
		t.Errorf("round-trip coverage gaps (%d):\n  %s", len(missing), strings.Join(missing, "\n  "))
	}
}

// TestChecklistUpToDate fails when the committed checklist no longer matches the
// SDK type definitions (for example after a provider upgrade adds a field).
func TestChecklistUpToDate(t *testing.T) {
	committed, err := LoadChecklist()
	if err != nil {
		t.Fatalf("load checklist: %v", err)
	}
	fresh, err := GenerateChecklist("exceptions.json")
	if err != nil {
		t.Fatalf("generate checklist: %v", err)
	}
	a, _ := json.MarshalIndent(committed, "", "  ")
	b, _ := json.MarshalIndent(fresh, "", "  ")
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("checklist.json is stale; run `make aws-roundtrip-checklist`\ncommitted:\n%s\ngenerated:\n%s", a, b)
	}
}

func loadExceptions(t *testing.T) map[string]OperationChecklist {
	t.Helper()
	raw, err := os.ReadFile("exceptions.json")
	if err != nil {
		t.Fatalf("read exceptions.json: %v", err)
	}
	var out map[string]OperationChecklist
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("parse exceptions.json: %v", err)
	}
	return out
}

var _ = aws.String
