package secret

import (
	"context"
	"strings"
	"testing"

	"jaiscloud/internal/model"
)

func TestResolveSecretARN(t *testing.T) {
	store := NewMemorySecretStore()
	p := New(store, nil)
	nr := &model.NormalizedRequest{
		AccountID: "123456789012", Region: "us-east-1",
		Params: map[string]any{"Name": "app/db", "SecretString": "x"},
		ResourceID: func(resourceType, name string) string {
			return "arn:aws:secretsmanager:us-east-1:123456789012:secret:" + name
		},
	}
	resp, err := p.CreateSecret(context.Background(), nr)
	if err != nil {
		t.Fatalf("CreateSecret: %v", err)
	}
	arn, err := p.ResolveSecretARN(context.Background(), "123456789012", "us-east-1", "app/db")
	if err != nil {
		t.Fatalf("ResolveSecretARN: %v", err)
	}
	if arn != resp.Data["ARN"].(string) || !strings.Contains(arn, "secret:app/db-") {
		t.Fatalf("ResolveSecretARN = %q, created ARN %q", arn, resp.Data["ARN"])
	}
	if _, err := p.ResolveSecretARN(context.Background(), "123456789012", "us-east-1", "missing"); err == nil {
		t.Fatal("missing secret should error")
	}
}
