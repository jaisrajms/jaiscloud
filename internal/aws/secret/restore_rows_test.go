package secret_test

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"
	"testing"

	"jaiscloud/internal/aws/secret"
)

func TestMemorySecretStoreRestoresPostgresRowArrays(t *testing.T) {
	meta := `{"description":"desc","kms_key_id":"","tags":{"a":"b"},"rotation_enabled":false,"random_suffix":"ABC123"}`
	secretData := base64.StdEncoding.EncodeToString([]byte(meta))
	secretBinary := base64.StdEncoding.EncodeToString([]byte("cipher"))
	body := fmt.Sprintf(`{
	  "secrets":[{"account_id":"000000000000","region":"us-east-1","secret_id":"s1","name":"app","secret_data":%q,"deleted_at":null,"created_at":"2026-01-01T00:00:00Z","updated_at":"2026-01-02T00:00:00Z"}],
	  "versions":[{"account_id":"000000000000","region":"us-east-1","secret_id":"s1","version_id":"v1","secret_binary":%q,"is_binary":false,"stages":["AWSCURRENT"],"created_at":"2026-01-02T00:00:00Z"}]
	}`, secretData, secretBinary)

	ctx := context.Background()
	s := secret.NewMemorySecretStore()
	if err := s.Restore(ctx, strings.NewReader(body)); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	e, err := s.GetSecret(ctx, "s1")
	if err != nil {
		t.Fatalf("GetSecret: %v", err)
	}
	if e.Name != "app" || e.Description != "desc" || e.RandomSuffix != "ABC123" || e.Tags["a"] != "b" {
		t.Errorf("secret = %+v", e)
	}
	if _, err := s.GetSecretByName(ctx, "000000000000", "us-east-1", "app"); err != nil {
		t.Errorf("GetSecretByName: %v", err)
	}
	v, err := s.GetVersion(ctx, "s1", "v1")
	if err != nil {
		t.Fatalf("GetVersion: %v", err)
	}
	if string(v.SecretBinary) != "cipher" || len(v.Stages) != 1 || v.Stages[0] != "AWSCURRENT" {
		t.Errorf("version = %+v", v)
	}
}
