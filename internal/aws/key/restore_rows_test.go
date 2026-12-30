package key_test

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"
	"testing"

	"jaiscloud/internal/aws/key"
)

func TestMemoryKeyStoreRestoresPostgresRowArrays(t *testing.T) {
	meta := `{"description":"d","key_usage":"ENCRYPT_DECRYPT","key_spec":"SYMMETRIC_DEFAULT","origin":"AWS_KMS","key_manager":"CUSTOMER","tags":{"a":"b"},"pending_deletion":false,"rotation_enabled":true,"rotation_period_days":90,"policy":"{}","created_at":"2026-01-01T00:00:00Z"}`
	keyData := base64.StdEncoding.EncodeToString([]byte(meta))
	material := base64.StdEncoding.EncodeToString([]byte("material"))
	grantData := base64.StdEncoding.EncodeToString([]byte(`{"GrantID":"g1","KeyID":"k1","GranteeARN":"arn:gr","Operations":["Decrypt"]}`))
	dek := base64.StdEncoding.EncodeToString([]byte("dek-blob"))
	body := fmt.Sprintf(`{
	  "keys":[{"account_id":"000000000000","region":"us-east-1","key_id":"k1","key_data":%q,"key_material":%q,"enabled":true}],
	  "aliases":[{"account_id":"000000000000","region":"us-east-1","alias_name":"alias/a","target_key_id":"k1"}],
	  "grants":[{"account_id":"000000000000","region":"us-east-1","grant_id":"g1","key_id":"k1","grant_data":%q}],
	  "dek":%q
	}`, keyData, material, grantData, dek)

	ctx := context.Background()
	s := key.NewMemoryKeyStore()
	if err := s.Restore(ctx, strings.NewReader(body)); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	k, err := s.GetKey(ctx, "k1")
	if err != nil {
		t.Fatalf("GetKey: %v", err)
	}
	if k.Description != "d" || k.KeySpec != "SYMMETRIC_DEFAULT" || !k.RotationEnabled || k.RotationPeriodInDays != 90 || string(k.KeyMaterial) != "material" {
		t.Errorf("key = %+v", k)
	}
	a, err := s.GetAlias(ctx, "000000000000", "us-east-1", "alias/a")
	if err != nil || a.TargetKeyID != "k1" {
		t.Errorf("alias = %+v err=%v", a, err)
	}
	g, err := s.GetGrant(ctx, "g1")
	if err != nil || g.KeyID != "k1" || g.GranteeARN != "arn:gr" {
		t.Errorf("grant = %+v err=%v", g, err)
	}
	if blob, err := s.LoadDEK(ctx); err != nil || string(blob) != "dek-blob" {
		t.Errorf("dek = %q err=%v", blob, err)
	}
}
