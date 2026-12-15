package key

import (
	"context"
	"strings"
	"testing"
)

func TestKMSKeyInfoDoesNotMaterializeManagedKeysForArbitraryScope(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryKeyStore()
	p := New(store, nil, []byte("01234567890123456789012345678901"))

	// Missing explicit key ARN in an arbitrary account/region must not create
	// managed keys or aliases there.
	info, err := p.KMSKeyInfo(ctx, "000000000000", "us-east-1", "arn:aws:kms:eu-west-1:999999999999:key/00000000-0000-0000-0000-000000000000")
	if err != nil || info.Exists {
		t.Fatalf("missing explicit ARN info=%+v err=%v", info, err)
	}
	keys, _ := store.ListKeys(ctx, "999999999999", "eu-west-1")
	aliases, _ := store.ListAliases(ctx, "999999999999", "eu-west-1", "")
	if len(keys) != 0 || len(aliases) != 0 {
		t.Fatalf("arbitrary scope materialized keys=%d aliases=%d", len(keys), len(aliases))
	}

	// Missing customer alias also does not materialize AWS-managed keys.
	info, err = p.KMSKeyInfo(ctx, "000000000000", "us-east-1", "alias/customer-missing")
	if err != nil || info.Exists {
		t.Fatalf("missing customer alias info=%+v err=%v", info, err)
	}
	keys, _ = store.ListKeys(ctx, "000000000000", "us-east-1")
	aliases, _ = store.ListAliases(ctx, "000000000000", "us-east-1", "")
	if len(keys) != 0 || len(aliases) != 0 {
		t.Fatalf("customer alias lookup materialized keys=%d aliases=%d", len(keys), len(aliases))
	}

	// Requesting alias/aws/s3 lazily materializes only that managed alias/key.
	info, err = p.KMSKeyInfo(ctx, "000000000000", "us-east-1", "alias/aws/s3")
	if err != nil || !info.Exists || !info.Enabled || !strings.Contains(info.ARN, ":key/") {
		t.Fatalf("alias/aws/s3 info=%+v err=%v", info, err)
	}
	if info.KeyUsage != "ENCRYPT_DECRYPT" || info.KeySpec != "SYMMETRIC_DEFAULT" {
		t.Fatalf("managed key usage/spec = %q/%q", info.KeyUsage, info.KeySpec)
	}
	keys, _ = store.ListKeys(ctx, "000000000000", "us-east-1")
	aliases, _ = store.ListAliases(ctx, "000000000000", "us-east-1", "")
	if len(keys) != 1 || len(aliases) != 1 || aliases[0].AliasName != "alias/aws/s3" {
		t.Fatalf("targeted materialization keys=%d aliases=%+v", len(keys), aliases)
	}
	// Repeat lookup uses the cached scope without duplicating keys.
	info2, err := p.KMSKeyInfo(ctx, "000000000000", "us-east-1", "alias/aws/s3")
	if err != nil || info2.ARN != info.ARN {
		t.Fatalf("second lookup info=%+v err=%v", info2, err)
	}
	keys, _ = store.ListKeys(ctx, "000000000000", "us-east-1")
	if len(keys) != 1 {
		t.Fatalf("repeat lookup materialized additional keys: %d", len(keys))
	}
}

func TestKMSKeyInfoDoesNotMaterializeManagedAliasInArbitrarySeededScope(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryKeyStore()
	p := New(store, nil, []byte("01234567890123456789012345678901"))
	if err := p.SeedDefaults(ctx, "000000000000", "us-east-1"); err != nil {
		t.Fatal(err)
	}
	info, err := p.KMSKeyInfo(ctx, "999999999999", "eu-west-1", "arn:aws:kms:eu-west-1:999999999999:alias/aws/s3")
	if err != nil || info.Exists {
		t.Fatalf("arbitrary seeded alias info=%+v err=%v", info, err)
	}
	keys, _ := store.ListKeys(ctx, "999999999999", "eu-west-1")
	aliases, _ := store.ListAliases(ctx, "999999999999", "eu-west-1", "")
	if len(keys) != 0 || len(aliases) != 0 {
		t.Fatalf("arbitrary seeded alias materialized keys=%d aliases=%d", len(keys), len(aliases))
	}
}

func TestKMSKeyInfoCacheInvalidatedByResetAndSeed(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryKeyStore()
	p := New(store, nil, []byte("01234567890123456789012345678901"))
	if err := p.SeedDefaults(ctx, "000000000000", "us-east-1"); err != nil {
		t.Fatal(err)
	}
	keys, _ := store.ListKeys(ctx, "000000000000", "us-east-1")
	if len(keys) != len(awsManagedKeys) {
		t.Fatalf("seed keys=%d want %d", len(keys), len(awsManagedKeys))
	}
	// Reset wipes the store and must recreate all managed keys despite cache.
	store.Reset(ctx)
	p.Reset(ctx)
	keys, _ = store.ListKeys(ctx, "000000000000", "us-east-1")
	aliases, _ := store.ListAliases(ctx, "000000000000", "us-east-1", "")
	if len(keys) != len(awsManagedKeys) || len(aliases) != len(awsManagedKeys) {
		t.Fatalf("reset keys=%d aliases=%d want %d", len(keys), len(aliases), len(awsManagedKeys))
	}
}
