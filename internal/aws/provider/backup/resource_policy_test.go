package backup

import (
	"context"
	"errors"
	"testing"

	"jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/authz"
	"jaiscloud/internal/aws/authz/policy"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func backupPolicyNR(account, region string, params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:    "backup",
		AccountID:  account,
		Region:     region,
		Params:     params,
		ResourceID: arn.ResourceID(region, account),
	}
}

func TestBackupVaultAccessPolicyLookupValidationAndFailClosed(t *testing.T) {
	ctx := context.Background()
	rs := store.NewMemoryResourceStore()
	p := New(rs)
	routes := p.Routes()
	const (
		account = "000000000000"
		region  = "us-east-1"
		vault   = "v1"
	)
	created, err := routes["Backup.CreateBackupVault"](ctx, backupPolicyNR(account, region, map[string]any{"BackupVaultName": vault}))
	if err != nil {
		t.Fatal(err)
	}
	vaultARN, _ := created.Data["BackupVaultArn"].(string)
	if vaultARN == "" {
		vaultARN = "arn:aws:backup:" + region + ":" + account + ":backup-vault:" + vault
	}
	policyDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"backup:StartBackupJob","Resource":"` + vaultARN + `"}]}`
	if _, err := routes["Backup.PutBackupVaultAccessPolicy"](ctx, backupPolicyNR(account, region, map[string]any{
		"BackupVaultName": vault, "Policy": policyDoc,
	})); err != nil {
		t.Fatalf("PutBackupVaultAccessPolicy: %v", err)
	}
	got, err := p.ResourcePolicyDocument(ctx, vaultARN)
	if err != nil || got != policyDoc {
		t.Fatalf("ResourcePolicyDocument = %q, %v", got, err)
	}
	// Malformed write is rejected and preserves the stored policy.
	if _, err := routes["Backup.PutBackupVaultAccessPolicy"](ctx, backupPolicyNR(account, region, map[string]any{
		"BackupVaultName": vault, "Policy": "not-json",
	})); err == nil {
		t.Fatal("malformed backup vault policy accepted")
	} else if pe, ok := err.(*model.ProviderError); !ok || pe.Code != "InvalidParameterValueException" || pe.HTTPStatus != 400 {
		t.Fatalf("malformed backup policy error = %v", err)
	}
	got, err = p.ResourcePolicyDocument(ctx, vaultARN)
	if err != nil || got != policyDoc {
		t.Fatalf("policy after rejected update = %q, %v", got, err)
	}
	// Missing and empty Policy values are rejected without overwriting the
	// existing policy.
	if _, err := routes["Backup.PutBackupVaultAccessPolicy"](ctx, backupPolicyNR(account, region, map[string]any{
		"BackupVaultName": vault,
	})); err == nil {
		t.Fatal("missing Policy accepted")
	} else if pe, ok := err.(*model.ProviderError); !ok || pe.Code != "MissingParameterValueException" || pe.HTTPStatus != 400 {
		t.Fatalf("missing Policy error = %v", err)
	}
	if _, err := routes["Backup.PutBackupVaultAccessPolicy"](ctx, backupPolicyNR(account, region, map[string]any{
		"BackupVaultName": vault, "Policy": "",
	})); err == nil {
		t.Fatal("empty Policy accepted")
	} else if pe, ok := err.(*model.ProviderError); !ok || pe.Code != "InvalidParameterValueException" || pe.HTTPStatus != 400 {
		t.Fatalf("empty Policy error = %v", err)
	}
	got, err = p.ResourcePolicyDocument(ctx, vaultARN)
	if err != nil || got != policyDoc {
		t.Fatalf("policy after missing/empty update = %q, %v", got, err)
	}

	// Update and delete visibility.
	denyDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"backup:StartBackupJob","Resource":"` + vaultARN + `"}]}`
	if _, err := routes["Backup.PutBackupVaultAccessPolicy"](ctx, backupPolicyNR(account, region, map[string]any{
		"BackupVaultName": vault, "Policy": denyDoc,
	})); err != nil {
		t.Fatal(err)
	}
	got, err = p.ResourcePolicyDocument(ctx, vaultARN)
	if err != nil || got != denyDoc {
		t.Fatalf("updated policy = %q, %v", got, err)
	}
	if _, err := routes["Backup.DeleteBackupVaultAccessPolicy"](ctx, backupPolicyNR(account, region, map[string]any{
		"BackupVaultName": vault,
	})); err != nil {
		t.Fatal(err)
	}
	got, err = p.ResourcePolicyDocument(ctx, vaultARN)
	if err != nil || got != "" {
		t.Fatalf("deleted policy = %q, %v", got, err)
	}

	// ARN scope: another account, region or resource type sees no policy.
	if _, err := routes["Backup.PutBackupVaultAccessPolicy"](ctx, backupPolicyNR(account, region, map[string]any{
		"BackupVaultName": vault, "Policy": policyDoc,
	})); err != nil {
		t.Fatal(err)
	}
	for _, other := range []string{
		"arn:aws:backup:" + region + ":333333333333:backup-vault:" + vault,
		"arn:aws:backup:us-west-2:" + account + ":backup-vault:" + vault,
		"arn:aws:backup:" + region + ":" + account + ":backup-plan:plan-1",
	} {
		if got, err := p.ResourcePolicyDocument(ctx, other); err != nil || got != "" {
			t.Fatalf("ResourcePolicyDocument(%s) = %q, %v", other, got, err)
		}
	}

	// Malformed stored policy documents fail closed through the shared registry.
	reg := authz.NewResourcePolicyRegistry()
	reg.RegisterNamespace("backup", p)
	if err := p.putJSON(ctx, account, region, rtVaultPolicy, vault, map[string]any{"Policy": "{broken"}); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.PoliciesFor(ctx, policy.Request{Action: "backup:StartBackupJob", Resource: vaultARN}); err == nil {
		t.Fatal("malformed stored vault policy did not fail closed")
	}
	// Corrupt stored entry JSON propagates.
	if err := rs.Upsert(ctx, account, region, store.ResourceEntry{Type: rtVaultPolicy, ID: vault, Data: []byte("not-json")}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.ResourcePolicyDocument(ctx, vaultARN); err == nil {
		t.Fatal("corrupt stored vault policy entry did not fail closed")
	}
}

type failingBackupStore struct {
	store.ResourceStore
	err error
}

func (s failingBackupStore) Get(context.Context, string, string, string, string) (store.ResourceEntry, error) {
	return store.ResourceEntry{}, s.err
}

func TestBackupVaultPolicyStoreErrorsFailClosed(t *testing.T) {
	p := New(failingBackupStore{ResourceStore: store.NewMemoryResourceStore(), err: errors.New("store offline")})
	if _, err := p.ResourcePolicyDocument(context.Background(), "arn:aws:backup:us-east-1:000000000000:backup-vault:v1"); err == nil {
		t.Fatal("backup store error did not fail closed")
	}
}
