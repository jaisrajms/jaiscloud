package key

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
)

// awsManagedKeyDef describes one AWS-managed KMS key: the reserved alias AWS
// publishes it under and the description DescribeKey reports for it.
type awsManagedKeyDef struct {
	Alias       string
	Description string
}

// awsManagedKeys is the catalog materialized on startup and after a reset. AWS
// ships one key per service per account/region; no customer creates them. Only
// add an entry when AWS documents or shows alias/aws/<service> as a selectable
// or default key in the customer's own account; an AWS owned key is not seeded.
var awsManagedKeys = []awsManagedKeyDef{
	{Alias: "alias/aws/rds", Description: "Default master key that protects my RDS database volumes when no other key is defined"},
	{Alias: "alias/aws/backup", Description: "Default master key that protects my AWS Backup data when no other key is defined"},
	{Alias: "alias/aws/s3", Description: "Default master key that protects my S3 objects when no other key is defined"},
	{Alias: "alias/aws/sqs", Description: "Default master key that protects my SQS queues when no other key is defined"},
	{Alias: "alias/aws/sns", Description: "Default master key that protects my SNS data when no other key is defined"},
	{Alias: "alias/aws/ssm", Description: "Default master key that protects my Systems Manager data when no other key is defined"},
	{Alias: "alias/aws/secretsmanager", Description: "Default master key that protects my Secrets Manager secrets when no other key is defined"},
	{Alias: "alias/aws/dynamodb", Description: "Default master key that protects my DynamoDB table storage when no other key is defined"},
	{Alias: "alias/aws/ebs", Description: "Default master key that protects my EBS volumes when no other key is defined"},
	{Alias: "alias/aws/lambda", Description: "Default master key that protects my Lambda functions when no other key is defined"},
}

// SeedDefaults records the account/region AWS-managed keys belong to and
// materializes them if they are missing. It is idempotent and safe to call on
// every startup, reset, and restore.
func (p *KeyProvider) SeedDefaults(ctx context.Context, accountID, region string) error {
	p.seedAccountID = accountID
	p.seedRegion = region
	return p.ensureAWSManagedKeys(ctx, accountID, region)
}

// ensureManagedKeysForRequest materializes the AWS-managed keys for the scope
// that is about to be read. It is the lazy per-region entry point floci uses.
func (p *KeyProvider) ensureManagedKeysForRequest(ctx context.Context, accountID, region string) {
	if accountID == "" || region == "" {
		return
	}
	if err := p.ensureAWSManagedKeys(ctx, accountID, region); err != nil {
		slog.Warn("kms: materialize AWS-managed keys failed", "account", accountID, "region", region, "err", err)
	}
}

// Name implements admin.PostRestoreHook.
func (p *KeyProvider) Name() string { return "kms-defaults" }

// OnRestore re-materializes the AWS-managed keys after a state import.
func (p *KeyProvider) OnRestore(ctx context.Context) error {
	return p.ensureAWSManagedKeys(ctx, p.seedAccountID, p.seedRegion)
}

// Reset implements admin.Resetter. It re-materializes the AWS-managed keys
// after the key store has been wiped.
func (p *KeyProvider) Reset(ctx context.Context) {
	if err := p.ensureAWSManagedKeys(ctx, p.seedAccountID, p.seedRegion); err != nil {
		slog.Warn("kms: reseed AWS-managed keys failed", "err", err)
	}
}

func (p *KeyProvider) ensureAWSManagedKeys(ctx context.Context, accountID, region string) error {
	if accountID == "" || region == "" {
		return nil
	}
	orphans := p.unaliasedManagedKeysByDescription(ctx, accountID, region)
	for _, def := range awsManagedKeys {
		existing, err := p.store.GetAlias(ctx, accountID, region, def.Alias)
		switch {
		case err == nil:
			target, keyErr := p.store.GetKey(ctx, existing.TargetKeyID)
			if keyErr == nil && keyManagerOf(target) == keyManagerAWS {
				continue
			}
			// The alias points at a customer key from before the namespace was
			// reserved, or at a key that was lost. Re-point it at a managed key.
			if delErr := p.store.DeleteAlias(ctx, accountID, region, def.Alias); delErr != nil && !errors.Is(delErr, ErrAliasNotFound) {
				return fmt.Errorf("kms: reset managed alias %s: %w", def.Alias, delErr)
			}
		case errors.Is(err, ErrAliasNotFound):
			// First read: create the key and alias below.
		default:
			return fmt.Errorf("kms: get managed alias %s: %w", def.Alias, err)
		}

		key, found := orphans[def.Description]
		if found {
			delete(orphans, def.Description)
		} else {
			var err error
			key, err = p.createAWSManagedKey(ctx, accountID, region, def)
			if err != nil {
				return err
			}
		}
		if err := p.store.CreateAlias(ctx, AliasEntry{
			AccountID:   accountID,
			Region:      region,
			AliasName:   def.Alias,
			TargetKeyID: key.KeyID,
		}); err != nil && !errors.Is(err, ErrAlreadyExists) {
			return fmt.Errorf("kms: create managed alias %s: %w", def.Alias, err)
		}
	}
	return nil
}

// unaliasedManagedKeysByDescription maps description -> key for AWS-managed
// keys that no alias targets. A lost alias store therefore re-aliases the
// surviving key instead of minting a duplicate that old ciphertext cannot use.
func (p *KeyProvider) unaliasedManagedKeysByDescription(ctx context.Context, accountID, region string) map[string]KeyEntry {
	aliased := map[string]bool{}
	if aliases, err := p.store.ListAliases(ctx, accountID, region, ""); err == nil {
		for _, a := range aliases {
			aliased[a.TargetKeyID] = true
		}
	}
	out := map[string]KeyEntry{}
	keys, err := p.store.ListKeys(ctx, accountID, region)
	if err != nil {
		return out
	}
	for _, key := range keys {
		if keyManagerOf(key) == keyManagerAWS && !aliased[key.KeyID] {
			if _, exists := out[key.Description]; !exists {
				out[key.Description] = key
			}
		}
	}
	return out
}

func (p *KeyProvider) createAWSManagedKey(ctx context.Context, accountID, region string, def awsManagedKeyDef) (KeyEntry, error) {
	keyID := newID()
	keyMaterial, err := generateHMACMaterial("SYMMETRIC_DEFAULT")
	if err != nil {
		return KeyEntry{}, fmt.Errorf("kms: generate AWS managed key material: %w", err)
	}
	encMaterial, err := encryptData(p.serverDEK, keyMaterial, []byte(keyID))
	if err != nil {
		return KeyEntry{}, fmt.Errorf("kms: encrypt AWS managed key material: %w", err)
	}
	e := KeyEntry{
		AccountID:            accountID,
		Region:               region,
		KeyID:                keyID,
		Enabled:              true,
		Description:          def.Description,
		KeyUsage:             "ENCRYPT_DECRYPT",
		KeySpec:              "SYMMETRIC_DEFAULT",
		Origin:               "AWS_KMS",
		KeyManager:           keyManagerAWS,
		RotationEnabled:      true,
		RotationPeriodInDays: 365,
		Policy:               defaultKeyPolicy,
		CreatedAt:            clock.Now(),
		KeyMaterial:          encMaterial,
	}
	if err := p.store.CreateKey(ctx, e); err != nil {
		return KeyEntry{}, fmt.Errorf("kms: create AWS managed key %s: %w", def.Alias, err)
	}
	return e, nil
}

func keyManagerOf(e KeyEntry) string {
	if e.KeyManager == keyManagerAWS {
		return keyManagerAWS
	}
	return keyManagerCustomer
}

// requireCustomerManagedKey rejects a management operation aimed at an
// AWS-managed key. A missing key is left to the caller's normal not-found path.
func (p *KeyProvider) requireCustomerManagedKey(ctx context.Context, keyID, operation string) error {
	e, err := p.store.GetKey(ctx, keyID)
	if err != nil {
		return nil
	}
	if keyManagerOf(e) == keyManagerAWS {
		return managedKeyDenied(e, operation)
	}
	return nil
}

// managedKeyDenied is the error AWS returns when a caller tries to manage an
// AWS-managed key. The key policy is the honest reason even where AWS words the
// failure as an unsupported operation.
func managedKeyDenied(e KeyEntry, operation string) error {
	arn := awsarn.ResourceID(e.Region, e.AccountID)(model.RTKMSKey, e.KeyID)
	return model.NewProviderError("AccessDeniedException",
		"User is not authorized to perform: "+operation+" on resource: "+arn+" because it is an AWS managed key.", 400)
}

func requireUnreservedAlias(aliasName, operation string) error {
	if len(aliasName) >= len("alias/aws/") && aliasName[:len("alias/aws/")] == "alias/aws/" {
		return model.NewProviderError("AccessDeniedException",
			"User is not authorized to perform: "+operation+" on alias "+aliasName+" because the alias/aws/ namespace is reserved for AWS managed keys.", 400)
	}
	return nil
}
