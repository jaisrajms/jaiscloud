package key

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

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
	if err := p.mutate(ctx, "key.KeyProvider.SeedDefaults", func() error {
		p.seedAccountID = accountID
		p.seedRegion = region
		return nil
	}); err != nil {
		return err
	}
	p.invalidateManagedCache(ctx)
	return p.ensureAWSManagedKeys(ctx, accountID, region)
}

func managedScopeKey(accountID, region string) string { return accountID + "|" + region }
func managedAliasKey(accountID, region, alias string) string {
	return accountID + "|" + region + "|" + alias
}

func (p *KeyProvider) invalidateManagedCache(ctx context.Context) {
	_ = p.mutate(ctx, "key.KeyProvider.invalidateManagedCache", func() error {
		p.managedMu.Lock()
		defer p.managedMu.Unlock()
		p.managedScopes = nil
		p.managedAliases = nil
		return nil
	})
}

func lookupManagedKeyDef(alias string) (awsManagedKeyDef, bool) {
	for _, def := range awsManagedKeys {
		if def.Alias == alias {
			return def, true
		}
	}
	return awsManagedKeyDef{}, false
}

// ensureManagedAliasForRequest lazily materializes only the specific
// AWS-managed alias needed by a request (for example alias/aws/s3), instead of
// materializing the entire managed-key catalog for arbitrary client scope.
func (p *KeyProvider) ensureManagedAliasForRequest(ctx context.Context, accountID, region, alias string) {
	if accountID == "" || region == "" {
		return
	}
	// When the provider has a known seeded account/region, never materialize
	// AWS-managed aliases in an arbitrary client-supplied account/region.
	if p.seedAccountID != "" && p.seedRegion != "" &&
		(accountID != p.seedAccountID || region != p.seedRegion) {
		return
	}
	alias = strings.ToLower(strings.TrimSpace(alias))
	def, ok := lookupManagedKeyDef(alias)
	if !ok {
		return
	}
	_ = p.withIdleOrGuard(ctx, "key.KeyProvider.ensureManagedAlias", func(idleCtx context.Context) error {
		return p.mutate(idleCtx, "key.KeyProvider.ensureManagedAlias", func() error {
			p.managedMu.Lock()
			defer p.managedMu.Unlock()
			if p.managedScopes == nil {
				p.managedScopes = map[string]bool{}
			}
			if p.managedAliases == nil {
				p.managedAliases = map[string]bool{}
			}
			if p.managedScopes[managedScopeKey(accountID, region)] || p.managedAliases[managedAliasKey(accountID, region, alias)] {
				return nil
			}
			if err := p.ensureManagedDefsLocked(idleCtx, accountID, region, []awsManagedKeyDef{def}); err != nil {
				slog.Warn("kms: materialize AWS-managed key alias failed",
					"account", accountID, "region", region, "alias", alias, "err", err)
				return nil
			}
			p.managedAliases[managedAliasKey(accountID, region, alias)] = true
			return nil
		})
	})
}

// ensureManagedKeysForRequest materializes the AWS-managed keys for the scope
// that is about to be read. It is the lazy per-region entry point.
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
	if err := p.ReloadDEK(ctx); err != nil {
		return err
	}
	p.invalidateManagedCache(ctx)
	return p.ensureAWSManagedKeys(ctx, p.seedAccountID, p.seedRegion)
}

// Reset implements admin.Resetter. It re-materializes the AWS-managed keys
// after the key store has been wiped.
func (p *KeyProvider) Reset(ctx context.Context) {
	if err := p.ResetVirtualState(ctx); err != nil {
		return
	}
	p.invalidateManagedCache(ctx)
	// A store Reset clears the DEK row in memory/file modes (Postgres keeps
	// its server-level row). Re-persist the running provider's DEK so a later
	// export still carries it and restored key material stays decryptable.
	if p.store != nil {
		dek, kekHex := p.dekState()
		blob, err := EncodeDEKBlob(dek, kekHex)
		if err != nil {
			slog.Error("kms: reset: encode DEK failed", "err", err)
			return
		}
		if err := p.store.StoreDEK(ctx, blob); err != nil {
			slog.Error("kms: reset: store DEK failed", "err", err)
			return
		}
	}
	if err := p.ensureAWSManagedKeys(ctx, p.seedAccountID, p.seedRegion); err != nil {
		slog.Warn("kms: reseed AWS-managed keys failed", "err", err)
	}
}

func (p *KeyProvider) ensureAWSManagedKeys(ctx context.Context, accountID, region string) error {
	if accountID == "" || region == "" {
		return nil
	}
	return p.withIdleOrGuard(ctx, "key.KeyProvider.ensureAWSManagedKeys", func(idleCtx context.Context) error {
		return p.mutate(idleCtx, "key.KeyProvider.ensureAWSManagedKeys", func() error {
			p.managedMu.Lock()
			defer p.managedMu.Unlock()
			if p.managedScopes == nil {
				p.managedScopes = map[string]bool{}
			}
			if p.managedAliases == nil {
				p.managedAliases = map[string]bool{}
			}
			scopeKey := managedScopeKey(accountID, region)
			if p.managedScopes[scopeKey] {
				return nil
			}
			if err := p.ensureManagedDefsLocked(idleCtx, accountID, region, awsManagedKeys); err != nil {
				return err
			}
			p.managedScopes[scopeKey] = true
			return nil
		})
	})
}

func (p *KeyProvider) ensureManagedDefsLocked(ctx context.Context, accountID, region string, defs []awsManagedKeyDef) error {
	orphans := p.unaliasedManagedKeysByDescription(ctx, accountID, region)
	for _, def := range defs {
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
	encMaterial, err := encryptData(p.currentDEK(), keyMaterial, []byte(keyID))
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
		Policy:               defaultKeyPolicyFor(accountID, "aws"),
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
