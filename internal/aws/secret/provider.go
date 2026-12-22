package secret

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"time"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/authz"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/virtualtime"
)

const sfxAlpha = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"

func randSuffix6() string {
	b := make([]byte, 6)
	rand.Read(b)
	out := make([]byte, 6)
	for i := range b {
		out[i] = sfxAlpha[int(b[i])%len(sfxAlpha)]
	}
	return string(out)
}

// arnName returns the name component used in the secret ARN: "name-suffix".
func (e SecretEntry) arnName() string {
	if e.RandomSuffix != "" {
		return e.Name + "-" + e.RandomSuffix
	}
	return e.Name
}

// SecretProvider handles SecretsManager API operations.
type SecretProvider struct {
	store   SecretStore
	kms     model.KeyEncryptor // nil → NoopKeyEncryptor behaviour
	invoker RotationInvoker    // nil → rotation Lambda not invoked

	// Virtual-time state. Nil/zero in default mode.
	vtMu         sync.Mutex
	vt           *virtualtime.Client
	guard        *virtualtime.EffectBoundary
	timers       map[string]secretTimerState
	secretTimers map[string]string
	handled      map[string]virtualtime.WakeResult
	handledSeq   []string
	timerGen     uint64
	wakeMu       sync.Mutex
}

// New constructs a SecretProvider.
// kms may be nil, in which case secret values are stored unencrypted (dev/memory mode).
func New(store SecretStore, kms model.KeyEncryptor) *SecretProvider {
	return &SecretProvider{
		store:        store,
		kms:          kms,
		timers:       make(map[string]secretTimerState),
		secretTimers: make(map[string]string),
		handled:      make(map[string]virtualtime.WakeResult),
	}
}

// Routes returns all SecretsManager handler registrations.
func (p *SecretProvider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"Secret.CreateSecret":             p.CreateSecret,
		"Secret.DescribeSecret":           p.DescribeSecret,
		"Secret.UpdateSecret":             p.UpdateSecret,
		"Secret.DeleteSecret":             p.DeleteSecret,
		"Secret.RestoreSecret":            p.RestoreSecret,
		"Secret.ListSecrets":              p.ListSecrets,
		"Secret.PutSecretValue":           p.PutSecretValue,
		"Secret.GetSecretValue":           p.GetSecretValue,
		"Secret.ListSecretVersionIds":     p.ListSecretVersionIds,
		"Secret.TagResource":              p.TagResource,
		"Secret.UntagResource":            p.UntagResource,
		"Secret.RotateSecret":             p.RotateSecret,
		"Secret.CancelRotateSecret":       p.CancelRotateSecret,
		"Secret.GetResourcePolicy":        p.GetResourcePolicy,
		"Secret.PutResourcePolicy":        p.PutResourcePolicy,
		"Secret.DeleteResourcePolicy":     p.DeleteResourcePolicy,
		"Secret.UpdateSecretVersionStage": p.UpdateSecretVersionStage,
		"Secret.GetRandomPassword":        p.GetRandomPassword,
		"Secret.BatchGetSecretValue":      p.BatchGetSecretValue,
		"Secret.ValidateResourcePolicy":   p.ValidateResourcePolicy,
	}
}

// ─── Secret lifecycle ─────────────────────────────────────────────────────────

func (p *SecretProvider) CreateSecret(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := p.ensureGuard(ctx, "secret.SecretProvider.CreateSecret"); err != nil {
		return nil, err
	}
	name, _ := nr.Params["Name"].(string)
	if name == "" {
		return nil, model.NewProviderError("ValidationException", "Name is required", 400)
	}
	secretID := newID()
	kmsKeyID, _ := nr.Params["KmsKeyId"].(string)
	desc, _ := nr.Params["Description"].(string)
	tags := extractTags(nr.Params)

	// Duplicate-name validation takes precedence over KMS authorization so a
	// repeated CreateSecret returns ResourceExistsException even when the caller
	// lacks KMS permissions.
	if _, lookupErr := p.store.GetSecretByName(ctx, nr.AccountID, nr.Region, name); lookupErr == nil {
		return nil, model.NewProviderError("ResourceExistsException", "secret already exists: "+name, 400)
	} else if !errors.Is(lookupErr, ErrSecretNotFound) {
		return nil, fmt.Errorf("sm: create secret: %w", lookupErr)
	}

	e := SecretEntry{
		AccountID:    nr.AccountID,
		Region:       nr.Region,
		SecretID:     secretID,
		Name:         name,
		Description:  desc,
		KMSKeyID:     kmsKeyID,
		Tags:         tags,
		RandomSuffix: randSuffix6(),
	}
	secretARN := secretEntryARN(e, nr)

	// Prepare the initial value (including KMS authorization and encryption)
	// before persisting the secret so a KMS denial leaves no orphan secret.
	var raw []byte
	var isBinary bool
	var versionID string
	var ciphertext []byte
	if sv, _ := nr.Params["SecretString"].(string); sv != "" {
		raw = []byte(sv)
		versionID = newID()
	} else if svb, _ := nr.Params["SecretBinary"].(string); svb != "" {
		decoded, decErr := base64.StdEncoding.DecodeString(svb)
		if decErr != nil {
			return nil, model.NewProviderError("ValidationException", "SecretBinary must be base64-encoded", 400)
		}
		raw = decoded
		isBinary = true
		versionID = newID()
	}
	// Establishing a KMS key performs the AWS validation calls
	// (GenerateDataKey and Decrypt with SecretVersionId=RequestToValidateKeyAccess),
	// including when an initial secret value is supplied.
	if kmsKeyID != "" {
		if err := p.authorizeSecretKeyValidation(ctx, nr, kmsKeyID, secretARN, e); err != nil {
			return nil, err
		}
	}
	if versionID != "" {
		ct, encErr := p.encrypt(ctx, nr, kmsKeyID, secretARN, versionID, raw)
		if encErr != nil {
			return nil, mapSecretValueError(encErr, "encrypt")
		}
		ciphertext = ct
	}

	if err := p.store.CreateSecret(ctx, e); err != nil {
		if errors.Is(err, ErrAlreadyExists) {
			return nil, model.NewProviderError("ResourceExistsException", "secret already exists: "+name, 400)
		}
		return nil, fmt.Errorf("sm: create secret: %w", err)
	}

	if versionID != "" {
		if err := p.store.PutVersion(ctx, VersionEntry{
			SecretID:     secretID,
			VersionID:    versionID,
			SecretBinary: ciphertext,
			KMSKeyID:     kmsKeyID,
			IsBinary:     isBinary,
			Stages:       []string{"AWSCURRENT"},
		}); err != nil {
			return nil, fmt.Errorf("sm: encrypt: %w", err)
		}
	}

	return provider.OK(map[string]any{
		"ARN":  secretARN,
		"Name": name,
	}), nil
}

func (p *SecretProvider) DescribeSecret(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	e, err := p.resolveSecret(ctx, nr)
	if err != nil {
		return nil, err
	}
	versions, _ := p.store.ListVersions(ctx, e.SecretID)
	return provider.OK(p.secretDetail(e, versions, nr)), nil
}

func (p *SecretProvider) UpdateSecret(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := p.ensureGuard(ctx, "secret.SecretProvider.UpdateSecret"); err != nil {
		return nil, err
	}
	e, err := p.resolveSecret(ctx, nr)
	if err != nil {
		return nil, err
	}
	if e.DeletedAt != nil {
		return nil, model.NewProviderError("InvalidRequestException", "secret is scheduled for deletion", 400)
	}
	if d, ok := nr.Params["Description"].(string); ok {
		e.Description = d
	}
	oldKMSKeyID := e.KMSKeyID
	newKMSKeyID := oldKMSKeyID
	hasKMSKey := false
	if k, ok := nr.Params["KmsKeyId"].(string); ok {
		newKMSKeyID = k
		hasKMSKey = true
	}
	keyChanged := hasKMSKey && newKMSKeyID != oldKMSKeyID
	secretARN := secretEntryARN(e, nr)

	var raw []byte
	var isBinary bool
	var newVersionID string
	if sv, _ := nr.Params["SecretString"].(string); sv != "" {
		raw = []byte(sv)
		newVersionID = newID()
	} else if svb, _ := nr.Params["SecretBinary"].(string); svb != "" {
		decoded, decErr := base64.StdEncoding.DecodeString(svb)
		if decErr != nil {
			return nil, model.NewProviderError("ValidationException", "SecretBinary must be base64-encoded", 400)
		}
		raw = decoded
		isBinary = true
		newVersionID = newID()
	}

	// Changing the KMS key validates access to the new key with both
	// GenerateDataKey and Decrypt (RequestToValidateKeyAccess).
	if keyChanged && newKMSKeyID != "" {
		if err := p.authorizeSecretKeyValidation(ctx, nr, newKMSKeyID, secretARN, e); err != nil {
			return nil, err
		}
	}

	// When the KMS key changes, re-encrypt every existing version: decrypt with
	// the key that actually protected the version (authorizing kms:Decrypt on
	// that old key) and encrypt with the new key. Nothing is persisted until all
	// authorization and cryptographic work succeeds.
	type versionRewrite struct {
		updated VersionEntry
	}
	var rewrites []versionRewrite
	if keyChanged {
		versions, listErr := p.store.ListVersions(ctx, e.SecretID)
		if listErr != nil {
			return nil, fmt.Errorf("sm: list versions: %w", listErr)
		}
		for _, v := range versions {
			oldKeyID := v.KMSKeyID
			if oldKeyID == "" {
				oldKeyID = oldKMSKeyID
			}
			pt, decErr := p.decryptWithKey(ctx, nr, e, oldKeyID, v.VersionID, v.SecretBinary)
			if decErr != nil {
				return nil, mapSecretValueError(decErr, "decrypt")
			}
			ct, encErr := p.encrypt(ctx, nr, newKMSKeyID, secretARN, v.VersionID, pt)
			if encErr != nil {
				return nil, mapSecretValueError(encErr, "encrypt")
			}
			updated := v
			updated.SecretBinary = ct
			updated.KMSKeyID = newKMSKeyID
			rewrites = append(rewrites, versionRewrite{updated: updated})
		}
	}

	effectiveKMSKeyID := e.KMSKeyID
	if hasKMSKey {
		effectiveKMSKeyID = newKMSKeyID
	}
	var newVersion *VersionEntry
	if newVersionID != "" {
		ct, encErr := p.encrypt(ctx, nr, effectiveKMSKeyID, secretARN, newVersionID, raw)
		if encErr != nil {
			return nil, mapSecretValueError(encErr, "encrypt")
		}
		newVersion = &VersionEntry{
			SecretID:     e.SecretID,
			VersionID:    newVersionID,
			SecretBinary: ct,
			KMSKeyID:     effectiveKMSKeyID,
			IsBinary:     isBinary,
			Stages:       []string{"AWSCURRENT"},
		}
	}

	for _, rw := range rewrites {
		if err := p.store.PutVersion(ctx, rw.updated); err != nil {
			return nil, fmt.Errorf("sm: re-encrypt version: %w", err)
		}
	}
	if newVersion != nil {
		if err := p.store.PutVersion(ctx, *newVersion); err != nil {
			return nil, fmt.Errorf("sm: put version: %w", err)
		}
	}
	e.KMSKeyID = effectiveKMSKeyID
	if err := p.store.UpdateSecret(ctx, e); err != nil {
		return nil, fmt.Errorf("sm: update secret: %w", err)
	}
	resp := map[string]any{
		"ARN":  secretARN,
		"Name": e.Name,
	}
	if newVersionID != "" {
		resp["VersionId"] = newVersionID
	}
	return provider.OK(resp), nil
}

func (p *SecretProvider) DeleteSecret(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	var resp *model.ProviderResponse
	err := p.withIdleOrGuard(ctx, "secret.SecretProvider.DeleteSecret", func(idleCtx context.Context) error {
		var rerr error
		resp, rerr = p.deleteSecretTx(idleCtx, nr)
		return rerr
	})
	return resp, err
}

func (p *SecretProvider) deleteSecretTx(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	e, err := p.resolveSecret(ctx, nr)
	if err != nil {
		return nil, err
	}

	if e.DeletedAt != nil {
		return nil, model.NewProviderError("InvalidRequestException",
			"You tried to perform the operation on a secret that's currently marked deleted.", 400)
	}

	forceDelete, _ := nr.Params["ForceDeleteWithoutRecovery"].(bool)
	_, hasRecoveryDays := nr.Params["RecoveryWindowInDays"]
	if forceDelete && hasRecoveryDays {
		return nil, model.NewProviderError("InvalidParameterException",
			"You can't use ForceDeleteWithoutRecovery in conjunction with RecoveryWindowInDays.", 400)
	}

	recoveryDays := int64(30)
	if v, ok := nr.Params["RecoveryWindowInDays"].(float64); ok {
		recoveryDays = int64(v)
		if recoveryDays < 7 || recoveryDays > 30 {
			return nil, model.NewProviderError("InvalidParameterException",
				"RecoveryWindowInDays value must be between 7 and 30 days (inclusive).", 400)
		}
	}
	if err := p.ensureGuard(ctx, "secret.SecretProvider.DeleteSecret"); err != nil {
		return nil, err
	}

	secretARN := secretEntryARN(e, nr)
	now := secretRequestNow(nr)

	if forceDelete {
		vt := p.virtualClient()
		var canceledDel, canceledRot secretTimerState
		hasDel, hasRot := false, false
		if vt != nil {
			if st, ok := p.secretTimerSnapshotLocal(e.SecretID, secretTimerKindDel); ok {
				if err := cancelSecretTimer(ctx, vt, st.timerID, 2); err != nil {
					return nil, fmt.Errorf("sm: cancel deletion timer: %w", err)
				}
				canceledDel, hasDel = st, true
			}
			if st, ok := p.secretTimerSnapshotLocal(e.SecretID, secretTimerKindRot); ok {
				if err := cancelSecretTimer(ctx, vt, st.timerID, 2); err != nil {
					if hasDel {
						_ = p.restoreSecretTimer(ctx, vt, canceledDel)
					}
					return nil, fmt.Errorf("sm: cancel rotation timer: %w", err)
				}
				canceledRot, hasRot = st, true
			}
		}
		if err := p.mutate(ctx, "secret.SecretProvider.DeleteSecret.force", func() error {
			return p.store.DeleteSecret(ctx, e.SecretID)
		}); err != nil {
			if vt != nil {
				if hasDel {
					_ = p.restoreSecretTimer(ctx, vt, canceledDel)
				}
				if hasRot {
					_ = p.restoreSecretTimer(ctx, vt, canceledRot)
				}
			}
			return nil, fmt.Errorf("sm: force delete: %w", err)
		}
		if vt != nil {
			if hasDel {
				_ = p.removeSecretTimerLocal(ctx, e.SecretID, secretTimerKindDel, canceledDel.timerID)
			}
			if hasRot {
				_ = p.removeSecretTimerLocal(ctx, e.SecretID, secretTimerKindRot, canceledRot.timerID)
			}
		}
		return provider.OK(map[string]any{
			"ARN":          secretARN,
			"Name":         e.Name,
			"DeletionDate": now.Unix(),
		}), nil
	}

	deletionDate := now.Add(time.Duration(recoveryDays) * 24 * time.Hour)
	updated := e
	updated.DeletedAt = &deletionDate
	if vt := p.virtualClient(); vt != nil {
		oldRot, hasRot := p.secretTimerSnapshotLocal(e.SecretID, secretTimerKindRot)
		due := deletionDate.UTC()
		timerID := secretOccurrenceTimerID(secretTimerKindDel, e.SecretID, due)
		newSt := secretTimerState{timerID: timerID, due: due, secretID: e.SecretID, kind: secretTimerKindDel, accountID: e.AccountID, region: e.Region}
		registered, err := p.registerSecretTimerRPC(ctx, vt, newSt)
		if err != nil {
			return nil, fmt.Errorf("sm: register deletion timer: %w", err)
		}
		if hasRot {
			if err := cancelSecretTimer(ctx, vt, oldRot.timerID, 2); err != nil {
				_ = cancelSecretTimer(ctx, vt, registered.timerID, 2)
				return nil, fmt.Errorf("sm: cancel rotation timer: %w", err)
			}
		}
		if err := p.mutate(ctx, "secret.SecretProvider.DeleteSecret", func() error {
			return p.store.UpdateSecret(ctx, updated)
		}); err != nil {
			_ = cancelSecretTimer(ctx, vt, registered.timerID, 2)
			if hasRot {
				_ = p.restoreSecretTimer(ctx, vt, oldRot)
			}
			return nil, fmt.Errorf("sm: soft delete: %w", err)
		}
		if err := p.recordSecretTimerLocal(ctx, registered, ""); err != nil {
			_ = cancelSecretTimer(ctx, vt, registered.timerID, 2)
			if hasRot {
				_ = p.restoreSecretTimer(ctx, vt, oldRot)
			}
			return nil, err
		}
		if hasRot {
			if err := p.removeSecretTimerLocal(ctx, e.SecretID, secretTimerKindRot, oldRot.timerID); err != nil {
				return nil, err
			}
		}
	} else {
		if err := p.mutate(ctx, "secret.SecretProvider.DeleteSecret", func() error {
			return p.store.UpdateSecret(ctx, updated)
		}); err != nil {
			return nil, fmt.Errorf("sm: soft delete: %w", err)
		}
	}
	return provider.OK(map[string]any{
		"ARN":          secretARN,
		"Name":         e.Name,
		"DeletionDate": deletionDate.Unix(),
	}), nil
}

func (p *SecretProvider) RestoreSecret(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	var resp *model.ProviderResponse
	err := p.withIdleOrGuard(ctx, "secret.SecretProvider.RestoreSecret", func(idleCtx context.Context) error {
		var rerr error
		resp, rerr = p.restoreSecretTx(idleCtx, nr)
		return rerr
	})
	return resp, err
}

func (p *SecretProvider) restoreSecretTx(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	e, err := p.resolveSecret(ctx, nr)
	if err != nil {
		return nil, err
	}
	if e.DeletedAt == nil {
		return nil, model.NewProviderError("InvalidRequestException", "secret is not scheduled for deletion", 400)
	}
	if err := p.ensureGuard(ctx, "secret.SecretProvider.RestoreSecret"); err != nil {
		return nil, err
	}
	updated := e
	updated.DeletedAt = nil
	if vt := p.virtualClient(); vt != nil {
		now := secretRequestNow(nr)
		oldDel, hasDel := p.secretTimerSnapshotLocal(e.SecretID, secretTimerKindDel)
		var rotSt secretTimerState
		hasNewRot := false
		if secretRotationScheduled(updated) {
			var due time.Time
			if updated.NextRotationDate != nil && !updated.NextRotationDate.IsZero() {
				due = updated.NextRotationDate.UTC()
			} else {
				base := updated.CreatedAt
				if updated.LastRotatedDate != nil && !updated.LastRotatedDate.IsZero() {
					base = *updated.LastRotatedDate
				}
				if base.IsZero() {
					base = now
				}
				due = base.Add(time.Duration(updated.AutoRotateAfterDays) * 24 * time.Hour)
				n := due
				updated.NextRotationDate = &n
			}
			if due.Before(now) {
				due = now
			}
			timerID := secretOccurrenceTimerID(secretTimerKindRot, e.SecretID, due)
			rotSt = secretTimerState{timerID: timerID, due: due, secretID: e.SecretID, kind: secretTimerKindRot, accountID: e.AccountID, region: e.Region}
			registered, err := p.registerSecretTimerRPC(ctx, vt, rotSt)
			if err != nil {
				return nil, fmt.Errorf("sm: register rotation timer: %w", err)
			}
			rotSt = registered
			hasNewRot = true
		}
		if hasDel {
			if err := cancelSecretTimer(ctx, vt, oldDel.timerID, 2); err != nil {
				if hasNewRot {
					_ = cancelSecretTimer(ctx, vt, rotSt.timerID, 2)
				}
				return nil, fmt.Errorf("sm: cancel deletion timer: %w", err)
			}
		}
		if err := p.mutate(ctx, "secret.SecretProvider.RestoreSecret", func() error {
			return p.store.UpdateSecret(ctx, updated)
		}); err != nil {
			if hasNewRot {
				_ = cancelSecretTimer(ctx, vt, rotSt.timerID, 2)
			}
			if hasDel {
				_ = p.restoreSecretTimer(ctx, vt, oldDel)
			}
			return nil, fmt.Errorf("sm: restore secret: %w", err)
		}
		if hasDel {
			if err := p.removeSecretTimerLocal(ctx, e.SecretID, secretTimerKindDel, oldDel.timerID); err != nil {
				return nil, err
			}
		}
		if hasNewRot {
			oldRot, hasOldRot := p.secretTimerSnapshotLocal(e.SecretID, secretTimerKindRot)
			oldID := ""
			if hasOldRot {
				oldID = oldRot.timerID
			}
			if err := p.recordSecretTimerLocal(ctx, rotSt, oldID); err != nil {
				return nil, err
			}
		}
	} else {
		if err := p.mutate(ctx, "secret.SecretProvider.RestoreSecret", func() error {
			return p.store.UpdateSecret(ctx, updated)
		}); err != nil {
			return nil, fmt.Errorf("sm: restore secret: %w", err)
		}
	}
	secretARN := secretEntryARN(updated, nr)
	return provider.OK(map[string]any{
		"ARN":  secretARN,
		"Name": updated.Name,
	}), nil
}

func (p *SecretProvider) ListSecrets(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	secrets, err := p.store.ListSecrets(ctx, nr.AccountID)
	if err != nil {
		return nil, fmt.Errorf("sm: list secrets: %w", err)
	}
	now := secretRequestNow(nr)
	changed := false
	for _, e := range secrets {
		if e.DeletedAt != nil && !now.Before(*e.DeletedAt) {
			if _, ferr := p.finalizeSecretDeletion(ctx, e.SecretID, now); ferr != nil {
				return nil, fmt.Errorf("sm: finalize scheduled deletion: %w", ferr)
			}
			changed = true
			continue
		}
		if secretRotationScheduled(e) && e.NextRotationDate != nil && !now.Before(*e.NextRotationDate) {
			if rerr := p.rotateSecretIfDue(ctx, e.SecretID, now); rerr != nil {
				return nil, fmt.Errorf("sm: rotate secret: %w", rerr)
			}
			changed = true
		}
	}
	if changed {
		secrets, err = p.store.ListSecrets(ctx, nr.AccountID)
		if err != nil {
			return nil, fmt.Errorf("sm: list secrets: %w", err)
		}
	}
	items := make([]map[string]any, 0, len(secrets))
	for _, e := range secrets {
		items = append(items, p.secretSummary(e, nr))
	}
	return provider.OK(map[string]any{"SecretList": items}), nil
}

// ─── Secret values ────────────────────────────────────────────────────────────

func (p *SecretProvider) PutSecretValue(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := p.ensureGuard(ctx, "secret.SecretProvider.PutSecretValue"); err != nil {
		return nil, err
	}
	e, err := p.resolveSecret(ctx, nr)
	if err != nil {
		return nil, err
	}
	if e.DeletedAt != nil {
		return nil, model.NewProviderError("InvalidRequestException", "secret is scheduled for deletion", 400)
	}

	var raw []byte
	var isBinary bool
	if sv, _ := nr.Params["SecretString"].(string); sv != "" {
		raw = []byte(sv)
	} else if svb, _ := nr.Params["SecretBinary"].(string); svb != "" {
		raw, err = base64.StdEncoding.DecodeString(svb)
		if err != nil {
			return nil, model.NewProviderError("ValidationException", "SecretBinary must be base64-encoded", 400)
		}
		isBinary = true
	} else {
		return nil, model.NewProviderError("ValidationException", "SecretString or SecretBinary is required", 400)
	}

	versionID, _ := nr.Params["ClientRequestToken"].(string)
	if versionID == "" {
		versionID = newID()
	}

	stages := []string{"AWSCURRENT"}
	if vs, ok := nr.Params["VersionStages"].([]any); ok && len(vs) > 0 {
		stages = make([]string, 0, len(vs))
		for _, s := range vs {
			if str, ok := s.(string); ok {
				stages = append(stages, str)
			}
		}
	}

	secretARN := secretEntryARN(e, nr)
	if err := p.putValueWithStages(ctx, nr, e.SecretID, e.KMSKeyID, secretARN, raw, e.Name, isBinary, versionID, stages); err != nil {
		return nil, err
	}

	return provider.OK(map[string]any{
		"ARN":           secretARN,
		"Name":          e.Name,
		"VersionId":     versionID,
		"VersionStages": stages,
	}), nil
}

func (p *SecretProvider) GetSecretValue(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := p.ensureGuard(ctx, "secret.SecretProvider.GetSecretValue"); err != nil {
		return nil, err
	}
	e, err := p.resolveSecret(ctx, nr)
	if err != nil {
		return nil, err
	}
	if e.DeletedAt != nil {
		return nil, model.NewProviderError("InvalidRequestException", "secret is scheduled for deletion", 400)
	}

	var v VersionEntry
	if vid, _ := nr.Params["VersionId"].(string); vid != "" {
		v, err = p.store.GetVersion(ctx, e.SecretID, vid)
	} else if stage, _ := nr.Params["VersionStage"].(string); stage != "" {
		v, err = p.store.GetVersionByStage(ctx, e.SecretID, stage)
	} else {
		v, err = p.store.GetVersionByStage(ctx, e.SecretID, "AWSCURRENT")
	}
	if err != nil {
		if errors.Is(err, ErrVersionNotFound) {
			return nil, model.NewProviderError("ResourceNotFoundException", "no secret value found", 400)
		}
		return nil, fmt.Errorf("sm: get version: %w", err)
	}

	// Decrypt the value.
	secretARN := secretEntryARN(e, nr)
	pt, err := p.decrypt(ctx, nr, e, v)
	if err != nil {
		return nil, mapSecretValueError(err, "decrypt")
	}

	// 3.7.4 — update LastAccessedDate to today midnight UTC (date precision, skip if already today).
	todayMidnight := nr.Clock.Now().UTC().Truncate(24 * time.Hour)
	if e.LastAccessedDate == nil || !e.LastAccessedDate.Equal(todayMidnight) {
		e.LastAccessedDate = &todayMidnight
		_ = p.store.UpdateSecret(ctx, e)
	}

	resp := map[string]any{
		"ARN":           secretARN,
		"Name":          e.Name,
		"VersionId":     v.VersionID,
		"VersionStages": v.Stages,
		"CreatedDate":   v.CreatedAt.Unix(),
	}
	if v.IsBinary {
		resp["SecretBinary"] = pt
	} else {
		resp["SecretString"] = string(pt)
	}
	return provider.OK(resp), nil
}

func (p *SecretProvider) ListSecretVersionIds(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	e, err := p.resolveSecret(ctx, nr)
	if err != nil {
		return nil, err
	}
	versions, err := p.store.ListVersions(ctx, e.SecretID)
	if err != nil {
		return nil, fmt.Errorf("sm: list versions: %w", err)
	}
	items := make([]map[string]any, 0, len(versions))
	for _, v := range versions {
		items = append(items, map[string]any{
			"VersionId":     v.VersionID,
			"VersionStages": v.Stages,
			"CreatedDate":   v.CreatedAt.Unix(),
		})
	}
	secretARN := secretEntryARN(e, nr)
	return provider.OK(map[string]any{
		"ARN":      secretARN,
		"Name":     e.Name,
		"Versions": items,
	}), nil
}

// ─── Tags ─────────────────────────────────────────────────────────────────────

func (p *SecretProvider) TagResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := p.ensureGuard(ctx, "secret.SecretProvider.TagResource"); err != nil {
		return nil, err
	}
	e, err := p.resolveSecret(ctx, nr)
	if err != nil {
		return nil, err
	}
	newTags := extractTags(nr.Params)
	if e.Tags == nil {
		e.Tags = make(map[string]string)
	}
	for k, v := range newTags {
		e.Tags[k] = v
	}
	if err := p.store.UpdateSecret(ctx, e); err != nil {
		return nil, fmt.Errorf("sm: tag resource: %w", err)
	}
	return provider.OK(map[string]any{}), nil
}

func (p *SecretProvider) UntagResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := p.ensureGuard(ctx, "secret.SecretProvider.UntagResource"); err != nil {
		return nil, err
	}
	e, err := p.resolveSecret(ctx, nr)
	if err != nil {
		return nil, err
	}
	if tagKeys, ok := nr.Params["TagKeys"].([]any); ok {
		for _, k := range tagKeys {
			delete(e.Tags, fmt.Sprint(k))
		}
	}
	if err := p.store.UpdateSecret(ctx, e); err != nil {
		return nil, fmt.Errorf("sm: untag resource: %w", err)
	}
	return provider.OK(map[string]any{}), nil
}

// ─── Rotation ─────────────────────────────────────────────────────────────────

func (p *SecretProvider) RotateSecret(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	var resp *model.ProviderResponse
	err := p.withIdleOrGuard(ctx, "secret.SecretProvider.RotateSecret", func(idleCtx context.Context) error {
		var rerr error
		resp, rerr = p.rotateSecretTx(idleCtx, nr)
		return rerr
	})
	return resp, err
}

func (p *SecretProvider) rotateSecretTx(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	e, err := p.resolveSecret(ctx, nr)
	if err != nil {
		return nil, err
	}
	if err := p.ensureGuard(ctx, "secret.SecretProvider.RotateSecret"); err != nil {
		return nil, err
	}
	now := secretRequestNow(nr)
	updated := e

	// Persist RotationLambdaARN and RotationRules if provided.
	if lambdaARN, ok := nr.Params["RotationLambdaARN"].(string); ok && lambdaARN != "" {
		updated.RotationLambdaARN = lambdaARN
	}
	if rules, ok := nr.Params["RotationRules"].(map[string]any); ok {
		if d, ok := rules["AutomaticallyAfterDays"].(float64); ok {
			days := int(d)
			if days < 1 || days > 1000 {
				return nil, model.NewProviderError("InvalidParameterException",
					"AutomaticallyAfterDays must be between 1 and 1000", 400)
			}
			updated.AutoRotateAfterDays = days
		}
	}
	if updated.AutoRotateAfterDays > 0 {
		updated.RotationEnabled = true
		next := now.Add(time.Duration(updated.AutoRotateAfterDays) * 24 * time.Hour)
		updated.NextRotationDate = &next
	}

	// Check for an in-progress rotation (AWSPENDING not also AWSCURRENT).
	versions, _ := p.store.ListVersions(ctx, e.SecretID)
	for _, v := range versions {
		hasPending := containsStageSlice(v.Stages, "AWSPENDING")
		hasCurrent := containsStageSlice(v.Stages, "AWSCURRENT")
		if hasPending && !hasCurrent {
			return nil, model.NewProviderError("InvalidRequestException",
				"A previous rotation request is still in progress", 400)
		}
	}

	// Get current secret value to copy into the new pending version.
	currentV, err := p.store.GetVersionByStage(ctx, e.SecretID, "AWSCURRENT")
	if err != nil {
		return nil, model.NewProviderError("InvalidRequestException", "no current version to rotate", 400)
	}

	rotateNow := true
	if v, ok := nr.Params["RotateImmediately"].(bool); ok {
		rotateNow = v
	}
	if rotateNow {
		updated.LastRotatedDate = &now
	}

	pendingVersionID := newID()
	rotatedKeyID := currentV.KMSKeyID
	if rotatedKeyID == "" {
		rotatedKeyID = updated.KMSKeyID
	}

	vt := p.virtualClient()
	var registered secretTimerState
	var oldRot secretTimerState
	hasOldRot := false
	hasNewTimer := false
	if vt != nil && secretRotationScheduled(updated) && updated.NextRotationDate != nil {
		oldRot, hasOldRot = p.secretTimerSnapshotLocal(e.SecretID, secretTimerKindRot)
		due := updated.NextRotationDate.UTC()
		timerID := secretOccurrenceTimerID(secretTimerKindRot, e.SecretID, due)
		newSt := secretTimerState{timerID: timerID, due: due, secretID: e.SecretID, kind: secretTimerKindRot, accountID: e.AccountID, region: e.Region}
		if hasOldRot && oldRot.timerID == newSt.timerID && oldRot.due.Equal(newSt.due) {
			registered = oldRot
		} else {
			registered, err = p.registerSecretTimerRPC(ctx, vt, newSt)
			if err != nil {
				return nil, fmt.Errorf("sm: register rotation timer: %w", err)
			}
			hasNewTimer = true
			if hasOldRot {
				if err := cancelSecretTimer(ctx, vt, oldRot.timerID, 2); err != nil {
					_ = cancelSecretTimer(ctx, vt, registered.timerID, 2)
					return nil, fmt.Errorf("sm: cancel old rotation timer: %w", err)
				}
			}
		}
	}
	rollbackTimers := func() {
		if vt == nil {
			return
		}
		if hasNewTimer {
			_ = cancelSecretTimer(ctx, vt, registered.timerID, 2)
		}
		if hasOldRot {
			_ = p.restoreSecretTimer(ctx, vt, oldRot)
		}
	}

	if err := p.mutate(ctx, "secret.SecretProvider.RotateSecret", func() error {
		if err := p.store.PutVersion(ctx, VersionEntry{
			SecretID:     e.SecretID,
			VersionID:    pendingVersionID,
			SecretBinary: currentV.SecretBinary,
			KMSKeyID:     rotatedKeyID,
			IsBinary:     currentV.IsBinary,
			Stages:       []string{"AWSPENDING"},
		}); err != nil {
			return fmt.Errorf("sm: put pending version: %w", err)
		}
		if rotateNow {
			if err := p.store.PutVersion(ctx, VersionEntry{
				SecretID:     e.SecretID,
				VersionID:    pendingVersionID,
				SecretBinary: currentV.SecretBinary,
				KMSKeyID:     rotatedKeyID,
				IsBinary:     currentV.IsBinary,
				Stages:       []string{"AWSCURRENT"},
			}); err != nil {
				return fmt.Errorf("sm: promote pending version: %w", err)
			}
		}
		if err := p.store.UpdateSecret(ctx, updated); err != nil {
			return fmt.Errorf("sm: update secret rotation fields: %w", err)
		}
		return nil
	}); err != nil {
		rollbackTimers()
		return nil, err
	}
	if vt != nil && secretRotationScheduled(updated) && updated.NextRotationDate != nil {
		oldID := ""
		if hasOldRot || hasNewTimer {
			if hasOldRot {
				oldID = oldRot.timerID
			}
		}
		if err := p.recordSecretTimerLocal(ctx, registered, oldID); err != nil {
			rollbackTimers()
			return nil, err
		}
	}

	secretARN := secretEntryARN(updated, nr)

	// Invoke rotation Lambda when wired and rotating now. In virtual mode the
	// invocation is synchronous and tracked; default wall mode keeps the async
	// goroutine behavior.
	if rotateNow && updated.RotationLambdaARN != "" && p.invoker != nil {
		if vt != nil {
			if lerr := p.invokeRotationLambdaTracked(ctx, updated.SecretID, secretARN, updated.RotationLambdaARN); lerr != nil {
				slog.Warn("secretsmanager: rotation step failed", "secret", updated.SecretID, "err", lerr)
			}
		} else {
			go p.runRotationLambda(context.WithoutCancel(ctx), updated.SecretID, secretARN, pendingVersionID, updated.RotationLambdaARN)
		}
	}

	return provider.OK(map[string]any{
		"ARN":       secretARN,
		"Name":      updated.Name,
		"VersionId": pendingVersionID,
	}), nil
}

func (p *SecretProvider) CancelRotateSecret(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	var resp *model.ProviderResponse
	err := p.withIdleOrGuard(ctx, "secret.SecretProvider.CancelRotateSecret", func(idleCtx context.Context) error {
		var rerr error
		resp, rerr = p.cancelRotateSecretTx(idleCtx, nr)
		return rerr
	})
	return resp, err
}

func (p *SecretProvider) cancelRotateSecretTx(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	e, err := p.resolveSecret(ctx, nr)
	if err != nil {
		return nil, err
	}
	if err := p.ensureGuard(ctx, "secret.SecretProvider.CancelRotateSecret"); err != nil {
		return nil, err
	}
	updated := e
	updated.RotationLambdaARN = ""
	updated.RotationEnabled = false
	updated.NextRotationDate = nil
	vt := p.virtualClient()
	var oldRot secretTimerState
	hasOldRot := false
	if vt != nil {
		oldRot, hasOldRot = p.secretTimerSnapshotLocal(e.SecretID, secretTimerKindRot)
		if hasOldRot {
			if err := cancelSecretTimer(ctx, vt, oldRot.timerID, 2); err != nil {
				return nil, fmt.Errorf("sm: cancel rotation timer: %w", err)
			}
		}
	}
	if err := p.mutate(ctx, "secret.SecretProvider.CancelRotateSecret", func() error {
		// Remove AWSPENDING stage from any version that has it but not AWSCURRENT.
		versions, _ := p.store.ListVersions(ctx, e.SecretID)
		for _, v := range versions {
			if containsStageSlice(v.Stages, "AWSPENDING") && !containsStageSlice(v.Stages, "AWSCURRENT") {
				newStages := removeStageSlice(v.Stages, "AWSPENDING")
				if err := p.store.UpdateVersionStages(ctx, e.SecretID, v.VersionID, newStages); err != nil {
					return err
				}
			}
		}
		return p.store.UpdateSecret(ctx, updated)
	}); err != nil {
		if vt != nil && hasOldRot {
			_ = p.restoreSecretTimer(ctx, vt, oldRot)
		}
		return nil, fmt.Errorf("sm: cancel rotation: %w", err)
	}
	if vt != nil && hasOldRot {
		if err := p.removeSecretTimerLocal(ctx, e.SecretID, secretTimerKindRot, oldRot.timerID); err != nil {
			return nil, err
		}
	}

	secretARN := secretEntryARN(updated, nr)
	return provider.OK(map[string]any{
		"ARN":  secretARN,
		"Name": updated.Name,
	}), nil
}

// ─── Resource policy ──────────────────────────────────────────────────────────

func (p *SecretProvider) GetResourcePolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	e, err := p.resolveSecret(ctx, nr)
	if err != nil {
		return nil, err
	}
	if e.ResourcePolicy == "" {
		return nil, model.NewProviderError("ResourceNotFoundException", "resource policy not found for secret: "+e.Name, 400)
	}
	return provider.OK(map[string]any{
		"ARN":            secretEntryARN(e, nr),
		"Name":           e.Name,
		"ResourcePolicy": e.ResourcePolicy,
	}), nil
}

func (p *SecretProvider) PutResourcePolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := p.ensureGuard(ctx, "secret.SecretProvider.PutResourcePolicy"); err != nil {
		return nil, err
	}
	e, err := p.resolveSecret(ctx, nr)
	if err != nil {
		return nil, err
	}
	policy, _ := nr.Params["ResourcePolicy"].(string)
	e.ResourcePolicy = policy
	if err := p.store.UpdateSecret(ctx, e); err != nil {
		return nil, fmt.Errorf("secretsmanager: put resource policy: %w", err)
	}
	return provider.OK(map[string]any{
		"ARN":  secretEntryARN(e, nr),
		"Name": e.Name,
	}), nil
}

func (p *SecretProvider) DeleteResourcePolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := p.ensureGuard(ctx, "secret.SecretProvider.DeleteResourcePolicy"); err != nil {
		return nil, err
	}
	e, err := p.resolveSecret(ctx, nr)
	if err != nil {
		return nil, err
	}
	e.ResourcePolicy = ""
	if err := p.store.UpdateSecret(ctx, e); err != nil {
		return nil, fmt.Errorf("secretsmanager: delete resource policy: %w", err)
	}
	return provider.OK(map[string]any{
		"ARN":  secretEntryARN(e, nr),
		"Name": e.Name,
	}), nil
}

// ─── internal helpers ─────────────────────────────────────────────────────────

func (p *SecretProvider) resolveSecret(ctx context.Context, nr *model.NormalizedRequest) (SecretEntry, error) {
	id, _ := nr.Params["SecretId"].(string)
	if id == "" {
		return SecretEntry{}, model.NewProviderError("ValidationException", "SecretId is required", 400)
	}
	// AWS accepts the secret name and three ARN forms: the returned full ARN
	// (name + random suffix), the partial ARN without the suffix, and the
	// name-suffix segment itself. Try the internal ID first, then the name,
	// then the ARN name segment.
	e, err := p.store.GetSecret(ctx, id)
	if err == nil {
		return p.resolveFreshSecret(ctx, e, secretRequestNow(nr))
	}
	if !errors.Is(err, ErrSecretNotFound) {
		return SecretEntry{}, fmt.Errorf("sm: resolve secret: %w", err)
	}
	// An ARN naming another Region or account resolves in the scope the ARN
	// names so cross-region reads and cross-account resource policies work.
	if strings.HasPrefix(id, "arn:") {
		if parsed, perr := awsarn.Parse(id); perr == nil && strings.EqualFold(parsed.Service, "secretsmanager") {
			arnName := strings.TrimPrefix(parsed.Resource, "secret:")
			if parsed.AccountID != "" && arnName != "" {
				if entries, lerr := p.store.ListSecrets(ctx, parsed.AccountID); lerr == nil {
					for _, candidate := range entries {
						if parsed.Region != "" && candidate.Region != "" && candidate.Region != parsed.Region {
							continue
						}
						if candidate.arnName() == arnName || candidate.Name == arnName {
							return p.resolveFreshSecret(ctx, candidate, secretRequestNow(nr))
						}
					}
				}
			}
		}
	}
	name, ok := secretNameFromReference(id, nr)
	if ok {
		if e, err = p.store.GetSecretByName(ctx, nr.AccountID, nr.Region, name); err == nil {
			return p.resolveFreshSecret(ctx, e, secretRequestNow(nr))
		}
		// The full ARN carries the random suffix; match it against the stored
		// ARN name (name-XXXXXX), which is what AWS returns from CreateSecret.
		entries, lerr := p.store.ListSecrets(ctx, nr.AccountID)
		if lerr != nil {
			return SecretEntry{}, fmt.Errorf("sm: resolve secret: %w", lerr)
		}
		for _, candidate := range entries {
			if candidate.arnName() == name {
				return p.resolveFreshSecret(ctx, candidate, secretRequestNow(nr))
			}
		}
	}
	if !errors.Is(err, ErrSecretNotFound) {
		return SecretEntry{}, fmt.Errorf("sm: resolve secret: %w", err)
	}
	return SecretEntry{}, model.NewProviderError("ResourceNotFoundException", "secret not found: "+id, 400)
}

// secretNameFromReference returns the secret name carried by a SecretId. A bare
// name is returned as-is; an ARN is accepted only when it names this account and
// region, because a secret cannot be read across them in this emulator.
func secretNameFromReference(ref string, nr *model.NormalizedRequest) (string, bool) {
	if !strings.HasPrefix(ref, "arn:") {
		return ref, true
	}
	parsed, err := awsarn.Parse(ref)
	if err != nil || parsed.Service != "secretsmanager" {
		return "", false
	}
	if parsed.AccountID != "" && parsed.AccountID != nr.AccountID {
		return "", false
	}
	if parsed.Region != "" && nr.Region != "" && parsed.Region != nr.Region {
		return "", false
	}
	name := strings.TrimPrefix(parsed.Resource, "secret:")
	if name == "" || name == parsed.Resource {
		return "", false
	}
	return name, true
}

func (p *SecretProvider) putValueWithStages(ctx context.Context, nr *model.NormalizedRequest, secretID, kmsKeyID, secretARN string, raw []byte, name string, isBinary bool, versionID string, stages []string) error {
	ct, err := p.encrypt(ctx, nr, kmsKeyID, secretARN, versionID, raw)
	if err != nil {
		var pe *model.ProviderError
		if errors.As(err, &pe) {
			return pe
		}
		return fmt.Errorf("sm: encrypt: %w", err)
	}
	return p.store.PutVersion(ctx, VersionEntry{
		SecretID:     secretID,
		VersionID:    versionID,
		SecretBinary: ct,
		KMSKeyID:     kmsKeyID,
		IsBinary:     isBinary,
		Stages:       stages,
	})
}

func (p *SecretProvider) UpdateSecretVersionStage(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := p.ensureGuard(ctx, "secret.SecretProvider.UpdateSecretVersionStage"); err != nil {
		return nil, err
	}
	e, err := p.resolveSecret(ctx, nr)
	if err != nil {
		return nil, err
	}
	versionStage, _ := nr.Params["VersionStage"].(string)
	if versionStage == "" {
		return nil, model.NewProviderError("ValidationException", "VersionStage is required", 400)
	}
	removeFromID, _ := nr.Params["RemoveFromVersionId"].(string)
	moveToID, _ := nr.Params["MoveToVersionId"].(string)

	if removeFromID != "" {
		removeFrom, err := p.store.GetVersion(ctx, e.SecretID, removeFromID)
		if err != nil {
			return nil, model.NewProviderError("ResourceNotFoundException", "version not found: "+removeFromID, 400)
		}
		newStages := removeStageSlice(removeFrom.Stages, versionStage)
		if versionStage == "AWSCURRENT" {
			if !containsStageSlice(newStages, "AWSPREVIOUS") {
				newStages = append(newStages, "AWSPREVIOUS")
			}
		}
		if err := p.store.UpdateVersionStages(ctx, e.SecretID, removeFromID, newStages); err != nil {
			return nil, fmt.Errorf("sm: remove stage: %w", err)
		}
	}

	if moveToID != "" {
		moveTo, err := p.store.GetVersion(ctx, e.SecretID, moveToID)
		if err != nil {
			return nil, model.NewProviderError("ResourceNotFoundException", "version not found: "+moveToID, 400)
		}
		if !containsStageSlice(moveTo.Stages, versionStage) {
			if versionStage == "AWSCURRENT" {
				// Remove AWSPREVIOUS from all other versions.
				all, _ := p.store.ListVersions(ctx, e.SecretID)
				for _, v := range all {
					if v.VersionID != moveToID && v.VersionID != removeFromID && containsStageSlice(v.Stages, "AWSPREVIOUS") {
						p.store.UpdateVersionStages(ctx, e.SecretID, v.VersionID, removeStageSlice(v.Stages, "AWSPREVIOUS"))
					}
				}
			}
			if err := p.store.UpdateVersionStages(ctx, e.SecretID, moveToID, append(moveTo.Stages, versionStage)); err != nil {
				return nil, fmt.Errorf("sm: add stage: %w", err)
			}
		}
	}

	secretARN := secretEntryARN(e, nr)
	return provider.OK(map[string]any{"ARN": secretARN, "Name": e.Name}), nil
}

func removeStageSlice(stages []string, stage string) []string {
	out := make([]string, 0, len(stages))
	for _, s := range stages {
		if s != stage {
			out = append(out, s)
		}
	}
	return out
}

func containsStageSlice(stages []string, stage string) bool {
	for _, s := range stages {
		if s == stage {
			return true
		}
	}
	return false
}

func (p *SecretProvider) authorizeSecretKeyValidation(ctx context.Context, nr *model.NormalizedRequest, kmsKeyID, secretARN string, e SecretEntry) error {
	if p.kms == nil || kmsKeyID == "" {
		return nil
	}
	encCtx := secretEncryptionContext(secretARN, "RequestToValidateKeyAccess")
	account, region := secretKMSScope(nr, &e)
	for _, check := range []struct {
		action  string
		decrypt bool
	}{
		{action: "kms:GenerateDataKey"},
		{action: "kms:Decrypt", decrypt: true},
	} {
		if err := model.AuthorizeKMSCall(ctx, nr, model.KMSCall{
			Service:           "secretsmanager",
			Action:            check.action,
			KeyID:             kmsKeyID,
			Region:            region,
			AccountID:         account,
			EncryptionContext: encCtx,
		}); err != nil {
			return mapSecretKMSAuthorizeError(err, check.decrypt)
		}
	}
	return nil
}

func secretEncryptionContext(secretARN, versionID string) map[string]string {
	encCtx := map[string]string{}
	if secretARN != "" {
		encCtx["SecretARN"] = secretARN
	}
	if versionID != "" {
		encCtx["SecretVersionId"] = versionID
	}
	return encCtx
}

func secretKMSScope(nr *model.NormalizedRequest, e *SecretEntry) (account, region string) {
	if e != nil {
		account, region = e.AccountID, e.Region
	}
	if nr != nil {
		if account == "" {
			account = nr.AccountID
		}
		if region == "" {
			region = nr.Region
		}
	}
	return account, region
}

func mapSecretKMSAuthorizeError(err error, decrypt bool) error {
	code := "EncryptionFailure"
	verb := "encrypt"
	message := "Secrets Manager can't encrypt the protected secret text using the provided KMS key. Check that the KMS key is available, enabled, and not in an invalid state."
	if decrypt {
		code = "DecryptionFailure"
		verb = "decrypt"
		message = "Secrets Manager can't decrypt the protected secret text using the provided KMS key."
	}
	var pe *model.ProviderError
	if errors.As(err, &pe) {
		if pe.Code == "AccessDeniedException" {
			return pe
		}
		if pe.Message != "" {
			message += " " + pe.Message
		}
		if pe.Code != "" {
			message += " (" + pe.Code + ")"
		}
		return model.NewProviderError(code, message, 400)
	}
	return model.NewProviderError(code, fmt.Sprintf("Secrets Manager can't %s the protected secret text using the provided KMS key: %v", verb, err), 400)
}

func (p *SecretProvider) encrypt(ctx context.Context, nr *model.NormalizedRequest, kmsKeyID, secretARN, versionID string, pt []byte) ([]byte, error) {
	if p.kms == nil || kmsKeyID == "" {
		return pt, nil
	}
	encCtx := secretEncryptionContext(secretARN, versionID)
	account, region := secretKMSScope(nr, nil)
	if err := model.AuthorizeKMSCall(ctx, nr, model.KMSCall{
		Service:           "secretsmanager",
		Action:            "kms:GenerateDataKey",
		KeyID:             kmsKeyID,
		Region:            region,
		AccountID:         account,
		EncryptionContext: encCtx,
	}); err != nil {
		return nil, mapSecretKMSAuthorizeError(err, false)
	}
	return p.kms.Encrypt(ctx, kmsKeyID, pt, encCtx)
}

func mapSecretValueError(err error, verb string) error {
	var pe *model.ProviderError
	if errors.As(err, &pe) {
		return pe
	}
	return fmt.Errorf("sm: %s value: %w", verb, err)
}

func (p *SecretProvider) decrypt(ctx context.Context, nr *model.NormalizedRequest, e SecretEntry, v VersionEntry) ([]byte, error) {
	keyID := v.KMSKeyID
	if keyID == "" {
		keyID = e.KMSKeyID
	}
	return p.decryptWithKey(ctx, nr, e, keyID, v.VersionID, v.SecretBinary)
}

func (p *SecretProvider) decryptWithKey(ctx context.Context, nr *model.NormalizedRequest, e SecretEntry, keyID, versionID string, ct []byte) ([]byte, error) {
	if p.kms == nil || keyID == "" {
		return ct, nil
	}
	secretARN := secretEntryARN(e, nr)
	encCtx := secretEncryptionContext(secretARN, versionID)
	account, region := secretKMSScope(nr, &e)
	if err := model.AuthorizeKMSCall(ctx, nr, model.KMSCall{
		Service:           "secretsmanager",
		Action:            "kms:Decrypt",
		KeyID:             keyID,
		Region:            region,
		AccountID:         account,
		EncryptionContext: encCtx,
	}); err != nil {
		return nil, mapSecretKMSAuthorizeError(err, true)
	}
	pt, err := p.kms.Decrypt(ctx, keyID, ct, encCtx)
	if err != nil {
		// Backward compatibility for values encrypted with the legacy
		// name-only SecretARN encryption context. The fallback decrypt must be
		// authorized against the legacy context before it is attempted.
		legacyCtx := map[string]string{"SecretARN": e.Name}
		if authErr := model.AuthorizeKMSCall(ctx, nr, model.KMSCall{
			Service:           "secretsmanager",
			Action:            "kms:Decrypt",
			KeyID:             keyID,
			Region:            region,
			AccountID:         account,
			EncryptionContext: legacyCtx,
		}); authErr != nil {
			return nil, mapSecretKMSAuthorizeError(authErr, true)
		}
		if legacy, legacyErr := p.kms.Decrypt(ctx, keyID, ct, legacyCtx); legacyErr == nil {
			return legacy, nil
		}
		return nil, err
	}
	return pt, nil
}

func (p *SecretProvider) secretDetail(e SecretEntry, versions []VersionEntry, nr *model.NormalizedRequest) map[string]any {
	versionIDs := make(map[string][]string, len(versions))
	for _, v := range versions {
		versionIDs[v.VersionID] = v.Stages
	}
	tags := make([]map[string]string, 0, len(e.Tags))
	for k, v := range e.Tags {
		tags = append(tags, map[string]string{"Key": k, "Value": v})
	}
	// 3.7.3 — full DescribeSecret shape.
	d := map[string]any{
		"ARN":                secretEntryARN(e, nr),
		"Name":               e.Name,
		"Description":        e.Description,
		"KmsKeyId":           e.KMSKeyID,
		"Tags":               tags,
		"VersionIdsToStages": versionIDs,
		"CreatedDate":        e.CreatedAt.Unix(),
		"LastChangedDate":    e.UpdatedAt.Unix(),
		"RotationEnabled":    e.RotationEnabled,
		"RotationLambdaARN":  e.RotationLambdaARN,
		"ReplicationStatus":  []any{},
		"OwningService":      "",
	}
	if e.LastRotatedDate != nil {
		d["LastRotatedDate"] = e.LastRotatedDate.UnixMilli()
	}
	if e.LastAccessedDate != nil {
		d["LastAccessedDate"] = e.LastAccessedDate.UnixMilli()
	}
	if e.AutoRotateAfterDays > 0 {
		d["RotationRules"] = map[string]any{"AutomaticallyAfterDays": e.AutoRotateAfterDays}
	}
	if e.DeletedAt != nil {
		d["DeletedDate"] = e.DeletedAt.Unix()
	}
	return d
}

// secretSummary returns the subset of fields used by ListSecrets (same shape, no VersionIdsToStages).
func (p *SecretProvider) secretSummary(e SecretEntry, nr *model.NormalizedRequest) map[string]any {
	tags := make([]map[string]string, 0, len(e.Tags))
	for k, v := range e.Tags {
		tags = append(tags, map[string]string{"Key": k, "Value": v})
	}
	d := map[string]any{
		"ARN":               secretEntryARN(e, nr),
		"Name":              e.Name,
		"Description":       e.Description,
		"KmsKeyId":          e.KMSKeyID,
		"Tags":              tags,
		"CreatedDate":       e.CreatedAt.Unix(),
		"LastChangedDate":   e.UpdatedAt.Unix(),
		"RotationEnabled":   e.RotationEnabled,
		"RotationLambdaARN": e.RotationLambdaARN,
		"ReplicationStatus": []any{},
		"OwningService":     "",
	}
	if e.LastRotatedDate != nil {
		d["LastRotatedDate"] = e.LastRotatedDate.UnixMilli()
	}
	if e.LastAccessedDate != nil {
		d["LastAccessedDate"] = e.LastAccessedDate.UnixMilli()
	}
	if e.AutoRotateAfterDays > 0 {
		d["RotationRules"] = map[string]any{"AutomaticallyAfterDays": e.AutoRotateAfterDays}
	}
	if e.DeletedAt != nil {
		d["DeletedDate"] = e.DeletedAt.Unix()
	}
	return d
}

func newID() string {
	b := make([]byte, 16)
	io.ReadFull(rand.Reader, b)
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}

func extractTags(params map[string]any) map[string]string {
	raw, ok := params["Tags"]
	if !ok {
		return nil
	}
	out := make(map[string]string)
	switch v := raw.(type) {
	case []any:
		for _, item := range v {
			if m, ok := item.(map[string]any); ok {
				k, _ := m["Key"].(string)
				val, _ := m["Value"].(string)
				if k != "" {
					out[k] = val
				}
			}
		}
	case map[string]any:
		for k, val := range v {
			out[k] = fmt.Sprint(val)
		}
	}
	return out
}

// ─── P4.8: GetRandomPassword ──────────────────────────────────────────────────

func (p *SecretProvider) GetRandomPassword(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	passwordLength := 32
	if v, ok := nr.Params["PasswordLength"].(float64); ok {
		passwordLength = int(v)
	}
	if passwordLength < 1 || passwordLength > 4096 {
		return nil, model.NewProviderError("ValidationException",
			"PasswordLength must be between 1 and 4096", 400)
	}

	excludeChars, _ := nr.Params["ExcludeCharacters"].(string)
	excludeNumbers, _ := nr.Params["ExcludeNumbers"].(bool)
	excludePunctuation, _ := nr.Params["ExcludePunctuation"].(bool)
	excludeLowercase, _ := nr.Params["ExcludeLowercase"].(bool)
	excludeUppercase, _ := nr.Params["ExcludeUppercase"].(bool)
	includeSpace, _ := nr.Params["IncludeSpace"].(bool)
	requireEach, _ := nr.Params["RequireEachIncludedType"].(bool)

	const (
		lowercase   = "abcdefghijklmnopqrstuvwxyz"
		uppercase   = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
		digits      = "0123456789"
		punctuation = `!"#$%&'()*+,-./:;<=>?@[\]^_{|}~` + "`"
	)

	var pool string
	var categories []string
	if !excludeLowercase {
		pool += lowercase
		categories = append(categories, lowercase)
	}
	if !excludeUppercase {
		pool += uppercase
		categories = append(categories, uppercase)
	}
	if !excludeNumbers {
		pool += digits
		categories = append(categories, digits)
	}
	if !excludePunctuation {
		pool += punctuation
		categories = append(categories, punctuation)
	}
	if includeSpace {
		pool += " "
		categories = append(categories, " ")
	}

	if excludeChars != "" {
		var filtered string
		for _, c := range pool {
			if !strings.ContainsRune(excludeChars, c) {
				filtered += string(c)
			}
		}
		pool = filtered
	}

	if pool == "" {
		return nil, model.NewProviderError("ValidationException",
			"No characters available to generate password", 400)
	}

	password := make([]byte, passwordLength)
	for i := range password {
		b := make([]byte, 1)
		rand.Read(b)
		password[i] = pool[int(b[0])%len(pool)]
	}

	if requireEach && len(categories) > 0 && passwordLength >= len(categories) {
		for i, cat := range categories {
			if i >= passwordLength {
				break
			}
			var filteredCat string
			for _, c := range cat {
				if excludeChars == "" || !strings.ContainsRune(excludeChars, c) {
					filteredCat += string(c)
				}
			}
			if filteredCat != "" {
				b := make([]byte, 1)
				rand.Read(b)
				password[i] = filteredCat[int(b[0])%len(filteredCat)]
			}
		}
		for i := len(password) - 1; i > 0; i-- {
			b := make([]byte, 1)
			rand.Read(b)
			j := int(b[0]) % (i + 1)
			password[i], password[j] = password[j], password[i]
		}
	}

	return provider.OK(map[string]any{
		"RandomPassword": string(password),
	}), nil
}

// ─── P4.9: BatchGetSecretValue ────────────────────────────────────────────────

func (p *SecretProvider) BatchGetSecretValue(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	secretIDList := extractStringList(nr.Params, "SecretIdList")
	if len(secretIDList) > 20 {
		return nil, model.NewProviderError("ValidationException",
			"1 validation error detected: Value at 'secretIdList' failed to satisfy constraint: Member must have length less than or equal to 20", 400)
	}
	filters, hasFilters := parseSecretFilters(nr.Params["Filters"])
	if hasFilters && len(secretIDList) > 0 {
		return nil, model.NewProviderError("InvalidParameterException", "You cannot specify both SecretIdList and Filters.", 400)
	}
	if hasFilters && len(filters) == 0 && len(secretIDList) == 0 {
		return nil, model.NewProviderError("InvalidParameterException", "You must specify either SecretIdList or Filters.", 400)
	}
	if !hasFilters && len(secretIDList) == 0 {
		return nil, model.NewProviderError("InvalidParameterException", "You must specify either SecretIdList or Filters.", 400)
	}

	var secretValues []map[string]any
	var errs []map[string]any

	if hasFilters {
		entries, err := p.store.ListSecrets(ctx, nr.AccountID)
		if err != nil {
			return nil, fmt.Errorf("sm: list secrets: %w", err)
		}
		for _, e := range entries {
			if nr.Region != "" && e.Region != "" && e.Region != nr.Region {
				continue
			}
			if !matchesSecretFilters(e, filters) {
				continue
			}
			secretARN := secretEntryARN(e, nr)
			if nr != nil && nr.AuthorizeResource != nil {
				if allowed, msg := nr.AuthorizeResource(ctx, "secretsmanager:GetSecretValue", secretARN); !allowed {
					errs = append(errs, map[string]any{
						"SecretId":  secretARN,
						"ErrorCode": "AccessDeniedException",
						"Message":   msg,
					})
					continue
				}
			}
			fakeNR := &model.NormalizedRequest{
				Params:       map[string]any{"SecretId": secretARN},
				ResourceID:   nr.ResourceID,
				Region:       e.Region,
				AccountID:    e.AccountID,
				Clock:        nr.Clock,
				AuthorizeKMS: nr.AuthorizeKMS,
			}
			resp, err := p.GetSecretValue(ctx, fakeNR)
			if err != nil {
				errs = appendSecretBatchError(errs, secretARN, err)
				continue
			}
			secretValues = append(secretValues, resp.Data)
		}
	} else {
		for _, secretID := range secretIDList {
			fakeNR := &model.NormalizedRequest{
				Params:       map[string]any{"SecretId": secretID},
				ResourceID:   nr.ResourceID,
				Region:       nr.Region,
				AccountID:    nr.AccountID,
				Clock:        nr.Clock,
				AuthorizeKMS: nr.AuthorizeKMS,
			}
			var secretARN string
			if e, err := p.resolveSecret(ctx, fakeNR); err == nil {
				secretARN = secretEntryARN(e, nr)
			} else {
				secretARN = fallbackSecretARN(nr, secretID)
			}
			if nr != nil && nr.AuthorizeResource != nil {
				if allowed, msg := nr.AuthorizeResource(ctx, "secretsmanager:GetSecretValue", secretARN); !allowed {
					errs = append(errs, map[string]any{
						"SecretId":  secretID,
						"ErrorCode": "AccessDeniedException",
						"Message":   msg,
					})
					continue
				}
			}
			resp, err := p.GetSecretValue(ctx, fakeNR)
			if err != nil {
				errs = appendSecretBatchError(errs, secretID, err)
				continue
			}
			secretValues = append(secretValues, resp.Data)
		}
	}

	if secretValues == nil {
		secretValues = []map[string]any{}
	}
	if errs == nil {
		errs = []map[string]any{}
	}
	data := map[string]any{
		"SecretValues": secretValues,
		"Errors":       errs,
	}
	if err := secretFilterReturnedOnlyFields(ctx, nr, "secretsmanager", "BatchGetSecretValue", data, nil, ""); err != nil {
		slog.Error("secretsmanager: returnedOnlyIf response field gate failed",
			"operation", "BatchGetSecretValue",
			"err", err,
		)
		return nil, model.NewProviderError("InternalServiceError", "Internal Service Error", 500)
	}
	return provider.OK(data), nil
}

// indirected for fail-closed provider tests.
var secretFilterReturnedOnlyFields = authz.FilterReturnedOnlyFields

func appendSecretBatchError(errs []map[string]any, secretID string, err error) []map[string]any {
	var pe *model.ProviderError
	if errors.As(err, &pe) {
		return append(errs, map[string]any{
			"SecretId":  secretID,
			"ErrorCode": pe.Code,
			"Message":   pe.Message,
		})
	}
	return append(errs, map[string]any{
		"SecretId":  secretID,
		"ErrorCode": "InternalServiceError",
		"Message":   err.Error(),
	})
}

func secretEntryARN(e SecretEntry, nr *model.NormalizedRequest) string {
	return secretARNWithScope(e.arnName(), e.Region, e.AccountID, nr)
}

func secretARNWithScope(arnName, entryRegion, entryAccount string, nr *model.NormalizedRequest) string {
	var region, account, partition string
	region, account = entryRegion, entryAccount
	if nr != nil && nr.ResourceID != nil &&
		(entryAccount == "" || entryAccount == nr.AccountID) &&
		(entryRegion == "" || nr.Region == "" || entryRegion == nr.Region) {
		if parsed, err := awsarn.Parse(nr.ResourceID(model.RTSecretsManagerSecret, arnName)); err == nil && strings.EqualFold(parsed.Service, "secretsmanager") {
			if region == "" {
				region = parsed.Region
			}
			if account == "" {
				account = parsed.AccountID
			}
			if parsed.Partition != "" && parsed.Partition != "aws" {
				partition = parsed.Partition
			}
		}
	}
	if nr != nil {
		if region == "" {
			region = strings.TrimSpace(nr.Region)
		}
		if account == "" {
			account = strings.TrimSpace(nr.AccountID)
		}
		if p := strings.TrimSpace(nr.GetMeta("aws_partition")); p != "" {
			partition = p
		}
	}
	if partition == "" {
		partition = awsarn.PartitionForRegion(region)
	}
	return fmt.Sprintf("arn:%s:secretsmanager:%s:%s:secret:%s", partition, region, account, arnName)
}

func fallbackSecretARN(nr *model.NormalizedRequest, secretID string) string {
	if strings.HasPrefix(secretID, "arn:") {
		return secretID
	}
	return secretARNWithScope(secretID+"-??????", "", "", nr)
}

type secretFilter struct {
	Key    string
	Values []string
}

func parseSecretFilters(raw any) ([]secretFilter, bool) {
	if raw == nil {
		return nil, false
	}
	list, ok := raw.([]any)
	if !ok {
		return nil, true
	}
	filters := make([]secretFilter, 0, len(list))
	for _, item := range list {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		key, _ := m["Key"].(string)
		f := secretFilter{Key: strings.ToLower(key)}
		if vals, ok := m["Values"].([]any); ok {
			for _, v := range vals {
				f.Values = append(f.Values, fmt.Sprint(v))
			}
		} else if vals, ok := m["Values"].([]string); ok {
			f.Values = append(f.Values, vals...)
		}
		filters = append(filters, f)
	}
	return filters, true
}

func matchesSecretFilters(e SecretEntry, filters []secretFilter) bool {
	for _, f := range filters {
		if len(f.Values) == 0 {
			continue
		}
		matched := false
		for _, want := range f.Values {
			wantLower := strings.ToLower(want)
			switch f.Key {
			case "name", "all":
				if strings.Contains(strings.ToLower(e.Name), wantLower) {
					matched = true
				}
			case "description":
				if strings.Contains(strings.ToLower(e.Description), wantLower) {
					matched = true
				}
			case "tag-key":
				for k := range e.Tags {
					if strings.EqualFold(k, want) {
						matched = true
					}
				}
			case "tag-value":
				for _, v := range e.Tags {
					if strings.Contains(strings.ToLower(v), wantLower) {
						matched = true
					}
				}
			default:
				if strings.Contains(strings.ToLower(e.Name), wantLower) {
					matched = true
				}
			}
			if matched {
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

func (p *SecretProvider) ValidateResourcePolicy(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	policy, _ := nr.Params["ResourcePolicy"].(string)
	if policy == "" {
		return nil, model.NewProviderError("ValidationException", "ResourcePolicy is required", 400)
	}

	var errs []map[string]string

	var doc map[string]any
	if err := json.Unmarshal([]byte(policy), &doc); err != nil {
		errs = append(errs, map[string]string{"CheckName": "JSONSyntax", "ErrorMessage": "Invalid JSON: " + err.Error()})
		return provider.OK(map[string]any{
			"PolicyValidationPassed": false,
			"ValidationErrors":       errs,
		}), nil
	}

	// Validate Version
	if v, ok := doc["Version"].(string); ok {
		if v != "2012-10-17" && v != "2008-10-17" {
			errs = append(errs, map[string]string{
				"CheckName":    "PolicyVersion",
				"ErrorMessage": "Unrecognized policy version: " + v,
			})
		}
	}

	// Validate Statement
	stmts, ok := doc["Statement"]
	if !ok {
		errs = append(errs, map[string]string{"CheckName": "StatementPresent", "ErrorMessage": "Policy must contain Statement"})
	} else {
		stmtList, ok := stmts.([]any)
		if !ok {
			errs = append(errs, map[string]string{"CheckName": "StatementType", "ErrorMessage": "Statement must be an array"})
		} else {
			for i, s := range stmtList {
				sm, ok := s.(map[string]any)
				if !ok {
					errs = append(errs, map[string]string{"CheckName": "StatementFormat", "ErrorMessage": fmt.Sprintf("Statement[%d] must be an object", i)})
					continue
				}
				if _, hasEffect := sm["Effect"]; !hasEffect {
					errs = append(errs, map[string]string{"CheckName": "StatementEffect", "ErrorMessage": fmt.Sprintf("Statement[%d] must have Effect field", i)})
				}
			}
		}
	}

	return provider.OK(map[string]any{
		"PolicyValidationPassed": len(errs) == 0,
		"ValidationErrors":       errs,
	}), nil
}

func extractStringList(params map[string]any, key string) []string {
	raw, ok := params[key]
	if !ok {
		return nil
	}
	arr, ok := raw.([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(arr))
	for _, v := range arr {
		out = append(out, fmt.Sprint(v))
	}
	return out
}
