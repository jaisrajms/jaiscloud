package key

import (
	"context"
	"errors"
	"fmt"
	"strings"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/authz"
	"jaiscloud/internal/model"
)

// KMSKeyInfo resolves a key reference (key ID, ARN, or alias) to the key's
// ARN, key policy, and lifecycle state for service-forwarded authorization
// checks such as S3 SSE-KMS. Missing keys return Exists=false without an error
// so callers can produce the service-specific not-found response.
func (p *KeyProvider) KMSKeyInfo(ctx context.Context, accountID, region, keyRef string) (authz.KMSKeyInfo, error) {
	if p == nil || p.store == nil {
		return authz.KMSKeyInfo{}, fmt.Errorf("kms key store unavailable")
	}
	effectiveAccount, effectiveRegion := accountID, region
	keyRef = strings.TrimSpace(keyRef)
	if strings.HasPrefix(keyRef, "arn:") {
		parts := strings.SplitN(keyRef, ":", 6)
		if len(parts) == 6 {
			if parts[3] != "" {
				effectiveRegion = parts[3]
			}
			if parts[4] != "" {
				effectiveAccount = parts[4]
			}
		}
	}
	if effectiveRegion == "" {
		effectiveRegion = region
	}
	id, err := p.resolveKeyIDStr(ctx, effectiveAccount, effectiveRegion, keyRef)
	if err != nil {
		var pe *model.ProviderError
		if errors.As(err, &pe) && pe.Code == "NotFoundException" {
			return authz.KMSKeyInfo{Exists: false}, nil
		}
		return authz.KMSKeyInfo{}, err
	}
	e, err := p.store.GetKey(ctx, id)
	if err != nil {
		if errors.Is(err, ErrKeyNotFound) {
			return authz.KMSKeyInfo{Exists: false}, nil
		}
		return authz.KMSKeyInfo{}, err
	}
	if effectiveAccount != "" && e.AccountID != "" && e.AccountID != effectiveAccount {
		return authz.KMSKeyInfo{Exists: false}, nil
	}
	if effectiveRegion != "" && e.Region != "" && e.Region != effectiveRegion {
		return authz.KMSKeyInfo{Exists: false}, nil
	}
	keyAccount, keyRegion := e.AccountID, e.Region
	if keyAccount == "" {
		keyAccount = effectiveAccount
	}
	if keyRegion == "" {
		keyRegion = effectiveRegion
	}
	keyARN := awsarn.ResourceID(keyRegion, keyAccount)(model.RTKMSKey, e.KeyID)
	return authz.KMSKeyInfo{
		ARN:             keyARN,
		Policy:          e.Policy,
		Enabled:         e.Enabled,
		PendingDeletion: e.PendingDeletion,
		Exists:          true,
		KeyUsage:        e.KeyUsage,
		KeySpec:         e.KeySpec,
	}, nil
}
