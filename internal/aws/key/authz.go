package key

import (
	"context"
	"fmt"
)

// ResolveKeyARN resolves a KMS key ID, key ARN, alias name or alias ARN to
// the underlying key ARN. It implements authz.KMSKeyResolver.
func (p *KeyProvider) ResolveKeyARN(ctx context.Context, accountID, region, keyID string) (string, error) {
	if p == nil || p.store == nil {
		return "", fmt.Errorf("kms key store unavailable")
	}
	p.ensureManagedKeysForRequest(ctx, accountID, region)
	id, err := p.resolveKeyIDStr(ctx, accountID, region, keyID)
	if err != nil {
		return "", err
	}
	if _, err := p.store.GetKey(ctx, id); err != nil {
		return "", err
	}
	return fmt.Sprintf("arn:aws:kms:%s:%s:key/%s", region, accountID, id), nil
}
