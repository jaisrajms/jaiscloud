package key

import (
	"context"
	"fmt"
	"strings"
)

// ResolveKeyARN resolves a KMS key ID, key ARN, alias name or alias ARN to
// the underlying key ARN. It implements authz.KMSKeyResolver.
func (p *KeyProvider) ResolveKeyARN(ctx context.Context, accountID, region, keyID string) (string, error) {
	if p == nil || p.store == nil {
		return "", fmt.Errorf("kms key store unavailable")
	}
	partition := kmsPartitionFromRef(keyID)
	id, err := p.resolveKeyIDStr(ctx, accountID, region, keyID)
	if err != nil {
		return "", err
	}
	if _, err := p.store.GetKey(ctx, id); err != nil {
		return "", err
	}
	return fmt.Sprintf("arn:%s:kms:%s:%s:key/%s", partition, region, accountID, id), nil
}

func kmsPartitionFromRef(ref string) string {
	parts := strings.SplitN(strings.TrimSpace(ref), ":", 6)
	if len(parts) == 6 && parts[0] == "arn" && parts[1] != "" {
		return parts[1]
	}
	return "aws"
}
