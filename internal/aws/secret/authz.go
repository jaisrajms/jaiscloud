package secret

import (
	"context"
	"fmt"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/model"
)

// ResolveSecretARN resolves a SecretId (name, partial ARN or full ARN) to the
// stored secret's full ARN. It implements authz.SecretARNResolver.
func (p *SecretProvider) ResolveSecretARN(ctx context.Context, accountID, region, secretID string) (string, error) {
	if p == nil || p.store == nil {
		return "", fmt.Errorf("secret store unavailable")
	}
	e, err := p.resolveSecret(ctx, &model.NormalizedRequest{
		AccountID: accountID,
		Region:    region,
		Params:    map[string]any{"SecretId": secretID},
	})
	if err != nil {
		return "", err
	}
	name := e.Name
	if e.RandomSuffix != "" {
		name = name + "-" + e.RandomSuffix
	}
	arnRegion, arnAccount := region, accountID
	if e.Region != "" {
		arnRegion = e.Region
	}
	if e.AccountID != "" {
		arnAccount = e.AccountID
	}
	partition := awsarn.PartitionForRegion(arnRegion)
	return fmt.Sprintf("arn:%s:secretsmanager:%s:%s:secret:%s", partition, arnRegion, arnAccount, name), nil
}
