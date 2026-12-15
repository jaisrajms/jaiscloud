package table

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

func dynamoTableNameFromARN(resourceARN string) string {
	if strings.Contains(resourceARN, ":table/") || strings.Contains(resourceARN, "/table/") {
		return tableNameFromStreamArn(resourceARN)
	}
	return arnToTableName(resourceARN)
}

func policyRevision(policy string) string {
	sum := sha256.Sum256([]byte(policy))
	return hex.EncodeToString(sum[:8])
}

// parseTableResourceARN parses a DynamoDB table ARN into its owning
// account, region and table name. Resource policy calls are scoped to the
// table ARN, not the caller's ambient account/region.
func parseTableResourceARN(resourceARN string) (account, region, name string, err error) {
	parsed, perr := awsarn.Parse(resourceARN)
	if perr != nil || !strings.EqualFold(parsed.Service, "dynamodb") {
		return "", "", "", model.NewProviderError("ValidationException", "ResourceArn must reference a DynamoDB table", 400)
	}
	name = dynamoTableNameFromARN(resourceARN)
	if name == "" || strings.Contains(name, "/") {
		return "", "", "", model.NewProviderError("ValidationException", "ResourceArn must reference a DynamoDB table", 400)
	}
	return parsed.AccountID, parsed.Region, name, nil
}

func (p *TableProvider) PutResourcePolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	resourceARN := strParam(nr.Params, "ResourceArn")
	if resourceARN == "" {
		return nil, model.NewProviderError("ValidationException", "ResourceArn is required", 400)
	}
	policy := strParam(nr.Params, "Policy")
	if policy == "" {
		policy = strParam(nr.Params, "PolicyDocument")
	}
	if policy == "" {
		return nil, model.NewProviderError("ValidationException", "Policy is required", 400)
	}
	account, region, name, err := parseTableResourceARN(resourceARN)
	if err != nil {
		return nil, err
	}
	ts, err := p.loadTable(ctx, account, region, name)
	if err != nil {
		return nil, provider.StoreNotFoundError(err, "ResourceNotFoundException", "Table not found")
	}
	ts.ResourcePolicy = policy
	ts.ResourcePolicyRevision = policyRevision(policy)
	if err := p.saveTable(ctx, account, region, ts); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{
		"RevisionId":  ts.ResourcePolicyRevision,
		"ResourceArn": resourceARN,
	}), nil
}

func (p *TableProvider) GetResourcePolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	resourceARN := strParam(nr.Params, "ResourceArn")
	if resourceARN == "" {
		return nil, model.NewProviderError("ValidationException", "ResourceArn is required", 400)
	}
	account, region, name, err := parseTableResourceARN(resourceARN)
	if err != nil {
		return nil, err
	}
	ts, err := p.loadTable(ctx, account, region, name)
	if err != nil {
		return nil, provider.StoreNotFoundError(err, "ResourceNotFoundException", "Table not found")
	}
	return provider.OK(map[string]any{
		"Policy":      ts.ResourcePolicy,
		"RevisionId":  ts.ResourcePolicyRevision,
		"ResourceArn": resourceARN,
	}), nil
}

func (p *TableProvider) DeleteResourcePolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	resourceARN := strParam(nr.Params, "ResourceArn")
	if resourceARN == "" {
		return nil, model.NewProviderError("ValidationException", "ResourceArn is required", 400)
	}
	account, region, name, err := parseTableResourceARN(resourceARN)
	if err != nil {
		return nil, err
	}
	ts, err := p.loadTable(ctx, account, region, name)
	if err != nil {
		return nil, provider.StoreNotFoundError(err, "ResourceNotFoundException", "Table not found")
	}
	ts.ResourcePolicy = ""
	ts.ResourcePolicyRevision = ""
	if err := p.saveTable(ctx, account, region, ts); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{
		"RevisionId":  "",
		"ResourceArn": resourceARN,
	}), nil
}

// ResourcePolicyDocument implements authz.ResourcePolicyLookup for DynamoDB
// tables (and the streams/indexes attached to them).
func (p *TableProvider) ResourcePolicyDocument(ctx context.Context, resourceARN string) (string, error) {
	if p == nil || !strings.HasPrefix(resourceARN, "arn:") {
		return "", nil
	}
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || !strings.EqualFold(parsed.Service, "dynamodb") {
		return "", nil
	}
	name := dynamoTableNameFromARN(resourceARN)
	ts, err := p.loadTable(ctx, parsed.AccountID, parsed.Region, name)
	if errors.Is(err, store.ErrNotFound) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return ts.ResourcePolicy, nil
}

// ResourceTagsForARN implements authz.ResourceTagLookup for DynamoDB tables.
func (p *TableProvider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	if p == nil || !strings.HasPrefix(resourceARN, "arn:") {
		return nil, nil
	}
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || !strings.EqualFold(parsed.Service, "dynamodb") {
		return nil, nil
	}
	name := dynamoTableNameFromARN(resourceARN)
	ts, err := p.loadTable(ctx, parsed.AccountID, parsed.Region, name)
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(ts.Tags))
	for k, v := range ts.Tags {
		out[k] = v
	}
	return out, nil
}
