package lambda

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

const resTypeProvisioned = "lambda_provisioned"

type provisionedEntry struct {
	FunctionName                             string `json:"FunctionName"`
	FunctionArn                              string `json:"FunctionArn"`
	Qualifier                                string `json:"Qualifier"`
	RequestedProvisionedConcurrentExecutions int    `json:"RequestedProvisionedConcurrentExecutions"`
	AllocatedProvisionedConcurrentExecutions int    `json:"AllocatedProvisionedConcurrentExecutions"`
	AvailableProvisionedConcurrentExecutions int    `json:"AvailableProvisionedConcurrentExecutions"`
	StatusReason                             string `json:"StatusReason"`
	Status                                   string `json:"Status"`
	LastModified                             string `json:"LastModified"`
}

// provisionedTarget validates the function and qualifier a provisioned
// concurrency request names. $LATEST is not a valid qualifier, and the alias or
// version must resolve against the function.
func (p *FunctionProvider) provisionedTarget(ctx context.Context, nr *model.NormalizedRequest) (functionConfig, string, string, error) {
	name := extractFunctionName(strParam(nr.Params, "_function_name"))
	if name == "" {
		name = extractFunctionName(strParam(nr.Params, "FunctionName"))
	}
	qualifier := strParam(nr.Params, "Qualifier")
	if qualifier == "" {
		return functionConfig{}, "", "", model.NewProviderError(
			"InvalidParameterValueException", "Qualifier is required", 400)
	}
	if qualifier == "$LATEST" {
		return functionConfig{}, "", "", model.NewProviderError(
			"InvalidParameterValueException",
			"Provisioned concurrency is not supported for the $LATEST version", 400)
	}
	cfg, resolvedVersion, err := p.resolveConfig(ctx, nr.AccountID, nr.Region, name, qualifier)
	if err != nil {
		return functionConfig{}, "", "", model.NewProviderError(
			"ResourceNotFoundException", "Function not found: "+name, 404)
	}
	if resolvedVersion == "$LATEST" {
		return functionConfig{}, "", "", model.NewProviderError(
			"InvalidParameterValueException",
			"Provisioned concurrency is not supported for the $LATEST version", 400)
	}
	return cfg, name, qualifier, nil
}

func provisionedKey(name, qualifier string) string {
	return fmt.Sprintf("%s:%s", name, qualifier)
}

func (p *FunctionProvider) PutProvisionedConcurrencyConfig(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	cfg, funcName, qualifier, err := p.provisionedTarget(ctx, nr)
	if err != nil {
		return nil, err
	}
	var requested int
	switch v := nr.Params["ProvisionedConcurrentExecutions"].(type) {
	case float64:
		requested = int(v)
	case int:
		requested = v
	case json.Number:
		if n, convErr := v.Int64(); convErr == nil {
			requested = int(n)
		}
	}
	if requested < 1 {
		return nil, model.NewProviderError("InvalidParameterValueException",
			"ProvisionedConcurrentExecutions must be greater than 0", 400)
	}
	pe := provisionedEntry{
		FunctionName:                             funcName,
		FunctionArn:                              cfg.FunctionArn,
		Qualifier:                                qualifier,
		RequestedProvisionedConcurrentExecutions: requested,
		AllocatedProvisionedConcurrentExecutions: requested,
		AvailableProvisionedConcurrentExecutions: requested,
		Status:                                   "READY",
		LastModified:                             clock.Now().Format(time.RFC3339),
	}
	data, _ := json.Marshal(pe)
	entry := store.ResourceEntry{Type: resTypeProvisioned, ID: provisionedKey(funcName, qualifier), Data: data}
	if err := p.resources.Upsert(ctx, nr.AccountID, nr.Region, entry); err != nil {
		return nil, err
	}
	return &model.ProviderResponse{HTTPStatus: 202, Data: provisionedToWire(pe)}, nil
}

func (p *FunctionProvider) GetProvisionedConcurrencyConfig(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	_, funcName, qualifier, err := p.provisionedTarget(ctx, nr)
	if err != nil {
		return nil, err
	}
	key := provisionedKey(funcName, qualifier)
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, resTypeProvisioned, key)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, model.NewProviderError("ProvisionedConcurrencyConfigNotFoundException",
				"No provisioned concurrency config for "+key, 404)
		}
		return nil, err
	}
	var pe provisionedEntry
	if err := json.Unmarshal(e.Data, &pe); err != nil {
		return nil, err
	}
	return provider.OK(provisionedToWire(pe)), nil
}

func (p *FunctionProvider) DeleteProvisionedConcurrencyConfig(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	_, funcName, qualifier, err := p.provisionedTarget(ctx, nr)
	if err != nil {
		return nil, err
	}
	key := provisionedKey(funcName, qualifier)
	if _, err := p.resources.Get(ctx, nr.AccountID, nr.Region, resTypeProvisioned, key); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, model.NewProviderError("ProvisionedConcurrencyConfigNotFoundException",
				"No provisioned concurrency config for "+key, 404)
		}
		return nil, err
	}
	if err := p.resources.Delete(ctx, nr.AccountID, nr.Region, resTypeProvisioned, key); err != nil && !errors.Is(err, store.ErrNotFound) {
		return nil, err
	}
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

func (p *FunctionProvider) ListProvisionedConcurrencyConfigs(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	funcName := extractFunctionName(strParam(nr.Params, "_function_name"))
	if funcName == "" {
		funcName = extractFunctionName(strParam(nr.Params, "FunctionName"))
	}
	cfg, err := p.loadConfig(ctx, nr.AccountID, nr.Region, funcName)
	if err != nil {
		return nil, model.NewProviderError("ResourceNotFoundException", "Function not found: "+funcName, 404)
	}
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, resTypeProvisioned, funcName+":")
	if err != nil {
		return nil, err
	}
	items := make([]map[string]any, 0, len(entries))
	for _, e := range entries {
		var pe provisionedEntry
		if json.Unmarshal(e.Data, &pe) == nil {
			if pe.FunctionArn == "" {
				pe.FunctionArn = cfg.FunctionArn
			}
			items = append(items, provisionedToWire(pe))
		}
	}
	return provider.OK(map[string]any{"ProvisionedConcurrencyConfigs": items}), nil
}

func provisionedToWire(pe provisionedEntry) map[string]any {
	m := map[string]any{
		"RequestedProvisionedConcurrentExecutions": pe.RequestedProvisionedConcurrentExecutions,
		"AllocatedProvisionedConcurrentExecutions": pe.AllocatedProvisionedConcurrentExecutions,
		"AvailableProvisionedConcurrentExecutions": pe.AvailableProvisionedConcurrentExecutions,
		"Status":       pe.Status,
		"StatusReason": pe.StatusReason,
		"LastModified": pe.LastModified,
	}
	if pe.FunctionArn != "" {
		m["FunctionArn"] = pe.FunctionArn
	}
	return m
}
