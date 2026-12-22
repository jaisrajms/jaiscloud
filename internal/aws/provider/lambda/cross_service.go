package lambda

import (
	"context"
	"errors"
	"fmt"
	"strings"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
)

// InvokeResult holds the result of an internal Lambda invocation.
type InvokeResult struct {
	StatusCode    int
	FunctionError string
	Payload       []byte
}

// InternalInvoker is the interface used by other providers to invoke Lambda functions.
type InternalInvoker interface {
	InternalInvoke(ctx context.Context, funcARNorName string, payload []byte, invocationType string) (*InvokeResult, error)
}

// RawInvoker is the interface used by providers that need fire-and-forget Lambda invocation.
type RawInvoker interface {
	InternalInvokeRaw(ctx context.Context, funcARNorName string, payload []byte) error
}

// RawSyncInvoker is the interface used by providers that need a Lambda
// invocation to finish (RequestResponse) before they continue.
type RawSyncInvoker interface {
	InternalInvokeRawSync(ctx context.Context, funcARNorName string, payload []byte) error
}

// functionReference is a parsed Lambda target reference: bare name, partial ARN,
// or full ARN, optionally carrying an alias/version qualifier.
type functionReference struct {
	Name      string
	Qualifier string
	Account   string
	Region    string
}

// parseFunctionReference splits a Lambda function reference into its bare name,
// qualifier and (for full ARNs) account/region scope.
func parseFunctionReference(ref string) functionReference {
	name, qualifier := splitFunctionReference(ref)
	fref := functionReference{Name: name, Qualifier: qualifier}
	if parsed, err := awsarn.Parse(ref); err == nil {
		fref.Account = parsed.AccountID
		fref.Region = parsed.Region
	}
	return fref
}

// resolveScopeFromFunctionARN fills missing account/region values from a Lambda
// function ARN when available.
func resolveScopeFromFunctionARN(arnStr, account, region string) (string, string) {
	if account != "" && region != "" {
		return account, region
	}
	if parsed, err := awsarn.Parse(arnStr); err == nil {
		if account == "" {
			account = parsed.AccountID
		}
		if region == "" {
			region = parsed.Region
		}
	}
	return account, region
}

// resolveInvocationTarget resolves any supported function reference to its
// configuration, effective version and owning scope.
func (p *FunctionProvider) resolveInvocationTarget(ctx context.Context, ref string) (functionConfig, string, string, string, error) {
	fref := parseFunctionReference(ref)
	cfg, version, err := p.resolveConfig(ctx, fref.Account, fref.Region, fref.Name, fref.Qualifier)
	if err != nil {
		return functionConfig{}, "", "", "", err
	}
	account, region := resolveScopeFromFunctionARN(cfg.FunctionArn, fref.Account, fref.Region)
	return cfg, version, account, region, nil
}

// InternalInvoke invokes a Lambda function synchronously or asynchronously.
// invocationType is "RequestResponse" or "Event".
// When funcARNorName is a full ARN, the account and region are extracted so the
// invocation routes to the correct per-account store (cross-account dispatch fix §11.1.5).
func (p *FunctionProvider) InternalInvoke(ctx context.Context, funcARNorName string, payload []byte, invocationType string) (*InvokeResult, error) {
	fref := parseFunctionReference(funcARNorName)
	cfg, version, err := p.resolveConfig(ctx, fref.Account, fref.Region, fref.Name, fref.Qualifier)
	if err != nil {
		return nil, fmt.Errorf("lambda: function %q not found: %w", fref.Name, err)
	}
	account, region := resolveScopeFromFunctionARN(cfg.FunctionArn, fref.Account, fref.Region)
	if invocationType == "Event" {
		if err := p.enqueueAsyncInvocation(ctx, cfg, fref.Name, fref.Qualifier, account, region, payload); err != nil {
			return nil, err
		}
		return &InvokeResult{StatusCode: 202}, nil
	}
	result, err := p.invokeConfig(ctx, cfg, version, account, region, payload)
	if err != nil {
		return nil, err
	}
	return result, nil
}

// enqueueAsyncInvocation queues an async invocation preserving the target
// qualifier so the worker resolves the same version/alias as a direct invoke.
func (p *FunctionProvider) enqueueAsyncInvocation(ctx context.Context, cfg functionConfig, name, qualifier, account, region string, payload []byte) error {
	maxAttempts := defaultMaxAttempts
	var dlqARN string
	var successARN string
	var maxAge int64

	account, region = resolveScopeFromFunctionARN(cfg.FunctionArn, account, region)
	keys := make([]string, 0, 2)
	if qualifier != "" && qualifier != "$LATEST" {
		keys = append(keys, eiKey(name, qualifier))
	}
	keys = append(keys, eiKey(name, ""))
	for _, k := range keys {
		eiEntry, eiErr := p.resources.Get(ctx, account, region, resTypeEventInvoke, k)
		if eiErr != nil {
			continue
		}
		var eiCfg eventInvokeConfig
		if jsonErr := eiCfg.unmarshal(eiEntry.Data); jsonErr != nil {
			continue
		}
		if eiCfg.MaximumRetryAttempts > 0 {
			maxAttempts = eiCfg.MaximumRetryAttempts
		}
		maxAge = int64(eiCfg.MaximumEventAgeInSeconds)
		if dc, ok := eiCfg.DestinationConfig["OnFailure"].(map[string]any); ok {
			dlqARN, _ = dc["Destination"].(string)
		}
		if dc, ok := eiCfg.DestinationConfig["OnSuccess"].(map[string]any); ok {
			successARN, _ = dc["Destination"].(string)
		}
		break
	}

	if err := p.asyncQueue.enqueueContext(ctx, asyncInvokeJob{
		funcARN:       qualifiedFunctionARN(cfg, name, qualifier, account, region),
		payload:       payload,
		maxAttempts:   maxAttempts,
		dlqARN:        dlqARN,
		createdAt:     clock.Now(),
		maxAgeSeconds: maxAge,
		successARN:    successARN,
	}); err != nil {
		// Fail closed: the async invocation was not durably scheduled as a
		// virtual timer, so the caller must not receive a 202 accepted response.
		return model.NewProviderError("ServiceException", "failed to enqueue async invocation: "+err.Error(), 503)
	}
	return nil
}

func stripFunctionARNQualifier(arnStr string) string {
	parsed, err := awsarn.Parse(arnStr)
	if err != nil || !strings.HasPrefix(parsed.Resource, "function:") {
		return arnStr
	}
	rest := strings.TrimPrefix(parsed.Resource, "function:")
	if i := strings.Index(rest, ":"); i >= 0 {
		rest = rest[:i]
	}
	return fmt.Sprintf("arn:%s:%s:%s:%s:function:%s", parsed.Partition, parsed.Service, parsed.Region, parsed.AccountID, rest)
}

func qualifiedFunctionARN(cfg functionConfig, name, qualifier, account, region string) string {
	base := cfg.FunctionArn
	if base == "" {
		base = awsarn.ResourceID(region, account)(model.RTLambdaFunction, name)
	}
	base = stripFunctionARNQualifier(base)
	if qualifier == "" || qualifier == "$LATEST" {
		return base
	}
	return base + ":" + qualifier
}

// functionRegistrySize reports the number of stored Lambda functions for
// failure diagnostics; -1 means the count could not be read.
func (p *FunctionProvider) functionRegistrySize(ctx context.Context) int {
	entries, err := p.resources.List(ctx, "", "", resTypeFunction, "")
	if err != nil {
		return -1
	}
	return len(entries)
}

// InternalGetFunction retrieves function configuration by name or ARN.
func (p *FunctionProvider) InternalGetFunction(ctx context.Context, nameOrARN string) (*functionConfig, error) {
	fref := parseFunctionReference(nameOrARN)
	cfg, _, err := p.resolveConfig(ctx, fref.Account, fref.Region, fref.Name, fref.Qualifier)
	if err != nil {
		return nil, fmt.Errorf("lambda: function %q not found: %w", fref.Name, err)
	}
	return &cfg, nil
}

// nameAccountRegionFromARN extracts (functionName, account, region) from a Lambda
// ARN or bare function name. For bare names, account and region are "".
func nameAccountRegionFromARN(nameOrARN string) (name, account, region string) {
	fref := parseFunctionReference(nameOrARN)
	return fref.Name, fref.Account, fref.Region
}

// InternalInvokeRaw invokes a Lambda function asynchronously (fire-and-forget).
// Returns immediately after submitting the invocation.
func (p *FunctionProvider) InternalInvokeRaw(ctx context.Context, funcARNorName string, payload []byte) error {
	_, err := p.InternalInvoke(ctx, funcARNorName, payload, "Event")
	return err
}

// InternalInvokeRawSync invokes a Lambda function synchronously
// (RequestResponse) and waits for the handler to finish. A function error is
// returned as an error.
func (p *FunctionProvider) InternalInvokeRawSync(ctx context.Context, funcARNorName string, payload []byte) error {
	res, err := p.InternalInvoke(ctx, funcARNorName, payload, "RequestResponse")
	if err != nil {
		return err
	}
	if res != nil && res.FunctionError != "" {
		return errors.New(res.FunctionError)
	}
	return nil
}

// invokeConfig executes the given functionConfig with the provided payload and returns an InvokeResult.
func (p *FunctionProvider) invokeConfig(ctx context.Context, cfg functionConfig, resolvedVersion, accountID, region string, payload []byte) (*InvokeResult, error) {
	result, err := p.invokeResolved(ctx, cfg, resolvedVersion, accountID, region, payload, "")
	if err != nil {
		return &InvokeResult{StatusCode: 200, FunctionError: err.Error()}, nil
	}
	return &InvokeResult{StatusCode: 200, Payload: result.Payload}, nil
}

// invokeFunctionInternal serves Function.InvokeFunction for an internal origin
// (SNS, the event-source poller, CloudWatch, EventBridge targets, S3
// notifications, secret rotation, ...). The params use the same keys as the
// wire request: _function_name (name or ARN), _payload ([]byte) and
// _invocation_type ("RequestResponse" or "Event").
func (p *FunctionProvider) invokeFunctionInternal(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name, _ := nr.Params["_function_name"].(string)
	payload, _ := nr.Params["_payload"].([]byte)
	invType, _ := nr.Params["_invocation_type"].(string)
	if invType == "" {
		invType = "RequestResponse"
	}
	res, err := p.InternalInvoke(ctx, name, payload, invType)
	if err != nil {
		return nil, err
	}
	data := map[string]any{}
	if len(res.Payload) > 0 {
		data["_payload"] = res.Payload
	}
	if res.FunctionError != "" {
		data["_function_error"] = res.FunctionError
	}
	return &model.ProviderResponse{HTTPStatus: res.StatusCode, Data: data}, nil
}
