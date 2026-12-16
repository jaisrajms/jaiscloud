package lambda

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

const (
	// resTypeLambdaTags stores tags for Lambda resources whose tags are not part
	// of their own config record (event source mappings, code signing configs,
	// layer versions). Keyed by the resource ARN.
	resTypeLambdaTags = "lambda_tags"
	resTypeESM        = "lambda_esm"
)

type lambdaTagTargetKind int

const (
	lambdaTagFunction lambdaTagTargetKind = iota
	lambdaTagESM
	lambdaTagCodeSigning
	lambdaTagLayerVersion
)

type lambdaTagTarget struct {
	kind         lambdaTagTargetKind
	arn          string
	name         string
	uuid         string
	layerVersion int64
}

func parseLambdaTagTarget(resource string) (lambdaTagTarget, error) {
	// Function names are also accepted here for backwards compatibility with
	// callers that pass a bare name instead of an ARN.
	if !strings.HasPrefix(resource, "arn:") {
		return lambdaTagTarget{kind: lambdaTagFunction, arn: resource, name: resource}, nil
	}
	parts := strings.Split(resource, ":")
	if len(parts) < 6 || parts[2] != "lambda" {
		return lambdaTagTarget{kind: lambdaTagFunction, arn: resource, name: functionNameFromARN(resource)}, nil
	}
	// Resource portion can contain colons (function:name[:qualifier],
	// layer:name:version, event-source-mapping:uuid) or a slash in the
	// code-signing-config form emitted by older builds.
	res := strings.Join(parts[5:], ":")
	switch {
	case strings.HasPrefix(res, "event-source-mapping:"):
		uuid := strings.TrimPrefix(res, "event-source-mapping:")
		if uuid == "" {
			return lambdaTagTarget{}, model.NewProviderError("InvalidParameterValueException", "Invalid event source mapping ARN: "+resource, 400)
		}
		return lambdaTagTarget{kind: lambdaTagESM, arn: resource, uuid: uuid}, nil
	case strings.HasPrefix(res, "code-signing-config:"), strings.HasPrefix(res, "code-signing-config/"):
		id := strings.TrimPrefix(strings.TrimPrefix(res, "code-signing-config:"), "code-signing-config/")
		if id == "" {
			return lambdaTagTarget{}, model.NewProviderError("InvalidParameterValueException", "Invalid code signing config ARN: "+resource, 400)
		}
		return lambdaTagTarget{kind: lambdaTagCodeSigning, arn: resource, name: id}, nil
	case strings.HasPrefix(res, "function:layer:"):
		return parseLayerTagTarget(resource, strings.TrimPrefix(res, "function:layer:"))
	case strings.HasPrefix(res, "layer:"):
		return parseLayerTagTarget(resource, strings.TrimPrefix(res, "layer:"))
	case strings.HasPrefix(res, "function:"):
		name := strings.SplitN(strings.TrimPrefix(res, "function:"), ":", 2)[0]
		if name == "" {
			return lambdaTagTarget{}, model.NewProviderError("InvalidParameterValueException", "Invalid function ARN: "+resource, 400)
		}
		return lambdaTagTarget{kind: lambdaTagFunction, arn: resource, name: name}, nil
	default:
		return lambdaTagTarget{}, model.NewProviderError("InvalidParameterValueException", "Unsupported Lambda resource ARN: "+resource, 400)
	}
}

func parseLayerTagTarget(arn, rest string) (lambdaTagTarget, error) {
	parts := strings.SplitN(rest, ":", 2)
	if len(parts) != 2 || parts[0] == "" {
		return lambdaTagTarget{}, model.NewProviderError("InvalidParameterValueException", "Invalid layer version ARN: "+arn, 400)
	}
	version, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return lambdaTagTarget{}, model.NewProviderError("InvalidParameterValueException", "Invalid layer version ARN: "+arn, 400)
	}
	return lambdaTagTarget{kind: lambdaTagLayerVersion, arn: arn, name: parts[0], layerVersion: version}, nil
}

func extractLambdaTags(v any) map[string]string {
	out := map[string]string{}
	switch raw := v.(type) {
	case map[string]any:
		for k, val := range raw {
			out[k] = fmt.Sprint(val)
		}
	case map[string]string:
		for k, val := range raw {
			out[k] = val
		}
	}
	return out
}

func (p *FunctionProvider) loadResourceTags(ctx context.Context, account, region, arn string) (map[string]string, error) {
	e, err := p.resources.Get(ctx, account, region, resTypeLambdaTags, arn)
	if errors.Is(err, store.ErrNotFound) {
		return map[string]string{}, nil
	}
	if err != nil {
		return nil, err
	}
	tags := map[string]string{}
	if len(e.Data) > 0 {
		if err := json.Unmarshal(e.Data, &tags); err != nil {
			return nil, err
		}
	}
	if tags == nil {
		tags = map[string]string{}
	}
	return tags, nil
}

func (p *FunctionProvider) saveResourceTags(ctx context.Context, account, region, arn string, tags map[string]string) error {
	data, err := json.Marshal(tags)
	if err != nil {
		return err
	}
	return p.resources.Upsert(ctx, account, region, store.ResourceEntry{Type: resTypeLambdaTags, ID: arn, Data: data})
}

func (p *FunctionProvider) deleteResourceTags(ctx context.Context, account, region, arn string) error {
	err := p.resources.Delete(ctx, account, region, resTypeLambdaTags, arn)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	return err
}

func (p *FunctionProvider) updateResourceTags(ctx context.Context, nr *model.NormalizedRequest, arn string, mutate func(map[string]string)) error {
	_, err := p.resources.UpsertAtomic(ctx, nr.AccountID, nr.Region, resTypeLambdaTags, arn,
		func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
			tags := map[string]string{}
			if exists && len(current.Data) > 0 {
				if err := json.Unmarshal(current.Data, &tags); err != nil {
					return store.ResourceEntry{}, err
				}
			}
			if tags == nil {
				tags = map[string]string{}
			}
			mutate(tags)
			data, err := json.Marshal(tags)
			if err != nil {
				return store.ResourceEntry{}, err
			}
			return store.ResourceEntry{Data: data}, nil
		})
	return err
}

func (p *FunctionProvider) updateFunctionTags(ctx context.Context, nr *model.NormalizedRequest, name string, mutate func(map[string]string)) error {
	_, err := p.resources.UpsertAtomic(ctx, nr.AccountID, nr.Region, resTypeFunction, name,
		func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
			if !exists {
				return store.ResourceEntry{}, store.ErrNotFound
			}
			var cfg functionConfig
			if err := json.Unmarshal(current.Data, &cfg); err != nil {
				return store.ResourceEntry{}, err
			}
			if cfg.Tags == nil {
				cfg.Tags = map[string]string{}
			}
			mutate(cfg.Tags)
			data, err := json.Marshal(cfg)
			if err != nil {
				return store.ResourceEntry{}, err
			}
			return store.ResourceEntry{Data: data}, nil
		})
	if errors.Is(err, store.ErrNotFound) {
		return model.NewProviderError("ResourceNotFoundException", "Function not found: "+name, 404)
	}
	return err
}

// ensureTagTargetExists validates that the resource named by a tag ARN exists,
// returning the resource-specific ResourceNotFoundException when it does not.
func (p *FunctionProvider) ensureTagTargetExists(ctx context.Context, nr *model.NormalizedRequest, target lambdaTagTarget) error {
	switch target.kind {
	case lambdaTagESM:
		if _, err := p.resources.Get(ctx, nr.AccountID, nr.Region, resTypeESM, target.uuid); err == nil {
			return nil
		}
		entries, err := p.resources.List(ctx, "", "", resTypeESM, "")
		if err == nil {
			for _, e := range entries {
				if e.ID == target.uuid {
					return nil
				}
			}
		}
		return model.NewProviderError("ResourceNotFoundException", "event source mapping not found: "+target.uuid, 404)
	case lambdaTagCodeSigning:
		if _, err := p.resources.Get(ctx, nr.AccountID, nr.Region, resTypeCodeSigning, target.arn); err == nil {
			return nil
		}
		entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, resTypeCodeSigning, "")
		if err == nil {
			for _, e := range entries {
				var csc codeSigningConfig
				if json.Unmarshal(e.Data, &csc) == nil &&
					(csc.CodeSigningConfigArn == target.arn || csc.CodeSigningConfigID == target.name || e.ID == target.arn) {
					return nil
				}
			}
		}
		return model.NewProviderError("ResourceNotFoundException", "Code signing config not found: "+target.arn, 404)
	case lambdaTagLayerVersion:
		if _, err := p.resources.Get(ctx, nr.AccountID, nr.Region, resTypeLayers, layerVersionKey(target.name, target.layerVersion)); err == nil {
			return nil
		}
		return model.NewProviderError("ResourceNotFoundException", "Layer version not found: "+target.name+":"+strconv.FormatInt(target.layerVersion, 10), 404)
	}
	return nil
}

func tagKeysFromRequest(nr *model.NormalizedRequest) []string {
	if raw := nr.Raw; raw != nil {
		if keys := raw.URL.Query()["tagKeys"]; len(keys) > 0 {
			return keys
		}
	}
	switch v := nr.Params["tagKeys"].(type) {
	case string:
		if v != "" {
			return []string{v}
		}
	case []string:
		return v
	case []any:
		keys := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok && s != "" {
				keys = append(keys, s)
			}
		}
		return keys
	}
	return nil
}

func (p *FunctionProvider) TagResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	target, err := parseLambdaTagTarget(strParam(nr.Params, "_resource_arn"))
	if err != nil {
		return nil, err
	}
	newTags := extractLambdaTags(nr.Params["Tags"])
	if target.kind == lambdaTagFunction {
		if err := p.updateFunctionTags(ctx, nr, target.name, func(tags map[string]string) {
			for k, v := range newTags {
				tags[k] = v
			}
		}); err != nil {
			return nil, err
		}
		p.syncVersionTags(ctx, nr.AccountID, nr.Region, target.name)
		return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
	}
	if err := p.ensureTagTargetExists(ctx, nr, target); err != nil {
		return nil, err
	}
	if err := p.updateResourceTags(ctx, nr, target.arn, func(tags map[string]string) {
		for k, v := range newTags {
			tags[k] = v
		}
	}); err != nil {
		return nil, err
	}
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

func (p *FunctionProvider) UntagResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	target, err := parseLambdaTagTarget(strParam(nr.Params, "_resource_arn"))
	if err != nil {
		return nil, err
	}
	keys := tagKeysFromRequest(nr)
	if target.kind == lambdaTagFunction {
		if err := p.updateFunctionTags(ctx, nr, target.name, func(tags map[string]string) {
			for _, k := range keys {
				delete(tags, k)
			}
		}); err != nil {
			return nil, err
		}
		p.syncVersionTags(ctx, nr.AccountID, nr.Region, target.name)
		return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
	}
	if err := p.ensureTagTargetExists(ctx, nr, target); err != nil {
		return nil, err
	}
	if err := p.updateResourceTags(ctx, nr, target.arn, func(tags map[string]string) {
		for _, k := range keys {
			delete(tags, k)
		}
	}); err != nil {
		return nil, err
	}
	return &model.ProviderResponse{HTTPStatus: 204, Data: map[string]any{}}, nil
}

func (p *FunctionProvider) ListTags(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	target, err := parseLambdaTagTarget(strParam(nr.Params, "_resource_arn"))
	if err != nil {
		return nil, err
	}
	if target.kind == lambdaTagFunction {
		cfg, err := p.loadConfig(ctx, nr.AccountID, nr.Region, target.name)
		if err != nil {
			return nil, provider.StoreNotFoundStatusError(err, "ResourceNotFoundException", "Function not found: "+target.name, 404)
		}
		tags := cfg.Tags
		if tags == nil {
			tags = map[string]string{}
		}
		return provider.OK(map[string]any{"Tags": tags}), nil
	}
	if err := p.ensureTagTargetExists(ctx, nr, target); err != nil {
		return nil, err
	}
	tags, err := p.loadResourceTags(ctx, nr.AccountID, nr.Region, target.arn)
	if err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"Tags": tags}), nil
}

// syncVersionTags makes function tags (which are function-scoped, not
// version-scoped) visible on every published version record as well.
func (p *FunctionProvider) syncVersionTags(ctx context.Context, account, region, name string) {
	cfg, err := p.loadConfig(ctx, account, region, name)
	if err != nil {
		return
	}
	entries, err := p.resources.List(ctx, account, region, resTypeVersions, name+"#")
	if err != nil {
		return
	}
	for _, e := range entries {
		var ve versionEntry
		if json.Unmarshal(e.Data, &ve) != nil {
			continue
		}
		ve.Tags = cfg.Tags
		data, err := json.Marshal(ve)
		if err != nil {
			continue
		}
		_ = p.resources.Upsert(ctx, account, region, store.ResourceEntry{Type: resTypeVersions, ID: e.ID, Data: data})
	}
}
