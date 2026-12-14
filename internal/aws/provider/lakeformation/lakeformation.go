// Package lakeformation implements the AWS Lake Formation provider.
package lakeformation

import (
	"context"
	"encoding/json"
	"net/http"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

const rtDataLakeSettings = "lakeformation_settings"

// Provider handles Lake Formation data lake settings.
type Provider struct {
	resources store.ResourceStore
}

func New(resources store.ResourceStore) *Provider {
	return &Provider{resources: resources}
}

func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"LakeFormation.PutDataLakeSettings": p.PutDataLakeSettings,
		"LakeFormation.GetDataLakeSettings": p.GetDataLakeSettings,
	}
}

func emptySettings() map[string]any {
	return map[string]any{
		"DataLakeAdmins":                   []any{},
		"ReadOnlyAdmins":                   []any{},
		"CreateDatabaseDefaultPermissions": []any{},
		"CreateTableDefaultPermissions":    []any{},
		"TrustedResourceOwners":            []any{},
		"AllowExternalDataFiltering":       false,
		"AllowFullTableExternalDataAccess": false,
		"ExternalDataFilteringAllowList":   []any{},
		"AuthorizedSessionTagValueList":    []any{},
		"Parameters":                       map[string]any{},
	}
}

func catalogID(nr *model.NormalizedRequest) string {
	if id := strParam(nr.Params, "CatalogId"); id != "" {
		return id
	}
	return nr.AccountID
}

func strParam(params map[string]any, key string) string {
	if v, ok := params[key]; ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}

func (p *Provider) PutDataLakeSettings(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	raw, ok := nr.Params["DataLakeSettings"].(map[string]any)
	if !ok {
		return nil, &model.ProviderError{Code: "InvalidInputException", Message: "DataLakeSettings is required", HTTPStatus: http.StatusBadRequest}
	}
	// A put replaces the whole settings object. Start from empty defaults so
	// omitted fields are reset rather than merged with the previous value.
	settings := emptySettings()
	for k, v := range raw {
		settings[k] = v
	}
	data, _ := json.Marshal(settings)
	id := catalogID(nr)
	if err := p.resources.Upsert(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtDataLakeSettings, ID: id, Data: data}); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) GetDataLakeSettings(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	settings := emptySettings()
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtDataLakeSettings, catalogID(nr))
	if err == nil {
		var stored map[string]any
		if json.Unmarshal(e.Data, &stored) == nil {
			for k, v := range stored {
				settings[k] = v
			}
		}
	} else if err != store.ErrNotFound {
		return nil, err
	}
	return provider.OK(map[string]any{"DataLakeSettings": settings}), nil
}
