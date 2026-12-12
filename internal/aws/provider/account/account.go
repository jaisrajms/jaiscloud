// Package account implements the AWS Account service operations JaisCloud
// supports. ListRegions is reference data: it reports the regions this
// emulator models, not a persisted per-account opt-in state.
package account

import (
	"context"
	"fmt"
	"strings"

	"jaiscloud/internal/aws/identity"
	"jaiscloud/internal/model"
	"jaiscloud/internal/pagination"
	"jaiscloud/internal/provider"
)

type Provider struct{}

func New() *Provider { return &Provider{} }

func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"Account.ListRegions": p.ListRegions,
	}
}

func (p *Provider) ListRegions(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if id, ok := nr.Params["AccountId"].(string); ok && id != "" && len(id) != 12 {
		return nil, model.NewProviderError("ValidationException",
			fmt.Sprintf("AccountId must be a 12-digit account ID, got %q", id), 400)
	}

	wanted, err := regionStatusFilter(nr.Params["RegionOptStatusContains"])
	if err != nil {
		return nil, err
	}
	regions := make([]map[string]any, 0, len(identity.RegionNames()))
	for _, name := range identity.RegionNames() {
		status := "ENABLED"
		if len(wanted) > 0 && !wanted[status] {
			continue
		}
		regions = append(regions, map[string]any{
			"RegionName":      name,
			"RegionOptStatus": status,
		})
	}
	if len(wanted) > 0 && len(regions) == 0 {
		// An opt-in filter that matches nothing still returns a valid empty list;
		// this branch exists so the shape stays explicit.
		regions = []map[string]any{}
	}

	max := 50
	switch v := nr.Params["MaxResults"].(type) {
	case float64:
		if v < 1 || v > 50 {
			return nil, model.NewProviderError("ValidationException", "MaxResults must be between 1 and 50", 400)
		}
		max = int(v)
	case string:
		var n int
		if _, err := fmt.Sscanf(v, "%d", &n); err != nil || n < 1 || n > 50 {
			return nil, model.NewProviderError("ValidationException", "MaxResults must be between 1 and 50", 400)
		}
		max = n
	}
	marker, _ := nr.Params["NextToken"].(string)
	page, next, err := pagination.Paginate(regions, max, marker, "Account.ListRegions")
	if err != nil {
		return nil, model.NewProviderError("ValidationException", err.Error(), 400)
	}
	data := map[string]any{"Regions": page}
	if next != "" {
		data["NextToken"] = next
	}
	return provider.OK(data), nil
}

func regionStatusFilter(raw any) (map[string]bool, error) {
	valid := map[string]bool{
		"ENABLED": true, "ENABLING": true, "DISABLING": true,
		"DISABLED": true, "ENABLED_BY_DEFAULT": true,
	}
	out := map[string]bool{}
	add := func(v string) error {
		v = strings.ToUpper(strings.TrimSpace(v))
		if v == "" {
			return nil
		}
		if !valid[v] {
			return model.NewProviderError("ValidationException", "Invalid RegionOptStatusContains value: "+v, 400)
		}
		out[v] = true
		return nil
	}
	switch vals := raw.(type) {
	case []any:
		for _, v := range vals {
			if err := add(fmt.Sprint(v)); err != nil {
				return nil, err
			}
		}
	case []string:
		for _, v := range vals {
			if err := add(v); err != nil {
				return nil, err
			}
		}
	case string:
		if err := add(vals); err != nil {
			return nil, err
		}
	}
	return out, nil
}
