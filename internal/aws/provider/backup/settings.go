package backup

import (
	"context"
	"encoding/json"
	"fmt"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

const (
	rtRegionSettings = "backup_region_settings"
	rtGlobalSettings = "backup_global_settings"
	settingsID       = "settings"
)

type regionSettings struct {
	OptIn       map[string]bool `json:"OptIn"`
	Management  map[string]bool `json:"Management"`
	Incremental map[string]bool `json:"Incremental"`
}

// defaultRegionSettings models the settings an account has before it calls
// UpdateRegionSettings. Every supported resource type is opted in, AWS Backup's
// full-management defaults are enabled for DynamoDB and EFS, and incremental
// backup opt-in is unset.
func defaultRegionSettings() regionSettings {
	optIn := map[string]bool{}
	for _, name := range []string{
		"Aurora", "CloudFormation", "DocumentDB", "DSQL", "DynamoDB", "EBS",
		"EC2", "EFS", "EKS", "FSx", "Neptune", "RDS", "Redshift",
		"Redshift Serverless", "S3", "SAP HANA on Amazon EC2", "Storage Gateway",
		"Timestream", "VirtualMachine",
	} {
		optIn[name] = true
	}
	return regionSettings{
		OptIn:      optIn,
		Management: map[string]bool{"DynamoDB": true, "EFS": true},
	}
}

func (p *Provider) loadRegionSettings(ctx context.Context, account, region string) regionSettings {
	e, err := p.resources.Get(ctx, account, region, rtRegionSettings, settingsID)
	if err != nil {
		return defaultRegionSettings()
	}
	var settings regionSettings
	if err := json.Unmarshal(e.Data, &settings); err != nil {
		return defaultRegionSettings()
	}
	if settings.OptIn == nil {
		settings.OptIn = map[string]bool{}
	}
	if settings.Management == nil {
		settings.Management = map[string]bool{}
	}
	return settings
}

func (p *Provider) saveRegionSettings(ctx context.Context, account, region string, settings regionSettings) error {
	data, _ := json.Marshal(settings)
	entry := store.ResourceEntry{Type: rtRegionSettings, ID: settingsID, Data: data}
	if _, err := p.resources.Get(ctx, account, region, rtRegionSettings, settingsID); err != nil {
		return p.resources.Create(ctx, account, region, entry)
	}
	return p.resources.Update(ctx, account, region, entry)
}

func boolMapParam(params map[string]any, key string) (map[string]bool, bool) {
	raw, ok := params[key]
	if !ok || raw == nil {
		return nil, false
	}
	switch m := raw.(type) {
	case map[string]any:
		out := make(map[string]bool, len(m))
		for k, v := range m {
			if b, ok := v.(bool); ok {
				out[k] = b
			}
		}
		return out, true
	case map[string]bool:
		out := make(map[string]bool, len(m))
		for k, v := range m {
			out[k] = v
		}
		return out, true
	}
	return nil, false
}

func (p *Provider) DescribeRegionSettings(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	settings := p.loadRegionSettings(ctx, nr.AccountID, nr.Region)
	return provider.OK(map[string]any{
		"ResourceTypeOptInPreference":      settings.OptIn,
		"ResourceTypeManagementPreference": settings.Management,
		"ResourceTypeOptInIncremental":     settings.Incremental,
	}), nil
}

func (p *Provider) UpdateRegionSettings(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	settings := p.loadRegionSettings(ctx, nr.AccountID, nr.Region)
	// Each supplied map replaces the stored map exactly (keys set to false are
	// kept); a map omitted from the request leaves the stored map unchanged.
	if v, ok := boolMapParam(nr.Params, "ResourceTypeOptInPreference"); ok {
		settings.OptIn = v
	}
	if v, ok := boolMapParam(nr.Params, "ResourceTypeManagementPreference"); ok {
		settings.Management = v
	}
	if v, ok := boolMapParam(nr.Params, "ResourceTypeOptInIncremental"); ok {
		settings.Incremental = v
	}
	if err := p.saveRegionSettings(ctx, nr.AccountID, nr.Region, settings); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) loadGlobalSettings(ctx context.Context, account string) map[string]string {
	settings := map[string]string{"isCrossAccountBackupEnabled": "false"}
	e, err := p.resources.Get(ctx, account, store.GlobalRegion, rtGlobalSettings, settingsID)
	if err != nil {
		return settings
	}
	_ = json.Unmarshal(e.Data, &settings)
	if settings == nil {
		return map[string]string{"isCrossAccountBackupEnabled": "false"}
	}
	return settings
}

func (p *Provider) saveGlobalSettings(ctx context.Context, account string, settings map[string]string) error {
	data, _ := json.Marshal(settings)
	entry := store.ResourceEntry{Type: rtGlobalSettings, ID: settingsID, Data: data}
	if _, err := p.resources.Get(ctx, account, store.GlobalRegion, rtGlobalSettings, settingsID); err != nil {
		return p.resources.Create(ctx, account, store.GlobalRegion, entry)
	}
	return p.resources.Update(ctx, account, store.GlobalRegion, entry)
}

func (p *Provider) DescribeGlobalSettings(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return provider.OK(map[string]any{"GlobalSettings": p.loadGlobalSettings(ctx, nr.AccountID)}), nil
}

func (p *Provider) UpdateGlobalSettings(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	settings := p.loadGlobalSettings(ctx, nr.AccountID)
	if v, ok := nr.Params["GlobalSettings"].(map[string]any); ok {
		for k, raw := range v {
			settings[k] = fmt.Sprint(raw)
		}
	}
	if err := p.saveGlobalSettings(ctx, nr.AccountID, settings); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}
