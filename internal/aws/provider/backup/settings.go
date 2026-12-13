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
	OptIn      map[string]bool `json:"OptIn"`
	Management map[string]bool `json:"Management"`
}

func defaultRegionSettings() regionSettings {
	optIn := map[string]bool{}
	for _, name := range []string{
		"Aurora", "DocumentDB", "DynamoDB", "EBS", "EC2", "EFS", "FSx",
		"Neptune", "RDS", "S3", "SAP HANA", "Storage Gateway", "Timestream",
		"VirtualMachine",
	} {
		optIn[name] = true
	}
	return regionSettings{OptIn: optIn, Management: map[string]bool{}}
}

func (p *Provider) loadRegionSettings(ctx context.Context, account, region string) regionSettings {
	settings := defaultRegionSettings()
	e, err := p.resources.Get(ctx, account, region, rtRegionSettings, settingsID)
	if err != nil {
		return settings
	}
	_ = json.Unmarshal(e.Data, &settings)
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

func (p *Provider) DescribeRegionSettings(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	settings := p.loadRegionSettings(ctx, nr.AccountID, nr.Region)
	return provider.OK(map[string]any{
		"ResourceTypeOptInPreference":      settings.OptIn,
		"ResourceTypeManagementPreference": settings.Management,
	}), nil
}

func (p *Provider) UpdateRegionSettings(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	settings := p.loadRegionSettings(ctx, nr.AccountID, nr.Region)
	if v, ok := nr.Params["ResourceTypeOptInPreference"].(map[string]any); ok {
		for k, raw := range v {
			if b, ok := raw.(bool); ok {
				settings.OptIn[k] = b
			}
		}
	}
	if v, ok := nr.Params["ResourceTypeManagementPreference"].(map[string]any); ok {
		for k, raw := range v {
			if b, ok := raw.(bool); ok {
				settings.Management[k] = b
			}
		}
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
