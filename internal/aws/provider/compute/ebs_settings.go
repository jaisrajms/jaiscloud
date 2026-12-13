package compute

import (
	"context"
	"encoding/json"
	"net/http"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

const (
	rtEbsSettings = "ec2_ebs_settings"
	ebsSettingsID = "account-region"
	defaultEBSKey = "alias/aws/ebs"
)

type ebsSettings struct {
	KmsKeyId            string `json:"KmsKeyId"`
	EncryptionByDefault bool   `json:"EncryptionByDefault"`
}

func (p *ComputeProvider) loadEbsSettings(ctx context.Context, account, region string) ebsSettings {
	settings := ebsSettings{KmsKeyId: defaultEBSKey}
	e, err := p.resources.Get(ctx, account, region, rtEbsSettings, ebsSettingsID)
	if err != nil {
		return settings
	}
	_ = json.Unmarshal(e.Data, &settings)
	if settings.KmsKeyId == "" {
		settings.KmsKeyId = defaultEBSKey
	}
	return settings
}

func (p *ComputeProvider) saveEbsSettings(ctx context.Context, account, region string, settings ebsSettings) error {
	data, _ := json.Marshal(settings)
	entry := store.ResourceEntry{Type: rtEbsSettings, ID: ebsSettingsID, Data: data}
	if _, err := p.resources.Get(ctx, account, region, rtEbsSettings, ebsSettingsID); err != nil {
		return p.resources.Create(ctx, account, region, entry)
	}
	return p.resources.Update(ctx, account, region, entry)
}

func (p *ComputeProvider) GetEbsDefaultKmsKeyId(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	settings := p.loadEbsSettings(ctx, nr.AccountID, nr.Region)
	return provider.OK(map[string]any{"KmsKeyId": settings.KmsKeyId}), nil
}

func (p *ComputeProvider) ModifyEbsDefaultKmsKeyId(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	key := strParam(nr.Params, "KmsKeyId")
	if key == "" {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: "KmsKeyId is required", HTTPStatus: http.StatusBadRequest}
	}
	settings := p.loadEbsSettings(ctx, nr.AccountID, nr.Region)
	settings.KmsKeyId = key
	if err := p.saveEbsSettings(ctx, nr.AccountID, nr.Region, settings); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"KmsKeyId": key}), nil
}

func (p *ComputeProvider) ResetEbsDefaultKmsKeyId(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	settings := p.loadEbsSettings(ctx, nr.AccountID, nr.Region)
	settings.KmsKeyId = defaultEBSKey
	if err := p.saveEbsSettings(ctx, nr.AccountID, nr.Region, settings); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"KmsKeyId": defaultEBSKey}), nil
}

func (p *ComputeProvider) GetEbsEncryptionByDefault(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	settings := p.loadEbsSettings(ctx, nr.AccountID, nr.Region)
	return provider.OK(map[string]any{"EbsEncryptionByDefault": settings.EncryptionByDefault}), nil
}

func (p *ComputeProvider) EnableEbsEncryptionByDefault(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	settings := p.loadEbsSettings(ctx, nr.AccountID, nr.Region)
	settings.EncryptionByDefault = true
	if err := p.saveEbsSettings(ctx, nr.AccountID, nr.Region, settings); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"EbsEncryptionByDefault": true}), nil
}

func (p *ComputeProvider) DisableEbsEncryptionByDefault(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	settings := p.loadEbsSettings(ctx, nr.AccountID, nr.Region)
	settings.EncryptionByDefault = false
	if err := p.saveEbsSettings(ctx, nr.AccountID, nr.Region, settings); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"EbsEncryptionByDefault": false}), nil
}
