package object

import (
	"context"
	"encoding/xml"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

func (p *ObjectProvider) GetBucketAccelerateConfiguration(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	meta, err := p.meta.GetBucket(ctx, bucket)
	if err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	status, _ := meta["accelerate_status"].(string)
	if status == "" {
		status = "Suspended"
	}
	body := fmt.Sprintf(`<AccelerateConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>%s</Status></AccelerateConfiguration>`, status)
	return provider.OK(map[string]any{"_raw_xml": body}), nil
}

func (p *ObjectProvider) PutBucketAccelerateConfiguration(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	body, _ := nr.Params["_body"].([]byte)
	var cfg struct {
		Status string `xml:"Status"`
	}
	if err := xml.Unmarshal(body, &cfg); err != nil || (cfg.Status != "Enabled" && cfg.Status != "Suspended") {
		return nil, model.NewProviderError("MalformedXML", "The XML you provided was not well-formed or did not validate against our published schema", 400)
	}
	if err := p.updateBucketConfig(ctx, bucket, func(meta map[string]any) {
		meta["accelerate_status"] = cfg.Status
	}); err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	return provider.OK(map[string]any{}), nil
}

func (p *ObjectProvider) GetBucketRequestPayment(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	meta, err := p.meta.GetBucket(ctx, bucket)
	if err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	payer, _ := meta["request_payment_payer"].(string)
	if payer == "" {
		payer = "BucketOwner"
	}
	body := fmt.Sprintf(`<RequestPaymentConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Payer>%s</Payer></RequestPaymentConfiguration>`, payer)
	return provider.OK(map[string]any{"_raw_xml": body}), nil
}

func (p *ObjectProvider) PutBucketRequestPayment(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	body, _ := nr.Params["_body"].([]byte)
	var cfg struct {
		Payer string `xml:"Payer"`
	}
	if err := xml.Unmarshal(body, &cfg); err != nil || (cfg.Payer != "BucketOwner" && cfg.Payer != "Requester") {
		return nil, model.NewProviderError("MalformedXML", "The XML you provided was not well-formed or did not validate against our published schema", 400)
	}
	if err := p.updateBucketConfig(ctx, bucket, func(meta map[string]any) {
		meta["request_payment_payer"] = cfg.Payer
	}); err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	return provider.OK(map[string]any{}), nil
}

func (p *ObjectProvider) GetPublicAccessBlock(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	meta, err := p.meta.GetBucket(ctx, bucket)
	if err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	cfg, _ := meta["public_access_block"].(string)
	if cfg == "" {
		return nil, model.NewProviderError("NoSuchPublicAccessBlockConfiguration",
			"The public access block configuration was not found", 404)
	}
	return provider.OK(map[string]any{"_raw_xml": cfg}), nil
}

func (p *ObjectProvider) PutPublicAccessBlock(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	body, _ := nr.Params["_body"].([]byte)
	if len(body) == 0 {
		return nil, model.NewProviderError("MalformedXML", "The XML you provided was not well-formed or did not validate against our published schema", 400)
	}
	if err := p.updateBucketConfig(ctx, bucket, func(meta map[string]any) {
		meta["public_access_block"] = string(body)
	}); err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	return provider.OK(map[string]any{}), nil
}

func (p *ObjectProvider) DeletePublicAccessBlock(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	if err := p.updateBucketConfig(ctx, bucket, func(meta map[string]any) {
		delete(meta, "public_access_block")
	}); err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	return provider.OK(map[string]any{}), nil
}

// ─── Analytics / inventory / metrics / intelligent-tiering ───────────────────

func configMap(meta map[string]any, kind string) map[string]any {
	if m, ok := meta[kind].(map[string]any); ok {
		return m
	}
	m := map[string]any{}
	meta[kind] = m
	return m
}

func (p *ObjectProvider) putBucketConfig(ctx context.Context, nr *model.NormalizedRequest, kind string) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	id := strParam(nr.Params, "id")
	if id == "" {
		return nil, model.NewProviderError("InvalidArgument", "The configuration id must be specified.", 400)
	}
	body, _ := nr.Params["_body"].([]byte)
	if len(body) == 0 {
		return nil, model.NewProviderError("MalformedXML", "The XML you provided was not well-formed or did not validate against our published schema", 400)
	}
	if err := p.updateBucketConfig(ctx, bucket, func(meta map[string]any) {
		configMap(meta, kind)[id] = string(body)
	}); err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	return provider.OK(map[string]any{}), nil
}

func (p *ObjectProvider) getBucketConfig(ctx context.Context, nr *model.NormalizedRequest, kind string) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	id := strParam(nr.Params, "id")
	if id == "" {
		return nil, model.NewProviderError("InvalidArgument", "The configuration id must be specified.", 400)
	}
	meta, err := p.meta.GetBucket(ctx, bucket)
	if err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	cfg, _ := configMap(meta, kind)[id].(string)
	if cfg == "" {
		return nil, model.NewProviderError("NoSuchConfiguration", "The specified configuration does not exist.", 404)
	}
	return provider.OK(map[string]any{"_raw_xml": cfg}), nil
}

func (p *ObjectProvider) listBucketConfigs(ctx context.Context, nr *model.NormalizedRequest, kind, root, element string) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	meta, err := p.meta.GetBucket(ctx, bucket)
	if err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	var sb strings.Builder
	sb.WriteString(`<` + root + ` xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
	configs := configMap(meta, kind)
	ids := make([]string, 0, len(configs))
	for id := range configs {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		cfg, _ := configs[id].(string)
		if cfg == "" {
			continue
		}
		// The stored document is the *Configuration element itself.
		sb.WriteString(cfg)
	}
	if element != "" {
		sb.WriteString("<IsTruncated>false</IsTruncated>")
	}
	sb.WriteString(`</` + root + `>`)
	_ = element
	return provider.OK(map[string]any{"_raw_xml": sb.String()}), nil
}

func (p *ObjectProvider) deleteBucketConfig(ctx context.Context, nr *model.NormalizedRequest, kind string) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	id := strParam(nr.Params, "id")
	if id == "" {
		return nil, model.NewProviderError("InvalidArgument", "The configuration id must be specified.", 400)
	}
	if err := p.updateBucketConfig(ctx, bucket, func(meta map[string]any) {
		delete(configMap(meta, kind), id)
	}); err != nil {
		return nil, model.NewProviderError("NoSuchBucket", "The specified bucket does not exist", 404)
	}
	return &model.ProviderResponse{HTTPStatus: 204}, nil
}

func (p *ObjectProvider) GetBucketAnalyticsConfiguration(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.getBucketConfig(ctx, nr, "analytics_configurations")
}
func (p *ObjectProvider) ListBucketAnalyticsConfigurations(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.listBucketConfigs(ctx, nr, "analytics_configurations", "ListBucketAnalyticsConfigurationsResult", "AnalyticsConfiguration")
}
func (p *ObjectProvider) PutBucketAnalyticsConfiguration(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.putBucketConfig(ctx, nr, "analytics_configurations")
}
func (p *ObjectProvider) DeleteBucketAnalyticsConfiguration(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.deleteBucketConfig(ctx, nr, "analytics_configurations")
}

func (p *ObjectProvider) GetBucketInventoryConfiguration(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.getBucketConfig(ctx, nr, "inventory_configurations")
}
func (p *ObjectProvider) ListBucketInventoryConfigurations(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.listBucketConfigs(ctx, nr, "inventory_configurations", "ListBucketInventoryConfigurationsResult", "InventoryConfiguration")
}
func (p *ObjectProvider) PutBucketInventoryConfiguration(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.putBucketConfig(ctx, nr, "inventory_configurations")
}
func (p *ObjectProvider) DeleteBucketInventoryConfiguration(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.deleteBucketConfig(ctx, nr, "inventory_configurations")
}

func (p *ObjectProvider) GetBucketMetricsConfiguration(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.getBucketConfig(ctx, nr, "metrics_configurations")
}
func (p *ObjectProvider) ListBucketMetricsConfigurations(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.listBucketConfigs(ctx, nr, "metrics_configurations", "ListBucketMetricsConfigurationsResult", "MetricsConfiguration")
}
func (p *ObjectProvider) PutBucketMetricsConfiguration(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.putBucketConfig(ctx, nr, "metrics_configurations")
}
func (p *ObjectProvider) DeleteBucketMetricsConfiguration(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.deleteBucketConfig(ctx, nr, "metrics_configurations")
}

func (p *ObjectProvider) GetBucketIntelligentTieringConfiguration(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.getBucketConfig(ctx, nr, "intelligent_tiering_configurations")
}
func (p *ObjectProvider) ListBucketIntelligentTieringConfigurations(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.listBucketConfigs(ctx, nr, "intelligent_tiering_configurations", "ListBucketIntelligentTieringConfigurationsResult", "IntelligentTieringConfiguration")
}
func (p *ObjectProvider) PutBucketIntelligentTieringConfiguration(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.putBucketConfig(ctx, nr, "intelligent_tiering_configurations")
}
func (p *ObjectProvider) DeleteBucketIntelligentTieringConfiguration(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.deleteBucketConfig(ctx, nr, "intelligent_tiering_configurations")
}

// ─── RestoreObject ───────────────────────────────────────────────────────────

func restoreMetaKey(key, suffix string) string { return "restore_" + suffix + ":" + key }

func (p *ObjectProvider) RestoreObject(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	bucket := strParam(nr.Params, "_bucket")
	key := strParam(nr.Params, "_key")
	body, _ := nr.Params["_body"].([]byte)
	var req struct {
		Days int `xml:"Days"`
	}
	if len(body) > 0 {
		_ = xml.Unmarshal(body, &req)
	}
	if req.Days <= 0 {
		req.Days = 1
	}
	if _, err := p.meta.GetObjectMeta(ctx, bucket, key); err != nil {
		return nil, model.NewProviderError("NoSuchKey", "The specified key does not exist", 404)
	}
	now := clock.Now()
	expiry := now.Add(time.Duration(req.Days) * 24 * time.Hour)
	already := false
	if err := p.updateBucketConfig(ctx, bucket, func(meta map[string]any) {
		if existing, _ := meta[restoreMetaKey(key, "expiry")].(string); existing != "" {
			if at, err := time.Parse(time.RFC3339, existing); err == nil && at.After(now) {
				already = true
				return
			}
		}
		meta[restoreMetaKey(key, "expiry")] = expiry.Format(time.RFC3339)
		meta[restoreMetaKey(key, "header")] = fmt.Sprintf(`ongoing-request="false", expiry-date="%s"`, expiry.UTC().Format(http.TimeFormat))
	}); err != nil {
		return nil, model.NewProviderError("NoSuchKey", "The specified key does not exist", 404)
	}
	if already {
		return provider.OK(map[string]any{}), nil
	}
	return &model.ProviderResponse{HTTPStatus: 202, Data: map[string]any{}}, nil
}

func restoreHeader(meta map[string]any, key string) string {
	if meta == nil {
		return ""
	}
	expiry, _ := meta[restoreMetaKey(key, "expiry")].(string)
	if expiry == "" {
		return ""
	}
	if at, err := time.Parse(time.RFC3339, expiry); err == nil && !at.After(clock.Now()) {
		return ""
	}
	header, _ := meta[restoreMetaKey(key, "header")].(string)
	return header
}
