package object

import (
	"context"
	"encoding/xml"
	"fmt"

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
