package kinesis

import (
	"context"
	"errors"

	awsarn "jaiscloud/internal/aws/arn"
	kinesisstore "jaiscloud/internal/aws/store/kinesis"
	"jaiscloud/internal/model"
)

// ResourcePolicyDocument implements authz.ResourcePolicyLookup for streams.
func (p *Provider) ResourcePolicyDocument(ctx context.Context, resourceARN string) (string, error) {
	if p == nil || p.store == nil || resourceARN == "" {
		return "", nil
	}
	if err := p.ensureLoadedForARN(ctx, resourceARN); err != nil {
		return "", err
	}
	st, err := p.store.GetStreamByARN(resourceARN)
	if err != nil {
		var kerr *kinesisstore.KinesisError
		if errors.As(err, &kerr) && kerr.Code == "ResourceNotFoundException" {
			return "", nil
		}
		return "", err
	}
	return st.ResourcePolicy, nil
}

func (p *Provider) ensureLoadedForARN(ctx context.Context, resourceARN string) error {
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil {
		return nil
	}
	if !p.fullMode && p.resources == nil {
		return nil
	}
	return p.ensureLoaded(ctx, &model.NormalizedRequest{AccountID: parsed.AccountID, Region: parsed.Region})
}

// ResourceTagsForARN implements authz.ResourceTagLookup for streams.
func (p *Provider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	if p == nil || p.store == nil || resourceARN == "" {
		return nil, nil
	}
	if err := p.ensureLoadedForARN(ctx, resourceARN); err != nil {
		return nil, err
	}
	st, err := p.store.GetStreamByARN(resourceARN)
	if err != nil {
		var kerr *kinesisstore.KinesisError
		if errors.As(err, &kerr) && kerr.Code == "ResourceNotFoundException" {
			return nil, nil
		}
		return nil, err
	}
	out := make(map[string]string, len(st.Tags))
	for k, v := range st.Tags {
		out[k] = v
	}
	return out, nil
}

// ResolveStreamARNForIterator resolves an opaque shard iterator token to its
// owning stream ARN. It implements authz.StreamARNResolver.
func (p *Provider) ResolveStreamARNForIterator(ctx context.Context, iterator, accountID, region string) (string, error) {
	if p == nil || p.store == nil || iterator == "" {
		return "", nil
	}
	if err := p.ensureLoaded(ctx, &model.NormalizedRequest{AccountID: accountID, Region: region}); err != nil {
		return "", err
	}
	return p.store.GetIteratorStreamARN(iterator)
}
