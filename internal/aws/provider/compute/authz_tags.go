package compute

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/authz"
	"jaiscloud/internal/store"
)

func (p *ComputeProvider) resourceTagsWithAccount(ctx context.Context, resourceARN, requestAccount string) (map[string]string, error) {
	if p == nil || p.resources == nil {
		return nil, nil
	}
	parsed, err := awsarn.Parse(resourceARN)
	if err != nil || parsed.Service != "ec2" {
		return nil, nil
	}
	account := parsed.AccountID
	if account == "" {
		if requestAccount != "" {
			account = requestAccount
		} else {
			account = p.accountID
		}
	}
	region := parsed.Region
	if region == "" {
		region = p.region
	}
	id := parsed.Resource
	if i := strings.IndexByte(id, '/'); i >= 0 {
		id = id[i+1:]
	}
	e, gerr := p.resources.Get(ctx, account, region, rtEC2Tags, id)
	if gerr == nil {
		tags := map[string]string{}
		if err := json.Unmarshal(e.Data, &tags); err != nil {
			return nil, err
		}
		if len(tags) > 0 {
			return tags, nil
		}
	} else if !errors.Is(gerr, store.ErrNotFound) {
		return nil, gerr
	}
	if strings.HasPrefix(parsed.Resource, "instance/") {
		ie, ierr := p.resources.Get(ctx, account, region, rtInstance, id)
		if ierr == nil {
			var inst ec2Instance
			if err := json.Unmarshal(ie.Data, &inst); err != nil {
				return nil, err
			}
			if len(inst.Tags) > 0 {
				return inst.Tags, nil
			}
		} else if !errors.Is(ierr, store.ErrNotFound) {
			return nil, ierr
		}
	}
	return nil, nil
}

// ResourceTagsForARN implements authz.ResourceTagLookup for EC2 resources.
// Accountless snapshot/image ARNs fall back to the provider's owning account;
// TagsForRequest prefers the request account.
func (p *ComputeProvider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	return p.resourceTagsWithAccount(ctx, resourceARN, "")
}

// TagsForRequest implements authz.ResourceTagRequestProvider so accountless
// EC2 snapshot/image ARNs use the requesting account.
func (p *ComputeProvider) TagsForRequest(ctx context.Context, _ string, resourceARN string, req authz.Request) (tags, objectTags, bucketTags map[string]string, handled bool, err error) {
	parsed, perr := awsarn.Parse(resourceARN)
	if perr != nil || parsed.Service != "ec2" {
		return nil, nil, nil, false, nil
	}
	t, terr := p.resourceTagsWithAccount(ctx, resourceARN, req.AccountID)
	if terr != nil {
		return nil, nil, nil, false, terr
	}
	return t, nil, nil, true, nil
}
