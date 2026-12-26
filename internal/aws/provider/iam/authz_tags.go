package iam

import (
	"context"
	"encoding/json"
	"strings"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/store"
)

// ResourceTagsForARN implements authz.ResourceTagLookup for IAM entities that
// store tags: roles, users, customer managed policies, instance profiles and
// OpenID Connect providers. A missing entity or an AWS managed policy carries
// no tags.
func (p *IAMProvider) ResourceTagsForARN(ctx context.Context, resourceARN string) (map[string]string, error) {
	if p == nil || p.resources == nil {
		return nil, nil
	}
	parts := splitARN(resourceARN)
	if len(parts) != 6 || parts[2] != "iam" {
		return nil, nil
	}
	account := parts[4]
	if account == "" {
		return nil, nil
	}
	resource := parts[5]
	list := func(resType string, match func([]byte) (bool, map[string]string, error)) (map[string]string, error) {
		entries, err := p.resources.List(ctx, account, store.GlobalRegion, resType, "")
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			ok, tags, err := match(entry.Data)
			if err != nil {
				return nil, err
			}
			if ok {
				return copyStringTags(tags), nil
			}
		}
		return nil, nil
	}
	switch {
	case strings.HasPrefix(resource, "role/"):
		return list("iam_roles", func(data []byte) (bool, map[string]string, error) {
			var candidate roleData
			if err := json.Unmarshal(data, &candidate); err != nil {
				return false, nil, err
			}
			return candidate.Arn == resourceARN, candidate.Tags, nil
		})
	case strings.HasPrefix(resource, "user/"):
		return list("iam_users", func(data []byte) (bool, map[string]string, error) {
			var candidate userData
			if err := json.Unmarshal(data, &candidate); err != nil {
				return false, nil, err
			}
			return candidate.Arn == resourceARN, candidate.Tags, nil
		})
	case strings.HasPrefix(resource, "policy/"):
		return list("iam_policies", func(data []byte) (bool, map[string]string, error) {
			var candidate policyData
			if err := json.Unmarshal(data, &candidate); err != nil {
				return false, nil, err
			}
			return candidate.Arn == resourceARN, candidate.Tags, nil
		})
	case strings.HasPrefix(resource, "instance-profile/"):
		return list("iam_instance_profiles", func(data []byte) (bool, map[string]string, error) {
			var candidate instanceProfileData
			if err := json.Unmarshal(data, &candidate); err != nil {
				return false, nil, err
			}
			return candidate.Arn == resourceARN, candidate.Tags, nil
		})
	case strings.HasPrefix(resource, "oidc-provider/"):
		return list(rtOIDCProvider, func(data []byte) (bool, map[string]string, error) {
			var candidate oidcProviderData
			if err := json.Unmarshal(data, &candidate); err != nil {
				return false, nil, err
			}
			return candidate.Arn == resourceARN, candidate.Tags, nil
		})
	case strings.HasPrefix(resource, "mfa/"):
		return list(rtVirtualMFADevice, func(data []byte) (bool, map[string]string, error) {
			var candidate virtualMFADeviceData
			if err := json.Unmarshal(data, &candidate); err != nil {
				return false, nil, err
			}
			return candidate.SerialNumber == resourceARN, candidate.Tags, nil
		})
	}
	return nil, nil
}

// PermissionsBoundaryForARN implements authz.PermissionsBoundaryResolver for
// IAM roles and users. It returns the stored boundary ARN, or an empty string
// when the entity has none or does not exist.
func (p *IAMProvider) PermissionsBoundaryForARN(ctx context.Context, resourceARN string) (string, error) {
	if p == nil || p.resources == nil {
		return "", nil
	}
	parts := splitARN(resourceARN)
	if len(parts) != 6 || parts[2] != "iam" || parts[4] == "" {
		return "", nil
	}
	account := parts[4]
	resource := parts[5]
	switch {
	case strings.HasPrefix(resource, "role/"):
		entries, err := p.resources.List(ctx, account, store.GlobalRegion, "iam_roles", "")
		if err != nil {
			return "", err
		}
		for _, entry := range entries {
			var candidate roleData
			if err := json.Unmarshal(entry.Data, &candidate); err != nil {
				return "", err
			}
			if candidate.Arn == resourceARN {
				return candidate.PermissionsBoundaryArn, nil
			}
		}
	case strings.HasPrefix(resource, "user/"):
		entries, err := p.resources.List(ctx, account, store.GlobalRegion, "iam_users", "")
		if err != nil {
			return "", err
		}
		for _, entry := range entries {
			var candidate userData
			if err := json.Unmarshal(entry.Data, &candidate); err != nil {
				return "", err
			}
			if candidate.Arn == resourceARN {
				return candidate.PermissionsBoundaryArn, nil
			}
		}
	}
	return "", nil
}

func copyStringTags(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// RoleTags returns the tags attached to a role ARN or role name for STS
// AssumeRole session principal tags and trust-policy resource context.
func (p *IAMProvider) RoleTags(ctx context.Context, account, roleARN string) (map[string]string, error) {
	if p == nil || p.resources == nil || roleARN == "" {
		return nil, nil
	}
	if !strings.HasPrefix(roleARN, "arn:") {
		if account == "" {
			return nil, nil
		}
		roleARN = awsarn.ResourceID("", account)("iam-role", strings.TrimPrefix(roleARN, "/"))
	}
	if account == "" {
		if parts := splitARN(roleARN); len(parts) == 6 {
			account = parts[4]
		}
	}
	parts := splitARN(roleARN)
	if len(parts) != 6 || parts[2] != "iam" {
		return nil, nil
	}
	resource := parts[5]
	entries, err := p.resources.List(ctx, account, store.GlobalRegion, "iam_roles", "")
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		var candidate roleData
		if err := json.Unmarshal(entry.Data, &candidate); err != nil {
			return nil, err
		}
		if candidate.Arn == roleARN || (strings.HasPrefix(resource, "role/") && candidate.RoleName == lastPathSegment(resource)) {
			return copyStringTags(candidate.Tags), nil
		}
	}
	return nil, nil
}

func lastPathSegment(resource string) string {
	if i := strings.LastIndexByte(resource, '/'); i >= 0 {
		return resource[i+1:]
	}
	return resource
}
