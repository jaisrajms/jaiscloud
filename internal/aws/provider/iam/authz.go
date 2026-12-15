package iam

import (
	"context"
	"encoding/json"
	"fmt"

	"jaiscloud/internal/store"
)

// AssumeRolePolicyDocument returns a role's trust policy document by role ARN
// (or bare role name) in the given account. It implements the trust-policy
// resolver consumed by the STS provider.
func (p *IAMProvider) AssumeRolePolicyDocument(ctx context.Context, account, roleARN string) (string, bool, error) {
	if p == nil || p.resources == nil || roleARN == "" {
		return "", false, nil
	}
	if account == "" {
		if parts := splitARN(roleARN); len(parts) == 6 {
			account = parts[4]
		}
	}
	var r roleData
	if err := loadEntry(ctx, p.resources, account, "iam_roles", roleARN, &r); err == nil && r.RoleName != "" {
		return r.AssumeRolePolicyDocument, true, nil
	} else if err != nil && err != store.ErrNotFound {
		// fall through to scanning; some stores wrap not-found errors
	}
	entries, err := p.resources.List(ctx, account, store.GlobalRegion, "iam_roles", "")
	if err != nil {
		return "", false, err
	}
	for _, e := range entries {
		var candidate roleData
		if json.Unmarshal(e.Data, &candidate) != nil {
			continue
		}
		if candidate.Arn == roleARN || candidate.RoleName == roleARN {
			return candidate.AssumeRolePolicyDocument, true, nil
		}
	}
	return "", false, nil
}

// RolesForInstanceProfile resolves an IAM instance profile ARN or name to the
// ARNs of its attached role(s). It implements the PassRole instance-profile
// lookup hook.
func (p *IAMProvider) RolesForInstanceProfile(ctx context.Context, account, identifier string) ([]string, bool, error) {
	if p == nil || p.resources == nil || identifier == "" {
		return nil, false, nil
	}
	var ip instanceProfileData
	found := false
	if err := loadEntry(ctx, p.resources, account, "iam_instance_profiles", identifier, &ip); err == nil {
		found = true
	}
	if !found {
		entries, err := p.resources.List(ctx, account, store.GlobalRegion, "iam_instance_profiles", "")
		if err != nil {
			return nil, false, err
		}
		for _, e := range entries {
			var candidate instanceProfileData
			if json.Unmarshal(e.Data, &candidate) != nil {
				continue
			}
			if candidate.Arn == identifier || candidate.InstanceProfileName == identifier {
				ip = candidate
				found = true
				break
			}
		}
	}
	if !found {
		return nil, false, nil
	}
	var out []string
	for _, roleName := range ip.RoleNames {
		if roleName == "" {
			continue
		}
		arn, err := p.roleARNByName(ctx, account, roleName)
		if err != nil {
			return nil, true, err
		}
		if arn == "" {
			return nil, true, fmt.Errorf("instance profile %s references missing role %q", identifier, roleName)
		}
		out = append(out, arn)
	}
	return out, true, nil
}

// roleARNByName resolves a role ARN or bare role name in the account,
// including path-bearing roles stored under an ARN key other than role/<name>.
// It returns an error for storage failures and ("", nil) when no role matches;
// it never fabricates an ARN for a missing role.
func (p *IAMProvider) roleARNByName(ctx context.Context, account, name string) (string, error) {
	if name == "" {
		return "", nil
	}
	if parts := splitARN(name); len(parts) == 6 && parts[2] == "iam" {
		return name, nil
	}
	entries, err := p.resources.List(ctx, account, store.GlobalRegion, "iam_roles", "")
	if err != nil {
		return "", err
	}
	for _, e := range entries {
		var candidate roleData
		if json.Unmarshal(e.Data, &candidate) != nil {
			continue
		}
		if candidate.RoleName == name {
			if candidate.Arn != "" {
				return candidate.Arn, nil
			}
			if e.ID != "" {
				return e.ID, nil
			}
		}
	}
	return "", nil
}

func splitARN(value string) []string {
	if len(value) < 4 || value[:4] != "arn:" {
		return nil
	}
	parts := make([]string, 0, 6)
	start := 0
	for i := 0; i < len(value) && len(parts) < 5; i++ {
		if value[i] == ':' {
			parts = append(parts, value[start:i])
			start = i + 1
		}
	}
	parts = append(parts, value[start:])
	if len(parts) != 6 {
		return nil
	}
	return parts
}
