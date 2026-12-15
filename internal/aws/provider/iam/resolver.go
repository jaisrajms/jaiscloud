package iam

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"jaiscloud/internal/store"
)

const rtSLRDeletionTask = "iam_slr_deletion_tasks"

// ResolveEntityARN resolves an IAM entity name (optionally path-qualified) to
// the stored ARN, including entities created with a non-root path. An ARN is
// returned unchanged. It implements authz.IAMEntityResolver.
func (p *IAMProvider) ResolveEntityARN(ctx context.Context, account, entityType, identifier string) (string, error) {
	if p == nil || p.resources == nil {
		return "", nil
	}
	identifier = strings.TrimSpace(identifier)
	if identifier == "" {
		return "", nil
	}
	if strings.HasPrefix(identifier, "arn:") {
		return identifier, nil
	}
	switch entityType {
	case "role", "user", "group", "instance-profile", "policy", "mfa":
	default:
		return "", nil
	}
	entries, err := p.resources.List(ctx, account, store.GlobalRegion, entityResType(entityType), "")
	if err != nil {
		return "", err
	}
	for _, e := range entries {
		arn := e.ID
		name := ""
		switch entityType {
		case "role":
			var r roleData
			if json.Unmarshal(e.Data, &r) != nil {
				continue
			}
			arn, name = r.Arn, r.RoleName
			if arn == "" {
				arn = e.ID
			}
		case "user":
			var u userData
			if json.Unmarshal(e.Data, &u) != nil {
				continue
			}
			arn, name = u.Arn, u.UserName
		case "group":
			var g groupData
			if json.Unmarshal(e.Data, &g) != nil {
				continue
			}
			arn, name = g.Arn, g.GroupName
		case "instance-profile":
			var ip instanceProfileData
			if json.Unmarshal(e.Data, &ip) != nil {
				continue
			}
			arn, name = ip.Arn, ip.InstanceProfileName
		case "policy":
			var pol policyData
			if json.Unmarshal(e.Data, &pol) != nil {
				continue
			}
			arn, name = pol.Arn, pol.PolicyName
		case "mfa":
			var device virtualMFADeviceData
			if json.Unmarshal(e.Data, &device) != nil {
				continue
			}
			arn, name = device.SerialNumber, device.VirtualMFADeviceName
			if arn == "" {
				arn = e.ID
			}
		}
		if arn == "" {
			arn = e.ID
		}
		if name == identifier || arn == identifier || strings.HasSuffix(arn, "/"+strings.TrimPrefix(identifier, "/")) {
			return arn, nil
		}
	}
	// AWS-managed policies are known by ARN only; bare names do not resolve.
	return "", nil
}

func entityResType(entityType string) string {
	switch entityType {
	case "role":
		return "iam_roles"
	case "user":
		return "iam_users"
	case "group":
		return "iam_groups"
	case "instance-profile":
		return "iam_instance_profiles"
	case "policy":
		return "iam_policies"
	case "mfa":
		return rtVirtualMFADevice
	}
	return ""
}

// ResolveServiceLinkedRoleARN derives the AWS service-linked role ARN for a
// known service principal (and optional custom suffix) before creation. It
// implements authz.IAMServiceLinkedRoleResolver.
func (p *IAMProvider) ResolveServiceLinkedRoleARN(_ context.Context, account, partition, serviceName, customSuffix string) (string, error) {
	if partition == "" {
		partition = "aws"
	}
	entry, ok := slrCatalog[serviceName]
	if !ok || account == "" {
		return "", nil
	}
	roleName := entry.RoleName
	if customSuffix != "" {
		roleName += "_" + customSuffix
	}
	return fmt.Sprintf("arn:%s:iam::%s:role/aws-service-role/%s/%s", partition, account, serviceName, roleName), nil
}

// ResolveDeletionTaskARN resolves a service-linked-role deletion task id stored
// by DeleteServiceLinkedRole to its role ARN. It implements
// authz.IAMDeletionTaskResolver.
func (p *IAMProvider) ResolveDeletionTaskARN(ctx context.Context, account, taskID string) (string, error) {
	if p == nil || p.resources == nil || strings.TrimSpace(taskID) == "" {
		return "", nil
	}
	entry, err := p.resources.Get(ctx, account, store.GlobalRegion, rtSLRDeletionTask, taskID)
	if err != nil {
		if err == store.ErrNotFound {
			return "", nil
		}
		return "", err
	}
	var rec struct {
		RoleArn string `json:"role_arn"`
	}
	if err := json.Unmarshal(entry.Data, &rec); err != nil {
		return "", err
	}
	return rec.RoleArn, nil
}
