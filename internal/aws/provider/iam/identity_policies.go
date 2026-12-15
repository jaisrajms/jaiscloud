package iam

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	authzpolicy "jaiscloud/internal/aws/authz/policy"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

// CollectIdentityPolicies gathers the effective identity-based policies for an
// IAM user, role or group in the given account. The principal may be a full
// IAM ARN or a bare entity name (resolved as role, user, then group).
func (p *IAMProvider) CollectIdentityPolicies(ctx context.Context, account, principal string) (authzpolicy.IdentityPolicies, error) {
	return p.CollectIdentityPoliciesWithOptions(ctx, account, principal, authzpolicy.CollectionOptions{})
}

// CollectIdentityPoliciesWithOptions is CollectIdentityPolicies with optional
// additional, session and permissions-boundary policies.
func (p *IAMProvider) CollectIdentityPoliciesWithOptions(ctx context.Context, account, principal string, opts authzpolicy.CollectionOptions) (authzpolicy.IdentityPolicies, error) {
	ref, err := p.resolvePrincipalRef(ctx, account, principal)
	if err != nil {
		return authzpolicy.IdentityPolicies{}, err
	}
	return authzpolicy.CollectIdentityPolicies(ctx, &iamCollectionSource{provider: p, account: account}, ref, opts)
}

// ResolvePolicyDocument returns the active document of a managed policy (AWS
// managed catalog or customer managed default version).
func (p *IAMProvider) ResolvePolicyDocument(ctx context.Context, account, policyARN string) (string, bool, error) {
	src := &iamCollectionSource{provider: p, account: account}
	return src.ManagedPolicyDocument(ctx, policyARN)
}

func isNoSuchEntityError(err error) bool {
	var perr *model.ProviderError
	return errors.As(err, &perr) && perr.Code == "NoSuchEntity"
}

func (p *IAMProvider) resolvePrincipalRef(ctx context.Context, account, principal string) (authzpolicy.PrincipalRef, error) {
	if principal == "" {
		return authzpolicy.PrincipalRef{}, model.NewProviderError("ValidationError", "PolicySourceArn is required", http.StatusBadRequest)
	}
	if strings.HasPrefix(principal, "arn:") {
		ref, ok := authzpolicy.ParsePrincipalARN(principal)
		if !ok {
			return authzpolicy.PrincipalRef{}, model.NewProviderError("NoSuchEntity", "Principal not found: "+principal, http.StatusNotFound)
		}
		// The ARN is authoritative: a foreign-account ARN or a path-mismatched
		// ARN must not resolve to a local same-named entity.
		if arnAccount := authzpolicy.PrincipalFromARN(principal).AccountID; arnAccount != "" && account != "" && arnAccount != account {
			return authzpolicy.PrincipalRef{}, model.NewProviderError("NoSuchEntity", "Principal not found: "+principal, http.StatusNotFound)
		}
		exists, err := p.principalExists(ctx, account, ref)
		if err != nil {
			return authzpolicy.PrincipalRef{}, err
		}
		if !exists {
			return authzpolicy.PrincipalRef{}, model.NewProviderError("NoSuchEntity", "Principal not found: "+principal, http.StatusNotFound)
		}
		return ref, nil
	}
	nr := iamLookupNR(account)
	if role, _, err := p.findRole(ctx, nr, principal); err == nil {
		return authzpolicy.PrincipalRef{Kind: authzpolicy.PrincipalRefRole, Name: role.RoleName, ARN: role.Arn}, nil
	} else if !isNoSuchEntityError(err) {
		return authzpolicy.PrincipalRef{}, err
	}
	if user, _, err := p.findUser(ctx, nr, principal); err == nil {
		return authzpolicy.PrincipalRef{Kind: authzpolicy.PrincipalRefUser, Name: user.UserName, ARN: user.Arn}, nil
	} else if !isNoSuchEntityError(err) {
		return authzpolicy.PrincipalRef{}, err
	}
	if group, _, err := p.findGroup(ctx, nr, principal); err == nil {
		return authzpolicy.PrincipalRef{Kind: authzpolicy.PrincipalRefGroup, Name: group.GroupName, ARN: group.Arn}, nil
	} else if !isNoSuchEntityError(err) {
		return authzpolicy.PrincipalRef{}, err
	}
	return authzpolicy.PrincipalRef{}, model.NewProviderError("NoSuchEntity", "Principal not found: "+principal, http.StatusNotFound)
}

func iamLookupNR(account string) *model.NormalizedRequest {
	return iamLookupNRPartition(account, "aws")
}

func iamLookupNRPartition(account, partition string) *model.NormalizedRequest {
	if partition == "" {
		partition = "aws"
	}
	prefix := "arn:" + partition + ":iam::" + account + ":"
	return &model.NormalizedRequest{
		AccountID: account,
		ResourceID: func(resourceType, name string) string {
			switch resourceType {
			case "iam-role":
				return prefix + "role/" + name
			case "iam-user":
				return prefix + "user/" + name
			case "iam-group":
				return prefix + "group/" + name
			case "iam-instance-profile":
				return prefix + "instance-profile/" + name
			}
			return prefix + "policy/" + name
		},
	}
}

func (p *IAMProvider) principalExists(ctx context.Context, account string, ref authzpolicy.PrincipalRef) (bool, error) {
	resType := ""
	switch ref.Kind {
	case authzpolicy.PrincipalRefUser:
		resType = "iam_users"
	case authzpolicy.PrincipalRefRole:
		resType = "iam_roles"
	case authzpolicy.PrincipalRefGroup:
		resType = "iam_groups"
	default:
		return false, nil
	}
	entries, err := p.resources.List(ctx, account, store.GlobalRegion, resType, "")
	if err != nil {
		return false, err
	}
	for _, e := range entries {
		switch ref.Kind {
		case authzpolicy.PrincipalRefUser:
			var u userData
			if err := json.Unmarshal(e.Data, &u); err != nil {
				return false, fmt.Errorf("corrupt IAM user record %s: %w", e.ID, err)
			}
			if ref.ARN != "" {
				if u.Arn == ref.ARN {
					return true, nil
				}
			} else if u.UserName == ref.Name {
				return true, nil
			}
		case authzpolicy.PrincipalRefRole:
			var r roleData
			if err := json.Unmarshal(e.Data, &r); err != nil {
				return false, fmt.Errorf("corrupt IAM role record %s: %w", e.ID, err)
			}
			if ref.ARN != "" {
				if r.Arn == ref.ARN {
					return true, nil
				}
			} else if r.RoleName == ref.Name {
				return true, nil
			}
		case authzpolicy.PrincipalRefGroup:
			var g groupData
			if err := json.Unmarshal(e.Data, &g); err != nil {
				return false, fmt.Errorf("corrupt IAM group record %s: %w", e.ID, err)
			}
			if ref.ARN != "" {
				if g.Arn == ref.ARN {
					return true, nil
				}
			} else if g.GroupName == ref.Name {
				return true, nil
			}
		}
	}
	return false, nil
}

type iamCollectionSource struct {
	provider *IAMProvider
	account  string
}

func (s *iamCollectionSource) ListInlinePolicies(ctx context.Context, ownerType, ownerName string) ([]authzpolicy.NamedPolicyDocument, error) {
	resType := ""
	switch ownerType {
	case string(authzpolicy.PrincipalRefUser):
		resType = "iam_user_inline_policies"
	case string(authzpolicy.PrincipalRefRole):
		resType = "iam_inline_policies"
	case string(authzpolicy.PrincipalRefGroup):
		resType = "iam_group_inline_policies"
	default:
		return nil, fmt.Errorf("unsupported inline policy owner type %q", ownerType)
	}
	prefix := ownerName + "::"
	entries, err := s.provider.resources.List(ctx, s.account, store.GlobalRegion, resType, prefix)
	if err != nil {
		return nil, err
	}
	docs := make([]authzpolicy.NamedPolicyDocument, 0, len(entries))
	for _, e := range entries {
		if !strings.HasPrefix(e.ID, prefix) {
			continue
		}
		var d inlinePolicyData
		if err := json.Unmarshal(e.Data, &d); err != nil {
			continue
		}
		if d.RoleName != "" && d.RoleName != ownerName {
			continue
		}
		name := d.PolicyName
		if name == "" {
			continue
		}
		docs = append(docs, authzpolicy.NamedPolicyDocument{Name: name, Document: d.PolicyDocument})
	}
	return docs, nil
}

func (s *iamCollectionSource) ListAttachedPolicies(ctx context.Context, ownerType, ownerARN string) ([]string, error) {
	resType := ""
	switch ownerType {
	case string(authzpolicy.PrincipalRefUser):
		resType = "iam_user_attachments"
	case string(authzpolicy.PrincipalRefRole):
		resType = "iam_attachments"
	case string(authzpolicy.PrincipalRefGroup):
		resType = "iam_group_attachments"
	default:
		return nil, fmt.Errorf("unsupported attachment owner type %q", ownerType)
	}
	prefix := ownerARN + "::"
	entries, err := s.provider.resources.List(ctx, s.account, store.GlobalRegion, resType, prefix)
	if err != nil {
		return nil, err
	}
	var arns []string
	for _, e := range entries {
		if !strings.HasPrefix(e.ID, prefix) {
			continue
		}
		var d attachmentData
		if err := json.Unmarshal(e.Data, &d); err != nil {
			continue
		}
		if d.PolicyArn == "" || d.RoleArn != ownerARN {
			continue
		}
		arns = append(arns, d.PolicyArn)
	}
	return arns, nil
}

func (s *iamCollectionSource) ListGroupsForUser(ctx context.Context, userName string) ([]authzpolicy.GroupInfo, error) {
	memberships, err := s.provider.resources.List(ctx, s.account, store.GlobalRegion, "iam_group_members", "")
	if err != nil {
		return nil, err
	}
	groups, err := s.provider.resources.List(ctx, s.account, store.GlobalRegion, "iam_groups", "")
	if err != nil {
		return nil, err
	}
	groupARNs := map[string]string{}
	for _, e := range groups {
		var g groupData
		if json.Unmarshal(e.Data, &g) == nil && g.GroupName != "" {
			groupARNs[g.GroupName] = g.Arn
		}
	}
	var out []authzpolicy.GroupInfo
	seen := map[string]bool{}
	for _, e := range memberships {
		var m groupMembershipData
		if err := json.Unmarshal(e.Data, &m); err != nil || m.UserName != userName || seen[m.GroupName] {
			continue
		}
		arn, ok := groupARNs[m.GroupName]
		if !ok {
			continue
		}
		seen[m.GroupName] = true
		out = append(out, authzpolicy.GroupInfo{Name: m.GroupName, ARN: arn})
	}
	return out, nil
}

func (s *iamCollectionSource) ManagedPolicyDocument(ctx context.Context, policyARN string) (string, bool, error) {
	if def, ok := lookupManagedPolicy(policyARN); ok {
		return def.Document, true, nil
	}
	var pol policyData
	if err := loadEntry(ctx, s.provider.resources, s.account, "iam_policies", policyARN, &pol); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return "", false, nil
		}
		return "", false, err
	}
	doc := pol.Document
	versionID, err := s.provider.defaultPolicyVersionID(ctx, policyARN)
	if err != nil {
		return "", false, err
	}
	if versionID != "" {
		var version policyVersionData
		if err := loadEntry(ctx, s.provider.resources, s.account, rtPolicyVersion, policyVersionKey(policyARN, versionID), &version); err != nil {
			return "", false, fmt.Errorf("load default policy version %s of %s: %w", versionID, policyARN, err)
		}
		if version.Document == "" {
			return "", false, fmt.Errorf("default policy version %s of %s has an empty document", versionID, policyARN)
		}
		doc = version.Document
	}
	return doc, true, nil
}

func (s *iamCollectionSource) PermissionsBoundaryARN(ctx context.Context, principal authzpolicy.PrincipalRef) (string, error) {
	switch principal.Kind {
	case authzpolicy.PrincipalRefRole:
		entries, err := s.provider.resources.List(ctx, s.account, store.GlobalRegion, "iam_roles", "")
		if err != nil {
			return "", err
		}
		for _, e := range entries {
			var r roleData
			if err := json.Unmarshal(e.Data, &r); err != nil {
				return "", fmt.Errorf("corrupt IAM role record %s: %w", e.ID, err)
			}
			if matchesPrincipalRecord(principal, r.Arn, r.RoleName) {
				return r.PermissionsBoundaryArn, nil
			}
		}
	case authzpolicy.PrincipalRefUser:
		entries, err := s.provider.resources.List(ctx, s.account, store.GlobalRegion, "iam_users", "")
		if err != nil {
			return "", err
		}
		for _, e := range entries {
			var u userData
			if err := json.Unmarshal(e.Data, &u); err != nil {
				return "", fmt.Errorf("corrupt IAM user record %s: %w", e.ID, err)
			}
			if matchesPrincipalRecord(principal, u.Arn, u.UserName) {
				return u.PermissionsBoundaryArn, nil
			}
		}
	}
	return "", nil
}

func matchesPrincipalRecord(principal authzpolicy.PrincipalRef, recordARN, recordName string) bool {
	if principal.ARN != "" {
		return recordARN == principal.ARN
	}
	return recordName == principal.Name
}
