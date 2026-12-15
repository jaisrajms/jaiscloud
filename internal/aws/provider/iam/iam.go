// Package iam implements the IAM and STS providers.
// IAM resources (roles, policies, users, access keys) are stored as control-plane
// entries in the ResourceStore. No separate data-plane store is needed.
package iam

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/pagination"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

// IAMProvider handles IAM and STS operations.
type IAMProvider struct {
	resources store.ResourceStore
	// mfaMu serializes virtual MFA device state transitions and TOTP code
	// consumption so a time-step code cannot be replayed concurrently.
	mfaMu sync.Mutex
	// deployer seed configuration (opt-in startup flag). Configure before the
	// emulator serves requests; Reset/OnRestore reseed the deployer when set.
	seedDeployer  bool
	seedAccountID string
}

func New(resources store.ResourceStore) *IAMProvider {
	return &IAMProvider{resources: resources}
}

// ConfigureDeployerSeed enables idempotent deployer seeding on reset and
// post-restore hooks as well as startup. Call before serving requests.
func (p *IAMProvider) ConfigureDeployerSeed(enabled bool, accountID string) {
	if p == nil {
		return
	}
	p.seedDeployer = enabled
	p.seedAccountID = accountID
}

// Reset implements admin.Resetter. AWS-managed policies are a built-in
// catalog, so there is no seeded state to recreate beyond the opt-in deployer
// identity, which is recreated after the resource store has been wiped.
func (p *IAMProvider) Reset(ctx context.Context) {
	if p == nil || !p.seedDeployer {
		return
	}
	if _, err := p.SeedDeployer(ctx, p.seedAccountID); err != nil {
		slog.Warn("iam: reseed deployer failed", "err", err)
	}
}

// Name implements admin.PostRestoreHook.
func (p *IAMProvider) Name() string { return "iam-managed-policies" }

// OnRestore implements admin.PostRestoreHook. The managed policy catalog is
// process-wide reference data; when the deployer seed is enabled it is restored
// idempotently after state import/revert.
func (p *IAMProvider) OnRestore(ctx context.Context) error {
	if p == nil || !p.seedDeployer {
		return nil
	}
	_, err := p.SeedDeployer(ctx, p.seedAccountID)
	return err
}

// Routes returns handler registrations for both IAM and STS prefixes.
func (p *IAMProvider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		// Roles
		"IAM.CreateRole":                    p.CreateRole,
		"IAM.GetRole":                       p.GetRole,
		"IAM.DeleteRole":                    p.DeleteRole,
		"IAM.ListRoles":                     p.ListRoles,
		"IAM.UpdateRole":                    p.UpdateRole,
		"IAM.UpdateRoleDescription":         p.UpdateRoleDescription,
		"IAM.UpdateAssumeRolePolicy":        p.UpdateAssumeRolePolicy,
		"IAM.PutRolePermissionsBoundary":    p.PutRolePermissionsBoundary,
		"IAM.DeleteRolePermissionsBoundary": p.DeleteRolePermissionsBoundary,
		// Policies
		"IAM.CreatePolicy":          p.CreatePolicy,
		"IAM.GetPolicy":             p.GetPolicy,
		"IAM.DeletePolicy":          p.DeletePolicy,
		"IAM.ListPolicies":          p.ListPolicies,
		"IAM.ListEntitiesForPolicy": p.ListEntitiesForPolicy,
		// Role-policy attachments
		"IAM.AttachRolePolicy":         p.AttachRolePolicy,
		"IAM.DetachRolePolicy":         p.DetachRolePolicy,
		"IAM.ListAttachedRolePolicies": p.ListAttachedRolePolicies,
		"IAM.PutRolePolicy":            p.PutRolePolicy,
		"IAM.GetRolePolicy":            p.GetRolePolicy,
		"IAM.DeleteRolePolicy":         p.DeleteRolePolicy,
		"IAM.ListRolePolicies":         p.ListRolePolicies,
		// Users
		"IAM.CreateUser":                    p.CreateUser,
		"IAM.GetUser":                       p.GetUser,
		"IAM.DeleteUser":                    p.DeleteUser,
		"IAM.ListUsers":                     p.ListUsers,
		"IAM.UpdateUser":                    p.UpdateUser,
		"IAM.PutUserPermissionsBoundary":    p.PutUserPermissionsBoundary,
		"IAM.DeleteUserPermissionsBoundary": p.DeleteUserPermissionsBoundary,
		// User policy attachments
		"IAM.AttachUserPolicy":         p.AttachUserPolicy,
		"IAM.DetachUserPolicy":         p.DetachUserPolicy,
		"IAM.ListAttachedUserPolicies": p.ListAttachedUserPolicies,
		"IAM.PutUserPolicy":            p.PutUserPolicy,
		"IAM.GetUserPolicy":            p.GetUserPolicy,
		"IAM.DeleteUserPolicy":         p.DeleteUserPolicy,
		"IAM.ListUserPolicies":         p.ListUserPolicies,
		// User tags
		"IAM.TagUser":      p.TagUser,
		"IAM.UntagUser":    p.UntagUser,
		"IAM.ListUserTags": p.ListUserTags,
		// Access keys
		"IAM.CreateAccessKey": p.CreateAccessKey,
		"IAM.DeleteAccessKey": p.DeleteAccessKey,
		"IAM.ListAccessKeys":  p.ListAccessKeys,
		"IAM.UpdateAccessKey": p.UpdateAccessKey,
		// Tags
		"IAM.TagRole":      p.TagRole,
		"IAM.UntagRole":    p.UntagRole,
		"IAM.ListRoleTags": p.ListRoleTags,
		// Groups
		"IAM.CreateGroup":         p.CreateGroup,
		"IAM.GetGroup":            p.GetGroup,
		"IAM.DeleteGroup":         p.DeleteGroup,
		"IAM.ListGroups":          p.ListGroups,
		"IAM.AddUserToGroup":      p.AddUserToGroup,
		"IAM.RemoveUserFromGroup": p.RemoveUserFromGroup,
		"IAM.ListGroupsForUser":   p.ListGroupsForUser,
		// Group policy attachments
		"IAM.AttachGroupPolicy":         p.AttachGroupPolicy,
		"IAM.DetachGroupPolicy":         p.DetachGroupPolicy,
		"IAM.ListAttachedGroupPolicies": p.ListAttachedGroupPolicies,
		"IAM.PutGroupPolicy":            p.PutGroupPolicy,
		"IAM.GetGroupPolicy":            p.GetGroupPolicy,
		"IAM.DeleteGroupPolicy":         p.DeleteGroupPolicy,
		"IAM.ListGroupPolicies":         p.ListGroupPolicies,
		// Instance profiles
		"IAM.CreateInstanceProfile":         p.CreateInstanceProfile,
		"IAM.GetInstanceProfile":            p.GetInstanceProfile,
		"IAM.DeleteInstanceProfile":         p.DeleteInstanceProfile,
		"IAM.AddRoleToInstanceProfile":      p.AddRoleToInstanceProfile,
		"IAM.RemoveRoleFromInstanceProfile": p.RemoveRoleFromInstanceProfile,
		"IAM.ListInstanceProfiles":          p.ListInstanceProfiles,
		"IAM.ListInstanceProfilesForRole":   p.ListInstanceProfilesForRole,
		// Policy simulation
		"IAM.SimulatePrincipalPolicy": p.SimulatePrincipalPolicy,
		"IAM.SimulateCustomPolicy":    p.SimulateCustomPolicy,
		// Policy tags
		"IAM.TagPolicy":      p.TagPolicy,
		"IAM.UntagPolicy":    p.UntagPolicy,
		"IAM.ListPolicyTags": p.ListPolicyTags,
		// Instance-profile tags
		"IAM.TagInstanceProfile":      p.TagInstanceProfile,
		"IAM.UntagInstanceProfile":    p.UntagInstanceProfile,
		"IAM.ListInstanceProfileTags": p.ListInstanceProfileTags,
		// Service-linked roles
		"IAM.CreateServiceLinkedRole":            p.CreateServiceLinkedRole,
		"IAM.DeleteServiceLinkedRole":            p.DeleteServiceLinkedRole,
		"IAM.GetServiceLinkedRoleDeletionStatus": p.GetServiceLinkedRoleDeletionStatus,
		// Policy versioning (14.9)
		"IAM.CreatePolicyVersion":     p.CreatePolicyVersion,
		"IAM.GetPolicyVersion":        p.GetPolicyVersion,
		"IAM.DeletePolicyVersion":     p.DeletePolicyVersion,
		"IAM.ListPolicyVersions":      p.ListPolicyVersions,
		"IAM.SetDefaultPolicyVersion": p.SetDefaultPolicyVersion,
		// OIDC providers (14.10)
		"IAM.CreateOpenIDConnectProvider":             p.CreateOpenIDConnectProvider,
		"IAM.GetOpenIDConnectProvider":                p.GetOpenIDConnectProvider,
		"IAM.ListOpenIDConnectProviders":              p.ListOpenIDConnectProviders,
		"IAM.DeleteOpenIDConnectProvider":             p.DeleteOpenIDConnectProvider,
		"IAM.UpdateOpenIDConnectProviderThumbprint":   p.UpdateOpenIDConnectProviderThumbprint,
		"IAM.AddClientIDToOpenIDConnectProvider":      p.AddClientIDToOpenIDConnectProvider,
		"IAM.RemoveClientIDFromOpenIDConnectProvider": p.RemoveClientIDFromOpenIDConnectProvider,
		"IAM.TagOpenIDConnectProvider":                p.TagOpenIDConnectProvider,
		"IAM.UntagOpenIDConnectProvider":              p.UntagOpenIDConnectProvider,
		"IAM.ListOpenIDConnectProviderTags":           p.ListOpenIDConnectProviderTags,
		// Virtual MFA devices
		"IAM.CreateVirtualMFADevice": p.CreateVirtualMFADevice,
		"IAM.DeleteVirtualMFADevice": p.DeleteVirtualMFADevice,
		"IAM.ListVirtualMFADevices":  p.ListVirtualMFADevices,
		"IAM.EnableMFADevice":        p.EnableMFADevice,
		"IAM.DeactivateMFADevice":    p.DeactivateMFADevice,
		"IAM.ResyncMFADevice":        p.ResyncMFADevice,
		"IAM.ListMFADevices":         p.ListMFADevices,
		"IAM.TagMFADevice":           p.TagMFADevice,
		"IAM.UntagMFADevice":         p.UntagMFADevice,
		"IAM.ListMFADeviceTags":      p.ListMFADeviceTags,
	}
}

// ─── helpers ────────────────────────────────────────────────────────────────

func randID(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return strings.ToUpper(hex.EncodeToString(b))
}

const akAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567"

func randAccessKeyID() string {
	b := make([]byte, 16)
	rand.Read(b)
	out := make([]byte, 16)
	for i := range b {
		out[i] = akAlphabet[int(b[i])%len(akAlphabet)]
	}
	return "AKIA" + string(out)
}

func strParam(params map[string]any, key string) string {
	if v, ok := params[key]; ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}

func intParam(params map[string]any, key string) (int, bool) {
	v, ok := params[key]
	if !ok {
		return 0, false
	}
	switch n := v.(type) {
	case float64:
		return int(n), true
	case int:
		return n, true
	case int64:
		return int(n), true
	case string:
		var out int
		if _, err := fmt.Sscanf(n, "%d", &out); err == nil {
			return out, true
		}
	}
	return 0, false
}

// tagsFromParam accepts the two tag shapes the codecs produce: a []any of
// {Key,Value} objects (Query protocol) and a map (internal callers/tests).
func tagsFromParam(v any) map[string]string {
	out := map[string]string{}
	switch tags := v.(type) {
	case []any:
		for _, item := range tags {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			k, _ := m["Key"].(string)
			if k == "" {
				continue
			}
			val, _ := m["Value"].(string)
			out[k] = val
		}
	case []map[string]any:
		for _, m := range tags {
			k, _ := m["Key"].(string)
			if k == "" {
				continue
			}
			val, _ := m["Value"].(string)
			out[k] = val
		}
	case map[string]string:
		for k, val := range tags {
			out[k] = val
		}
	case map[string]any:
		for k, val := range tags {
			out[k] = fmt.Sprint(val)
		}
	}
	return out
}

func saveEntry(ctx context.Context, rs store.ResourceStore, account, resType, id string, data any) error {
	raw, err := json.Marshal(data)
	if err != nil {
		return err
	}
	entry := store.ResourceEntry{Type: resType, ID: id, Data: json.RawMessage(raw)}
	return rs.Upsert(ctx, account, store.GlobalRegion, entry)
}

func loadEntry(ctx context.Context, rs store.ResourceStore, account, resType, id string, out any) error {
	e, err := rs.Get(ctx, account, store.GlobalRegion, resType, id)
	if err != nil {
		return err
	}
	return json.Unmarshal(e.Data, out)
}

// createEntry inserts a new IAM entity. Unlike saveEntry it uses Create, so a
// duplicate name (the store key is the entity ARN) surfaces as
// store.ErrAlreadyExists instead of silently overwriting the first entity.
func createEntry(ctx context.Context, rs store.ResourceStore, account, resType, id string, data any) error {
	raw, err := json.Marshal(data)
	if err != nil {
		return err
	}
	entry := store.ResourceEntry{Type: resType, ID: id, Data: json.RawMessage(raw)}
	return rs.Create(ctx, account, store.GlobalRegion, entry)
}

// ─── Roles ───────────────────────────────────────────────────────────────────

type roleData struct {
	RoleName                 string            `json:"RoleName"`
	RoleID                   string            `json:"RoleId"`
	Arn                      string            `json:"Arn"`
	Path                     string            `json:"Path"`
	AssumeRolePolicyDocument string            `json:"AssumeRolePolicyDocument"`
	Description              string            `json:"Description"`
	MaxSessionDuration       int               `json:"MaxSessionDuration"`
	PermissionsBoundaryArn   string            `json:"PermissionsBoundaryArn,omitempty"`
	Tags                     map[string]string `json:"Tags"`
	CreateDate               time.Time         `json:"CreateDate"`
}

// iamPath normalizes the Path request parameter the way AWS does: a leading
// and trailing "/" ("" and "/" both mean the root path).
func iamPath(nr *model.NormalizedRequest) string {
	path, _ := nr.Params["Path"].(string)
	if path == "" {
		return "/"
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	if !strings.HasSuffix(path, "/") {
		path += "/"
	}
	return path
}

// iamEntityARN returns the ARN AWS would return for an IAM entity: the format
// ARN including the entity's path ("role/engineering/deploy").
func iamEntityARN(nr *model.NormalizedRequest, resourceType, path, name string) string {
	if path == "" || path == "/" {
		return nr.ResourceID(resourceType, name)
	}
	return nr.ResourceID(resourceType, strings.TrimPrefix(path, "/")+name)
}

// nameInUse reports whether an entity of resType already uses name. IAM names
// are unique per account regardless of the path the entity lives under, so a
// create under a different path is still EntityAlreadyExists.
func (p *IAMProvider) nameInUse(ctx context.Context, account, resType, field, name string) (bool, error) {
	entries, err := p.resources.List(ctx, account, store.GlobalRegion, resType, "")
	if err != nil {
		return false, err
	}
	for _, e := range entries {
		var m map[string]any
		if json.Unmarshal(e.Data, &m) != nil {
			continue
		}
		if s, _ := m[field].(string); s == name {
			return true, nil
		}
	}
	return false, nil
}

func (p *IAMProvider) CreateRole(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "RoleName")
	if name == "" {
		return nil, model.NewProviderError("ValidationError", "RoleName is required", 400)
	}
	assumeDoc := strParam(nr.Params, "AssumeRolePolicyDocument")
	if err := validateTrustPolicyDocument(assumeDoc); err != nil {
		return nil, model.NewProviderError("MalformedPolicyDocument", err.Error(), 400)
	}
	path := iamPath(nr)
	arn := iamEntityARN(nr, "iam-role", path, name)
	maxDur := 3600
	if v, ok := intParam(nr.Params, "MaxSessionDuration"); ok && v > 0 {
		maxDur = v
	}
	boundary := strParam(nr.Params, "PermissionsBoundary")
	if boundary != "" && !p.permissionsBoundaryExists(ctx, nr.AccountID, boundary) {
		return nil, model.NewProviderError("NoSuchEntity", "Policy "+boundary+" was not found", http.StatusNotFound)
	}
	r := roleData{
		RoleName:                 name,
		RoleID:                   "AROA" + randID(16),
		Arn:                      arn,
		Path:                     path,
		AssumeRolePolicyDocument: assumeDoc,
		Description:              strParam(nr.Params, "Description"),
		MaxSessionDuration:       maxDur,
		PermissionsBoundaryArn:   boundary,
		Tags:                     tagsFromParam(nr.Params["Tags"]),
		CreateDate:               clock.Now(),
	}
	if used, err := p.nameInUse(ctx, nr.AccountID, "iam_roles", "RoleName", name); err != nil {
		return nil, err
	} else if used {
		return nil, model.NewProviderError("EntityAlreadyExists", "Role with name "+name+" already exists.", 409)
	}
	if err := createEntry(ctx, p.resources, nr.AccountID, "iam_roles", arn, r); err != nil {
		if err == store.ErrAlreadyExists {
			return nil, model.NewProviderError("EntityAlreadyExists", "Role with name "+name+" already exists.", 409)
		}
		return nil, err
	}
	return provider.OK(map[string]any{"Role": roleMap(r, true)}), nil
}

// findRole resolves a role by bare RoleName or by ARN. IAM stores
// service-linked roles under arn:...:role/aws-service-role/<service>/<name>,
// so a bare-name lookup must fall back to scanning stored roles when the
// direct ARN key (built from arn:...:role/<name>) misses.
func (p *IAMProvider) findRole(ctx context.Context, nr *model.NormalizedRequest, nameOrArn string) (roleData, string, error) {
	if nameOrArn == "" {
		return roleData{}, "", model.NewProviderError("ValidationError", "RoleName is required", 400)
	}
	var r roleData
	if strings.HasPrefix(nameOrArn, "arn:") {
		if err := loadEntry(ctx, p.resources, nr.AccountID, "iam_roles", nameOrArn, &r); err == nil {
			return r, nameOrArn, nil
		}
		// A role created with a Path returns a path-bearing ARN while the
		// storage key stays the bare-name ARN; resolve it by scanning.
		entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_roles", "")
		if err != nil {
			return roleData{}, "", err
		}
		for _, e := range entries {
			var candidate roleData
			if json.Unmarshal(e.Data, &candidate) != nil {
				continue
			}
			if candidate.Arn == nameOrArn {
				return candidate, e.ID, nil
			}
		}
		return roleData{}, "", model.NewProviderError("NoSuchEntity", "Role not found: "+nameOrArn, http.StatusNotFound)
	}
	arn := nr.ResourceID("iam-role", nameOrArn)
	if err := loadEntry(ctx, p.resources, nr.AccountID, "iam_roles", arn, &r); err == nil {
		return r, arn, nil
	}
	entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_roles", "")
	if err != nil {
		return roleData{}, "", err
	}
	for _, e := range entries {
		var candidate roleData
		if json.Unmarshal(e.Data, &candidate) != nil {
			continue
		}
		if candidate.RoleName == nameOrArn {
			return candidate, e.ID, nil
		}
	}
	return roleData{}, "", model.NewProviderError("NoSuchEntity", "Role not found: "+nameOrArn, http.StatusNotFound)
}

// findUser resolves a user by bare name or ARN. Users created with a Path are
// stored under their path-bearing ARN, so a bare-name lookup falls back to a
// scan by UserName.
func (p *IAMProvider) findUser(ctx context.Context, nr *model.NormalizedRequest, nameOrArn string) (userData, string, error) {
	if nameOrArn == "" {
		return userData{}, "", model.NewProviderError("ValidationError", "UserName is required", http.StatusBadRequest)
	}
	var u userData
	key := nameOrArn
	if !strings.HasPrefix(key, "arn:") {
		key = nr.ResourceID("iam-user", nameOrArn)
	}
	if err := loadEntry(ctx, p.resources, nr.AccountID, "iam_users", key, &u); err == nil {
		return u, key, nil
	}
	entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_users", "")
	if err != nil {
		return userData{}, "", err
	}
	for _, e := range entries {
		var candidate userData
		if json.Unmarshal(e.Data, &candidate) != nil {
			continue
		}
		if candidate.UserName == nameOrArn || candidate.Arn == nameOrArn {
			return candidate, e.ID, nil
		}
	}
	return userData{}, "", model.NewProviderError("NoSuchEntity", "User not found: "+nameOrArn, http.StatusNotFound)
}

// findGroup resolves a group by bare name, path-qualified name or ARN.
func (p *IAMProvider) findGroup(ctx context.Context, nr *model.NormalizedRequest, nameOrArn string) (groupData, string, error) {
	if nameOrArn == "" {
		return groupData{}, "", model.NewProviderError("ValidationError", "GroupName is required", http.StatusBadRequest)
	}
	var g groupData
	if strings.HasPrefix(nameOrArn, "arn:") {
		if err := loadEntry(ctx, p.resources, nr.AccountID, "iam_groups", nameOrArn, &g); err == nil {
			return g, nameOrArn, nil
		}
	} else {
		key := nr.ResourceID("iam-group", nameOrArn)
		if err := loadEntry(ctx, p.resources, nr.AccountID, "iam_groups", key, &g); err == nil {
			return g, key, nil
		}
	}
	entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_groups", "")
	if err != nil {
		return groupData{}, "", err
	}
	for _, e := range entries {
		var candidate groupData
		if json.Unmarshal(e.Data, &candidate) != nil {
			continue
		}
		if candidate.GroupName == nameOrArn || candidate.Arn == nameOrArn {
			return candidate, e.ID, nil
		}
	}
	return groupData{}, "", model.NewProviderError("NoSuchEntity", "Group not found: "+nameOrArn, http.StatusNotFound)
}

// findInstanceProfile resolves an instance profile by bare name or ARN.
func (p *IAMProvider) findInstanceProfile(ctx context.Context, nr *model.NormalizedRequest, nameOrArn string) (instanceProfileData, string, error) {
	if nameOrArn == "" {
		return instanceProfileData{}, "", model.NewProviderError("ValidationError", "InstanceProfileName is required", http.StatusBadRequest)
	}
	var ip instanceProfileData
	key := nameOrArn
	if !strings.HasPrefix(key, "arn:") {
		key = nr.ResourceID("iam-instance-profile", nameOrArn)
	}
	if err := loadEntry(ctx, p.resources, nr.AccountID, "iam_instance_profiles", key, &ip); err == nil {
		return ip, key, nil
	}
	entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_instance_profiles", "")
	if err != nil {
		return instanceProfileData{}, "", err
	}
	for _, e := range entries {
		var candidate instanceProfileData
		if json.Unmarshal(e.Data, &candidate) != nil {
			continue
		}
		if candidate.InstanceProfileName == nameOrArn || candidate.Arn == nameOrArn {
			return candidate, e.ID, nil
		}
	}
	return instanceProfileData{}, "", model.NewProviderError("NoSuchEntity", "InstanceProfile not found: "+nameOrArn, http.StatusNotFound)
}

func (p *IAMProvider) GetRole(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	r, _, err := p.findRole(ctx, nr, strParam(nr.Params, "RoleName"))
	if err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"Role": roleMap(r, true)}), nil
}

func (p *IAMProvider) DeleteRole(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	role, arn, err := p.findRole(ctx, nr, strParam(nr.Params, "RoleName"))
	if err != nil {
		return nil, err
	}
	// Check for attached managed policies.
	attachments, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_attachments", arn)
	if err != nil {
		return nil, err
	}
	for _, e := range attachments {
		var d attachmentData
		if json.Unmarshal(e.Data, &d) == nil && d.RoleArn == arn {
			return nil, model.NewProviderError("DeleteConflict", "Cannot delete entity, must detach all policies first", 409)
		}
	}
	// Inline role policies must be deleted first.
	inlinePrefix := role.RoleName + "::"
	inlines, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_inline_policies", inlinePrefix)
	if err != nil {
		return nil, err
	}
	for _, e := range inlines {
		if !strings.HasPrefix(e.ID, inlinePrefix) {
			continue
		}
		var d inlinePolicyData
		if err := json.Unmarshal(e.Data, &d); err != nil {
			return nil, fmt.Errorf("corrupt role inline policy record %s: %w", e.ID, err)
		}
		if d.RoleName == "" || d.RoleName == role.RoleName {
			return nil, model.NewProviderError("DeleteConflict", "Cannot delete entity, must delete policies first.", 409)
		}
	}
	// A role still attached to an instance profile must be removed first.
	profiles, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_instance_profiles", "")
	if err != nil {
		return nil, err
	}
	for _, e := range profiles {
		var profile instanceProfileData
		if err := json.Unmarshal(e.Data, &profile); err != nil {
			return nil, fmt.Errorf("corrupt instance profile record %s: %w", e.ID, err)
		}
		for _, roleName := range profile.RoleNames {
			if roleName == role.RoleName {
				return nil, model.NewProviderError("DeleteConflict", "Cannot delete entity, must remove roles from instance profile first.", 409)
			}
		}
	}
	if err := p.resources.Delete(ctx, nr.AccountID, store.GlobalRegion, "iam_roles", arn); err != nil {
		if err == store.ErrNotFound {
			return nil, provider.StoreNotFoundStatusError(err, "NoSuchEntity", "Role not found", http.StatusNotFound)
		}
		return nil, err
	}
	return provider.OK(nil), nil
}

func (p *IAMProvider) ListRoles(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_roles", "")
	if err != nil {
		return nil, err
	}
	var roles []map[string]any
	for _, e := range entries {
		var r roleData
		if err := json.Unmarshal(e.Data, &r); err == nil {
			roles = append(roles, roleMap(r, false))
		}
	}
	if roles == nil {
		roles = []map[string]any{}
	}
	sort.Slice(roles, func(i, j int) bool {
		return fmt.Sprint(roles[i]["RoleName"]) < fmt.Sprint(roles[j]["RoleName"])
	})
	if pathPrefix, _ := nr.Params["PathPrefix"].(string); pathPrefix != "" {
		filtered := roles[:0]
		for _, r := range roles {
			if path, _ := r["Path"].(string); strings.HasPrefix(path, pathPrefix) {
				filtered = append(filtered, r)
			}
		}
		roles = filtered
	}
	maxItems := 100
	if v, ok := nr.Params["MaxItems"].(float64); ok && v > 0 {
		maxItems = int(v)
	}
	marker, _ := nr.Params["Marker"].(string)
	page, nextMarker, err := pagination.Paginate(roles, maxItems, marker, "ListRoles")
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: err.Error(), HTTPStatus: 400}
	}
	resp := map[string]any{"Roles": page, "IsTruncated": nextMarker != ""}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

// isServiceLinkedRole reports whether a role lives on the service-linked path.
// Service-linked roles can have their description and tags changed, but their
// permissions, trust policy and lifecycle belong to the linked service.
func isServiceLinkedRole(r roleData) bool {
	return strings.HasPrefix(r.Path, "/aws-service-role/") ||
		strings.Contains(r.Arn, ":role/aws-service-role/")
}

// unmodifiableEntityError is the refusal AWS returns when a caller tries to
// change a protected part of a service-linked role.
func unmodifiableEntityError(roleName string) *model.ProviderError {
	return model.NewProviderError("UnmodifiableEntity",
		fmt.Sprintf("Cannot perform the operation on the protected role '%s' - this role is only modifiable by AWS", roleName),
		http.StatusBadRequest)
}

func (p *IAMProvider) UpdateRole(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "RoleName")
	r, arn, err := p.findRole(ctx, nr, name)
	if err != nil {
		return nil, err
	}
	if _, ok := nr.Params["MaxSessionDuration"]; ok && isServiceLinkedRole(r) {
		return nil, unmodifiableEntityError(name)
	}
	if _, ok := nr.Params["Description"]; ok {
		r.Description = strParam(nr.Params, "Description")
	}
	if v, ok := intParam(nr.Params, "MaxSessionDuration"); ok && v > 0 {
		r.MaxSessionDuration = v
	}
	return provider.OK(nil), saveEntry(ctx, p.resources, nr.AccountID, "iam_roles", arn, r)
}

func (p *IAMProvider) UpdateRoleDescription(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "RoleName")
	r, arn, err := p.findRole(ctx, nr, name)
	if err != nil {
		return nil, err
	}
	r.Description = strParam(nr.Params, "Description")
	if err := saveEntry(ctx, p.resources, nr.AccountID, "iam_roles", arn, r); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"Role": roleMap(r, true)}), nil
}

// ListEntitiesForPolicy returns the groups, users and roles a policy is
// attached to, paginated consistently across the combined entity list.
func (p *IAMProvider) ListEntitiesForPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	policyArn := strParam(nr.Params, "PolicyArn")
	if policyArn == "" {
		return nil, model.NewProviderError("ValidationError", "PolicyArn is required", 400)
	}
	if _, ok := lookupManagedPolicy(policyArn); !ok {
		var pol policyData
		if err := loadEntry(ctx, p.resources, nr.AccountID, "iam_policies", policyArn, &pol); err != nil {
			return nil, provider.StoreNotFoundStatusError(err, "NoSuchEntity", "Policy not found", http.StatusNotFound)
		}
	}
	entityFilter := strParam(nr.Params, "EntityFilter")
	type policyEntity struct {
		kind string
		name string
		data map[string]any
	}
	var entities []policyEntity
	if entityFilter == "" || entityFilter == "Group" {
		entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_group_attachments", "")
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			var d attachmentData
			if err := json.Unmarshal(e.Data, &d); err != nil {
				return nil, fmt.Errorf("corrupt group attachment record %s: %w", e.ID, err)
			}
			if d.PolicyArn != policyArn {
				continue
			}
			var g groupData
			if err := loadEntry(ctx, p.resources, nr.AccountID, "iam_groups", d.RoleArn, &g); err != nil {
				if errors.Is(err, store.ErrNotFound) {
					continue
				}
				return nil, err
			}
			entities = append(entities, policyEntity{
				kind: "Group",
				name: g.GroupName,
				data: map[string]any{"GroupName": g.GroupName, "GroupId": g.GroupID},
			})
		}
	}
	if entityFilter == "" || entityFilter == "User" {
		entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_user_attachments", "")
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			var d attachmentData
			if err := json.Unmarshal(e.Data, &d); err != nil {
				return nil, fmt.Errorf("corrupt user attachment record %s: %w", e.ID, err)
			}
			if d.PolicyArn != policyArn {
				continue
			}
			var u userData
			if err := loadEntry(ctx, p.resources, nr.AccountID, "iam_users", d.RoleArn, &u); err != nil {
				if errors.Is(err, store.ErrNotFound) {
					continue
				}
				return nil, err
			}
			entities = append(entities, policyEntity{
				kind: "User",
				name: u.UserName,
				data: map[string]any{"UserName": u.UserName, "UserId": u.UserID},
			})
		}
	}
	if entityFilter == "" || entityFilter == "Role" {
		entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_attachments", "")
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			var d attachmentData
			if err := json.Unmarshal(e.Data, &d); err != nil {
				return nil, fmt.Errorf("corrupt role attachment record %s: %w", e.ID, err)
			}
			if d.PolicyArn != policyArn {
				continue
			}
			var r roleData
			if err := loadEntry(ctx, p.resources, nr.AccountID, "iam_roles", d.RoleArn, &r); err != nil {
				if errors.Is(err, store.ErrNotFound) {
					continue
				}
				return nil, err
			}
			entities = append(entities, policyEntity{
				kind: "Role",
				name: r.RoleName,
				data: map[string]any{"RoleName": r.RoleName, "RoleId": r.RoleID},
			})
		}
	}
	sort.SliceStable(entities, func(i, j int) bool {
		if entities[i].kind != entities[j].kind {
			return entities[i].kind < entities[j].kind
		}
		return entities[i].name < entities[j].name
	})
	maxItems := 100
	if v, ok := nr.Params["MaxItems"].(float64); ok && v > 0 {
		maxItems = int(v)
	}
	marker, _ := nr.Params["Marker"].(string)
	page, nextMarker, pgErr := pagination.Paginate(entities, maxItems, marker, "ListEntitiesForPolicy")
	if pgErr != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: pgErr.Error(), HTTPStatus: 400}
	}
	groups := []map[string]any{}
	users := []map[string]any{}
	roles := []map[string]any{}
	for _, ent := range page {
		switch ent.kind {
		case "Group":
			groups = append(groups, ent.data)
		case "User":
			users = append(users, ent.data)
		case "Role":
			roles = append(roles, ent.data)
		}
	}
	resp := map[string]any{
		"PolicyGroups": groups,
		"PolicyUsers":  users,
		"PolicyRoles":  roles,
		"IsTruncated":  nextMarker != "",
	}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

func (p *IAMProvider) UpdateAssumeRolePolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "RoleName")
	r, arn, err := p.findRole(ctx, nr, name)
	if err != nil {
		return nil, err
	}
	if isServiceLinkedRole(r) {
		return nil, unmodifiableEntityError(name)
	}
	doc := strParam(nr.Params, "PolicyDocument")
	if err := validateTrustPolicyDocument(doc); err != nil {
		return nil, model.NewProviderError("MalformedPolicyDocument", err.Error(), 400)
	}
	r.AssumeRolePolicyDocument = doc
	return provider.OK(nil), saveEntry(ctx, p.resources, nr.AccountID, "iam_roles", arn, r)
}

func (p *IAMProvider) PutRolePermissionsBoundary(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "RoleName")
	r, arn, err := p.findRole(ctx, nr, name)
	if err != nil {
		return nil, err
	}
	if isServiceLinkedRole(r) {
		return nil, unmodifiableEntityError(name)
	}
	boundary := strParam(nr.Params, "PermissionsBoundary")
	if !p.permissionsBoundaryExists(ctx, nr.AccountID, boundary) {
		return nil, model.NewProviderError("NoSuchEntity", "Policy "+boundary+" was not found", http.StatusNotFound)
	}
	r.PermissionsBoundaryArn = boundary
	return provider.OK(nil), saveEntry(ctx, p.resources, nr.AccountID, "iam_roles", arn, r)
}

func (p *IAMProvider) DeleteRolePermissionsBoundary(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "RoleName")
	r, arn, err := p.findRole(ctx, nr, name)
	if err != nil {
		return nil, err
	}
	if isServiceLinkedRole(r) {
		return nil, unmodifiableEntityError(name)
	}
	r.PermissionsBoundaryArn = ""
	return provider.OK(nil), saveEntry(ctx, p.resources, nr.AccountID, "iam_roles", arn, r)
}

func roleMap(r roleData, withTags bool) map[string]any {
	m := map[string]any{
		"RoleName":                 r.RoleName,
		"RoleId":                   r.RoleID,
		"Arn":                      r.Arn,
		"Path":                     r.Path,
		"AssumeRolePolicyDocument": r.AssumeRolePolicyDocument,
		"Description":              r.Description,
		"MaxSessionDuration":       r.MaxSessionDuration,
		"CreateDate":               r.CreateDate.UTC().Format(time.RFC3339),
	}
	if r.PermissionsBoundaryArn != "" {
		m["PermissionsBoundary"] = permissionsBoundaryMap(r.PermissionsBoundaryArn)
	}
	if withTags {
		m["Tags"] = tagsWire(r.Tags)
	}
	return m
}

func permissionsBoundaryMap(arn string) map[string]any {
	return map[string]any{
		"PermissionsBoundaryType": "PermissionsBoundaryPolicy",
		"PermissionsBoundaryArn":  arn,
	}
}

// ─── Policies ────────────────────────────────────────────────────────────────

type policyData struct {
	PolicyName      string            `json:"PolicyName"`
	PolicyID        string            `json:"PolicyId"`
	Arn             string            `json:"Arn"`
	Path            string            `json:"Path"`
	Description     string            `json:"Description"`
	Document        string            `json:"Document"`
	Tags            map[string]string `json:"Tags,omitempty"`
	CreateDate      time.Time         `json:"CreateDate"`
	UpdateDate      time.Time         `json:"UpdateDate"`
	AttachmentCount int               `json:"AttachmentCount"`
}

func (p *IAMProvider) CreatePolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "PolicyName")
	if name == "" {
		return nil, model.NewProviderError("ValidationError", "PolicyName is required", 400)
	}
	doc := strParam(nr.Params, "PolicyDocument")
	if err := validateIdentityPolicyDocument(doc); err != nil {
		return nil, model.NewProviderError("MalformedPolicyDocument", err.Error(), 400)
	}
	path := iamPath(nr)
	arn := iamEntityARN(nr, "iam-policy", path, name)
	now := clock.Now()
	pol := policyData{
		PolicyName:  name,
		PolicyID:    "ANPA" + randID(16),
		Arn:         arn,
		Path:        path,
		Description: strParam(nr.Params, "Description"),
		Document:    doc,
		Tags:        tagsFromParam(nr.Params["Tags"]),
		CreateDate:  now,
		UpdateDate:  now,
	}
	if used, err := p.nameInUse(ctx, nr.AccountID, "iam_policies", "PolicyName", name); err != nil {
		return nil, err
	} else if used {
		return nil, model.NewProviderError("EntityAlreadyExists",
			"A policy called "+name+" already exists. Duplicate names are not allowed.", 409)
	}
	if err := createEntry(ctx, p.resources, nr.AccountID, "iam_policies", arn, pol); err != nil {
		if err == store.ErrAlreadyExists {
			return nil, model.NewProviderError("EntityAlreadyExists",
				"A policy called "+name+" already exists. Duplicate names are not allowed.", 409)
		}
		return nil, err
	}
	if err := p.ensurePolicyVersionV1(ctx, nr.AccountID, pol); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"Policy": policyMap(pol, "v1", 0, true)}), nil
}

func (p *IAMProvider) GetPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "PolicyArn")
	if def, ok := lookupManagedPolicy(arn); ok {
		count, err := p.attachmentCount(ctx, nr.AccountID, def.ARN)
		if err != nil {
			return nil, err
		}
		return provider.OK(map[string]any{
			"Policy": managedPolicyWire(def, count),
		}), nil
	}
	var pol policyData
	if err := loadEntry(ctx, p.resources, nr.AccountID, "iam_policies", arn, &pol); err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "NoSuchEntity", "Policy not found", http.StatusNotFound)
	}
	if err := p.ensurePolicyVersionV1(ctx, nr.AccountID, pol); err != nil {
		return nil, err
	}
	versionID, err := p.defaultPolicyVersionID(ctx, arn)
	if err != nil {
		return nil, err
	}
	count, err := p.attachmentCount(ctx, nr.AccountID, arn)
	if err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{
		"Policy": policyMap(pol, versionID, count, true),
	}), nil
}

func (p *IAMProvider) DeletePolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "PolicyArn")
	if _, ok := lookupManagedPolicy(arn); ok {
		return nil, model.NewProviderError("AccessDenied", "Cannot delete an AWS managed policy: "+arn, 400)
	}
	var pol policyData
	if err := loadEntry(ctx, p.resources, nr.AccountID, "iam_policies", arn, &pol); err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "NoSuchEntity", "Policy not found", http.StatusNotFound)
	}
	count, err := p.attachmentCount(ctx, nr.AccountID, arn)
	if err != nil {
		return nil, err
	}
	if count > 0 {
		return nil, model.NewProviderError("DeleteConflict", "Cannot delete a policy attached to entities.", 409)
	}
	versionsBefore, err := p.resources.List(ctx, "", "", rtPolicyVersion, "")
	if err != nil {
		return nil, err
	}
	for _, e := range versionsBefore {
		if !strings.HasPrefix(e.ID, arn+"|") {
			continue
		}
		var v policyVersionData
		if err := json.Unmarshal(e.Data, &v); err != nil {
			return nil, fmt.Errorf("corrupt policy version record %s: %w", e.ID, err)
		}
		if !v.IsDefaultVersion {
			return nil, model.NewProviderError("DeleteConflict", "Cannot delete the policy because it has non-default versions.", 409)
		}
	}
	if err := p.resources.Delete(ctx, nr.AccountID, store.GlobalRegion, "iam_policies", arn); err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "NoSuchEntity", "Policy not found", http.StatusNotFound)
	}
	versions, err := p.resources.List(ctx, "", "", rtPolicyVersion, "")
	if err != nil {
		return nil, err
	}
	for _, e := range versions {
		if strings.HasPrefix(e.ID, arn+"|") {
			if err := p.resources.Delete(ctx, e.Account, e.Region, rtPolicyVersion, e.ID); err != nil && !errors.Is(err, store.ErrNotFound) {
				return nil, err
			}
		}
	}
	return provider.OK(nil), nil
}

func (p *IAMProvider) ListPolicies(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	scope := strings.ToLower(strParam(nr.Params, "Scope"))
	if scope == "" {
		scope = "all"
	}
	if scope != "all" && scope != "aws" && scope != "local" {
		return nil, model.NewProviderError("InvalidInput", "Invalid scope: "+scope, 400)
	}
	pathPrefix := strParam(nr.Params, "PathPrefix")
	if pathPrefix == "" {
		pathPrefix = "/"
	}
	onlyAttached := strParam(nr.Params, "OnlyAttached") == "true"

	var policies []map[string]any
	includeLocal := scope == "all" || scope == "local"
	includeAWS := scope == "all" || scope == "aws"
	counts, err := p.attachmentCounts(ctx, nr.AccountID)
	if err != nil {
		return nil, err
	}

	if includeLocal {
		entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_policies", "")
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			var pol policyData
			if err := json.Unmarshal(e.Data, &pol); err != nil {
				continue
			}
			// Ignore pre-catalog rows that mirrored an AWS-managed policy into
			// the account store.
			if isAWSManagedPolicyARN(pol.Arn) {
				continue
			}
			if !strings.HasPrefix(pol.Path, pathPrefix) {
				continue
			}
			count := counts[pol.Arn]
			if onlyAttached && count == 0 {
				continue
			}
			if err := p.ensurePolicyVersionV1(ctx, nr.AccountID, pol); err != nil {
				return nil, err
			}
			versionID, err := p.defaultPolicyVersionID(ctx, pol.Arn)
			if err != nil {
				return nil, err
			}
			policies = append(policies, policyMap(pol, versionID, count, false))
		}
	}
	if includeAWS {
		for _, def := range awsManagedPolicyCatalog {
			if !strings.HasPrefix(def.Path, pathPrefix) {
				continue
			}
			count := counts[def.ARN]
			if onlyAttached && count == 0 {
				continue
			}
			policies = append(policies, managedPolicyWire(def, count))
		}
	}
	if policies == nil {
		policies = []map[string]any{}
	}
	sort.Slice(policies, func(i, j int) bool {
		return fmt.Sprint(policies[i]["PolicyName"]) < fmt.Sprint(policies[j]["PolicyName"])
	})
	maxItems := 100
	if v, ok := nr.Params["MaxItems"].(float64); ok && v > 0 {
		maxItems = int(v)
	}
	marker, _ := nr.Params["Marker"].(string)
	page, nextMarker, err := pagination.Paginate(policies, maxItems, marker, "ListPolicies")
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: err.Error(), HTTPStatus: 400}
	}
	resp := map[string]any{"Policies": page, "IsTruncated": nextMarker != ""}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

// ─── Policy tags ─────────────────────────────────────────────────────────────

func (p *IAMProvider) loadPolicyForTags(ctx context.Context, nr *model.NormalizedRequest) (policyData, string, error) {
	arn := strParam(nr.Params, "PolicyArn")
	if arn == "" {
		return policyData{}, "", model.NewProviderError("ValidationError", "PolicyArn is required", 400)
	}
	if _, ok := lookupManagedPolicy(arn); ok {
		return policyData{}, "", model.NewProviderError("AccessDenied", "Cannot tag an AWS managed policy: "+arn, http.StatusBadRequest)
	}
	var pol policyData
	if err := loadEntry(ctx, p.resources, nr.AccountID, "iam_policies", arn, &pol); err != nil {
		return policyData{}, "", provider.StoreNotFoundStatusError(err, "NoSuchEntity", "Policy not found", http.StatusNotFound)
	}
	return pol, arn, nil
}

func (p *IAMProvider) TagPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	pol, arn, err := p.loadPolicyForTags(ctx, nr)
	if err != nil {
		return nil, err
	}
	if pol.Tags == nil {
		pol.Tags = map[string]string{}
	}
	for k, v := range tagsFromParam(nr.Params["Tags"]) {
		pol.Tags[k] = v
	}
	return provider.OK(nil), saveEntry(ctx, p.resources, nr.AccountID, "iam_policies", arn, pol)
}

func (p *IAMProvider) UntagPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	pol, arn, err := p.loadPolicyForTags(ctx, nr)
	if err != nil {
		return nil, err
	}
	keys := extractIAMTagKeys(nr.Params)
	if raw, ok := nr.Params["TagKeys"].([]any); ok {
		for _, k := range raw {
			if s, ok := k.(string); ok {
				keys = append(keys, s)
			}
		}
	}
	for _, k := range keys {
		delete(pol.Tags, k)
	}
	return provider.OK(nil), saveEntry(ctx, p.resources, nr.AccountID, "iam_policies", arn, pol)
}

func (p *IAMProvider) ListPolicyTags(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "PolicyArn")
	if arn == "" {
		return nil, model.NewProviderError("ValidationError", "PolicyArn is required", 400)
	}
	// AWS managed policies cannot carry customer tags; listing them is still a
	// valid, empty result (unlike tagging them).
	if _, ok := lookupManagedPolicy(arn); ok {
		return provider.OK(map[string]any{"Tags": []map[string]any{}, "IsTruncated": false}), nil
	}
	pol, _, err := p.loadPolicyForTags(ctx, nr)
	if err != nil {
		return nil, err
	}
	tags := tagsWire(pol.Tags)
	maxItems := 100
	if v, ok := nr.Params["MaxItems"].(float64); ok && v > 0 {
		maxItems = int(v)
	}
	marker, _ := nr.Params["Marker"].(string)
	page, nextMarker, pgErr := pagination.Paginate(tags, maxItems, marker, "ListPolicyTags")
	if pgErr != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: pgErr.Error(), HTTPStatus: 400}
	}
	resp := map[string]any{"Tags": page, "IsTruncated": nextMarker != ""}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

func (p *IAMProvider) attachmentCount(ctx context.Context, account, policyArn string) (int, error) {
	counts, err := p.attachmentCounts(ctx, account)
	if err != nil {
		return 0, err
	}
	return counts[policyArn], nil
}

func (p *IAMProvider) attachmentCounts(ctx context.Context, account string) (map[string]int, error) {
	counts := map[string]int{}
	for _, resType := range []string{"iam_attachments", "iam_user_attachments", "iam_group_attachments"} {
		entries, err := p.resources.List(ctx, account, store.GlobalRegion, resType, "")
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			var d attachmentData
			if err := json.Unmarshal(e.Data, &d); err != nil {
				return nil, fmt.Errorf("corrupt attachment record %s: %w", e.ID, err)
			}
			if d.PolicyArn != "" {
				counts[d.PolicyArn]++
			}
		}
	}
	return counts, nil
}

func policyMap(pol policyData, defaultVersionID string, attachmentCount int, withTags bool) map[string]any {
	m := map[string]any{
		"PolicyName":       pol.PolicyName,
		"PolicyId":         pol.PolicyID,
		"Arn":              pol.Arn,
		"Path":             pol.Path,
		"Description":      pol.Description,
		"AttachmentCount":  attachmentCount,
		"DefaultVersionId": defaultVersionID,
		"CreateDate":       pol.CreateDate.UTC().Format(time.RFC3339),
		"UpdateDate":       pol.UpdateDate.UTC().Format(time.RFC3339),
	}
	if withTags {
		m["Tags"] = tagsWire(pol.Tags)
	}
	return m
}

// ─── Role-policy attachments ──────────────────────────────────────────────────

type attachmentData struct {
	RoleArn   string `json:"RoleArn"`
	PolicyArn string `json:"PolicyArn"`
}

func attachKey(roleArn, policyArn string) string { return roleArn + "::" + policyArn }

func (p *IAMProvider) roleExists(ctx context.Context, account, roleARN string) bool {
	var r roleData
	return loadEntry(ctx, p.resources, account, "iam_roles", roleARN, &r) == nil
}

func (p *IAMProvider) permissionsBoundaryExists(ctx context.Context, account, policyARN string) bool {
	if policyARN == "" {
		return false
	}
	if _, ok := lookupManagedPolicy(policyARN); ok {
		return true
	}
	var pol policyData
	return loadEntry(ctx, p.resources, account, "iam_policies", policyARN, &pol) == nil
}

func policyNameForARN(policyArn string) string {
	if def, ok := lookupManagedPolicy(policyArn); ok {
		return def.PolicyName
	}
	parts := strings.Split(policyArn, "/")
	return parts[len(parts)-1]
}

// AttachRolePolicy validates both entities, is idempotent, and leaves the
// attachment count derived from the attachment rows (not stored on the policy).
func (p *IAMProvider) AttachRolePolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	roleName := strParam(nr.Params, "RoleName")
	policyArn := strParam(nr.Params, "PolicyArn")
	role, roleArn, err := p.findRole(ctx, nr, roleName)
	if err != nil {
		return nil, err
	}
	if isServiceLinkedRole(role) {
		return nil, unmodifiableEntityError(roleName)
	}
	if def, ok := lookupManagedPolicy(policyArn); ok {
		if !def.Attachable {
			return nil, model.NewProviderError("PolicyNotAttachable", "Policy is not attachable: "+policyArn, 400)
		}
	} else {
		var pol policyData
		if err := loadEntry(ctx, p.resources, nr.AccountID, "iam_policies", policyArn, &pol); err != nil {
			return nil, provider.StoreNotFoundStatusError(err, "NoSuchEntity", "Policy not found", http.StatusNotFound)
		}
	}
	d := attachmentData{RoleArn: roleArn, PolicyArn: policyArn}
	_ = saveEntry(ctx, p.resources, nr.AccountID, "iam_attachments", attachKey(roleArn, policyArn), d)
	return provider.OK(nil), nil
}

func (p *IAMProvider) DetachRolePolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	roleName := strParam(nr.Params, "RoleName")
	policyArn := strParam(nr.Params, "PolicyArn")
	role, roleArn, err := p.findRole(ctx, nr, roleName)
	if err != nil {
		return nil, err
	}
	if isServiceLinkedRole(role) {
		return nil, unmodifiableEntityError(roleName)
	}
	if _, ok := lookupManagedPolicy(policyArn); !ok {
		var pol policyData
		if err := loadEntry(ctx, p.resources, nr.AccountID, "iam_policies", policyArn, &pol); err != nil {
			return nil, provider.StoreNotFoundStatusError(err, "NoSuchEntity", "Policy not found", http.StatusNotFound)
		}
	}
	_ = p.resources.Delete(ctx, nr.AccountID, store.GlobalRegion, "iam_attachments", attachKey(roleArn, policyArn))
	return provider.OK(nil), nil
}

func (p *IAMProvider) ListAttachedRolePolicies(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	roleName := strParam(nr.Params, "RoleName")
	_, roleArn, err := p.findRole(ctx, nr, roleName)
	if err != nil {
		return nil, err
	}
	prefix := roleArn + "::"
	entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_attachments", prefix)
	if err != nil {
		return nil, err
	}
	var attached []map[string]any
	for _, e := range entries {
		if !strings.HasPrefix(e.ID, prefix) {
			continue
		}
		var d attachmentData
		if err := json.Unmarshal(e.Data, &d); err == nil && d.RoleArn == roleArn {
			attached = append(attached, map[string]any{
				"PolicyName": policyNameForARN(d.PolicyArn),
				"PolicyArn":  d.PolicyArn,
			})
		}
	}
	if attached == nil {
		attached = []map[string]any{}
	}
	maxItems := 100
	if v, ok := nr.Params["MaxItems"].(float64); ok && v > 0 {
		maxItems = int(v)
	}
	marker, _ := nr.Params["Marker"].(string)
	page, nextMarker, err := pagination.Paginate(attached, maxItems, marker, "ListAttachedRolePolicies")
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: err.Error(), HTTPStatus: 400}
	}
	resp := map[string]any{"AttachedPolicies": page, "IsTruncated": nextMarker != ""}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

// Inline role policies.
type inlinePolicyData struct {
	RoleName       string `json:"RoleName"`
	PolicyName     string `json:"PolicyName"`
	PolicyDocument string `json:"PolicyDocument"`
}

func (p *IAMProvider) PutRolePolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	roleName := strParam(nr.Params, "RoleName")
	policyName := strParam(nr.Params, "PolicyName")
	role, _, err := p.findRole(ctx, nr, roleName)
	if err != nil {
		return nil, err
	}
	if isServiceLinkedRole(role) {
		return nil, unmodifiableEntityError(roleName)
	}
	doc := strParam(nr.Params, "PolicyDocument")
	if err := validateIdentityPolicyDocument(doc); err != nil {
		return nil, model.NewProviderError("MalformedPolicyDocument", err.Error(), 400)
	}
	d := inlinePolicyData{RoleName: roleName, PolicyName: policyName, PolicyDocument: doc}
	_ = saveEntry(ctx, p.resources, nr.AccountID, "iam_inline_policies", roleName+"::"+policyName, d)
	return provider.OK(nil), nil
}

func (p *IAMProvider) GetRolePolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	roleName := strParam(nr.Params, "RoleName")
	policyName := strParam(nr.Params, "PolicyName")
	var d inlinePolicyData
	if err := loadEntry(ctx, p.resources, nr.AccountID, "iam_inline_policies", roleName+"::"+policyName, &d); err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "NoSuchEntity", "Policy not found", http.StatusNotFound)
	}
	return provider.OK(map[string]any{
		"RoleName":       roleName,
		"PolicyName":     policyName,
		"PolicyDocument": d.PolicyDocument,
	}), nil
}

func (p *IAMProvider) DeleteRolePolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	roleName := strParam(nr.Params, "RoleName")
	policyName := strParam(nr.Params, "PolicyName")
	role, _, err := p.findRole(ctx, nr, roleName)
	if err != nil {
		return nil, err
	}
	if isServiceLinkedRole(role) {
		return nil, unmodifiableEntityError(roleName)
	}
	_ = p.resources.Delete(ctx, nr.AccountID, store.GlobalRegion, "iam_inline_policies", roleName+"::"+policyName)
	return provider.OK(nil), nil
}

func (p *IAMProvider) ListRolePolicies(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	roleName := strParam(nr.Params, "RoleName")
	prefix := roleName + "::"
	entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_inline_policies", prefix)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range entries {
		if !strings.HasPrefix(e.ID, prefix) {
			continue
		}
		var d inlinePolicyData
		if err := json.Unmarshal(e.Data, &d); err == nil && (d.RoleName == "" || d.RoleName == roleName) {
			names = append(names, d.PolicyName)
		}
	}
	if names == nil {
		names = []string{}
	}
	maxItems := 100
	if v, ok := nr.Params["MaxItems"].(float64); ok && v > 0 {
		maxItems = int(v)
	}
	marker, _ := nr.Params["Marker"].(string)
	page, nextMarker, err := pagination.Paginate(names, maxItems, marker, "ListRolePolicies")
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: err.Error(), HTTPStatus: 400}
	}
	resp := map[string]any{"PolicyNames": page, "IsTruncated": nextMarker != ""}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

// ─── Users ────────────────────────────────────────────────────────────────────

type userData struct {
	UserName               string            `json:"UserName"`
	UserID                 string            `json:"UserID"`
	Arn                    string            `json:"Arn"`
	Path                   string            `json:"Path"`
	PermissionsBoundaryArn string            `json:"PermissionsBoundaryArn,omitempty"`
	Tags                   map[string]string `json:"Tags"`
	CreateDate             time.Time         `json:"CreateDate"`
}

func (p *IAMProvider) CreateUser(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "UserName")
	if name == "" {
		return nil, model.NewProviderError("ValidationError", "UserName is required", 400)
	}
	path := iamPath(nr)
	arn := iamEntityARN(nr, "iam-user", path, name)
	boundary := strParam(nr.Params, "PermissionsBoundary")
	if boundary != "" && !p.permissionsBoundaryExists(ctx, nr.AccountID, boundary) {
		return nil, model.NewProviderError("NoSuchEntity", "Policy "+boundary+" was not found", http.StatusNotFound)
	}
	u := userData{
		UserName:               name,
		UserID:                 "AIDA" + randID(16),
		Arn:                    arn,
		Path:                   path,
		PermissionsBoundaryArn: boundary,
		Tags:                   tagsFromParam(nr.Params["Tags"]),
		CreateDate:             clock.Now(),
	}
	if used, err := p.nameInUse(ctx, nr.AccountID, "iam_users", "UserName", name); err != nil {
		return nil, err
	} else if used {
		return nil, model.NewProviderError("EntityAlreadyExists", "User with name "+name+" already exists.", 409)
	}
	if err := createEntry(ctx, p.resources, nr.AccountID, "iam_users", arn, u); err != nil {
		if err == store.ErrAlreadyExists {
			return nil, model.NewProviderError("EntityAlreadyExists", "User with name "+name+" already exists.", 409)
		}
		return nil, err
	}
	return provider.OK(map[string]any{"User": userMap(u, true)}), nil
}

func (p *IAMProvider) GetUser(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "UserName")
	if name == "" {
		// GetUser with no UserName returns the caller's identity.
		return provider.OK(map[string]any{"User": map[string]any{
			"UserName":   "root",
			"UserId":     nr.AccountID,
			"Arn":        nr.ResourceID("iam-root", ""),
			"Path":       "/",
			"CreateDate": clock.Now().UTC().Format(time.RFC3339),
		}}), nil
	}
	u, _, err := p.findUser(ctx, nr, name)
	if err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"User": userMap(u, true)}), nil
}

func (p *IAMProvider) DeleteUser(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "UserName")
	_, arn, err := p.findUser(ctx, nr, name)
	if err != nil {
		return nil, err
	}
	// Check for attached managed policies
	attachments, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_user_attachments", arn)
	if err != nil {
		return nil, err
	}
	if len(attachments) > 0 {
		return nil, model.NewProviderError("DeleteConflict", "Cannot delete entity, must detach all policies first", 409)
	}
	// Inline user policies must be deleted first.
	inlinePrefix := name + "::"
	inlines, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_user_inline_policies", inlinePrefix)
	if err != nil {
		return nil, err
	}
	for _, e := range inlines {
		if !strings.HasPrefix(e.ID, inlinePrefix) {
			continue
		}
		var d inlinePolicyData
		if err := json.Unmarshal(e.Data, &d); err != nil {
			return nil, fmt.Errorf("corrupt user inline policy record %s: %w", e.ID, err)
		}
		if d.RoleName == "" || d.RoleName == name {
			return nil, model.NewProviderError("DeleteConflict", "Cannot delete entity, must delete policies first.", 409)
		}
	}
	// Group memberships must be removed first.
	memberships, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_group_members", "")
	if err != nil {
		return nil, err
	}
	for _, e := range memberships {
		var m groupMembershipData
		if json.Unmarshal(e.Data, &m) == nil && m.UserName == name {
			return nil, model.NewProviderError("DeleteConflict", "Cannot delete entity, must remove user from all groups first.", 409)
		}
	}
	// Check for access keys
	allKeys, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_access_keys", "")
	if err != nil {
		return nil, err
	}
	for _, e := range allKeys {
		var ak accessKeyData
		if json.Unmarshal(e.Data, &ak) == nil && ak.UserName == name {
			return nil, model.NewProviderError("DeleteConflict", "Cannot delete entity, must delete access keys first", 409)
		}
	}
	// Enabled virtual MFA devices must be deactivated/deleted first. Coordinate
	// with MFA mutations so an EnableMFADevice cannot race user deletion.
	p.mfaMu.Lock()
	defer p.mfaMu.Unlock()
	mfaEntries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, rtVirtualMFADevice, "")
	if err != nil {
		return nil, err
	}
	for _, e := range mfaEntries {
		var device virtualMFADeviceData
		if json.Unmarshal(e.Data, &device) == nil && device.UserName == name {
			return nil, model.NewProviderError("DeleteConflict", "Cannot delete entity, must delete MFA device first.", 409)
		}
	}
	_ = p.resources.Delete(ctx, nr.AccountID, store.GlobalRegion, "iam_users", arn)
	return provider.OK(nil), nil
}

func (p *IAMProvider) ListUsers(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_users", "")
	if err != nil {
		return nil, err
	}
	var users []map[string]any
	for _, e := range entries {
		var u userData
		if err := json.Unmarshal(e.Data, &u); err == nil {
			users = append(users, userMap(u, false))
		}
	}
	if users == nil {
		users = []map[string]any{}
	}
	maxItems := 100
	if v, ok := nr.Params["MaxItems"].(float64); ok && v > 0 {
		maxItems = int(v)
	}
	marker, _ := nr.Params["Marker"].(string)
	page, nextMarker, err := pagination.Paginate(users, maxItems, marker, "ListUsers")
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: err.Error(), HTTPStatus: 400}
	}
	resp := map[string]any{"Users": page, "IsTruncated": nextMarker != ""}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

func userMap(u userData, withTags bool) map[string]any {
	m := map[string]any{
		"UserName":   u.UserName,
		"UserId":     u.UserID,
		"Arn":        u.Arn,
		"Path":       u.Path,
		"CreateDate": u.CreateDate.UTC().Format(time.RFC3339),
	}
	if u.PermissionsBoundaryArn != "" {
		m["PermissionsBoundary"] = permissionsBoundaryMap(u.PermissionsBoundaryArn)
	}
	if withTags {
		m["Tags"] = tagsWire(u.Tags)
	}
	return m
}

func tagsWire(tags map[string]string) []map[string]any {
	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]map[string]any, 0, len(keys))
	for _, k := range keys {
		out = append(out, map[string]any{"Key": k, "Value": tags[k]})
	}
	return out
}

// ─── Access keys ─────────────────────────────────────────────────────────────

type accessKeyData struct {
	AccessKeyID     string    `json:"AccessKeyId"`
	SecretAccessKey string    `json:"SecretAccessKey"`
	UserName        string    `json:"UserName"`
	Status          string    `json:"Status"`
	CreateDate      time.Time `json:"CreateDate"`
}

func (p *IAMProvider) CreateAccessKey(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	userName := strParam(nr.Params, "UserName")
	if userName == "" {
		// AWS infers the calling principal when UserName is omitted. The
		// emulator's default identity is the account root, which always exists.
		userName = "root"
	} else {
		if _, _, err := p.findUser(ctx, nr, userName); err != nil {
			if isNoSuchEntityError(err) {
				return nil, model.NewProviderError("NoSuchEntity",
					"The user with name "+userName+" cannot be found.", http.StatusNotFound)
			}
			return nil, err
		}
	}
	// AWS allows at most two access keys per user (AccessKeysPerUser quota); a
	// third CreateAccessKey is LimitExceeded, not a silently larger set.
	entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_access_keys", "")
	if err != nil {
		return nil, err
	}
	count := 0
	for _, e := range entries {
		var ak accessKeyData
		if json.Unmarshal(e.Data, &ak) == nil && ak.UserName == userName {
			count++
		}
	}
	if count >= 2 {
		return nil, model.NewProviderError("LimitExceeded",
			"Cannot exceed quota for AccessKeysPerUser: 2", http.StatusConflict)
	}
	keyID := randAccessKeyID()
	secret := randID(20)
	ak := accessKeyData{
		AccessKeyID:     keyID,
		SecretAccessKey: secret,
		UserName:        userName,
		Status:          "Active",
		CreateDate:      clock.Now(),
	}
	_ = saveEntry(ctx, p.resources, nr.AccountID, "iam_access_keys", keyID, ak)
	return provider.OK(map[string]any{"AccessKey": map[string]any{
		"AccessKeyId":     ak.AccessKeyID,
		"SecretAccessKey": ak.SecretAccessKey,
		"UserName":        ak.UserName,
		"Status":          ak.Status,
		"CreateDate":      ak.CreateDate.UTC().Format(time.RFC3339),
	}}), nil
}

func (p *IAMProvider) DeleteAccessKey(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	keyID := strParam(nr.Params, "AccessKeyId")
	_ = p.resources.Delete(ctx, nr.AccountID, store.GlobalRegion, "iam_access_keys", keyID)
	return provider.OK(nil), nil
}

func (p *IAMProvider) ListAccessKeys(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	userName := strParam(nr.Params, "UserName")
	entries, _ := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_access_keys", "")
	var keys []map[string]any
	for _, e := range entries {
		var ak accessKeyData
		if err := json.Unmarshal(e.Data, &ak); err == nil {
			if userName == "" || ak.UserName == userName {
				keys = append(keys, map[string]any{
					"AccessKeyId": ak.AccessKeyID,
					"UserName":    ak.UserName,
					"Status":      ak.Status,
					"CreateDate":  ak.CreateDate.UTC().Format(time.RFC3339),
				})
			}
		}
	}
	if keys == nil {
		keys = []map[string]any{}
	}
	maxItems := 100
	if v, ok := nr.Params["MaxItems"].(float64); ok && v > 0 {
		maxItems = int(v)
	}
	marker, _ := nr.Params["Marker"].(string)
	page, nextMarker, err := pagination.Paginate(keys, maxItems, marker, "ListAccessKeys")
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: err.Error(), HTTPStatus: 400}
	}
	resp := map[string]any{"AccessKeyMetadata": page, "IsTruncated": nextMarker != ""}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

// ─── Tags ─────────────────────────────────────────────────────────────────────

func (p *IAMProvider) TagRole(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	roleName := strParam(nr.Params, "RoleName")
	r, arn, err := p.findRole(ctx, nr, roleName)
	if err != nil {
		return nil, err
	}
	if r.Tags == nil {
		r.Tags = map[string]string{}
	}
	for k, v := range tagsFromParam(nr.Params["Tags"]) {
		r.Tags[k] = v
	}
	return provider.OK(nil), saveEntry(ctx, p.resources, nr.AccountID, "iam_roles", arn, r)
}

func (p *IAMProvider) UntagRole(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	roleName := strParam(nr.Params, "RoleName")
	r, arn, err := p.findRole(ctx, nr, roleName)
	if err != nil {
		return nil, err
	}
	if keys, ok := nr.Params["TagKeys"].([]any); ok {
		for _, k := range keys {
			delete(r.Tags, fmt.Sprintf("%v", k))
		}
	}
	return provider.OK(nil), saveEntry(ctx, p.resources, nr.AccountID, "iam_roles", arn, r)
}

func (p *IAMProvider) ListRoleTags(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	roleName := strParam(nr.Params, "RoleName")
	r, _, err := p.findRole(ctx, nr, roleName)
	if err != nil {
		return nil, err
	}
	var tags []map[string]any
	for k, v := range r.Tags {
		tags = append(tags, map[string]any{"Key": k, "Value": v})
	}
	if tags == nil {
		tags = []map[string]any{}
	}
	maxItems := 100
	if v, ok := nr.Params["MaxItems"].(float64); ok && v > 0 {
		maxItems = int(v)
	}
	marker, _ := nr.Params["Marker"].(string)
	page, nextMarker, err := pagination.Paginate(tags, maxItems, marker, "ListRoleTags")
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: err.Error(), HTTPStatus: 400}
	}
	resp := map[string]any{"Tags": page, "IsTruncated": nextMarker != ""}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

// ─── STS ─────────────────────────────────────────────────────────────────────

// ─── UpdateUser ───────────────────────────────────────────────────────────────

func (p *IAMProvider) UpdateUser(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "UserName")
	u, arn, err := p.findUser(ctx, nr, name)
	if err != nil {
		return nil, err
	}
	if newName := strParam(nr.Params, "NewUserName"); newName != "" {
		_ = p.resources.Delete(ctx, nr.AccountID, store.GlobalRegion, "iam_users", arn)
		u.UserName = newName
		u.Arn = iamEntityARN(nr, "iam-user", u.Path, newName)
		_ = saveEntry(ctx, p.resources, nr.AccountID, "iam_users", u.Arn, u)
	}
	return provider.OK(nil), nil
}

func (p *IAMProvider) PutUserPermissionsBoundary(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	u, arn, err := p.findUser(ctx, nr, strParam(nr.Params, "UserName"))
	if err != nil {
		return nil, err
	}
	boundary := strParam(nr.Params, "PermissionsBoundary")
	if !p.permissionsBoundaryExists(ctx, nr.AccountID, boundary) {
		return nil, model.NewProviderError("NoSuchEntity", "Policy "+boundary+" was not found", http.StatusNotFound)
	}
	u.PermissionsBoundaryArn = boundary
	return provider.OK(nil), saveEntry(ctx, p.resources, nr.AccountID, "iam_users", arn, u)
}

func (p *IAMProvider) DeleteUserPermissionsBoundary(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	u, arn, err := p.findUser(ctx, nr, strParam(nr.Params, "UserName"))
	if err != nil {
		return nil, err
	}
	u.PermissionsBoundaryArn = ""
	return provider.OK(nil), saveEntry(ctx, p.resources, nr.AccountID, "iam_users", arn, u)
}

// ─── User policy attachments ──────────────────────────────────────────────────

func (p *IAMProvider) AttachUserPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	userName := strParam(nr.Params, "UserName")
	policyArn := strParam(nr.Params, "PolicyArn")
	_, userArn, err := p.findUser(ctx, nr, userName)
	if err != nil {
		return nil, err
	}
	d := attachmentData{RoleArn: userArn, PolicyArn: policyArn}
	_ = saveEntry(ctx, p.resources, nr.AccountID, "iam_user_attachments", attachKey(userArn, policyArn), d)
	return provider.OK(nil), nil
}

func (p *IAMProvider) DetachUserPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	userName := strParam(nr.Params, "UserName")
	policyArn := strParam(nr.Params, "PolicyArn")
	_, userArn, err := p.findUser(ctx, nr, userName)
	if err != nil {
		return nil, err
	}
	_ = p.resources.Delete(ctx, nr.AccountID, store.GlobalRegion, "iam_user_attachments", attachKey(userArn, policyArn))
	return provider.OK(nil), nil
}

func (p *IAMProvider) ListAttachedUserPolicies(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	userName := strParam(nr.Params, "UserName")
	_, userArn, err := p.findUser(ctx, nr, userName)
	if err != nil {
		return nil, err
	}
	prefix := userArn + "::"
	entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_user_attachments", prefix)
	if err != nil {
		return nil, err
	}
	var attached []map[string]any
	for _, e := range entries {
		if !strings.HasPrefix(e.ID, prefix) {
			continue
		}
		var d attachmentData
		if err := json.Unmarshal(e.Data, &d); err == nil && d.RoleArn == userArn {
			attached = append(attached, map[string]any{
				"PolicyName": policyNameForARN(d.PolicyArn),
				"PolicyArn":  d.PolicyArn,
			})
		}
	}
	if attached == nil {
		attached = []map[string]any{}
	}
	maxItems := 100
	if v, ok := nr.Params["MaxItems"].(float64); ok && v > 0 {
		maxItems = int(v)
	}
	marker, _ := nr.Params["Marker"].(string)
	page, nextMarker, err := pagination.Paginate(attached, maxItems, marker, "ListAttachedUserPolicies")
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: err.Error(), HTTPStatus: 400}
	}
	resp := map[string]any{"AttachedPolicies": page, "IsTruncated": nextMarker != ""}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

func (p *IAMProvider) PutUserPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	userName := strParam(nr.Params, "UserName")
	policyName := strParam(nr.Params, "PolicyName")
	doc := strParam(nr.Params, "PolicyDocument")
	if err := validateIdentityPolicyDocument(doc); err != nil {
		return nil, model.NewProviderError("MalformedPolicyDocument", err.Error(), 400)
	}
	d := inlinePolicyData{RoleName: userName, PolicyName: policyName, PolicyDocument: doc}
	_ = saveEntry(ctx, p.resources, nr.AccountID, "iam_user_inline_policies", userName+"::"+policyName, d)
	return provider.OK(nil), nil
}

func (p *IAMProvider) GetUserPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	userName := strParam(nr.Params, "UserName")
	policyName := strParam(nr.Params, "PolicyName")
	var d inlinePolicyData
	if err := loadEntry(ctx, p.resources, nr.AccountID, "iam_user_inline_policies", userName+"::"+policyName, &d); err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "NoSuchEntity", "Policy not found", http.StatusNotFound)
	}
	return provider.OK(map[string]any{
		"UserName":       userName,
		"PolicyName":     policyName,
		"PolicyDocument": d.PolicyDocument,
	}), nil
}

func (p *IAMProvider) DeleteUserPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	userName := strParam(nr.Params, "UserName")
	policyName := strParam(nr.Params, "PolicyName")
	_ = p.resources.Delete(ctx, nr.AccountID, store.GlobalRegion, "iam_user_inline_policies", userName+"::"+policyName)
	return provider.OK(nil), nil
}

func (p *IAMProvider) ListUserPolicies(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	userName := strParam(nr.Params, "UserName")
	prefix := userName + "::"
	entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_user_inline_policies", prefix)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range entries {
		if !strings.HasPrefix(e.ID, prefix) {
			continue
		}
		var d inlinePolicyData
		if err := json.Unmarshal(e.Data, &d); err == nil && (d.RoleName == "" || d.RoleName == userName) {
			names = append(names, d.PolicyName)
		}
	}
	if names == nil {
		names = []string{}
	}
	maxItems := 100
	if v, ok := nr.Params["MaxItems"].(float64); ok && v > 0 {
		maxItems = int(v)
	}
	marker, _ := nr.Params["Marker"].(string)
	page, nextMarker, err := pagination.Paginate(names, maxItems, marker, "ListUserPolicies")
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: err.Error(), HTTPStatus: 400}
	}
	resp := map[string]any{"PolicyNames": page, "IsTruncated": nextMarker != ""}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

// ─── User tags ────────────────────────────────────────────────────────────────

func (p *IAMProvider) TagUser(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	u, arn, err := p.findUser(ctx, nr, strParam(nr.Params, "UserName"))
	if err != nil {
		return nil, err
	}
	if u.Tags == nil {
		u.Tags = map[string]string{}
	}
	for k, v := range tagsFromParam(nr.Params["Tags"]) {
		u.Tags[k] = v
	}
	return provider.OK(nil), saveEntry(ctx, p.resources, nr.AccountID, "iam_users", arn, u)
}

func (p *IAMProvider) UntagUser(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	u, arn, err := p.findUser(ctx, nr, strParam(nr.Params, "UserName"))
	if err != nil {
		return nil, err
	}
	if keys, ok := nr.Params["TagKeys"].([]any); ok {
		for _, k := range keys {
			delete(u.Tags, fmt.Sprintf("%v", k))
		}
	}
	return provider.OK(nil), saveEntry(ctx, p.resources, nr.AccountID, "iam_users", arn, u)
}

func (p *IAMProvider) ListUserTags(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	userName := strParam(nr.Params, "UserName")
	u, _, err := p.findUser(ctx, nr, userName)
	if err != nil {
		return nil, err
	}
	var tags []map[string]any
	for k, v := range u.Tags {
		tags = append(tags, map[string]any{"Key": k, "Value": v})
	}
	if tags == nil {
		tags = []map[string]any{}
	}
	maxItems := 100
	if v, ok := nr.Params["MaxItems"].(float64); ok && v > 0 {
		maxItems = int(v)
	}
	marker, _ := nr.Params["Marker"].(string)
	page, nextMarker, err := pagination.Paginate(tags, maxItems, marker, "ListUserTags")
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: err.Error(), HTTPStatus: 400}
	}
	resp := map[string]any{"Tags": page, "IsTruncated": nextMarker != ""}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

// ─── UpdateAccessKey ──────────────────────────────────────────────────────────

func (p *IAMProvider) UpdateAccessKey(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	keyID := strParam(nr.Params, "AccessKeyId")
	status := strParam(nr.Params, "Status")
	var ak accessKeyData
	if err := loadEntry(ctx, p.resources, nr.AccountID, "iam_access_keys", keyID, &ak); err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "NoSuchEntity", "AccessKey not found", http.StatusNotFound)
	}
	if status != "" {
		ak.Status = status
	}
	_ = saveEntry(ctx, p.resources, nr.AccountID, "iam_access_keys", keyID, ak)
	return provider.OK(nil), nil
}

// ─── Groups ───────────────────────────────────────────────────────────────────

type groupData struct {
	GroupName  string    `json:"GroupName"`
	GroupID    string    `json:"GroupId"`
	Arn        string    `json:"Arn"`
	Path       string    `json:"Path"`
	CreateDate time.Time `json:"CreateDate"`
}

type groupMembershipData struct {
	GroupName string `json:"GroupName"`
	UserName  string `json:"UserName"`
}

func (p *IAMProvider) CreateGroup(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "GroupName")
	if name == "" {
		return nil, model.NewProviderError("ValidationError", "GroupName is required", 400)
	}
	path := iamPath(nr)
	arn := iamEntityARN(nr, "iam-group", path, name)
	g := groupData{
		GroupName:  name,
		GroupID:    "AGPA" + randID(16),
		Arn:        arn,
		Path:       path,
		CreateDate: clock.Now(),
	}
	if used, err := p.nameInUse(ctx, nr.AccountID, "iam_groups", "GroupName", name); err != nil {
		return nil, err
	} else if used {
		return nil, model.NewProviderError("EntityAlreadyExists", "Group with name "+name+" already exists.", 409)
	}
	if err := createEntry(ctx, p.resources, nr.AccountID, "iam_groups", arn, g); err != nil {
		if err == store.ErrAlreadyExists {
			return nil, model.NewProviderError("EntityAlreadyExists", "Group with name "+name+" already exists.", 409)
		}
		return nil, err
	}
	return provider.OK(map[string]any{"Group": groupMap(g)}), nil
}

func (p *IAMProvider) GetGroup(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "GroupName")
	g, _, err := p.findGroup(ctx, nr, name)
	if err != nil {
		return nil, err
	}
	// List members
	prefix := name + "::"
	entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_group_members", prefix)
	if err != nil {
		return nil, err
	}
	var users []map[string]any
	for _, e := range entries {
		if !strings.HasPrefix(e.ID, prefix) {
			continue
		}
		var m groupMembershipData
		if err := json.Unmarshal(e.Data, &m); err == nil && m.GroupName == name {
			userArn := nr.ResourceID("iam-user", m.UserName)
			var u userData
			if err := loadEntry(ctx, p.resources, nr.AccountID, "iam_users", userArn, &u); err == nil {
				users = append(users, userMap(u, false))
			} else if !errors.Is(err, store.ErrNotFound) {
				return nil, err
			}
		}
	}
	if users == nil {
		users = []map[string]any{}
	}
	return provider.OK(map[string]any{
		"Group":       groupMap(g),
		"Users":       users,
		"IsTruncated": false,
	}), nil
}

func (p *IAMProvider) DeleteGroup(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	g, arn, err := p.findGroup(ctx, nr, strParam(nr.Params, "GroupName"))
	if err != nil {
		return nil, err
	}
	memberPrefix := g.GroupName + "::"
	members, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_group_members", memberPrefix)
	if err != nil {
		return nil, err
	}
	for _, e := range members {
		if !strings.HasPrefix(e.ID, memberPrefix) {
			continue
		}
		var m groupMembershipData
		if err := json.Unmarshal(e.Data, &m); err != nil {
			return nil, fmt.Errorf("corrupt group membership record %s: %w", e.ID, err)
		}
		if m.GroupName == g.GroupName {
			return nil, model.NewProviderError("DeleteConflict", "Cannot delete entity, must remove users from group first.", 409)
		}
	}
	attachPrefix := arn + "::"
	attachments, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_group_attachments", attachPrefix)
	if err != nil {
		return nil, err
	}
	for _, e := range attachments {
		if !strings.HasPrefix(e.ID, attachPrefix) {
			continue
		}
		var d attachmentData
		if err := json.Unmarshal(e.Data, &d); err != nil {
			return nil, fmt.Errorf("corrupt group attachment record %s: %w", e.ID, err)
		}
		if d.RoleArn == arn {
			return nil, model.NewProviderError("DeleteConflict", "Cannot delete entity, must detach all policies first.", 409)
		}
	}
	inlinePrefix := g.GroupName + "::"
	inlines, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_group_inline_policies", inlinePrefix)
	if err != nil {
		return nil, err
	}
	for _, e := range inlines {
		if !strings.HasPrefix(e.ID, inlinePrefix) {
			continue
		}
		var d inlinePolicyData
		if err := json.Unmarshal(e.Data, &d); err != nil {
			return nil, fmt.Errorf("corrupt group inline policy record %s: %w", e.ID, err)
		}
		if d.RoleName == "" || d.RoleName == g.GroupName {
			return nil, model.NewProviderError("DeleteConflict", "Cannot delete entity, must delete policies first.", 409)
		}
	}
	if err := p.resources.Delete(ctx, nr.AccountID, store.GlobalRegion, "iam_groups", arn); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, provider.StoreNotFoundStatusError(err, "NoSuchEntity", "Group not found", http.StatusNotFound)
		}
		return nil, err
	}
	// Remove any residual group-scoped records so a recreated group with the
	// same name/ARN cannot inherit stale memberships or policies.
	cleanup := []struct {
		resType string
		entries []store.ResourceEntry
		prefix  string
	}{
		{"iam_group_members", members, memberPrefix},
		{"iam_group_attachments", attachments, attachPrefix},
		{"iam_group_inline_policies", inlines, inlinePrefix},
	}
	for _, c := range cleanup {
		for _, e := range c.entries {
			if !strings.HasPrefix(e.ID, c.prefix) {
				continue
			}
			if err := p.resources.Delete(ctx, e.Account, e.Region, c.resType, e.ID); err != nil && !errors.Is(err, store.ErrNotFound) {
				return nil, err
			}
		}
	}
	return provider.OK(nil), nil
}

func (p *IAMProvider) ListGroups(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_groups", "")
	if err != nil {
		return nil, err
	}
	var groups []map[string]any
	for _, e := range entries {
		var g groupData
		if err := json.Unmarshal(e.Data, &g); err == nil {
			groups = append(groups, groupMap(g))
		}
	}
	if groups == nil {
		groups = []map[string]any{}
	}
	maxItems := 100
	if v, ok := nr.Params["MaxItems"].(float64); ok && v > 0 {
		maxItems = int(v)
	}
	marker, _ := nr.Params["Marker"].(string)
	page, nextMarker, err := pagination.Paginate(groups, maxItems, marker, "ListGroups")
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: err.Error(), HTTPStatus: 400}
	}
	resp := map[string]any{"Groups": page, "IsTruncated": nextMarker != ""}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

func (p *IAMProvider) AddUserToGroup(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	groupName := strParam(nr.Params, "GroupName")
	userName := strParam(nr.Params, "UserName")
	m := groupMembershipData{GroupName: groupName, UserName: userName}
	_ = saveEntry(ctx, p.resources, nr.AccountID, "iam_group_members", groupName+"::"+userName, m)
	return provider.OK(nil), nil
}

func (p *IAMProvider) RemoveUserFromGroup(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	groupName := strParam(nr.Params, "GroupName")
	userName := strParam(nr.Params, "UserName")
	_ = p.resources.Delete(ctx, nr.AccountID, store.GlobalRegion, "iam_group_members", groupName+"::"+userName)
	return provider.OK(nil), nil
}

func (p *IAMProvider) ListGroupsForUser(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	userName := strParam(nr.Params, "UserName")
	// Scan all group memberships for this user
	allEntries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_group_members", "")
	if err != nil {
		return nil, err
	}
	var groups []map[string]any
	for _, e := range allEntries {
		var m groupMembershipData
		if err := json.Unmarshal(e.Data, &m); err != nil || m.UserName != userName {
			continue
		}
		if g, _, err := p.findGroup(ctx, nr, m.GroupName); err == nil {
			groups = append(groups, groupMap(g))
		} else if !isNoSuchEntityError(err) {
			return nil, err
		}
	}
	if groups == nil {
		groups = []map[string]any{}
	}
	maxItems := 100
	if v, ok := nr.Params["MaxItems"].(float64); ok && v > 0 {
		maxItems = int(v)
	}
	marker, _ := nr.Params["Marker"].(string)
	page, nextMarker, err := pagination.Paginate(groups, maxItems, marker, "ListGroupsForUser")
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: err.Error(), HTTPStatus: 400}
	}
	resp := map[string]any{"Groups": page, "IsTruncated": nextMarker != ""}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

func groupMap(g groupData) map[string]any {
	return map[string]any{
		"GroupName":  g.GroupName,
		"GroupId":    g.GroupID,
		"Arn":        g.Arn,
		"Path":       g.Path,
		"CreateDate": g.CreateDate.UTC().Format(time.RFC3339),
	}
}

// ─── Group policy attachments ────────────────────────────────────────────────

func (p *IAMProvider) validatePolicyForAttachment(ctx context.Context, account, policyArn string) error {
	if policyArn == "" {
		return model.NewProviderError("ValidationError", "PolicyArn is required", 400)
	}
	if def, ok := lookupManagedPolicy(policyArn); ok {
		if !def.Attachable {
			return model.NewProviderError("PolicyNotAttachable", "Policy is not attachable: "+policyArn, 400)
		}
		return nil
	}
	var pol policyData
	if err := loadEntry(ctx, p.resources, account, "iam_policies", policyArn, &pol); err != nil {
		return provider.StoreNotFoundStatusError(err, "NoSuchEntity", "Policy not found", http.StatusNotFound)
	}
	return nil
}

func (p *IAMProvider) AttachGroupPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	groupName := strParam(nr.Params, "GroupName")
	policyArn := strParam(nr.Params, "PolicyArn")
	_, groupArn, err := p.findGroup(ctx, nr, groupName)
	if err != nil {
		return nil, err
	}
	if err := p.validatePolicyForAttachment(ctx, nr.AccountID, policyArn); err != nil {
		return nil, err
	}
	d := attachmentData{RoleArn: groupArn, PolicyArn: policyArn}
	if err := saveEntry(ctx, p.resources, nr.AccountID, "iam_group_attachments", attachKey(groupArn, policyArn), d); err != nil {
		return nil, err
	}
	return provider.OK(nil), nil
}

func (p *IAMProvider) DetachGroupPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	groupName := strParam(nr.Params, "GroupName")
	policyArn := strParam(nr.Params, "PolicyArn")
	_, groupArn, err := p.findGroup(ctx, nr, groupName)
	if err != nil {
		return nil, err
	}
	if _, ok := lookupManagedPolicy(policyArn); !ok {
		var pol policyData
		if err := loadEntry(ctx, p.resources, nr.AccountID, "iam_policies", policyArn, &pol); err != nil {
			return nil, provider.StoreNotFoundStatusError(err, "NoSuchEntity", "Policy not found", http.StatusNotFound)
		}
	}
	if err := p.resources.Delete(ctx, nr.AccountID, store.GlobalRegion, "iam_group_attachments", attachKey(groupArn, policyArn)); err != nil && err != store.ErrNotFound {
		return nil, err
	}
	return provider.OK(nil), nil
}

func (p *IAMProvider) ListAttachedGroupPolicies(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	groupName := strParam(nr.Params, "GroupName")
	_, groupArn, err := p.findGroup(ctx, nr, groupName)
	if err != nil {
		return nil, err
	}
	prefix := groupArn + "::"
	entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_group_attachments", prefix)
	if err != nil {
		return nil, err
	}
	attached := make([]map[string]any, 0, len(entries))
	for _, e := range entries {
		if !strings.HasPrefix(e.ID, prefix) {
			continue
		}
		var d attachmentData
		if err := json.Unmarshal(e.Data, &d); err == nil && d.PolicyArn != "" && d.RoleArn == groupArn {
			attached = append(attached, map[string]any{
				"PolicyName": policyNameForARN(d.PolicyArn),
				"PolicyArn":  d.PolicyArn,
			})
		}
	}
	maxItems := 100
	if v, ok := nr.Params["MaxItems"].(float64); ok && v > 0 {
		maxItems = int(v)
	}
	marker, _ := nr.Params["Marker"].(string)
	page, nextMarker, err := pagination.Paginate(attached, maxItems, marker, "ListAttachedGroupPolicies")
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: err.Error(), HTTPStatus: 400}
	}
	resp := map[string]any{"AttachedPolicies": page, "IsTruncated": nextMarker != ""}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

func (p *IAMProvider) PutGroupPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	groupName := strParam(nr.Params, "GroupName")
	policyName := strParam(nr.Params, "PolicyName")
	if _, _, err := p.findGroup(ctx, nr, groupName); err != nil {
		return nil, err
	}
	if policyName == "" {
		return nil, model.NewProviderError("ValidationError", "PolicyName is required", 400)
	}
	doc := strParam(nr.Params, "PolicyDocument")
	if err := validateIdentityPolicyDocument(doc); err != nil {
		return nil, model.NewProviderError("MalformedPolicyDocument", err.Error(), 400)
	}
	d := inlinePolicyData{RoleName: groupName, PolicyName: policyName, PolicyDocument: doc}
	if err := saveEntry(ctx, p.resources, nr.AccountID, "iam_group_inline_policies", groupName+"::"+policyName, d); err != nil {
		return nil, err
	}
	return provider.OK(nil), nil
}

func (p *IAMProvider) GetGroupPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	groupName := strParam(nr.Params, "GroupName")
	policyName := strParam(nr.Params, "PolicyName")
	if _, _, err := p.findGroup(ctx, nr, groupName); err != nil {
		return nil, err
	}
	var d inlinePolicyData
	if err := loadEntry(ctx, p.resources, nr.AccountID, "iam_group_inline_policies", groupName+"::"+policyName, &d); err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "NoSuchEntity", "Policy not found", http.StatusNotFound)
	}
	return provider.OK(map[string]any{
		"GroupName":      groupName,
		"PolicyName":     policyName,
		"PolicyDocument": d.PolicyDocument,
	}), nil
}

func (p *IAMProvider) DeleteGroupPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	groupName := strParam(nr.Params, "GroupName")
	policyName := strParam(nr.Params, "PolicyName")
	if _, _, err := p.findGroup(ctx, nr, groupName); err != nil {
		return nil, err
	}
	if err := p.resources.Delete(ctx, nr.AccountID, store.GlobalRegion, "iam_group_inline_policies", groupName+"::"+policyName); err != nil && err != store.ErrNotFound {
		return nil, err
	}
	return provider.OK(nil), nil
}

func (p *IAMProvider) ListGroupPolicies(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	groupName := strParam(nr.Params, "GroupName")
	if _, _, err := p.findGroup(ctx, nr, groupName); err != nil {
		return nil, err
	}
	prefix := groupName + "::"
	entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_group_inline_policies", prefix)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if !strings.HasPrefix(e.ID, prefix) {
			continue
		}
		var d inlinePolicyData
		if err := json.Unmarshal(e.Data, &d); err == nil && d.PolicyName != "" && (d.RoleName == "" || d.RoleName == groupName) {
			names = append(names, d.PolicyName)
		}
	}
	maxItems := 100
	if v, ok := nr.Params["MaxItems"].(float64); ok && v > 0 {
		maxItems = int(v)
	}
	marker, _ := nr.Params["Marker"].(string)
	page, nextMarker, err := pagination.Paginate(names, maxItems, marker, "ListGroupPolicies")
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: err.Error(), HTTPStatus: 400}
	}
	resp := map[string]any{"PolicyNames": page, "IsTruncated": nextMarker != ""}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

// ─── Instance profiles ────────────────────────────────────────────────────────

type instanceProfileData struct {
	InstanceProfileName string            `json:"InstanceProfileName"`
	InstanceProfileID   string            `json:"InstanceProfileId"`
	Arn                 string            `json:"Arn"`
	Path                string            `json:"Path"`
	RoleNames           []string          `json:"RoleNames"`
	Tags                map[string]string `json:"Tags,omitempty"`
	CreateDate          time.Time         `json:"CreateDate"`
}

func (p *IAMProvider) CreateInstanceProfile(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "InstanceProfileName")
	if name == "" {
		return nil, model.NewProviderError("ValidationError", "InstanceProfileName is required", 400)
	}
	path := iamPath(nr)
	arn := iamEntityARN(nr, "iam-instance-profile", path, name)
	ip := instanceProfileData{
		InstanceProfileName: name,
		InstanceProfileID:   "AIPA" + randID(16),
		Arn:                 arn,
		Path:                path,
		RoleNames:           []string{},
		Tags:                tagsFromParam(nr.Params["Tags"]),
		CreateDate:          clock.Now(),
	}
	if used, err := p.nameInUse(ctx, nr.AccountID, "iam_instance_profiles", "InstanceProfileName", name); err != nil {
		return nil, err
	} else if used {
		return nil, model.NewProviderError("EntityAlreadyExists", "Instance Profile "+name+" already exists.", 409)
	}
	if err := createEntry(ctx, p.resources, nr.AccountID, "iam_instance_profiles", arn, ip); err != nil {
		if err == store.ErrAlreadyExists {
			return nil, model.NewProviderError("EntityAlreadyExists", "Instance Profile "+name+" already exists.", 409)
		}
		return nil, err
	}
	return provider.OK(map[string]any{"InstanceProfile": instanceProfileMap(ip, nil, true)}), nil
}

func (p *IAMProvider) GetInstanceProfile(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	ip, _, err := p.findInstanceProfile(ctx, nr, strParam(nr.Params, "InstanceProfileName"))
	if err != nil {
		return nil, err
	}
	roles := p.loadProfileRoles(ctx, nr.AccountID, ip, nr.ResourceID)
	return provider.OK(map[string]any{"InstanceProfile": instanceProfileMap(ip, roles, true)}), nil
}

func (p *IAMProvider) DeleteInstanceProfile(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	ip, arn, err := p.findInstanceProfile(ctx, nr, strParam(nr.Params, "InstanceProfileName"))
	if err != nil {
		return nil, err
	}
	if len(ip.RoleNames) > 0 {
		return nil, model.NewProviderError("DeleteConflict", "Cannot delete entity, must remove roles from instance profile first.", 409)
	}
	_ = p.resources.Delete(ctx, nr.AccountID, store.GlobalRegion, "iam_instance_profiles", arn)
	return provider.OK(nil), nil
}

func (p *IAMProvider) AddRoleToInstanceProfile(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	profileName := strParam(nr.Params, "InstanceProfileName")
	roleName := strParam(nr.Params, "RoleName")
	ip, arn, err := p.findInstanceProfile(ctx, nr, profileName)
	if err != nil {
		return nil, err
	}
	for _, r := range ip.RoleNames {
		if r == roleName {
			return provider.OK(nil), nil // already attached
		}
	}
	ip.RoleNames = append(ip.RoleNames, roleName)
	_ = saveEntry(ctx, p.resources, nr.AccountID, "iam_instance_profiles", arn, ip)
	return provider.OK(nil), nil
}

func (p *IAMProvider) RemoveRoleFromInstanceProfile(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	profileName := strParam(nr.Params, "InstanceProfileName")
	roleName := strParam(nr.Params, "RoleName")
	ip, arn, err := p.findInstanceProfile(ctx, nr, profileName)
	if err != nil {
		return nil, err
	}
	filtered := ip.RoleNames[:0]
	for _, r := range ip.RoleNames {
		if r != roleName {
			filtered = append(filtered, r)
		}
	}
	ip.RoleNames = filtered
	_ = saveEntry(ctx, p.resources, nr.AccountID, "iam_instance_profiles", arn, ip)
	return provider.OK(nil), nil
}

func (p *IAMProvider) ListInstanceProfiles(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, _ := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_instance_profiles", "")
	var profiles []map[string]any
	for _, e := range entries {
		var ip instanceProfileData
		if err := json.Unmarshal(e.Data, &ip); err == nil {
			roles := p.loadProfileRoles(ctx, nr.AccountID, ip, nr.ResourceID)
			profiles = append(profiles, instanceProfileMap(ip, roles, false))
		}
	}
	if profiles == nil {
		profiles = []map[string]any{}
	}
	maxItems := 100
	if v, ok := nr.Params["MaxItems"].(float64); ok && v > 0 {
		maxItems = int(v)
	}
	marker, _ := nr.Params["Marker"].(string)
	page, nextMarker, err := pagination.Paginate(profiles, maxItems, marker, "ListInstanceProfiles")
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: err.Error(), HTTPStatus: 400}
	}
	resp := map[string]any{"InstanceProfiles": page, "IsTruncated": nextMarker != ""}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

func (p *IAMProvider) ListInstanceProfilesForRole(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	roleName := strParam(nr.Params, "RoleName")
	if roleName == "" {
		return nil, model.NewProviderError("ValidationError", "RoleName is required", 400)
	}
	// Match AWS: an unknown role is NoSuchEntity, not an empty list.
	if _, _, err := p.findRole(ctx, nr, roleName); err != nil {
		return nil, err
	}

	entries, _ := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_instance_profiles", "")
	profiles := []map[string]any{}
	for _, e := range entries {
		var ip instanceProfileData
		if json.Unmarshal(e.Data, &ip) != nil {
			continue
		}
		contains := false
		for _, rn := range ip.RoleNames {
			if rn == roleName {
				contains = true
				break
			}
		}
		if !contains {
			continue
		}
		roles := p.loadProfileRoles(ctx, nr.AccountID, ip, nr.ResourceID)
		profiles = append(profiles, instanceProfileMap(ip, roles, false))
	}

	maxItems := 100
	if v, ok := nr.Params["MaxItems"].(float64); ok && v > 0 {
		maxItems = int(v)
	}
	marker, _ := nr.Params["Marker"].(string)
	page, nextMarker, err := pagination.Paginate(profiles, maxItems, marker, "ListInstanceProfilesForRole")
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: err.Error(), HTTPStatus: 400}
	}
	resp := map[string]any{"InstanceProfiles": page, "IsTruncated": nextMarker != ""}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

// ─── Instance-profile tags ───────────────────────────────────────────────────

func (p *IAMProvider) loadInstanceProfileForTags(ctx context.Context, nr *model.NormalizedRequest) (instanceProfileData, string, error) {
	name := strParam(nr.Params, "InstanceProfileName")
	if name == "" {
		return instanceProfileData{}, "", model.NewProviderError("ValidationError", "InstanceProfileName is required", 400)
	}
	ip, arn, err := p.findInstanceProfile(ctx, nr, name)
	if err != nil {
		return instanceProfileData{}, "", err
	}
	return ip, arn, nil
}

func (p *IAMProvider) TagInstanceProfile(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	ip, arn, err := p.loadInstanceProfileForTags(ctx, nr)
	if err != nil {
		return nil, err
	}
	if ip.Tags == nil {
		ip.Tags = map[string]string{}
	}
	for k, v := range tagsFromParam(nr.Params["Tags"]) {
		ip.Tags[k] = v
	}
	return provider.OK(nil), saveEntry(ctx, p.resources, nr.AccountID, "iam_instance_profiles", arn, ip)
}

func (p *IAMProvider) UntagInstanceProfile(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	ip, arn, err := p.loadInstanceProfileForTags(ctx, nr)
	if err != nil {
		return nil, err
	}
	keys := extractIAMTagKeys(nr.Params)
	if raw, ok := nr.Params["TagKeys"].([]any); ok {
		for _, k := range raw {
			if s, ok := k.(string); ok {
				keys = append(keys, s)
			}
		}
	}
	for _, k := range keys {
		delete(ip.Tags, k)
	}
	return provider.OK(nil), saveEntry(ctx, p.resources, nr.AccountID, "iam_instance_profiles", arn, ip)
}

func (p *IAMProvider) ListInstanceProfileTags(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	ip, _, err := p.loadInstanceProfileForTags(ctx, nr)
	if err != nil {
		return nil, err
	}
	tags := tagsWire(ip.Tags)
	maxItems := 100
	if v, ok := nr.Params["MaxItems"].(float64); ok && v > 0 {
		maxItems = int(v)
	}
	marker, _ := nr.Params["Marker"].(string)
	page, nextMarker, pgErr := pagination.Paginate(tags, maxItems, marker, "ListInstanceProfileTags")
	if pgErr != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: pgErr.Error(), HTTPStatus: 400}
	}
	resp := map[string]any{"Tags": page, "IsTruncated": nextMarker != ""}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

func (p *IAMProvider) loadProfileRoles(ctx context.Context, account string, ip instanceProfileData, resourceIDFn func(string, string) string) []map[string]any {
	var roles []map[string]any
	for _, roleName := range ip.RoleNames {
		roleArn := resourceIDFn("iam-role", roleName)
		var r roleData
		if err := loadEntry(ctx, p.resources, account, "iam_roles", roleArn, &r); err == nil {
			roles = append(roles, roleMap(r, false))
		}
	}
	if roles == nil {
		roles = []map[string]any{}
	}
	return roles
}

func instanceProfileMap(ip instanceProfileData, roles []map[string]any, withTags bool) map[string]any {
	if roles == nil {
		roles = []map[string]any{}
	}
	m := map[string]any{
		"InstanceProfileName": ip.InstanceProfileName,
		"InstanceProfileId":   ip.InstanceProfileID,
		"Arn":                 ip.Arn,
		"Path":                ip.Path,
		"Roles":               roles,
		"CreateDate":          ip.CreateDate.UTC().Format(time.RFC3339),
	}
	if withTags {
		m["Tags"] = tagsWire(ip.Tags)
	}
	return m
}

// ─── Service-linked roles ──────────────────────────────────────────────────────

func (p *IAMProvider) CreateServiceLinkedRole(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	serviceName := strParam(nr.Params, "AWSServiceName")
	if serviceName == "" {
		return nil, model.NewProviderError("ValidationError", "AWSServiceName is required", 400)
	}

	// AWS only creates a service-linked role for a principal it knows; an
	// unknown AWSServiceName is InvalidInput, not an invented role.
	entry, ok := slrCatalog[serviceName]
	if !ok {
		return nil, model.NewProviderError("InvalidInput",
			"The request contains a service name that is not valid: "+serviceName, http.StatusBadRequest)
	}

	customSuffix := strParam(nr.Params, "CustomSuffix")
	roleName := "aws-service-role/" + serviceName + "/" + entry.RoleName
	if customSuffix != "" {
		roleName = roleName + "_" + customSuffix
	}
	displayRoleName := entry.RoleName
	if customSuffix != "" {
		displayRoleName = entry.RoleName + "_" + customSuffix
	}

	// Build the assume role policy document granting the service principal.
	assumeDoc := fmt.Sprintf(
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"%s"},"Action":"sts:AssumeRole"}]}`,
		serviceName,
	)

	description := entry.Description
	if d := strParam(nr.Params, "Description"); d != "" {
		description = d
	}
	arn := nr.ResourceID("iam-role", roleName)
	r := roleData{
		RoleName:                 displayRoleName,
		RoleID:                   "AROA" + randID(16),
		Arn:                      arn,
		Path:                     "/aws-service-role/" + serviceName + "/",
		AssumeRolePolicyDocument: assumeDoc,
		Description:              description,
		MaxSessionDuration:       3600,
		Tags:                     map[string]string{},
		CreateDate:               clock.Now(),
	}

	// Service-linked role names are unique per account regardless of the
	// service path they live under. Check by display name before creating.
	entries, err := p.resources.List(ctx, nr.AccountID, store.GlobalRegion, "iam_roles", "")
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		var existing roleData
		if json.Unmarshal(e.Data, &existing) != nil {
			continue
		}
		if existing.RoleName == displayRoleName {
			return nil, model.NewProviderError("InvalidInput",
				"Service role name "+displayRoleName+" has been taken in this account, please try a different suffix.", http.StatusBadRequest)
		}
	}

	if err := saveEntry(ctx, p.resources, nr.AccountID, "iam_roles", arn, r); err != nil {
		return nil, err
	}

	// A service-linked role always carries its AWS service-role policy. Attach
	// it so ListAttachedRolePolicies returns what AWS returns.
	if entry.PolicyARN != "" {
		d := attachmentData{RoleArn: arn, PolicyArn: entry.PolicyARN}
		_ = saveEntry(ctx, p.resources, nr.AccountID, "iam_attachments", attachKey(arn, entry.PolicyARN), d)
	}

	return provider.OK(map[string]any{"Role": roleMap(r, true)}), nil
}

func (p *IAMProvider) DeleteServiceLinkedRole(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	roleName := strParam(nr.Params, "RoleName")
	if roleName == "" {
		return nil, model.NewProviderError("ValidationError", "RoleName is required", 400)
	}
	_, arn, err := p.findRole(ctx, nr, roleName)
	if err != nil {
		return nil, err
	}
	if err := p.resources.Delete(ctx, nr.AccountID, store.GlobalRegion, "iam_roles", arn); err != nil && err != store.ErrNotFound {
		return nil, err
	}
	// The deletion task ID is derived from the role name (simplified — the
	// emulator deletes synchronously and reports SUCCEEDED on status). Persist
	// the task-to-role mapping so authorization can resolve the target role
	// after the role row is gone.
	deletionTaskID := "task/" + roleName
	rec, _ := json.Marshal(map[string]string{"role_arn": arn})
	_ = saveEntry(ctx, p.resources, nr.AccountID, rtSLRDeletionTask, deletionTaskID, json.RawMessage(rec))
	return provider.OK(map[string]any{"DeletionTaskId": deletionTaskID}), nil
}

func (p *IAMProvider) GetServiceLinkedRoleDeletionStatus(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	// Always report SUCCEEDED — deletion is synchronous in the emulator.
	return provider.OK(map[string]any{"Status": "SUCCEEDED"}), nil
}
