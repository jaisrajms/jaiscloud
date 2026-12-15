package iam

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/identity"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/store"
)

// Deterministic local deployer identity created by the opt-in
// --aws-iam-seed-deployer startup flag. The values are documented in
// docs/aws/iam-enforcement.md so local SDK/Terraform workflows can sign
// requests with a real IAM principal under enforcement.
const (
	DeployerUserName        = "jaiscloud-deployer"
	DeployerAccessKeyID     = "AKIAJSCLOUDDEPLOY001"
	DeployerSecretAccessKey = "jaiscloud-deployer-secret-key-0000000001"
	DeployerPolicyARN       = "arn:aws:iam::aws:policy/AdministratorAccess"

	deployerUserID = "AIDAJSCLOUDDEPLOYER0"
)

// DeployerSeedResult reports the seeded deployer state and whether this call
// created each piece.
type DeployerSeedResult struct {
	AccountID        string
	UserName         string
	UserARN          string
	AccessKeyID      string
	SecretAccessKey  string
	PolicyARN        string
	UserCreated      bool
	AccessKeyCreated bool
	PolicyAttached   bool
}

// SeedDeployer idempotently ensures the local deployer IAM user exists with
// AdministratorAccess and its deterministic static access key. Existing user
// identity fields are preserved, an existing/malformed key is repaired to the
// deterministic active credential, and the policy attachment is restored if
// missing. It is safe to call on every startup and after a restore/reset.
func (p *IAMProvider) SeedDeployer(ctx context.Context, accountID string) (DeployerSeedResult, error) {
	if p == nil || p.resources == nil {
		return DeployerSeedResult{}, fmt.Errorf("iam: resource store is not configured")
	}
	return SeedDeployer(ctx, p.resources, accountID)
}

func normalizeIAMPath(path string) string {
	if path == "" || path == "/" {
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

func deployerUserARNForPath(accountID, path string) string {
	path = normalizeIAMPath(path)
	name := DeployerUserName
	if path != "/" {
		name = strings.TrimPrefix(path, "/") + DeployerUserName
	}
	return awsarn.ResourceID("", accountID)("iam-user", name)
}

// SeedDeployer seeds the deployer identity directly into the IAM resource
// store. It is safe to call repeatedly.
func SeedDeployer(ctx context.Context, resources store.ResourceStore, accountID string) (DeployerSeedResult, error) {
	if resources == nil {
		return DeployerSeedResult{}, fmt.Errorf("iam: resource store is not configured")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if accountID == "" {
		accountID = identity.DefaultAccountID
	}
	now := clock.Now()
	userARN := deployerUserARNForPath(accountID, "/")
	result := DeployerSeedResult{
		AccountID:       accountID,
		UserName:        DeployerUserName,
		UserARN:         userARN,
		AccessKeyID:     DeployerAccessKeyID,
		SecretAccessKey: DeployerSecretAccessKey,
		PolicyARN:       DeployerPolicyARN,
	}

	// User: reuse an existing user by name (including one created with a custom
	// path/ID) so its ARN and any attachments stay stable across restarts.
	userEntries, err := resources.List(ctx, accountID, store.GlobalRegion, "iam_users", "")
	if err != nil {
		return DeployerSeedResult{}, fmt.Errorf("iam: list users: %w", err)
	}
	var existingUser *userData
	existingUserEntryID := ""
	for _, entry := range userEntries {
		var u userData
		if json.Unmarshal(entry.Data, &u) != nil {
			continue
		}
		if u.UserName == DeployerUserName {
			cp := u
			existingUser = &cp
			existingUserEntryID = entry.ID
			break
		}
	}
	if existingUser == nil {
		u := userData{
			UserName:   DeployerUserName,
			UserID:     deployerUserID,
			Arn:        userARN,
			Path:       "/",
			Tags:       map[string]string{"managed-by": "jaiscloud"},
			CreateDate: now,
		}
		if err := saveEntry(ctx, resources, accountID, "iam_users", userARN, u); err != nil {
			return DeployerSeedResult{}, fmt.Errorf("iam: seed deployer user: %w", err)
		}
		result.UserCreated = true
		result.UserARN = userARN
	} else {
		changed := false
		if existingUser.Path == "" {
			existingUser.Path = "/"
			changed = true
		}
		if existingUser.Arn == "" {
			// Respect a non-root path when repairing a missing ARN.
			existingUser.Arn = deployerUserARNForPath(accountID, existingUser.Path)
			changed = true
		}
		if existingUser.UserID == "" {
			existingUser.UserID = deployerUserID
			changed = true
		}
		if existingUser.CreateDate.IsZero() {
			existingUser.CreateDate = now
			changed = true
		}
		result.UserARN = existingUser.Arn
		if changed {
			if existingUserEntryID != "" && existingUserEntryID != existingUser.Arn {
				if err := resources.Delete(ctx, accountID, store.GlobalRegion, "iam_users", existingUserEntryID); err != nil && !errors.Is(err, store.ErrNotFound) {
					return DeployerSeedResult{}, fmt.Errorf("iam: remove stale deployer user row %s: %w", existingUserEntryID, err)
				}
			}
			if err := saveEntry(ctx, resources, accountID, "iam_users", existingUser.Arn, *existingUser); err != nil {
				return DeployerSeedResult{}, fmt.Errorf("iam: repair deployer user: %w", err)
			}
		}
	}

	// Access key: ensure exactly the deterministic key exists under the
	// canonical entry ID, belongs to the deployer, is active and carries the
	// documented secret. Migrate/clean any stale rows for the same key id.
	keyEntries, err := resources.List(ctx, accountID, store.GlobalRegion, "iam_access_keys", "")
	if err != nil {
		return DeployerSeedResult{}, fmt.Errorf("iam: list access keys: %w", err)
	}
	type keyMatch struct {
		entryID string
		key     accessKeyData
	}
	var matches []keyMatch
	for _, entry := range keyEntries {
		var ak accessKeyData
		if json.Unmarshal(entry.Data, &ak) != nil {
			continue
		}
		if entry.ID == DeployerAccessKeyID || ak.AccessKeyID == DeployerAccessKeyID {
			matches = append(matches, keyMatch{entryID: entry.ID, key: ak})
		}
	}
	var canonical *accessKeyData
	canonicalExists := false
	var staleIDs []string
	for _, match := range matches {
		if match.entryID == DeployerAccessKeyID && !canonicalExists {
			cp := match.key
			canonical = &cp
			canonicalExists = true
			continue
		}
		if match.entryID != DeployerAccessKeyID {
			staleIDs = append(staleIDs, match.entryID)
		}
	}
	if canonical == nil && len(matches) > 0 {
		cp := matches[0].key
		canonical = &cp
	}
	if canonical == nil {
		ak := accessKeyData{
			AccessKeyID:     DeployerAccessKeyID,
			SecretAccessKey: DeployerSecretAccessKey,
			UserName:        DeployerUserName,
			Status:          "Active",
			CreateDate:      now,
		}
		if err := saveEntry(ctx, resources, accountID, "iam_access_keys", DeployerAccessKeyID, ak); err != nil {
			return DeployerSeedResult{}, fmt.Errorf("iam: seed deployer access key: %w", err)
		}
		result.AccessKeyCreated = true
	} else {
		changed := false
		if canonical.AccessKeyID != DeployerAccessKeyID {
			// Repair an altered non-empty AccessKeyId on the canonical row.
			canonical.AccessKeyID = DeployerAccessKeyID
			changed = true
		}
		if canonical.UserName != DeployerUserName {
			canonical.UserName = DeployerUserName
			changed = true
		}
		if canonical.SecretAccessKey != DeployerSecretAccessKey {
			canonical.SecretAccessKey = DeployerSecretAccessKey
			changed = true
		}
		if canonical.Status != "Active" {
			canonical.Status = "Active"
			changed = true
		}
		if canonical.CreateDate.IsZero() {
			canonical.CreateDate = now
			changed = true
		}
		needWrite := changed || !canonicalExists || len(staleIDs) > 0
		if needWrite {
			// Remove stale rows first so a later write failure cannot leave
			// duplicate credentials behind; the next seed run can recreate the
			// canonical key cleanly.
			for _, staleID := range staleIDs {
				if staleID == "" || staleID == DeployerAccessKeyID {
					continue
				}
				if err := resources.Delete(ctx, accountID, store.GlobalRegion, "iam_access_keys", staleID); err != nil && !errors.Is(err, store.ErrNotFound) {
					return DeployerSeedResult{}, fmt.Errorf("iam: remove stale deployer access key %s: %w", staleID, err)
				}
			}
			if err := saveEntry(ctx, resources, accountID, "iam_access_keys", DeployerAccessKeyID, *canonical); err != nil {
				return DeployerSeedResult{}, fmt.Errorf("iam: repair deployer access key: %w", err)
			}
		}
	}

	// Policy attachment: AdministratorAccess is an AWS-managed catalog policy,
	// so only the attachment row is needed.
	attachmentID := attachKey(result.UserARN, DeployerPolicyARN)
	alreadyAttached := false
	if existing, err := resources.Get(ctx, accountID, store.GlobalRegion, "iam_user_attachments", attachmentID); err == nil {
		var d attachmentData
		if json.Unmarshal(existing.Data, &d) == nil && d.RoleArn == result.UserARN && d.PolicyArn == DeployerPolicyARN {
			alreadyAttached = true
		}
	} else if !errors.Is(err, store.ErrNotFound) {
		return DeployerSeedResult{}, fmt.Errorf("iam: read deployer policy attachment: %w", err)
	}
	if !alreadyAttached {
		d := attachmentData{RoleArn: result.UserARN, PolicyArn: DeployerPolicyARN}
		if err := saveEntry(ctx, resources, accountID, "iam_user_attachments", attachmentID, d); err != nil {
			return DeployerSeedResult{}, fmt.Errorf("iam: attach deployer policy: %w", err)
		}
		result.PolicyAttached = true
	}
	return result, nil
}
