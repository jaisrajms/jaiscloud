package iam

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	authzpolicy "jaiscloud/internal/aws/authz/policy"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

const rtPolicyVersion = "iam_policy_version"

type policyVersionData struct {
	PolicyArn        string    `json:"PolicyArn"`
	VersionId        string    `json:"VersionId"`
	Document         string    `json:"Document"`
	IsDefaultVersion bool      `json:"IsDefaultVersion"`
	CreateDate       time.Time `json:"CreateDate"`
}

func policyVersionKey(arn, versionId string) string {
	return arn + "|" + versionId
}

// nextVersionId increments the version counter for a policy ARN.
func (p *IAMProvider) nextVersionId(ctx context.Context, arn string) string {
	entries, _ := p.resources.List(ctx, "", "", rtPolicyVersion, "")
	max := 0
	prefix := arn + "|v"
	for _, e := range entries {
		if strings.HasPrefix(e.ID, prefix) {
			var n int
			fmt.Sscanf(e.ID[len(prefix):], "%d", &n)
			if n > max {
				max = n
			}
		}
	}
	return fmt.Sprintf("v%d", max+1)
}

func (p *IAMProvider) CreatePolicyVersion(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "PolicyArn")
	doc := strParam(nr.Params, "PolicyDocument")
	if arn == "" || doc == "" {
		return nil, model.NewProviderError("ValidationError", "PolicyArn and PolicyDocument are required", http.StatusBadRequest)
	}
	if _, ok := lookupManagedPolicy(arn); ok {
		return nil, model.NewProviderError("AccessDenied", "Cannot create a version of an AWS managed policy: "+arn, http.StatusBadRequest)
	}
	if err := validatePolicyDocumentKind(doc, authzpolicy.PolicyKindManaged); err != nil {
		return nil, model.NewProviderError("MalformedPolicyDocument", err.Error(), http.StatusBadRequest)
	}
	var pol policyData
	if err := loadEntry(ctx, p.resources, nr.AccountID, "iam_policies", arn, &pol); err != nil {
		return nil, provider.StoreNotFoundStatusError(err, "NoSuchEntity", "Policy not found", http.StatusNotFound)
	}
	if err := p.ensurePolicyVersionV1(ctx, nr.AccountID, pol); err != nil {
		return nil, err
	}
	setDefault := strParam(nr.Params, "SetAsDefault") == "true"

	// Enforce max 5 versions
	entries, _ := p.resources.List(ctx, "", "", rtPolicyVersion, "")
	count := 0
	for _, e := range entries {
		if strings.HasPrefix(e.ID, arn+"|") {
			count++
		}
	}
	if count >= 5 {
		return nil, model.NewProviderError("LimitExceeded", "Cannot create a new policy version: limit of 5 versions reached", http.StatusBadRequest)
	}

	versionId := p.nextVersionId(ctx, arn)
	now := clock.Now()

	if setDefault {
		// Clear existing default
		for _, e := range entries {
			if !strings.HasPrefix(e.ID, arn+"|") {
				continue
			}
			var v policyVersionData
			if json.Unmarshal(e.Data, &v) != nil || !v.IsDefaultVersion {
				continue
			}
			v.IsDefaultVersion = false
			data, _ := json.Marshal(v)
			_ = p.resources.Update(ctx, nr.AccountID, store.GlobalRegion, store.ResourceEntry{Type: rtPolicyVersion, ID: e.ID, Data: data})
		}
	}

	v := policyVersionData{
		PolicyArn:        arn,
		VersionId:        versionId,
		Document:         doc,
		IsDefaultVersion: setDefault,
		CreateDate:       now,
	}
	data, _ := json.Marshal(v)
	_ = p.resources.Create(ctx, nr.AccountID, store.GlobalRegion, store.ResourceEntry{Type: rtPolicyVersion, ID: policyVersionKey(arn, versionId), Data: data})

	return provider.OK(map[string]any{"PolicyVersion": policyVersionMap(v)}), nil
}

func (p *IAMProvider) GetPolicyVersion(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "PolicyArn")
	versionId := strParam(nr.Params, "VersionId")
	if def, ok := lookupManagedPolicy(arn); ok {
		if versionId != "" && versionId != def.DefaultVersionID {
			return nil, model.NewProviderError("NoSuchEntity", "Policy version not found", http.StatusNotFound)
		}
		return provider.OK(map[string]any{"PolicyVersion": managedPolicyVersionWire(def)}), nil
	}
	var pol policyData
	if err := loadEntry(ctx, p.resources, nr.AccountID, "iam_policies", arn, &pol); err == nil {
		if err := p.ensurePolicyVersionV1(ctx, nr.AccountID, pol); err != nil {
			return nil, err
		}
	}
	var v policyVersionData
	if err := loadEntry(ctx, p.resources, nr.AccountID, rtPolicyVersion, policyVersionKey(arn, versionId), &v); err != nil {
		return nil, model.NewProviderError("NoSuchEntity", "Policy version not found", http.StatusNotFound)
	}
	return provider.OK(map[string]any{"PolicyVersion": policyVersionMap(v)}), nil
}

func (p *IAMProvider) DeletePolicyVersion(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "PolicyArn")
	versionId := strParam(nr.Params, "VersionId")
	if _, ok := lookupManagedPolicy(arn); ok {
		return nil, model.NewProviderError("AccessDenied", "Cannot delete a version of an AWS managed policy: "+arn, http.StatusBadRequest)
	}
	key := policyVersionKey(arn, versionId)
	var v policyVersionData
	if err := loadEntry(ctx, p.resources, nr.AccountID, rtPolicyVersion, key, &v); err != nil {
		return nil, model.NewProviderError("NoSuchEntity", "Policy version not found", http.StatusNotFound)
	}
	if v.IsDefaultVersion {
		return nil, model.NewProviderError("DeleteConflict", "Cannot delete the default version of a policy", http.StatusConflict)
	}
	_ = p.resources.Delete(ctx, nr.AccountID, store.GlobalRegion, rtPolicyVersion, key)
	return provider.OK(nil), nil
}

func (p *IAMProvider) ListPolicyVersions(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "PolicyArn")
	if def, ok := lookupManagedPolicy(arn); ok {
		return provider.OK(map[string]any{
			"Versions":    []map[string]any{managedPolicyVersionListWire(def)},
			"IsTruncated": false,
		}), nil
	}
	var pol policyData
	if err := loadEntry(ctx, p.resources, nr.AccountID, "iam_policies", arn, &pol); err == nil {
		if err := p.ensurePolicyVersionV1(ctx, nr.AccountID, pol); err != nil {
			return nil, err
		}
	}
	entries, _ := p.resources.List(ctx, "", "", rtPolicyVersion, "")
	var versions []map[string]any
	for _, e := range entries {
		if !strings.HasPrefix(e.ID, arn+"|") {
			continue
		}
		var v policyVersionData
		if json.Unmarshal(e.Data, &v) == nil {
			versions = append(versions, policyVersionListMap(v))
		}
	}
	if versions == nil {
		versions = []map[string]any{}
	}
	return provider.OK(map[string]any{"Versions": versions, "IsTruncated": false}), nil
}

func (p *IAMProvider) SetDefaultPolicyVersion(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "PolicyArn")
	versionId := strParam(nr.Params, "VersionId")
	if _, ok := lookupManagedPolicy(arn); ok {
		return nil, model.NewProviderError("AccessDenied", "Cannot change the default version of an AWS managed policy: "+arn, http.StatusBadRequest)
	}

	var pol policyData
	if err := loadEntry(ctx, p.resources, nr.AccountID, "iam_policies", arn, &pol); err == nil {
		if err := p.ensurePolicyVersionV1(ctx, nr.AccountID, pol); err != nil {
			return nil, err
		}
	}
	entries, _ := p.resources.List(ctx, "", "", rtPolicyVersion, "")
	found := false
	for _, e := range entries {
		if !strings.HasPrefix(e.ID, arn+"|") {
			continue
		}
		var v policyVersionData
		if json.Unmarshal(e.Data, &v) != nil {
			continue
		}
		shouldBeDefault := v.VersionId == versionId
		if shouldBeDefault {
			found = true
		}
		if v.IsDefaultVersion != shouldBeDefault {
			v.IsDefaultVersion = shouldBeDefault
			data, _ := json.Marshal(v)
			_ = p.resources.Update(ctx, nr.AccountID, store.GlobalRegion, store.ResourceEntry{Type: rtPolicyVersion, ID: e.ID, Data: data})
		}
	}
	if !found {
		return nil, model.NewProviderError("NoSuchEntity", "Policy version not found", http.StatusNotFound)
	}
	return provider.OK(nil), nil
}

func policyVersionMap(v policyVersionData) map[string]any {
	return map[string]any{
		"VersionId":        v.VersionId,
		"Document":         v.Document,
		"IsDefaultVersion": v.IsDefaultVersion,
		"CreateDate":       v.CreateDate.UTC().Format(time.RFC3339),
	}
}

// policyVersionListMap is the ListPolicyVersions shape: AWS omits the policy
// document from version summaries (use GetPolicyVersion to read it).
func policyVersionListMap(v policyVersionData) map[string]any {
	m := policyVersionMap(v)
	delete(m, "Document")
	return m
}

// ensurePolicyVersionV1 creates the initial v1 version for a policy that has a
// document but no version records. This backfills legacy policies and makes the
// document reachable through GetPolicyVersion, exactly as AWS does.
func (p *IAMProvider) ensurePolicyVersionV1(ctx context.Context, account string, pol policyData) error {
	if isAWSManagedPolicyARN(pol.Arn) {
		return nil
	}
	entries, err := p.resources.List(ctx, "", "", rtPolicyVersion, "")
	if err != nil {
		return err
	}
	for _, e := range entries {
		if strings.HasPrefix(e.ID, pol.Arn+"|") {
			return nil
		}
	}
	v := policyVersionData{
		PolicyArn:        pol.Arn,
		VersionId:        "v1",
		Document:         pol.Document,
		IsDefaultVersion: true,
		CreateDate:       pol.CreateDate,
	}
	data, _ := json.Marshal(v)
	return p.resources.Upsert(ctx, account, store.GlobalRegion, store.ResourceEntry{
		Type: rtPolicyVersion,
		ID:   policyVersionKey(pol.Arn, "v1"),
		Data: data,
	})
}

// defaultPolicyVersionID returns the version currently marked as default.
func (p *IAMProvider) defaultPolicyVersionID(ctx context.Context, arn string) (string, error) {
	entries, err := p.resources.List(ctx, "", "", rtPolicyVersion, "")
	if err != nil {
		return "", err
	}
	for _, e := range entries {
		if !strings.HasPrefix(e.ID, arn+"|") {
			continue
		}
		var v policyVersionData
		if err := json.Unmarshal(e.Data, &v); err != nil {
			return "", fmt.Errorf("corrupt policy version record %s: %w", e.ID, err)
		}
		if v.IsDefaultVersion {
			return v.VersionId, nil
		}
	}
	return "", nil
}
