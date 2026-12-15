// Package backup implements the metadata-only AWS Backup control plane.
// Vaults, plans, selections, access policies, notifications, lock
// configuration and tags are stored and returned; no recovery points are
// created and no backup jobs run.
package backup

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	authzpolicy "jaiscloud/internal/aws/authz/policy"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/pagination"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

const (
	rtVault       = "backup_vault"
	rtVaultPolicy = "backup_vault_policy"
	rtVaultNotify = "backup_vault_notifications"
	rtVaultLock   = "backup_vault_lock"
	rtPlan        = "backup_plan"
	rtSelection   = "backup_selection"
	rtTags        = "backup_tags"
)

// Provider handles AWS Backup operations.
type Provider struct {
	resources store.ResourceStore
}

func New(resources store.ResourceStore) *Provider {
	return &Provider{resources: resources}
}

func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"Backup.CreateBackupVault":                  p.CreateBackupVault,
		"Backup.DescribeBackupVault":                p.DescribeBackupVault,
		"Backup.ListBackupVaults":                   p.ListBackupVaults,
		"Backup.DeleteBackupVault":                  p.DeleteBackupVault,
		"Backup.PutBackupVaultAccessPolicy":         p.PutBackupVaultAccessPolicy,
		"Backup.GetBackupVaultAccessPolicy":         p.GetBackupVaultAccessPolicy,
		"Backup.DeleteBackupVaultAccessPolicy":      p.DeleteBackupVaultAccessPolicy,
		"Backup.PutBackupVaultNotifications":        p.PutBackupVaultNotifications,
		"Backup.GetBackupVaultNotifications":        p.GetBackupVaultNotifications,
		"Backup.DeleteBackupVaultNotifications":     p.DeleteBackupVaultNotifications,
		"Backup.PutBackupVaultLockConfiguration":    p.PutBackupVaultLockConfiguration,
		"Backup.DeleteBackupVaultLockConfiguration": p.DeleteBackupVaultLockConfiguration,
		"Backup.CreateBackupPlan":                   p.CreateBackupPlan,
		"Backup.GetBackupPlan":                      p.GetBackupPlan,
		"Backup.UpdateBackupPlan":                   p.UpdateBackupPlan,
		"Backup.DeleteBackupPlan":                   p.DeleteBackupPlan,
		"Backup.ListBackupPlans":                    p.ListBackupPlans,
		"Backup.CreateBackupSelection":              p.CreateBackupSelection,
		"Backup.GetBackupSelection":                 p.GetBackupSelection,
		"Backup.ListBackupSelections":               p.ListBackupSelections,
		"Backup.DeleteBackupSelection":              p.DeleteBackupSelection,
		"Backup.TagResource":                        p.TagResource,
		"Backup.UntagResource":                      p.UntagResource,
		"Backup.ListTags":                           p.ListTags,
		"Backup.DescribeRegionSettings":             p.DescribeRegionSettings,
		"Backup.UpdateRegionSettings":               p.UpdateRegionSettings,
		"Backup.DescribeGlobalSettings":             p.DescribeGlobalSettings,
		"Backup.UpdateGlobalSettings":               p.UpdateGlobalSettings,
	}
}

// ─── Helpers ──────────────────────────────────────────────────────────────────

func strParam(params map[string]any, key string) string {
	if v, ok := params[key]; ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}

func intParam(params map[string]any, key string, def int) int {
	if v, ok := params[key]; ok {
		switch n := v.(type) {
		case float64:
			return int(n)
		case string:
			var i int
			fmt.Sscanf(n, "%d", &i)
			return i
		}
	}
	return def
}

func boolParam(params map[string]any, key string) bool {
	if v, ok := params[key]; ok {
		if b, ok := v.(bool); ok {
			return b
		}
	}
	return false
}

func epoch(t time.Time) float64 {
	if t.IsZero() {
		return 0
	}
	return float64(t.UnixNano()) / float64(time.Second)
}

func stringList(v any) []string {
	items, ok := v.([]any)
	if !ok {
		if strings, ok := v.([]string); ok {
			return strings
		}
		return nil
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		if s, ok := item.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

func stringMap(v any) map[string]string {
	raw, ok := v.(map[string]any)
	if !ok {
		if m, ok := v.(map[string]string); ok {
			return m
		}
		return map[string]string{}
	}
	out := make(map[string]string, len(raw))
	for k, val := range raw {
		if s, ok := val.(string); ok {
			out[k] = s
		}
	}
	return out
}

func (p *Provider) getJSON(ctx context.Context, account, region, typ, id string, dst any) error {
	e, err := p.resources.Get(ctx, account, region, typ, id)
	if err != nil {
		return err
	}
	return json.Unmarshal(e.Data, dst)
}

func (p *Provider) putJSON(ctx context.Context, account, region, typ, id string, value any) error {
	data, _ := json.Marshal(value)
	return p.resources.Upsert(ctx, account, region, store.ResourceEntry{Type: typ, ID: id, Data: data})
}

func (p *Provider) loadTags(ctx context.Context, account, region, arn string) map[string]string {
	var tags map[string]string
	if err := p.getJSON(ctx, account, region, rtTags, arn, &tags); err != nil || tags == nil {
		return map[string]string{}
	}
	return tags
}

func (p *Provider) saveTags(ctx context.Context, account, region, arn string, tags map[string]string) {
	_ = p.putJSON(ctx, account, region, rtTags, arn, tags)
}

// ─── Vaults ───────────────────────────────────────────────────────────────────

type vault struct {
	Name                   string    `json:"Name"`
	ARN                    string    `json:"ARN"`
	CreationDate           time.Time `json:"CreationDate"`
	EncryptionKeyArn       string    `json:"EncryptionKeyArn,omitempty"`
	CreatorRequestId       string    `json:"CreatorRequestId,omitempty"`
	NumberOfRecoveryPoints int       `json:"NumberOfRecoveryPoints"`
	Locked                 bool      `json:"Locked"`
	MinRetentionDays       int       `json:"MinRetentionDays,omitempty"`
	MaxRetentionDays       int       `json:"MaxRetentionDays,omitempty"`
	LockDate               time.Time `json:"LockDate,omitempty"`
}

func (v vault) toWire() map[string]any {
	w := map[string]any{
		"BackupVaultName":        v.Name,
		"BackupVaultArn":         v.ARN,
		"CreationDate":           epoch(v.CreationDate),
		"NumberOfRecoveryPoints": v.NumberOfRecoveryPoints,
		"Locked":                 v.Locked,
	}
	if v.EncryptionKeyArn != "" {
		w["EncryptionKeyArn"] = v.EncryptionKeyArn
	}
	if v.CreatorRequestId != "" {
		w["CreatorRequestId"] = v.CreatorRequestId
	}
	if v.MinRetentionDays > 0 {
		w["MinRetentionDays"] = v.MinRetentionDays
	}
	if v.MaxRetentionDays > 0 {
		w["MaxRetentionDays"] = v.MaxRetentionDays
	}
	if !v.LockDate.IsZero() {
		w["LockDate"] = epoch(v.LockDate)
	}
	return w
}

func (v vault) listItem() map[string]any {
	w := v.toWire()
	delete(w, "LockDate")
	return w
}

func (p *Provider) CreateBackupVault(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "BackupVaultName")
	if name == "" {
		return nil, &model.ProviderError{Code: "MissingParameterValueException", Message: "BackupVaultName is required", HTTPStatus: http.StatusBadRequest}
	}
	var existing vault
	if err := p.getJSON(ctx, nr.AccountID, nr.Region, rtVault, name, &existing); err == nil {
		return nil, &model.ProviderError{Code: "AlreadyExistsException", Message: "Backup vault already exists", HTTPStatus: http.StatusBadRequest}
	}
	v := vault{
		Name:             name,
		ARN:              nr.ResourceID("backup-vault", name),
		CreationDate:     clock.Now(),
		EncryptionKeyArn: strParam(nr.Params, "EncryptionKeyArn"),
		CreatorRequestId: strParam(nr.Params, "CreatorRequestId"),
	}
	if err := p.putJSON(ctx, nr.AccountID, nr.Region, rtVault, name, v); err != nil {
		return nil, err
	}
	if tags := stringMap(nr.Params["BackupVaultTags"]); len(tags) > 0 {
		p.saveTags(ctx, nr.AccountID, nr.Region, v.ARN, tags)
	}
	return provider.OK(map[string]any{
		"BackupVaultName": v.Name,
		"BackupVaultArn":  v.ARN,
		"CreationDate":    epoch(v.CreationDate),
	}), nil
}

func (p *Provider) DescribeBackupVault(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "BackupVaultName")
	var v vault
	if err := p.getJSON(ctx, nr.AccountID, nr.Region, rtVault, name, &v); err != nil {
		return nil, &model.ProviderError{Code: "ResourceNotFoundException", Message: "Backup vault not found", HTTPStatus: http.StatusBadRequest}
	}
	return provider.OK(v.toWire()), nil
}

func (p *Provider) ListBackupVaults(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, rtVault, "")
	if err != nil {
		return nil, err
	}
	items := make([]map[string]any, 0, len(entries))
	for _, e := range entries {
		var v vault
		if json.Unmarshal(e.Data, &v) == nil {
			items = append(items, v.listItem())
		}
	}
	max := intParam(nr.Params, "MaxResults", 100)
	token := strParam(nr.Params, "NextToken")
	page, next, err := pagination.Paginate(items, max, token, "ListBackupVaults")
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValueException", Message: err.Error(), HTTPStatus: http.StatusBadRequest}
	}
	resp := map[string]any{"BackupVaultList": page}
	if next != "" {
		resp["NextToken"] = next
	}
	return provider.OK(resp), nil
}

func (p *Provider) DeleteBackupVault(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "BackupVaultName")
	var v vault
	if err := p.getJSON(ctx, nr.AccountID, nr.Region, rtVault, name, &v); err != nil {
		return nil, &model.ProviderError{Code: "ResourceNotFoundException", Message: "Backup vault not found", HTTPStatus: http.StatusBadRequest}
	}
	if v.Locked {
		return nil, &model.ProviderError{Code: "InvalidRequestException", Message: "Backup vault is locked", HTTPStatus: http.StatusBadRequest}
	}
	for _, typ := range []string{rtVault, rtVaultPolicy, rtVaultNotify, rtVaultLock} {
		_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, typ, name)
	}
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtTags, v.ARN)
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) PutBackupVaultAccessPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "BackupVaultName")
	var v vault
	if err := p.getJSON(ctx, nr.AccountID, nr.Region, rtVault, name, &v); err != nil {
		return nil, &model.ProviderError{Code: "ResourceNotFoundException", Message: "Backup vault not found", HTTPStatus: http.StatusBadRequest}
	}
	rawPolicy, present := nr.Params["Policy"]
	if !present || rawPolicy == nil {
		return nil, &model.ProviderError{Code: "MissingParameterValueException", Message: "Policy is required", HTTPStatus: http.StatusBadRequest}
	}
	policy, isString := rawPolicy.(string)
	if !isString || strings.TrimSpace(policy) == "" {
		return nil, &model.ProviderError{Code: "InvalidParameterValueException", Message: "Policy must be a non-empty resource policy document", HTTPStatus: http.StatusBadRequest}
	}
	if err := authzpolicy.ValidateResourcePolicyDocument(policy); err != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValueException", Message: "Policy is not a valid resource policy document: " + err.Error(), HTTPStatus: http.StatusBadRequest}
	}
	if err := p.putJSON(ctx, nr.AccountID, nr.Region, rtVaultPolicy, name, map[string]any{"Policy": policy}); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) GetBackupVaultAccessPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "BackupVaultName")
	var stored struct {
		Policy string `json:"Policy"`
	}
	if err := p.getJSON(ctx, nr.AccountID, nr.Region, rtVaultPolicy, name, &stored); err != nil {
		return nil, &model.ProviderError{Code: "ResourceNotFoundException", Message: "Backup vault access policy not found", HTTPStatus: http.StatusBadRequest}
	}
	return provider.OK(map[string]any{"BackupVaultName": name, "Policy": stored.Policy}), nil
}

func (p *Provider) DeleteBackupVaultAccessPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "BackupVaultName")
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtVaultPolicy, name)
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) PutBackupVaultNotifications(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "BackupVaultName")
	var v vault
	if err := p.getJSON(ctx, nr.AccountID, nr.Region, rtVault, name, &v); err != nil {
		return nil, &model.ProviderError{Code: "ResourceNotFoundException", Message: "Backup vault not found", HTTPStatus: http.StatusBadRequest}
	}
	notifications := map[string]any{
		"SNSTopicArn":       strParam(nr.Params, "SNSTopicArn"),
		"BackupVaultEvents": stringList(nr.Params["BackupVaultEvents"]),
	}
	if err := p.putJSON(ctx, nr.AccountID, nr.Region, rtVaultNotify, name, notifications); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) GetBackupVaultNotifications(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "BackupVaultName")
	var stored map[string]any
	if err := p.getJSON(ctx, nr.AccountID, nr.Region, rtVaultNotify, name, &stored); err != nil {
		return nil, &model.ProviderError{Code: "ResourceNotFoundException", Message: "Backup vault notifications not found", HTTPStatus: http.StatusBadRequest}
	}
	return provider.OK(map[string]any{
		"BackupVaultName":   name,
		"SNSTopicArn":       stored["SNSTopicArn"],
		"BackupVaultEvents": stored["BackupVaultEvents"],
	}), nil
}

func (p *Provider) DeleteBackupVaultNotifications(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "BackupVaultName")
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtVaultNotify, name)
	return provider.OK(map[string]any{}), nil
}

type vaultLock struct {
	Locked           bool      `json:"Locked"`
	MinRetentionDays int       `json:"MinRetentionDays"`
	MaxRetentionDays int       `json:"MaxRetentionDays"`
	LockDate         time.Time `json:"LockDate"`
}

func (p *Provider) PutBackupVaultLockConfiguration(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "BackupVaultName")
	var v vault
	if err := p.getJSON(ctx, nr.AccountID, nr.Region, rtVault, name, &v); err != nil {
		return nil, &model.ProviderError{Code: "ResourceNotFoundException", Message: "Backup vault not found", HTTPStatus: http.StatusBadRequest}
	}
	min := intParam(nr.Params, "MinRetentionDays", 0)
	if min <= 0 {
		return nil, &model.ProviderError{Code: "InvalidParameterValueException", Message: "MinRetentionDays is required", HTTPStatus: http.StatusBadRequest}
	}
	lock := vaultLock{
		Locked:           true,
		MinRetentionDays: min,
		MaxRetentionDays: intParam(nr.Params, "MaxRetentionDays", 0),
		LockDate:         clock.Now(),
	}
	if err := p.putJSON(ctx, nr.AccountID, nr.Region, rtVaultLock, name, lock); err != nil {
		return nil, err
	}
	v.Locked = true
	v.MinRetentionDays = lock.MinRetentionDays
	v.MaxRetentionDays = lock.MaxRetentionDays
	v.LockDate = lock.LockDate
	if err := p.putJSON(ctx, nr.AccountID, nr.Region, rtVault, name, v); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) DeleteBackupVaultLockConfiguration(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "BackupVaultName")
	var v vault
	if err := p.getJSON(ctx, nr.AccountID, nr.Region, rtVault, name, &v); err != nil {
		return nil, &model.ProviderError{Code: "ResourceNotFoundException", Message: "Backup vault not found", HTTPStatus: http.StatusBadRequest}
	}
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtVaultLock, name)
	v.Locked = false
	v.MinRetentionDays = 0
	v.MaxRetentionDays = 0
	v.LockDate = time.Time{}
	if err := p.putJSON(ctx, nr.AccountID, nr.Region, rtVault, name, v); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

// ─── Plans ────────────────────────────────────────────────────────────────────

type plan struct {
	ID                     string         `json:"ID"`
	ARN                    string         `json:"ARN"`
	VersionID              string         `json:"VersionID"`
	Plan                   map[string]any `json:"Plan"`
	CreationDate           time.Time      `json:"CreationDate"`
	CreatorRequestId       string         `json:"CreatorRequestId,omitempty"`
	LastExecutionDate      time.Time      `json:"LastExecutionDate,omitempty"`
	AdvancedBackupSettings []any          `json:"AdvancedBackupSettings,omitempty"`
}

func (p plan) name() string {
	if v, ok := p.Plan["BackupPlanName"].(string); ok {
		return v
	}
	return ""
}

func (p plan) toWire(includePlan bool) map[string]any {
	w := map[string]any{
		"BackupPlanId":  p.ID,
		"BackupPlanArn": p.ARN,
		"VersionId":     p.VersionID,
		"CreationDate":  epoch(p.CreationDate),
	}
	if p.CreatorRequestId != "" {
		w["CreatorRequestId"] = p.CreatorRequestId
	}
	if !p.LastExecutionDate.IsZero() {
		w["LastExecutionDate"] = epoch(p.LastExecutionDate)
	}
	if p.AdvancedBackupSettings != nil {
		w["AdvancedBackupSettings"] = p.AdvancedBackupSettings
	}
	if includePlan && p.Plan != nil {
		w["BackupPlan"] = p.Plan
	}
	return w
}

func (p plan) listItem() map[string]any {
	w := p.toWire(false)
	w["BackupPlanName"] = p.name()
	return w
}

func (p *Provider) CreateBackupPlan(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	raw, ok := nr.Params["BackupPlan"].(map[string]any)
	if !ok {
		return nil, &model.ProviderError{Code: "MissingParameterValueException", Message: "BackupPlan is required", HTTPStatus: http.StatusBadRequest}
	}
	name, _ := raw["BackupPlanName"].(string)
	if name == "" {
		return nil, &model.ProviderError{Code: "MissingParameterValueException", Message: "BackupPlanName is required", HTTPStatus: http.StatusBadRequest}
	}
	id := uuid.NewString()
	pl := plan{
		ID:               id,
		ARN:              nr.ResourceID("backup-plan", id),
		VersionID:        uuid.NewString(),
		Plan:             raw,
		CreationDate:     clock.Now(),
		CreatorRequestId: strParam(nr.Params, "CreatorRequestId"),
	}
	if v, ok := raw["AdvancedBackupSettings"].([]any); ok {
		pl.AdvancedBackupSettings = v
	}
	if err := p.putJSON(ctx, nr.AccountID, nr.Region, rtPlan, id, pl); err != nil {
		return nil, err
	}
	if tags := stringMap(nr.Params["BackupPlanTags"]); len(tags) > 0 {
		p.saveTags(ctx, nr.AccountID, nr.Region, pl.ARN, tags)
	}
	return provider.OK(map[string]any{
		"BackupPlanId":           pl.ID,
		"BackupPlanArn":          pl.ARN,
		"CreationDate":           epoch(pl.CreationDate),
		"VersionId":              pl.VersionID,
		"AdvancedBackupSettings": pl.AdvancedBackupSettings,
	}), nil
}

func (p *Provider) GetBackupPlan(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "BackupPlanId")
	var pl plan
	if err := p.getJSON(ctx, nr.AccountID, nr.Region, rtPlan, id, &pl); err != nil {
		return nil, &model.ProviderError{Code: "ResourceNotFoundException", Message: "Backup plan not found", HTTPStatus: http.StatusBadRequest}
	}
	return provider.OK(pl.toWire(true)), nil
}

func (p *Provider) UpdateBackupPlan(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "BackupPlanId")
	var pl plan
	if err := p.getJSON(ctx, nr.AccountID, nr.Region, rtPlan, id, &pl); err != nil {
		return nil, &model.ProviderError{Code: "ResourceNotFoundException", Message: "Backup plan not found", HTTPStatus: http.StatusBadRequest}
	}
	if raw, ok := nr.Params["BackupPlan"].(map[string]any); ok {
		pl.Plan = raw
		if v, ok := raw["AdvancedBackupSettings"].([]any); ok {
			pl.AdvancedBackupSettings = v
		}
	}
	pl.VersionID = uuid.NewString()
	if err := p.putJSON(ctx, nr.AccountID, nr.Region, rtPlan, id, pl); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{
		"BackupPlanId":           pl.ID,
		"BackupPlanArn":          pl.ARN,
		"CreationDate":           epoch(pl.CreationDate),
		"VersionId":              pl.VersionID,
		"AdvancedBackupSettings": pl.AdvancedBackupSettings,
	}), nil
}

func (p *Provider) DeleteBackupPlan(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "BackupPlanId")
	var pl plan
	if err := p.getJSON(ctx, nr.AccountID, nr.Region, rtPlan, id, &pl); err != nil {
		return nil, &model.ProviderError{Code: "ResourceNotFoundException", Message: "Backup plan not found", HTTPStatus: http.StatusBadRequest}
	}
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtSelection, "")
	for _, e := range entries {
		var s selection
		if json.Unmarshal(e.Data, &s) == nil && s.BackupPlanID == id {
			_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtSelection, s.ID)
		}
	}
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtPlan, id)
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtTags, pl.ARN)
	return provider.OK(map[string]any{
		"BackupPlanId":  pl.ID,
		"BackupPlanArn": pl.ARN,
		"DeletionDate":  epoch(clock.Now()),
	}), nil
}

func (p *Provider) ListBackupPlans(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, rtPlan, "")
	if err != nil {
		return nil, err
	}
	items := make([]map[string]any, 0, len(entries))
	for _, e := range entries {
		var pl plan
		if json.Unmarshal(e.Data, &pl) == nil {
			items = append(items, pl.listItem())
		}
	}
	max := intParam(nr.Params, "MaxResults", 100)
	token := strParam(nr.Params, "NextToken")
	page, next, err := pagination.Paginate(items, max, token, "ListBackupPlans")
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValueException", Message: err.Error(), HTTPStatus: http.StatusBadRequest}
	}
	resp := map[string]any{"BackupPlansList": page}
	if next != "" {
		resp["NextToken"] = next
	}
	return provider.OK(resp), nil
}

// ─── Selections ───────────────────────────────────────────────────────────────

type selection struct {
	ID               string         `json:"ID"`
	BackupPlanID     string         `json:"BackupPlanID"`
	Selection        map[string]any `json:"Selection"`
	CreationDate     time.Time      `json:"CreationDate"`
	CreatorRequestId string         `json:"CreatorRequestId,omitempty"`
}

func (s selection) name() string {
	if v, ok := s.Selection["SelectionName"].(string); ok {
		return v
	}
	return ""
}

func (s selection) toWire(includeSelection bool) map[string]any {
	w := map[string]any{
		"SelectionId":  s.ID,
		"BackupPlanId": s.BackupPlanID,
		"CreationDate": epoch(s.CreationDate),
	}
	if s.CreatorRequestId != "" {
		w["CreatorRequestId"] = s.CreatorRequestId
	}
	if includeSelection && s.Selection != nil {
		w["BackupSelection"] = s.Selection
	}
	return w
}

func (s selection) listItem() map[string]any {
	w := s.toWire(false)
	w["SelectionName"] = s.name()
	if role, ok := s.Selection["IamRoleArn"].(string); ok {
		w["IamRoleArn"] = role
	}
	return w
}

func (p *Provider) CreateBackupSelection(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	planID := strParam(nr.Params, "BackupPlanId")
	var pl plan
	if err := p.getJSON(ctx, nr.AccountID, nr.Region, rtPlan, planID, &pl); err != nil {
		return nil, &model.ProviderError{Code: "ResourceNotFoundException", Message: "Backup plan not found", HTTPStatus: http.StatusBadRequest}
	}
	raw, ok := nr.Params["BackupSelection"].(map[string]any)
	if !ok {
		return nil, &model.ProviderError{Code: "MissingParameterValueException", Message: "BackupSelection is required", HTTPStatus: http.StatusBadRequest}
	}
	s := selection{
		ID:               uuid.NewString(),
		BackupPlanID:     planID,
		Selection:        raw,
		CreationDate:     clock.Now(),
		CreatorRequestId: strParam(nr.Params, "CreatorRequestId"),
	}
	if err := p.putJSON(ctx, nr.AccountID, nr.Region, rtSelection, s.ID, s); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{
		"SelectionId":  s.ID,
		"BackupPlanId": s.BackupPlanID,
		"CreationDate": epoch(s.CreationDate),
	}), nil
}

func (p *Provider) GetBackupSelection(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "SelectionId")
	var s selection
	if err := p.getJSON(ctx, nr.AccountID, nr.Region, rtSelection, id, &s); err != nil {
		return nil, &model.ProviderError{Code: "ResourceNotFoundException", Message: "Backup selection not found", HTTPStatus: http.StatusBadRequest}
	}
	return provider.OK(s.toWire(true)), nil
}

func (p *Provider) ListBackupSelections(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	planID := strParam(nr.Params, "BackupPlanId")
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, rtSelection, "")
	if err != nil {
		return nil, err
	}
	items := make([]map[string]any, 0, len(entries))
	for _, e := range entries {
		var s selection
		if json.Unmarshal(e.Data, &s) == nil && (planID == "" || s.BackupPlanID == planID) {
			items = append(items, s.listItem())
		}
	}
	max := intParam(nr.Params, "MaxResults", 100)
	token := strParam(nr.Params, "NextToken")
	page, next, err := pagination.Paginate(items, max, token, "ListBackupSelections")
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValueException", Message: err.Error(), HTTPStatus: http.StatusBadRequest}
	}
	resp := map[string]any{"BackupSelectionsList": page}
	if next != "" {
		resp["NextToken"] = next
	}
	return provider.OK(resp), nil
}

func (p *Provider) DeleteBackupSelection(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "SelectionId")
	var s selection
	if err := p.getJSON(ctx, nr.AccountID, nr.Region, rtSelection, id, &s); err != nil {
		return nil, &model.ProviderError{Code: "ResourceNotFoundException", Message: "Backup selection not found", HTTPStatus: http.StatusBadRequest}
	}
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtSelection, id)
	return provider.OK(map[string]any{
		"SelectionId":  s.ID,
		"BackupPlanId": s.BackupPlanID,
	}), nil
}

// ─── Tags ─────────────────────────────────────────────────────────────────────

func (p *Provider) TagResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "ResourceArn")
	tags := p.loadTags(ctx, nr.AccountID, nr.Region, arn)
	for k, v := range stringMap(nr.Params["Tags"]) {
		tags[k] = v
	}
	p.saveTags(ctx, nr.AccountID, nr.Region, arn, tags)
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) UntagResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "ResourceArn")
	tags := p.loadTags(ctx, nr.AccountID, nr.Region, arn)
	for _, key := range stringList(nr.Params["TagKeyList"]) {
		delete(tags, key)
	}
	p.saveTags(ctx, nr.AccountID, nr.Region, arn, tags)
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) ListTags(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "ResourceArn")
	return provider.OK(map[string]any{"Tags": p.loadTags(ctx, nr.AccountID, nr.Region, arn)}), nil
}
