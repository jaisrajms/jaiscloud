// Package redshiftserverless implements a metadata-only Redshift Serverless
// control plane: namespaces, workgroups and tags.
package redshiftserverless

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"

	"github.com/google/uuid"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

const (
	rtNamespace = "redshift_serverless_namespace"
	rtWorkgroup = "redshift_serverless_workgroup"
	rtTags      = "redshift_serverless_tags"
)

type namespace struct {
	NamespaceName     string   `json:"namespaceName"`
	NamespaceID       string   `json:"namespaceId"`
	NamespaceArn      string   `json:"namespaceArn"`
	AdminUsername     string   `json:"adminUsername,omitempty"`
	DbName            string   `json:"dbName,omitempty"`
	KmsKeyId          string   `json:"kmsKeyId,omitempty"`
	IamRoles          []string `json:"iamRoles,omitempty"`
	LogExports        []string `json:"logExports,omitempty"`
	DefaultIamRoleArn string   `json:"defaultIamRoleArn,omitempty"`
	Status            string   `json:"status"`
	CreationDate      string   `json:"creationDate"`
}

type workgroup struct {
	WorkgroupName      string           `json:"workgroupName"`
	NamespaceName      string           `json:"namespaceName"`
	WorkgroupArn       string           `json:"workgroupArn"`
	BaseCapacity       int              `json:"baseCapacity,omitempty"`
	ConfigParameters   []map[string]any `json:"configParameters,omitempty"`
	PubliclyAccessible bool             `json:"publiclyAccessible"`
	Status             string           `json:"status"`
	CreationDate       string           `json:"creationDate"`
}

type Provider struct {
	resources store.ResourceStore
}

func New(resources store.ResourceStore) *Provider {
	return &Provider{resources: resources}
}

func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"RedshiftServerless.CreateNamespace":     p.CreateNamespace,
		"RedshiftServerless.GetNamespace":        p.GetNamespace,
		"RedshiftServerless.UpdateNamespace":     p.UpdateNamespace,
		"RedshiftServerless.DeleteNamespace":     p.DeleteNamespace,
		"RedshiftServerless.ListNamespaces":      p.ListNamespaces,
		"RedshiftServerless.CreateWorkgroup":     p.CreateWorkgroup,
		"RedshiftServerless.GetWorkgroup":        p.GetWorkgroup,
		"RedshiftServerless.UpdateWorkgroup":     p.UpdateWorkgroup,
		"RedshiftServerless.DeleteWorkgroup":     p.DeleteWorkgroup,
		"RedshiftServerless.ListWorkgroups":      p.ListWorkgroups,
		"RedshiftServerless.TagResource":         p.TagResource,
		"RedshiftServerless.UntagResource":       p.UntagResource,
		"RedshiftServerless.ListTagsForResource": p.ListTagsForResource,
	}
}

func str(params map[string]any, key string) string {
	v, _ := params[key].(string)
	return v
}

func stringList(v any) []string {
	raw, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		if s, ok := item.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

func intValue(params map[string]any, key string) int {
	switch v := params[key].(type) {
	case float64:
		return int(v)
	case int:
		return v
	}
	return 0
}

func boolValue(params map[string]any, key string) bool {
	switch v := params[key].(type) {
	case bool:
		return v
	case string:
		return v == "true"
	}
	return false
}

func tagMap(v any) map[string]any {
	out := map[string]any{}
	raw, ok := v.([]any)
	if !ok {
		return out
	}
	for _, item := range raw {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		key, _ := m["key"].(string)
		if key == "" {
			key, _ = m["Key"].(string)
		}
		if key == "" {
			continue
		}
		value, _ := m["value"].(string)
		if _, ok := m["value"]; !ok {
			value, _ = m["Value"].(string)
		}
		out[key] = value
	}
	return out
}

func tagList(tags map[string]any) []map[string]any {
	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]map[string]any, 0, len(keys))
	for _, k := range keys {
		out = append(out, map[string]any{"key": k, "value": fmt.Sprint(tags[k])})
	}
	return out
}

func (p *Provider) loadTags(ctx context.Context, account, region, arn string) map[string]any {
	e, err := p.resources.Get(ctx, account, region, rtTags, arn)
	if err != nil {
		return map[string]any{}
	}
	var m map[string]any
	_ = json.Unmarshal(e.Data, &m)
	if m == nil {
		return map[string]any{}
	}
	return m
}

func (p *Provider) saveTags(ctx context.Context, account, region, arn string, tags map[string]any) {
	data, _ := json.Marshal(tags)
	_ = p.resources.Upsert(ctx, account, region, store.ResourceEntry{Type: rtTags, ID: arn, Data: data})
}

func (p *Provider) CreateNamespace(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := str(nr.Params, "namespaceName")
	if name == "" {
		return nil, model.NewProviderError("ValidationException", "namespaceName is required", http.StatusBadRequest)
	}
	ns := namespace{
		NamespaceName:     name,
		NamespaceID:       uuid.NewString(),
		NamespaceArn:      nr.ResourceID("redshift-serverless-namespace", uuid.NewString()),
		AdminUsername:     str(nr.Params, "adminUsername"),
		DbName:            str(nr.Params, "dbName"),
		KmsKeyId:          str(nr.Params, "kmsKeyId"),
		IamRoles:          stringList(nr.Params["iamRoles"]),
		LogExports:        stringList(nr.Params["logExports"]),
		DefaultIamRoleArn: str(nr.Params, "defaultIamRoleArn"),
		Status:            "AVAILABLE",
		CreationDate:      clock.Now().UTC().Format("2006-01-02T15:04:05.000Z"),
	}
	data, _ := json.Marshal(ns)
	if err := p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtNamespace, ID: name, Data: data}); err != nil {
		if errors.Is(err, store.ErrAlreadyExists) {
			return nil, model.NewProviderError("ConflictException", "Namespace already exists", http.StatusConflict)
		}
		return nil, err
	}
	if tags := tagMap(nr.Params["tags"]); len(tags) > 0 {
		p.saveTags(ctx, nr.AccountID, nr.Region, ns.NamespaceArn, tags)
	}
	return provider.OK(map[string]any{"namespace": ns}), nil
}

func (p *Provider) GetNamespace(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := str(nr.Params, "namespaceName")
	var ns namespace
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, rtNamespace, name, &ns); err != nil {
		return nil, model.NewProviderError("ResourceNotFoundException", "Namespace not found", http.StatusNotFound)
	}
	return provider.OK(map[string]any{"namespace": ns}), nil
}

func (p *Provider) UpdateNamespace(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := str(nr.Params, "namespaceName")
	var ns namespace
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, rtNamespace, name, &ns); err != nil {
		return nil, model.NewProviderError("ResourceNotFoundException", "Namespace not found", http.StatusNotFound)
	}
	if v := str(nr.Params, "adminUsername"); v != "" {
		ns.AdminUsername = v
	}
	if v := str(nr.Params, "dbName"); v != "" {
		ns.DbName = v
	}
	if v := str(nr.Params, "kmsKeyId"); v != "" {
		ns.KmsKeyId = v
	}
	if v := str(nr.Params, "defaultIamRoleArn"); v != "" {
		ns.DefaultIamRoleArn = v
	}
	if v, ok := nr.Params["iamRoles"]; ok {
		ns.IamRoles = stringList(v)
	}
	if v, ok := nr.Params["logExports"]; ok {
		ns.LogExports = stringList(v)
	}
	if err := saveEntry(ctx, p.resources, nr.AccountID, nr.Region, rtNamespace, name, ns); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"namespace": ns}), nil
}

func (p *Provider) DeleteNamespace(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := str(nr.Params, "namespaceName")
	var ns namespace
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, rtNamespace, name, &ns); err != nil {
		return nil, model.NewProviderError("ResourceNotFoundException", "Namespace not found", http.StatusNotFound)
	}
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtNamespace, name)
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtTags, ns.NamespaceArn)
	return provider.OK(map[string]any{"namespace": ns}), nil
}

func (p *Provider) ListNamespaces(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtNamespace, "")
	out := make([]namespace, 0, len(entries))
	for _, e := range entries {
		var ns namespace
		if json.Unmarshal(e.Data, &ns) == nil {
			out = append(out, ns)
		}
	}
	return provider.OK(map[string]any{"namespaces": out}), nil
}

func (p *Provider) CreateWorkgroup(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := str(nr.Params, "workgroupName")
	if name == "" {
		return nil, model.NewProviderError("ValidationException", "workgroupName is required", http.StatusBadRequest)
	}
	nsName := str(nr.Params, "namespaceName")
	if nsName == "" {
		return nil, model.NewProviderError("ValidationException", "namespaceName is required", http.StatusBadRequest)
	}
	var ns namespace
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, rtNamespace, nsName, &ns); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, model.NewProviderError("ResourceNotFoundException", "Namespace not found: "+nsName, http.StatusNotFound)
		}
		return nil, err
	}
	// A duplicate name is the first conflict AWS reports. A namespace can also
	// hold at most one workgroup, so a second workgroup for the same namespace
	// is ConflictException even under a different name.
	existing, err := p.resources.List(ctx, nr.AccountID, nr.Region, rtWorkgroup, "")
	if err != nil {
		return nil, err
	}
	for _, e := range existing {
		var wg workgroup
		if json.Unmarshal(e.Data, &wg) != nil {
			continue
		}
		if wg.WorkgroupName == name {
			return nil, model.NewProviderError("ConflictException",
				"The workgroup with name "+name+" already exists.", http.StatusConflict)
		}
	}
	for _, e := range existing {
		var wg workgroup
		if json.Unmarshal(e.Data, &wg) != nil {
			continue
		}
		if wg.NamespaceName == nsName {
			return nil, model.NewProviderError("ConflictException",
				"The namespace "+nsName+" already has a workgroup ("+wg.WorkgroupName+").", http.StatusConflict)
		}
	}
	var params []map[string]any
	if raw, ok := nr.Params["configParameters"].([]any); ok {
		for _, item := range raw {
			if m, ok := item.(map[string]any); ok {
				params = append(params, m)
			}
		}
	}
	wg := workgroup{
		WorkgroupName:      name,
		NamespaceName:      nsName,
		WorkgroupArn:       nr.ResourceID("redshift-serverless-workgroup", name),
		BaseCapacity:       intValue(nr.Params, "baseCapacity"),
		ConfigParameters:   params,
		PubliclyAccessible: boolValue(nr.Params, "publiclyAccessible"),
		Status:             "AVAILABLE",
		CreationDate:       clock.Now().UTC().Format("2006-01-02T15:04:05.000Z"),
	}
	data, _ := json.Marshal(wg)
	if err := p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtWorkgroup, ID: name, Data: data}); err != nil {
		if errors.Is(err, store.ErrAlreadyExists) {
			// AWS refuses a second workgroup with the same name; the held record
			// is left untouched.
			return nil, model.NewProviderError("ConflictException",
				"The workgroup with name "+name+" already exists.", http.StatusConflict)
		}
		return nil, err
	}
	if tags := tagMap(nr.Params["tags"]); len(tags) > 0 {
		p.saveTags(ctx, nr.AccountID, nr.Region, wg.WorkgroupArn, tags)
	}
	return provider.OK(map[string]any{"workgroup": wg}), nil
}

func (p *Provider) GetWorkgroup(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := str(nr.Params, "workgroupName")
	var wg workgroup
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, rtWorkgroup, name, &wg); err != nil {
		return nil, model.NewProviderError("ResourceNotFoundException", "Workgroup not found", http.StatusNotFound)
	}
	return provider.OK(map[string]any{"workgroup": wg}), nil
}

func (p *Provider) UpdateWorkgroup(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := str(nr.Params, "workgroupName")
	var wg workgroup
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, rtWorkgroup, name, &wg); err != nil {
		return nil, model.NewProviderError("ResourceNotFoundException", "Workgroup not found", http.StatusNotFound)
	}
	if v := intValue(nr.Params, "baseCapacity"); v > 0 {
		wg.BaseCapacity = v
	}
	if _, ok := nr.Params["publiclyAccessible"]; ok {
		wg.PubliclyAccessible = boolValue(nr.Params, "publiclyAccessible")
	}
	if raw, ok := nr.Params["configParameters"].([]any); ok {
		wg.ConfigParameters = nil
		for _, item := range raw {
			if m, ok := item.(map[string]any); ok {
				wg.ConfigParameters = append(wg.ConfigParameters, m)
			}
		}
	}
	if err := saveEntry(ctx, p.resources, nr.AccountID, nr.Region, rtWorkgroup, name, wg); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"workgroup": wg}), nil
}

func (p *Provider) DeleteWorkgroup(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := str(nr.Params, "workgroupName")
	var wg workgroup
	if err := loadEntry(ctx, p.resources, nr.AccountID, nr.Region, rtWorkgroup, name, &wg); err != nil {
		return nil, model.NewProviderError("ResourceNotFoundException", "Workgroup not found", http.StatusNotFound)
	}
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtWorkgroup, name)
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtTags, wg.WorkgroupArn)
	return provider.OK(map[string]any{"workgroup": wg}), nil
}

func (p *Provider) ListWorkgroups(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtWorkgroup, "")
	out := make([]workgroup, 0, len(entries))
	for _, e := range entries {
		var wg workgroup
		if json.Unmarshal(e.Data, &wg) == nil {
			out = append(out, wg)
		}
	}
	return provider.OK(map[string]any{"workgroups": out}), nil
}

func (p *Provider) TagResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := str(nr.Params, "resourceArn")
	tags := p.loadTags(ctx, nr.AccountID, nr.Region, arn)
	for k, v := range tagMap(nr.Params["tags"]) {
		tags[k] = v
	}
	p.saveTags(ctx, nr.AccountID, nr.Region, arn, tags)
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) UntagResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := str(nr.Params, "resourceArn")
	tags := p.loadTags(ctx, nr.AccountID, nr.Region, arn)
	for _, key := range stringList(nr.Params["tagKeys"]) {
		delete(tags, key)
	}
	p.saveTags(ctx, nr.AccountID, nr.Region, arn, tags)
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) ListTagsForResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := str(nr.Params, "resourceArn")
	return provider.OK(map[string]any{"tags": tagList(p.loadTags(ctx, nr.AccountID, nr.Region, arn))}), nil
}

func loadEntry(ctx context.Context, res store.ResourceStore, account, region, resType, id string, out any) error {
	e, err := res.Get(ctx, account, region, resType, id)
	if err != nil {
		return err
	}
	return json.Unmarshal(e.Data, out)
}

func saveEntry(ctx context.Context, res store.ResourceStore, account, region, resType, id string, out any) error {
	data, _ := json.Marshal(out)
	entry := store.ResourceEntry{Type: resType, ID: id, Data: data}
	if _, err := res.Get(ctx, account, region, resType, id); err != nil {
		return res.Create(ctx, account, region, entry)
	}
	return res.Update(ctx, account, region, entry)
}
