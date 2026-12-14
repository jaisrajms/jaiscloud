package rds

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/pagination"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

const (
	rtDBSnapshot = "rds_db_snapshot"
	rtRDSTags    = "rds_tags"
)

type dbSnapshot struct {
	DBSnapshotIdentifier string    `json:"DBSnapshotIdentifier"`
	DBInstanceIdentifier string    `json:"DBInstanceIdentifier"`
	SnapshotType         string    `json:"SnapshotType"`
	Status               string    `json:"Status"`
	Engine               string    `json:"Engine"`
	EngineVersion        string    `json:"EngineVersion"`
	AllocatedStorage     int       `json:"AllocatedStorage"`
	ARN                  string    `json:"ARN"`
	SnapshotCreateTime   time.Time `json:"SnapshotCreateTime"`
}

func (s dbSnapshot) toWire() map[string]any {
	return map[string]any{
		"DBSnapshotIdentifier": s.DBSnapshotIdentifier,
		"DBInstanceIdentifier": s.DBInstanceIdentifier,
		"SnapshotType":         s.SnapshotType,
		"Status":               s.Status,
		"Engine":               s.Engine,
		"EngineVersion":        s.EngineVersion,
		"AllocatedStorage":     fmt.Sprintf("%d", s.AllocatedStorage),
		"DBSnapshotArn":        s.ARN,
		"SnapshotCreateTime":   s.SnapshotCreateTime.UTC().Format(time.RFC3339),
	}
}

func (p *RelationalProvider) snapshotWire(ctx context.Context, account, region string, s dbSnapshot) map[string]any {
	w := s.toWire()
	w["TagList"] = tagsToList(loadRDSTags(ctx, p.resources, account, region, s.ARN))
	return w
}

func (p *RelationalProvider) CreateDBSnapshot(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	snapID := strParam(nr.Params, "DBSnapshotIdentifier")
	instanceID := strParam(nr.Params, "DBInstanceIdentifier")
	if snapID == "" || instanceID == "" {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: "DBSnapshotIdentifier and DBInstanceIdentifier are required", HTTPStatus: http.StatusBadRequest}
	}
	// Source instance must exist
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtDBInstance, instanceID)
	if err != nil {
		return nil, &model.ProviderError{Code: "DBInstanceNotFound", Message: "DB instance " + instanceID + " not found", HTTPStatus: http.StatusNotFound}
	}
	var inst dbInstance
	_ = json.Unmarshal(e.Data, &inst)

	snap := dbSnapshot{
		DBSnapshotIdentifier: snapID,
		DBInstanceIdentifier: instanceID,
		SnapshotType:         "manual",
		Status:               "available",
		Engine:               inst.Engine,
		EngineVersion:        inst.EngineVersion,
		AllocatedStorage:     inst.AllocatedStorage,
		ARN:                  nr.ResourceID("rds-snapshot", snapID),
		SnapshotCreateTime:   clock.Now(),
	}
	data, _ := json.Marshal(snap)
	if err := p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtDBSnapshot, ID: snapID, Data: data}); err != nil {
		if err == store.ErrAlreadyExists {
			return nil, &model.ProviderError{Code: "DBSnapshotAlreadyExists", Message: "snapshot " + snapID + " already exists", HTTPStatus: http.StatusBadRequest}
		}
		return nil, err
	}
	if tags := extractRDSTags(nr.Params); len(tags) > 0 {
		saveRDSTags(ctx, p.resources, nr.AccountID, nr.Region, snap.ARN, tags)
	}
	return provider.OK(map[string]any{"DBSnapshot": p.snapshotWire(ctx, nr.AccountID, nr.Region, snap)}), nil
}

func (p *RelationalProvider) DescribeDBSnapshots(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	snapID := strParam(nr.Params, "DBSnapshotIdentifier")
	instanceID := strParam(nr.Params, "DBInstanceIdentifier")
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtDBSnapshot, "")
	var snaps []map[string]any
	for _, e := range entries {
		var s dbSnapshot
		if json.Unmarshal(e.Data, &s) != nil {
			continue
		}
		if snapID != "" && s.DBSnapshotIdentifier != snapID {
			continue
		}
		if instanceID != "" && s.DBInstanceIdentifier != instanceID {
			continue
		}
		snaps = append(snaps, p.snapshotWire(ctx, nr.AccountID, nr.Region, s))
	}
	if snaps == nil {
		snaps = []map[string]any{}
	}
	return provider.OK(map[string]any{"DBSnapshots": snaps}), nil
}

func (p *RelationalProvider) DeleteDBSnapshot(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	snapID := strParam(nr.Params, "DBSnapshotIdentifier")
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtDBSnapshot, snapID)
	if err != nil {
		return nil, &model.ProviderError{Code: "DBSnapshotNotFound", Message: "snapshot " + snapID + " not found", HTTPStatus: http.StatusNotFound}
	}
	var s dbSnapshot
	_ = json.Unmarshal(e.Data, &s)
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtDBSnapshot, snapID)
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtRDSTags, s.ARN)
	return provider.OK(map[string]any{"DBSnapshot": s.toWire()}), nil
}

func (p *RelationalProvider) CopyDBSnapshot(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	srcID := strParam(nr.Params, "SourceDBSnapshotIdentifier")
	tgtID := strParam(nr.Params, "TargetDBSnapshotIdentifier")
	if srcID == "" || tgtID == "" {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: "SourceDBSnapshotIdentifier and TargetDBSnapshotIdentifier are required", HTTPStatus: http.StatusBadRequest}
	}
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtDBSnapshot, srcID)
	if err != nil {
		return nil, &model.ProviderError{Code: "DBSnapshotNotFound", Message: "source snapshot " + srcID + " not found", HTTPStatus: http.StatusNotFound}
	}
	var src dbSnapshot
	_ = json.Unmarshal(e.Data, &src)

	snap := dbSnapshot{
		DBSnapshotIdentifier: tgtID,
		DBInstanceIdentifier: src.DBInstanceIdentifier,
		SnapshotType:         "manual",
		Status:               "available",
		Engine:               src.Engine,
		EngineVersion:        src.EngineVersion,
		AllocatedStorage:     src.AllocatedStorage,
		ARN:                  nr.ResourceID("rds-snapshot", tgtID),
		SnapshotCreateTime:   clock.Now(),
	}
	data, _ := json.Marshal(snap)
	if err := p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtDBSnapshot, ID: tgtID, Data: data}); err == store.ErrAlreadyExists {
		return nil, &model.ProviderError{Code: "DBSnapshotAlreadyExists", Message: "snapshot " + tgtID + " already exists", HTTPStatus: http.StatusBadRequest}
	}
	tags := map[string]string{}
	if boolParam(nr.Params, "CopyTags") || len(extractRDSTags(nr.Params)) > 0 {
		for k, v := range loadRDSTags(ctx, p.resources, nr.AccountID, nr.Region, src.ARN) {
			tags[k] = v
		}
	}
	for k, v := range extractRDSTags(nr.Params) {
		tags[k] = v
	}
	if len(tags) > 0 {
		saveRDSTags(ctx, p.resources, nr.AccountID, nr.Region, snap.ARN, tags)
	}
	return provider.OK(map[string]any{"DBSnapshot": p.snapshotWire(ctx, nr.AccountID, nr.Region, snap)}), nil
}

// ─── Tagging ──────────────────────────────────────────────────────────────────

// extractRDSTags reads Tags.Tag.N.Key / Tags.Tag.N.Value from Query-protocol params.
func extractRDSTags(params map[string]any) map[string]string {
	tags := map[string]string{}
	for i := 1; ; i++ {
		k := strParam(params, fmt.Sprintf("Tags.Tag.%d.Key", i))
		if k == "" {
			break
		}
		tags[k] = strParam(params, fmt.Sprintf("Tags.Tag.%d.Value", i))
	}
	return tags
}

func extractRDSTagKeys(params map[string]any) []string {
	var keys []string
	for i := 1; ; i++ {
		k := strParam(params, fmt.Sprintf("TagKeys.member.%d", i))
		if k == "" {
			break
		}
		keys = append(keys, k)
	}
	return keys
}

func loadRDSTags(ctx context.Context, res store.ResourceStore, account, region, arn string) map[string]string {
	e, err := res.Get(ctx, account, region, rtRDSTags, arn)
	if err != nil {
		return map[string]string{}
	}
	var m map[string]string
	_ = json.Unmarshal(e.Data, &m)
	return m
}

func saveRDSTags(ctx context.Context, res store.ResourceStore, account, region, arn string, tags map[string]string) {
	data, _ := json.Marshal(tags)
	entry := store.ResourceEntry{Type: rtRDSTags, ID: arn, Data: data}
	_ = res.Upsert(ctx, account, region, entry)
}

// updateRDSTags performs an atomic read-modify-write of the tag map for one
// resource so concurrent AddTagsToResource/RemoveTagsFromResource calls do not
// clobber each other's changes.
func (p *RelationalProvider) updateRDSTags(ctx context.Context, account, region, arn string, mutate func(map[string]string)) error {
	_, err := p.resources.UpsertAtomic(ctx, account, region, rtRDSTags, arn,
		func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
			tags := map[string]string{}
			if exists && len(current.Data) > 0 {
				if err := json.Unmarshal(current.Data, &tags); err != nil {
					return store.ResourceEntry{}, err
				}
			}
			if tags == nil {
				tags = map[string]string{}
			}
			mutate(tags)
			data, err := json.Marshal(tags)
			if err != nil {
				return store.ResourceEntry{}, err
			}
			return store.ResourceEntry{Data: data}, nil
		})
	return err
}

func (p *RelationalProvider) AddTagsToResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "ResourceName")
	if !p.rdsResourceExists(ctx, nr.AccountID, nr.Region, arn) {
		return nil, rdsResourceNotFound(arn)
	}
	newTags := extractRDSTags(nr.Params)
	if err := p.updateRDSTags(ctx, nr.AccountID, nr.Region, arn, func(existing map[string]string) {
		for k, v := range newTags {
			existing[k] = v
		}
	}); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

func (p *RelationalProvider) RemoveTagsFromResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "ResourceName")
	if !p.rdsResourceExists(ctx, nr.AccountID, nr.Region, arn) {
		return nil, rdsResourceNotFound(arn)
	}
	keys := extractRDSTagKeys(nr.Params)
	if err := p.updateRDSTags(ctx, nr.AccountID, nr.Region, arn, func(existing map[string]string) {
		for _, k := range keys {
			delete(existing, k)
		}
	}); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

func (p *RelationalProvider) ListTagsForResource(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := strParam(nr.Params, "ResourceName")
	if !p.rdsResourceExists(ctx, nr.AccountID, nr.Region, arn) {
		return nil, rdsResourceNotFound(arn)
	}
	tags := loadRDSTags(ctx, p.resources, nr.AccountID, nr.Region, arn)
	list := make([]map[string]any, 0, len(tags))
	for k, v := range tags {
		list = append(list, map[string]any{"Key": k, "Value": v})
	}
	return provider.OK(map[string]any{"TagList": list}), nil
}

func rdsResourceNotFound(arn string) *model.ProviderError {
	return &model.ProviderError{Code: "ResourceNotFoundFault", Message: "The resource " + arn + " could not be found", HTTPStatus: http.StatusNotFound}
}

// rdsResourceExists checks the ARN against the modeled RDS stores. ARNs for
// resource types JaisCloud does not model are accepted (and simply have no
// tags), so clients that tag another RDS surface are not rejected.
func (p *RelationalProvider) rdsResourceExists(ctx context.Context, account, region, arn string) bool {
	parts := strings.Split(arn, ":")
	if len(parts) < 6 || parts[2] != "rds" {
		return false
	}
	resource := strings.Join(parts[5:], ":")
	exists := func(resType, id string) bool {
		_, err := p.resources.Get(ctx, account, region, resType, id)
		return err == nil
	}
	switch {
	case strings.HasPrefix(resource, "db:"):
		return exists(rtDBInstance, strings.TrimPrefix(resource, "db:"))
	case strings.HasPrefix(resource, "cluster:"):
		return exists(rtDBCluster, strings.TrimPrefix(resource, "cluster:"))
	case strings.HasPrefix(resource, "subgrp:"):
		return exists(rtDBSubnetGroup, strings.TrimPrefix(resource, "subgrp:"))
	case strings.HasPrefix(resource, "pg:"):
		return exists(rtDBParameterGroup, strings.TrimPrefix(resource, "pg:"))
	case strings.HasPrefix(resource, "cluster-pg:"):
		return exists(rtDBClusterParameterGroup, strings.TrimPrefix(resource, "cluster-pg:"))
	case strings.HasPrefix(resource, "snapshot:"):
		return exists(rtDBSnapshot, strings.TrimPrefix(resource, "snapshot:"))
	case strings.HasPrefix(resource, "og:"):
		return exists(rtDBOptionGroup, strings.TrimPrefix(resource, "og:"))
	default:
		return true
	}
}

// ─── DB Parameter Groups ──────────────────────────────────────────────────────

type dbParameter struct {
	ParameterName        string `json:"ParameterName"`
	ParameterValue       string `json:"ParameterValue"`
	ApplyMethod          string `json:"ApplyMethod,omitempty"`
	Source               string `json:"Source,omitempty"`
	ApplyType            string `json:"ApplyType,omitempty"`
	DataType             string `json:"DataType,omitempty"`
	IsModifiable         bool   `json:"IsModifiable,omitempty"`
	Description          string `json:"Description,omitempty"`
	AllowedValues        string `json:"AllowedValues,omitempty"`
	MinimumEngineVersion string `json:"MinimumEngineVersion,omitempty"`
}

func (p dbParameter) toWire() map[string]any {
	source := p.Source
	if source == "" {
		source = "user"
	}
	applyType := p.ApplyType
	if applyType == "" {
		applyType = "dynamic"
	}
	dataType := p.DataType
	if dataType == "" {
		dataType = "string"
	}
	return map[string]any{
		"ParameterName":        p.ParameterName,
		"ParameterValue":       p.ParameterValue,
		"Source":               source,
		"ApplyType":            applyType,
		"DataType":             dataType,
		"IsModifiable":         true,
		"ApplyMethod":          p.ApplyMethod,
		"Description":          p.Description,
		"AllowedValues":        p.AllowedValues,
		"MinimumEngineVersion": p.MinimumEngineVersion,
	}
}

func parameterFromParams(params map[string]any, base string) (dbParameter, bool) {
	name := strParam(params, base+".ParameterName")
	if name == "" {
		return dbParameter{}, false
	}
	applyMethod := strParam(params, base+".ApplyMethod")
	return dbParameter{
		ParameterName:  name,
		ParameterValue: strParam(params, base+".ParameterValue"),
		ApplyMethod:    applyMethod,
		Source:         "user",
		DataType:       "string",
		IsModifiable:   true,
	}, true
}

// extractRDSParameters reads parameter lists from either the SDK v2
// Parameters.Parameter.N shape or the legacy Parameters.member.N shape.
func extractRDSParameters(params map[string]any) []dbParameter {
	var out []dbParameter
	for _, prefix := range []string{"Parameters.Parameter", "Parameters.member"} {
		for i := 1; ; i++ {
			param, ok := parameterFromParams(params, fmt.Sprintf("%s.%d", prefix, i))
			if !ok {
				break
			}
			out = append(out, param)
		}
		if len(out) > 0 {
			break
		}
	}
	return out
}

// extractRDSClusterParameterNames reads the name-only list used by reset.
func extractRDSClusterParameterNames(params map[string]any) []string {
	var out []string
	for _, prefix := range []string{"Parameters.Parameter", "Parameters.member"} {
		for i := 1; ; i++ {
			name := strParam(params, fmt.Sprintf("%s.%d.ParameterName", prefix, i))
			if name == "" {
				break
			}
			out = append(out, name)
		}
		if len(out) > 0 {
			break
		}
	}
	return out
}

func upsertDBParameters(existing, incoming []dbParameter, family string) []dbParameter {
	index := make(map[string]int, len(existing))
	for i, p := range existing {
		index[p.ParameterName] = i
	}
	for _, p := range incoming {
		p.Source = "user"
		p.ApplyType = applyTypeFor(family, p.ParameterName)
		if p.ApplyMethod == "" {
			if p.ApplyType == "static" {
				p.ApplyMethod = "pending-reboot"
			} else {
				p.ApplyMethod = "immediate"
			}
		}
		p.DataType = "string"
		p.IsModifiable = true
		if i, ok := index[p.ParameterName]; ok {
			existing[i] = p
			continue
		}
		index[p.ParameterName] = len(existing)
		existing = append(existing, p)
	}
	return existing
}

func parameterPages(parameters []dbParameter, params map[string]any, op string) ([]map[string]any, string, error) {
	maxRecords := intParam(params, "MaxRecords", 100)
	marker := strParam(params, "Marker")
	page, next, err := pagination.Paginate(parameters, maxRecords, marker, op)
	if err != nil {
		return nil, "", err
	}
	list := make([]map[string]any, 0, len(page))
	for _, p := range page {
		list = append(list, p.toWire())
	}
	return list, next, nil
}

type dbParameterGroup struct {
	DBParameterGroupName   string        `json:"DBParameterGroupName"`
	DBParameterGroupFamily string        `json:"DBParameterGroupFamily"`
	Description            string        `json:"Description"`
	DBParameterGroupArn    string        `json:"DBParameterGroupArn"`
	Parameters             []dbParameter `json:"Parameters,omitempty"`
}

func (g dbParameterGroup) toWire() map[string]any {
	return map[string]any{
		"DBParameterGroupName":   g.DBParameterGroupName,
		"DBParameterGroupFamily": g.DBParameterGroupFamily,
		"Description":            g.Description,
		"DBParameterGroupArn":    g.DBParameterGroupArn,
	}
}

func (p *RelationalProvider) CreateDBParameterGroup(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "DBParameterGroupName")
	if name == "" {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: "DBParameterGroupName is required", HTTPStatus: http.StatusBadRequest}
	}
	grp := dbParameterGroup{
		DBParameterGroupName:   name,
		DBParameterGroupFamily: strParam(nr.Params, "DBParameterGroupFamily"),
		Description:            strParam(nr.Params, "Description"),
		DBParameterGroupArn:    nr.ResourceID("rds-pg", name),
		Parameters:             []dbParameter{},
	}
	data, _ := json.Marshal(grp)
	if err := p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtDBParameterGroup, ID: name, Data: data}); err != nil {
		if err == store.ErrAlreadyExists {
			return nil, &model.ProviderError{Code: "DBParameterGroupAlreadyExists", Message: "DB parameter group already exists", HTTPStatus: http.StatusBadRequest}
		}
		return nil, err
	}
	if tags := extractRDSTags(nr.Params); len(tags) > 0 {
		saveRDSTags(ctx, p.resources, nr.AccountID, nr.Region, grp.DBParameterGroupArn, tags)
	}
	return provider.OK(map[string]any{"DBParameterGroup": grp.toWire()}), nil
}

func (p *RelationalProvider) DescribeDBParameterGroups(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "DBParameterGroupName")
	if name != "" {
		e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtDBParameterGroup, name)
		if err == store.ErrNotFound {
			return nil, &model.ProviderError{Code: "DBParameterGroupNotFound", Message: "DB parameter group not found", HTTPStatus: http.StatusNotFound}
		}
		if err != nil {
			return nil, err
		}
		var grp dbParameterGroup
		json.Unmarshal(e.Data, &grp)
		return provider.OK(map[string]any{"DBParameterGroups": []any{grp.toWire()}}), nil
	}
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, rtDBParameterGroup, "")
	if err != nil {
		return nil, err
	}
	groups := make([]any, 0, len(entries))
	for _, e := range entries {
		var grp dbParameterGroup
		json.Unmarshal(e.Data, &grp)
		groups = append(groups, grp.toWire())
	}
	return provider.OK(map[string]any{"DBParameterGroups": groups}), nil
}

func (p *RelationalProvider) ModifyDBParameterGroup(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "DBParameterGroupName")
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtDBParameterGroup, name)
	if err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "DBParameterGroupNotFound", Message: "DB parameter group not found", HTTPStatus: http.StatusNotFound}
	}
	if err != nil {
		return nil, err
	}
	var grp dbParameterGroup
	if err := json.Unmarshal(e.Data, &grp); err != nil {
		return nil, err
	}
	grp.Parameters = upsertDBParameters(grp.Parameters, extractRDSParameters(nr.Params), grp.DBParameterGroupFamily)
	data, _ := json.Marshal(grp)
	if err := p.resources.Update(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtDBParameterGroup, ID: name, Data: data}); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"DBParameterGroupName": name}), nil
}

func (p *RelationalProvider) DescribeDBParameters(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "DBParameterGroupName")
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtDBParameterGroup, name)
	if err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "DBParameterGroupNotFound", Message: "DB parameter group not found", HTTPStatus: http.StatusNotFound}
	}
	if err != nil {
		return nil, err
	}
	var grp dbParameterGroup
	if err := json.Unmarshal(e.Data, &grp); err != nil {
		return nil, err
	}
	source := strParam(nr.Params, "Source")
	filtered := make([]dbParameter, 0, len(grp.Parameters))
	for _, param := range grp.Parameters {
		if source != "" && param.toWire()["Source"] != source {
			continue
		}
		filtered = append(filtered, param)
	}
	list, next, err := parameterPages(filtered, nr.Params, "DescribeDBParameters")
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: err.Error(), HTTPStatus: http.StatusBadRequest}
	}
	resp := map[string]any{"Parameters": list}
	if next != "" {
		resp["Marker"] = next
	}
	return provider.OK(resp), nil
}

func (p *RelationalProvider) ResetDBParameterGroup(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "DBParameterGroupName")
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtDBParameterGroup, name)
	if err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "DBParameterGroupNotFound", Message: "DB parameter group not found", HTTPStatus: http.StatusNotFound}
	}
	if err != nil {
		return nil, err
	}
	var grp dbParameterGroup
	if err := json.Unmarshal(e.Data, &grp); err != nil {
		return nil, err
	}
	if boolParam(nr.Params, "ResetAllParameters") {
		grp.Parameters = nil
	} else {
		remove := map[string]bool{}
		for _, n := range extractRDSClusterParameterNames(nr.Params) {
			remove[n] = true
		}
		remaining := make([]dbParameter, 0, len(grp.Parameters))
		for _, param := range grp.Parameters {
			if !remove[param.ParameterName] {
				remaining = append(remaining, param)
			}
		}
		grp.Parameters = remaining
	}
	data, _ := json.Marshal(grp)
	if err := p.resources.Update(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtDBParameterGroup, ID: name, Data: data}); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"DBParameterGroupName": name}), nil
}

// parameterGroupInUse reports whether an instance (or cluster) still references
// the group. AWS rejects deletion with InvalidDBParameterGroupState.
func (p *RelationalProvider) parameterGroupInUse(ctx context.Context, account, region, name string) bool {
	entries, _ := p.resources.List(ctx, account, region, rtDBInstance, "")
	for _, e := range entries {
		var inst dbInstance
		if json.Unmarshal(e.Data, &inst) == nil && inst.DBParameterGroupName == name {
			return true
		}
	}
	clusters, _ := p.resources.List(ctx, account, region, rtDBCluster, "")
	for _, e := range clusters {
		var c dbCluster
		if json.Unmarshal(e.Data, &c) == nil && c.DBClusterParameterGroupName == name {
			return true
		}
	}
	return false
}

func (p *RelationalProvider) DeleteDBParameterGroup(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "DBParameterGroupName")
	if p.parameterGroupInUse(ctx, nr.AccountID, nr.Region, name) {
		return nil, &model.ProviderError{Code: "InvalidDBParameterGroupState",
			Message:    fmt.Sprintf("The parameter group %s is in use", name),
			HTTPStatus: http.StatusBadRequest}
	}
	if err := p.resources.Delete(ctx, nr.AccountID, nr.Region, rtDBParameterGroup, name); err != nil {
		if err == store.ErrNotFound {
			return nil, &model.ProviderError{Code: "DBParameterGroupNotFound", Message: "DB parameter group not found", HTTPStatus: http.StatusNotFound}
		}
		return nil, err
	}
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtRDSTags, nr.ResourceID("rds-pg", name))
	return provider.OK(map[string]any{}), nil
}

func (p *RelationalProvider) DeleteDBParameterGroupIgnoreNotFound(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.DeleteDBParameterGroup(ctx, nr)
}

// ─── DB Cluster Parameter Groups ──────────────────────────────────────────────

type dbClusterParameterGroup struct {
	DBClusterParameterGroupName string        `json:"DBClusterParameterGroupName"`
	DBParameterGroupFamily      string        `json:"DBParameterGroupFamily"`
	Description                 string        `json:"Description"`
	DBClusterParameterGroupArn  string        `json:"DBClusterParameterGroupArn"`
	Parameters                  []dbParameter `json:"Parameters,omitempty"`
}

func (g dbClusterParameterGroup) toWire() map[string]any {
	return map[string]any{
		"DBClusterParameterGroupName": g.DBClusterParameterGroupName,
		"DBParameterGroupFamily":      g.DBParameterGroupFamily,
		"Description":                 g.Description,
		"DBClusterParameterGroupArn":  g.DBClusterParameterGroupArn,
	}
}

func (p *RelationalProvider) CreateDBClusterParameterGroup(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "DBClusterParameterGroupName")
	if name == "" {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: "DBClusterParameterGroupName is required", HTTPStatus: http.StatusBadRequest}
	}
	grp := dbClusterParameterGroup{
		DBClusterParameterGroupName: name,
		DBParameterGroupFamily:      strParam(nr.Params, "DBParameterGroupFamily"),
		Description:                 strParam(nr.Params, "Description"),
		DBClusterParameterGroupArn:  nr.ResourceID("rds-cluster-pg", name),
		Parameters:                  []dbParameter{},
	}
	data, _ := json.Marshal(grp)
	if err := p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtDBClusterParameterGroup, ID: name, Data: data}); err != nil {
		if err == store.ErrAlreadyExists {
			return nil, &model.ProviderError{Code: "DBClusterParameterGroupAlreadyExists", Message: "DB cluster parameter group already exists", HTTPStatus: http.StatusBadRequest}
		}
		return nil, err
	}
	if tags := extractRDSTags(nr.Params); len(tags) > 0 {
		saveRDSTags(ctx, p.resources, nr.AccountID, nr.Region, grp.DBClusterParameterGroupArn, tags)
	}
	return provider.OK(map[string]any{"DBClusterParameterGroup": grp.toWire()}), nil
}

func (p *RelationalProvider) DescribeDBClusterParameterGroups(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "DBClusterParameterGroupName")
	if name != "" {
		e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtDBClusterParameterGroup, name)
		if err == store.ErrNotFound {
			return nil, &model.ProviderError{Code: "DBClusterParameterGroupNotFound", Message: "DB cluster parameter group not found", HTTPStatus: http.StatusNotFound}
		}
		if err != nil {
			return nil, err
		}
		var grp dbClusterParameterGroup
		json.Unmarshal(e.Data, &grp)
		return provider.OK(map[string]any{"DBClusterParameterGroups": []any{grp.toWire()}}), nil
	}
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, rtDBClusterParameterGroup, "")
	if err != nil {
		return nil, err
	}
	groups := make([]any, 0, len(entries))
	for _, e := range entries {
		var grp dbClusterParameterGroup
		json.Unmarshal(e.Data, &grp)
		groups = append(groups, grp.toWire())
	}
	return provider.OK(map[string]any{"DBClusterParameterGroups": groups}), nil
}

func (p *RelationalProvider) ModifyDBClusterParameterGroup(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "DBClusterParameterGroupName")
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtDBClusterParameterGroup, name)
	if err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "DBClusterParameterGroupNotFound", Message: "DB cluster parameter group not found", HTTPStatus: http.StatusNotFound}
	}
	if err != nil {
		return nil, err
	}
	var grp dbClusterParameterGroup
	if err := json.Unmarshal(e.Data, &grp); err != nil {
		return nil, err
	}
	grp.Parameters = upsertDBParameters(grp.Parameters, extractRDSParameters(nr.Params), grp.DBParameterGroupFamily)
	data, _ := json.Marshal(grp)
	if err := p.resources.Update(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtDBClusterParameterGroup, ID: name, Data: data}); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"DBClusterParameterGroupName": name}), nil
}

func (p *RelationalProvider) DescribeDBClusterParameters(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "DBClusterParameterGroupName")
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtDBClusterParameterGroup, name)
	if err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "DBClusterParameterGroupNotFound", Message: "DB cluster parameter group not found", HTTPStatus: http.StatusNotFound}
	}
	if err != nil {
		return nil, err
	}
	var grp dbClusterParameterGroup
	if err := json.Unmarshal(e.Data, &grp); err != nil {
		return nil, err
	}
	source := strParam(nr.Params, "Source")
	filtered := make([]dbParameter, 0, len(grp.Parameters))
	for _, param := range grp.Parameters {
		if source != "" && param.toWire()["Source"] != source {
			continue
		}
		filtered = append(filtered, param)
	}
	list, next, err := parameterPages(filtered, nr.Params, "DescribeDBClusterParameters")
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: err.Error(), HTTPStatus: http.StatusBadRequest}
	}
	resp := map[string]any{"Parameters": list}
	if next != "" {
		resp["Marker"] = next
	}
	return provider.OK(resp), nil
}

func (p *RelationalProvider) ResetDBClusterParameterGroup(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "DBClusterParameterGroupName")
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtDBClusterParameterGroup, name)
	if err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "DBClusterParameterGroupNotFound", Message: "DB cluster parameter group not found", HTTPStatus: http.StatusNotFound}
	}
	if err != nil {
		return nil, err
	}
	var grp dbClusterParameterGroup
	if err := json.Unmarshal(e.Data, &grp); err != nil {
		return nil, err
	}
	if boolParam(nr.Params, "ResetAllParameters") {
		grp.Parameters = nil
	} else {
		remove := map[string]bool{}
		for _, n := range extractRDSClusterParameterNames(nr.Params) {
			remove[n] = true
		}
		remaining := make([]dbParameter, 0, len(grp.Parameters))
		for _, param := range grp.Parameters {
			if !remove[param.ParameterName] {
				remaining = append(remaining, param)
			}
		}
		grp.Parameters = remaining
	}
	data, _ := json.Marshal(grp)
	if err := p.resources.Update(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtDBClusterParameterGroup, ID: name, Data: data}); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"DBClusterParameterGroupName": name}), nil
}

func (p *RelationalProvider) DeleteDBClusterParameterGroup(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "DBClusterParameterGroupName")
	if p.parameterGroupInUse(ctx, nr.AccountID, nr.Region, name) {
		return nil, &model.ProviderError{Code: "InvalidDBClusterParameterGroupState",
			Message:    fmt.Sprintf("The cluster parameter group %s is in use", name),
			HTTPStatus: http.StatusBadRequest}
	}
	if err := p.resources.Delete(ctx, nr.AccountID, nr.Region, rtDBClusterParameterGroup, name); err != nil {
		if err == store.ErrNotFound {
			return nil, &model.ProviderError{Code: "DBClusterParameterGroupNotFound", Message: "DB cluster parameter group not found", HTTPStatus: http.StatusNotFound}
		}
		return nil, err
	}
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtRDSTags, nr.ResourceID("rds-cluster-pg", name))
	return provider.OK(map[string]any{}), nil
}

// DescribeDBSnapshotAttributes reports the default restore attribute. The
// Terraform aws_db_snapshot read path calls this after DescribeDBSnapshots.
func (p *RelationalProvider) DescribeDBSnapshotAttributes(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "DBSnapshotIdentifier")
	if _, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtDBSnapshot, id); err != nil {
		if err == store.ErrNotFound {
			return nil, &model.ProviderError{Code: "DBSnapshotNotFound", Message: "snapshot " + id + " not found", HTTPStatus: http.StatusNotFound}
		}
		return nil, err
	}
	return provider.OK(map[string]any{"DBSnapshotAttributesResult": map[string]any{
		"DBSnapshotIdentifier": id,
		"DBSnapshotAttributes": []map[string]any{{
			"AttributeName":   "restore",
			"AttributeValues": []string{},
		}},
	}}), nil
}

func (p *RelationalProvider) ModifyDBSnapshotAttribute(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "DBSnapshotIdentifier")
	if _, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtDBSnapshot, id); err != nil {
		if err == store.ErrNotFound {
			return nil, &model.ProviderError{Code: "DBSnapshotNotFound", Message: "snapshot " + id + " not found", HTTPStatus: http.StatusNotFound}
		}
		return nil, err
	}
	values := []string{}
	for i := 1; ; i++ {
		v := strParam(nr.Params, fmt.Sprintf("ValuesToAdd.member.%d", i))
		if v == "" {
			break
		}
		values = append(values, v)
	}
	return provider.OK(map[string]any{"DBSnapshotAttributesResult": map[string]any{
		"DBSnapshotIdentifier": id,
		"DBSnapshotAttributes": []map[string]any{{
			"AttributeName":   "restore",
			"AttributeValues": values,
		}},
	}}), nil
}
