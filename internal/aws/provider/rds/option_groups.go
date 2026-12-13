package rds

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"

	"jaiscloud/internal/model"
	"jaiscloud/internal/pagination"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

type dbOptionGroup struct {
	OptionGroupName        string           `json:"OptionGroupName"`
	OptionGroupDescription string           `json:"OptionGroupDescription"`
	EngineName             string           `json:"EngineName"`
	MajorEngineVersion     string           `json:"MajorEngineVersion"`
	OptionGroupArn         string           `json:"OptionGroupArn"`
	Options                []map[string]any `json:"Options,omitempty"`
}

func (g dbOptionGroup) toWire() map[string]any {
	options := g.Options
	if options == nil {
		options = []map[string]any{}
	}
	return map[string]any{
		"OptionGroupName":                       g.OptionGroupName,
		"OptionGroupDescription":                g.OptionGroupDescription,
		"EngineName":                            g.EngineName,
		"MajorEngineVersion":                    g.MajorEngineVersion,
		"OptionGroupArn":                        g.OptionGroupArn,
		"AllowsVpcAndNonVpcInstanceMemberships": true,
		"Options":                               options,
	}
}

func (p *RelationalProvider) CreateOptionGroup(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "OptionGroupName")
	if name == "" {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: "OptionGroupName is required", HTTPStatus: http.StatusBadRequest}
	}
	grp := dbOptionGroup{
		OptionGroupName:        name,
		OptionGroupDescription: strParam(nr.Params, "OptionGroupDescription"),
		EngineName:             strParam(nr.Params, "EngineName"),
		MajorEngineVersion:     strParam(nr.Params, "MajorEngineVersion"),
		OptionGroupArn:         nr.ResourceID("rds-optiongroup", name),
	}
	data, _ := json.Marshal(grp)
	if err := p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtDBOptionGroup, ID: name, Data: data}); err != nil {
		if err == store.ErrAlreadyExists {
			return nil, &model.ProviderError{Code: "OptionGroupAlreadyExistsFault", Message: "Option group already exists", HTTPStatus: http.StatusBadRequest}
		}
		return nil, err
	}
	if tags := extractRDSTags(nr.Params); len(tags) > 0 {
		saveRDSTags(ctx, p.resources, nr.AccountID, nr.Region, grp.OptionGroupArn, tags)
	}
	return provider.OK(map[string]any{"OptionGroup": grp.toWire()}), nil
}

func (p *RelationalProvider) DescribeOptionGroups(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "OptionGroupName")
	engine := strParam(nr.Params, "EngineName")
	major := strParam(nr.Params, "MajorEngineVersion")
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, rtDBOptionGroup, "")
	if err != nil {
		return nil, err
	}
	var groups []map[string]any
	for _, e := range entries {
		var g dbOptionGroup
		if json.Unmarshal(e.Data, &g) != nil {
			continue
		}
		if name != "" && g.OptionGroupName != name {
			continue
		}
		if engine != "" && g.EngineName != engine {
			continue
		}
		if major != "" && g.MajorEngineVersion != major {
			continue
		}
		groups = append(groups, g.toWire())
	}
	if name != "" && len(groups) == 0 {
		return nil, &model.ProviderError{Code: "OptionGroupNotFoundFault", Message: "Option group " + name + " not found", HTTPStatus: http.StatusNotFound}
	}
	if groups == nil {
		groups = []map[string]any{}
	}
	sort.Slice(groups, func(i, j int) bool {
		return fmt.Sprint(groups[i]["OptionGroupName"]) < fmt.Sprint(groups[j]["OptionGroupName"])
	})
	maxRecords := intParam(nr.Params, "MaxRecords", 100)
	marker := strParam(nr.Params, "Marker")
	page, next, err := pagination.Paginate(groups, maxRecords, marker, "DescribeOptionGroups")
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: err.Error(), HTTPStatus: http.StatusBadRequest}
	}
	resp := map[string]any{"OptionGroupsList": page}
	if next != "" {
		resp["Marker"] = next
	}
	return provider.OK(resp), nil
}

func (p *RelationalProvider) ModifyOptionGroup(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "OptionGroupName")
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtDBOptionGroup, name)
	if err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "OptionGroupNotFoundFault", Message: "Option group " + name + " not found", HTTPStatus: http.StatusNotFound}
	}
	if err != nil {
		return nil, err
	}
	var grp dbOptionGroup
	if err := json.Unmarshal(e.Data, &grp); err != nil {
		return nil, err
	}
	remove := map[string]bool{}
	for i := 1; ; i++ {
		optionName := strParam(nr.Params, fmt.Sprintf("OptionsToRemove.member.%d", i))
		if optionName == "" {
			break
		}
		remove[optionName] = true
	}
	if len(remove) > 0 {
		kept := grp.Options[:0]
		for _, opt := range grp.Options {
			if !remove[fmt.Sprint(opt["OptionName"])] {
				kept = append(kept, opt)
			}
		}
		grp.Options = kept
	}
	for _, opt := range extractOptionConfigurations(nr.Params) {
		replaced := false
		for i := range grp.Options {
			if grp.Options[i]["OptionName"] == opt["OptionName"] {
				grp.Options[i] = opt
				replaced = true
				break
			}
		}
		if !replaced {
			grp.Options = append(grp.Options, opt)
		}
	}
	data, _ := json.Marshal(grp)
	if err := p.resources.Update(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtDBOptionGroup, ID: name, Data: data}); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"OptionGroup": grp.toWire()}), nil
}

func (p *RelationalProvider) DeleteOptionGroup(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "OptionGroupName")
	if err := p.resources.Delete(ctx, nr.AccountID, nr.Region, rtDBOptionGroup, name); err != nil {
		if err == store.ErrNotFound {
			return nil, &model.ProviderError{Code: "OptionGroupNotFoundFault", Message: "Option group " + name + " not found", HTTPStatus: http.StatusNotFound}
		}
		return nil, err
	}
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtRDSTags, nr.ResourceID("rds-optiongroup", name))
	return provider.OK(map[string]any{}), nil
}

func extractOptionConfigurations(params map[string]any) []map[string]any {
	var out []map[string]any
	for i := 1; ; i++ {
		prefix := fmt.Sprintf("OptionsToInclude.OptionConfiguration.%d", i)
		name := strParam(params, prefix+".OptionName")
		if name == "" {
			break
		}
		opt := map[string]any{"OptionName": name}
		if v := strParam(params, prefix+".OptionVersion"); v != "" {
			opt["OptionVersion"] = v
		}
		if v := strParam(params, prefix+".Port"); v != "" {
			opt["Port"] = v
		}
		var settings []map[string]any
		for j := 1; ; j++ {
			base := fmt.Sprintf("%s.OptionSettings.OptionSetting.%d", prefix, j)
			settingName := strParam(params, base+".Name")
			if settingName == "" {
				break
			}
			setting := map[string]any{"Name": settingName, "Value": strParam(params, base+".Value")}
			if v := strParam(params, base+".ApplyType"); v != "" {
				setting["ApplyType"] = v
			}
			settings = append(settings, setting)
		}
		if len(settings) > 0 {
			opt["OptionSettings"] = settings
		}
		var groups []map[string]any
		for j := 1; ; j++ {
			key := fmt.Sprintf("%s.VpcSecurityGroupMemberships.VpcSecurityGroupId.%d", prefix, j)
			id := strParam(params, key)
			if id == "" {
				break
			}
			groups = append(groups, map[string]any{"VpcSecurityGroupId": id, "Status": "applied"})
		}
		if len(groups) > 0 {
			opt["VpcSecurityGroupMemberships"] = groups
		}
		out = append(out, opt)
	}
	return out
}

// optionGroupNamesFor is unused; kept out of the wire path.
