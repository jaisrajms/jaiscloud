package compute

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"sort"
	"strings"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

const rtNetworkInterface = "ec2_network_interface"

// networkInterface is the durable view of an EC2 elastic network interface.
// Lambda VPC functions create one interface per configured subnet. When the
// function is deleted or stops using a subnet the interface is detached rather
// than discarded, mirroring AWS's eventual ENI release; DeleteNetworkInterface
// then removes those legacy interfaces (and only when they are not in use).
type networkInterface struct {
	NetworkInterfaceId string                      `json:"NetworkInterfaceId"`
	VpcId              string                      `json:"VpcId"`
	SubnetId           string                      `json:"SubnetId"`
	Status             string                      `json:"Status"`
	PrivateIpAddress   string                      `json:"PrivateIpAddress,omitempty"`
	OwnerId            string                      `json:"OwnerId,omitempty"`
	Description        string                      `json:"Description,omitempty"`
	InterfaceType      string                      `json:"InterfaceType,omitempty"`
	AvailabilityZone   string                      `json:"AvailabilityZone,omitempty"`
	MacAddress         string                      `json:"MacAddress,omitempty"`
	SecurityGroupIds   []string                    `json:"SecurityGroupIds,omitempty"`
	Attachment         *networkInterfaceAttachment `json:"Attachment,omitempty"`
	RequesterManaged   bool                        `json:"RequesterManaged,omitempty"`
	RequesterId        string                      `json:"RequesterId,omitempty"`
	SourceDestCheck    *bool                       `json:"SourceDestCheck,omitempty"`
	Tags               map[string]string           `json:"Tags,omitempty"`
	LambdaFunctionName string                      `json:"LambdaFunctionName,omitempty"`
	ManagedBy          string                      `json:"ManagedBy,omitempty"`
	VpcEndpointId      string                      `json:"VpcEndpointId,omitempty"`
	Legacy             bool                        `json:"Legacy,omitempty"`
}

type networkInterfaceAttachment struct {
	AttachmentId        string `json:"AttachmentId,omitempty"`
	InstanceId          string `json:"InstanceId,omitempty"`
	InstanceOwnerId     string `json:"InstanceOwnerId,omitempty"`
	DeviceIndex         int    `json:"DeviceIndex,omitempty"`
	Status              string `json:"Status,omitempty"`
	AttachTime          string `json:"AttachTime,omitempty"`
	DeleteOnTermination bool   `json:"DeleteOnTermination,omitempty"`
}

var eniIDPattern = regexp.MustCompile(`^eni-[0-9a-f]{8}([0-9a-f]{9})?$`)

func validNetworkInterfaceID(id string) bool {
	return eniIDPattern.MatchString(id)
}

// decodeNetworkInterface tolerates state written with either the internal
// struct field names or the EC2 wire shape (Groups rather than
// SecurityGroupIds), so imported or older emulator state still describes and
// deletes cleanly.
func decodeNetworkInterface(entry store.ResourceEntry) (networkInterface, bool) {
	if len(entry.Data) == 0 {
		return networkInterface{NetworkInterfaceId: entry.ID, Status: "available"}, entry.ID != ""
	}
	var raw map[string]any
	if err := json.Unmarshal(entry.Data, &raw); err != nil {
		return networkInterface{}, false
	}
	getStr := func(keys ...string) string {
		for _, key := range keys {
			if v, ok := raw[key]; ok {
				if s, ok := v.(string); ok && s != "" {
					return s
				}
			}
		}
		return ""
	}
	ni := networkInterface{
		NetworkInterfaceId: getStr("NetworkInterfaceId", "networkInterfaceId", "NetworkInterfaceID"),
		VpcId:              getStr("VpcId", "vpcId"),
		SubnetId:           getStr("SubnetId", "subnetId"),
		Status:             getStr("Status", "status"),
		PrivateIpAddress:   getStr("PrivateIpAddress", "privateIpAddress"),
		OwnerId:            getStr("OwnerId", "ownerId"),
		Description:        getStr("Description", "description"),
		InterfaceType:      getStr("InterfaceType", "interfaceType"),
		AvailabilityZone:   getStr("AvailabilityZone", "availabilityZone"),
		MacAddress:         getStr("MacAddress", "macAddress"),
		LambdaFunctionName: getStr("LambdaFunctionName", "lambdaFunctionName", "LambdaFunction"),
		ManagedBy:          getStr("ManagedBy", "managedBy"),
		VpcEndpointId:      getStr("VpcEndpointId", "vpcEndpointId"),
	}
	if ni.NetworkInterfaceId == "" {
		ni.NetworkInterfaceId = entry.ID
	}
	if ni.NetworkInterfaceId == "" {
		return networkInterface{}, false
	}

	// Security groups: the stored struct uses SecurityGroupIds, AWS wire state
	// uses Groups ([{GroupId: ...}]) and some older state uses GroupIds.
	for _, key := range []string{"SecurityGroupIds", "securityGroupIds", "GroupIds", "groupIdSet"} {
		ni.SecurityGroupIds = appendUniqueStrings(ni.SecurityGroupIds, asStringSlice(raw[key])...)
	}
	for _, key := range []string{"Groups", "groups", "SecurityGroups", "securityGroups", "GroupSet", "groupSet"} {
		for _, group := range asAnySlice(raw[key]) {
			switch g := group.(type) {
			case string:
				ni.SecurityGroupIds = appendUniqueStrings(ni.SecurityGroupIds, g)
			case map[string]any:
				if id := firstMapString(g, "GroupId", "groupId", "Id", "id"); id != "" {
					ni.SecurityGroupIds = appendUniqueStrings(ni.SecurityGroupIds, id)
				}
			}
		}
	}

	for _, key := range []string{"Attachment", "attachment"} {
		if att, ok := raw[key].(map[string]any); ok && len(att) > 0 {
			ni.Attachment = &networkInterfaceAttachment{
				AttachmentId:        firstMapString(att, "AttachmentId", "attachmentId"),
				InstanceId:          firstMapString(att, "InstanceId", "instanceId"),
				InstanceOwnerId:     firstMapString(att, "InstanceOwnerId", "instanceOwnerId"),
				DeviceIndex:         firstMapInt(att, "DeviceIndex", "deviceIndex"),
				Status:              firstMapString(att, "Status", "status"),
				AttachTime:          firstMapString(att, "AttachTime", "attachTime"),
				DeleteOnTermination: firstMapBool(att, "DeleteOnTermination", "deleteOnTermination"),
			}
		}
	}
	if reqManaged, ok := firstBool(raw, "RequesterManaged", "requesterManaged"); ok {
		ni.RequesterManaged = reqManaged
	}
	ni.RequesterId = getStr("RequesterId", "requesterId")
	if sdc, ok := firstBool(raw, "SourceDestCheck", "sourceDestCheck"); ok {
		ni.SourceDestCheck = &sdc
	}
	if legacy, ok := firstBool(raw, "Legacy", "legacy"); ok {
		ni.Legacy = legacy
	}
	if tagsMap, ok := raw["Tags"].(map[string]any); ok {
		ni.Tags = map[string]string{}
		for k, v := range tagsMap {
			ni.Tags[k] = fmt.Sprint(v)
		}
	} else if tagsMap, ok := raw["Tags"].(map[string]string); ok {
		ni.Tags = map[string]string{}
		for k, v := range tagsMap {
			ni.Tags[k] = v
		}
	} else {
		for _, tag := range asAnySlice(raw["Tags"]) {
			if m, ok := tag.(map[string]any); ok {
				key := firstMapString(m, "Key", "key")
				if key != "" {
					if ni.Tags == nil {
						ni.Tags = map[string]string{}
					}
					ni.Tags[key] = firstMapString(m, "Value", "value")
				}
			}
		}
	}
	if ni.Status == "" {
		if ni.Attachment != nil && attachmentAttached(ni.Attachment) {
			ni.Status = "in-use"
		} else {
			ni.Status = "available"
		}
	}
	if ni.OwnerId == "" {
		if v, ok := getOwnerFromData(raw); ok {
			ni.OwnerId = v
		}
	}
	return ni, true
}

func getOwnerFromData(raw map[string]any) (string, bool) {
	if v, ok := raw["OwnerId"].(string); ok && v != "" {
		return v, true
	}
	return "", false
}

func firstMapString(m map[string]any, keys ...string) string {
	for _, key := range keys {
		if v, ok := m[key].(string); ok && v != "" {
			return v
		}
	}
	return ""
}

func firstMapInt(m map[string]any, keys ...string) int {
	for _, key := range keys {
		switch v := m[key].(type) {
		case int:
			return v
		case int64:
			return int(v)
		case float64:
			return int(v)
		case json.Number:
			i, _ := v.Int64()
			return int(i)
		}
	}
	return 0
}

func firstMapBool(m map[string]any, keys ...string) bool {
	b, _ := firstMapBoolOK(m, keys...)
	return b
}

func firstMapBoolOK(m map[string]any, keys ...string) (bool, bool) {
	for _, key := range keys {
		switch v := m[key].(type) {
		case bool:
			return v, true
		case string:
			return strings.EqualFold(v, "true"), true
		}
	}
	return false, false
}

func firstBool(m map[string]any, keys ...string) (bool, bool) {
	return firstMapBoolOK(m, keys...)
}

func asStringSlice(v any) []string {
	switch items := v.(type) {
	case []string:
		return append([]string(nil), items...)
	case []any:
		out := make([]string, 0, len(items))
		for _, item := range items {
			if s, ok := item.(string); ok && s != "" {
				out = append(out, s)
			}
		}
		return out
	}
	return nil
}

func asAnySlice(v any) []any {
	switch items := v.(type) {
	case []any:
		return items
	case []map[string]any:
		out := make([]any, 0, len(items))
		for _, item := range items {
			out = append(out, item)
		}
		return out
	}
	return nil
}

func appendUniqueStrings(dst []string, values ...string) []string {
	for _, v := range values {
		if v == "" || containsStr(dst, v) {
			continue
		}
		dst = append(dst, v)
	}
	return dst
}

func attachmentAttached(att *networkInterfaceAttachment) bool {
	if att == nil {
		return false
	}
	switch strings.ToLower(att.Status) {
	case "attached", "attaching", "detaching":
		return true
	case "detached":
		if att.InstanceId != "" || att.AttachmentId != "" {
			return false
		}
	}
	if att.InstanceId != "" || att.AttachmentId != "" {
		return true
	}
	return false
}

func (ni networkInterface) inUse() bool {
	switch strings.ToLower(ni.Status) {
	case "in-use", "attaching", "detaching", "pending":
		return true
	case "available", "detached", "":
		return attachmentAttached(ni.Attachment)
	default:
		return true
	}
}

func (p *ComputeProvider) loadNetworkInterface(ctx context.Context, account, region, id string) (networkInterface, error) {
	e, err := p.resources.Get(ctx, account, region, rtNetworkInterface, id)
	if err != nil {
		return networkInterface{}, err
	}
	ni, ok := decodeNetworkInterface(e)
	if !ok {
		return networkInterface{}, fmt.Errorf("compute: invalid stored network interface %s", id)
	}
	ni.Tags = mergeTags(ni.Tags, loadResourceTags(ctx, p.resources, account, region, id))
	return ni, nil
}

func mergeTags(a, b map[string]string) map[string]string {
	if len(a) == 0 && len(b) == 0 {
		return map[string]string{}
	}
	out := make(map[string]string, len(a)+len(b))
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		out[k] = v
	}
	return out
}

func (p *ComputeProvider) saveNetworkInterface(ctx context.Context, account, region string, ni networkInterface) error {
	if ni.OwnerId == "" {
		ni.OwnerId = account
	}
	// Tags live in the shared ec2_tags store when present; keep an embedded
	// copy only for fields not already persisted there so both read paths see
	// the same values.
	data, err := json.Marshal(ni)
	if err != nil {
		return err
	}
	return p.resources.Upsert(ctx, account, region, store.ResourceEntry{
		Type: rtNetworkInterface,
		ID:   ni.NetworkInterfaceId,
		Data: data,
	})
}

func (ni networkInterface) toWire(ctx context.Context, p *ComputeProvider, account, region string) map[string]any {
	status := ni.Status
	if status == "" {
		status = "available"
	}
	interfaceType := ni.InterfaceType
	if interfaceType == "" {
		interfaceType = "interface"
	}
	w := map[string]any{
		"NetworkInterfaceId": ni.NetworkInterfaceId,
		"VpcId":              ni.VpcId,
		"SubnetId":           ni.SubnetId,
		"Status":             status,
		"InterfaceType":      interfaceType,
		"OwnerId":            ni.OwnerId,
	}
	if ni.PrivateIpAddress != "" {
		w["PrivateIpAddress"] = ni.PrivateIpAddress
	}
	if ni.Description != "" {
		w["Description"] = ni.Description
	}
	if ni.AvailabilityZone != "" {
		w["AvailabilityZone"] = ni.AvailabilityZone
	}
	if ni.MacAddress != "" {
		w["MacAddress"] = ni.MacAddress
	}
	if ni.RequesterManaged {
		w["RequesterManaged"] = true
	}
	if ni.RequesterId != "" {
		w["RequesterId"] = ni.RequesterId
	}
	if ni.SourceDestCheck != nil {
		w["SourceDestCheck"] = *ni.SourceDestCheck
	}
	if len(ni.SecurityGroupIds) > 0 {
		groups := make([]map[string]any, 0, len(ni.SecurityGroupIds))
		for _, id := range ni.SecurityGroupIds {
			group := map[string]any{"GroupId": id}
			if sg, err := p.loadSecurityGroup(ctx, account, region, id); err == nil && sg != nil {
				if sg.GroupName != "" {
					group["GroupName"] = sg.GroupName
				}
			}
			groups = append(groups, group)
		}
		w["Groups"] = groups
	}
	if ni.Attachment != nil {
		att := map[string]any{}
		if ni.Attachment.AttachmentId != "" {
			att["AttachmentId"] = ni.Attachment.AttachmentId
		}
		if ni.Attachment.InstanceId != "" {
			att["InstanceId"] = ni.Attachment.InstanceId
		}
		if ni.Attachment.InstanceOwnerId != "" {
			att["InstanceOwnerId"] = ni.Attachment.InstanceOwnerId
		}
		if ni.Attachment.Status != "" {
			att["Status"] = ni.Attachment.Status
		}
		if ni.Attachment.AttachTime != "" {
			att["AttachTime"] = ni.Attachment.AttachTime
		}
		att["DeleteOnTermination"] = ni.Attachment.DeleteOnTermination
		if ni.Attachment.DeviceIndex != 0 {
			att["DeviceIndex"] = ni.Attachment.DeviceIndex
		}
		w["Attachment"] = att
	}
	if len(ni.Tags) > 0 {
		tags := make(map[string]string, len(ni.Tags))
		for k, v := range ni.Tags {
			tags[k] = v
		}
		w["Tags"] = tags
	}
	return w
}

// DescribeNetworkInterfaces reports both persisted network interfaces (such as
// Lambda VPC ENIs) and the synthetic interface each Interface VPC endpoint
// exposes per subnet. Terraform resolves both when cleaning up security groups
// and endpoints.
func (p *ComputeProvider) DescribeNetworkInterfaces(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	filterIDs := extractIndexedParam(nr.Params, "NetworkInterfaceId")
	filterList := parseEC2FilterList(nr.Params)
	if err := validateEC2FilterList(filterList,
		"network-interface-id", "vpc-id", "subnet-id", "status", "group-id", "group-name",
		"attachment.instance-id", "attachment.attachment-id", "attachment.status",
		"attachment.device-index", "private-ip-address", "interface-type", "owner-id",
		"description", "availability-zone", "requester-managed", "source-dest-check",
	); err != nil {
		return nil, err
	}
	filters := compileEC2Filters(filterList)

	seen := map[string]bool{}
	records := []networkInterface{}

	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, rtNetworkInterface, "")
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		ni, ok := decodeNetworkInterface(e)
		if !ok {
			continue
		}
		ni.Tags = mergeTags(ni.Tags, loadResourceTags(ctx, p.resources, nr.AccountID, nr.Region, ni.NetworkInterfaceId))
		if ni.OwnerId == "" {
			ni.OwnerId = nr.AccountID
		}
		if seen[ni.NetworkInterfaceId] {
			continue
		}
		seen[ni.NetworkInterfaceId] = true
		records = append(records, ni)
	}

	// Older state may have Lambda VpcConfigs without persisted ENI records.
	// Synthesize their active interfaces so they remain visible and protected.
	lambdaEntries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, "lambda_functions", "")
	for _, e := range lambdaEntries {
		var fn struct {
			FunctionName string `json:"FunctionName"`
			FunctionArn  string `json:"FunctionArn"`
			VpcConfig    *struct {
				VpcId            string   `json:"VpcId"`
				SubnetIds        []string `json:"SubnetIds"`
				SecurityGroupIds []string `json:"SecurityGroupIds"`
			} `json:"VpcConfig"`
		}
		if json.Unmarshal(e.Data, &fn) != nil || fn.FunctionName == "" || fn.VpcConfig == nil {
			continue
		}
		for i, subnetID := range fn.VpcConfig.SubnetIds {
			if subnetID == "" {
				continue
			}
			eniID := lambdaENIIDFor(nr.AccountID, nr.Region, fn.FunctionName, subnetID)
			if seen[eniID] {
				continue
			}
			seen[eniID] = true
			records = append(records, networkInterface{
				NetworkInterfaceId: eniID,
				VpcId:              fn.VpcConfig.VpcId,
				SubnetId:           subnetID,
				Status:             "in-use",
				PrivateIpAddress:   fmt.Sprintf("10.0.0.%d", 10+i%200),
				OwnerId:            nr.AccountID,
				Description:        "AWS Lambda VPC ENI: " + fn.FunctionArn,
				InterfaceType:      "lambda",
				SecurityGroupIds:   append([]string(nil), fn.VpcConfig.SecurityGroupIds...),
				Attachment: &networkInterfaceAttachment{
					Status:          "attached",
					InstanceOwnerId: nr.AccountID,
				},
				RequesterManaged:   true,
				RequesterId:        "aws-lambda",
				LambdaFunctionName: fn.FunctionName,
				ManagedBy:          "lambda",
			})
		}
	}

	// Keep the existing VPC-endpoint ENI view.
	endpointEntries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtVpcEndpoint, "")
	for _, e := range endpointEntries {
		var ep vpcEndpoint
		if json.Unmarshal(e.Data, &ep) != nil {
			continue
		}
		for _, subnetID := range ep.SubnetIds {
			eniID := eniIDFor(ep.VpcEndpointId, subnetID)
			if seen[eniID] {
				continue
			}
			seen[eniID] = true
			records = append(records, networkInterface{
				NetworkInterfaceId: eniID,
				VpcId:              ep.VpcId,
				SubnetId:           subnetID,
				Status:             "in-use",
				PrivateIpAddress:   "10.0.0.10",
				OwnerId:            nr.AccountID,
				InterfaceType:      "vpc_endpoint",
				SecurityGroupIds:   append([]string(nil), ep.SecurityGroupIds...),
				VpcEndpointId:      ep.VpcEndpointId,
			})
		}
	}

	sort.Slice(records, func(i, j int) bool {
		return records[i].NetworkInterfaceId < records[j].NetworkInterfaceId
	})

	out := make([]map[string]any, 0, len(records))
	for _, ni := range records {
		if len(filterIDs) > 0 && !containsStr(filterIDs, ni.NetworkInterfaceId) {
			continue
		}
		if !p.matchNetworkInterfaceFilters(ctx, nr.AccountID, nr.Region, ni, filters) {
			continue
		}
		out = append(out, ni.toWire(ctx, p, nr.AccountID, nr.Region))
	}
	return provider.OK(map[string]any{"NetworkInterfaces": out}), nil
}

func (p *ComputeProvider) matchNetworkInterfaceFilters(ctx context.Context, account, region string, ni networkInterface, filters []ec2FilterMatcher) bool {
	for _, f := range filters {
		if handled, ok := matchEC2TagFilter(ni.Tags, f); handled {
			if !ok {
				return false
			}
			continue
		}
		name := strings.ToLower(f.name)
		switch name {
		case "network-interface-id":
			if !f.matches(ni.NetworkInterfaceId) {
				return false
			}
		case "vpc-id":
			if !f.matches(ni.VpcId) {
				return false
			}
		case "subnet-id":
			if !f.matches(ni.SubnetId) {
				return false
			}
		case "status":
			if !f.matches(ni.Status) {
				return false
			}
		case "private-ip-address":
			if !f.matches(ni.PrivateIpAddress) {
				return false
			}
		case "owner-id":
			if !f.matches(ni.OwnerId) {
				return false
			}
		case "description":
			if !f.matches(ni.Description) {
				return false
			}
		case "availability-zone":
			if !f.matches(ni.AvailabilityZone) {
				return false
			}
		case "interface-type":
			if !f.matches(ni.InterfaceType) {
				return false
			}
		case "requester-managed":
			if !f.matches(fmt.Sprint(ni.RequesterManaged)) {
				return false
			}
		case "source-dest-check":
			sdc := true
			if ni.SourceDestCheck != nil {
				sdc = *ni.SourceDestCheck
			}
			if !f.matches(fmt.Sprint(sdc)) {
				return false
			}
		case "group-id":
			matched := false
			for _, id := range ni.SecurityGroupIds {
				if f.matches(id) {
					matched = true
					break
				}
			}
			if !matched {
				return false
			}
		case "group-name":
			matched := false
			for _, id := range ni.SecurityGroupIds {
				if sg, err := p.loadSecurityGroup(ctx, account, region, id); err == nil && sg != nil && f.matches(sg.GroupName) {
					matched = true
					break
				}
			}
			if !matched {
				return false
			}
		case "attachment.instance-id":
			if ni.Attachment == nil || !f.matches(ni.Attachment.InstanceId) {
				return false
			}
		case "attachment.attachment-id":
			if ni.Attachment == nil || !f.matches(ni.Attachment.AttachmentId) {
				return false
			}
		case "attachment.status":
			if ni.Attachment == nil || !f.matches(ni.Attachment.Status) {
				return false
			}
		case "attachment.device-index":
			if ni.Attachment == nil || !f.matches(fmt.Sprint(ni.Attachment.DeviceIndex)) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// DeleteNetworkInterface removes a detached network interface. Attached or
// in-use interfaces cannot be deleted (AWS reports InvalidParameterValue), and
// an interface referenced by an active Lambda VPC configuration is preserved
// even if its stored status was not refreshed.
func (p *ComputeProvider) DeleteNetworkInterface(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "NetworkInterfaceId")
	if id == "" {
		return nil, &model.ProviderError{
			Code:       "MissingParameter",
			Message:    "The request must contain the parameter NetworkInterfaceId",
			HTTPStatus: http.StatusBadRequest,
		}
	}

	ni, err := p.loadNetworkInterface(ctx, nr.AccountID, nr.Region, id)
	if err == nil {
		if ni.inUse() || p.networkInterfaceUsedByActiveWorkload(ctx, nr.AccountID, nr.Region, ni) ||
			p.lambdaFunctionOwnsENI(ctx, nr.AccountID, nr.Region, id) {
			return nil, &model.ProviderError{
				Code:       "InvalidParameterValue",
				Message:    fmt.Sprintf("Network interface '%s' is currently in use.", id),
				HTTPStatus: http.StatusBadRequest,
			}
		}
		if err := p.resources.Delete(ctx, nr.AccountID, nr.Region, rtNetworkInterface, id); err != nil && err != store.ErrNotFound {
			return nil, err
		}
		_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtEC2Tags, id)
		return provider.OK(nil), nil
	}
	if err != store.ErrNotFound {
		return nil, err
	}

	// A synthetic VPC-endpoint interface is always attached to its endpoint and
	// therefore in use; endpoints are removed via DeleteVpcEndpoints.
	if _, _, _, ok := p.findEndpointNetworkInterface(ctx, nr.AccountID, nr.Region, id); ok {
		return nil, &model.ProviderError{
			Code:       "InvalidParameterValue",
			Message:    fmt.Sprintf("Network interface '%s' is currently in use.", id),
			HTTPStatus: http.StatusBadRequest,
		}
	}
	// Likewise, an active Lambda VPC configuration owns its derived ENI even
	// when no persisted ENI row exists in older state.
	if p.lambdaFunctionOwnsENI(ctx, nr.AccountID, nr.Region, id) {
		return nil, &model.ProviderError{
			Code:       "InvalidParameterValue",
			Message:    fmt.Sprintf("Network interface '%s' is currently in use.", id),
			HTTPStatus: http.StatusBadRequest,
		}
	}

	if !validNetworkInterfaceID(id) {
		return nil, &model.ProviderError{
			Code:       "InvalidNetworkInterfaceID.Malformed",
			Message:    fmt.Sprintf("The ID '%s' is not valid", id),
			HTTPStatus: http.StatusBadRequest,
		}
	}
	return nil, &model.ProviderError{
		Code:       "InvalidNetworkInterfaceID.NotFound",
		Message:    fmt.Sprintf("The network interface '%s' does not exist", id),
		HTTPStatus: http.StatusBadRequest,
	}
}

func (p *ComputeProvider) networkInterfaceUsedByActiveWorkload(ctx context.Context, account, region string, ni networkInterface) bool {
	if ni.LambdaFunctionName == "" {
		return false
	}
	if _, err := p.resources.Get(ctx, account, region, "lambda_functions", ni.LambdaFunctionName); err == nil {
		return true
	}
	return false
}

func lambdaENIIDFor(account, region, functionName, subnetID string) string {
	sum := sha256.Sum256([]byte(account + "|" + region + "|" + functionName + "|" + subnetID))
	return "eni-" + hex.EncodeToString(sum[:4])
}

func (p *ComputeProvider) lambdaFunctionOwnsENI(ctx context.Context, account, region, id string) bool {
	entries, _ := p.resources.List(ctx, account, region, "lambda_functions", "")
	for _, e := range entries {
		var fn struct {
			FunctionName string `json:"FunctionName"`
			VpcConfig    *struct {
				SubnetIds []string `json:"SubnetIds"`
			} `json:"VpcConfig"`
		}
		if json.Unmarshal(e.Data, &fn) != nil || fn.FunctionName == "" || fn.VpcConfig == nil {
			continue
		}
		for _, subnetID := range fn.VpcConfig.SubnetIds {
			if lambdaENIIDFor(account, region, fn.FunctionName, subnetID) == id {
				return true
			}
		}
	}
	return false
}

func (p *ComputeProvider) findEndpointNetworkInterface(ctx context.Context, account, region, id string) (string, string, string, bool) {
	entries, _ := p.resources.List(ctx, account, region, rtVpcEndpoint, "")
	for _, e := range entries {
		var ep vpcEndpoint
		if json.Unmarshal(e.Data, &ep) != nil {
			continue
		}
		for _, subnetID := range ep.SubnetIds {
			if eniIDFor(ep.VpcEndpointId, subnetID) == id {
				return ep.VpcEndpointId, ep.VpcId, subnetID, true
			}
		}
	}
	return "", "", "", false
}

// securityGroupUsedByNetworkInterface reports whether any persisted network
// interface (or synthetic endpoint ENI) still references groupID.
func (p *ComputeProvider) securityGroupUsedByNetworkInterface(ctx context.Context, account, region, groupID string) (bool, error) {
	entries, err := p.resources.List(ctx, account, region, rtNetworkInterface, "")
	if err != nil {
		return false, err
	}
	for _, e := range entries {
		ni, ok := decodeNetworkInterface(e)
		if ok && containsStr(ni.SecurityGroupIds, groupID) {
			return true, nil
		}
	}
	endpoints, err := p.resources.List(ctx, account, region, rtVpcEndpoint, "")
	if err != nil {
		return false, err
	}
	for _, e := range endpoints {
		var ep vpcEndpoint
		if json.Unmarshal(e.Data, &ep) == nil && containsStr(ep.SecurityGroupIds, groupID) {
			return true, nil
		}
	}
	functions, err := p.resources.List(ctx, account, region, "lambda_functions", "")
	if err != nil {
		return false, err
	}
	for _, e := range functions {
		var fn struct {
			VpcConfig *struct {
				SecurityGroupIds []string `json:"SecurityGroupIds"`
			} `json:"VpcConfig"`
		}
		if json.Unmarshal(e.Data, &fn) == nil && fn.VpcConfig != nil && containsStr(fn.VpcConfig.SecurityGroupIds, groupID) {
			return true, nil
		}
	}
	return false, nil
}
