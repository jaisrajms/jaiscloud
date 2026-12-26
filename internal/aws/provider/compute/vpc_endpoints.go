package compute

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strings"

	"jaiscloud/internal/aws/identity"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/pagination"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

const rtVpcEndpoint = "ec2_vpc_endpoint"

type vpcServiceEntry struct {
	// Name is the service suffix, e.g. "kinesis-streams".
	Name string
	// Type is "Interface" or "Gateway".
	Type string
	// PrivateDNS is the service DNS name without the region, e.g. "kinesis".
	PrivateDNS string
}

// vpcServiceCatalog is a fixed list of common AWS services. AWS publishes the
// same names in every commercial region; names are expanded per request region.
var vpcServiceCatalog = []vpcServiceEntry{
	{Name: "kinesis-streams", Type: "Interface", PrivateDNS: "kinesis"},
	{Name: "sqs", Type: "Interface", PrivateDNS: "sqs"},
	{Name: "sns", Type: "Interface", PrivateDNS: "sns"},
	{Name: "sts", Type: "Interface", PrivateDNS: "sts"},
	{Name: "ec2", Type: "Interface", PrivateDNS: "ec2"},
	{Name: "ec2messages", Type: "Interface", PrivateDNS: "ec2messages"},
	{Name: "ssmmessages", Type: "Interface", PrivateDNS: "ssmmessages"},
	{Name: "ssm", Type: "Interface", PrivateDNS: "ssm"},
	{Name: "logs", Type: "Interface", PrivateDNS: "logs"},
	{Name: "monitoring", Type: "Interface", PrivateDNS: "monitoring"},
	{Name: "secretsmanager", Type: "Interface", PrivateDNS: "secretsmanager"},
	{Name: "kms", Type: "Interface", PrivateDNS: "kms"},
	{Name: "lambda", Type: "Interface", PrivateDNS: "lambda"},
	{Name: "execute-api", Type: "Interface", PrivateDNS: "execute-api"},
	{Name: "events", Type: "Interface", PrivateDNS: "events"},
	{Name: "glue", Type: "Interface", PrivateDNS: "glue"},
	{Name: "athena", Type: "Interface", PrivateDNS: "athena"},
	{Name: "ecr.api", Type: "Interface", PrivateDNS: "api.ecr"},
	{Name: "ecr.dkr", Type: "Interface", PrivateDNS: "dkr.ecr"},
	{Name: "elasticloadbalancing", Type: "Interface", PrivateDNS: "elasticloadbalancing"},
	{Name: "rds", Type: "Interface", PrivateDNS: "rds"},
	{Name: "rds-data", Type: "Interface", PrivateDNS: "rds-data"},
	{Name: "elasticache", Type: "Interface", PrivateDNS: "elasticache"},
	{Name: "states", Type: "Interface", PrivateDNS: "states"},
	{Name: "sync-states", Type: "Interface", PrivateDNS: "sync-states"},
	{Name: "email-smtp", Type: "Interface", PrivateDNS: "email-smtp"},
	{Name: "datasync", Type: "Interface", PrivateDNS: "datasync"},
	{Name: "ecs", Type: "Interface", PrivateDNS: "ecs"},
	{Name: "ecs-agent", Type: "Interface", PrivateDNS: "ecs-agent"},
	{Name: "ecs-telemetry", Type: "Interface", PrivateDNS: "ecs-telemetry"},
	{Name: "elasticmapreduce", Type: "Interface", PrivateDNS: "elasticmapreduce"},
	{Name: "autoscaling", Type: "Interface", PrivateDNS: "autoscaling"},
	{Name: "backup", Type: "Interface", PrivateDNS: "backup"},
	{Name: "redshift", Type: "Interface", PrivateDNS: "redshift"},
	{Name: "redshift-data", Type: "Interface", PrivateDNS: "redshift-data"},
	{Name: "sagemaker.api", Type: "Interface", PrivateDNS: "api.sagemaker"},
	{Name: "sagemaker.runtime", Type: "Interface", PrivateDNS: "runtime.sagemaker"},
	{Name: "bedrock-runtime", Type: "Interface", PrivateDNS: "bedrock-runtime"},
	{Name: "kinesis-firehose", Type: "Interface", PrivateDNS: "firehose"},
	{Name: "cloudformation", Type: "Interface", PrivateDNS: "cloudformation"},
	{Name: "codebuild", Type: "Interface", PrivateDNS: "codebuild"},
	{Name: "config", Type: "Interface", PrivateDNS: "config"},
	{Name: "eks", Type: "Interface", PrivateDNS: "eks"},
	{Name: "elasticfilesystem", Type: "Interface", PrivateDNS: "elasticfilesystem"},
	{Name: "s3", Type: "Gateway"},
	{Name: "dynamodb", Type: "Gateway"},
}

// vpcServiceCatalogFor builds the effective catalog: the static list plus any
// operator additions/overrides from JAISCLOUD_VPC_ENDPOINT_SERVICES
// ("name" or "name:Interface|Gateway", comma-separated). An existing name is
// overridden in place; new names are appended.
func vpcServiceCatalogFor() []vpcServiceEntry {
	merged := make([]vpcServiceEntry, len(vpcServiceCatalog))
	copy(merged, vpcServiceCatalog)
	indexes := make(map[string]int, len(merged))
	for i, entry := range merged {
		indexes[entry.Name] = i
	}

	for _, item := range strings.Split(os.Getenv("JAISCLOUD_VPC_ENDPOINT_SERVICES"), ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		name, serviceType := item, ""
		if idx := strings.IndexByte(item, ':'); idx >= 0 {
			name = strings.TrimSpace(item[:idx])
			serviceType = strings.TrimSpace(item[idx+1:])
		}
		if name == "" {
			continue
		}
		if serviceType == "" {
			serviceType = "Interface"
		}
		switch strings.ToLower(serviceType) {
		case "interface":
			serviceType = "Interface"
		case "gateway":
			serviceType = "Gateway"
		default:
			continue
		}
		if idx, ok := indexes[name]; ok {
			merged[idx].Type = serviceType
			continue
		}
		merged = append(merged, vpcServiceEntry{Name: name, Type: serviceType, PrivateDNS: name})
		indexes[name] = len(merged) - 1
	}
	return merged
}

func serviceNameFor(region, suffix string) string {
	return "com.amazonaws." + region + "." + suffix
}

func serviceIDFor(name string) string {
	sum := sha256.Sum256([]byte(name))
	return "vpce-svc-" + hex.EncodeToString(sum[:8])
}

func vpcServiceDetail(region string, entry vpcServiceEntry) map[string]any {
	name := serviceNameFor(region, entry.Name)
	baseDNS := fmt.Sprintf("%s.%s.vpce.amazonaws.com", entry.Name, region)
	detail := map[string]any{
		"ServiceName":                name,
		"ServiceId":                  serviceIDFor(name),
		"ServiceType":                []map[string]any{{"ServiceType": entry.Type}},
		"AvailabilityZones":          identity.AvailabilityZones(region),
		"Owner":                      "amazon",
		"ServiceRegion":              region,
		"BaseEndpointDnsNames":       []string{baseDNS},
		"VpcEndpointPolicySupported": true,
		"AcceptanceRequired":         false,
		"ManagesVpcEndpoints":        false,
		"PayerResponsibility":        "ServiceOwner",
		"OwnerId":                    "amazon",
		"Tags":                       map[string]string{},
	}
	if entry.PrivateDNS != "" {
		private := fmt.Sprintf("%s.%s.amazonaws.com", entry.PrivateDNS, region)
		detail["PrivateDnsName"] = private
		detail["PrivateDnsNames"] = []map[string]any{{"PrivateDnsName": private}}
	} else {
		detail["PrivateDnsNames"] = []map[string]any{}
	}
	return detail
}

func lookupVpcService(region, name string) (map[string]any, bool) {
	for _, entry := range vpcServiceCatalogFor() {
		if serviceNameFor(region, entry.Name) == name {
			return vpcServiceDetail(region, entry), true
		}
	}
	return nil, false
}

func (p *ComputeProvider) DescribeVpcEndpointServices(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	names := extractIndexedParam(nr.Params, "ServiceName")
	filterList := parseEC2FilterList(nr.Params)
	if err := validateEC2FilterList(filterList, "service-name", "service-type", "owner", "tag-key"); err != nil {
		return nil, err
	}
	filters := compileEC2Filters(filterList)
	wanted := map[string]bool{}
	for _, name := range names {
		if _, ok := lookupVpcService(nr.Region, name); !ok {
			return nil, &model.ProviderError{Code: "InvalidServiceName", Message: fmt.Sprintf("The VPC endpoint service name '%s' is not valid", name), HTTPStatus: http.StatusBadRequest}
		}
		wanted[name] = true
	}
	details := []map[string]any{}
	serviceNames := []string{}
	for _, entry := range vpcServiceCatalogFor() {
		detail := vpcServiceDetail(nr.Region, entry)
		if len(wanted) > 0 && !wanted[detail["ServiceName"].(string)] {
			continue
		}
		if !matchVpcServiceFilters(detail, filters) {
			continue
		}
		details = append(details, detail)
		serviceNames = append(serviceNames, detail["ServiceName"].(string))
	}
	maxResults := 100
	if v, ok := nr.Params["MaxResults"].(float64); ok && v > 0 {
		maxResults = int(v)
	}
	token, _ := nr.Params["NextToken"].(string)
	page, next, pgErr := pagination.Paginate(details, maxResults, token, "DescribeVpcEndpointServices")
	if pgErr != nil {
		return nil, model.NewProviderError("InvalidParameterValue", pgErr.Error(), 400)
	}
	pageNames := make([]string, 0, len(page))
	for _, detail := range page {
		pageNames = append(pageNames, detail["ServiceName"].(string))
	}
	data := map[string]any{"ServiceDetails": page, "ServiceNames": pageNames}
	if next != "" {
		data["NextToken"] = next
	}
	return provider.OK(data), nil
}

func matchVpcServiceFilters(detail map[string]any, filters []ec2FilterMatcher) bool {
	tags, _ := detail["Tags"].(map[string]string)
	for _, f := range filters {
		if handled, matched := matchEC2TagFilter(tags, f); handled {
			if !matched {
				return false
			}
			continue
		}
		switch f.name {
		case "service-name":
			if !f.matches(strParam(detail, "ServiceName")) {
				return false
			}
		case "owner":
			if !f.matches(strParam(detail, "Owner")) {
				return false
			}
		case "service-type":
			found := false
			for _, st := range detail["ServiceType"].([]map[string]any) {
				if f.matches(strParam(st, "ServiceType")) {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		default:
			return false
		}
	}
	return true
}

type vpcEndpoint struct {
	VpcEndpointId       string            `json:"VpcEndpointId"`
	VpcId               string            `json:"VpcId"`
	ServiceName         string            `json:"ServiceName"`
	VpcEndpointType     string            `json:"VpcEndpointType"`
	State               string            `json:"State"`
	PolicyDocument      string            `json:"PolicyDocument,omitempty"`
	PrivateDnsEnabled   bool              `json:"PrivateDnsEnabled"`
	SubnetIds           []string          `json:"SubnetIds,omitempty"`
	SecurityGroupIds    []string          `json:"SecurityGroupIds,omitempty"`
	RouteTableIds       []string          `json:"RouteTableIds,omitempty"`
	OwnerId             string            `json:"OwnerId"`
	RequesterManaged    bool              `json:"RequesterManaged"`
	CreatedAt           string            `json:"CreatedAt"`
	DnsOptions          map[string]string `json:"DnsOptions,omitempty"`
	IpAddressType       string            `json:"IpAddressType,omitempty"`
	DnsEntries          []map[string]any  `json:"DnsEntries,omitempty"`
	NetworkInterfaceIds []string          `json:"NetworkInterfaceIds,omitempty"`
}

func (e vpcEndpoint) toWire(tags map[string]string) map[string]any {
	w := map[string]any{
		"VpcEndpointId":     e.VpcEndpointId,
		"VpcId":             e.VpcId,
		"ServiceName":       e.ServiceName,
		"VpcEndpointType":   e.VpcEndpointType,
		"State":             e.State,
		"PrivateDnsEnabled": e.PrivateDnsEnabled,
		"OwnerId":           e.OwnerId,
		"RequesterManaged":  e.RequesterManaged,
		"CreationTimestamp": e.CreatedAt,
		"Tags":              tags,
	}
	if e.PolicyDocument != "" {
		w["PolicyDocument"] = e.PolicyDocument
	}
	if len(e.SubnetIds) > 0 {
		w["SubnetIds"] = e.SubnetIds
	}
	if len(e.SecurityGroupIds) > 0 {
		groups := make([]map[string]any, 0, len(e.SecurityGroupIds))
		for _, id := range e.SecurityGroupIds {
			groups = append(groups, map[string]any{"GroupId": id})
		}
		w["Groups"] = groups
	}
	if len(e.RouteTableIds) > 0 {
		w["RouteTableIds"] = e.RouteTableIds
	}
	if e.IpAddressType != "" {
		w["IpAddressType"] = e.IpAddressType
	}
	if len(e.DnsEntries) > 0 {
		w["DnsEntries"] = e.DnsEntries
	}
	if len(e.NetworkInterfaceIds) > 0 {
		w["NetworkInterfaceIds"] = e.NetworkInterfaceIds
	}
	if e.DnsOptions != nil {
		opts := make(map[string]any, len(e.DnsOptions))
		for k, v := range e.DnsOptions {
			opts[k] = v
		}
		w["DnsOptions"] = opts
	}
	return w
}

func (p *ComputeProvider) CreateVpcEndpoint(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	vpcID := strParam(nr.Params, "VpcId")
	serviceName := strParam(nr.Params, "ServiceName")
	if vpcID == "" || serviceName == "" {
		return nil, &model.ProviderError{Code: "MissingParameter", Message: "VpcId and ServiceName are required", HTTPStatus: http.StatusBadRequest}
	}
	service, ok := lookupVpcService(nr.Region, serviceName)
	if !ok {
		return nil, &model.ProviderError{Code: "InvalidServiceName", Message: fmt.Sprintf("The VPC endpoint service name '%s' is not valid", serviceName), HTTPStatus: http.StatusBadRequest}
	}
	p.seedDefaultVPC(ctx, nr.AccountID, nr.Region)
	if _, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtVpc, vpcID); err != nil {
		return nil, &model.ProviderError{Code: "InvalidVpcID.NotFound", Message: fmt.Sprintf("The VPC '%s' does not exist", vpcID), HTTPStatus: http.StatusBadRequest}
	}
	endpointType := strParam(nr.Params, "VpcEndpointType")
	if endpointType == "" {
		endpointType = service["ServiceType"].([]map[string]any)[0]["ServiceType"].(string)
	}
	privateDNS := false
	if _, present := nr.Params["PrivateDnsEnabled"]; present {
		privateDNS = boolParam(nr.Params, "PrivateDnsEnabled")
	} else {
		privateDNS = endpointType == "Interface" && strParam(service, "PrivateDnsName") != ""
	}
	ep := vpcEndpoint{
		VpcEndpointId:     newID("vpce"),
		VpcId:             vpcID,
		ServiceName:       serviceName,
		VpcEndpointType:   endpointType,
		State:             "available",
		PolicyDocument:    strParam(nr.Params, "PolicyDocument"),
		PrivateDnsEnabled: privateDNS,
		SubnetIds:         extractIndexedParam(nr.Params, "SubnetId"),
		SecurityGroupIds:  extractIndexedParam(nr.Params, "SecurityGroupId"),
		RouteTableIds:     extractIndexedParam(nr.Params, "RouteTableId"),
		OwnerId:           nr.AccountID,
		RequesterManaged:  false,
		CreatedAt:         clock.Now().UTC().Format("2006-01-02T15:04:05.000Z"),
		IpAddressType:     strParam(nr.Params, "IpAddressType"),
	}
	if ep.IpAddressType == "" {
		ep.IpAddressType = "ipv4"
	}
	if endpointType == "Interface" {
		for _, subnet := range ep.SubnetIds {
			ep.NetworkInterfaceIds = append(ep.NetworkInterfaceIds, eniIDFor(ep.VpcEndpointId, subnet))
			ep.DnsEntries = append(ep.DnsEntries, map[string]any{
				"DnsName":      fmt.Sprintf("%s-%s.%s.vpce.amazonaws.com", ep.VpcEndpointId, subnet, nr.Region),
				"HostedZoneId": "Z1D633PJN98FT9",
			})
		}
	}
	if _, present := nr.Params["DnsOptions.DnsRecordIpType"]; present {
		ep.DnsOptions = map[string]string{"DnsRecordIpType": strParam(nr.Params, "DnsOptions.DnsRecordIpType")}
		if _, ok := nr.Params["DnsOptions.PrivateDnsOnlyForInboundResolverEndpoint"]; ok {
			ep.DnsOptions["PrivateDnsOnlyForInboundResolverEndpoint"] = fmt.Sprint(boolParam(nr.Params, "DnsOptions.PrivateDnsOnlyForInboundResolverEndpoint"))
		}
	}
	data, _ := json.Marshal(ep)
	if err := p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtVpcEndpoint, ID: ep.VpcEndpointId, Data: data}); err != nil {
		return nil, err
	}
	tags := extractTagSpecifications(nr.Params)
	if len(tags) > 0 {
		saveResourceTags(ctx, p.resources, nr.AccountID, nr.Region, ep.VpcEndpointId, tags)
	}
	resp := map[string]any{"VpcEndpoint": ep.toWire(tags)}
	if token := strParam(nr.Params, "ClientToken"); token != "" {
		resp["ClientToken"] = token
	}
	return provider.OK(resp), nil
}

func (p *ComputeProvider) DescribeVpcEndpoints(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	ids := extractIndexedParam(nr.Params, "VpcEndpointId")
	filterList := parseEC2FilterList(nr.Params)
	if err := validateEC2FilterList(filterList, "vpc-endpoint-id", "vpc-id", "service-name", "vpc-endpoint-type", "vpc-endpoint-state", "tag-key"); err != nil {
		return nil, err
	}
	filters := compileEC2Filters(filterList)
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, rtVpcEndpoint, "")
	if err != nil {
		return nil, err
	}
	endpoints := []map[string]any{}
	for _, e := range entries {
		var ep vpcEndpoint
		if json.Unmarshal(e.Data, &ep) != nil {
			continue
		}
		if len(ids) > 0 && !containsStr(ids, ep.VpcEndpointId) {
			continue
		}
		tags := loadResourceTags(ctx, p.resources, nr.AccountID, nr.Region, ep.VpcEndpointId)
		if !matchVpcEndpointFilters(ep, tags, filters) {
			continue
		}
		endpoints = append(endpoints, ep.toWire(tags))
	}
	sort.Slice(endpoints, func(i, j int) bool {
		return fmt.Sprint(endpoints[i]["VpcEndpointId"]) < fmt.Sprint(endpoints[j]["VpcEndpointId"])
	})
	maxResults := 100
	if v, ok := nr.Params["MaxResults"].(float64); ok && v > 0 {
		maxResults = int(v)
	}
	token, _ := nr.Params["NextToken"].(string)
	page, next, pgErr := pagination.Paginate(endpoints, maxResults, token, "DescribeVpcEndpoints")
	if pgErr != nil {
		return nil, model.NewProviderError("InvalidParameterValue", pgErr.Error(), 400)
	}
	data := map[string]any{"VpcEndpoints": page}
	if next != "" {
		data["NextToken"] = next
	}
	return provider.OK(data), nil
}

func matchVpcEndpointFilters(ep vpcEndpoint, tags map[string]string, filters []ec2FilterMatcher) bool {
	for _, f := range filters {
		if handled, matched := matchEC2TagFilter(tags, f); handled {
			if !matched {
				return false
			}
			continue
		}
		switch f.name {
		case "vpc-endpoint-id":
			if !f.matches(ep.VpcEndpointId) {
				return false
			}
		case "vpc-id":
			if !f.matches(ep.VpcId) {
				return false
			}
		case "service-name":
			if !f.matches(ep.ServiceName) {
				return false
			}
		case "vpc-endpoint-type":
			if !f.matches(ep.VpcEndpointType) {
				return false
			}
		case "vpc-endpoint-state":
			if !f.matches(ep.State) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (p *ComputeProvider) ModifyVpcEndpoint(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "VpcEndpointId")
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtVpcEndpoint, id)
	if err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "InvalidVpcEndpointId.NotFound", Message: fmt.Sprintf("The VPC endpoint '%s' does not exist", id), HTTPStatus: http.StatusBadRequest}
	}
	if err != nil {
		return nil, err
	}
	var ep vpcEndpoint
	if err := json.Unmarshal(e.Data, &ep); err != nil {
		return nil, err
	}
	if boolParam(nr.Params, "ResetPolicy") {
		ep.PolicyDocument = ""
	} else if _, ok := nr.Params["PolicyDocument"]; ok {
		ep.PolicyDocument = strParam(nr.Params, "PolicyDocument")
	}
	if _, ok := nr.Params["PrivateDnsEnabled"]; ok {
		ep.PrivateDnsEnabled = boolParam(nr.Params, "PrivateDnsEnabled")
	}
	ep.SubnetIds = applyListChange(ep.SubnetIds, extractIndexedParam(nr.Params, "AddSubnetId"), extractIndexedParam(nr.Params, "RemoveSubnetId"))
	ep.SecurityGroupIds = applyListChange(ep.SecurityGroupIds, extractIndexedParam(nr.Params, "AddSecurityGroupId"), extractIndexedParam(nr.Params, "RemoveSecurityGroupId"))
	ep.RouteTableIds = applyListChange(ep.RouteTableIds, extractIndexedParam(nr.Params, "AddRouteTableId"), extractIndexedParam(nr.Params, "RemoveRouteTableId"))
	if _, ok := nr.Params["DnsOptions.DnsRecordIpType"]; ok {
		if ep.DnsOptions == nil {
			ep.DnsOptions = map[string]string{}
		}
		ep.DnsOptions["DnsRecordIpType"] = strParam(nr.Params, "DnsOptions.DnsRecordIpType")
	}
	if _, ok := nr.Params["IpAddressType"]; ok {
		ep.IpAddressType = strParam(nr.Params, "IpAddressType")
	}
	data, _ := json.Marshal(ep)
	if err := p.resources.Update(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtVpcEndpoint, ID: id, Data: data}); err != nil {
		return nil, err
	}
	return provider.OK(nil), nil
}

func applyListChange(existing, add, remove []string) []string {
	result := make([]string, 0, len(existing)+len(add))
	for _, v := range existing {
		if !containsStr(remove, v) {
			result = append(result, v)
		}
	}
	for _, v := range add {
		if !containsStr(result, v) {
			result = append(result, v)
		}
	}
	return result
}

func (p *ComputeProvider) DeleteVpcEndpoints(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	ids := extractIndexedParam(nr.Params, "VpcEndpointId")
	unsuccessful := []map[string]any{}
	for _, id := range ids {
		if err := p.resources.Delete(ctx, nr.AccountID, nr.Region, rtVpcEndpoint, id); err != nil {
			if err == store.ErrNotFound {
				unsuccessful = append(unsuccessful, map[string]any{
					"ResourceId": id,
					"Error": map[string]any{
						"Code":    "InvalidVpcEndpointId.NotFound",
						"Message": fmt.Sprintf("The VPC endpoint '%s' does not exist", id),
					},
				})
				continue
			}
			return nil, err
		}
		_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtEC2Tags, id)
	}
	return provider.OK(map[string]any{"Unsuccessful": unsuccessful}), nil
}

func eniIDFor(endpointID, subnetID string) string {
	sum := sha256.Sum256([]byte(endpointID + "|" + subnetID))
	return "eni-" + hex.EncodeToString(sum[:4])
}

func prefixListID(name string) string {
	sum := sha256.Sum256([]byte(name))
	return "pl-" + hex.EncodeToString(sum[:8])
}

// DescribePrefixLists serves the two AWS managed prefix lists a Gateway VPC
// endpoint resolves (S3 and DynamoDB). Terraform's aws_vpc_endpoint read path
// asks for the prefix list by name before it can populate prefix_list_id.
func (p *ComputeProvider) DescribePrefixLists(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	ids := extractIndexedParam(nr.Params, "PrefixListId")
	filterList := parseEC2FilterList(nr.Params)
	if err := validateEC2FilterList(filterList, "prefix-list-name", "prefix-list-id"); err != nil {
		return nil, err
	}
	filters := compileEC2Filters(filterList)
	lists := []map[string]any{}
	for _, suffix := range []string{"s3", "dynamodb"} {
		name := "com.amazonaws." + nr.Region + "." + suffix
		id := prefixListID(name)
		if len(ids) > 0 && !containsStr(ids, id) {
			continue
		}
		matches := true
		for _, f := range filters {
			candidate := id
			if f.name == "prefix-list-name" {
				candidate = name
			}
			if !f.matches(candidate) {
				matches = false
				break
			}
		}
		if !matches {
			continue
		}
		lists = append(lists, map[string]any{
			"PrefixListId":   id,
			"PrefixListName": name,
			"Cidrs":          []string{},
		})
	}
	return provider.OK(map[string]any{"PrefixLists": lists}), nil
}
