package services

import (
	"fmt"
	"net/http"
	"sort"
	"strings"

	"jaiscloud/internal/adapter"
	"jaiscloud/internal/model"
	"jaiscloud/internal/reqctx"
)

func ec2ReqID(nr *model.NormalizedRequest) string {
	if nr != nil {
		if id := reqctx.GetRequestID(nr.Raw.Context()); id != "" {
			return id
		}
	}
	return "00000000-0000-0000-0000-000000000000"
}

// EC2Codec handles the EC2 Query protocol (shared by EC2, VPC, RDS, ElastiCache, CloudFormation).
// Protocol: POST form-encoded body with Action=<Action> + XML responses.
type EC2Codec struct {
	service string // "ec2", "rds", "elasticache", "cloudformation"
}

func NewEC2Codec(service string) *EC2Codec { return &EC2Codec{service: service} }

var _ adapter.Codec = (*EC2Codec)(nil)

func (c *EC2Codec) ServiceName() string { return c.service }

func (c *EC2Codec) Decode(r *http.Request, body []byte) (*model.NormalizedRequest, error) {
	values := mergeQueryAndForm(r, body)
	action := values.Get("Action")
	if action == "" {
		return nil, fmt.Errorf("missing Action parameter for %s", c.service)
	}
	// Flatten all form values into params map
	params := map[string]any{}
	for k, vs := range values {
		if len(vs) == 1 {
			params[k] = vs[0]
		} else if len(vs) > 1 {
			params[k] = vs
		}
	}
	return &model.NormalizedRequest{
		Service: c.service,
		Action:  action,
		Params:  params,
		Raw:     r,
	}, nil
}

func (c *EC2Codec) Encode(nr *model.NormalizedRequest, resp *model.ProviderResponse) (int, http.Header, []byte) {
	h := http.Header{}
	h.Set("Content-Type", "text/xml;charset=UTF-8")
	body := buildEC2XML(nr.Action, ec2ReqID(nr), resp.Data)
	return resp.HTTPStatus, h, []byte(body)
}

func (c *EC2Codec) EncodeError(nr *model.NormalizedRequest, perr *model.ProviderError) (int, http.Header, []byte) {
	h := http.Header{}
	h.Set("Content-Type", "text/xml;charset=UTF-8")
	code := perr.Code
	reqID := ec2ReqID(nr)
	body := fmt.Sprintf(
		`<?xml version="1.0" encoding="UTF-8"?>`+
			`<Response>`+
			`<Errors><Error><Code>%s</Code><Message>%s</Message></Error></Errors>`+
			`<RequestID>%s</RequestID>`+
			`</Response>`,
		xmlEscape(code), xmlEscape(perr.Message), xmlEscape(reqID),
	)
	return perr.HTTPStatus, h, []byte(body)
}

// buildEC2XML produces the EC2 XML response envelope.
func buildEC2XML(action, reqID string, data map[string]any) string {
	xmlns := "http://ec2.amazonaws.com/doc/2016-11-15/"
	inner := encodeEC2Result(action, data)
	return `<?xml version="1.0" encoding="UTF-8"?>` +
		`<` + action + `Response xmlns="` + xmlns + `">` +
		`<requestId>` + xmlEscape(reqID) + `</requestId>` +
		inner +
		`</` + action + `Response>`
}

// encodeEC2Result converts the provider response map into EC2-style XML elements.
func encodeEC2Result(action string, data map[string]any) string {
	if data == nil {
		return "<return>true</return>"
	}
	var sb strings.Builder
	switch action {
	// ── Instances ─────────────────────────────────────────────────────────────
	case "RunInstances":
		sb.WriteString(xmlTag("reservationId", str(data["ReservationId"])))
		sb.WriteString(xmlTag("ownerId", str(data["OwnerId"])))
		sb.WriteString("<instancesSet>")
		if items, ok := data["Instances"].([]map[string]any); ok {
			for _, inst := range items {
				sb.WriteString("<item>")
				sb.WriteString(encodeInstance(inst))
				sb.WriteString("</item>")
			}
		}
		sb.WriteString("</instancesSet>")
	case "DescribeInstances":
		sb.WriteString("<reservationSet>")
		if items, ok := data["Reservations"].([]map[string]any); ok {
			for _, res := range items {
				sb.WriteString("<item>")
				sb.WriteString(xmlTag("reservationId", str(res["ReservationId"])))
				sb.WriteString(xmlTag("ownerId", str(res["OwnerId"])))
				sb.WriteString("<instancesSet>")
				if insts, ok := res["Instances"].([]map[string]any); ok {
					for _, inst := range insts {
						sb.WriteString("<item>")
						sb.WriteString(encodeInstance(inst))
						sb.WriteString("</item>")
					}
				}
				sb.WriteString("</instancesSet>")
				sb.WriteString("</item>")
			}
		}
		sb.WriteString("</reservationSet>")
	case "TerminateInstances", "StartInstances", "StopInstances":
		sb.WriteString("<instancesSet>")
		if items, ok := data["TerminatingInstances"].([]map[string]any); ok {
			for _, s := range items {
				sb.WriteString("<item>")
				sb.WriteString(xmlTag("instanceId", str(s["InstanceId"])))
				sb.WriteString("<currentState>")
				if cs, ok := s["CurrentState"].(map[string]any); ok {
					sb.WriteString(xmlTag("code", str(cs["Code"])))
					sb.WriteString(xmlTag("name", str(cs["Name"])))
				}
				sb.WriteString("</currentState>")
				sb.WriteString("</item>")
			}
		}
		sb.WriteString("</instancesSet>")
	// ── Security Groups ───────────────────────────────────────────────────────
	case "CreateSecurityGroup":
		sb.WriteString(xmlTag("groupId", str(data["GroupId"])))
		sb.WriteString("<return>true</return>")
	case "DescribeSecurityGroups":
		sb.WriteString("<securityGroupInfo>")
		if groups, ok := data["SecurityGroups"].([]map[string]any); ok {
			for _, g := range groups {
				sb.WriteString("<item>")
				sb.WriteString(xmlTag("groupId", str(g["GroupId"])))
				sb.WriteString(xmlTag("groupName", str(g["GroupName"])))
				sb.WriteString(xmlTag("groupDescription", str(g["Description"])))
				sb.WriteString(xmlTag("vpcId", str(g["VpcId"])))
				sb.WriteString(xmlTag("ownerId", str(g["OwnerId"])))
				sb.WriteString(encodeSGIPPermissions("ipPermissions", g["IngressRules"]))
				sb.WriteString(encodeSGIPPermissions("ipPermissionsEgress", g["EgressRules"]))
				sb.WriteString(encodeTagSet(g["Tags"]))
				sb.WriteString("</item>")
			}
		}
		sb.WriteString("</securityGroupInfo>")
	case "AuthorizeSecurityGroupIngress", "AuthorizeSecurityGroupEgress":
		sb.WriteString("<return>true</return>")
		sb.WriteString(encodeSGRuleSet("securityGroupRuleSet", data["SecurityGroupRules"]))
	case "RevokeSecurityGroupIngress", "RevokeSecurityGroupEgress",
		"ModifySecurityGroupRules",
		"UpdateSecurityGroupRuleDescriptionsIngress", "UpdateSecurityGroupRuleDescriptionsEgress":
		sb.WriteString("<return>true</return>")
	case "DescribeSecurityGroupRules":
		sb.WriteString(encodeSGRuleSet("securityGroupRuleSet", data["SecurityGroupRules"]))
		if token := str(data["NextToken"]); token != "" {
			sb.WriteString(xmlTag("nextToken", token))
		}
	// ── Key Pairs ─────────────────────────────────────────────────────────────
	case "CreateKeyPair":
		sb.WriteString(xmlTag("keyName", str(data["KeyName"])))
		sb.WriteString(xmlTag("keyFingerprint", str(data["KeyFingerprint"])))
		sb.WriteString(xmlTag("keyMaterial", str(data["KeyMaterial"])))
		sb.WriteString(xmlTag("keyPairId", str(data["KeyPairId"])))
	case "DescribeKeyPairs":
		sb.WriteString("<keySet>")
		if pairs, ok := data["KeyPairs"].([]map[string]any); ok {
			for _, kp := range pairs {
				sb.WriteString("<item>")
				sb.WriteString(xmlTag("keyName", str(kp["KeyName"])))
				sb.WriteString(xmlTag("keyFingerprint", str(kp["KeyFingerprint"])))
				sb.WriteString(xmlTag("keyPairId", str(kp["KeyPairId"])))
				sb.WriteString("</item>")
			}
		}
		sb.WriteString("</keySet>")
	case "ImportKeyPair":
		sb.WriteString(xmlTag("keyName", str(data["KeyName"])))
		sb.WriteString(xmlTag("keyFingerprint", str(data["KeyFingerprint"])))
		sb.WriteString(xmlTag("keyPairId", str(data["KeyPairId"])))
	// ── AMIs ──────────────────────────────────────────────────────────────────
	case "DescribeImages":
		sb.WriteString("<imagesSet>")
		if images, ok := data["Images"].([]map[string]any); ok {
			for _, img := range images {
				sb.WriteString("<item>")
				sb.WriteString(xmlTag("imageId", str(img["ImageId"])))
				sb.WriteString(xmlTag("name", str(img["Name"])))
				sb.WriteString(xmlTag("imageState", str(img["State"])))
				sb.WriteString(xmlTag("architecture", str(img["Architecture"])))
				sb.WriteString(xmlTag("imageType", str(img["ImageType"])))
				sb.WriteString(xmlTag("ownerId", str(img["OwnerId"])))
				sb.WriteString("</item>")
			}
		}
		sb.WriteString("</imagesSet>")
	// ── Availability Zones ────────────────────────────────────────────────────
	case "DescribeAvailabilityZones":
		sb.WriteString("<availabilityZoneInfo>")
		if zones, ok := data["AvailabilityZones"].([]map[string]any); ok {
			for _, zone := range zones {
				sb.WriteString("<item>")
				sb.WriteString(xmlTag("zoneName", str(zone["ZoneName"])))
				sb.WriteString(xmlTag("zoneState", str(zone["ZoneState"])))
				sb.WriteString(xmlTag("regionName", str(zone["RegionName"])))
				sb.WriteString("</item>")
			}
		}
		sb.WriteString("</availabilityZoneInfo>")
	// ── Regions ───────────────────────────────────────────────────────────────
	case "DescribeRegions":
		sb.WriteString("<regionInfo>")
		if regions, ok := data["Regions"].([]map[string]any); ok {
			for _, region := range regions {
				sb.WriteString("<item>")
				sb.WriteString(xmlTag("regionName", str(region["RegionName"])))
				sb.WriteString(xmlTag("regionEndpoint", str(region["Endpoint"])))
				sb.WriteString(xmlTag("optInStatus", str(region["OptInStatus"])))
				sb.WriteString("</item>")
			}
		}
		sb.WriteString("</regionInfo>")
	// ── VPC ───────────────────────────────────────────────────────────────────
	case "CreateVpc":
		if vpc, ok := data["Vpc"].(map[string]any); ok {
			sb.WriteString("<vpc>")
			sb.WriteString(encodeVpc(vpc))
			sb.WriteString("</vpc>")
		}
	case "DescribeVpcs":
		sb.WriteString("<vpcSet>")
		if vpcs, ok := data["Vpcs"].([]map[string]any); ok {
			for _, vpc := range vpcs {
				sb.WriteString("<item>")
				sb.WriteString(encodeVpc(vpc))
				sb.WriteString("</item>")
			}
		}
		sb.WriteString("</vpcSet>")
	case "DescribeVpcAttribute":
		sb.WriteString(xmlTag("vpcId", str(data["VpcId"])))
		attribute := str(data["Attribute"])
		switch attribute {
		case "enableDnsSupport", "enableDnsHostnames", "enableNetworkAddressUsageMetrics":
			sb.WriteString("<" + attribute + ">")
			sb.WriteString(xmlTag("value", str(data["Value"])))
			sb.WriteString("</" + attribute + ">")
		}
	// ── Subnets ───────────────────────────────────────────────────────────────
	case "CreateSubnet":
		if sn, ok := data["Subnet"].(map[string]any); ok {
			sb.WriteString("<subnet>")
			sb.WriteString(encodeSubnet(sn))
			sb.WriteString("</subnet>")
		}
	case "DescribeSubnets":
		sb.WriteString("<subnetSet>")
		if subnets, ok := data["Subnets"].([]map[string]any); ok {
			for _, sn := range subnets {
				sb.WriteString("<item>")
				sb.WriteString(encodeSubnet(sn))
				sb.WriteString("</item>")
			}
		}
		sb.WriteString("</subnetSet>")
	case "DescribeNetworkInterfaces":
		sb.WriteString("<networkInterfaceSet>")
		if enis, ok := data["NetworkInterfaces"].([]map[string]any); ok {
			for _, eni := range enis {
				sb.WriteString("<item>")
				sb.WriteString(xmlTag("networkInterfaceId", str(eni["NetworkInterfaceId"])))
				sb.WriteString(xmlTag("vpcId", str(eni["VpcId"])))
				sb.WriteString(xmlTag("subnetId", str(eni["SubnetId"])))
				sb.WriteString(xmlTag("status", str(eni["Status"])))
				if typ := str(eni["InterfaceType"]); typ != "" {
					sb.WriteString(xmlTag("interfaceType", typ))
				}
				if ip := str(eni["PrivateIpAddress"]); ip != "" {
					sb.WriteString(xmlTag("privateIpAddress", ip))
				}
				if owner := str(eni["OwnerId"]); owner != "" {
					sb.WriteString(xmlTag("ownerId", owner))
				}
				if desc := str(eni["Description"]); desc != "" {
					sb.WriteString(xmlTag("description", desc))
				}
				if az := str(eni["AvailabilityZone"]); az != "" {
					sb.WriteString(xmlTag("availabilityZone", az))
				}
				if mac := str(eni["MacAddress"]); mac != "" {
					sb.WriteString(xmlTag("macAddress", mac))
				}
				if requester := str(eni["RequesterId"]); requester != "" {
					sb.WriteString(xmlTag("requesterId", requester))
				}
				if _, ok := eni["RequesterManaged"]; ok {
					sb.WriteString(xmlTag("requesterManaged", boolStr(eni["RequesterManaged"])))
				}
				if _, ok := eni["SourceDestCheck"]; ok {
					sb.WriteString(xmlTag("sourceDestCheck", boolStr(eni["SourceDestCheck"])))
				}
				sb.WriteString("<groupSet>")
				for _, group := range mapSlice(eni["Groups"]) {
					sb.WriteString("<item>")
					sb.WriteString(xmlTag("groupId", str(group["GroupId"])))
					if name := str(group["GroupName"]); name != "" {
						sb.WriteString(xmlTag("groupName", name))
					}
					sb.WriteString("</item>")
				}
				sb.WriteString("</groupSet>")
				if att, ok := eni["Attachment"].(map[string]any); ok {
					sb.WriteString("<attachment>")
					if v := str(att["AttachmentId"]); v != "" {
						sb.WriteString(xmlTag("attachmentId", v))
					}
					if v := str(att["InstanceId"]); v != "" {
						sb.WriteString(xmlTag("instanceId", v))
					}
					if v := str(att["InstanceOwnerId"]); v != "" {
						sb.WriteString(xmlTag("instanceOwnerId", v))
					}
					if v, ok := att["DeviceIndex"]; ok {
						sb.WriteString(xmlTag("deviceIndex", str(v)))
					}
					if v := str(att["Status"]); v != "" {
						sb.WriteString(xmlTag("status", v))
					}
					if v := str(att["AttachTime"]); v != "" {
						sb.WriteString(xmlTag("attachTime", v))
					}
					if _, ok := att["DeleteOnTermination"]; ok {
						sb.WriteString(xmlTag("deleteOnTermination", boolStr(att["DeleteOnTermination"])))
					}
					sb.WriteString("</attachment>")
				}
				sb.WriteString(encodeTagSet(eni["Tags"]))
				sb.WriteString("</item>")
			}
		}
		sb.WriteString("</networkInterfaceSet>")
	// ── Internet Gateways ─────────────────────────────────────────────────────
	case "CreateInternetGateway":
		if igw, ok := data["InternetGateway"].(map[string]any); ok {
			sb.WriteString("<internetGateway>")
			sb.WriteString(xmlTag("internetGatewayId", str(igw["InternetGatewayId"])))
			sb.WriteString(xmlTag("ownerId", str(igw["OwnerId"])))
			sb.WriteString("<attachmentSet/>")
			sb.WriteString("</internetGateway>")
		}
	case "DescribeInternetGateways":
		sb.WriteString("<internetGatewaySet>")
		if igws, ok := data["InternetGateways"].([]map[string]any); ok {
			for _, igw := range igws {
				sb.WriteString("<item>")
				sb.WriteString(xmlTag("internetGatewayId", str(igw["InternetGatewayId"])))
				sb.WriteString(xmlTag("ownerId", str(igw["OwnerId"])))
				attachments := ""
				if atts, ok := igw["Attachments"].([]map[string]any); ok && len(atts) > 0 {
					for _, att := range atts {
						attachments += "<item>" +
							xmlTag("vpcId", str(att["VpcId"])) +
							xmlTag("state", str(att["State"])) +
							"</item>"
					}
				}
				if attachments != "" {
					sb.WriteString("<attachmentSet>" + attachments + "</attachmentSet>")
				} else {
					sb.WriteString("<attachmentSet/>")
				}
				sb.WriteString("</item>")
			}
		}
		sb.WriteString("</internetGatewaySet>")
	// ── Route Tables ──────────────────────────────────────────────────────────
	case "CreateRouteTable":
		if rt, ok := data["RouteTable"].(map[string]any); ok {
			sb.WriteString("<routeTable>")
			sb.WriteString(encodeRouteTable(rt))
			sb.WriteString("</routeTable>")
		}
	case "DescribeRouteTables":
		sb.WriteString("<routeTableSet>")
		if rts, ok := data["RouteTables"].([]map[string]any); ok {
			for _, rt := range rts {
				sb.WriteString("<item>")
				sb.WriteString(encodeRouteTable(rt))
				sb.WriteString("</item>")
			}
		}
		sb.WriteString("</routeTableSet>")
	case "AssociateIamInstanceProfile":
		if assoc, ok := data["IamInstanceProfileAssociation"].(map[string]any); ok {
			sb.WriteString("<iamInstanceProfileAssociation>")
			sb.WriteString(xmlTag("associationId", str(assoc["AssociationId"])))
			sb.WriteString(xmlTag("instanceId", str(assoc["InstanceId"])))
			if iap, ok := assoc["IamInstanceProfile"].(map[string]any); ok {
				sb.WriteString("<iamInstanceProfile>")
				sb.WriteString(xmlTag("arn", str(iap["Arn"])))
				sb.WriteString(xmlTag("id", str(iap["Id"])))
				sb.WriteString("</iamInstanceProfile>")
			}
			sb.WriteString(xmlTag("state", str(assoc["State"])))
			sb.WriteString("</iamInstanceProfileAssociation>")
		}
	case "DisassociateIamInstanceProfile":
		if assoc, ok := data["IamInstanceProfileAssociation"].(map[string]any); ok {
			sb.WriteString("<iamInstanceProfileAssociation>")
			sb.WriteString(xmlTag("associationId", str(assoc["AssociationId"])))
			sb.WriteString(xmlTag("instanceId", str(assoc["InstanceId"])))
			sb.WriteString(xmlTag("state", str(assoc["State"])))
			sb.WriteString("</iamInstanceProfileAssociation>")
		}
	case "AssociateRouteTable":
		sb.WriteString(xmlTag("associationId", str(data["AssociationId"])))
	// ── NAT Gateways ──────────────────────────────────────────────────────────
	case "CreateNatGateway":
		if ngw, ok := data["NatGateway"].(map[string]any); ok {
			sb.WriteString("<natGateway>")
			sb.WriteString(encodeNatGateway(ngw))
			sb.WriteString("</natGateway>")
		}
	case "DescribeNatGateways":
		sb.WriteString("<natGatewaySet>")
		if ngws, ok := data["NatGateways"].([]map[string]any); ok {
			for _, ngw := range ngws {
				sb.WriteString("<item>")
				sb.WriteString(encodeNatGateway(ngw))
				sb.WriteString("</item>")
			}
		}
		sb.WriteString("</natGatewaySet>")
	case "DescribeInstanceAttribute":
		sb.WriteString(xmlTag("instanceId", str(data["InstanceId"])))
		if v, ok := data["InstanceType"].(map[string]any); ok {
			sb.WriteString("<instanceType>")
			sb.WriteString(xmlTag("value", str(v["Value"])))
			sb.WriteString("</instanceType>")
		}
		if v, ok := data["UserData"].(map[string]any); ok {
			sb.WriteString("<userData>")
			sb.WriteString(xmlTag("value", str(v["Value"])))
			sb.WriteString("</userData>")
		}
		if v, ok := data["DisableApiTermination"].(map[string]any); ok {
			sb.WriteString("<disableApiTermination>")
			sb.WriteString(xmlTag("value", str(v["Value"])))
			sb.WriteString("</disableApiTermination>")
		}
		if v, ok := data["SriovNetSupport"].(map[string]any); ok {
			sb.WriteString("<sriovNetSupport>")
			sb.WriteString(xmlTag("value", str(v["Value"])))
			sb.WriteString("</sriovNetSupport>")
		}
	case "DescribeInstanceStatus":
		sb.WriteString("<instanceStatusSet>")
		if items, ok := data["InstanceStatuses"].([]map[string]any); ok {
			for _, s := range items {
				sb.WriteString("<item>")
				sb.WriteString(xmlTag("instanceId", str(s["InstanceId"])))
				sb.WriteString(xmlTag("availabilityZone", str(s["AvailabilityZone"])))
				if state, ok := s["InstanceState"].(map[string]any); ok {
					sb.WriteString("<instanceState>")
					sb.WriteString(xmlTag("code", str(state["Code"])))
					sb.WriteString(xmlTag("name", str(state["Name"])))
					sb.WriteString("</instanceState>")
				}
				if is, ok := s["InstanceStatus"].(map[string]any); ok {
					sb.WriteString("<instanceStatus>")
					sb.WriteString(xmlTag("status", str(is["Status"])))
					sb.WriteString("<details/>")
					sb.WriteString("</instanceStatus>")
				}
				if ss, ok := s["SystemStatus"].(map[string]any); ok {
					sb.WriteString("<systemStatus>")
					sb.WriteString(xmlTag("status", str(ss["Status"])))
					sb.WriteString("<details/>")
					sb.WriteString("</systemStatus>")
				}
				sb.WriteString("<eventsSet/>")
				sb.WriteString("</item>")
			}
		}
		sb.WriteString("</instanceStatusSet>")
	case "DeleteVpcEndpoints":
		sb.WriteString(encodeUnsuccessfulItems(data["Unsuccessful"]))
	case "CreateVpcEndpoint":
		if ep, ok := data["VpcEndpoint"].(map[string]any); ok {
			sb.WriteString(encodeVpcEndpoint(ep, "vpcEndpoint"))
		}
		if token := str(data["ClientToken"]); token != "" {
			sb.WriteString(xmlTag("clientToken", token))
		}
	case "DescribeVpcEndpoints":
		sb.WriteString("<vpcEndpointSet>")
		for _, ep := range mapSlice(data["VpcEndpoints"]) {
			sb.WriteString(encodeVpcEndpoint(ep, "item"))
		}
		sb.WriteString("</vpcEndpointSet>")
		if token := str(data["NextToken"]); token != "" {
			sb.WriteString(xmlTag("nextToken", token))
		}
	case "DescribeVpcEndpointServices":
		sb.WriteString(encodeStringItemSet("serviceNameSet", data["ServiceNames"]))
		sb.WriteString("<serviceDetailSet>")
		for _, detail := range mapSlice(data["ServiceDetails"]) {
			sb.WriteString(encodeVpcEndpointServiceDetail(detail))
		}
		sb.WriteString("</serviceDetailSet>")
		if token := str(data["NextToken"]); token != "" {
			sb.WriteString(xmlTag("nextToken", token))
		}
	case "ModifyVpcEndpoint":
		sb.WriteString("<return>true</return>")
	case "DescribePrefixLists":
		sb.WriteString("<prefixListSet>")
		for _, pl := range mapSlice(data["PrefixLists"]) {
			sb.WriteString("<item>")
			sb.WriteString(xmlTag("prefixListId", str(pl["PrefixListId"])))
			sb.WriteString(xmlTag("prefixListName", str(pl["PrefixListName"])))
			sb.WriteString(encodeStringItemSet("cidrSet", pl["Cidrs"]))
			sb.WriteString("</item>")
		}
		sb.WriteString("</prefixListSet>")
		if token := str(data["NextToken"]); token != "" {
			sb.WriteString(xmlTag("nextToken", token))
		}
	case "GetEbsDefaultKmsKeyId", "ModifyEbsDefaultKmsKeyId", "ResetEbsDefaultKmsKeyId":
		sb.WriteString(xmlTag("kmsKeyId", str(data["KmsKeyId"])))
	case "GetEbsEncryptionByDefault", "EnableEbsEncryptionByDefault", "DisableEbsEncryptionByDefault":
		sb.WriteString(xmlTag("ebsEncryptionByDefault", boolStr(data["EbsEncryptionByDefault"])))
	case "DeleteNetworkInterface":
		sb.WriteString("<return>true</return>")
	default:
		sb.WriteString("<return>true</return>")
	}
	return sb.String()
}

func encodeInstance(inst map[string]any) string {
	var sb strings.Builder
	sb.WriteString(xmlTag("instanceId", str(inst["InstanceId"])))
	sb.WriteString(xmlTag("imageId", str(inst["ImageId"])))
	sb.WriteString(xmlTag("instanceType", str(inst["InstanceType"])))
	sb.WriteString(xmlTag("keyName", str(inst["KeyName"])))
	sb.WriteString(xmlTag("privateDnsName", str(inst["PrivateDnsName"])))
	sb.WriteString(xmlTag("privateIpAddress", str(inst["PrivateIpAddress"])))
	sb.WriteString(xmlTag("subnetId", str(inst["SubnetId"])))
	sb.WriteString(xmlTag("vpcId", str(inst["VpcId"])))
	sb.WriteString("<instanceState>")
	if s, ok := inst["State"].(map[string]any); ok {
		sb.WriteString(xmlTag("code", str(s["Code"])))
		sb.WriteString(xmlTag("name", str(s["Name"])))
	}
	sb.WriteString("</instanceState>")
	sb.WriteString(xmlTag("launchTime", str(inst["LaunchTime"])))
	if iap, ok := inst["IamInstanceProfile"].(map[string]any); ok {
		sb.WriteString("<iamInstanceProfile>")
		sb.WriteString(xmlTag("arn", str(iap["Arn"])))
		sb.WriteString(xmlTag("id", str(iap["Id"])))
		sb.WriteString("</iamInstanceProfile>")
	}
	if sgs, ok := inst["SecurityGroups"].([]map[string]any); ok && len(sgs) > 0 {
		sb.WriteString("<groupSet>")
		for _, sg := range sgs {
			sb.WriteString("<item>")
			sb.WriteString(xmlTag("groupId", str(sg["GroupId"])))
			sb.WriteString(xmlTag("groupName", str(sg["GroupName"])))
			sb.WriteString("</item>")
		}
		sb.WriteString("</groupSet>")
	} else {
		sb.WriteString("<groupSet/>")
	}
	if tags, ok := inst["Tags"].([]map[string]any); ok && len(tags) > 0 {
		sb.WriteString("<tagSet>")
		for _, tag := range tags {
			sb.WriteString("<item>")
			sb.WriteString(xmlTag("key", str(tag["Key"])))
			sb.WriteString(xmlTag("value", str(tag["Value"])))
			sb.WriteString("</item>")
		}
		sb.WriteString("</tagSet>")
	} else {
		sb.WriteString("<tagSet/>")
	}
	return sb.String()
}

func encodeTagSet(v any) string {
	tags, ok := v.(map[string]string)
	if !ok || len(tags) == 0 {
		return ""
	}
	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var sb strings.Builder
	sb.WriteString("<tagSet>")
	for _, k := range keys {
		sb.WriteString("<item>")
		sb.WriteString(xmlTag("key", k))
		sb.WriteString(xmlTag("value", tags[k]))
		sb.WriteString("</item>")
	}
	sb.WriteString("</tagSet>")
	return sb.String()
}

func encodeVpc(vpc map[string]any) string {
	var sb strings.Builder
	sb.WriteString(xmlTag("vpcId", str(vpc["VpcId"])))
	sb.WriteString(xmlTag("state", str(vpc["State"])))
	sb.WriteString(xmlTag("cidrBlock", str(vpc["CidrBlock"])))
	sb.WriteString(xmlTag("isDefault", str(vpc["IsDefault"])))
	sb.WriteString(xmlTag("ownerId", str(vpc["OwnerId"])))
	sb.WriteString(xmlTag("instanceTenancy", str(vpc["InstanceTenancy"])))
	sb.WriteString(encodeTagSet(vpc["Tags"]))
	return sb.String()
}

func encodeSubnet(sn map[string]any) string {
	var sb strings.Builder
	sb.WriteString(xmlTag("subnetId", str(sn["SubnetId"])))
	sb.WriteString(xmlTag("state", str(sn["State"])))
	sb.WriteString(xmlTag("vpcId", str(sn["VpcId"])))
	if owner := str(sn["OwnerId"]); owner != "" {
		sb.WriteString(xmlTag("ownerId", owner))
	}
	sb.WriteString(xmlTag("cidrBlock", str(sn["CidrBlock"])))
	sb.WriteString(xmlTag("availableIpAddressCount", str(sn["AvailableIpAddressCount"])))
	sb.WriteString(xmlTag("availabilityZone", str(sn["AvailabilityZone"])))
	sb.WriteString(xmlTag("defaultForAz", str(sn["DefaultForAz"])))
	sb.WriteString(xmlTag("mapPublicIpOnLaunch", str(sn["MapPublicIpOnLaunch"])))
	sb.WriteString(encodeTagSet(sn["Tags"]))
	return sb.String()
}

func encodeRouteTable(rt map[string]any) string {
	var sb strings.Builder
	sb.WriteString(xmlTag("routeTableId", str(rt["RouteTableId"])))
	sb.WriteString(xmlTag("vpcId", str(rt["VpcId"])))
	sb.WriteString(xmlTag("ownerId", str(rt["OwnerId"])))
	sb.WriteString("<routeSet>")
	if routes, ok := rt["Routes"].([]map[string]any); ok {
		for _, r := range routes {
			sb.WriteString("<item>")
			sb.WriteString(xmlTag("destinationCidrBlock", str(r["DestinationCidrBlock"])))
			sb.WriteString(xmlTag("gatewayId", str(r["GatewayId"])))
			sb.WriteString(xmlTag("state", str(r["State"])))
			sb.WriteString("</item>")
		}
	}
	sb.WriteString("</routeSet>")
	sb.WriteString("<associationSet/>")
	sb.WriteString(encodeTagSet(rt["Tags"]))
	return sb.String()
}

func encodeNatGateway(ngw map[string]any) string {
	var sb strings.Builder
	sb.WriteString(xmlTag("natGatewayId", str(ngw["NatGatewayId"])))
	sb.WriteString(xmlTag("vpcId", str(ngw["VpcId"])))
	sb.WriteString(xmlTag("subnetId", str(ngw["SubnetId"])))
	sb.WriteString(xmlTag("state", str(ngw["State"])))
	sb.WriteString(xmlTag("createTime", str(ngw["CreateTime"])))
	return sb.String()
}

// encodeSGIPPermissions serialises a slice of SG rules as <ipPermissions> or
// <ipPermissionsEgress> XML items.
// mapSlice normalises the []map[string]any / []any shapes a value takes after
// a JSON store round-trip.
func mapSlice(v any) []map[string]any {
	switch items := v.(type) {
	case []map[string]any:
		return items
	case []any:
		out := make([]map[string]any, 0, len(items))
		for _, item := range items {
			if m, ok := item.(map[string]any); ok {
				out = append(out, m)
			}
		}
		return out
	}
	return nil
}

func encodeSGIPPermissions(label string, v any) string {
	rules := mapSlice(v)
	if len(rules) == 0 {
		return "<" + label + "/>"
	}
	var sb strings.Builder
	sb.WriteString("<" + label + ">")
	for _, r := range rules {
		sb.WriteString("<item>")
		sb.WriteString(xmlTag("ipProtocol", str(r["IpProtocol"])))
		if from := str(r["FromPort"]); from != "" {
			sb.WriteString(xmlTag("fromPort", from))
		}
		if to := str(r["ToPort"]); to != "" {
			sb.WriteString(xmlTag("toPort", to))
		}
		if ranges := mapSlice(r["IpRanges"]); len(ranges) > 0 {
			sb.WriteString("<ipRanges>")
			for _, rng := range ranges {
				sb.WriteString("<item>")
				sb.WriteString(xmlTag("cidrIp", str(rng["CidrIp"])))
				if desc := str(rng["Description"]); desc != "" {
					sb.WriteString(xmlTag("description", desc))
				}
				sb.WriteString("</item>")
			}
			sb.WriteString("</ipRanges>")
		} else {
			sb.WriteString("<ipRanges/>")
		}
		if ranges := mapSlice(r["Ipv6Ranges"]); len(ranges) > 0 {
			sb.WriteString("<ipv6Ranges>")
			for _, rng := range ranges {
				sb.WriteString("<item>")
				sb.WriteString(xmlTag("cidrIpv6", str(rng["CidrIpv6"])))
				if desc := str(rng["Description"]); desc != "" {
					sb.WriteString(xmlTag("description", desc))
				}
				sb.WriteString("</item>")
			}
			sb.WriteString("</ipv6Ranges>")
		} else {
			sb.WriteString("<ipv6Ranges/>")
		}
		if prefixes := mapSlice(r["PrefixListIds"]); len(prefixes) > 0 {
			sb.WriteString("<prefixListIds>")
			for _, pl := range prefixes {
				sb.WriteString("<item>")
				sb.WriteString(xmlTag("prefixListId", str(pl["PrefixListId"])))
				if desc := str(pl["Description"]); desc != "" {
					sb.WriteString(xmlTag("description", desc))
				}
				sb.WriteString("</item>")
			}
			sb.WriteString("</prefixListIds>")
		} else {
			sb.WriteString("<prefixListIds/>")
		}
		if pairs := mapSlice(r["UserIdGroupPairs"]); len(pairs) > 0 {
			sb.WriteString("<groups>")
			for _, pair := range pairs {
				sb.WriteString("<item>")
				sb.WriteString(xmlTag("userId", str(pair["UserId"])))
				sb.WriteString(xmlTag("groupId", str(pair["GroupId"])))
				if vpc := str(pair["VpcId"]); vpc != "" {
					sb.WriteString(xmlTag("vpcId", vpc))
				}
				if peering := str(pair["PeeringStatus"]); peering != "" {
					sb.WriteString(xmlTag("peeringStatus", peering))
				}
				if pcx := str(pair["VpcPeeringConnectionId"]); pcx != "" {
					sb.WriteString(xmlTag("vpcPeeringConnectionId", pcx))
				}
				if desc := str(pair["Description"]); desc != "" {
					sb.WriteString(xmlTag("description", desc))
				}
				sb.WriteString("</item>")
			}
			sb.WriteString("</groups>")
		} else {
			sb.WriteString("<groups/>")
		}
		sb.WriteString("</item>")
	}
	sb.WriteString("</" + label + ">")
	return sb.String()
}

// encodeSGRuleSet serialises the SecurityGroupRule list returned by
// AuthorizeSecurityGroup* and DescribeSecurityGroupRules.
func encodeSGRuleSet(label string, v any) string {
	rules := mapSlice(v)
	if len(rules) == 0 {
		return "<" + label + "/>"
	}
	var sb strings.Builder
	sb.WriteString("<" + label + ">")
	for _, r := range rules {
		sb.WriteString("<item>")
		sb.WriteString(xmlTag("securityGroupRuleId", str(r["SecurityGroupRuleId"])))
		sb.WriteString(xmlTag("groupId", str(r["GroupId"])))
		if owner := str(r["GroupOwnerId"]); owner != "" {
			sb.WriteString(xmlTag("groupOwnerId", owner))
		}
		sb.WriteString(xmlTag("isEgress", boolStr(r["IsEgress"])))
		sb.WriteString(xmlTag("ipProtocol", str(r["IpProtocol"])))
		if from := str(r["FromPort"]); from != "" {
			sb.WriteString(xmlTag("fromPort", from))
		}
		if to := str(r["ToPort"]); to != "" {
			sb.WriteString(xmlTag("toPort", to))
		}
		if cidr := str(r["CidrIpv4"]); cidr != "" {
			sb.WriteString(xmlTag("cidrIpv4", cidr))
		}
		if cidr := str(r["CidrIpv6"]); cidr != "" {
			sb.WriteString(xmlTag("cidrIpv6", cidr))
		}
		if pl := str(r["PrefixListId"]); pl != "" {
			sb.WriteString(xmlTag("prefixListId", pl))
		}
		if info, ok := r["ReferencedGroupInfo"].(map[string]any); ok {
			sb.WriteString("<referencedGroupInfo>")
			if gid := str(info["GroupId"]); gid != "" {
				sb.WriteString(xmlTag("groupId", gid))
			}
			if uid := str(info["UserId"]); uid != "" {
				sb.WriteString(xmlTag("userId", uid))
			}
			if vpc := str(info["VpcId"]); vpc != "" {
				sb.WriteString(xmlTag("vpcId", vpc))
			}
			if peering := str(info["PeeringStatus"]); peering != "" {
				sb.WriteString(xmlTag("peeringStatus", peering))
			}
			if pcx := str(info["VpcPeeringConnectionId"]); pcx != "" {
				sb.WriteString(xmlTag("vpcPeeringConnectionId", pcx))
			}
			sb.WriteString("</referencedGroupInfo>")
		}
		if desc := str(r["Description"]); desc != "" {
			sb.WriteString(xmlTag("description", desc))
		}
		if arn := str(r["SecurityGroupRuleArn"]); arn != "" {
			sb.WriteString(xmlTag("securityGroupRuleArn", arn))
		}
		sb.WriteString(encodeTagSet(r["Tags"]))
		sb.WriteString("</item>")
	}
	sb.WriteString("</" + label + ">")
	return sb.String()
}

func boolStr(v any) string {
	switch b := v.(type) {
	case bool:
		if b {
			return "true"
		}
		return "false"
	case string:
		return b
	}
	return "false"
}

func stringSlice(v any) []string {
	switch items := v.(type) {
	case []string:
		return items
	case []any:
		out := make([]string, 0, len(items))
		for _, item := range items {
			out = append(out, str(item))
		}
		return out
	}
	return nil
}

func encodeStringItemSet(label string, v any) string {
	items := stringSlice(v)
	if len(items) == 0 {
		return "<" + label + "/>"
	}
	var sb strings.Builder
	sb.WriteString("<" + label + ">")
	for _, item := range items {
		sb.WriteString(xmlTag("item", item))
	}
	sb.WriteString("</" + label + ">")
	return sb.String()
}

func encodeUnsuccessfulItems(v any) string {
	items := mapSlice(v)
	if len(items) == 0 {
		return "<unsuccessful/>"
	}
	var sb strings.Builder
	sb.WriteString("<unsuccessful>")
	for _, item := range items {
		sb.WriteString("<item>")
		sb.WriteString(xmlTag("resourceId", str(item["ResourceId"])))
		if e, ok := item["Error"].(map[string]any); ok {
			sb.WriteString("<error>")
			sb.WriteString(xmlTag("code", str(e["Code"])))
			sb.WriteString(xmlTag("message", str(e["Message"])))
			sb.WriteString("</error>")
		}
		sb.WriteString("</item>")
	}
	sb.WriteString("</unsuccessful>")
	return sb.String()
}

func encodeVpcEndpoint(ep map[string]any, wrapper string) string {
	var sb strings.Builder
	sb.WriteString("<" + wrapper + ">")
	sb.WriteString(xmlTag("vpcEndpointId", str(ep["VpcEndpointId"])))
	sb.WriteString(xmlTag("vpcId", str(ep["VpcId"])))
	sb.WriteString(xmlTag("serviceName", str(ep["ServiceName"])))
	sb.WriteString(xmlTag("vpcEndpointType", str(ep["VpcEndpointType"])))
	sb.WriteString(xmlTag("state", str(ep["State"])))
	sb.WriteString(xmlTag("ownerId", str(ep["OwnerId"])))
	sb.WriteString(xmlTag("requesterManaged", boolStr(ep["RequesterManaged"])))
	if created := str(ep["CreationTimestamp"]); created != "" {
		sb.WriteString(xmlTag("creationTimestamp", created))
	}
	if policy := str(ep["PolicyDocument"]); policy != "" {
		sb.WriteString(xmlTag("policyDocument", policy))
	}
	sb.WriteString(xmlTag("privateDnsEnabled", boolStr(ep["PrivateDnsEnabled"])))
	if ipType := str(ep["IpAddressType"]); ipType != "" {
		sb.WriteString(xmlTag("ipAddressType", ipType))
	}
	if opts, ok := ep["DnsOptions"].(map[string]any); ok {
		sb.WriteString("<dnsOptions>")
		if v := str(opts["DnsRecordIpType"]); v != "" {
			sb.WriteString(xmlTag("dnsRecordIpType", v))
		}
		if _, ok := opts["PrivateDnsOnlyForInboundResolverEndpoint"]; ok {
			sb.WriteString(xmlTag("privateDnsOnlyForInboundResolverEndpoint", boolStr(opts["PrivateDnsOnlyForInboundResolverEndpoint"])))
		}
		sb.WriteString("</dnsOptions>")
	}
	if groups := mapSlice(ep["Groups"]); len(groups) > 0 {
		sb.WriteString("<groupSet>")
		for _, group := range groups {
			sb.WriteString("<item>")
			sb.WriteString(xmlTag("groupId", str(group["GroupId"])))
			if name := str(group["GroupName"]); name != "" {
				sb.WriteString(xmlTag("groupName", name))
			}
			sb.WriteString("</item>")
		}
		sb.WriteString("</groupSet>")
	}
	sb.WriteString(encodeStringItemSet("subnetIdSet", ep["SubnetIds"]))
	sb.WriteString(encodeStringItemSet("routeTableIdSet", ep["RouteTableIds"]))
	sb.WriteString(encodeStringItemSet("networkInterfaceIdSet", ep["NetworkInterfaceIds"]))
	if entries := mapSlice(ep["DnsEntries"]); len(entries) > 0 {
		sb.WriteString("<dnsEntrySet>")
		for _, entry := range entries {
			sb.WriteString("<item>")
			sb.WriteString(xmlTag("dnsName", str(entry["DnsName"])))
			sb.WriteString(xmlTag("hostedZoneId", str(entry["HostedZoneId"])))
			sb.WriteString("</item>")
		}
		sb.WriteString("</dnsEntrySet>")
	}
	sb.WriteString(encodeTagSet(ep["Tags"]))
	sb.WriteString("</" + wrapper + ">")
	return sb.String()
}

func encodeVpcEndpointServiceDetail(detail map[string]any) string {
	var sb strings.Builder
	sb.WriteString("<item>")
	sb.WriteString(xmlTag("serviceName", str(detail["ServiceName"])))
	sb.WriteString(xmlTag("serviceId", str(detail["ServiceId"])))
	sb.WriteString("<serviceType>")
	for _, st := range mapSlice(detail["ServiceType"]) {
		sb.WriteString("<item>")
		sb.WriteString(xmlTag("serviceType", str(st["ServiceType"])))
		sb.WriteString("</item>")
	}
	sb.WriteString("</serviceType>")
	sb.WriteString(encodeStringItemSet("availabilityZoneSet", detail["AvailabilityZones"]))
	if owner := str(detail["Owner"]); owner != "" {
		sb.WriteString(xmlTag("owner", owner))
	}
	sb.WriteString(encodeStringItemSet("baseEndpointDnsNameSet", detail["BaseEndpointDnsNames"]))
	if private := str(detail["PrivateDnsName"]); private != "" {
		sb.WriteString(xmlTag("privateDnsName", private))
	}
	sb.WriteString("<privateDnsNameSet>")
	for _, name := range mapSlice(detail["PrivateDnsNames"]) {
		sb.WriteString("<item>")
		sb.WriteString(xmlTag("privateDnsName", str(name["PrivateDnsName"])))
		sb.WriteString("</item>")
	}
	sb.WriteString("</privateDnsNameSet>")
	sb.WriteString(xmlTag("vpcEndpointPolicySupported", boolStr(detail["VpcEndpointPolicySupported"])))
	sb.WriteString(xmlTag("acceptanceRequired", boolStr(detail["AcceptanceRequired"])))
	sb.WriteString(xmlTag("managesVpcEndpoints", boolStr(detail["ManagesVpcEndpoints"])))
	if payer := str(detail["PayerResponsibility"]); payer != "" {
		sb.WriteString(xmlTag("payerResponsibility", payer))
	}
	if region := str(detail["ServiceRegion"]); region != "" {
		sb.WriteString(xmlTag("serviceRegion", region))
	}
	sb.WriteString(encodeTagSet(detail["Tags"]))
	sb.WriteString("</item>")
	return sb.String()
}
