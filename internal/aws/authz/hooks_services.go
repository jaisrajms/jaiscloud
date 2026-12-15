package authz

import (
	"fmt"
	"net/url"
	"strings"
)

// This file contains the service-specific resource hooks for the services
// outside the core S3/data/control waves (IAM12). Each hook follows the
// embedded request-resource table where it is accurate and corrects
// table-heuristic gaps (ambiguous fill members, generated identifiers, or
// ARNs whose account/region are not present in the request).

func splitARNResource(arn string) (service, region, account, resource string) {
	parsed, err := parseARN(arn)
	if err != nil {
		return "", "", "", ""
	}
	return parsed.service, parsed.region, parsed.account, parsed.resource
}

type parsedARN struct {
	partition, service, region, account, resource string
}

func parseARN(raw string) (parsedARN, error) {
	if !strings.HasPrefix(raw, "arn:") {
		return parsedARN{}, fmt.Errorf("not an arn")
	}
	parts := strings.SplitN(raw, ":", 6)
	if len(parts) != 6 {
		return parsedARN{}, fmt.Errorf("invalid arn")
	}
	return parsedARN{parts[1], parts[2], parts[3], parts[4], parts[5]}, nil
}

func requestTriple(ctx ResourceContext) (part, region, account string) {
	part = "aws"
	if ctx.Request != nil {
		part = ctx.Request.partition()
		region = ctx.Request.region()
		account = ctx.Request.account()
	}
	return part, region, account
}

func addARN(out *[]ResolvedResource, arn, typ, ns string) {
	arn = strings.TrimSpace(arn)
	if arn == "" {
		return
	}
	*out = append(*out, res(arn, typ, ns))
}

func rawListParam(m *Members, keys ...string) []string {
	var out []string
	if m == nil {
		return out
	}
	params := m.RawParams()
	for _, key := range keys {
		if params != nil {
			for k, v := range params {
				if !strings.EqualFold(k, key) {
					continue
				}
				switch x := v.(type) {
				case string:
					if x != "" {
						out = append(out, x)
					}
				case []string:
					for _, s := range x {
						if s != "" {
							out = append(out, s)
						}
					}
				case []any:
					for _, item := range x {
						switch s := item.(type) {
						case string:
							if s != "" {
								out = append(out, s)
							}
						case map[string]any:
							for mk, mv := range s {
								if strings.EqualFold(mk, "value") || strings.EqualFold(mk, "name") || strings.EqualFold(mk, "id") || strings.EqualFold(mk, "arn") {
									if str, ok := mv.(string); ok && str != "" {
										out = append(out, str)
									}
								}
							}
						}
					}
				}
			}
		}
		// Query-protocol indexed members: Key.N, Key.member.N, Key.N.Field.
		lower := strings.ToLower(key)
		for pk, v := range params {
			lpk := strings.ToLower(pk)
			if lpk == lower || strings.HasPrefix(lpk, lower+".") {
				switch s := v.(type) {
				case string:
					if s != "" {
						out = append(out, s)
					}
				case []string:
					for _, item := range s {
						if item != "" {
							out = append(out, item)
						}
					}
				}
			}
		}
	}
	return dedupeStrings(out)
}

func anyMemberPresent(ctx ResourceContext, paths ...string) bool {
	for _, p := range paths {
		if len(ctx.Members.ValuesAny(p)) > 0 {
			return true
		}
	}
	return false
}

func arnOrBuild(v, part, svc, region, account, format string) string {
	v = strings.TrimSpace(v)
	if v == "" {
		return ""
	}
	if isARN(v) {
		return v
	}
	return fmt.Sprintf("arn:%s:%s:%s:%s:%s", part, svc, region, account, fmt.Sprintf(format, v))
}

// ─── EC2 ──────────────────────────────────────────────────────────────────────

func ec2TypeForID(id string) string {
	switch {
	case strings.HasPrefix(id, "i-"):
		return "instance"
	case strings.HasPrefix(id, "vpc-"):
		return "vpc"
	case strings.HasPrefix(id, "subnet-"):
		return "subnet"
	case strings.HasPrefix(id, "sg-"):
		return "security-group"
	case strings.HasPrefix(id, "sgr-"):
		return "security-group-rule"
	case strings.HasPrefix(id, "vpce-"):
		return "vpc-endpoint"
	case strings.HasPrefix(id, "igw-"):
		return "internet-gateway"
	case strings.HasPrefix(id, "rtb-"):
		return "route-table"
	case strings.HasPrefix(id, "nat-"):
		return "natgateway"
	case strings.HasPrefix(id, "vol-"):
		return "volume"
	case strings.HasPrefix(id, "snap-"):
		return "snapshot"
	case strings.HasPrefix(id, "eni-"):
		return "network-interface"
	case strings.HasPrefix(id, "ami-"):
		return "image"
	case strings.HasPrefix(id, "eipalloc-"), strings.HasPrefix(id, "eip-"):
		return "elastic-ip"
	case strings.HasPrefix(id, "pcx-"):
		return "vpc-peering-connection"
	case strings.HasPrefix(id, "vgw-"):
		return "vpn-gateway"
	case strings.HasPrefix(id, "cgw-"):
		return "customer-gateway"
	case strings.HasPrefix(id, "acl-"):
		return "network-acl"
	case strings.HasPrefix(id, "tgw-attach-"):
		return "transit-gateway-attachment"
	case strings.HasPrefix(id, "tgw-rtb-"):
		return "transit-gateway-route-table"
	case strings.HasPrefix(id, "tgw-"):
		return "transit-gateway"
	case strings.HasPrefix(id, "lt-"):
		return "launch-template"
	case strings.HasPrefix(id, "fl-"):
		return "vpc-flow-log"
	}
	return ""
}

func ec2ARNForResource(part, region, account, id string) (string, string) {
	if isARN(id) {
		parsed, err := parseARN(id)
		if err != nil {
			return "", ""
		}
		typ := parsed.resource
		if i := strings.IndexAny(typ, "/:"); i >= 0 {
			typ = typ[:i]
		}
		return id, typ
	}
	typ := ec2TypeForID(id)
	if typ == "" {
		return "", ""
	}
	switch typ {
	case "snapshot":
		return fmt.Sprintf("arn:%s:ec2:%s::snapshot/%s", part, region, id), typ
	case "image":
		return fmt.Sprintf("arn:%s:ec2:%s::image/%s", part, region, id), typ
	default:
		return fmt.Sprintf("arn:%s:ec2:%s:%s:%s/%s", part, region, account, typ, id), typ
	}
}

func hookEC2(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	var out []ResolvedResource
	add := func(arn, typ string) { addARN(&out, arn, typ, "ec2") }

	switch ctx.Operation {
	case "CreateTags", "DeleteTags":
		ids := rawListParam(ctx.Members, "ResourceId")
		for _, id := range ids {
			if arn, typ := ec2ARNForResource(part, region, account, id); arn != "" {
				add(arn, typ)
			}
		}
		if len(out) > 0 {
			return dedupeResources(out), true
		}
		return nil, false
	case "CreateSecurityGroup":
		add(fmt.Sprintf("arn:%s:ec2:%s:%s:security-group/*", part, region, account), "security-group")
		for _, v := range memberValues(ctx, "VpcId") {
			if arn, typ := ec2ARNForResource(part, region, account, v); arn != "" {
				add(arn, typ)
			} else if v != "" {
				add(fmt.Sprintf("arn:%s:ec2:%s:%s:vpc/%s", part, region, account, v), "vpc")
			}
		}
		return dedupeResources(out), true
	case "CreateVpc":
		add(fmt.Sprintf("arn:%s:ec2:%s:%s:vpc/*", part, region, account), "vpc")
		for _, v := range memberValues(ctx, "Ipv4IpamPoolId") {
			if v != "" {
				add(fmt.Sprintf("arn:%s:ec2::%s:ipam-pool/%s", part, account, v), "ipam-pool")
			}
		}
		for _, v := range memberValues(ctx, "Ipv6Pool") {
			if v != "" {
				add(fmt.Sprintf("arn:%s:ec2:%s:%s:ipv6pool-ec2/%s", part, region, account, v), "ipv6pool-ec2")
			}
		}
		return dedupeResources(out), true
	case "CreateSubnet":
		add(fmt.Sprintf("arn:%s:ec2:%s:%s:subnet/*", part, region, account), "subnet")
		for _, v := range memberValues(ctx, "VpcId") {
			if v != "" {
				add(fmt.Sprintf("arn:%s:ec2:%s:%s:vpc/%s", part, region, account, v), "vpc")
			}
		}
		for _, v := range memberValues(ctx, "Ipv4IpamPoolId", "Ipv6IpamPoolId") {
			if v != "" {
				add(fmt.Sprintf("arn:%s:ec2::%s:ipam-pool/%s", part, account, v), "ipam-pool")
			}
		}
		return dedupeResources(out), true
	case "CreateInternetGateway":
		add(fmt.Sprintf("arn:%s:ec2:%s:%s:internet-gateway/*", part, region, account), "internet-gateway")
		return dedupeResources(out), true
	case "CreateRouteTable":
		add(fmt.Sprintf("arn:%s:ec2:%s:%s:route-table/*", part, region, account), "route-table")
		for _, v := range memberValues(ctx, "VpcId") {
			if v != "" {
				add(fmt.Sprintf("arn:%s:ec2:%s:%s:vpc/%s", part, region, account, v), "vpc")
			}
		}
		return dedupeResources(out), true
	case "CreateKeyPair", "ImportKeyPair":
		name := memberValue(ctx, "KeyName", "KeyPairName")
		if name != "" {
			add(fmt.Sprintf("arn:%s:ec2:%s:%s:key-pair/%s", part, region, account, name), "key-pair")
			return dedupeResources(out), true
		}
		add(fmt.Sprintf("arn:%s:ec2:%s:%s:key-pair/*", part, region, account), "key-pair")
		return dedupeResources(out), true
	case "DeleteKeyPair":
		name := memberValue(ctx, "KeyName", "KeyPairName")
		if isARN(name) {
			add(name, "key-pair")
		} else if name != "" {
			add(fmt.Sprintf("arn:%s:ec2:%s:%s:key-pair/%s", part, region, account, name), "key-pair")
		}
		return dedupeResources(out), len(out) > 0
	case "CreateNatGateway":
		add(fmt.Sprintf("arn:%s:ec2:%s:%s:natgateway/*", part, region, account), "natgateway")
		for _, v := range memberValues(ctx, "SubnetId") {
			if v != "" {
				add(fmt.Sprintf("arn:%s:ec2:%s:%s:subnet/%s", part, region, account, v), "subnet")
			}
		}
		for _, v := range memberValues(ctx, "AllocationId") {
			if v != "" {
				add(fmt.Sprintf("arn:%s:ec2:%s:%s:elastic-ip/%s", part, region, account, v), "elastic-ip")
			}
		}
		for _, v := range memberValues(ctx, "VpcId") {
			if v != "" {
				add(fmt.Sprintf("arn:%s:ec2:%s:%s:vpc/%s", part, region, account, v), "vpc")
			}
		}
		return dedupeResources(out), true
	case "CreateVpcEndpoint":
		add(fmt.Sprintf("arn:%s:ec2:%s:%s:vpc-endpoint/*", part, region, account), "vpc-endpoint")
		for _, v := range memberValues(ctx, "VpcId") {
			if v != "" {
				add(fmt.Sprintf("arn:%s:ec2:%s:%s:vpc/%s", part, region, account, v), "vpc")
			}
		}
		for _, v := range rawListParam(ctx.Members, "RouteTableIds", "RouteTableId") {
			if v != "" {
				add(fmt.Sprintf("arn:%s:ec2:%s:%s:route-table/%s", part, region, account, v), "route-table")
			}
		}
		for _, v := range rawListParam(ctx.Members, "SubnetIds", "SubnetId") {
			if v != "" {
				add(fmt.Sprintf("arn:%s:ec2:%s:%s:subnet/%s", part, region, account, v), "subnet")
			}
		}
		for _, v := range rawListParam(ctx.Members, "SecurityGroupIds", "SecurityGroupId") {
			if v != "" {
				add(fmt.Sprintf("arn:%s:ec2:%s:%s:security-group/%s", part, region, account, v), "security-group")
			}
		}
		return dedupeResources(out), true
	case "ModifyVpcEndpoint":
		for _, v := range rawListParam(ctx.Members, "VpcEndpointId") {
			if v != "" {
				add(fmt.Sprintf("arn:%s:ec2:%s:%s:vpc-endpoint/%s", part, region, account, v), "vpc-endpoint")
			}
		}
		for _, v := range rawListParam(ctx.Members, "AddRouteTableIds", "RemoveRouteTableIds", "RouteTableIds") {
			if v != "" {
				add(fmt.Sprintf("arn:%s:ec2:%s:%s:route-table/%s", part, region, account, v), "route-table")
			}
		}
		for _, v := range rawListParam(ctx.Members, "AddSubnetIds", "RemoveSubnetIds", "SubnetIds") {
			if v != "" {
				add(fmt.Sprintf("arn:%s:ec2:%s:%s:subnet/%s", part, region, account, v), "subnet")
			}
		}
		for _, v := range rawListParam(ctx.Members, "AddSecurityGroupIds", "RemoveSecurityGroupIds", "SecurityGroupIds") {
			if v != "" {
				add(fmt.Sprintf("arn:%s:ec2:%s:%s:security-group/%s", part, region, account, v), "security-group")
			}
		}
		if len(out) > 0 {
			return dedupeResources(out), true
		}
	case "DeleteVpcEndpoints":
		for _, v := range rawListParam(ctx.Members, "VpcEndpointId", "VpcEndpointIds") {
			if v != "" {
				add(fmt.Sprintf("arn:%s:ec2:%s:%s:vpc-endpoint/%s", part, region, account, v), "vpc-endpoint")
			}
		}
		return dedupeResources(out), len(out) > 0
	case "RunInstances":
		add(fmt.Sprintf("arn:%s:ec2:%s:%s:instance/*", part, region, account), "instance")
		if v := memberValue(ctx, "ImageId"); v != "" {
			if isARN(v) {
				add(v, "image")
			} else {
				add(fmt.Sprintf("arn:%s:ec2:%s::image/%s", part, region, v), "image")
			}
		}
		if v := memberValue(ctx, "KeyName"); v != "" {
			add(fmt.Sprintf("arn:%s:ec2:%s:%s:key-pair/%s", part, region, account, v), "key-pair")
		}
		if v := memberValue(ctx, "SubnetId"); v != "" {
			add(fmt.Sprintf("arn:%s:ec2:%s:%s:subnet/%s", part, region, account, v), "subnet")
		}
		for _, v := range rawListParam(ctx.Members, "SecurityGroupId", "SecurityGroupIds") {
			if v != "" {
				add(fmt.Sprintf("arn:%s:ec2:%s:%s:security-group/%s", part, region, account, v), "security-group")
			}
		}
		ltID := memberValue(ctx, "LaunchTemplate.LaunchTemplateId", "LaunchTemplateId")
		ltName := memberValue(ctx, "LaunchTemplate.LaunchTemplateName", "LaunchTemplateName")
		if ltID != "" {
			if isARN(ltID) {
				add(ltID, "launch-template")
			} else {
				add(fmt.Sprintf("arn:%s:ec2:%s:%s:launch-template/%s", part, region, account, ltID), "launch-template")
			}
		} else if ltName != "" {
			add(fmt.Sprintf("arn:%s:ec2:%s:%s:launch-template/%s", part, region, account, ltName), "launch-template")
		}
		if v := memberValue(ctx, "Placement.GroupName"); v != "" {
			add(fmt.Sprintf("arn:%s:ec2:%s:%s:placement-group/%s", part, region, account, v), "placement-group")
		}
		if v := memberValue(ctx, "CapacityReservationSpecification.CapacityReservationTarget.CapacityReservationId"); v != "" {
			add(fmt.Sprintf("arn:%s:ec2:%s:%s:capacity-reservation/%s", part, region, account, v), "capacity-reservation")
		}
		for _, v := range rawListParam(ctx.Members, "NetworkInterfaces") {
			if isARN(v) {
				add(v, "network-interface")
			} else if v != "" {
				add(fmt.Sprintf("arn:%s:ec2:%s:%s:network-interface/%s", part, region, account, v), "network-interface")
			}
		}
		for _, v := range memberValues(ctx, "NetworkInterfaces[].NetworkInterfaceId") {
			if v != "" {
				add(fmt.Sprintf("arn:%s:ec2:%s:%s:network-interface/%s", part, region, account, v), "network-interface")
			}
		}
		for _, v := range memberValues(ctx, "LicenseSpecifications[].LicenseConfigurationArn") {
			if isARN(v) {
				add(v, "license-configuration")
			}
		}
		for _, v := range memberValues(ctx, "BlockDeviceMappings[].Ebs.SnapshotId") {
			if v != "" {
				add(fmt.Sprintf("arn:%s:ec2:%s::snapshot/%s", part, region, v), "snapshot")
			}
		}
		for _, v := range memberValues(ctx, "BlockDeviceMappings[].Ebs.VolumeId") {
			if v != "" {
				add(fmt.Sprintf("arn:%s:ec2:%s:%s:volume/%s", part, region, account, v), "volume")
			}
		}
		return dedupeResources(out), true
	case "AuthorizeSecurityGroupIngress", "AuthorizeSecurityGroupEgress",
		"RevokeSecurityGroupIngress", "RevokeSecurityGroupEgress",
		"UpdateSecurityGroupRuleDescriptionsIngress", "UpdateSecurityGroupRuleDescriptionsEgress":
		if gid := memberValue(ctx, "GroupId"); gid != "" {
			if isARN(gid) {
				add(gid, "security-group")
			} else {
				add(fmt.Sprintf("arn:%s:ec2:%s:%s:security-group/%s", part, region, account, gid), "security-group")
			}
		} else if gname := memberValue(ctx, "GroupName"); gname != "" {
			// EC2 can identify a security group by name in the default VPC;
			// without a provider lookup the concrete group id is unknown, so
			// authorize the wildcard family rather than fabricating an id.
			add(fmt.Sprintf("arn:%s:ec2:%s:%s:security-group/*", part, region, account), "security-group")
		}
		return dedupeResources(out), len(out) > 0
	case "DeleteSecurityGroup":
		if gid := memberValue(ctx, "GroupId"); gid != "" {
			if isARN(gid) {
				add(gid, "security-group")
			} else {
				add(fmt.Sprintf("arn:%s:ec2:%s:%s:security-group/%s", part, region, account, gid), "security-group")
			}
		} else if memberValue(ctx, "GroupName") != "" {
			add(fmt.Sprintf("arn:%s:ec2:%s:%s:security-group/*", part, region, account), "security-group")
		}
		return dedupeResources(out), len(out) > 0
	case "ModifySecurityGroupRules":
		if gid := memberValue(ctx, "GroupId"); gid != "" {
			add(fmt.Sprintf("arn:%s:ec2:%s:%s:security-group/%s", part, region, account, gid), "security-group")
		}
		for _, v := range memberValues(ctx, "SecurityGroupRules[].SecurityGroupRule.Suffix", "SecurityGroupRules[].SecurityGroupRuleId") {
			if v != "" {
				add(fmt.Sprintf("arn:%s:ec2:%s:%s:security-group-rule/%s", part, region, account, v), "security-group-rule")
			}
		}
		for _, v := range memberValues(ctx, "SecurityGroupRules[].SecurityGroupRule.PrefixListId") {
			if v != "" {
				add(fmt.Sprintf("arn:%s:ec2:%s:%s:prefix-list/%s", part, region, account, v), "prefix-list")
			}
		}
		return dedupeResources(out), len(out) > 0
	}

	// Generic table fills handle the remaining EC2 operations. Explicit ARN
	// members are preserved and unfilled references are dropped rather than
	// fabricated.
	out = append(out, genericResources(ctx)...)
	return dedupeResources(out), true
}

// ─── ECS ──────────────────────────────────────────────────────────────────────

func ecsName(v string) string {
	v = strings.TrimSpace(v)
	if isARN(v) {
		parsed, err := parseARN(v)
		if err == nil {
			res := parsed.resource
			if i := strings.IndexByte(res, '/'); i >= 0 {
				res = res[i+1:]
			}
			if res != "" {
				return res
			}
		}
	}
	return v
}

func ecsClusterName(v string) string {
	v = strings.TrimSpace(v)
	if v == "" {
		return "default"
	}
	return ecsName(v)
}

func ecsTaskDefinitionARN(v, part, region, account string) string {
	v = strings.TrimSpace(v)
	if v == "" {
		return ""
	}
	if isARN(v) {
		return v
	}
	family, rev := v, "*"
	if i := strings.LastIndexByte(v, ':'); i > 0 {
		family, rev = v[:i], v[i+1:]
	}
	return fmt.Sprintf("arn:%s:ecs:%s:%s:task-definition/%s:%s", part, region, account, family, rev)
}

func ecsARNType(arn string) string {
	parsed, err := parseARN(arn)
	if err != nil {
		return ""
	}
	resource := parsed.resource
	typ := resource
	if i := strings.IndexAny(typ, "/:"); i >= 0 {
		typ = typ[:i]
	}
	switch typ {
	case "cluster", "service", "task", "task-definition", "task-set", "capacity-provider", "container-instance", "daemon", "daemon-task-definition", "gateway":
		return typ
	}
	return ""
}

func hookECSSweep(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	var out []ResolvedResource
	add := func(arn, typ string) { addARN(&out, arn, typ, "ecs") }
	mkCluster := func(v string) string {
		v = strings.TrimSpace(v)
		if v == "" {
			return ""
		}
		if isARN(v) {
			if ecsARNType(v) == "cluster" {
				return v
			}
		}
		return fmt.Sprintf("arn:%s:ecs:%s:%s:cluster/%s", part, region, account, ecsName(v))
	}
	mkService := func(cluster, svc string) string {
		svc = strings.TrimSpace(svc)
		if svc == "" {
			return ""
		}
		if isARN(svc) {
			if ecsARNType(svc) == "service" {
				return svc
			}
		}
		svcName := svc
		clusterName := ecsClusterName(cluster)
		if i := strings.LastIndexByte(svcName, '/'); i >= 0 {
			rest := svcName[i+1:]
			prefix := svcName[:i]
			if strings.HasPrefix(prefix, "service/") {
				if j := strings.LastIndexByte(prefix, '/'); j > len("service/")-1 {
					clusterName = prefix[len("service/"):j]
				}
				svcName = rest
			}
		}
		return fmt.Sprintf("arn:%s:ecs:%s:%s:service/%s/%s", part, region, account, clusterName, svcName)
	}

	switch ctx.Operation {
	case "TagResource", "UntagResource", "ListTagsForResource":
		arn := rawParamString(ctx.Members, "resourceArn", "ResourceArn", "resourceARN")
		if isARN(arn) {
			add(arn, ecsARNType(arn))
			return dedupeResources(out), true
		}
		return nil, false
	case "CreateCluster":
		name := memberValue(ctx, "clusterName")
		if name == "" {
			name = "default"
		}
		add(mkCluster(name), "cluster")
		return dedupeResources(out), true
	case "DescribeClusters", "DeleteCluster", "UpdateCluster":
		names := rawListParam(ctx.Members, "clusters", "cluster")
		if len(names) == 0 {
			names = memberValues(ctx, "cluster")
		}
		for _, n := range names {
			if n == "" {
				continue
			}
			add(mkCluster(n), "cluster")
		}
		if len(out) > 0 {
			return dedupeResources(out), true
		}
		return nil, false
	case "ListClusters", "ListTaskDefinitions", "ListServices":
		return nil, true
	case "CreateCapacityProvider":
		name := memberValue(ctx, "name")
		if name != "" {
			add(fmt.Sprintf("arn:%s:ecs:%s:%s:capacity-provider/%s", part, region, account, name), "capacity-provider")
		}
		return dedupeResources(out), len(out) > 0
	case "UpdateCapacityProvider":
		name := memberValue(ctx, "name")
		if name != "" {
			add(fmt.Sprintf("arn:%s:ecs:%s:%s:capacity-provider/%s", part, region, account, ecsName(name)), "capacity-provider")
		}
		return dedupeResources(out), len(out) > 0
	case "DeleteCapacityProvider":
		name := memberValue(ctx, "capacityProvider")
		if name != "" {
			add(fmt.Sprintf("arn:%s:ecs:%s:%s:capacity-provider/%s", part, region, account, ecsName(name)), "capacity-provider")
		}
		return dedupeResources(out), len(out) > 0
	case "DescribeCapacityProviders":
		names := rawListParam(ctx.Members, "capacityProviders")
		for _, n := range names {
			add(fmt.Sprintf("arn:%s:ecs:%s:%s:capacity-provider/%s", part, region, account, ecsName(n)), "capacity-provider")
		}
		if len(out) > 0 {
			return dedupeResources(out), true
		}
		return nil, true
	case "PutClusterCapacityProviders":
		if cluster := memberValue(ctx, "cluster"); cluster != "" {
			add(mkCluster(cluster), "cluster")
		}
		return dedupeResources(out), len(out) > 0
	case "RegisterTaskDefinition":
		family := memberValue(ctx, "family")
		if family != "" {
			add(fmt.Sprintf("arn:%s:ecs:%s:%s:task-definition/%s:*", part, region, account, family), "task-definition")
		}
		return dedupeResources(out), len(out) > 0
	case "DescribeTaskDefinition", "DeregisterTaskDefinition":
		// The service authorization reference does not expose a resource
		// type for these operations; AWS authorizes them on "*".
		return nil, true
	case "CreateService":
		cluster := memberValue(ctx, "cluster")
		svc := memberValue(ctx, "serviceName")
		if arn := mkService(cluster, svc); arn != "" {
			add(arn, "service")
		}
		return dedupeResources(out), len(out) > 0
	case "DescribeServices":
		cluster := memberValue(ctx, "cluster")
		svcs := rawListParam(ctx.Members, "services", "service")
		for _, svc := range svcs {
			if arn := mkService(cluster, svc); arn != "" {
				add(arn, "service")
			}
		}
		return dedupeResources(out), len(out) > 0
	case "UpdateService", "DeleteService", "UpdateServicePrimaryTaskSet":
		cluster := memberValue(ctx, "cluster")
		svc := memberValue(ctx, "service")
		if arn := mkService(cluster, svc); arn != "" {
			add(arn, "service")
		}
		return dedupeResources(out), len(out) > 0
	case "CreateTaskSet":
		cluster := memberValue(ctx, "cluster")
		svc := memberValue(ctx, "service", "serviceName")
		if cluster != "" && svc != "" {
			add(fmt.Sprintf("arn:%s:ecs:%s:%s:task-set/%s/%s/*", part, region, account, ecsClusterName(cluster), ecsName(svc)), "task-set")
		}
		return dedupeResources(out), len(out) > 0
	case "DescribeTaskSets":
		cluster := memberValue(ctx, "cluster")
		svc := memberValue(ctx, "service")
		if cluster != "" && svc != "" {
			add(fmt.Sprintf("arn:%s:ecs:%s:%s:task-set/%s/%s/*", part, region, account, ecsClusterName(cluster), ecsName(svc)), "task-set")
		}
		return dedupeResources(out), len(out) > 0
	case "UpdateTaskSet", "DeleteTaskSet":
		tsArn := rawParamString(ctx.Members, "taskSet")
		if isARN(tsArn) {
			add(tsArn, "task-set")
			return dedupeResources(out), true
		}
		cluster := memberValue(ctx, "cluster")
		svc := memberValue(ctx, "service")
		if cluster != "" && svc != "" {
			add(fmt.Sprintf("arn:%s:ecs:%s:%s:task-set/%s/%s/*", part, region, account, ecsClusterName(cluster), ecsName(svc)), "task-set")
		}
		return dedupeResources(out), len(out) > 0
	case "RunTask", "StartTask":
		if td := memberValue(ctx, "taskDefinition"); td != "" {
			if arn := ecsTaskDefinitionARN(td, part, region, account); arn != "" {
				add(arn, "task-definition")
			}
		}
		return dedupeResources(out), len(out) > 0
	case "StopTask", "ExecuteCommand", "DescribeTasks":
		cluster := memberValue(ctx, "cluster")
		tasks := rawListParam(ctx.Members, "task", "tasks")
		if len(tasks) == 0 {
			tasks = memberValues(ctx, "task")
		}
		if ctx.Operation == "ExecuteCommand" && cluster != "" {
			add(mkCluster(cluster), "cluster")
		}
		for _, task := range tasks {
			if task == "" {
				continue
			}
			if isARN(task) {
				add(task, "task")
				continue
			}
			taskID := task
			clusterName := ecsClusterName(cluster)
			if i := strings.LastIndexByte(taskID, '/'); i >= 0 {
				prefix := taskID[:i]
				if strings.HasPrefix(prefix, "task/") {
					parts := strings.Split(prefix, "/")
					if len(parts) >= 2 {
						clusterName = parts[len(parts)-1]
					}
				}
				taskID = taskID[i+1:]
			}
			add(fmt.Sprintf("arn:%s:ecs:%s:%s:task/%s/%s", part, region, account, clusterName, taskID), "task")
		}
		return dedupeResources(out), len(out) > 0
	case "ListTasks":
		cluster := memberValue(ctx, "cluster")
		cis := rawListParam(ctx.Members, "containerInstance")
		for _, ci := range cis {
			if isARN(ci) {
				add(ci, "container-instance")
			} else if ci != "" {
				add(fmt.Sprintf("arn:%s:ecs:%s:%s:container-instance/%s/%s", part, region, account, ecsClusterName(cluster), ecsName(ci)), "container-instance")
			}
		}
		if len(out) == 0 && cluster != "" {
			add(fmt.Sprintf("arn:%s:ecs:%s:%s:container-instance/%s/*", part, region, account, ecsClusterName(cluster)), "container-instance")
		}
		return dedupeResources(out), len(out) > 0
	case "RegisterContainerInstance", "DeregisterContainerInstance", "ListContainerInstances":
		cluster := memberValue(ctx, "cluster")
		if cluster != "" {
			add(mkCluster(cluster), "cluster")
		}
		return dedupeResources(out), len(out) > 0
	case "DescribeContainerInstances", "UpdateContainerInstancesState", "UpdateContainerAgent":
		cluster := memberValue(ctx, "cluster")
		items := rawListParam(ctx.Members, "containerInstances", "containerInstance")
		if len(items) == 0 {
			items = memberValues(ctx, "containerInstance")
		}
		for _, ci := range items {
			if ci == "" {
				continue
			}
			if isARN(ci) {
				add(ci, "container-instance")
				continue
			}
			add(fmt.Sprintf("arn:%s:ecs:%s:%s:container-instance/%s/%s", part, region, account, ecsClusterName(cluster), ci), "container-instance")
		}
		if len(out) == 0 && cluster != "" {
			add(mkCluster(cluster), "cluster")
		}
		return dedupeResources(out), len(out) > 0
	}

	out = append(out, genericResources(ctx)...)
	return dedupeResources(out), true
}

// ─── EKS ──────────────────────────────────────────────────────────────────────

func hookEKS(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	var out []ResolvedResource
	add := func(arn, typ string) { addARN(&out, arn, typ, "eks") }
	clusterRaw := memberValue(ctx, "clusterName", "name")
	clusterName := clusterRaw
	if isARN(clusterName) {
		if parsed, err := parseARN(clusterName); err == nil {
			clusterName = strings.TrimPrefix(parsed.resource, "cluster/")
		}
	}
	addCluster := func() {
		if clusterName == "" {
			return
		}
		add(fmt.Sprintf("arn:%s:eks:%s:%s:cluster/%s", part, region, account, clusterName), "cluster")
	}
	addNodegroup := func(name string) {
		if clusterName == "" || name == "" {
			return
		}
		add(fmt.Sprintf("arn:%s:eks:%s:%s:nodegroup/%s/%s/*", part, region, account, clusterName, ecsName(name)), "nodegroup")
	}
	addAddon := func(name string) {
		if clusterName == "" || name == "" {
			return
		}
		add(fmt.Sprintf("arn:%s:eks:%s:%s:addon/%s/%s/*", part, region, account, clusterName, ecsName(name)), "addon")
	}

	switch ctx.Operation {
	case "ListClusters":
		return nil, true
	case "CreateCluster":
		// The service authorization reference authorizes CreateCluster on *.
		return nil, true
	case "DescribeCluster", "DeleteCluster":
		addCluster()
		return dedupeResources(out), len(out) > 0
	case "ListNodegroups", "ListAddons":
		addCluster()
		return dedupeResources(out), len(out) > 0
	case "CreateNodegroup":
		// The cluster is the resource named by CreateNodegroup; the nodegroup
		// id is generated by the service.
		addCluster()
		return dedupeResources(out), len(out) > 0
	case "DescribeNodegroup", "DeleteNodegroup", "UpdateNodegroupConfig", "UpdateNodegroupVersion":
		addNodegroup(memberValue(ctx, "nodegroupName"))
		return dedupeResources(out), len(out) > 0
	case "CreateAddon":
		addCluster()
		if anyMemberPresent(ctx, "podIdentityAssociations", "podIdentityAssociations[]", "podIdentityAssociations[].serviceAccount") && clusterName != "" {
			add(fmt.Sprintf("arn:%s:eks:%s:%s:podidentityassociation/%s/*", part, region, account, clusterName), "podidentityassociation")
		}
		return dedupeResources(out), len(out) > 0
	case "DescribeAddon", "DeleteAddon", "UpdateAddon":
		addAddon(memberValue(ctx, "addonName"))
		if ctx.Operation != "DescribeAddon" && anyMemberPresent(ctx, "podIdentityAssociations", "podIdentityAssociations[]") && clusterName != "" {
			add(fmt.Sprintf("arn:%s:eks:%s:%s:podidentityassociation/%s/*", part, region, account, clusterName), "podidentityassociation")
		}
		return dedupeResources(out), len(out) > 0
	}
	out = append(out, genericResources(ctx)...)
	return dedupeResources(out), true
}

// ─── Glue ─────────────────────────────────────────────────────────────────────

func glueIsTableOperation(op string) bool {
	switch op {
	case "CreateTable", "GetTable", "GetTables", "UpdateTable", "DeleteTable",
		"CreatePartition", "GetPartition", "GetPartitions", "BatchCreatePartition",
		"BatchDeletePartition", "UpdatePartition",
		"GetTableVersion", "GetTableVersions", "DeleteTableVersions", "BatchDeleteTableVersion",
		"CreatePartitionIndex", "GetPartitionIndexes", "DeletePartitionIndex":
		return true
	}
	return false
}

func glueResourceTypeFromARN(arn string) string {
	parsed, err := parseARN(arn)
	if err != nil {
		return "resource"
	}
	res := parsed.resource
	if i := strings.IndexAny(res, "/:"); i >= 0 {
		res = res[:i]
	}
	switch res {
	case "catalog", "database", "table", "connection", "connectionType", "connectiontype", "crawler", "job", "trigger", "workflow", "schema", "blueprint", "devEndpoint", "devendpoint", "registry", "mlTransform", "usageProfile", "userDefinedFunction", "session", "integration":
		return res
	}
	return "resource"
}

func hookGlueSweep(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	var out []ResolvedResource
	add := func(arn, typ string) { addARN(&out, arn, typ, "glue") }

	catalogAccount := account
	if catalogID := strings.TrimSpace(memberValue(ctx, "CatalogId")); catalogID != "" {
		if isARN(catalogID) {
			if parsed, err := parseARN(catalogID); err == nil && parsed.account != "" {
				catalogAccount = parsed.account
			}
		} else if looksLikeAccountID(catalogID) {
			catalogAccount = catalogID
		}
	}

	// Tag/resource-policy APIs carry the resource ARN directly.
	switch ctx.Operation {
	case "GetTags", "TagResource", "UntagResource":
		arn := rawParamString(ctx.Members, "ResourceArn", "resourceArn")
		if isARN(arn) {
			add(arn, glueResourceTypeFromARN(arn))
			return dedupeResources(out), true
		}
		return nil, false
	case "PutResourcePolicy":
		// PutResourcePolicy's ResourceArn member is documented as internal-only;
		// the public operation replaces the account Data Catalog policy.
		add(fmt.Sprintf("arn:%s:glue:%s:%s:catalog", part, region, catalogAccount), "rootcatalog")
		return dedupeResources(out), true
	case "GetResourcePolicy", "DeleteResourcePolicy":
		if arn := rawParamString(ctx.Members, "ResourceArn", "resourceArn"); isARN(arn) {
			add(arn, glueResourceTypeFromARN(arn))
			return dedupeResources(out), true
		}
		add(fmt.Sprintf("arn:%s:glue:%s:%s:catalog", part, region, catalogAccount), "rootcatalog")
		return dedupeResources(out), true
	}
	hasType := func(t string) bool {
		for _, rt := range ctx.Mapping.ResourceTypes {
			if rt == t {
				return true
			}
		}
		return false
	}
	catalogARN := fmt.Sprintf("arn:%s:glue:%s:%s:catalog", part, region, catalogAccount)
	addCatalog := func() {
		if hasType("rootcatalog") || hasType("catalog") {
			typ := "catalog"
			if hasType("rootcatalog") {
				typ = "rootcatalog"
			}
			add(catalogARN, typ)
		}
	}
	dbName := memberValue(ctx, "DatabaseName", "DatabaseInput.TargetDatabase.DatabaseName")
	if dbName == "" {
		switch ctx.Operation {
		case "CreateDatabase", "UpdateDatabase":
			dbName = memberValue(ctx, "DatabaseInput.Name", "Name")
		case "GetDatabase", "DeleteDatabase":
			dbName = memberValue(ctx, "Name")
		}
	}
	tableName := memberValue(ctx, "TableName", "TableInput.Name")
	if tableName == "" && ctx.Operation != "DeleteDatabase" && ctx.Operation != "GetDatabase" {
		tableName = memberValue(ctx, "Name")
	}
	addDB := func() {
		if hasType("database") && dbName != "" {
			add(fmt.Sprintf("arn:%s:glue:%s:%s:database/%s", part, region, catalogAccount, dbName), "database")
		}
	}
	addTable := func(name string) {
		if hasType("table") && dbName != "" && name != "" {
			add(fmt.Sprintf("arn:%s:glue:%s:%s:table/%s/%s", part, region, catalogAccount, dbName, name), "table")
		}
	}

	// Table/partition/database operations.
	if glueIsTableOperation(ctx.Operation) {
		addCatalog()
		addDB()
		switch ctx.Operation {
		case "GetTables", "DeleteDatabase":
			if hasType("table") && dbName != "" && ctx.Operation == "GetTables" {
				addTable("*")
			}
		default:
			addTable(tableName)
		}
		if hasType("userdefinedfunction") && dbName != "" && ctx.Operation == "DeleteDatabase" {
			// Deleting a database can require access to its UDFs; the table
			// names are not present in the delete request, so this stays on
			// the database/catalog resources only.
			_ = dbName
		}
		if len(out) > 0 {
			return dedupeResources(out), true
		}
	}

	switch ctx.Operation {
	case "CreateDatabase", "UpdateDatabase", "GetDatabase", "GetDatabases", "DeleteDatabase":
		if ctx.Operation != "DeleteDatabase" && ctx.Operation != "GetDatabase" {
			// The table maps catalog/database for these operations.
		}
		if ctx.Operation == "GetDatabases" {
			addCatalog()
			addDB()
		} else {
			addCatalog()
			if dbName != "" {
				add(fmt.Sprintf("arn:%s:glue:%s:%s:database/%s", part, region, catalogAccount, dbName), "database")
			}
		}
		if ctx.Operation == "DeleteDatabase" && hasType("table") && dbName != "" {
			add(fmt.Sprintf("arn:%s:glue:%s:%s:table/%s/*", part, region, catalogAccount, dbName), "table")
			if hasType("userdefinedfunction") {
				add(fmt.Sprintf("arn:%s:glue:%s:%s:userDefinedFunction/%s/*", part, region, catalogAccount, dbName), "userdefinedfunction")
			}
		}
		if len(out) > 0 {
			return dedupeResources(out), true
		}
	case "CreateJob", "UpdateJob", "DeleteJob", "GetJob", "StartJobRun", "GetJobRun", "GetJobRuns", "BatchStopJobRun":
		jobName := memberValue(ctx, "JobName")
		if jobName == "" {
			jobName = memberValue(ctx, "Name")
		}
		if jobName != "" {
			add(fmt.Sprintf("arn:%s:glue:%s:%s:job/%s", part, region, account, jobName), "job")
		}
		if jobName != "" {
			return dedupeResources(out), true
		}
		return nil, false
	case "GetJobs":
		return nil, true
	case "CreateCrawler":
		// The service authorization reference authorizes CreateCrawler on *.
		return nil, true
	case "UpdateCrawler", "DeleteCrawler", "GetCrawler", "StartCrawler", "StopCrawler":
		name := memberValue(ctx, "Name", "CrawlerName")
		if name != "" {
			add(fmt.Sprintf("arn:%s:glue:%s:%s:crawler/%s", part, region, account, name), "crawler")
			return dedupeResources(out), true
		}
		return nil, false
	case "GetCrawlers", "GetCrawlerMetrics":
		return nil, true
	case "CreateConnection", "UpdateConnection", "DeleteConnection", "GetConnection", "GetConnections":
		addCatalog()
		name := memberValue(ctx, "ConnectionName", "Name", "ConnectionInput.Name")
		if name != "" && (ctx.Operation != "CreateConnection" || hasType("connection")) {
			add(fmt.Sprintf("arn:%s:glue:%s:%s:connection/%s", part, region, account, name), "connection")
		}
		for _, ct := range memberValues(ctx, "ConnectionInput.ConnectionType", "ConnectionType") {
			if ct != "" {
				add(fmt.Sprintf("arn:%s:glue:%s:%s:connectionType:%s", part, region, account, ct), "connectionType")
			}
		}
		if len(out) > 0 {
			return dedupeResources(out), true
		}
		return nil, false
	}

	// Other Glue resources by operation name prefix (triggers/workflows/schema/etc)
	if strings.Contains(ctx.Operation, "Trigger") || strings.Contains(ctx.Operation, "Workflow") || strings.Contains(ctx.Operation, "Schema") {
		out = append(out, genericResources(ctx)...)
	}
	return dedupeResources(out), len(out) > 0
}

// ─── RDS ──────────────────────────────────────────────────────────────────────

func rdsResourceTypeFromARN(arn string) string {
	parsed, err := parseARN(arn)
	if err != nil {
		return "resource"
	}
	res := parsed.resource
	if i := strings.IndexAny(res, ":/-"); i >= 0 {
		return res[:i]
	}
	return res
}

func hookRDS(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	var out []ResolvedResource
	add := func(arn, typ string) { addARN(&out, arn, typ, "rds") }
	mk := func(typ, name string) string {
		name = strings.TrimSpace(name)
		if name == "" {
			return ""
		}
		if isARN(name) {
			return name
		}
		switch typ {
		case "db":
			return fmt.Sprintf("arn:%s:rds:%s:%s:db:%s", part, region, account, name)
		case "cluster":
			return fmt.Sprintf("arn:%s:rds:%s:%s:cluster:%s", part, region, account, name)
		case "snapshot":
			return fmt.Sprintf("arn:%s:rds:%s:%s:snapshot:%s", part, region, account, name)
		case "cluster-snapshot":
			return fmt.Sprintf("arn:%s:rds:%s:%s:cluster-snapshot:%s", part, region, account, name)
		case "pg":
			return fmt.Sprintf("arn:%s:rds:%s:%s:pg:%s", part, region, account, name)
		case "cluster-pg":
			return fmt.Sprintf("arn:%s:rds:%s:%s:cluster-pg:%s", part, region, account, name)
		case "og":
			return fmt.Sprintf("arn:%s:rds:%s:%s:og:%s", part, region, account, name)
		case "subgrp":
			return fmt.Sprintf("arn:%s:rds:%s:%s:subgrp:%s", part, region, account, name)
		case "global-cluster":
			return fmt.Sprintf("arn:%s:rds::%s:global-cluster:%s", part, account, name)
		case "db-capacity-reservation":
			return fmt.Sprintf("arn:%s:rds:%s:%s:db-capacity-reservation:%s", part, region, account, name)
		case "secgrp":
			return fmt.Sprintf("arn:%s:rds:%s:%s:secgrp:%s", part, region, account, name)
		}
		return ""
	}
	addIf := func(typ, name string) {
		if arn := mk(typ, name); arn != "" {
			add(arn, typ)
		}
	}

	// Tagging APIs address any RDS resource by ARN in ResourceName.
	switch ctx.Operation {
	case "AddTagsToResource", "RemoveTagsFromResource", "ListTagsForResource":
		name := rawParamString(ctx.Members, "ResourceName")
		if isARN(name) {
			add(name, rdsResourceTypeFromARN(name))
			return dedupeResources(out), true
		}
		if name != "" {
			// Bare identifiers are not ARNs; fall back to the table so the
			// request is still resolved rather than guessing a type.
			out = append(out, genericResources(ctx)...)
		}
		return dedupeResources(out), len(out) > 0
	}

	// Helper referenced resources.
	addReferenced := func() {
		for _, v := range memberValues(ctx, "OptionGroupName") {
			addIf("og", v)
		}
		for _, v := range memberValues(ctx, "DBParameterGroupName") {
			addIf("pg", v)
		}
		for _, v := range memberValues(ctx, "DBClusterParameterGroupName") {
			addIf("cluster-pg", v)
		}
		for _, v := range memberValues(ctx, "DBSubnetGroupName") {
			addIf("subgrp", v)
		}
		for _, v := range memberValues(ctx, "DBCapacityReservationIdentifier") {
			addIf("db-capacity-reservation", v)
		}
		for _, v := range memberValues(ctx, "GlobalClusterIdentifier") {
			addIf("global-cluster", v)
		}
		// The service reference publishes RDS secgrp ARNs without a request
		// member mapping, so VPC security group ids are not turned into
		// fabricated RDS DB security group ARNs.
	}

	switch ctx.Operation {
	case "CreateDBInstance", "ModifyDBInstance", "DeleteDBInstance", "RebootDBInstance", "StartDBInstance", "StopDBInstance", "PromoteReadReplica":
		if v := memberValue(ctx, "DBInstanceIdentifier"); v != "" {
			addIf("db", v)
		}
		if v := memberValue(ctx, "DBClusterIdentifier"); v != "" && ctx.Operation != "ModifyDBInstance" {
			addIf("cluster", v)
		}
		addReferenced()
		// Final snapshots are companion resources (CreateDBSnapshot), never
		// primary Delete/Stop resources.
		return dedupeResources(out), true
	case "CreateDBInstanceReadReplica":
		if v := memberValue(ctx, "DBInstanceIdentifier"); v != "" {
			addIf("db", v)
		}
		if v := memberValue(ctx, "SourceDBInstanceIdentifier"); v != "" {
			// Preserve a cross-account/cross-region source ARN as supplied.
			addIf("db", v)
		}
		if v := memberValue(ctx, "DBClusterIdentifier"); v != "" {
			addIf("cluster", v)
		}
		addReferenced()
		return dedupeResources(out), len(out) > 0
	case "RestoreDBInstanceFromDBSnapshot":
		if v := memberValue(ctx, "DBInstanceIdentifier"); v != "" {
			addIf("db", v)
		}
		if v := memberValue(ctx, "DBSnapshotIdentifier"); v != "" {
			addIf("snapshot", v)
		}
		if v := memberValue(ctx, "DBClusterIdentifier"); v != "" {
			addIf("cluster", v)
		}
		addReferenced()
		return dedupeResources(out), len(out) > 0
	case "CreateDBCluster", "ModifyDBCluster", "DeleteDBCluster":
		if v := memberValue(ctx, "DBClusterIdentifier"); v != "" {
			addIf("cluster", v)
		}
		// Final cluster snapshots are companion resources
		// (CreateDBClusterSnapshot), never a primary Delete resource.
		addReferenced()
		if len(out) > 0 {
			return dedupeResources(out), true
		}
		return nil, false
	case "CreateDBSnapshot":
		if v := memberValue(ctx, "DBSnapshotIdentifier"); v != "" {
			addIf("snapshot", v)
		}
		if v := memberValue(ctx, "DBInstanceIdentifier"); v != "" {
			addIf("db", v)
		}
		return dedupeResources(out), len(out) > 0
	case "CopyDBSnapshot":
		if v := memberValue(ctx, "SourceDBSnapshotIdentifier"); v != "" {
			// Preserve a cross-account/cross-region source ARN as supplied.
			addIf("snapshot", v)
		}
		if v := memberValue(ctx, "TargetDBSnapshotIdentifier"); v != "" {
			addIf("snapshot", v)
		}
		return dedupeResources(out), len(out) > 0
	case "DescribeDBSnapshots":
		// Never use Filters[].Name / ProcessorFeatures[].Name as a snapshot
		// name (the table heuristic can pick those request members).
		if v := memberValue(ctx, "DBSnapshotIdentifier"); v != "" {
			addIf("snapshot", v)
		} else if v := memberValue(ctx, "DBInstanceIdentifier"); v != "" {
			addIf("db", v)
		}
		return dedupeResources(out), true
	case "DescribeDBSnapshotAttributes", "ModifyDBSnapshotAttribute", "DeleteDBSnapshot":
		if v := memberValue(ctx, "DBSnapshotIdentifier"); v != "" {
			addIf("snapshot", v)
		}
		return dedupeResources(out), true
	case "CreateDBParameterGroup", "ModifyDBParameterGroup", "DeleteDBParameterGroup", "ResetDBParameterGroup", "DescribeDBParameterGroups", "DescribeDBParameters":
		if v := memberValue(ctx, "DBParameterGroupName"); v != "" {
			addIf("pg", v)
		}
		return dedupeResources(out), true
	case "CreateDBClusterParameterGroup", "ModifyDBClusterParameterGroup", "DeleteDBClusterParameterGroup", "ResetDBClusterParameterGroup", "DescribeDBClusterParameterGroups", "DescribeDBClusterParameters":
		if v := memberValue(ctx, "DBClusterParameterGroupName"); v != "" {
			addIf("cluster-pg", v)
		}
		return dedupeResources(out), true
	case "CreateOptionGroup", "ModifyOptionGroup", "DeleteOptionGroup", "DescribeOptionGroups":
		if v := memberValue(ctx, "OptionGroupName"); v != "" {
			addIf("og", v)
		}
		return dedupeResources(out), true
	case "CreateDBSubnetGroup", "DeleteDBSubnetGroup", "DescribeDBSubnetGroups", "ModifyDBSubnetGroup":
		if v := memberValue(ctx, "DBSubnetGroupName"); v != "" {
			addIf("subgrp", v)
		}
		return dedupeResources(out), true
	case "DescribeDBInstances":
		if v := memberValue(ctx, "DBInstanceIdentifier"); v != "" {
			addIf("db", v)
		}
		return dedupeResources(out), true
	case "DescribeDBClusters":
		if v := memberValue(ctx, "DBClusterIdentifier"); v != "" {
			addIf("cluster", v)
		}
		return dedupeResources(out), true
	case "DescribeGlobalClusters":
		if v := memberValue(ctx, "GlobalClusterIdentifier"); v != "" {
			addIf("global-cluster", v)
		}
		return dedupeResources(out), true
	case "AddRoleToDBInstance", "RemoveRoleFromDBInstance":
		if v := memberValue(ctx, "DBInstanceIdentifier"); v != "" {
			addIf("db", v)
		}
		return dedupeResources(out), len(out) > 0
	case "AddRoleToDBCluster", "RemoveRoleFromDBCluster":
		if v := memberValue(ctx, "DBClusterIdentifier"); v != "" {
			addIf("cluster", v)
		}
		return dedupeResources(out), len(out) > 0
	}
	out = append(out, genericResources(ctx)...)
	return dedupeResources(out), true
}

// ─── Redshift / Redshift Data / Redshift Serverless ───────────────────────────

func hookRedshift(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	var out []ResolvedResource
	add := func(arn, typ string) { addARN(&out, arn, typ, "redshift") }
	switch ctx.Operation {
	case "CreateTags", "DeleteTags", "DescribeTags":
		arn := rawParamString(ctx.Members, "ResourceName")
		if isARN(arn) {
			typ := "resource"
			if parsed, err := parseARN(arn); err == nil {
				if i := strings.IndexAny(parsed.resource, ":/"); i >= 0 {
					typ = parsed.resource[:i]
				} else {
					typ = parsed.resource
				}
			}
			add(arn, typ)
			return dedupeResources(out), true
		}
		return nil, false
	case "CreateCluster", "ModifyCluster", "DeleteCluster", "RebootCluster", "PauseCluster", "ResumeCluster", "DescribeClusters":
		id := memberValue(ctx, "ClusterIdentifier")
		if id != "" {
			if isARN(id) {
				add(id, "cluster")
			} else {
				add(fmt.Sprintf("arn:%s:redshift:%s:%s:cluster:%s", part, region, account, id), "cluster")
			}
		}
		return dedupeResources(out), true
	case "DescribeClusterSubnetGroups":
		// The service authorization reference authorizes this describe
		// operation on *.
		return nil, true
	case "CreateClusterSubnetGroup", "ModifyClusterSubnetGroup", "DeleteClusterSubnetGroup":
		name := memberValue(ctx, "ClusterSubnetGroupName")
		if name != "" {
			add(fmt.Sprintf("arn:%s:redshift:%s:%s:subnetgroup:%s", part, region, account, name), "subnetgroup")
		}
		return dedupeResources(out), true
	}
	out = append(out, genericResources(ctx)...)
	return dedupeResources(out), true
}

func hookRedshiftData(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	var out []ResolvedResource
	add := func(arn, typ string) { addARN(&out, arn, typ, "redshift-data") }
	switch ctx.Operation {
	case "ExecuteStatement", "BatchExecuteStatement":
		if c := memberValue(ctx, "ClusterIdentifier"); c != "" {
			if isARN(c) {
				add(c, "cluster")
			} else {
				add(fmt.Sprintf("arn:%s:redshift:%s:%s:cluster:%s", part, region, account, c), "cluster")
			}
		}
		if w := memberValue(ctx, "WorkgroupName", "WorkgroupArn"); w != "" {
			if isARN(w) {
				add(w, "workgroup")
			} else {
				add(fmt.Sprintf("arn:%s:redshift-serverless:%s:%s:workgroup/%s", part, region, account, w), "workgroup")
			}
		}
		return dedupeResources(out), len(out) > 0
	default:
		return nil, true
	}
}

func hookRedshiftServerless(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	var out []ResolvedResource
	add := func(arn, typ string) { addARN(&out, arn, typ, "redshift-serverless") }
	switch ctx.Operation {
	case "TagResource", "UntagResource", "ListTagsForResource":
		arn := rawParamString(ctx.Members, "resourceArn", "ResourceArn")
		if isARN(arn) {
			typ := "resource"
			if parsed, err := parseARN(arn); err == nil {
				if i := strings.IndexAny(parsed.resource, "/:"); i >= 0 {
					typ = parsed.resource[:i]
				} else {
					typ = parsed.resource
				}
			}
			add(arn, typ)
			return dedupeResources(out), true
		}
		return nil, false
	case "ListNamespaces", "ListWorkgroups":
		return nil, true
	case "CreateNamespace", "GetNamespace", "UpdateNamespace", "DeleteNamespace":
		// Namespace ids are server-generated UUIDs (the provider stores the
		// returned UUID ARN); the request only carries the namespace name, so
		// all namespace operations consistently authorize the namespace family
		// wildcard rather than fabricating an id or using the name as an id.
		add(fmt.Sprintf("arn:%s:redshift-serverless:%s:%s:namespace/*", part, region, account), "namespace")
		return dedupeResources(out), true
	case "CreateWorkgroup", "GetWorkgroup", "UpdateWorkgroup", "DeleteWorkgroup":
		name := memberValue(ctx, "workgroupName")
		if name != "" {
			add(fmt.Sprintf("arn:%s:redshift-serverless:%s:%s:workgroup/%s", part, region, account, name), "workgroup")
		} else {
			add(fmt.Sprintf("arn:%s:redshift-serverless:%s:%s:workgroup/*", part, region, account), "workgroup")
		}
		return dedupeResources(out), true
	}
	out = append(out, genericResources(ctx)...)
	return dedupeResources(out), true
}

// ─── Route53 ──────────────────────────────────────────────────────────────────

func cleanRoute53ID(v string) string {
	v = strings.TrimSpace(v)
	if v == "" {
		return ""
	}
	// Strip any leading Route53 path segment (/hostedzone/, /healthcheck/,
	// /delegationset/, /change/).
	for _, prefix := range []string{"hostedzone/", "healthcheck/", "delegationset/", "change/"} {
		if i := strings.Index(v, "/"+prefix); i >= 0 {
			v = v[i+len(prefix)+1:]
			break
		}
		if strings.HasPrefix(v, prefix) {
			v = strings.TrimPrefix(v, prefix)
			break
		}
	}
	v = strings.Trim(v, "/")
	return v
}

func hookRoute53(ctx ResourceContext) ([]ResolvedResource, bool) {
	var out []ResolvedResource
	add := func(arn, typ string) { addARN(&out, arn, typ, "route53") }
	// Support non-default partitions based on request partition.
	part, _, _ := requestTriple(ctx)
	mkPart := func(typ, id string) string {
		if id == "" {
			return ""
		}
		return fmt.Sprintf("arn:%s:route53:::%s/%s", part, typ, id)
	}
	zoneID := func() string {
		if v := memberValue(ctx, "Id"); v != "" {
			return cleanRoute53ID(v)
		}
		for _, k := range []string{"HostedZoneId", "HostedZoneID", "Id"} {
			if v := rawParamString(ctx.Members, k); v != "" {
				return cleanRoute53ID(v)
			}
		}
		return ""
	}
	healthID := func() string {
		if v := memberValue(ctx, "HealthCheckId"); v != "" {
			return cleanRoute53ID(v)
		}
		if v := rawParamString(ctx.Members, "Id"); v != "" {
			return cleanRoute53ID(v)
		}
		return ""
	}
	resourceTypeAndID := func() (string, []string) {
		rt := rawParamString(ctx.Members, "ResourceType", "resourceType")
		ids := rawListParam(ctx.Members, "ResourceId", "ResourceIds")
		if len(ids) == 0 {
			ids = memberValues(ctx, "ResourceId", "ResourceIds[]")
		}
		var cleaned []string
		for _, id := range ids {
			if c := cleanRoute53ID(id); c != "" {
				cleaned = append(cleaned, c)
			}
		}
		return strings.ToLower(rt), cleaned
	}
	switch ctx.Operation {
	case "ChangeTagsForResource", "ListTagsForResource", "ListTagsForResources":
		rt, ids := resourceTypeAndID()
		for _, id := range ids {
			switch rt {
			case "hostedzone":
				add(mkPart("hostedzone", id), "hostedzone")
			case "healthcheck":
				add(mkPart("healthcheck", id), "healthcheck")
			case "healthchecksource":
				add(mkPart("healthchecksource", id), "healthchecksource")
			}
		}
		return dedupeResources(out), len(out) > 0
	case "CreateHostedZone", "CreateHealthCheck", "CreateReusableDelegationSet":
		// The service authorization reference authorizes these create
		// operations on * (no resource type is published).
		return nil, true
	case "GetHostedZone", "DeleteHostedZone", "UpdateHostedZoneComment", "AssociateVPCWithHostedZone", "DisassociateVPCFromHostedZone", "ChangeResourceRecordSets", "ListResourceRecordSets":
		if id := zoneID(); id != "" {
			add(mkPart("hostedzone", id), "hostedzone")
			return dedupeResources(out), true
		}
		return nil, false
	case "GetHealthCheck", "DeleteHealthCheck", "UpdateHealthCheck":
		if id := healthID(); id != "" {
			add(mkPart("healthcheck", id), "healthcheck")
			return dedupeResources(out), true
		}
		return nil, false
	case "GetReusableDelegationSet", "DeleteReusableDelegationSet":
		if id := cleanRoute53ID(rawParamString(ctx.Members, "Id")); id != "" {
			add(mkPart("delegationset", id), "delegationset")
			return dedupeResources(out), true
		}
		return nil, false
	case "GetChange":
		if id := strings.TrimPrefix(cleanRoute53ID(rawParamString(ctx.Members, "Id")), "change/"); id != "" {
			add(mkPart("change", id), "change")
			return dedupeResources(out), true
		}
		return nil, false
	}
	return nil, true
}

// ─── CloudFront ───────────────────────────────────────────────────────────────

func cloudFrontResourceType(arn string) string {
	parsed, err := parseARN(arn)
	if err != nil {
		return "resource"
	}
	res := parsed.resource
	if i := strings.IndexAny(res, "/:"); i >= 0 {
		return res[:i]
	}
	return res
}

func hookCloudFront(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, _, account := requestTriple(ctx)
	var out []ResolvedResource
	add := func(arn, typ string) { addARN(&out, arn, typ, "cloudfront") }
	switch ctx.Operation {
	case "TagResource", "UntagResource", "ListTagsForResource":
		arn := rawParamString(ctx.Members, "Resource", "resourceArn", "ResourceArn")
		if isARN(arn) {
			add(arn, cloudFrontResourceType(arn))
			return dedupeResources(out), true
		}
		return nil, false
	case "CreateDistribution":
		// The service authorization reference authorizes CreateDistribution on *.
		return nil, true
	case "GetDistribution", "UpdateDistribution", "DeleteDistribution":
		id := rawParamString(ctx.Members, "Id", "DistributionId")
		if id != "" {
			if isARN(id) {
				add(id, "distribution")
			} else {
				add(fmt.Sprintf("arn:%s:cloudfront::%s:distribution/%s", part, account, id), "distribution")
			}
			return dedupeResources(out), true
		}
		return nil, false
	case "ListDistributions":
		return nil, true
	}
	return nil, true
}

// ─── API Gateway / execute-api ────────────────────────────────────────────────

func apiGatewayARNPrefix(part, region string) string {
	return fmt.Sprintf("arn:%s:apigateway:%s::", part, region)
}

func apiGatewayResourceTypeFromARN(arn string) string {
	parsed, err := parseARN(arn)
	if err != nil || parsed.service != "apigateway" {
		return "resource"
	}
	res := strings.Trim(parsed.resource, "/")
	segs := strings.Split(res, "/")
	if len(segs) == 0 || segs[0] == "" {
		return "resource"
	}
	switch segs[0] {
	case "restapis":
		switch {
		case len(segs) == 1:
			return "RestApis"
		case len(segs) == 2:
			return "RestApi"
		case len(segs) >= 3 && segs[2] == "resources":
			if len(segs) == 3 {
				return "Resources"
			}
			if len(segs) >= 5 && segs[4] == "methods" {
				return "Method"
			}
			return "Resource"
		case len(segs) >= 3 && segs[2] == "stages":
			return "Stage"
		case len(segs) >= 3 && segs[2] == "deployments":
			return "Deployment"
		}
	case "apis":
		return "Api"
	case "domainnames":
		if len(segs) >= 3 && segs[2] == "basepathmappings" {
			return "BasePathMapping"
		}
		if len(segs) >= 3 && segs[2] == "apimappings" {
			return "ApiMapping"
		}
		return "DomainName"
	case "apikeys":
		if len(segs) == 1 {
			return "ApiKeys"
		}
		return "ApiKey"
	case "usageplans":
		if len(segs) == 1 {
			return "UsagePlans"
		}
		if len(segs) >= 3 && segs[2] == "keys" {
			return "UsagePlanKey"
		}
		return "UsagePlan"
	case "vpclinks":
		return "VpcLink"
	}
	return "resource"
}

func hookAPIGateway(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, _ := requestTriple(ctx)
	var out []ResolvedResource
	add := func(path, typ string) {
		if path == "" {
			return
		}
		addARN(&out, apiGatewayARNPrefix(part, region)+path, typ, "apigateway")
	}
	param := func(keys ...string) string {
		for _, k := range keys {
			if v := rawParamString(ctx.Members, k); v != "" {
				return v
			}
			if v := memberValue(ctx, k); v != "" {
				return v
			}
		}
		return ""
	}
	switch ctx.Operation {
	case "GetTags", "TagResource", "UntagResource":
		arn := param("resourceArn", "ResourceArn")
		if unescaped, err := url.PathUnescape(arn); err == nil && unescaped != "" {
			arn = unescaped
		}
		if isARN(arn) {
			addARN(&out, arn, apiGatewayResourceTypeFromARN(arn), "apigateway")
			return dedupeResources(out), true
		}
		return nil, false
	}
	restID := param("restApiId", "RestApiId")
	switch ctx.Operation {
	case "CreateRestApi", "GetRestApis":
		typ := "RestApis"
		if len(ctx.Mapping.Resources) > 0 && ctx.Mapping.Resources[0].Type != "" {
			typ = ctx.Mapping.Resources[0].Type
		}
		add("/restapis", typ)
		return dedupeResources(out), true
	case "GetRestApi", "UpdateRestApi", "DeleteRestApi":
		if restID != "" {
			add("/restapis/"+restID, "RestApi")
			return dedupeResources(out), true
		}
	case "GetResources", "CreateResource":
		if restID != "" {
			add("/restapis/"+restID+"/resources", "Resources")
			return dedupeResources(out), true
		}
	case "GetResource", "DeleteResource":
		if restID != "" && param("resourceId", "ResourceId") != "" {
			add("/restapis/"+restID+"/resources/"+param("resourceId", "ResourceId"), "Resource")
			return dedupeResources(out), true
		}
	case "PutMethod", "GetMethod", "DeleteMethod":
		if restID != "" {
			resID := param("resourceId", "ResourceId")
			method := param("httpMethod", "HttpMethod", "method")
			if resID != "" && method != "" {
				add("/restapis/"+restID+"/resources/"+resID+"/methods/"+method, "Method")
				return dedupeResources(out), true
			}
		}
	case "PutIntegration", "GetIntegration", "DeleteIntegration":
		if restID != "" {
			resID := param("resourceId", "ResourceId")
			method := param("httpMethod", "HttpMethod", "method")
			if resID != "" && method != "" {
				add("/restapis/"+restID+"/resources/"+resID+"/methods/"+method+"/integration", "Integration")
				return dedupeResources(out), true
			}
		}
	case "PutIntegrationResponse":
		if restID != "" {
			resID := param("resourceId", "ResourceId")
			method := param("httpMethod", "HttpMethod", "method")
			status := param("statusCode", "StatusCode")
			if resID != "" && method != "" && status != "" {
				add("/restapis/"+restID+"/resources/"+resID+"/methods/"+method+"/integration/responses/"+status, "IntegrationResponse")
				return dedupeResources(out), true
			}
		}
	case "PutMethodResponse":
		if restID != "" {
			resID := param("resourceId", "ResourceId")
			method := param("httpMethod", "HttpMethod", "method")
			status := param("statusCode", "StatusCode")
			if resID != "" && method != "" && status != "" {
				add("/restapis/"+restID+"/resources/"+resID+"/methods/"+method+"/responses/"+status, "MethodResponse")
				return dedupeResources(out), true
			}
		}
	case "CreateDeployment", "GetDeployments":
		if restID != "" {
			add("/restapis/"+restID+"/deployments", "Deployments")
			return dedupeResources(out), true
		}
	case "DeleteDeployment":
		if restID != "" && param("deploymentId", "DeploymentId") != "" {
			add("/restapis/"+restID+"/deployments/"+param("deploymentId", "DeploymentId"), "Deployment")
			return dedupeResources(out), true
		}
	case "CreateStage", "GetStages":
		if restID != "" {
			add("/restapis/"+restID+"/stages", "Stages")
			return dedupeResources(out), true
		}
	case "GetStage", "UpdateStage", "DeleteStage":
		if restID != "" && param("stageName", "StageName") != "" {
			add("/restapis/"+restID+"/stages/"+param("stageName", "StageName"), "Stage")
			return dedupeResources(out), true
		}
	case "CreateRequestValidator", "GetRequestValidators":
		if restID != "" {
			add("/restapis/"+restID+"/requestvalidators", "RequestValidators")
			return dedupeResources(out), true
		}
	case "GetRequestValidator", "UpdateRequestValidator", "DeleteRequestValidator":
		if restID != "" && param("requestValidatorId", "RequestValidatorId", "validatorId") != "" {
			add("/restapis/"+restID+"/requestvalidators/"+param("requestValidatorId", "RequestValidatorId", "validatorId"), "RequestValidator")
			return dedupeResources(out), true
		}
	case "CreateDomainName", "GetDomainNames":
		add("/domainnames", "DomainNames")
		return dedupeResources(out), true
	case "GetDomainName", "UpdateDomainName", "DeleteDomainName":
		if d := param("domainName", "DomainName"); d != "" {
			add("/domainnames/"+d, "DomainName")
			return dedupeResources(out), true
		}
	case "CreateBasePathMapping", "GetBasePathMappings":
		if d := param("domainName", "DomainName"); d != "" {
			add("/domainnames/"+d+"/basepathmappings", "BasePathMappings")
			return dedupeResources(out), true
		}
	case "GetBasePathMapping", "DeleteBasePathMapping":
		if d := param("domainName", "DomainName"); d != "" {
			bp := param("basePath", "BasePath")
			if bp == "" {
				bp = "*"
			}
			add("/domainnames/"+d+"/basepathmappings/"+bp, "BasePathMapping")
			return dedupeResources(out), true
		}
	case "CreateUsagePlan", "GetUsagePlans":
		add("/usageplans", "UsagePlans")
		return dedupeResources(out), true
	case "GetUsagePlan", "UpdateUsagePlan", "DeleteUsagePlan":
		if id := param("usagePlanId", "UsagePlanId"); id != "" {
			add("/usageplans/"+id, "UsagePlan")
			return dedupeResources(out), true
		}
	case "CreateUsagePlanKey", "GetUsagePlanKeys":
		if id := param("usagePlanId", "UsagePlanId"); id != "" {
			add("/usageplans/"+id+"/keys", "UsagePlanKeys")
			return dedupeResources(out), true
		}
	case "DeleteUsagePlanKey":
		if id := param("usagePlanId", "UsagePlanId"); id != "" {
			key := param("keyId", "Id", "KeyId")
			if key == "" {
				key = "*"
			}
			add("/usageplans/"+id+"/keys/"+key, "UsagePlanKey")
			return dedupeResources(out), true
		}
	case "CreateApiKey", "GetApiKeys":
		add("/apikeys", "ApiKeys")
		return dedupeResources(out), true
	case "GetApiKey", "UpdateApiKey", "DeleteApiKey":
		if id := param("apiKey", "ApiKeyId", "ApiKey"); id != "" {
			add("/apikeys/"+id, "ApiKey")
			return dedupeResources(out), true
		}
	case "GetExport":
		if restID != "" {
			add("/restapis/"+restID, "RestApi")
			return dedupeResources(out), true
		}
	}
	return nil, true
}

func hookExecuteAPI(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	apiID := rawParamString(ctx.Members, "_apiId", "ApiId", "apiId")
	stage := rawParamString(ctx.Members, "_stageName", "Stage", "stage")
	method := rawParamString(ctx.Members, "_httpMethod", "HttpMethod", "method")
	resourcePath := rawParamString(ctx.Members, "_resourcePath", "ResourcePath")
	if host, path, custom := executeAPICustomDomainInfo(*ctx.Request); custom {
		if ctx.ExecuteAPIDomainResolver == nil {
			return nil, true
		}
		resolution, err := ctx.ExecuteAPIDomainResolver.ResolveExecuteAPIDomain(ctx.Context, part, account, region, host, path)
		if err != nil {
			return nil, true
		}
		apiID = resolution.APIID
		stage = resolution.Stage
		resourcePath = resolution.ResourcePath
	}
	if apiID == "" {
		return nil, true
	}
	if method == "" {
		method = "GET"
	}
	resourcePath = strings.TrimPrefix(resourcePath, "/")
	if resourcePath == "" {
		resourcePath = "/"
	}
	arn := fmt.Sprintf("arn:%s:execute-api:%s:%s:%s/%s/%s/%s", part, region, account, apiID, stage, strings.ToUpper(method), resourcePath)
	return []ResolvedResource{res(arn, "execute-api-general", "execute-api")}, true
}

// ─── Cognito ──────────────────────────────────────────────────────────────────

func hookCognitoIDP(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	var out []ResolvedResource
	add := func(arn, typ string) { addARN(&out, arn, typ, "cognito-idp") }
	switch ctx.Operation {
	case "CreateUserPool":
		// The service authorization reference authorizes CreateUserPool on *.
		return nil, true
	case "ListUserPools":
		return nil, true
	case "DeleteUserPool", "DescribeUserPool", "UpdateUserPool", "CreateUserPoolClient", "DeleteUserPoolClient", "DescribeUserPoolClient", "UpdateUserPoolClient", "ListUserPoolClients", "AdminConfirmSignUp", "AdminCreateUser", "AdminDeleteUser", "AdminGetUser", "AdminInitiateAuth", "AdminUpdateUserAttributes", "ListUsers":
		id := memberValue(ctx, "UserPoolId")
		if id == "" {
			// Unauthenticated/self-service operations carry only ClientId or
			// none; no user-pool resource can be derived from the request.
			return nil, true
		}
		if isARN(id) {
			add(id, "userpool")
		} else {
			add(fmt.Sprintf("arn:%s:cognito-idp:%s:%s:userpool/%s", part, region, account, id), "userpool")
		}
		return dedupeResources(out), true
	case "SignUp", "ConfirmSignUp", "InitiateAuth", "RespondToAuthChallenge", "ForgotPassword", "ConfirmForgotPassword", "ResendConfirmationCode":
		// These self-service operations are marked no-auth by the operation
		// table (or resolve against a client id only); keep the wildcard
		// fallback where the table has no resource.
		return nil, true
	}
	out = append(out, genericResources(ctx)...)
	return dedupeResources(out), true
}

func hookCognitoIdentity(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	var out []ResolvedResource
	add := func(arn, typ string) { addARN(&out, arn, typ, "cognito-identity") }
	poolID := memberValue(ctx, "IdentityPoolId", "IdentityPoolID")
	if ctx.Operation == "CreateIdentityPool" {
		// The service authorization reference authorizes CreateIdentityPool on *.
		return nil, true
	}
	if ctx.Operation == "ListIdentityPools" || ctx.Operation == "GetId" || ctx.Operation == "GetCredentialsForIdentity" || ctx.Operation == "GetOpenIdToken" {
		if ctx.Operation != "ListIdentityPools" && poolID != "" {
			if isARN(poolID) {
				add(poolID, "identitypool")
			} else {
				add(fmt.Sprintf("arn:%s:cognito-identity:%s:%s:identitypool/%s", part, region, account, poolID), "identitypool")
			}
			return dedupeResources(out), true
		}
		return nil, true
	}
	if poolID != "" {
		if isARN(poolID) {
			add(poolID, "identitypool")
		} else {
			add(fmt.Sprintf("arn:%s:cognito-identity:%s:%s:identitypool/%s", part, region, account, poolID), "identitypool")
		}
		return dedupeResources(out), true
	}
	return nil, true
}

// ─── SES ──────────────────────────────────────────────────────────────────────

func sesIdentityValue(source string) string {
	source = strings.TrimSpace(source)
	if i := strings.LastIndexByte(source, '<'); i >= 0 && strings.HasSuffix(source, ">") {
		source = strings.TrimSpace(source[i+1 : len(source)-1])
	}
	if at := strings.LastIndexByte(source, '@'); at > 0 {
		return source
	}
	return source
}

func hookSES(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	var out []ResolvedResource
	add := func(arn, typ string) { addARN(&out, arn, typ, "ses") }
	switch ctx.Operation {
	case "SendEmail", "SendRawEmail", "SendBulkTemplatedEmail":
		source := memberValue(ctx, "Source")
		identity := sesIdentityValue(source)
		if identity != "" {
			add(fmt.Sprintf("arn:%s:ses:%s:%s:identity/%s", part, region, account, identity), "identity")
		}
		for _, cs := range memberValues(ctx, "ConfigurationSetName") {
			if cs != "" {
				add(fmt.Sprintf("arn:%s:ses:%s:%s:configuration-set/%s", part, region, account, cs), "configuration-set")
			}
		}
		for _, tmpl := range memberValues(ctx, "Template", "TemplateName") {
			if isARN(tmpl) {
				add(tmpl, "template")
			} else if tmpl != "" {
				add(fmt.Sprintf("arn:%s:ses:%s:%s:template/%s", part, region, account, tmpl), "template")
			}
		}
		if tmplArn := memberValue(ctx, "TemplateArn"); isARN(tmplArn) {
			add(tmplArn, "template")
		}
		return dedupeResources(out), true
	case "VerifyEmailIdentity", "VerifyDomainIdentity", "ListIdentities", "DeleteIdentity", "GetIdentityVerificationAttributes", "GetSendQuota", "GetSendStatistics":
		return nil, true
	}
	return nil, true
}

// ─── ECR ──────────────────────────────────────────────────────────────────────

func hookECRSweep(ctx ResourceContext) ([]ResolvedResource, bool) {
	if len(ctx.Mapping.ResourceTypes) == 0 && len(ctx.Mapping.Resources) == 0 {
		return nil, true
	}
	part, region, account := requestTriple(ctx)
	if rid := rawParamString(ctx.Members, "registryId", "RegistryId"); len(rid) == 12 {
		account = rid
	}
	var out []ResolvedResource
	add := func(arn, typ string) { addARN(&out, arn, typ, "ecr") }
	switch ctx.Operation {
	case "TagResource", "UntagResource", "ListTagsForResource":
		arn := rawParamString(ctx.Members, "resourceArn", "ResourceArn")
		if isARN(arn) {
			add(arn, "repository")
			return dedupeResources(out), true
		}
		return nil, false
	}
	vals := memberValues(ctx, "repositoryName", "RepositoryName")
	vals = append(vals, rawListParam(ctx.Members, "repositoryNames")...)
	vals = dedupeStrings(vals)
	if len(vals) == 0 {
		return nil, false
	}
	for _, v := range vals {
		if isARN(v) {
			add(v, "repository")
		} else if v != "" {
			add(fmt.Sprintf("arn:%s:ecr:%s:%s:repository/%s", part, region, account, v), "repository")
		}
	}
	if len(out) == 0 {
		return nil, false
	}
	return dedupeResources(out), true
}

// ─── ElastiCache ──────────────────────────────────────────────────────────────

func hookElastiCache(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	var out []ResolvedResource
	add := func(arn, typ string) { addARN(&out, arn, typ, "elasticache") }
	mk := func(typ, name string) string {
		if name == "" {
			return ""
		}
		if isARN(name) {
			return name
		}
		switch typ {
		case "cluster":
			return fmt.Sprintf("arn:%s:elasticache:%s:%s:cluster:%s", part, region, account, name)
		case "replicationgroup":
			return fmt.Sprintf("arn:%s:elasticache:%s:%s:replicationgroup:%s", part, region, account, name)
		case "subnetgroup":
			return fmt.Sprintf("arn:%s:elasticache:%s:%s:subnetgroup:%s", part, region, account, name)
		case "parametergroup":
			return fmt.Sprintf("arn:%s:elasticache:%s:%s:parametergroup:%s", part, region, account, name)
		case "snapshot":
			return fmt.Sprintf("arn:%s:elasticache:%s:%s:snapshot:%s", part, region, account, name)
		case "securitygroup":
			return fmt.Sprintf("arn:%s:elasticache:%s:%s:securitygroup:%s", part, region, account, name)
		case "user":
			return fmt.Sprintf("arn:%s:elasticache:%s:%s:user:%s", part, region, account, name)
		case "usergroup":
			return fmt.Sprintf("arn:%s:elasticache:%s:%s:usergroup:%s", part, region, account, name)
		case "globalreplicationgroup":
			return fmt.Sprintf("arn:%s:elasticache:%s::globalreplicationgroup:%s", part, account, name)
		}
		return ""
	}
	addIf := func(typ, name string) {
		if arn := mk(typ, name); arn != "" {
			add(arn, typ)
		}
	}
	switch ctx.Operation {
	case "AddTagsToResource", "RemoveTagsFromResource", "ListTagsForResource":
		arn := rawParamString(ctx.Members, "ResourceName")
		if isARN(arn) {
			typ := "resource"
			if parsed, err := parseARN(arn); err == nil {
				if i := strings.IndexAny(parsed.resource, ":/"); i >= 0 {
					typ = parsed.resource[:i]
				}
			}
			add(arn, typ)
			return dedupeResources(out), true
		}
		return nil, false
	case "CreateCacheCluster", "DeleteCacheCluster", "DescribeCacheClusters", "ModifyCacheCluster", "RebootCacheCluster":
		if id := memberValue(ctx, "CacheClusterId"); id != "" {
			addIf("cluster", id)
		}
		if ctx.Operation == "CreateCacheCluster" || ctx.Operation == "ModifyCacheCluster" {
			for _, v := range memberValues(ctx, "CacheParameterGroupName", "CacheParameterGroupName[]") {
				addIf("parametergroup", v)
			}
			for _, v := range memberValues(ctx, "CacheSubnetGroupName") {
				addIf("subnetgroup", v)
			}
			for _, v := range rawListParam(ctx.Members, "CacheSecurityGroupNames", "CacheSecurityGroupName") {
				addIf("securitygroup", v)
			}
			for _, v := range memberValues(ctx, "ReplicationGroupId") {
				addIf("replicationgroup", v)
			}
			for _, v := range rawListParam(ctx.Members, "SnapshotArns", "SnapshotName") {
				if isARN(v) {
					add(v, "snapshot")
				} else if v != "" {
					addIf("snapshot", v)
				}
			}
		}
		// Final snapshots are companion resources (elasticache:CreateSnapshot).
		if len(out) > 0 {
			return dedupeResources(out), true
		}
		return nil, true
	case "CreateReplicationGroup", "DescribeReplicationGroups", "ModifyReplicationGroup", "DeleteReplicationGroup":
		if id := memberValue(ctx, "ReplicationGroupId"); id != "" {
			addIf("replicationgroup", id)
		}
		if ctx.Operation == "CreateReplicationGroup" || ctx.Operation == "ModifyReplicationGroup" {
			for _, v := range memberValues(ctx, "CacheParameterGroupName") {
				addIf("parametergroup", v)
			}
			for _, v := range memberValues(ctx, "CacheSubnetGroupName") {
				addIf("subnetgroup", v)
			}
			for _, v := range rawListParam(ctx.Members, "CacheSecurityGroupNames", "CacheSecurityGroupName") {
				addIf("securitygroup", v)
			}
			for _, v := range rawListParam(ctx.Members, "UserGroupIds", "UserGroupIdsToAdd", "UserGroupIdsToRemove") {
				addIf("usergroup", v)
			}
			for _, v := range rawListParam(ctx.Members, "SnapshotArns", "SnapshotName") {
				if isARN(v) {
					add(v, "snapshot")
				} else if v != "" {
					addIf("snapshot", v)
				}
			}
			if g := memberValue(ctx, "GlobalReplicationGroupId"); g != "" {
				addIf("globalreplicationgroup", g)
			}
		}
		// Final snapshots are companion resources (elasticache:CreateSnapshot).
		if len(out) > 0 {
			return dedupeResources(out), true
		}
		return nil, true
	case "CreateCacheSubnetGroup", "DescribeCacheSubnetGroups", "ModifyCacheSubnetGroup", "DeleteCacheSubnetGroup":
		if name := memberValue(ctx, "CacheSubnetGroupName"); name != "" {
			addIf("subnetgroup", name)
		}
		return dedupeResources(out), len(out) > 0
	case "CreateCacheParameterGroup", "DescribeCacheParameterGroups", "DeleteCacheParameterGroup":
		if name := memberValue(ctx, "CacheParameterGroupName"); name != "" {
			addIf("parametergroup", name)
		}
		return dedupeResources(out), len(out) > 0
	}
	out = append(out, genericResources(ctx)...)
	return dedupeResources(out), true
}

// ─── EMR / EMR Containers ─────────────────────────────────────────────────────

func hookEMR(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	var out []ResolvedResource
	add := func(arn, typ string) { addARN(&out, arn, typ, "emr") }
	clusterIDs := rawListParam(ctx.Members, "ClusterId", "ClusterIds", "JobFlowId", "JobFlowIds", "ResourceId")
	if len(clusterIDs) == 0 {
		clusterIDs = memberValues(ctx, "ClusterId", "JobFlowId", "ResourceId")
	}
	switch ctx.Operation {
	case "ListClusters", "GetBlockPublicAccessConfiguration", "PutBlockPublicAccessConfiguration", "CreateSecurityConfiguration", "DeleteSecurityConfiguration", "DescribeSecurityConfiguration", "ListSecurityConfigurations":
		return nil, true
	case "AddTags", "RemoveTags":
		id := memberValue(ctx, "ResourceId")
		if isARN(id) {
			typ := "resource"
			if parsed, err := parseARN(id); err == nil {
				if i := strings.IndexAny(parsed.resource, ":/"); i >= 0 {
					typ = parsed.resource[:i]
				}
			}
			add(id, typ)
			return dedupeResources(out), true
		}
		if id != "" {
			add(fmt.Sprintf("arn:%s:elasticmapreduce:%s:%s:cluster/%s", part, region, account, id), "cluster")
			return dedupeResources(out), true
		}
		return nil, false
	}
	for _, id := range clusterIDs {
		if id == "" {
			continue
		}
		if isARN(id) {
			add(id, "cluster")
		} else {
			add(fmt.Sprintf("arn:%s:elasticmapreduce:%s:%s:cluster/%s", part, region, account, id), "cluster")
		}
	}
	if len(out) > 0 {
		return dedupeResources(out), true
	}
	if ctx.Operation == "RunJobFlow" {
		return nil, true
	}
	out = append(out, genericResources(ctx)...)
	return dedupeResources(out), len(out) > 0
}

func emrContainersTypeFromARN(arn string) string {
	parsed, err := parseARN(arn)
	if err != nil {
		return "resource"
	}
	res := parsed.resource
	switch {
	case strings.Contains(res, "/jobruns/"):
		return "jobRun"
	case strings.Contains(res, "/endpoints/"):
		return "managedEndpoint"
	case strings.HasPrefix(strings.TrimPrefix(res, "/"), "virtualclusters/"):
		return "virtualCluster"
	case strings.HasPrefix(strings.TrimPrefix(res, "/"), "jobtemplates/"):
		return "jobTemplate"
	case strings.HasPrefix(strings.TrimPrefix(res, "/"), "securityconfigurations/"):
		return "securityConfiguration"
	}
	return "resource"
}

func hookEMRContainers(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	var out []ResolvedResource
	add := func(arn, typ string) { addARN(&out, arn, typ, "emr-containers") }
	switch ctx.Operation {
	case "TagResource", "UntagResource", "ListTagsForResource":
		arn := rawParamString(ctx.Members, "resourceArn", "ResourceArn")
		if isARN(arn) {
			add(arn, emrContainersTypeFromARN(arn))
			return dedupeResources(out), true
		}
		return nil, false
	case "CreateVirtualCluster", "ListVirtualClusters", "CreateJobTemplate", "CreateSecurityConfiguration", "ListJobTemplates", "ListSecurityConfigurations":
		// Create operations for these resource types are authorized on * by
		// the service authorization reference.
		return nil, true
	case "DescribeVirtualCluster", "DeleteVirtualCluster":
		if id := memberValue(ctx, "id", "virtualClusterId"); id != "" {
			add(fmt.Sprintf("arn:%s:emr-containers:%s:%s:/virtualclusters/%s", part, region, account, id), "virtualCluster")
		}
		return dedupeResources(out), true
	case "ListJobRuns", "ListManagedEndpoints", "StartJobRun", "CreateManagedEndpoint":
		if vc := memberValue(ctx, "virtualClusterId", "virtualClusterIdentifier"); vc != "" {
			add(fmt.Sprintf("arn:%s:emr-containers:%s:%s:/virtualclusters/%s", part, region, account, vc), "virtualCluster")
		}
		// Job templates named by StartJobRun are companion resources
		// (DescribeJobTemplate), not primary StartJobRun resources.
		return dedupeResources(out), len(out) > 0
	case "DescribeJobRun", "CancelJobRun":
		if vc := memberValue(ctx, "virtualClusterId"); vc != "" && memberValue(ctx, "id") != "" {
			add(fmt.Sprintf("arn:%s:emr-containers:%s:%s:/virtualclusters/%s/jobruns/%s", part, region, account, vc, memberValue(ctx, "id")), "jobRun")
			return dedupeResources(out), true
		}
		return nil, false
	case "DescribeJobTemplate", "DeleteJobTemplate":
		if id := memberValue(ctx, "id"); id != "" {
			add(fmt.Sprintf("arn:%s:emr-containers:%s:%s:/jobtemplates/%s", part, region, account, id), "jobTemplate")
			return dedupeResources(out), true
		}
		return nil, false
	case "DescribeManagedEndpoint", "DeleteManagedEndpoint":
		if vc := memberValue(ctx, "virtualClusterId"); vc != "" {
			if ep := memberValue(ctx, "id", "endpointIdentifier"); ep != "" {
				add(fmt.Sprintf("arn:%s:emr-containers:%s:%s:/virtualclusters/%s/endpoints/%s", part, region, account, vc, ep), "managedEndpoint")
				return dedupeResources(out), true
			}
		}
		return nil, false
	case "GetManagedEndpointSessionCredentials":
		vc := memberValue(ctx, "virtualClusterIdentifier", "virtualClusterId")
		ep := memberValue(ctx, "endpointIdentifier", "id")
		if vc != "" && ep != "" {
			add(fmt.Sprintf("arn:%s:emr-containers:%s:%s:/virtualclusters/%s/endpoints/%s", part, region, account, vc, ep), "managedEndpoint")
			return dedupeResources(out), true
		}
		return nil, false
	case "DescribeSecurityConfiguration", "DeleteSecurityConfiguration":
		if id := memberValue(ctx, "id"); id != "" {
			add(fmt.Sprintf("arn:%s:emr-containers:%s:%s:/securityconfigurations/%s", part, region, account, id), "securityConfiguration")
			return dedupeResources(out), true
		}
		return nil, false
	}
	out = append(out, genericResources(ctx)...)
	return dedupeResources(out), len(out) > 0
}

// ─── Firehose ─────────────────────────────────────────────────────────────────

func hookFirehose(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	var out []ResolvedResource
	name := memberValue(ctx, "DeliveryStreamName")
	if ctx.Operation == "ListDeliveryStreams" {
		return nil, true
	}
	if name == "" {
		return nil, true
	}
	if isARN(name) {
		addARN(&out, name, "deliverystream", "firehose")
	} else {
		addARN(&out, fmt.Sprintf("arn:%s:firehose:%s:%s:deliverystream/%s", part, region, account, name), "deliverystream", "firehose")
	}
	return dedupeResources(out), true
}

// ─── Athena ───────────────────────────────────────────────────────────────────

func hookAthena(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	var out []ResolvedResource
	add := func(arn, typ string) { addARN(&out, arn, typ, "athena") }
	switch ctx.Operation {
	case "TagResource", "UntagResource", "ListTagsForResource":
		arn := rawParamString(ctx.Members, "ResourceARN", "ResourceArn", "resourceArn")
		if isARN(arn) {
			typ := "resource"
			if parsed, err := parseARN(arn); err == nil {
				if i := strings.IndexAny(parsed.resource, "/:"); i >= 0 {
					typ = parsed.resource[:i]
				}
			}
			add(arn, typ)
			return dedupeResources(out), true
		}
		return nil, false
	case "ListWorkGroups", "ListDataCatalogs":
		return nil, true
	case "CreateWorkGroup":
		if name := memberValue(ctx, "Name"); name != "" {
			add(fmt.Sprintf("arn:%s:athena:%s:%s:workgroup/%s", part, region, account, name), "workgroup")
		} else {
			add(fmt.Sprintf("arn:%s:athena:%s:%s:workgroup/*", part, region, account), "workgroup")
		}
		return dedupeResources(out), true
	case "GetWorkGroup", "UpdateWorkGroup", "DeleteWorkGroup":
		if name := memberValue(ctx, "WorkGroup"); name != "" {
			add(fmt.Sprintf("arn:%s:athena:%s:%s:workgroup/%s", part, region, account, name), "workgroup")
		}
		return dedupeResources(out), len(out) > 0
	case "StartQueryExecution":
		name := memberValue(ctx, "WorkGroup")
		if name == "" {
			name = "primary"
		}
		add(fmt.Sprintf("arn:%s:athena:%s:%s:workgroup/%s", part, region, account, name), "workgroup")
		return dedupeResources(out), true
	case "BatchGetQueryExecution", "GetQueryExecution", "GetQueryResults", "StopQueryExecution", "ListQueryExecutions":
		if name := memberValue(ctx, "WorkGroup"); name != "" {
			add(fmt.Sprintf("arn:%s:athena:%s:%s:workgroup/%s", part, region, account, name), "workgroup")
			return dedupeResources(out), true
		}
		// Query executions resolve to their workgroup server-side; the request
		// carries only the execution id. Use the workgroup family wildcard
		// rather than fabricating a particular workgroup.
		add(fmt.Sprintf("arn:%s:athena:%s:%s:workgroup/*", part, region, account), "workgroup")
		return dedupeResources(out), true
	case "GetDataCatalog":
		if name := memberValue(ctx, "Name", "DataCatalogName"); name != "" {
			add(fmt.Sprintf("arn:%s:athena:%s:%s:datacatalog/%s", part, region, account, name), "datacatalog")
			return dedupeResources(out), true
		}
	case "GetDatabase", "ListDatabases", "GetTableMetadata", "ListTableMetadata":
		name := memberValue(ctx, "CatalogName", "DataCatalogName")
		if name == "" {
			name = "AwsDataCatalog"
		}
		add(fmt.Sprintf("arn:%s:athena:%s:%s:datacatalog/%s", part, region, account, name), "datacatalog")
		return dedupeResources(out), true
	}
	out = append(out, genericResources(ctx)...)
	return dedupeResources(out), len(out) > 0
}

// ─── Backup ───────────────────────────────────────────────────────────────────

func backupTypeFromARN(arn string) string {
	parsed, err := parseARN(arn)
	if err != nil {
		return "resource"
	}
	res := parsed.resource
	if i := strings.IndexAny(res, ":/"); i >= 0 {
		res = res[:i]
	}
	switch res {
	case "backup-vault", "backup-plan", "accesspoint", "framework", "legal-hold", "report-plan", "restore-testing-plan", "tiering-configuration":
		return res
	}
	return res
}

func hookBackup(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	var out []ResolvedResource
	add := func(arn, typ string) { addARN(&out, arn, typ, "backup") }
	switch ctx.Operation {
	case "ListTags", "TagResource", "UntagResource":
		arn := rawParamString(ctx.Members, "ResourceArn", "resourceArn")
		if isARN(arn) {
			add(arn, backupTypeFromARN(arn))
			return dedupeResources(out), true
		}
		return nil, false
	case "CreateBackupVault", "DescribeBackupVault", "DeleteBackupVault", "DeleteBackupVaultAccessPolicy", "DeleteBackupVaultLockConfiguration", "DeleteBackupVaultNotifications", "GetBackupVaultAccessPolicy", "GetBackupVaultNotifications", "PutBackupVaultAccessPolicy", "PutBackupVaultLockConfiguration", "PutBackupVaultNotifications":
		if name := memberValue(ctx, "BackupVaultName"); name != "" {
			add(fmt.Sprintf("arn:%s:backup:%s:%s:backup-vault:%s", part, region, account, name), "backupVault")
			return dedupeResources(out), true
		}
		return nil, false
	case "CreateBackupPlan":
		add(fmt.Sprintf("arn:%s:backup:%s:%s:backup-plan:*", part, region, account), "backupPlan")
		return dedupeResources(out), true
	case "CreateBackupSelection", "DeleteBackupPlan", "DeleteBackupSelection", "GetBackupPlan", "GetBackupSelection", "ListBackupSelections", "UpdateBackupPlan":
		if id := memberValue(ctx, "BackupPlanId"); id != "" {
			if isARN(id) {
				add(id, "backupPlan")
			} else {
				add(fmt.Sprintf("arn:%s:backup:%s:%s:backup-plan:%s", part, region, account, id), "backupPlan")
			}
			return dedupeResources(out), true
		}
		return nil, false
	case "ListBackupPlans", "ListBackupVaults", "DescribeGlobalSettings", "DescribeRegionSettings", "UpdateGlobalSettings", "UpdateRegionSettings":
		return nil, true
	}
	out = append(out, genericResources(ctx)...)
	return dedupeResources(out), len(out) > 0
}

// ─── Config ───────────────────────────────────────────────────────────────────

func hookConfig(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	var out []ResolvedResource
	add := func(arn, typ string) { addARN(&out, arn, typ, "config") }
	ruleName := memberValue(ctx, "ConfigRuleName")
	if ruleName == "" {
		ruleName = memberValue(ctx, "ConfigRule.ConfigRuleName")
	}
	ruleID := memberValue(ctx, "ConfigRule.ConfigRuleId")
	if ruleArn := memberValue(ctx, "ConfigRule.ConfigRuleArn"); isARN(ruleArn) {
		add(ruleArn, "ConfigRule")
		return dedupeResources(out), true
	}
	switch ctx.Operation {
	case "PutConfigRule", "DeleteConfigRule", "GetComplianceDetailsByConfigRule":
		if ruleName != "" {
			add(fmt.Sprintf("arn:%s:config:%s:%s:config-rule/config-rule-%s", part, region, account, ruleName), "ConfigRule")
		} else if ruleID != "" {
			id := ruleID
			if !strings.HasPrefix(id, "config-rule-") {
				id = "config-rule-" + id
			}
			add(fmt.Sprintf("arn:%s:config:%s:%s:config-rule/%s", part, region, account, id), "ConfigRule")
		}
		return dedupeResources(out), len(out) > 0
	case "DescribeConfigRules", "DescribeConfigRuleEvaluationStatus", "DescribeConfigurationRecorders", "DescribeConfigurationRecorderStatus", "DescribeDeliveryChannels", "DescribeDeliveryChannelStatus", "PutDeliveryChannel":
		return nil, true
	case "PutConfigurationRecorder":
		name := memberValue(ctx, "ConfigurationRecorder.name", "ConfigurationRecorderName", "name")
		if name == "" {
			name = "default"
		}
		add(fmt.Sprintf("arn:%s:config:%s:%s:configuration-recorder/%s/*", part, region, account, name), "ConfigurationRecorder")
		return dedupeResources(out), true
	case "StartConfigurationRecorder", "StopConfigurationRecorder":
		name := memberValue(ctx, "ConfigurationRecorderName")
		if name == "" {
			name = "default"
		}
		add(fmt.Sprintf("arn:%s:config:%s:%s:configuration-recorder/%s/*", part, region, account, name), "ConfigurationRecorder")
		return dedupeResources(out), true
	}
	out = append(out, genericResources(ctx)...)
	return dedupeResources(out), len(out) > 0
}

// ─── Resource Groups / Resource Groups Tagging ────────────────────────────────

func hookResourceGroups(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	var out []ResolvedResource
	add := func(arn, typ string) { addARN(&out, arn, typ, "resource-groups") }
	switch ctx.Operation {
	case "CreateGroup":
		// The service authorization reference authorizes CreateGroup on *.
		return nil, true
	case "DeleteGroup", "GetGroup", "UpdateGroup":
		name := memberValue(ctx, "Name", "Group", "GroupName")
		if name == "" && ctx.Request != nil {
			// /groups/{GroupName}
			trimmed := strings.TrimPrefix(ctx.Request.Path, "/groups/")
			if i := strings.IndexByte(trimmed, '/'); i >= 0 {
				trimmed = trimmed[:i]
			}
			if trimmed != "" && !strings.HasPrefix(ctx.Request.Path, "/resources/") {
				name = trimmed
			}
		}
		if name != "" {
			add(fmt.Sprintf("arn:%s:resource-groups:%s:%s:group/%s", part, region, account, name), "group")
			return dedupeResources(out), true
		}
		return nil, false
	case "Tag", "Untag", "GetTags":
		arn := rawParamString(ctx.Members, "Arn", "arn")
		if arn == "" && ctx.Request != nil {
			trimmed := strings.TrimPrefix(ctx.Request.Path, "/resources/")
			if idx := strings.LastIndex(trimmed, "/tags"); idx >= 0 {
				arn = trimmed[:idx]
			} else {
				arn = trimmed
			}
			if decoded, err := url.PathUnescape(arn); err == nil {
				arn = decoded
			}
		}
		if isARN(arn) {
			add(arn, "group")
			return dedupeResources(out), true
		}
		if arn != "" {
			add(fmt.Sprintf("arn:%s:resource-groups:%s:%s:group/%s", part, region, account, arn), "group")
			return dedupeResources(out), true
		}
		return nil, false
	case "ListGroups":
		return nil, true
	}
	return nil, true
}

func hookTagging(ctx ResourceContext) ([]ResolvedResource, bool) {
	var out []ResolvedResource
	switch ctx.Operation {
	case "TagResources", "UntagResources":
		arns := rawListParam(ctx.Members, "ResourceARNList", "ResourceArnList")
		if len(arns) == 0 {
			arns = memberValues(ctx, "ResourceARNList[]", "ResourceARNList")
		}
		for _, arn := range arns {
			if isARN(arn) {
				typ := "*"
				if parsed, err := parseARN(arn); err == nil {
					typ = parsed.service
				}
				addARN(&out, arn, typ, "tag")
			}
		}
		if len(out) > 0 {
			return dedupeResources(out), true
		}
		return nil, true
	case "GetResources":
		if arns := rawListParam(ctx.Members, "ResourceARNList"); len(arns) > 0 {
			for _, arn := range arns {
				if isARN(arn) {
					addARN(&out, arn, "*", "tag")
				}
			}
			if len(out) > 0 {
				return dedupeResources(out), true
			}
		}
		return nil, true
	default:
		return nil, true
	}
}

// ─── ACM / ACM PCA ────────────────────────────────────────────────────────────

func hookACM(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	var out []ResolvedResource
	add := func(arn, typ string) { addARN(&out, arn, typ, "acm") }
	switch ctx.Operation {
	case "RequestCertificate":
		// The service authorization reference authorizes RequestCertificate on *.
		return nil, true
	case "ListCertificates":
		return nil, true
	case "ImportCertificate":
		if arn := memberValue(ctx, "CertificateArn"); arn != "" {
			if isARN(arn) {
				add(arn, "certificate")
			} else {
				add(fmt.Sprintf("arn:%s:acm:%s:%s:certificate/%s", part, region, account, arn), "certificate")
			}
		} else {
			add(fmt.Sprintf("arn:%s:acm:%s:%s:certificate/*", part, region, account), "certificate")
		}
		return dedupeResources(out), true
	case "AddTagsToCertificate", "DeleteCertificate", "DescribeCertificate", "ListTagsForCertificate", "RemoveTagsFromCertificate", "RenewCertificate":
		if arn := memberValue(ctx, "CertificateArn"); arn != "" {
			if isARN(arn) {
				add(arn, "certificate")
			} else {
				add(fmt.Sprintf("arn:%s:acm:%s:%s:certificate/%s", part, region, account, arn), "certificate")
			}
			return dedupeResources(out), true
		}
		return nil, false
	}
	out = append(out, genericResources(ctx)...)
	return dedupeResources(out), len(out) > 0
}

func hookACMPCA(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	var out []ResolvedResource
	add := func(arn, typ string) { addARN(&out, arn, typ, "acm-pca") }
	switch ctx.Operation {
	case "CreateCertificateAuthority":
		// The service authorization reference authorizes CreateCertificateAuthority on *.
		return nil, true
	case "ListCertificateAuthorities":
		return nil, true
	default:
		arn := memberValue(ctx, "CertificateAuthorityArn")
		if arn == "" {
			arn = memberValue(ctx, "ResourceArn")
		}
		if arn == "" {
			arn = memberValue(ctx, "Arn")
		}
		if arn != "" {
			if isARN(arn) {
				add(arn, "certificate-authority")
			} else {
				add(fmt.Sprintf("arn:%s:acm-pca:%s:%s:certificate-authority/%s", part, region, account, arn), "certificate-authority")
			}
			return dedupeResources(out), true
		}
		return nil, false
	}
}

// ─── ELBv2 ────────────────────────────────────────────────────────────────────

func elbv2TypeFromARN(arn string) string {
	parsed, err := parseARN(arn)
	if err != nil {
		return "loadbalancer"
	}
	res := parsed.resource
	switch {
	case strings.HasPrefix(res, "loadbalancer/"):
		return "loadbalancer"
	case strings.HasPrefix(res, "listener-rule/"):
		return "listener-rule"
	case strings.HasPrefix(res, "listener/"):
		return "listener"
	case strings.HasPrefix(res, "targetgroup/"):
		return "targetgroup"
	case strings.HasPrefix(res, "truststore/"):
		return "truststore"
	}
	return "loadbalancer"
}

func hookELBv2(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	var out []ResolvedResource
	add := func(arn, typ string) { addARN(&out, arn, typ, "elasticloadbalancing") }
	addRaw := func(v, defType string) {
		v = strings.TrimSpace(v)
		if v == "" {
			return
		}
		if isARN(v) {
			add(v, elbv2TypeFromARN(v))
		}
	}
	switch ctx.Operation {
	case "AddTags", "RemoveTags":
		for _, arn := range rawListParam(ctx.Members, "ResourceArns", "ResourceArn") {
			addRaw(arn, "")
		}
		return dedupeResources(out), len(out) > 0
	case "DescribeTags", "DescribeListeners", "DescribeLoadBalancers", "DescribeLoadBalancerAttributes", "DescribeTargetGroups", "DescribeTargetHealth":
		// The service authorization reference authorizes these describe
		// operations on *.
		return nil, true
	case "CreateLoadBalancer":
		name := memberValue(ctx, "Name")
		if name != "" {
			lbType := memberValue(ctx, "Type")
			if lbType == "" {
				lbType = "application"
			}
			prefix := "app"
			switch strings.ToLower(lbType) {
			case "network":
				prefix = "net"
			case "gateway":
				prefix = "gwy"
			}
			// Provider ARN form: loadbalancer/<type>/<name>/<hash>.
			add(fmt.Sprintf("arn:%s:elasticloadbalancing:%s:%s:loadbalancer/%s/%s/*", part, region, account, prefix, name), "loadbalancer")
		}
		return dedupeResources(out), len(out) > 0
	case "DeleteLoadBalancer", "ModifyLoadBalancerAttributes", "CreateListener":
		for _, arn := range rawListParam(ctx.Members, "LoadBalancerArn", "LoadBalancerArns") {
			addRaw(arn, "loadbalancer")
		}
		return dedupeResources(out), len(out) > 0
	case "DeleteListener":
		for _, arn := range rawListParam(ctx.Members, "ListenerArn", "ListenerArns") {
			addRaw(arn, "listener")
		}
		return dedupeResources(out), len(out) > 0
	case "CreateTargetGroup":
		if name := memberValue(ctx, "Name"); name != "" {
			add(fmt.Sprintf("arn:%s:elasticloadbalancing:%s:%s:targetgroup/%s/*", part, region, account, name), "targetgroup")
		}
		return dedupeResources(out), len(out) > 0
	case "DeleteTargetGroup", "RegisterTargets", "DeregisterTargets":
		for _, arn := range rawListParam(ctx.Members, "TargetGroupArn", "TargetGroupArns") {
			addRaw(arn, "targetgroup")
		}
		return dedupeResources(out), len(out) > 0
	}
	return nil, true
}

// ─── Lake Formation ───────────────────────────────────────────────────────────

func hookLakeFormation(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	catAccount := account
	if catalogID := rawParamString(ctx.Members, "CatalogId", "catalogId"); catalogID != "" {
		if isARN(catalogID) {
			if parsed, err := parseARN(catalogID); err == nil && parsed.account != "" {
				catAccount = parsed.account
			}
		} else if looksLikeAccountID(catalogID) {
			catAccount = catalogID
		}
	}
	// Lake Formation's data lake settings are account-level catalog
	// configuration; the catalog ARN is the account catalog.
	arn := fmt.Sprintf("arn:%s:lakeformation:%s:%s:catalog", part, region, catAccount)
	return []ResolvedResource{res(arn, "catalog", "lakeformation")}, true
}

// ─── CloudFormation ───────────────────────────────────────────────────────────

func hookCloudFormation(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	var out []ResolvedResource
	add := func(arn, typ string) { addARN(&out, arn, typ, "cloudformation") }
	switch ctx.Operation {
	case "ListStacks", "ValidateTemplate":
		return nil, true
	}
	stack := memberValue(ctx, "StackName")
	if stack == "" {
		return nil, true
	}
	if isARN(stack) {
		add(stack, "stack")
	} else {
		add(fmt.Sprintf("arn:%s:cloudformation:%s:%s:stack/%s/*", part, region, account, stack), "stack")
	}
	return dedupeResources(out), true
}
