// Package compute implements the EC2 and VPC provider (ComputeProvider).
package compute

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"jaiscloud/internal/aws/identity"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/pagination"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

// ComputeProvider handles EC2 instances, VPC networking, security groups, and key pairs.
type ComputeProvider struct {
	resources store.ResourceStore
	accountID string
	region    string
	// sgMu serialises security-group read-modify-write cycles. Terraform
	// applies a security group and its standalone rule resources concurrently;
	// without this, a revoke of the default egress rule can overwrite a rule
	// added by the standalone resource (a lost update).
	sgMu sync.Mutex

	// Virtual-time state for synthetic instance state-transition timers. All
	// fields are zero/nil in default wall mode.
	vtMu       sync.Mutex
	vt         *virtualtime.Client
	guard      *virtualtime.EffectBoundary
	timers     map[string]instanceTimerState
	instTimers map[string]string
	handled    map[string]virtualtime.WakeResult
	handledSeq []string
	timerGen   uint64
	wakeMu     sync.Mutex
}

func New(resources store.ResourceStore, accountID, region string) *ComputeProvider {
	p := &ComputeProvider{
		resources:  resources,
		accountID:  accountID,
		region:     region,
		timers:     make(map[string]instanceTimerState),
		instTimers: make(map[string]string),
		handled:    make(map[string]virtualtime.WakeResult),
	}
	p.seedDefaultVPC(context.Background(), accountID, region)
	return p
}

// seedDefaultVPC creates or repairs the default VPC, one subnet per modelled
// availability zone, and the default security group. Each part is idempotent so
// a persistent store from an older version is repaired rather than duplicated.
func (p *ComputeProvider) seedDefaultVPC(ctx context.Context, accountID, region string) {
	acctSuffix := accountID
	if len(acctSuffix) > 8 {
		acctSuffix = acctSuffix[len(acctSuffix)-8:]
	}
	vpcID := "vpc-dflt" + acctSuffix

	var vpc ec2Vpc
	entry, err := p.resources.Get(ctx, accountID, region, rtVpc, vpcID)
	if err == nil {
		_ = json.Unmarshal(entry.Data, &vpc)
	} else {
		// Older seed versions used the same deterministic id; if a default VPC
		// exists under another id, use it instead of creating a duplicate.
		entries, _ := p.resources.List(ctx, accountID, region, rtVpc, "")
		for _, e := range entries {
			var candidate ec2Vpc
			if json.Unmarshal(e.Data, &candidate) == nil && candidate.IsDefault {
				vpc = candidate
				vpcID = candidate.VpcId
				entry = e
				break
			}
		}
	}
	if vpc.VpcId == "" {
		vpc = ec2Vpc{
			VpcId:                            vpcID,
			State:                            "available",
			CidrBlock:                        "172.31.0.0/16",
			IsDefault:                        true,
			InstanceTenancy:                  "default",
			EnableDnsSupport:                 true,
			EnableDnsHostnames:               true,
			EnableNetworkAddressUsageMetrics: false,
		}
	}
	// Repair fields older seeds left empty.
	vpc.OwnerId = accountID
	vpc.State = "available"
	vpc.CidrBlock = "172.31.0.0/16"
	vpc.IsDefault = true
	if vpc.InstanceTenancy == "" {
		vpc.InstanceTenancy = "default"
	}
	vpc.EnableDnsSupport = true
	vpc.EnableDnsHostnames = true
	data, _ := json.Marshal(vpc)
	if entry.ID == "" {
		_ = p.resources.Create(ctx, accountID, region, store.ResourceEntry{Type: rtVpc, ID: vpcID, Data: data, Seeded: true})
	} else {
		entry.Data = data
		entry.Seeded = true
		_ = p.resources.Upsert(ctx, accountID, region, entry)
	}

	zones := identity.AvailabilityZones(region)
	if len(zones) == 0 {
		zones = []string{region + "a"}
	}
	for i, az := range zones {
		subnetID := fmt.Sprintf("subnet-dflt%s%04d", acctSuffix, i+1)
		cidr := fmt.Sprintf("172.31.%d.0/20", i*16)
		subnet := ec2Subnet{
			SubnetId:                subnetID,
			VpcId:                   vpcID,
			OwnerId:                 accountID,
			CidrBlock:               cidr,
			AvailabilityZone:        az,
			AvailableIpAddressCount: 4091,
			State:                   "available",
			IsDefault:               true,
			MapPublicIpOnLaunch:     true,
		}
		sdata, _ := json.Marshal(subnet)
		existing, getErr := p.resources.Get(ctx, accountID, region, rtSubnet, subnetID)
		if getErr == nil {
			var old ec2Subnet
			_ = json.Unmarshal(existing.Data, &old)
			if existing.Seeded && (old.AvailabilityZone != az || old.CidrBlock != cidr || old.OwnerId == "") {
				existing.Data = sdata
				existing.Seeded = true
				_ = p.resources.Upsert(ctx, accountID, region, existing)
			}
			continue
		}
		_ = p.resources.Create(ctx, accountID, region, store.ResourceEntry{Type: rtSubnet, ID: subnetID, Data: sdata, Seeded: true})
	}

	// The default security group is the one named "default" in the default VPC.
	sgID := "sg-dflt" + acctSuffix
	if _, err := p.resources.Get(ctx, accountID, region, rtSecurityGroup, sgID); err != nil {
		// Reuse a "default" group that already exists under another id.
		groups, _ := p.resources.List(ctx, accountID, region, rtSecurityGroup, "")
		exists := false
		for _, e := range groups {
			var existing securityGroup
			if json.Unmarshal(e.Data, &existing) == nil && existing.GroupName == "default" && existing.VpcId == vpcID {
				exists = true
				break
			}
		}
		if !exists {
			sg := securityGroup{
				GroupId:     sgID,
				GroupName:   "default",
				Description: "default VPC security group",
				VpcId:       vpcID,
				OwnerId:     accountID,
				IngressRules: []map[string]any{{
					"IpProtocol": "-1",
					"FromPort":   "",
					"ToPort":     "",
					"UserIdGroupPairs": []map[string]any{{
						"GroupId": sgID,
						"UserId":  accountID,
					}},
				}},
				EgressRules: []map[string]any{{
					"IpProtocol": "-1",
					"FromPort":   "",
					"ToPort":     "",
					"IpRanges":   []map[string]any{{"CidrIp": "0.0.0.0/0"}},
				}},
			}
			sgData, _ := json.Marshal(sg)
			_ = p.resources.Create(ctx, accountID, region, store.ResourceEntry{Type: rtSecurityGroup, ID: sgID, Data: sgData, Seeded: true})
		}
	}

	// Default internet gateway and main route table. These make the default VPC
	// usable by clients that resolve the default network before creating
	// anything of their own.
	igwID := "igw-dflt" + acctSuffix
	if _, err := p.resources.Get(ctx, accountID, region, rtIGW, igwID); err != nil {
		igw := ec2IGW{
			InternetGatewayId: igwID,
			OwnerId:           accountID,
			Attachments:       []map[string]string{{"VpcId": vpcID, "State": "available"}},
		}
		igwData, _ := json.Marshal(igw)
		_ = p.resources.Create(ctx, accountID, region, store.ResourceEntry{Type: rtIGW, ID: igwID, Data: igwData, Seeded: true})
	}
	rtbID := "rtb-dflt" + acctSuffix
	if _, err := p.resources.Get(ctx, accountID, region, rtRouteTable, rtbID); err != nil {
		rt := ec2RouteTable{
			RouteTableId: rtbID,
			VpcId:        vpcID,
			OwnerId:      accountID,
			Routes: []map[string]any{
				{"DestinationCidrBlock": "local", "GatewayId": "local", "State": "active"},
				{"DestinationCidrBlock": "0.0.0.0/0", "GatewayId": igwID, "State": "active"},
			},
		}
		rtData, _ := json.Marshal(rt)
		_ = p.resources.Create(ctx, accountID, region, store.ResourceEntry{Type: rtRouteTable, ID: rtbID, Data: rtData, Seeded: true})
	}
}

// Reset implements admin.Resetter — reseeds the default VPC after a store wipe.
func (p *ComputeProvider) Reset(ctx context.Context) {
	if err := p.ResetVirtualState(ctx); err != nil {
		return
	}
	p.seedDefaultVPC(ctx, p.accountID, p.region)
}

// Name implements admin.PostRestoreHook.
func (p *ComputeProvider) Name() string { return "ec2-defaults" }

// OnRestore re-creates the default network after a state import.
func (p *ComputeProvider) OnRestore(ctx context.Context) error {
	p.seedDefaultVPC(ctx, p.accountID, p.region)
	return nil
}

func (p *ComputeProvider) rawRoutes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		// Instances
		"Compute.RunInstances":                   p.RunInstances,
		"Compute.DescribeInstances":              p.DescribeInstances,
		"Compute.TerminateInstances":             p.TerminateInstances,
		"Compute.StartInstances":                 p.StartInstances,
		"Compute.StopInstances":                  p.StopInstances,
		"Compute.RebootInstances":                p.RebootInstances,
		"Compute.ModifyInstanceAttribute":        p.ModifyInstanceAttribute,
		"Compute.DescribeInstanceAttribute":      p.DescribeInstanceAttribute,
		"Compute.DescribeInstanceStatus":         p.DescribeInstanceStatus,
		"Compute.AssociateIamInstanceProfile":    p.AssociateIamInstanceProfile,
		"Compute.DisassociateIamInstanceProfile": p.DisassociateIamInstanceProfile,
		// AMIs
		"Compute.DescribeImages": p.DescribeImages,
		// Security Groups
		"Compute.CreateSecurityGroup":                        p.CreateSecurityGroup,
		"Compute.DescribeSecurityGroups":                     p.DescribeSecurityGroups,
		"Compute.DeleteSecurityGroup":                        p.DeleteSecurityGroup,
		"Compute.AuthorizeSecurityGroupIngress":              p.AuthorizeSecurityGroupIngress,
		"Compute.AuthorizeSecurityGroupEgress":               p.AuthorizeSecurityGroupEgress,
		"Compute.RevokeSecurityGroupIngress":                 p.RevokeSecurityGroupIngress,
		"Compute.RevokeSecurityGroupEgress":                  p.RevokeSecurityGroupEgress,
		"Compute.DescribeSecurityGroupRules":                 p.DescribeSecurityGroupRules,
		"Compute.ModifySecurityGroupRules":                   p.ModifySecurityGroupRules,
		"Compute.UpdateSecurityGroupRuleDescriptionsIngress": p.UpdateSecurityGroupRuleDescriptionsIngress,
		"Compute.UpdateSecurityGroupRuleDescriptionsEgress":  p.UpdateSecurityGroupRuleDescriptionsEgress,
		// Key Pairs
		"Compute.CreateKeyPair":    p.CreateKeyPair,
		"Compute.DescribeKeyPairs": p.DescribeKeyPairs,
		"Compute.DeleteKeyPair":    p.DeleteKeyPair,
		"Compute.ImportKeyPair":    p.ImportKeyPair,
		// Availability Zones
		"Compute.DescribeAvailabilityZones": p.DescribeAvailabilityZones,
		// Regions
		"Compute.DescribeRegions": p.DescribeRegions,
		// VPC
		"Compute.CreateVpc":            p.CreateVpc,
		"Compute.DescribeVpcs":         p.DescribeVpcs,
		"Compute.DeleteVpc":            p.DeleteVpc,
		"Compute.DescribeVpcAttribute": p.DescribeVpcAttribute,
		"Compute.ModifyVpcAttribute":   p.ModifyVpcAttribute,
		// Subnets
		"Compute.CreateSubnet":          p.CreateSubnet,
		"Compute.DescribeSubnets":       p.DescribeSubnets,
		"Compute.DeleteSubnet":          p.DeleteSubnet,
		"Compute.ModifySubnetAttribute": p.ModifySubnetAttribute,
		// Network interfaces (empty metadata view; Terraform drains them before
		// deleting a subnet)
		"Compute.DescribeNetworkInterfaces": p.DescribeNetworkInterfaces,
		// Internet Gateways
		"Compute.CreateInternetGateway":    p.CreateInternetGateway,
		"Compute.DescribeInternetGateways": p.DescribeInternetGateways,
		"Compute.DeleteInternetGateway":    p.DeleteInternetGateway,
		"Compute.AttachInternetGateway":    p.AttachInternetGateway,
		"Compute.DetachInternetGateway":    p.DetachInternetGateway,
		// Route Tables
		"Compute.CreateRouteTable":    p.CreateRouteTable,
		"Compute.DescribeRouteTables": p.DescribeRouteTables,
		"Compute.DeleteRouteTable":    p.DeleteRouteTable,
		"Compute.CreateRoute":         p.CreateRoute,
		"Compute.DeleteRoute":         p.DeleteRoute,
		"Compute.AssociateRouteTable": p.AssociateRouteTable,
		// NAT Gateways
		"Compute.CreateNatGateway":    p.CreateNatGateway,
		"Compute.DescribeNatGateways": p.DescribeNatGateways,
		"Compute.DeleteNatGateway":    p.DeleteNatGateway,
		// Tags (14.5)
		"Compute.CreateTags":   p.CreateTags,
		"Compute.DeleteTags":   p.DeleteTags,
		"Compute.DescribeTags": p.DescribeTags,
		// VPC endpoints
		"Compute.DescribeVpcEndpointServices": p.DescribeVpcEndpointServices,
		"Compute.CreateVpcEndpoint":           p.CreateVpcEndpoint,
		"Compute.DescribeVpcEndpoints":        p.DescribeVpcEndpoints,
		"Compute.ModifyVpcEndpoint":           p.ModifyVpcEndpoint,
		"Compute.DeleteVpcEndpoints":          p.DeleteVpcEndpoints,
		"Compute.DescribePrefixLists":         p.DescribePrefixLists,
		// EBS account defaults
		"Compute.GetEbsDefaultKmsKeyId":         p.GetEbsDefaultKmsKeyId,
		"Compute.ModifyEbsDefaultKmsKeyId":      p.ModifyEbsDefaultKmsKeyId,
		"Compute.ResetEbsDefaultKmsKeyId":       p.ResetEbsDefaultKmsKeyId,
		"Compute.GetEbsEncryptionByDefault":     p.GetEbsEncryptionByDefault,
		"Compute.EnableEbsEncryptionByDefault":  p.EnableEbsEncryptionByDefault,
		"Compute.DisableEbsEncryptionByDefault": p.DisableEbsEncryptionByDefault,
	}
}

// ─── Resource types ───────────────────────────────────────────────────────────

const (
	rtInstance      = "ec2_instance"
	rtSecurityGroup = "ec2_security_group"
	rtKeyPair       = "ec2_key_pair"
	rtVpc           = "ec2_vpc"
	rtSubnet        = "ec2_subnet"
	rtIGW           = "ec2_igw"
	rtRouteTable    = "ec2_route_table"
	rtNatGateway    = "ec2_nat_gateway"
)

// tagKeyCustomID is a special tag that lets callers specify their own IDs for
// resources instead of getting random one.
const tagKeyCustomID = "_custom_id_"

// ─── ID generators ────────────────────────────────────────────────────────────

func newID(prefix string) string {
	b := make([]byte, 4)
	rand.Read(b)
	return fmt.Sprintf("%s-%08x", prefix, b)
}

// VPCExists reports whether vpcID exists in the given account and region. It
// implements the Route53 VPC reference validator.
func (p *ComputeProvider) VPCExists(ctx context.Context, account, region, vpcID string) (bool, error) {
	if vpcID == "" {
		return false, nil
	}
	if _, err := p.resources.Get(ctx, account, region, rtVpc, vpcID); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// ─── Instance metadata ────────────────────────────────────────────────────────

type ec2Instance struct {
	InstanceId             string            `json:"InstanceId"`
	ImageId                string            `json:"ImageId"`
	InstanceType           string            `json:"InstanceType"`
	KeyName                string            `json:"KeyName"`
	SubnetId               string            `json:"SubnetId"`
	VpcId                  string            `json:"VpcId"`
	SecurityGroupIds       []string          `json:"SecurityGroupIds"`
	PrivateIpAddress       string            `json:"PrivateIpAddress"`
	PrivateDnsName         string            `json:"PrivateDnsName"`
	State                  string            `json:"State"` // pending, running, stopping, stopped, terminated
	Tags                   map[string]string `json:"Tags"`
	LaunchTime             time.Time         `json:"LaunchTime"`
	UserData               string            `json:"UserData,omitempty"`
	IamInstanceProfileArn  string            `json:"IamInstanceProfileArn,omitempty"`
	IamInstanceProfileName string            `json:"IamInstanceProfileName,omitempty"`
	DisableApiTermination  bool              `json:"DisableApiTermination,omitempty"`
	LastRebootTime         string            `json:"LastRebootTime,omitempty"`
	TransitionDue          time.Time         `json:"TransitionDue,omitempty"`
}

func (p *ComputeProvider) saveInstance(ctx context.Context, account, region string, inst ec2Instance) error {
	data, _ := json.Marshal(inst)
	entry := store.ResourceEntry{Type: rtInstance, ID: inst.InstanceId, Data: data}
	return p.resources.Upsert(ctx, account, region, entry)
}

func (p *ComputeProvider) loadInstance(ctx context.Context, account, region, id string) (ec2Instance, error) {
	e, err := p.resources.Get(ctx, account, region, rtInstance, id)
	if err == store.ErrNotFound {
		return ec2Instance{}, &model.ProviderError{Code: "InvalidInstanceID.NotFound", Message: fmt.Sprintf("The instance ID '%s' does not exist", id), HTTPStatus: http.StatusBadRequest}
	}
	if err != nil {
		return ec2Instance{}, err
	}
	var inst ec2Instance
	json.Unmarshal(e.Data, &inst)
	return inst, nil
}

func instanceToWire(inst ec2Instance) map[string]any {
	sgList := make([]map[string]any, len(inst.SecurityGroupIds))
	for i, id := range inst.SecurityGroupIds {
		sgList[i] = map[string]any{"GroupId": id}
	}
	tagList := make([]map[string]any, 0, len(inst.Tags))
	for k, v := range inst.Tags {
		tagList = append(tagList, map[string]any{"Key": k, "Value": v})
	}
	w := map[string]any{
		"InstanceId":       inst.InstanceId,
		"ImageId":          inst.ImageId,
		"InstanceType":     inst.InstanceType,
		"KeyName":          inst.KeyName,
		"SubnetId":         inst.SubnetId,
		"VpcId":            inst.VpcId,
		"PrivateIpAddress": inst.PrivateIpAddress,
		"PrivateDnsName":   inst.PrivateDnsName,
		"State":            map[string]any{"Code": stateCode(inst.State), "Name": inst.State},
		"LaunchTime":       inst.LaunchTime.UTC().Format(time.RFC3339),
		"SecurityGroups":   sgList,
		"Tags":             tagList,
	}
	if inst.UserData != "" {
		w["UserData"] = inst.UserData
	}
	if inst.IamInstanceProfileArn != "" {
		w["IamInstanceProfile"] = map[string]any{"Arn": inst.IamInstanceProfileArn, "Id": newID("aipa")}
	}
	return w
}

func stateCode(state string) string {
	switch state {
	case "pending":
		return "0"
	case "running":
		return "16"
	case "shutting-down":
		return "32"
	case "terminated":
		return "48"
	case "stopping":
		return "64"
	case "stopped":
		return "80"
	}
	return "0"
}

// ─── Instance operations ──────────────────────────────────────────────────────

func (p *ComputeProvider) RunInstances(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	var resp *model.ProviderResponse
	err := p.withIdleOrGuard(ctx, "compute.ComputeProvider.RunInstances", func(idleCtx context.Context) error {
		var rerr error
		resp, rerr = p.runInstancesTx(idleCtx, nr)
		return rerr
	})
	return resp, err
}

func (p *ComputeProvider) runInstancesTx(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := p.ensureGuard(ctx, "compute.ComputeProvider.RunInstances"); err != nil {
		return nil, err
	}
	p.seedDefaultVPC(ctx, nr.AccountID, nr.Region)
	imageId := strParam(nr.Params, "ImageId")
	instanceType := strParam(nr.Params, "InstanceType")
	if instanceType == "" {
		instanceType = "t3.micro"
	}
	minCount := intParam(nr.Params, "MinCount", 1)
	maxCount := intParam(nr.Params, "MaxCount", minCount)
	if maxCount < minCount {
		maxCount = minCount
	}
	keyName := strParam(nr.Params, "KeyName")
	subnetId := strParam(nr.Params, "SubnetId")
	userData := strParam(nr.Params, "UserData")

	// If no subnet specified, place in the first default subnet (seeded at startup).
	vpcID := ""
	if subnetId == "" {
		snEntries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtSubnet, "")
		for _, se := range snEntries {
			var sn ec2Subnet
			if json.Unmarshal(se.Data, &sn) == nil && sn.IsDefault {
				subnetId = sn.SubnetId
				vpcID = sn.VpcId
				break
			}
		}
	} else {
		// A supplied subnet must exist and determines the instance's VPC.
		entry, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtSubnet, subnetId)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return nil, &model.ProviderError{Code: "InvalidSubnetID.NotFound",
					Message: fmt.Sprintf("The subnet ID '%s' does not exist", subnetId), HTTPStatus: http.StatusBadRequest}
			}
			return nil, err
		}
		var sn ec2Subnet
		_ = json.Unmarshal(entry.Data, &sn)
		vpcID = sn.VpcId
	}

	// SecurityGroupIds.N — each group must exist and belong to the instance VPC.
	sgIds := extractIndexedParam(nr.Params, "SecurityGroupId")
	for _, sgID := range sgIds {
		entry, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtSecurityGroup, sgID)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return nil, &model.ProviderError{Code: "InvalidGroup.NotFound",
					Message: fmt.Sprintf("The security group '%s' does not exist", sgID), HTTPStatus: http.StatusBadRequest}
			}
			return nil, err
		}
		if vpcID != "" {
			var sg securityGroup
			if json.Unmarshal(entry.Data, &sg) == nil && sg.VpcId != "" && sg.VpcId != vpcID {
				return nil, &model.ProviderError{Code: "InvalidGroup.NotFound",
					Message:    fmt.Sprintf("The security group '%s' does not exist in VPC '%s'", sgID, vpcID),
					HTTPStatus: http.StatusBadRequest}
			}
		}
	}

	// IamInstanceProfile
	var iamArn, iamName string
	if iap, ok := nr.Params["IamInstanceProfile"].(map[string]any); ok {
		iamArn, _ = iap["Arn"].(string)
		iamName, _ = iap["Name"].(string)
	} else {
		iamArn = strParam(nr.Params, "IamInstanceProfile.Arn")
		iamName = strParam(nr.Params, "IamInstanceProfile.Name")
	}

	// TagSpecifications — collect tags destined for instance resources
	tags := extractTagSpecTags(nr.Params, "instance")

	instances := make([]map[string]any, 0, maxCount)
	created := make([]ec2Instance, 0, maxCount)
	reservationId := newID("r")
	virtual := p.virtualModeActive()
	for i := 0; i < maxCount; i++ {
		inst := ec2Instance{
			InstanceId:             newID("i"),
			ImageId:                imageId,
			InstanceType:           instanceType,
			KeyName:                keyName,
			SubnetId:               subnetId,
			VpcId:                  vpcID,
			SecurityGroupIds:       sgIds,
			PrivateIpAddress:       fmt.Sprintf("10.0.%d.%d", i/256, i%256+10),
			State:                  "pending",
			LaunchTime:             clock.Now(),
			UserData:               userData,
			IamInstanceProfileArn:  iamArn,
			IamInstanceProfileName: iamName,
			Tags:                   tags,
		}
		inst.PrivateDnsName = fmt.Sprintf("ip-%s.ec2.internal", strings.ReplaceAll(inst.PrivateIpAddress, ".", "-"))
		if virtual {
			inst.TransitionDue = clock.Now().UTC().Add(instanceTransitionDelay)
		}
		instances = append(instances, instanceToWire(inst))
		created = append(created, inst)
	}
	if virtual {
		if err := p.createInstancesVirtual(ctx, nr.AccountID, nr.Region, created); err != nil {
			return nil, err
		}
	} else {
		for _, inst := range created {
			if err := p.saveInstance(ctx, nr.AccountID, nr.Region, inst); err != nil {
				return nil, err
			}
			// Default wall mode: simulate the pending → running transition after 2s.
			p.scheduleWallInstanceTransition(nr.AccountID, nr.Region, inst.InstanceId, "pending", "running")
		}
	}
	return provider.OK(map[string]any{
		"ReservationId": reservationId,
		"OwnerId":       nr.AccountID,
		"Instances":     instances,
	}), nil
}

// extractTagSpecTags collects tags from TagSpecification.N.Tag.M for resources of the given type.
func extractTagSpecTags(params map[string]any, resourceType string) map[string]string {
	tags := map[string]string{}
	for ts := 1; ; ts++ {
		rt := strParam(params, fmt.Sprintf("TagSpecification.%d.ResourceType", ts))
		if rt == "" {
			break
		}
		if rt != resourceType {
			continue
		}
		for t := 1; ; t++ {
			k := strParam(params, fmt.Sprintf("TagSpecification.%d.Tag.%d.Key", ts, t))
			if k == "" {
				break
			}
			v := strParam(params, fmt.Sprintf("TagSpecification.%d.Tag.%d.Value", ts, t))
			tags[k] = v
		}
	}
	return tags
}

// parseEC2Filters returns a map of filter-name → accepted values from Filter.N.Name/Value.M params.
func parseEC2Filters(params map[string]any) map[string][]string {
	filters := map[string][]string{}
	for i := 1; ; i++ {
		name := strParam(params, fmt.Sprintf("Filter.%d.Name", i))
		if name == "" {
			break
		}
		var vals []string
		for j := 1; ; j++ {
			v := strParam(params, fmt.Sprintf("Filter.%d.Value.%d", i, j))
			if v == "" {
				break
			}
			vals = append(vals, v)
		}
		filters[name] = vals
	}
	return filters
}

// matchInstance returns true if inst matches all provided filters (AND across names, OR across values).
func matchInstance(inst ec2Instance, filters map[string][]string) bool {
	for name, vals := range filters {
		switch name {
		case "instance-state-name":
			if !containsStr(vals, inst.State) {
				return false
			}
		case "instance-type":
			if !containsStr(vals, inst.InstanceType) {
				return false
			}
		case "vpc-id":
			if !containsStr(vals, inst.VpcId) {
				return false
			}
		case "subnet-id":
			if !containsStr(vals, inst.SubnetId) {
				return false
			}
		case "tag-key":
			found := false
			for k := range inst.Tags {
				if containsStr(vals, k) {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		default:
			if strings.HasPrefix(name, "tag:") {
				tagKey := name[4:]
				tagVal, ok := inst.Tags[tagKey]
				if !ok || !containsStr(vals, tagVal) {
					return false
				}
			}
		}
	}
	return true
}

// validateFilterNames rejects filter names the resource does not support, as
// AWS does, instead of silently ignoring them.
func validateFilterNames(filters map[string][]string, supported ...string) error {
	allowed := make(map[string]bool, len(supported))
	for _, name := range supported {
		allowed[name] = true
	}
	for name := range filters {
		if strings.HasPrefix(name, "tag:") || allowed[name] {
			continue
		}
		return model.NewProviderError("InvalidParameterValue",
			fmt.Sprintf("The filter '%s' is invalid", name), http.StatusBadRequest)
	}
	return nil
}

func matchTagFilters(tags map[string]string, filters map[string][]string) bool {
	for name, vals := range filters {
		switch {
		case strings.HasPrefix(name, "tag:"):
			tagVal, ok := tags[name[4:]]
			if !ok || !containsStr(vals, tagVal) {
				return false
			}
		case name == "tag-key":
			found := false
			for k := range tags {
				if containsStr(vals, k) {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
	}
	return true
}

func matchVpc(vpc ec2Vpc, filters map[string][]string) bool {
	if err := validateFilterNames(filters, "vpc-id", "cidr", "is-default", "state", "tag-key"); err != nil {
		return false
	}
	for name, vals := range filters {
		switch name {
		case "vpc-id":
			if !containsStr(vals, vpc.VpcId) {
				return false
			}
		case "cidr":
			if !containsStr(vals, vpc.CidrBlock) {
				return false
			}
		case "is-default":
			if !containsStr(vals, strconv.FormatBool(vpc.IsDefault)) {
				return false
			}
		case "state":
			if !containsStr(vals, vpc.State) {
				return false
			}
		}
	}
	return matchTagFilters(vpc.Tags, filters)
}

func matchSubnet(subnet ec2Subnet, filters map[string][]string) bool {
	if err := validateFilterNames(filters, "subnet-id", "vpc-id", "availability-zone", "cidr-block", "state", "default-for-az", "tag-key"); err != nil {
		return false
	}
	for name, vals := range filters {
		switch name {
		case "subnet-id":
			if !containsStr(vals, subnet.SubnetId) {
				return false
			}
		case "vpc-id":
			if !containsStr(vals, subnet.VpcId) {
				return false
			}
		case "availability-zone":
			if !containsStr(vals, subnet.AvailabilityZone) {
				return false
			}
		case "cidr-block":
			if !containsStr(vals, subnet.CidrBlock) {
				return false
			}
		case "state":
			if !containsStr(vals, subnet.State) {
				return false
			}
		case "default-for-az":
			if !containsStr(vals, strconv.FormatBool(subnet.IsDefault)) {
				return false
			}
		}
	}
	return matchTagFilters(subnet.Tags, filters)
}

func matchSecurityGroup(group securityGroup, filters map[string][]string) bool {
	if err := validateFilterNames(filters, "group-id", "group-name", "vpc-id", "description", "tag-key"); err != nil {
		return false
	}
	for name, vals := range filters {
		switch name {
		case "group-id":
			if !containsStr(vals, group.GroupId) {
				return false
			}
		case "group-name":
			if !containsStr(vals, group.GroupName) {
				return false
			}
		case "vpc-id":
			if !containsStr(vals, group.VpcId) {
				return false
			}
		case "description":
			if !containsStr(vals, group.Description) {
				return false
			}
		}
	}
	return matchTagFilters(group.Tags, filters)
}

func (p *ComputeProvider) DescribeInstances(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	filterIds := extractIndexedParam(nr.Params, "InstanceId")
	filters := parseEC2Filters(nr.Params)
	// Only suppress terminated/shutting-down instances when the caller has not
	// explicitly asked for those states via an instance-state-name filter.
	_, hasStateFilter := filters["instance-state-name"]
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, rtInstance, "")
	if err != nil {
		return nil, err
	}
	reservations := []map[string]any{}
	for _, e := range entries {
		var inst ec2Instance
		json.Unmarshal(e.Data, &inst)
		if !hasStateFilter && (inst.State == "terminated" || inst.State == "shutting-down") {
			continue
		}
		if len(filterIds) > 0 && !containsStr(filterIds, inst.InstanceId) {
			continue
		}
		if !matchInstance(inst, filters) {
			continue
		}
		reservations = append(reservations, map[string]any{
			"ReservationId": newID("r"),
			"OwnerId":       nr.AccountID,
			"Instances":     []map[string]any{instanceToWire(inst)},
		})
	}
	maxResults := 100
	if v, ok := nr.Params["MaxResults"].(float64); ok && v > 0 {
		maxResults = int(v)
	}
	token, _ := nr.Params["NextToken"].(string)
	page, next, pgErr := pagination.Paginate(reservations, maxResults, token, "DescribeInstances")
	if pgErr != nil {
		return nil, model.NewProviderError("InvalidParameterValue", pgErr.Error(), 400)
	}
	data := map[string]any{"Reservations": page}
	if next != "" {
		data["NextToken"] = next
	}
	return provider.OK(data), nil
}

func (p *ComputeProvider) TerminateInstances(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	var resp *model.ProviderResponse
	err := p.withIdleOrGuard(ctx, "compute.ComputeProvider.TerminateInstances", func(idleCtx context.Context) error {
		var rerr error
		resp, rerr = p.terminateInstancesTx(idleCtx, nr)
		return rerr
	})
	return resp, err
}

func (p *ComputeProvider) terminateInstancesTx(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := p.ensureGuard(ctx, "compute.ComputeProvider.TerminateInstances"); err != nil {
		return nil, err
	}
	ids := extractIndexedParam(nr.Params, "InstanceId")
	account, region := nr.AccountID, nr.Region
	if p.virtualModeActive() {
		plans, err := p.buildInstanceTransitionPlans(ctx, account, region, ids, "shutting-down", "terminated")
		if err != nil {
			return nil, err
		}
		if err := p.applyInstancePlansVirtual(ctx, plans); err != nil {
			return nil, err
		}
		result := make([]map[string]any, 0, len(plans))
		for _, pl := range plans {
			result = append(result, map[string]any{
				"InstanceId":    pl.original.InstanceId,
				"CurrentState":  map[string]any{"Code": stateCode("shutting-down"), "Name": "shutting-down"},
				"PreviousState": map[string]any{"Code": stateCode(pl.original.State), "Name": pl.original.State},
			})
		}
		return provider.OK(map[string]any{"TerminatingInstances": result}), nil
	}
	result := []map[string]any{}
	for _, id := range ids {
		inst, err := p.loadInstance(ctx, account, region, id)
		if err != nil {
			return nil, err
		}
		prev := inst.State
		inst.State = "shutting-down"
		if err := p.mutate(ctx, "compute.ComputeProvider.TerminateInstances", func() error {
			return p.saveInstance(ctx, account, region, inst)
		}); err != nil {
			return nil, err
		}
		// Default wall mode: simulate the shutting-down → terminated transition after 2s.
		p.scheduleWallInstanceTransition(account, region, id, "shutting-down", "terminated")
		result = append(result, map[string]any{
			"InstanceId":    id,
			"CurrentState":  map[string]any{"Code": stateCode("shutting-down"), "Name": "shutting-down"},
			"PreviousState": map[string]any{"Code": stateCode(prev), "Name": prev},
		})
	}
	return provider.OK(map[string]any{"TerminatingInstances": result}), nil
}

func (p *ComputeProvider) StartInstances(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	ids := extractIndexedParam(nr.Params, "InstanceId")
	result := []map[string]any{}
	for _, id := range ids {
		inst, err := p.loadInstance(ctx, nr.AccountID, nr.Region, id)
		if err != nil {
			return nil, err
		}
		prev := inst.State
		inst.State = "running"
		p.saveInstance(ctx, nr.AccountID, nr.Region, inst)
		result = append(result, map[string]any{
			"InstanceId":    id,
			"CurrentState":  map[string]any{"Code": "16", "Name": "running"},
			"PreviousState": map[string]any{"Code": stateCode(prev), "Name": prev},
		})
	}
	return provider.OK(map[string]any{"TerminatingInstances": result}), nil
}

func (p *ComputeProvider) StopInstances(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	var resp *model.ProviderResponse
	err := p.withIdleOrGuard(ctx, "compute.ComputeProvider.StopInstances", func(idleCtx context.Context) error {
		var rerr error
		resp, rerr = p.stopInstancesTx(idleCtx, nr)
		return rerr
	})
	return resp, err
}

func (p *ComputeProvider) stopInstancesTx(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := p.ensureGuard(ctx, "compute.ComputeProvider.StopInstances"); err != nil {
		return nil, err
	}
	ids := extractIndexedParam(nr.Params, "InstanceId")
	account, region := nr.AccountID, nr.Region
	if p.virtualModeActive() {
		plans, err := p.buildInstanceTransitionPlans(ctx, account, region, ids, "stopping", "stopped")
		if err != nil {
			return nil, err
		}
		if err := p.applyInstancePlansVirtual(ctx, plans); err != nil {
			return nil, err
		}
		result := make([]map[string]any, 0, len(plans))
		for _, pl := range plans {
			result = append(result, map[string]any{
				"InstanceId":    pl.original.InstanceId,
				"CurrentState":  map[string]any{"Code": stateCode("stopping"), "Name": "stopping"},
				"PreviousState": map[string]any{"Code": stateCode(pl.original.State), "Name": pl.original.State},
			})
		}
		return provider.OK(map[string]any{"StoppingInstances": result}), nil
	}
	result := []map[string]any{}
	for _, id := range ids {
		inst, err := p.loadInstance(ctx, account, region, id)
		if err != nil {
			return nil, err
		}
		prev := inst.State
		inst.State = "stopping"
		if err := p.mutate(ctx, "compute.ComputeProvider.StopInstances", func() error {
			return p.saveInstance(ctx, account, region, inst)
		}); err != nil {
			return nil, err
		}
		// Default wall mode: simulate the stopping → stopped transition after 2s.
		p.scheduleWallInstanceTransition(account, region, id, "stopping", "stopped")
		result = append(result, map[string]any{
			"InstanceId":    id,
			"CurrentState":  map[string]any{"Code": stateCode("stopping"), "Name": "stopping"},
			"PreviousState": map[string]any{"Code": stateCode(prev), "Name": prev},
		})
	}
	return provider.OK(map[string]any{"StoppingInstances": result}), nil
}

func (p *ComputeProvider) RebootInstances(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	ids := extractIndexedParam(nr.Params, "InstanceId")
	for _, id := range ids {
		inst, err := p.loadInstance(ctx, nr.AccountID, nr.Region, id)
		if err != nil {
			return nil, err
		}
		inst.LastRebootTime = clock.Now().Format(time.RFC3339)
		p.saveInstance(ctx, nr.AccountID, nr.Region, inst)
	}
	return provider.OK(nil), nil
}

func (p *ComputeProvider) ModifyInstanceAttribute(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "InstanceId")
	inst, err := p.loadInstance(ctx, nr.AccountID, nr.Region, id)
	if err != nil {
		return nil, err
	}
	if v := strParam(nr.Params, "InstanceType.Value"); v != "" {
		inst.InstanceType = v
	}
	if v := strParam(nr.Params, "UserData.Value"); v != "" {
		inst.UserData = v
	}
	if v, ok := nr.Params["DisableApiTermination.Value"]; ok {
		switch val := v.(type) {
		case bool:
			inst.DisableApiTermination = val
		case string:
			inst.DisableApiTermination = val == "true"
		}
	}
	p.saveInstance(ctx, nr.AccountID, nr.Region, inst)
	return provider.OK(nil), nil
}

func (p *ComputeProvider) DescribeInstanceAttribute(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "InstanceId")
	attr := strParam(nr.Params, "Attribute")
	inst, err := p.loadInstance(ctx, nr.AccountID, nr.Region, id)
	if err != nil {
		return nil, err
	}
	resp := map[string]any{"InstanceId": id}
	switch attr {
	case "instanceType":
		resp["InstanceType"] = map[string]any{"Value": inst.InstanceType}
	case "userData":
		resp["UserData"] = map[string]any{"Value": inst.UserData}
	case "disableApiTermination":
		resp["DisableApiTermination"] = map[string]any{"Value": inst.DisableApiTermination}
	case "sriovNetSupport":
		resp["SriovNetSupport"] = map[string]any{"Value": "simple"}
	default:
		resp[attr] = nil
	}
	return provider.OK(resp), nil
}

func (p *ComputeProvider) DescribeInstanceStatus(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	filterIds := extractIndexedParam(nr.Params, "InstanceId")
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, rtInstance, "")
	if err != nil {
		return nil, err
	}
	statuses := []map[string]any{}
	for _, e := range entries {
		var inst ec2Instance
		json.Unmarshal(e.Data, &inst)
		if inst.State == "terminated" || inst.State == "shutting-down" {
			continue
		}
		if len(filterIds) > 0 && !containsStr(filterIds, inst.InstanceId) {
			continue
		}
		statuses = append(statuses, map[string]any{
			"InstanceId":       inst.InstanceId,
			"AvailabilityZone": "us-east-1a",
			"InstanceState":    map[string]any{"Code": stateCode(inst.State), "Name": inst.State},
			"InstanceStatus":   map[string]any{"Status": "ok", "Details": []any{}},
			"SystemStatus":     map[string]any{"Status": "ok", "Details": []any{}},
			"Events":           []any{},
		})
	}
	return provider.OK(map[string]any{"InstanceStatuses": statuses}), nil
}

func (p *ComputeProvider) AssociateIamInstanceProfile(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	instanceId := strParam(nr.Params, "InstanceId")
	inst, err := p.loadInstance(ctx, nr.AccountID, nr.Region, instanceId)
	if err != nil {
		return nil, err
	}
	// IamInstanceProfile.Arn and IamInstanceProfile.Name from params.
	iamArn := strParam(nr.Params, "IamInstanceProfile.Arn")
	iamName := strParam(nr.Params, "IamInstanceProfile.Name")
	inst.IamInstanceProfileArn = iamArn
	inst.IamInstanceProfileName = iamName
	if err := p.saveInstance(ctx, nr.AccountID, nr.Region, inst); err != nil {
		return nil, err
	}
	assocId := newID("iip-assoc")
	return provider.OK(map[string]any{
		"IamInstanceProfileAssociation": map[string]any{
			"AssociationId": assocId,
			"InstanceId":    instanceId,
			"IamInstanceProfile": map[string]any{
				"Arn": iamArn,
				"Id":  newID("aipa"),
			},
			"State": "associated",
		},
	}), nil
}

func (p *ComputeProvider) DisassociateIamInstanceProfile(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	// AssociationId is the primary key in real AWS, but we also accept InstanceId for simplicity.
	instanceId := strParam(nr.Params, "InstanceId")
	if instanceId == "" {
		// Try to look up by AssociationId — for now map to InstanceId param (best-effort).
		instanceId = strParam(nr.Params, "AssociationId")
	}
	inst, err := p.loadInstance(ctx, nr.AccountID, nr.Region, instanceId)
	if err != nil {
		// If not found by AssociationId as InstanceId, return a placeholder response.
		assocId := strParam(nr.Params, "AssociationId")
		return provider.OK(map[string]any{
			"IamInstanceProfileAssociation": map[string]any{
				"AssociationId": assocId,
				"State":         "disassociated",
			},
		}), nil
	}
	prevArn := inst.IamInstanceProfileArn
	inst.IamInstanceProfileArn = ""
	inst.IamInstanceProfileName = ""
	if err := p.saveInstance(ctx, nr.AccountID, nr.Region, inst); err != nil {
		return nil, err
	}
	assocId := strParam(nr.Params, "AssociationId")
	if assocId == "" {
		assocId = newID("iip-assoc")
	}
	return provider.OK(map[string]any{
		"IamInstanceProfileAssociation": map[string]any{
			"AssociationId": assocId,
			"InstanceId":    inst.InstanceId,
			"IamInstanceProfile": map[string]any{
				"Arn": prevArn,
			},
			"State": "disassociated",
		},
	}), nil
}

func (p *ComputeProvider) DescribeImages(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	// Return a set of canned AMIs useful for testing
	images := []map[string]any{
		{"ImageId": "ami-0abcdef1234567890", "Name": "amzn2-ami-hvm-2.0", "State": "available", "Architecture": "x86_64", "ImageType": "machine", "OwnerId": "137112412989"},
		{"ImageId": "ami-0123456789abcdef0", "Name": "ubuntu-22.04-lts", "State": "available", "Architecture": "x86_64", "ImageType": "machine", "OwnerId": "099720109477"},
	}
	filterIds := extractIndexedParam(nr.Params, "ImageId")
	if len(filterIds) > 0 {
		filtered := []map[string]any{}
		for _, img := range images {
			if containsStr(filterIds, str(img["ImageId"])) {
				filtered = append(filtered, img)
			}
		}
		images = filtered
	}
	return provider.OK(map[string]any{"Images": images}), nil
}

// ─── Security Group operations ────────────────────────────────────────────────

type securityGroup struct {
	GroupId     string   `json:"GroupId"`
	GroupName   string   `json:"GroupName"`
	Description string   `json:"Description"`
	VpcId       string   `json:"VpcId"`
	OwnerId     string   `json:"OwnerId"`
	Rules       []sgRule `json:"Rules,omitempty"`
	// IngressRules/EgressRules are the pre-rule-ID representation. They are read
	// only to migrate state written by an older version and are never persisted
	// again.
	IngressRules []map[string]any  `json:"IngressRules,omitempty"`
	EgressRules  []map[string]any  `json:"EgressRules,omitempty"`
	Tags         map[string]string `json:"Tags"`
}

func (p *ComputeProvider) CreateSecurityGroup(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "GroupName")
	desc := strParam(nr.Params, "GroupDescription")
	vpcId := strParam(nr.Params, "VpcId")
	if name == "" {
		return nil, &model.ProviderError{Code: "MissingParameter", Message: "GroupName is required", HTTPStatus: http.StatusBadRequest}
	}
	if vpcId == "" {
		vpcId = p.defaultVPCID(ctx, nr.AccountID, nr.Region)
	} else if ok, err := p.VPCExists(ctx, nr.AccountID, nr.Region, vpcId); err != nil {
		return nil, err
	} else if !ok {
		return nil, &model.ProviderError{Code: "InvalidVpcID.NotFound",
			Message: fmt.Sprintf("The vpc ID '%s' does not exist", vpcId), HTTPStatus: http.StatusBadRequest}
	}
	// A security-group name is unique inside its VPC; a second create with the
	// same name in the same VPC is InvalidGroup.Duplicate, not a new group.
	existingGroups, err := p.resources.List(ctx, nr.AccountID, nr.Region, rtSecurityGroup, "")
	if err != nil {
		return nil, err
	}
	for _, e := range existingGroups {
		var existing securityGroup
		if json.Unmarshal(e.Data, &existing) != nil {
			continue
		}
		if existing.GroupName == name && existing.VpcId == vpcId {
			return nil, &model.ProviderError{Code: "InvalidGroup.Duplicate",
				Message:    fmt.Sprintf("The security group '%s' already exists for VPC '%s'", name, vpcId),
				HTTPStatus: http.StatusBadRequest}
		}
	}
	sgId := newID("sg")
	if customId := extractCustomID(nr.Params); customId != "" {
		sgId = customId
	}

	tags := extractTagSpecifications(nr.Params)
	sg := securityGroup{
		GroupId:     sgId,
		GroupName:   name,
		Description: desc,
		VpcId:       vpcId,
		OwnerId:     nr.AccountID,
		Rules: []sgRule{{
			SecurityGroupRuleId: newID("sgr"),
			IsEgress:            true,
			IpProtocol:          "-1",
			FromPort:            "-1",
			ToPort:              "-1",
			CidrIpv4:            "0.0.0.0/0",
		}},
		Tags: tags,
	}
	data, _ := json.Marshal(sg)
	if err := p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtSecurityGroup, ID: sg.GroupId, Data: data}); err != nil {
		if err == store.ErrAlreadyExists {
			// Idempotent: return the existing security group if the same ID exists.
			if entry, getErr := p.resources.Get(ctx, nr.AccountID, nr.Region, rtSecurityGroup, sgId); getErr == nil {
				var existing securityGroup
				json.Unmarshal(entry.Data, &existing)
				return provider.OK(map[string]any{"GroupId": existing.GroupId}), nil
			}
		}
		return nil, err
	}
	if len(tags) > 0 {
		saveResourceTags(ctx, p.resources, nr.AccountID, nr.Region, sg.GroupId, tags)
	}
	return provider.OK(map[string]any{"GroupId": sg.GroupId}), nil
}

func (p *ComputeProvider) DescribeSecurityGroups(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	p.seedDefaultVPC(ctx, nr.AccountID, nr.Region)
	filterIds := extractIndexedParam(nr.Params, "GroupId")
	filters := parseEC2Filters(nr.Params)
	if err := validateFilterNames(filters, "group-id", "group-name", "vpc-id", "description", "tag-key"); err != nil {
		return nil, err
	}
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, rtSecurityGroup, "")
	if err != nil {
		return nil, err
	}
	groups := []map[string]any{}
	for _, e := range entries {
		var sg securityGroup
		json.Unmarshal(e.Data, &sg)
		normalizeSGRules(&sg)
		sg.Tags = loadResourceTags(ctx, p.resources, nr.AccountID, nr.Region, sg.GroupId)
		if len(filterIds) > 0 && !containsStr(filterIds, sg.GroupId) {
			continue
		}
		if !matchSecurityGroup(sg, filters) {
			continue
		}
		groups = append(groups, map[string]any{
			"GroupId":      sg.GroupId,
			"GroupName":    sg.GroupName,
			"Description":  sg.Description,
			"VpcId":        sg.VpcId,
			"OwnerId":      sg.OwnerId,
			"IngressRules": permissionsFromRules(sg.Rules, false),
			"EgressRules":  permissionsFromRules(sg.Rules, true),
			"Tags":         sg.Tags,
		})
	}
	maxResults := 100
	if v, ok := nr.Params["MaxResults"].(float64); ok && v > 0 {
		maxResults = int(v)
	}
	token, _ := nr.Params["NextToken"].(string)
	page, next, pgErr := pagination.Paginate(groups, maxResults, token, "DescribeSecurityGroups")
	if pgErr != nil {
		return nil, model.NewProviderError("InvalidParameterValue", pgErr.Error(), 400)
	}
	data := map[string]any{"SecurityGroups": page}
	if next != "" {
		data["NextToken"] = next
	}
	return provider.OK(data), nil
}

func (p *ComputeProvider) DeleteSecurityGroup(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	p.sgMu.Lock()
	defer p.sgMu.Unlock()
	id := strParam(nr.Params, "GroupId")
	sg, err := p.loadSecurityGroup(ctx, nr.AccountID, nr.Region, id)
	if err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "InvalidGroup.NotFound", Message: fmt.Sprintf("The security group '%s' does not exist", id), HTTPStatus: http.StatusBadRequest}
	}
	if err != nil {
		return nil, err
	}
	// A group referenced as the source of another group's rule cannot be
	// deleted; AWS reports DependencyViolation until the referencing rule is
	// revoked. Self-references do not count: they disappear with the group.
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, rtSecurityGroup, "")
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if e.ID == id {
			continue
		}
		var other securityGroup
		if json.Unmarshal(e.Data, &other) != nil {
			continue
		}
		normalizeSGRules(&other)
		for _, r := range other.Rules {
			if r.ReferencedGroupId == id {
				return nil, &model.ProviderError{Code: "DependencyViolation",
					Message: fmt.Sprintf("resource %s has a dependent object", id), HTTPStatus: http.StatusBadRequest}
			}
		}
	}
	for _, r := range sg.Rules {
		_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtEC2Tags, r.SecurityGroupRuleId)
	}
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtEC2Tags, id)
	if err := p.resources.Delete(ctx, nr.AccountID, nr.Region, rtSecurityGroup, id); err != nil && err != store.ErrNotFound {
		return nil, err
	}
	return provider.OK(nil), nil
}

func (p *ComputeProvider) AuthorizeSecurityGroupIngress(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.addSGRules(ctx, nr, false)
}

func (p *ComputeProvider) AuthorizeSecurityGroupEgress(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.addSGRules(ctx, nr, true)
}

func (p *ComputeProvider) RevokeSecurityGroupIngress(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.revokeSGRules(ctx, nr, false)
}

func (p *ComputeProvider) RevokeSecurityGroupEgress(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return p.revokeSGRules(ctx, nr, true)
}

// ─── Key Pair operations ──────────────────────────────────────────────────────

type keyPair struct {
	KeyPairId      string `json:"KeyPairId"`
	KeyName        string `json:"KeyName"`
	KeyFingerprint string `json:"KeyFingerprint"`
	KeyMaterial    string `json:"KeyMaterial,omitempty"`
}

func (p *ComputeProvider) CreateKeyPair(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "KeyName")
	if name == "" {
		return nil, &model.ProviderError{Code: "MissingParameter", Message: "KeyName is required", HTTPStatus: http.StatusBadRequest}
	}
	kp := keyPair{
		KeyPairId:      newID("key"),
		KeyName:        name,
		KeyFingerprint: "aa:bb:cc:dd:ee:ff:00:11:22:33:44:55:66:77:88:99",
		KeyMaterial:    "-----BEGIN RSA PRIVATE KEY-----\nMIIEpAIBAAKCAQEA...(mock)...\n-----END RSA PRIVATE KEY-----",
	}
	data, _ := json.Marshal(kp)
	if err := p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtKeyPair, ID: kp.KeyPairId, Data: data}); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{
		"KeyPairId":      kp.KeyPairId,
		"KeyName":        kp.KeyName,
		"KeyFingerprint": kp.KeyFingerprint,
		"KeyMaterial":    kp.KeyMaterial,
	}), nil
}

func (p *ComputeProvider) DescribeKeyPairs(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	filterNames := extractIndexedParam(nr.Params, "KeyName")
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, rtKeyPair, "")
	if err != nil {
		return nil, err
	}
	pairs := []map[string]any{}
	for _, e := range entries {
		var kp keyPair
		json.Unmarshal(e.Data, &kp)
		if len(filterNames) > 0 && !containsStr(filterNames, kp.KeyName) {
			continue
		}
		pairs = append(pairs, map[string]any{
			"KeyPairId":      kp.KeyPairId,
			"KeyName":        kp.KeyName,
			"KeyFingerprint": kp.KeyFingerprint,
		})
	}
	return provider.OK(map[string]any{"KeyPairs": pairs}), nil
}

func (p *ComputeProvider) DeleteKeyPair(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	// Accept either KeyName or KeyPairId
	id := strParam(nr.Params, "KeyPairId")
	if id == "" {
		// Look up by name
		name := strParam(nr.Params, "KeyName")
		entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtKeyPair, "")
		for _, e := range entries {
			var kp keyPair
			json.Unmarshal(e.Data, &kp)
			if kp.KeyName == name {
				id = kp.KeyPairId
				break
			}
		}
	}
	p.resources.Delete(ctx, nr.AccountID, nr.Region, rtKeyPair, id)
	return provider.OK(nil), nil
}

func (p *ComputeProvider) ImportKeyPair(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "KeyName")
	kp := keyPair{
		KeyPairId:      newID("key"),
		KeyName:        name,
		KeyFingerprint: "aa:bb:cc:dd:ee:ff:00:11:22:33:44:55:66:77:88:99",
	}
	data, _ := json.Marshal(kp)
	p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtKeyPair, ID: kp.KeyPairId, Data: data})
	return provider.OK(map[string]any{
		"KeyPairId":      kp.KeyPairId,
		"KeyName":        kp.KeyName,
		"KeyFingerprint": kp.KeyFingerprint,
	}), nil
}

// ─── Availability Zones ───────────────────────────────────────────────────────

func (p *ComputeProvider) DescribeAvailabilityZones(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	p.seedDefaultVPC(ctx, nr.AccountID, nr.Region)
	requested := map[string]bool{}
	for i := 1; ; i++ {
		name, _ := nr.Params[fmt.Sprintf("ZoneName.%d", i)].(string)
		if name == "" {
			break
		}
		requested[name] = true
	}
	zones := []map[string]any{}
	for _, name := range identity.AvailabilityZones(nr.Region) {
		if len(requested) > 0 && !requested[name] {
			continue
		}
		zones = append(zones, map[string]any{
			"ZoneName":   name,
			"ZoneState":  "available",
			"RegionName": nr.Region,
		})
	}
	return provider.OK(map[string]any{"AvailabilityZones": zones}), nil
}

// ─── Regions ──────────────────────────────────────────────────────────────────

// optInRegions are the commercial regions AWS gates behind an opt-in. The
// emulator has no per-account opt-in state, so DescribeRegions reports these
// consistently as not-opted-in; AllRegions controls whether they are listed.
var optInRegions = map[string]bool{
	"af-south-1":     true,
	"ap-east-1":      true,
	"ap-south-2":     true,
	"ap-southeast-3": true,
	"ap-southeast-4": true,
	"ca-west-1":      true,
	"eu-south-1":     true,
	"eu-south-2":     true,
	"il-central-1":   true,
	"me-central-1":   true,
	"me-south-1":     true,
}

func (p *ComputeProvider) DescribeRegions(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	filters := parseEC2Filters(nr.Params)
	if err := validateFilterNames(filters, "opt-in-status", "region-name"); err != nil {
		return nil, err
	}
	requested := extractIndexedParam(nr.Params, "RegionName")
	requestedSet := make(map[string]bool, len(requested))
	for _, name := range requested {
		requestedSet[name] = true
	}
	allRegions := strings.EqualFold(strParam(nr.Params, "AllRegions"), "true")

	var regions []map[string]any
	for _, name := range identity.RegionNames() {
		status := "opt-in-not-required"
		if optInRegions[name] {
			status = "not-opted-in"
		}
		// Explicit RegionName values are returned even when the region needs an
		// opt-in; AllRegions only widens the unfiltered list (AWS semantics).
		if len(requestedSet) > 0 {
			if !requestedSet[name] {
				continue
			}
		} else if !allRegions && status == "not-opted-in" {
			continue
		}
		if vals, ok := filters["region-name"]; ok && !containsStr(vals, name) {
			continue
		}
		if vals, ok := filters["opt-in-status"]; ok && !containsStr(vals, status) {
			continue
		}
		regions = append(regions, map[string]any{
			"RegionName":  name,
			"Endpoint":    "ec2." + name + ".amazonaws.com",
			"OptInStatus": status,
		})
	}
	if regions == nil {
		regions = []map[string]any{}
	}
	return provider.OK(map[string]any{"Regions": regions}), nil
}

// ─── VPC operations ───────────────────────────────────────────────────────────

type ec2Vpc struct {
	VpcId                            string            `json:"VpcId"`
	State                            string            `json:"State"`
	CidrBlock                        string            `json:"CidrBlock"`
	IsDefault                        bool              `json:"IsDefault"`
	OwnerId                          string            `json:"OwnerId"`
	InstanceTenancy                  string            `json:"InstanceTenancy"`
	Tags                             map[string]string `json:"Tags"`
	EnableDnsSupport                 bool              `json:"EnableDnsSupport"`
	EnableDnsHostnames               bool              `json:"EnableDnsHostnames"`
	EnableNetworkAddressUsageMetrics bool              `json:"EnableNetworkAddressUsageMetrics"`
}

func (p *ComputeProvider) CreateVpc(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	cidr := strParam(nr.Params, "CidrBlock")
	if cidr == "" {
		return nil, &model.ProviderError{Code: "MissingParameter", Message: "CidrBlock is required", HTTPStatus: http.StatusBadRequest}
	}
	vpcId := newID("vpc")
	if customId := extractCustomID(nr.Params); customId != "" {
		vpcId = customId
	}
	tags := extractTagSpecifications(nr.Params)
	tenancy := strParam(nr.Params, "InstanceTenancy")
	if tenancy == "" {
		tenancy = "default"
	}
	vpc := ec2Vpc{
		VpcId:                            vpcId,
		State:                            "available",
		CidrBlock:                        cidr,
		IsDefault:                        false,
		OwnerId:                          nr.AccountID,
		InstanceTenancy:                  tenancy,
		Tags:                             tags,
		EnableDnsSupport:                 true,
		EnableNetworkAddressUsageMetrics: false,
	}
	data, _ := json.Marshal(vpc)
	if err := p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtVpc, ID: vpc.VpcId, Data: data}); err != nil {
		if err == store.ErrAlreadyExists {
			if entry, getErr := p.resources.Get(ctx, nr.AccountID, nr.Region, rtVpc, vpcId); getErr == nil {
				var existingVPC ec2Vpc
				json.Unmarshal(entry.Data, &existingVPC)
				return provider.OK(map[string]any{"Vpc": vpcToWire(existingVPC)}), nil
			}
		}
		return nil, err
	}
	if len(tags) > 0 {
		saveResourceTags(ctx, p.resources, nr.AccountID, nr.Region, vpc.VpcId, tags)
	}
	return provider.OK(map[string]any{"Vpc": vpcToWire(vpc)}), nil
}

func (p *ComputeProvider) DescribeVpcs(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	p.seedDefaultVPC(ctx, nr.AccountID, nr.Region)
	filterIds := extractIndexedParam(nr.Params, "VpcId")
	filters := parseEC2Filters(nr.Params)
	if err := validateFilterNames(filters, "vpc-id", "cidr", "is-default", "state", "tag-key"); err != nil {
		return nil, err
	}
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, rtVpc, "")
	if err != nil {
		return nil, err
	}
	vpcs := []map[string]any{}
	for _, e := range entries {
		var vpc ec2Vpc
		json.Unmarshal(e.Data, &vpc)
		vpc.Tags = loadResourceTags(ctx, p.resources, nr.AccountID, nr.Region, vpc.VpcId)
		if len(filterIds) > 0 && !containsStr(filterIds, vpc.VpcId) {
			continue
		}
		if !matchVpc(vpc, filters) {
			continue
		}
		vpcs = append(vpcs, vpcToWire(vpc))
	}
	maxResults := 100
	if v, ok := nr.Params["MaxResults"].(float64); ok && v > 0 {
		maxResults = int(v)
	}
	token, _ := nr.Params["NextToken"].(string)
	page, next, pgErr := pagination.Paginate(vpcs, maxResults, token, "DescribeVpcs")
	if pgErr != nil {
		return nil, model.NewProviderError("InvalidParameterValue", pgErr.Error(), 400)
	}
	data := map[string]any{"Vpcs": page}
	if next != "" {
		data["NextToken"] = next
	}
	return provider.OK(data), nil
}

func (p *ComputeProvider) DeleteVpc(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "VpcId")
	if err := p.resources.Delete(ctx, nr.AccountID, nr.Region, rtVpc, id); err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "InvalidVpcID.NotFound", Message: fmt.Sprintf("The vpc ID '%s' does not exist", id), HTTPStatus: http.StatusBadRequest}
	}
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtEC2Tags, id)
	return provider.OK(nil), nil
}

func (p *ComputeProvider) DescribeVpcAttribute(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "VpcId")
	attribute := strParam(nr.Params, "Attribute")
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtVpc, id)
	if err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "InvalidVpcID.NotFound", Message: fmt.Sprintf("The vpc ID '%s' does not exist", id), HTTPStatus: http.StatusBadRequest}
	}
	if err != nil {
		return nil, err
	}
	var vpc ec2Vpc
	if err := json.Unmarshal(e.Data, &vpc); err != nil {
		return nil, err
	}
	var value bool
	switch attribute {
	case "enableDnsSupport":
		value = vpc.EnableDnsSupport
	case "enableDnsHostnames":
		value = vpc.EnableDnsHostnames
	case "enableNetworkAddressUsageMetrics":
		value = vpc.EnableNetworkAddressUsageMetrics
	default:
		return nil, &model.ProviderError{Code: "InvalidParameterValue",
			Message: fmt.Sprintf("The attribute '%s' is not supported", attribute), HTTPStatus: http.StatusBadRequest}
	}
	return provider.OK(map[string]any{
		"VpcId":     id,
		"Attribute": attribute,
		"Value":     strconv.FormatBool(value),
	}), nil
}

func (p *ComputeProvider) ModifyVpcAttribute(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "VpcId")
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtVpc, id)
	if err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "InvalidVpcID.NotFound", Message: fmt.Sprintf("The vpc ID '%s' does not exist", id), HTTPStatus: http.StatusBadRequest}
	}
	if err != nil {
		return nil, err
	}
	var vpc ec2Vpc
	if err := json.Unmarshal(e.Data, &vpc); err != nil {
		return nil, err
	}
	changed := false
	if v, ok := nr.Params["EnableDnsSupport.Value"].(string); ok {
		vpc.EnableDnsSupport = strings.EqualFold(v, "true")
		changed = true
	}
	if v, ok := nr.Params["EnableDnsHostnames.Value"].(string); ok {
		vpc.EnableDnsHostnames = strings.EqualFold(v, "true")
		changed = true
	}
	if v, ok := nr.Params["EnableNetworkAddressUsageMetrics.Value"].(string); ok {
		vpc.EnableNetworkAddressUsageMetrics = strings.EqualFold(v, "true")
		changed = true
	}
	if !changed {
		return nil, &model.ProviderError{Code: "InvalidParameterValue",
			Message: "No supported VPC attribute was supplied", HTTPStatus: http.StatusBadRequest}
	}
	data, _ := json.Marshal(vpc)
	if err := p.resources.Update(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtVpc, ID: id, Data: data}); err != nil {
		return nil, err
	}
	return provider.OK(nil), nil
}

func vpcToWire(vpc ec2Vpc) map[string]any {
	isDefault := "false"
	if vpc.IsDefault {
		isDefault = "true"
	}
	return map[string]any{
		"VpcId":           vpc.VpcId,
		"State":           vpc.State,
		"CidrBlock":       vpc.CidrBlock,
		"IsDefault":       isDefault,
		"OwnerId":         vpc.OwnerId,
		"InstanceTenancy": vpc.InstanceTenancy,
		"Tags":            vpc.Tags,
	}
}

// ─── Subnet operations ────────────────────────────────────────────────────────

type ec2Subnet struct {
	SubnetId                string            `json:"SubnetId"`
	State                   string            `json:"State"`
	VpcId                   string            `json:"VpcId"`
	OwnerId                 string            `json:"OwnerId"`
	CidrBlock               string            `json:"CidrBlock"`
	AvailabilityZone        string            `json:"AvailabilityZone"`
	AvailableIpAddressCount int               `json:"AvailableIpAddressCount"`
	IsDefault               bool              `json:"IsDefault"`
	MapPublicIpOnLaunch     bool              `json:"MapPublicIpOnLaunch"`
	Tags                    map[string]string `json:"Tags"`
}

func (p *ComputeProvider) CreateSubnet(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	vpcId := strParam(nr.Params, "VpcId")
	cidr := strParam(nr.Params, "CidrBlock")
	az := strParam(nr.Params, "AvailabilityZone")
	if vpcId == "" {
		return nil, &model.ProviderError{Code: "MissingParameter", Message: "VpcId is required", HTTPStatus: http.StatusBadRequest}
	}
	vpcEntry, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtVpc, vpcId)
	if err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "InvalidVpcID.NotFound", Message: fmt.Sprintf("The vpc ID '%s' does not exist", vpcId), HTTPStatus: http.StatusBadRequest}
	}
	if err != nil {
		return nil, err
	}
	var vpc ec2Vpc
	_ = json.Unmarshal(vpcEntry.Data, &vpc)

	zones := identity.AvailabilityZones(nr.Region)
	if az == "" {
		if len(zones) > 0 {
			az = zones[0]
		} else {
			az = nr.Region + "a"
		}
	} else if len(zones) > 0 && !containsStr(zones, az) {
		return nil, &model.ProviderError{Code: "InvalidParameterValue",
			Message:    fmt.Sprintf("Value (%s) for parameter availabilityZone is invalid. Subnets can currently only be created in the following availability zones: %s.", az, strings.Join(zones, ", ")),
			HTTPStatus: http.StatusBadRequest}
	}

	_, subnetNet, parseErr := net.ParseCIDR(cidr)
	if parseErr != nil || subnetNet.IP.To4() == nil {
		return nil, &model.ProviderError{Code: "InvalidSubnet.Range", Message: fmt.Sprintf("The CIDR '%s' is invalid.", cidr), HTTPStatus: http.StatusBadRequest}
	}
	ones, _ := subnetNet.Mask.Size()
	if ones < 16 || ones > 28 {
		return nil, &model.ProviderError{Code: "InvalidSubnet.Range", Message: fmt.Sprintf("The CIDR '%s' is invalid.", cidr), HTTPStatus: http.StatusBadRequest}
	}
	_, vpcNet, vpcParseErr := net.ParseCIDR(vpc.CidrBlock)
	if vpcParseErr == nil {
		if !vpcNet.Contains(subnetNet.IP) || !vpcNet.Contains(lastIP(subnetNet)) {
			return nil, &model.ProviderError{Code: "InvalidSubnet.Range", Message: fmt.Sprintf("The CIDR '%s' is invalid.", cidr), HTTPStatus: http.StatusBadRequest}
		}
	}
	existingSubnets, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtSubnet, "")
	for _, e := range existingSubnets {
		var existing ec2Subnet
		if json.Unmarshal(e.Data, &existing) != nil || existing.VpcId != vpcId {
			continue
		}
		_, other, otherErr := net.ParseCIDR(existing.CidrBlock)
		if otherErr == nil && cidrsOverlap(subnetNet, other) {
			return nil, &model.ProviderError{Code: "InvalidSubnet.Conflict",
				Message:    fmt.Sprintf("The CIDR '%s' conflicts with another subnet", subnetNet.String()),
				HTTPStatus: http.StatusBadRequest}
		}
	}

	subnetId := newID("subnet")
	if customId := extractCustomID(nr.Params); customId != "" {
		subnetId = customId
	}

	tags := extractTagSpecifications(nr.Params)
	sn := ec2Subnet{
		SubnetId:                subnetId,
		State:                   "available",
		VpcId:                   vpcId,
		OwnerId:                 nr.AccountID,
		CidrBlock:               subnetNet.String(),
		AvailabilityZone:        az,
		AvailableIpAddressCount: (1 << (32 - ones)) - 5,
		MapPublicIpOnLaunch:     boolParam(nr.Params, "MapPublicIpOnLaunch"),
		Tags:                    tags,
	}
	data, _ := json.Marshal(sn)
	if err := p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtSubnet, ID: sn.SubnetId, Data: data}); err != nil {
		if err == store.ErrAlreadyExists {
			// Idempotent: return the existing subnet if same ID already exists.
			if entry, getErr := p.resources.Get(ctx, nr.AccountID, nr.Region, rtSubnet, subnetId); getErr == nil {
				var existing ec2Subnet
				json.Unmarshal(entry.Data, &existing)
				return provider.OK(map[string]any{"Subnet": subnetToWire(existing)}), nil
			}
		}
		return nil, err
	}
	if len(tags) > 0 {
		saveResourceTags(ctx, p.resources, nr.AccountID, nr.Region, sn.SubnetId, tags)
	}
	return provider.OK(map[string]any{"Subnet": subnetToWire(sn)}), nil
}

func lastIP(n *net.IPNet) net.IP {
	ip := n.IP.To4()
	if ip == nil {
		return n.IP
	}
	out := make(net.IP, len(ip))
	copy(out, ip)
	for i := range out {
		out[i] |= ^n.Mask[i]
	}
	return out
}

func cidrsOverlap(a, b *net.IPNet) bool {
	return a.Contains(b.IP) || b.Contains(a.IP)
}

func (p *ComputeProvider) DescribeSubnets(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	p.seedDefaultVPC(ctx, nr.AccountID, nr.Region)
	filterIds := extractIndexedParam(nr.Params, "SubnetId")
	filters := parseEC2Filters(nr.Params)
	if err := validateFilterNames(filters, "subnet-id", "vpc-id", "availability-zone", "cidr-block", "state", "default-for-az", "tag-key"); err != nil {
		return nil, err
	}
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, rtSubnet, "")
	if err != nil {
		return nil, err
	}
	subnets := []map[string]any{}
	for _, e := range entries {
		var sn ec2Subnet
		json.Unmarshal(e.Data, &sn)
		sn.Tags = loadResourceTags(ctx, p.resources, nr.AccountID, nr.Region, sn.SubnetId)
		if len(filterIds) > 0 && !containsStr(filterIds, sn.SubnetId) {
			continue
		}
		if !matchSubnet(sn, filters) {
			continue
		}
		subnets = append(subnets, subnetToWire(sn))
	}
	maxResults := 100
	if v, ok := nr.Params["MaxResults"].(float64); ok && v > 0 {
		maxResults = int(v)
	}
	token, _ := nr.Params["NextToken"].(string)
	page, next, pgErr := pagination.Paginate(subnets, maxResults, token, "DescribeSubnets")
	if pgErr != nil {
		return nil, model.NewProviderError("InvalidParameterValue", pgErr.Error(), 400)
	}
	data := map[string]any{"Subnets": page}
	if next != "" {
		data["NextToken"] = next
	}
	return provider.OK(data), nil
}

func (p *ComputeProvider) DeleteSubnet(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "SubnetId")
	p.resources.Delete(ctx, nr.AccountID, nr.Region, rtSubnet, id)
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtEC2Tags, id)
	return provider.OK(nil), nil
}

func (p *ComputeProvider) ModifySubnetAttribute(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "SubnetId")
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtSubnet, id)
	if err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "InvalidSubnetID.NotFound",
			Message: fmt.Sprintf("The subnet ID '%s' does not exist", id), HTTPStatus: http.StatusBadRequest}
	}
	if err != nil {
		return nil, err
	}
	var sn ec2Subnet
	if err := json.Unmarshal(e.Data, &sn); err != nil {
		return nil, err
	}
	changed := false
	if v, ok := nr.Params["MapPublicIpOnLaunch.Value"].(string); ok {
		sn.MapPublicIpOnLaunch = strings.EqualFold(v, "true")
		changed = true
	}
	if !changed {
		return nil, &model.ProviderError{Code: "InvalidParameterValue",
			Message: "No supported subnet attribute was supplied", HTTPStatus: http.StatusBadRequest}
	}
	data, _ := json.Marshal(sn)
	if err := p.resources.Update(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtSubnet, ID: id, Data: data}); err != nil {
		return nil, err
	}
	return provider.OK(nil), nil
}

// DescribeNetworkInterfaces reports the emulated ENI view. Interface VPC
// endpoints create one synthetic ENI per subnet; Terraform resolves those ENIs
// to build the endpoint's subnet_configuration.
func (p *ComputeProvider) DescribeNetworkInterfaces(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	filterIDs := extractIndexedParam(nr.Params, "NetworkInterfaceId")
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtVpcEndpoint, "")
	out := []map[string]any{}
	for _, e := range entries {
		var ep vpcEndpoint
		if json.Unmarshal(e.Data, &ep) != nil {
			continue
		}
		for _, subnetID := range ep.SubnetIds {
			eniID := eniIDFor(ep.VpcEndpointId, subnetID)
			if len(filterIDs) > 0 && !containsStr(filterIDs, eniID) {
				continue
			}
			out = append(out, map[string]any{
				"NetworkInterfaceId": eniID,
				"VpcId":              ep.VpcId,
				"SubnetId":           subnetID,
				"Status":             "in-use",
				"PrivateIpAddress":   "10.0.0.10",
				"OwnerId":            nr.AccountID,
			})
		}
	}
	return provider.OK(map[string]any{"NetworkInterfaces": out}), nil
}

func subnetToWire(sn ec2Subnet) map[string]any {
	return map[string]any{
		"SubnetId":                sn.SubnetId,
		"State":                   sn.State,
		"VpcId":                   sn.VpcId,
		"OwnerId":                 sn.OwnerId,
		"CidrBlock":               sn.CidrBlock,
		"AvailabilityZone":        sn.AvailabilityZone,
		"AvailableIpAddressCount": strconv.Itoa(sn.AvailableIpAddressCount),
		"DefaultForAz":            sn.IsDefault,
		"MapPublicIpOnLaunch":     sn.MapPublicIpOnLaunch,
		"Tags":                    sn.Tags,
	}
}

// ─── Internet Gateway operations ──────────────────────────────────────────────

type ec2IGW struct {
	InternetGatewayId string              `json:"InternetGatewayId"`
	OwnerId           string              `json:"OwnerId"`
	Attachments       []map[string]string `json:"Attachments"`
}

func (p *ComputeProvider) CreateInternetGateway(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	igw := ec2IGW{
		InternetGatewayId: newID("igw"),
		OwnerId:           nr.AccountID,
	}
	data, _ := json.Marshal(igw)
	p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtIGW, ID: igw.InternetGatewayId, Data: data})
	return provider.OK(map[string]any{"InternetGateway": map[string]any{
		"InternetGatewayId": igw.InternetGatewayId,
		"OwnerId":           igw.OwnerId,
	}}), nil
}

func (p *ComputeProvider) DescribeInternetGateways(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	p.seedDefaultVPC(ctx, nr.AccountID, nr.Region)
	filterIds := extractIndexedParam(nr.Params, "InternetGatewayId")
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtIGW, "")
	igws := []map[string]any{}
	for _, e := range entries {
		var igw ec2IGW
		json.Unmarshal(e.Data, &igw)
		if len(filterIds) > 0 && !containsStr(filterIds, igw.InternetGatewayId) {
			continue
		}
		atts := []map[string]any{}
		for _, att := range igw.Attachments {
			atts = append(atts, map[string]any{"VpcId": att["VpcId"], "State": "available"})
		}
		igws = append(igws, map[string]any{
			"InternetGatewayId": igw.InternetGatewayId,
			"OwnerId":           igw.OwnerId,
			"Attachments":       atts,
		})
	}
	return provider.OK(map[string]any{"InternetGateways": igws}), nil
}

func (p *ComputeProvider) DeleteInternetGateway(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "InternetGatewayId")
	p.resources.Delete(ctx, nr.AccountID, nr.Region, rtIGW, id)
	return provider.OK(nil), nil
}

func (p *ComputeProvider) AttachInternetGateway(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	igwId := strParam(nr.Params, "InternetGatewayId")
	vpcId := strParam(nr.Params, "VpcId")
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtIGW, igwId)
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidInternetGatewayID.NotFound", Message: "igw not found", HTTPStatus: http.StatusBadRequest}
	}
	if vpcId == "" {
		return nil, &model.ProviderError{Code: "MissingParameter", Message: "VpcId is required", HTTPStatus: http.StatusBadRequest}
	}
	if ok, err := p.VPCExists(ctx, nr.AccountID, nr.Region, vpcId); err != nil {
		return nil, err
	} else if !ok {
		return nil, &model.ProviderError{Code: "InvalidVpcID.NotFound",
			Message: fmt.Sprintf("The vpc ID '%s' does not exist", vpcId), HTTPStatus: http.StatusBadRequest}
	}
	var igw ec2IGW
	json.Unmarshal(e.Data, &igw)
	for _, att := range igw.Attachments {
		if att["VpcId"] == vpcId {
			return nil, &model.ProviderError{Code: "Resource.AlreadyAssociated",
				Message:    fmt.Sprintf("The internetGateway '%s' is already attached to vpc '%s'", igwId, vpcId),
				HTTPStatus: http.StatusBadRequest}
		}
	}
	igw.Attachments = append(igw.Attachments, map[string]string{"VpcId": vpcId, "State": "available"})
	data, _ := json.Marshal(igw)
	p.resources.Update(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtIGW, ID: igwId, Data: data})
	return provider.OK(nil), nil
}

func (p *ComputeProvider) DetachInternetGateway(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	igwId := strParam(nr.Params, "InternetGatewayId")
	vpcId := strParam(nr.Params, "VpcId")
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtIGW, igwId)
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidInternetGatewayID.NotFound", Message: "igw not found", HTTPStatus: http.StatusBadRequest}
	}
	var igw ec2IGW
	json.Unmarshal(e.Data, &igw)
	filtered := []map[string]string{}
	for _, att := range igw.Attachments {
		if att["VpcId"] != vpcId {
			filtered = append(filtered, att)
		}
	}
	igw.Attachments = filtered
	data, _ := json.Marshal(igw)
	p.resources.Update(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtIGW, ID: igwId, Data: data})
	return provider.OK(nil), nil
}

// ─── Route Table operations ───────────────────────────────────────────────────

type ec2RouteTable struct {
	RouteTableId string              `json:"RouteTableId"`
	VpcId        string              `json:"VpcId"`
	OwnerId      string              `json:"OwnerId"`
	Routes       []map[string]any    `json:"Routes"`
	Associations []map[string]string `json:"Associations,omitempty"`
	Tags         map[string]string   `json:"Tags"`
}

func (p *ComputeProvider) CreateRouteTable(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	vpcId := strParam(nr.Params, "VpcId")
	if vpcId == "" {
		return nil, &model.ProviderError{Code: "MissingParameter", Message: "VpcId is required", HTTPStatus: http.StatusBadRequest}
	}
	if ok, err := p.VPCExists(ctx, nr.AccountID, nr.Region, vpcId); err != nil {
		return nil, err
	} else if !ok {
		return nil, &model.ProviderError{Code: "InvalidVpcID.NotFound",
			Message: fmt.Sprintf("The vpc ID '%s' does not exist", vpcId), HTTPStatus: http.StatusBadRequest}
	}
	tags := extractTagSpecifications(nr.Params)
	rt := ec2RouteTable{
		RouteTableId: newID("rtb"),
		VpcId:        vpcId,
		OwnerId:      nr.AccountID,
		Routes: []map[string]any{
			{"DestinationCidrBlock": "local", "GatewayId": "local", "State": "active"},
		},
		Tags: tags,
	}
	data, _ := json.Marshal(rt)
	p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtRouteTable, ID: rt.RouteTableId, Data: data})
	if len(tags) > 0 {
		saveResourceTags(ctx, p.resources, nr.AccountID, nr.Region, rt.RouteTableId, tags)
	}
	return provider.OK(map[string]any{"RouteTable": rtToWire(rt)}), nil
}

func (p *ComputeProvider) DescribeRouteTables(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	p.seedDefaultVPC(ctx, nr.AccountID, nr.Region)
	filterIds := extractIndexedParam(nr.Params, "RouteTableId")
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtRouteTable, "")
	rts := []map[string]any{}
	for _, e := range entries {
		var rt ec2RouteTable
		json.Unmarshal(e.Data, &rt)
		rt.Tags = loadResourceTags(ctx, p.resources, nr.AccountID, nr.Region, rt.RouteTableId)
		if len(filterIds) > 0 && !containsStr(filterIds, rt.RouteTableId) {
			continue
		}
		rts = append(rts, rtToWire(rt))
	}
	return provider.OK(map[string]any{"RouteTables": rts}), nil
}

func (p *ComputeProvider) DeleteRouteTable(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "RouteTableId")
	p.resources.Delete(ctx, nr.AccountID, nr.Region, rtRouteTable, id)
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtEC2Tags, id)
	return provider.OK(nil), nil
}

func (p *ComputeProvider) CreateRoute(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	rtId := strParam(nr.Params, "RouteTableId")
	dest := strParam(nr.Params, "DestinationCidrBlock")
	gwId := strParam(nr.Params, "GatewayId")
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtRouteTable, rtId)
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidRouteTableID.NotFound", Message: "route table not found", HTTPStatus: http.StatusBadRequest}
	}
	if dest == "" {
		return nil, &model.ProviderError{Code: "MissingParameter",
			Message: "DestinationCidrBlock is required", HTTPStatus: http.StatusBadRequest}
	}
	if gwId != "" && gwId != "local" {
		if _, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtIGW, gwId); err != nil {
			return nil, &model.ProviderError{Code: "InvalidGatewayID.NotFound",
				Message: fmt.Sprintf("The gateway ID '%s' does not exist", gwId), HTTPStatus: http.StatusBadRequest}
		}
	}
	var rt ec2RouteTable
	json.Unmarshal(e.Data, &rt)
	rt.Routes = append(rt.Routes, map[string]any{
		"DestinationCidrBlock": dest,
		"GatewayId":            gwId,
		"State":                "active",
	})
	data, _ := json.Marshal(rt)
	p.resources.Update(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtRouteTable, ID: rtId, Data: data})
	return provider.OK(nil), nil
}

func (p *ComputeProvider) DeleteRoute(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	rtId := strParam(nr.Params, "RouteTableId")
	dest := strParam(nr.Params, "DestinationCidrBlock")
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtRouteTable, rtId)
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidRouteTableID.NotFound", Message: "route table not found", HTTPStatus: http.StatusBadRequest}
	}
	var rt ec2RouteTable
	json.Unmarshal(e.Data, &rt)
	filtered := []map[string]any{}
	for _, r := range rt.Routes {
		if str(r["DestinationCidrBlock"]) != dest {
			filtered = append(filtered, r)
		}
	}
	rt.Routes = filtered
	data, _ := json.Marshal(rt)
	p.resources.Update(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtRouteTable, ID: rtId, Data: data})
	return provider.OK(nil), nil
}

func (p *ComputeProvider) AssociateRouteTable(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	rtID := strParam(nr.Params, "RouteTableId")
	subnetID := strParam(nr.Params, "SubnetId")
	if rtID == "" || subnetID == "" {
		return nil, &model.ProviderError{Code: "MissingParameter",
			Message: "RouteTableId and SubnetId are required", HTTPStatus: http.StatusBadRequest}
	}
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtRouteTable, rtID)
	if err != nil {
		return nil, &model.ProviderError{Code: "InvalidRouteTableID.NotFound",
			Message: fmt.Sprintf("The route table ID '%s' does not exist", rtID), HTTPStatus: http.StatusBadRequest}
	}
	if _, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtSubnet, subnetID); err != nil {
		return nil, &model.ProviderError{Code: "InvalidSubnetID.NotFound",
			Message: fmt.Sprintf("The subnet ID '%s' does not exist", subnetID), HTTPStatus: http.StatusBadRequest}
	}
	var rt ec2RouteTable
	_ = json.Unmarshal(e.Data, &rt)
	assocID := newID("rtbassoc")
	rt.Associations = append(rt.Associations, map[string]string{
		"RouteTableAssociationId": assocID, "RouteTableId": rtID,
		"SubnetId": subnetID, "AssociationState": "associated",
	})
	data, _ := json.Marshal(rt)
	_ = p.resources.Update(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtRouteTable, ID: rtID, Data: data})
	return provider.OK(map[string]any{"AssociationId": assocID}), nil
}

func rtToWire(rt ec2RouteTable) map[string]any {
	m := map[string]any{
		"RouteTableId": rt.RouteTableId,
		"VpcId":        rt.VpcId,
		"OwnerId":      rt.OwnerId,
		"Routes":       rt.Routes,
		"Tags":         rt.Tags,
	}
	if len(rt.Associations) > 0 {
		assocs := make([]map[string]any, 0, len(rt.Associations))
		for _, a := range rt.Associations {
			assocs = append(assocs, map[string]any{
				"RouteTableAssociationId": a["RouteTableAssociationId"],
				"RouteTableId":            a["RouteTableId"],
				"SubnetId":                a["SubnetId"],
				"AssociationState":        map[string]any{"State": a["AssociationState"]},
			})
		}
		m["Associations"] = assocs
	}
	return m
}

// ─── NAT Gateway operations ───────────────────────────────────────────────────

type ec2NatGateway struct {
	NatGatewayId string    `json:"NatGatewayId"`
	VpcId        string    `json:"VpcId"`
	SubnetId     string    `json:"SubnetId"`
	State        string    `json:"State"`
	CreateTime   time.Time `json:"CreateTime"`
}

func (p *ComputeProvider) CreateNatGateway(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	subnetId := strParam(nr.Params, "SubnetId")
	ngw := ec2NatGateway{
		NatGatewayId: newID("nat"),
		SubnetId:     subnetId,
		State:        "available",
		CreateTime:   clock.Now(),
	}
	// Look up VPC from subnet
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtSubnet, "")
	for _, e := range entries {
		var sn ec2Subnet
		json.Unmarshal(e.Data, &sn)
		if sn.SubnetId == subnetId {
			ngw.VpcId = sn.VpcId
			break
		}
	}
	data, _ := json.Marshal(ngw)
	p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtNatGateway, ID: ngw.NatGatewayId, Data: data})
	return provider.OK(map[string]any{"NatGateway": ngwToWire(ngw)}), nil
}

func (p *ComputeProvider) DescribeNatGateways(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	filterIds := extractIndexedParam(nr.Params, "NatGatewayId")
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtNatGateway, "")
	ngws := []map[string]any{}
	for _, e := range entries {
		var ngw ec2NatGateway
		json.Unmarshal(e.Data, &ngw)
		if ngw.State == "deleted" {
			continue
		}
		if len(filterIds) > 0 && !containsStr(filterIds, ngw.NatGatewayId) {
			continue
		}
		ngws = append(ngws, ngwToWire(ngw))
	}
	return provider.OK(map[string]any{"NatGateways": ngws}), nil
}

func (p *ComputeProvider) DeleteNatGateway(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "NatGatewayId")
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtNatGateway, id)
	if err != nil {
		return nil, &model.ProviderError{Code: "NatGatewayNotFound", Message: "nat gateway not found", HTTPStatus: http.StatusBadRequest}
	}
	var ngw ec2NatGateway
	json.Unmarshal(e.Data, &ngw)
	ngw.State = "deleted"
	data, _ := json.Marshal(ngw)
	p.resources.Update(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtNatGateway, ID: id, Data: data})
	return provider.OK(map[string]any{"NatGatewayId": id}), nil
}

func ngwToWire(ngw ec2NatGateway) map[string]any {
	return map[string]any{
		"NatGatewayId": ngw.NatGatewayId,
		"VpcId":        ngw.VpcId,
		"SubnetId":     ngw.SubnetId,
		"State":        ngw.State,
		"CreateTime":   ngw.CreateTime.UTC().Format(time.RFC3339),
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

func boolParam(params map[string]any, key string) bool {
	if v, ok := params[key]; ok {
		switch b := v.(type) {
		case string:
			return strings.EqualFold(b, "true")
		case bool:
			return b
		}
	}
	return false
}

func intParam(params map[string]any, key string, def int) int {
	if v, ok := params[key]; ok {
		switch n := v.(type) {
		case string:
			i, _ := strconv.Atoi(n)
			return i
		case float64:
			return int(n)
		}
	}
	return def
}

func str(v any) string {
	if v == nil {
		return ""
	}
	switch s := v.(type) {
	case string:
		return s
	default:
		return fmt.Sprintf("%v", v)
	}
}

// extractIndexedParam collects EC2-style indexed params: "InstanceId.1", "InstanceId.2", ...
func extractIndexedParam(params map[string]any, prefix string) []string {
	result := []string{}
	for i := 1; ; i++ {
		key := fmt.Sprintf("%s.%d", prefix, i)
		v, ok := params[key]
		if !ok {
			break
		}
		if s, ok := v.(string); ok {
			result = append(result, s)
		}
	}
	return result
}

func extractCustomID(params map[string]any) string {
	for ts := 1; ; ts++ {
		tagKeyPrefix := fmt.Sprintf("TagSpecification.%d.Tag.", ts)
		found := false
		for t := 1; ; t++ {
			key := strParam(params, fmt.Sprintf("%s%d.Key", tagKeyPrefix, t))
			if key == "" {
				break
			}
			found = true
			if key == tagKeyCustomID {
				return strParam(params, fmt.Sprintf("%s%d.Value", tagKeyPrefix, t))
			}
		}
		if !found {
			break
		}
	}
	return ""
}

func containsStr(slice []string, s string) bool {
	for _, v := range slice {
		if v == s {
			return true
		}
	}
	return false
}

// Suppress unused import warning for strings package
var _ = strings.TrimSpace
