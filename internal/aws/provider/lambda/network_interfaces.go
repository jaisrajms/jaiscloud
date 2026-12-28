package lambda

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strconv"

	"jaiscloud/internal/store"
)

const (
	resTypeNetworkInterface = "ec2_network_interface"
	lambdaENIManagedBy      = "lambda"
)

type lambdaENIAttachment struct {
	AttachmentId        string `json:"AttachmentId,omitempty"`
	InstanceId          string `json:"InstanceId,omitempty"`
	InstanceOwnerId     string `json:"InstanceOwnerId,omitempty"`
	Status              string `json:"Status,omitempty"`
	DeleteOnTermination bool   `json:"DeleteOnTermination,omitempty"`
}

// lambdaNetworkInterface mirrors the EC2 provider's durable ENI record. It is
// stored directly in the shared resource store so DescribeNetworkInterfaces and
// DeleteNetworkInterface in the Compute provider see Lambda VPC interfaces.
type lambdaNetworkInterface struct {
	NetworkInterfaceId string               `json:"NetworkInterfaceId"`
	VpcId              string               `json:"VpcId"`
	SubnetId           string               `json:"SubnetId"`
	Status             string               `json:"Status"`
	PrivateIpAddress   string               `json:"PrivateIpAddress,omitempty"`
	OwnerId            string               `json:"OwnerId,omitempty"`
	Description        string               `json:"Description,omitempty"`
	InterfaceType      string               `json:"InterfaceType,omitempty"`
	AvailabilityZone   string               `json:"AvailabilityZone,omitempty"`
	SecurityGroupIds   []string             `json:"SecurityGroupIds,omitempty"`
	Attachment         *lambdaENIAttachment `json:"Attachment,omitempty"`
	RequesterManaged   bool                 `json:"RequesterManaged,omitempty"`
	RequesterId        string               `json:"RequesterId,omitempty"`
	SourceDestCheck    *bool                `json:"SourceDestCheck,omitempty"`
	Tags               map[string]string    `json:"Tags,omitempty"`
	LambdaFunctionName string               `json:"LambdaFunctionName,omitempty"`
	ManagedBy          string               `json:"ManagedBy,omitempty"`
	Legacy             bool                 `json:"Legacy,omitempty"`
}

func lambdaENIID(account, region, functionName, subnetID string) string {
	sum := sha256.Sum256([]byte(account + "|" + region + "|" + functionName + "|" + subnetID))
	return "eni-" + hex.EncodeToString(sum[:4])
}

func lambdaENIAttachmentID(eniID string) string {
	sum := sha256.Sum256([]byte("attach|" + eniID))
	return "eni-attach-" + hex.EncodeToString(sum[:4])
}

func (p *FunctionProvider) lambdaNetworkInterfaces(ctx context.Context, account, region, functionName string) map[string]lambdaNetworkInterface {
	out := map[string]lambdaNetworkInterface{}
	entries, err := p.resources.List(ctx, account, region, resTypeNetworkInterface, "")
	if err != nil {
		return out
	}
	for _, e := range entries {
		var ni lambdaNetworkInterface
		if json.Unmarshal(e.Data, &ni) != nil || ni.NetworkInterfaceId == "" {
			continue
		}
		if ni.LambdaFunctionName != functionName || ni.ManagedBy != lambdaENIManagedBy {
			continue
		}
		out[ni.SubnetId] = ni
	}
	return out
}

func (p *FunctionProvider) subnetENIMetadata(ctx context.Context, account, region, subnetID string) (vpcID, az, cidr string) {
	if e, err := p.resources.Get(ctx, account, region, "ec2_subnet", subnetID); err == nil {
		var sn struct {
			SubnetId         string `json:"SubnetId"`
			VpcId            string `json:"VpcId"`
			CidrBlock        string `json:"CidrBlock"`
			AvailabilityZone string `json:"AvailabilityZone"`
		}
		if json.Unmarshal(e.Data, &sn) == nil {
			return sn.VpcId, sn.AvailabilityZone, sn.CidrBlock
		}
	}
	if entries, err := p.resources.List(ctx, account, region, "ec2_subnet", ""); err == nil {
		for _, e := range entries {
			var sn struct {
				SubnetId         string `json:"SubnetId"`
				VpcId            string `json:"VpcId"`
				CidrBlock        string `json:"CidrBlock"`
				AvailabilityZone string `json:"AvailabilityZone"`
			}
			if json.Unmarshal(e.Data, &sn) != nil {
				continue
			}
			if sn.SubnetId == subnetID || e.ID == subnetID {
				return sn.VpcId, sn.AvailabilityZone, sn.CidrBlock
			}
		}
	}
	return "", "", ""
}

func saveLambdaNetworkInterface(ctx context.Context, res store.ResourceStore, account, region string, ni lambdaNetworkInterface) error {
	data, err := json.Marshal(ni)
	if err != nil {
		return err
	}
	return res.Upsert(ctx, account, region, store.ResourceEntry{
		Type: resTypeNetworkInterface,
		ID:   ni.NetworkInterfaceId,
		Data: data,
	})
}

// syncLambdaNetworkInterfaces brings the persisted ENI view in line with a
// function's VpcConfig. Interfaces for retained subnets stay in-use with the
// current security groups; interfaces for removed subnets are detached and
// kept as legacy ENIs for later cleanup through DeleteNetworkInterface.
func (p *FunctionProvider) syncLambdaNetworkInterfaces(ctx context.Context, account, region string, cfg functionConfig) error {
	existing := p.lambdaNetworkInterfaces(ctx, account, region, cfg.FunctionName)
	desired := map[string]bool{}
	if cfg.VpcConfig != nil {
		for _, subnetID := range cfg.VpcConfig.SubnetIds {
			if subnetID == "" {
				continue
			}
			desired[subnetID] = true
		}
	}

	for subnetID, ni := range existing {
		if desired[subnetID] {
			continue
		}
		ni.Status = "available"
		ni.Attachment = nil
		ni.Legacy = true
		ni.LambdaFunctionName = ""
		ni.Description = "AWS Lambda VPC ENI (detached)"
		if err := saveLambdaNetworkInterface(ctx, p.resources, account, region, ni); err != nil {
			return err
		}
	}

	if cfg.VpcConfig == nil {
		return nil
	}
	for i, subnetID := range cfg.VpcConfig.SubnetIds {
		if subnetID == "" {
			continue
		}
		ni, ok := existing[subnetID]
		if !ok {
			eniID := lambdaENIID(account, region, cfg.FunctionName, subnetID)
			// Reuse a previously detached ENI id when one already exists.
			if e, err := p.resources.Get(ctx, account, region, resTypeNetworkInterface, eniID); err == nil {
				var old lambdaNetworkInterface
				if json.Unmarshal(e.Data, &old) == nil && old.SubnetId == subnetID {
					ni = old
					ok = true
				}
			}
			if !ok {
				vpcID, az, _ := p.subnetENIMetadata(ctx, account, region, subnetID)
				if vpcID == "" {
					vpcID = cfg.VpcConfig.VpcId
				}
				ni = lambdaNetworkInterface{
					NetworkInterfaceId: eniID,
					VpcId:              vpcID,
					SubnetId:           subnetID,
					OwnerId:            account,
					AvailabilityZone:   az,
					PrivateIpAddress:   lambdaENIPrivateIP(account, region, cfg.FunctionName, subnetID, i),
					InterfaceType:      "lambda",
					RequesterManaged:   true,
					RequesterId:        "aws-lambda",
					ManagedBy:          lambdaENIManagedBy,
				}
			}
		}
		ni.OwnerId = account
		ni.VpcId = cfg.VpcConfig.VpcId
		if ni.VpcId == "" {
			ni.VpcId, _, _ = p.subnetENIMetadata(ctx, account, region, subnetID)
		}
		ni.InterfaceType = "lambda"
		ni.Status = "in-use"
		ni.Legacy = false
		ni.ManagedBy = lambdaENIManagedBy
		ni.LambdaFunctionName = cfg.FunctionName
		ni.Description = "AWS Lambda VPC ENI: " + cfg.FunctionArn
		ni.SecurityGroupIds = append([]string(nil), cfg.VpcConfig.SecurityGroupIds...)
		ni.RequesterManaged = true
		ni.RequesterId = "aws-lambda"
		ni.Attachment = &lambdaENIAttachment{
			AttachmentId:    lambdaENIAttachmentID(ni.NetworkInterfaceId),
			InstanceOwnerId: account,
			Status:          "attached",
		}
		if err := saveLambdaNetworkInterface(ctx, p.resources, account, region, ni); err != nil {
			return err
		}
	}
	return nil
}

func (p *FunctionProvider) detachLambdaNetworkInterfaces(ctx context.Context, account, region, functionName string) error {
	return p.syncLambdaNetworkInterfaces(ctx, account, region, functionConfig{
		FunctionName: functionName,
		VpcConfig:    nil,
	})
}

func lambdaENIPrivateIP(account, region, functionName, subnetID string, index int) string {
	sum := sha256.Sum256([]byte(account + "|" + region + "|" + functionName + "|" + subnetID))
	// Keep addresses in the common 10.x private range and stable per ENI.
	b2 := int(sum[0]) % 200
	b3 := int(sum[1]) % 240
	return "10." + strconv.Itoa(20+b2) + "." + strconv.Itoa(b3) + "." + strconv.Itoa(10+(index%200))
}
