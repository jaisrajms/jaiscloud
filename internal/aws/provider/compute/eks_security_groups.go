package compute

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"jaiscloud/internal/store"
)

// EnsureEKSSecurityGroup creates (or finds) the security group that Amazon EKS
// owns for a cluster and returns its ID. It is idempotent for a cluster name,
// which lets an interrupted cluster creation be repaired by a later call.
func (p *ComputeProvider) EnsureEKSSecurityGroup(ctx context.Context, account, region, clusterName, kubernetesVersion string, subnetIDs []string) (string, error) {
	vpcID, err := p.vpcForSubnets(ctx, account, region, subnetIDs)
	if err != nil || vpcID == "" {
		return "", err
	}

	entries, err := p.resources.List(ctx, account, region, rtSecurityGroup, "")
	if err != nil {
		return "", err
	}
	for _, e := range entries {
		var sg securityGroup
		if json.Unmarshal(e.Data, &sg) != nil {
			continue
		}
		if sg.VpcId != vpcID {
			continue
		}
		tags := loadResourceTags(ctx, p.resources, account, region, sg.GroupId)
		if tags["aws:eks:cluster-name"] == clusterName &&
			tags["kubernetes.io/cluster/"+clusterName] == "owned" {
			return sg.GroupId, nil
		}
	}

	groupID := newID("sg")
	groupName := fmt.Sprintf("eks-cluster-sg-%s-%s", clusterName, strings.TrimPrefix(groupID, "sg-"))
	tags := map[string]string{
		"Name":                                 groupName,
		"aws:eks:cluster-name":                 clusterName,
		"kubernetes.io/cluster/" + clusterName: "owned",
	}
	rules := []sgRule{
		{
			SecurityGroupRuleId: newID("sgr"),
			IsEgress:            false,
			IpProtocol:          "-1",
			FromPort:            "-1",
			ToPort:              "-1",
			ReferencedGroupId:   groupID,
			ReferencedUserId:    account,
			ReferencedVpcId:     vpcID,
		},
		{
			SecurityGroupRuleId: newID("sgr"),
			IsEgress:            true,
			IpProtocol:          "-1",
			FromPort:            "-1",
			ToPort:              "-1",
			CidrIpv4:            "0.0.0.0/0",
		},
	}
	if kubernetesVersionAtLeast133(kubernetesVersion) {
		rules = append(rules, sgRule{
			SecurityGroupRuleId: newID("sgr"),
			IsEgress:            true,
			IpProtocol:          "-1",
			FromPort:            "-1",
			ToPort:              "-1",
			ReferencedGroupId:   groupID,
			ReferencedUserId:    account,
			ReferencedVpcId:     vpcID,
		})
	}
	sg := securityGroup{
		GroupId:     groupID,
		GroupName:   groupName,
		Description: "EKS cluster security group for cluster " + clusterName,
		VpcId:       vpcID,
		OwnerId:     account,
		Rules:       rules,
		Tags:        tags,
	}
	data, err := json.Marshal(sg)
	if err != nil {
		return "", err
	}
	if err := p.resources.Create(ctx, account, region, store.ResourceEntry{Type: rtSecurityGroup, ID: groupID, Data: data}); err != nil {
		return "", err
	}
	saveResourceTags(ctx, p.resources, account, region, groupID, tags)
	return groupID, nil
}

// DeleteEKSSecurityGroup removes an EKS-managed security group without the
// user-facing dependency check; deleting a cluster is allowed to remove it.
func (p *ComputeProvider) DeleteEKSSecurityGroup(ctx context.Context, account, region, groupID string) error {
	if groupID == "" {
		return nil
	}
	if err := p.resources.Delete(ctx, account, region, rtSecurityGroup, groupID); err != nil && err != store.ErrNotFound {
		return err
	}
	_ = p.resources.Delete(ctx, account, region, rtEC2Tags, groupID)
	return nil
}

func (p *ComputeProvider) vpcForSubnets(ctx context.Context, account, region string, subnetIDs []string) (string, error) {
	if len(subnetIDs) == 0 {
		return "", nil
	}
	vpcID := ""
	for _, subnetID := range subnetIDs {
		e, err := p.resources.Get(ctx, account, region, rtSubnet, subnetID)
		if err != nil {
			if err == store.ErrNotFound {
				// Older emulator states and SDK smoke tests create clusters with
				// synthetic subnet IDs. There is no VPC to place a group in, so
				// leave clusterSecurityGroupId empty rather than failing creation.
				return "", nil
			}
			return "", err
		}
		var sn ec2Subnet
		if err := json.Unmarshal(e.Data, &sn); err != nil {
			return "", err
		}
		if vpcID == "" {
			vpcID = sn.VpcId
		} else if sn.VpcId != vpcID {
			return "", nil
		}
	}
	return vpcID, nil
}

func kubernetesVersionAtLeast133(version string) bool {
	parts := strings.Split(strings.TrimPrefix(version, "v"), ".")
	if len(parts) < 2 {
		return false
	}
	major, err1 := strconv.Atoi(parts[0])
	minor, err2 := strconv.Atoi(parts[1])
	if err1 != nil || err2 != nil {
		return false
	}
	return major > 1 || (major == 1 && minor >= 33)
}

func (p *ComputeProvider) securityGroupUsedByEKSCluster(ctx context.Context, account, region, groupID string) (bool, error) {
	entries, err := p.resources.List(ctx, account, region, "eks_cluster", "")
	if err != nil {
		return false, err
	}
	for _, e := range entries {
		var cluster struct {
			ResourcesVpcConfig struct {
				ClusterSecurityGroupID string `json:"clusterSecurityGroupId"`
			} `json:"resourcesVpcConfig"`
		}
		if json.Unmarshal(e.Data, &cluster) == nil && cluster.ResourcesVpcConfig.ClusterSecurityGroupID == groupID {
			return true, nil
		}
	}
	return false, nil
}
