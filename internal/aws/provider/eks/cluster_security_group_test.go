package eks_test

import (
	"context"
	"fmt"
	"testing"

	"jaiscloud/internal/aws/provider/compute"
	"jaiscloud/internal/aws/provider/eks"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func sgTestNR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "test",
		Region:    "us-east-1",
		AccountID: "000000000000",
		Params:    params,
		ResourceID: func(resourceType, name string) string {
			return fmt.Sprintf("arn:aws:test:us-east-1:000000000000:%s/%s", resourceType, name)
		},
	}
}

func TestClusterCreatesAndDeletesSecurityGroup(t *testing.T) {
	ctx := context.Background()
	resources := store.NewMemoryResourceStore()
	computeP := compute.New(resources, "000000000000", "us-east-1")
	eksP := eks.NewWithClusterSecurityGroups(resources, computeP)

	vpcResp, err := computeP.CreateVpc(ctx, sgTestNR(map[string]any{"CidrBlock": "10.42.0.0/16"}))
	require.NoError(t, err)
	vpcID := fmt.Sprint(vpcResp.Data["Vpc"].(map[string]any)["VpcId"])

	var subnetIDs []string
	for i, cidr := range []string{"10.42.1.0/24", "10.42.2.0/24"} {
		subnetResp, err := computeP.CreateSubnet(ctx, sgTestNR(map[string]any{
			"VpcId":            vpcID,
			"CidrBlock":        cidr,
			"AvailabilityZone": fmt.Sprintf("us-east-1%c", 'a'+i),
		}))
		require.NoError(t, err)
		subnetIDs = append(subnetIDs, fmt.Sprint(subnetResp.Data["Subnet"].(map[string]any)["SubnetId"]))
	}

	createResp, err := eksP.CreateCluster(ctx, sgTestNR(map[string]any{
		"name": "demo",
		"resourcesVpcConfig": map[string]any{
			"subnetIds": []any{subnetIDs[0], subnetIDs[1]},
		},
	}))
	require.NoError(t, err)
	cluster := createResp.Data["cluster"].(map[string]any)
	vpcConfig := cluster["resourcesVpcConfig"].(map[string]any)
	sgID := fmt.Sprint(vpcConfig["clusterSecurityGroupId"])
	require.NotEmpty(t, sgID)

	descResp, err := computeP.DescribeSecurityGroups(ctx, sgTestNR(map[string]any{
		"Filter.1.Name":    "tag:Name",
		"Filter.1.Value.1": "eks-cluster-sg-demo-*",
	}))
	require.NoError(t, err)
	groups := descResp.Data["SecurityGroups"].([]map[string]any)
	require.Len(t, groups, 1)
	assert.Equal(t, sgID, fmt.Sprint(groups[0]["GroupId"]))
	assert.Equal(t, "eks-cluster-sg-demo-"+sgID[3:], fmt.Sprint(groups[0]["GroupName"]))
	tags := groups[0]["Tags"].(map[string]string)
	assert.Equal(t, "demo", tags["aws:eks:cluster-name"])
	assert.Equal(t, "owned", tags["kubernetes.io/cluster/demo"])

	ingress := groups[0]["IngressRules"].([]map[string]any)
	require.Len(t, ingress, 1)
	egress := groups[0]["EgressRules"].([]map[string]any)
	require.Len(t, egress, 1)

	_, err = computeP.DeleteSecurityGroup(ctx, sgTestNR(map[string]any{"GroupId": sgID}))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "dependent object")

	_, err = eksP.DeleteCluster(ctx, sgTestNR(map[string]any{"name": "demo"}))
	require.NoError(t, err)

	descResp, err = computeP.DescribeSecurityGroups(ctx, sgTestNR(map[string]any{
		"Filter.1.Name":    "tag:Name",
		"Filter.1.Value.1": "eks-cluster-sg-demo-*",
	}))
	require.NoError(t, err)
	assert.Empty(t, descResp.Data["SecurityGroups"].([]map[string]any))
}
