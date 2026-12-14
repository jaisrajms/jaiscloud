package compute_test

import (
	"testing"

	"jaiscloud/internal/aws/provider/compute"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSecurityGroupReferencesAreValidated(t *testing.T) {
	p := compute.New(store.NewMemoryResourceStore(), "000000000000", "us-east-1")
	routes := p.Routes()
	createTestVPC(t, routes, "vpc-a2")

	callCompute(t, routes, "CreateSecurityGroup", map[string]any{
		"GroupName": "web", "GroupDescription": "web", "VpcId": "vpc-a2",
	})
	perr := callComputeErr(t, routes, "CreateSecurityGroup", map[string]any{
		"GroupName": "web", "GroupDescription": "duplicate", "VpcId": "vpc-a2",
	})
	assert.Equal(t, "InvalidGroup.Duplicate", perr.Code)

	perr = callComputeErr(t, routes, "CreateSecurityGroup", map[string]any{
		"GroupName": "other", "GroupDescription": "other", "VpcId": "vpc-missing",
	})
	assert.Equal(t, "InvalidVpcID.NotFound", perr.Code)
}

func TestRunInstancesValidatesAndReturnsVpc(t *testing.T) {
	p := compute.New(store.NewMemoryResourceStore(), "000000000000", "us-east-1")
	routes := p.Routes()
	createTestVPC(t, routes, "vpc-a2")

	subnet := callCompute(t, routes, "CreateSubnet", map[string]any{
		"VpcId": "vpc-a2", "CidrBlock": "10.0.1.0/24",
	})
	subnetID := subStr(subnet["Subnet"])
	sg := callCompute(t, routes, "CreateSecurityGroup", map[string]any{
		"GroupName": "web", "GroupDescription": "web", "VpcId": "vpc-a2",
	})
	sgID := subStr(sg["GroupId"])

	callCompute(t, routes, "RunInstances", map[string]any{
		"ImageId": "ami-123", "MinCount": "1", "MaxCount": "1",
		"SubnetId": subnetID, "SecurityGroupId.1": sgID,
	})

	desc := callCompute(t, routes, "DescribeInstances", map[string]any{})
	instances := desc["Reservations"].([]map[string]any)[0]["Instances"].([]map[string]any)
	require.Len(t, instances, 1)
	assert.Equal(t, "vpc-a2", instances[0]["VpcId"], "RunInstances dropped the subnet's VPC")
	assert.Equal(t, subnetID, instances[0]["SubnetId"])

	perr := callComputeErr(t, routes, "RunInstances", map[string]any{
		"ImageId": "ami-123", "MinCount": "1", "MaxCount": "1", "SubnetId": "subnet-missing",
	})
	assert.Equal(t, "InvalidSubnetID.NotFound", perr.Code)
}

func TestRouteTableAndGatewayReferences(t *testing.T) {
	p := compute.New(store.NewMemoryResourceStore(), "000000000000", "us-east-1")
	routes := p.Routes()
	createTestVPC(t, routes, "vpc-a2")

	perr := callComputeErr(t, routes, "CreateRouteTable", map[string]any{"VpcId": "vpc-missing"})
	assert.Equal(t, "InvalidVpcID.NotFound", perr.Code)

	igw := callCompute(t, routes, "CreateInternetGateway", map[string]any{})
	igwID := subStr(igw["InternetGateway"])
	perr = callComputeErr(t, routes, "AttachInternetGateway", map[string]any{
		"InternetGatewayId": igwID, "VpcId": "vpc-missing",
	})
	assert.Equal(t, "InvalidVpcID.NotFound", perr.Code)

	callCompute(t, routes, "AttachInternetGateway", map[string]any{
		"InternetGatewayId": igwID, "VpcId": "vpc-a2",
	})
	perr = callComputeErr(t, routes, "AttachInternetGateway", map[string]any{
		"InternetGatewayId": igwID, "VpcId": "vpc-a2",
	})
	assert.Equal(t, "Resource.AlreadyAssociated", perr.Code)

	rt := callCompute(t, routes, "CreateRouteTable", map[string]any{"VpcId": "vpc-a2"})
	rtID := subStr(rt["RouteTable"])
	perr = callComputeErr(t, routes, "CreateRoute", map[string]any{
		"RouteTableId": rtID, "DestinationCidrBlock": "0.0.0.0/0", "GatewayId": "igw-missing",
	})
	assert.Equal(t, "InvalidGatewayID.NotFound", perr.Code)

	callCompute(t, routes, "CreateRoute", map[string]any{
		"RouteTableId": rtID, "DestinationCidrBlock": "0.0.0.0/0", "GatewayId": igwID,
	})

	subnet := callCompute(t, routes, "CreateSubnet", map[string]any{
		"VpcId": "vpc-a2", "CidrBlock": "10.0.2.0/24",
	})
	subnetID := subStr(subnet["Subnet"])
	assoc := callCompute(t, routes, "AssociateRouteTable", map[string]any{
		"RouteTableId": rtID, "SubnetId": subnetID,
	})
	require.NotEmpty(t, assoc["AssociationId"])

	desc := callCompute(t, routes, "DescribeRouteTables", map[string]any{"RouteTableId.1": rtID})
	table := desc["RouteTables"].([]map[string]any)[0]
	assocs := table["Associations"].([]map[string]any)
	require.Len(t, assocs, 1)
	assert.Equal(t, subnetID, assocs[0]["SubnetId"])
}

func subStr(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	m, _ := v.(map[string]any)
	for _, k := range []string{"SubnetId", "GroupId", "InternetGatewayId", "RouteTableId"} {
		if s, ok := m[k].(string); ok {
			return s
		}
	}
	return ""
}
