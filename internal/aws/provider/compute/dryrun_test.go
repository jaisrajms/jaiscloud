package compute_test

import (
	"net/http"
	"testing"

	"jaiscloud/internal/aws/provider/compute"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDryRunVpcEndpointDoesNotMutate(t *testing.T) {
	p := compute.New(store.NewMemoryResourceStore(), "000000000000", "us-east-1")
	routes := p.Routes()

	before := callCompute(t, routes, "DescribeVpcEndpoints", map[string]any{})
	require.Empty(t, before["VpcEndpoints"])

	pe := callComputeErr(t, routes, "CreateVpcEndpoint", map[string]any{
		"DryRun":          "true",
		"VpcId":           "vpc-dflt00000000",
		"ServiceName":     "com.amazonaws.us-east-1.s3",
		"VpcEndpointType": "Gateway",
	})
	assert.Equal(t, "DryRunOperation", pe.Code)
	assert.Equal(t, "Request would have succeeded, but DryRun flag is set.", pe.Message)
	assert.Equal(t, http.StatusPreconditionFailed, pe.HTTPStatus)

	after := callCompute(t, routes, "DescribeVpcEndpoints", map[string]any{})
	assert.Empty(t, after["VpcEndpoints"], "dry run must not create an endpoint")

	invalid := callComputeErr(t, routes, "CreateVpcEndpoint", map[string]any{
		"DryRun":          "true",
		"VpcId":           "vpc-does-not-exist",
		"ServiceName":     "com.amazonaws.us-east-1.s3",
		"VpcEndpointType": "Gateway",
	})
	assert.Equal(t, "InvalidVpcID.NotFound", invalid.Code)

	created := callCompute(t, routes, "CreateVpcEndpoint", map[string]any{
		"DryRun":          "false",
		"VpcId":           "vpc-dflt00000000",
		"ServiceName":     "com.amazonaws.us-east-1.s3",
		"VpcEndpointType": "Gateway",
	})
	id := created["VpcEndpoint"].(map[string]any)["VpcEndpointId"].(string)
	require.NotEmpty(t, id)

	deleted := callComputeErr(t, routes, "DeleteVpcEndpoints", map[string]any{
		"DryRun":          "true",
		"VpcEndpointId.1": id,
	})
	assert.Equal(t, "DryRunOperation", deleted.Code)

	stillThere := callCompute(t, routes, "DescribeVpcEndpoints", map[string]any{"VpcEndpointId.1": id})
	require.Len(t, stillThere["VpcEndpoints"], 1, "dry-run delete must not remove the endpoint")
}

func TestDryRunSecurityGroupAndInstanceOperationsDoNotMutate(t *testing.T) {
	p := compute.New(store.NewMemoryResourceStore(), "000000000000", "us-east-1")
	routes := p.Routes()

	pe := callComputeErr(t, routes, "CreateSecurityGroup", map[string]any{
		"DryRun":           "true",
		"GroupName":        "dry-run-sg",
		"GroupDescription": "must not exist",
		"VpcId":            "vpc-dflt00000000",
	})
	assert.Equal(t, "DryRunOperation", pe.Code)
	groups := callCompute(t, routes, "DescribeSecurityGroups", map[string]any{})
	assert.NotContains(t, groupNames(groups), "dry-run-sg")

	callCompute(t, routes, "CreateSecurityGroup", map[string]any{
		"GroupName":        "real-sg",
		"GroupDescription": "exists",
		"VpcId":            "vpc-dflt00000000",
	})
	groups = callCompute(t, routes, "DescribeSecurityGroups", map[string]any{})
	require.Contains(t, groupNames(groups), "real-sg")
	groupID := ""
	for _, g := range groups["SecurityGroups"].([]map[string]any) {
		if g["GroupName"] == "real-sg" {
			groupID = g["GroupId"].(string)
		}
	}
	require.NotEmpty(t, groupID)

	pe = callComputeErr(t, routes, "DeleteSecurityGroup", map[string]any{
		"DryRun":  "true",
		"GroupId": groupID,
	})
	assert.Equal(t, "DryRunOperation", pe.Code)
	groups = callCompute(t, routes, "DescribeSecurityGroups", map[string]any{})
	assert.Contains(t, groupNames(groups), "real-sg")

	pe = callComputeErr(t, routes, "RunInstances", map[string]any{
		"DryRun":   "true",
		"ImageId":  "ami-123",
		"MinCount": "1",
		"MaxCount": "1",
	})
	assert.Equal(t, "DryRunOperation", pe.Code)
	instances := callCompute(t, routes, "DescribeInstances", map[string]any{})
	assert.Empty(t, instances["Reservations"])
}

func groupNames(data map[string]any) []string {
	groups, _ := data["SecurityGroups"].([]map[string]any)
	names := make([]string, 0, len(groups))
	for _, g := range groups {
		if name, ok := g["GroupName"].(string); ok {
			names = append(names, name)
		}
	}
	return names
}

func TestDryRunUnsupportedOperationIsRefused(t *testing.T) {
	p := compute.New(store.NewMemoryResourceStore(), "000000000000", "us-east-1")
	routes := p.Routes()

	before := callCompute(t, routes, "DescribeVpcs", map[string]any{"VpcId.1": "vpc-dflt00000000"})
	pe := callComputeErr(t, routes, "ModifyVpcAttribute", map[string]any{
		"DryRun":             "true",
		"VpcId":              "vpc-dflt00000000",
		"EnableDnsHostnames": "true",
		"EnableDnsSupport":   "false",
	})
	assert.Equal(t, "InvalidParameter", pe.Code)
	after := callCompute(t, routes, "DescribeVpcs", map[string]any{"VpcId.1": "vpc-dflt00000000"})
	assert.Equal(t, before, after)
}
