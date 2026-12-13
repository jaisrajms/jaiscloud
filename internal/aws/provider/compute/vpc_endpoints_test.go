package compute_test

import (
	"testing"

	"jaiscloud/internal/aws/provider/compute"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestVpcEndpointServiceCatalogAndCRUD(t *testing.T) {
	p := compute.New(store.NewMemoryResourceStore(), "000000000000", "us-east-1")
	routes := p.Routes()

	services := callCompute(t, routes, "DescribeVpcEndpointServices", map[string]any{
		"ServiceName.1": "com.amazonaws.us-east-1.kinesis-streams",
	})
	details := services["ServiceDetails"].([]map[string]any)
	require.Len(t, details, 1)
	assert.Equal(t, "com.amazonaws.us-east-1.kinesis-streams", details[0]["ServiceName"])
	assert.Equal(t, "kinesis.us-east-1.amazonaws.com", details[0]["PrivateDnsName"])

	pe := callComputeErr(t, routes, "DescribeVpcEndpointServices", map[string]any{
		"ServiceName.1": "com.amazonaws.us-east-1.not-a-service",
	})
	assert.Equal(t, "InvalidServiceName", pe.Code)

	created := callCompute(t, routes, "CreateVpcEndpoint", map[string]any{
		"VpcId":                          "vpc-dflt00000000",
		"ServiceName":                    "com.amazonaws.us-east-1.kinesis-streams",
		"VpcEndpointType":                "Interface",
		"SubnetId.1":                     "subnet-dflt000000000001",
		"SecurityGroupId.1":              "sg-dflt00000000",
		"PrivateDnsEnabled":              "true",
		"PolicyDocument":                 `{"Version":"2012-10-17","Statement":[]}`,
		"TagSpecification.1.Tag.1.Key":   "env",
		"TagSpecification.1.Tag.1.Value": "prod",
	})
	ep := created["VpcEndpoint"].(map[string]any)
	epID := ep["VpcEndpointId"].(string)
	require.NotEmpty(t, epID)
	assert.Equal(t, true, ep["PrivateDnsEnabled"])
	groups := ep["Groups"].([]map[string]any)
	require.Len(t, groups, 1)
	require.NotEmpty(t, ep["DnsEntries"])
	require.NotEmpty(t, ep["NetworkInterfaceIds"])

	described := callCompute(t, routes, "DescribeVpcEndpoints", map[string]any{"VpcEndpointId.1": epID})
	endpoints := described["VpcEndpoints"].([]map[string]any)
	require.Len(t, endpoints, 1)
	assert.Equal(t, "com.amazonaws.us-east-1.kinesis-streams", endpoints[0]["ServiceName"])
	assert.Equal(t, []string{"subnet-dflt000000000001"}, endpoints[0]["SubnetIds"])

	callCompute(t, routes, "ModifyVpcEndpoint", map[string]any{
		"VpcEndpointId":    epID,
		"PolicyDocument":   `{"Version":"2012-10-17","Statement":[{"Effect":"Allow"}]}`,
		"RemoveSubnetId.1": "subnet-dflt000000000001",
		"AddSubnetId.1":    "subnet-dflt000000000002",
	})
	described = callCompute(t, routes, "DescribeVpcEndpoints", map[string]any{"VpcEndpointId.1": epID})
	endpoints = described["VpcEndpoints"].([]map[string]any)
	assert.Contains(t, endpoints[0]["PolicyDocument"], `"Effect":"Allow"`)
	assert.Equal(t, []string{"subnet-dflt000000000002"}, endpoints[0]["SubnetIds"])

	deleted := callCompute(t, routes, "DeleteVpcEndpoints", map[string]any{"VpcEndpointId.1": epID})
	assert.Empty(t, deleted["Unsuccessful"].([]map[string]any))
	described = callCompute(t, routes, "DescribeVpcEndpoints", map[string]any{"VpcEndpointId.1": epID})
	assert.Empty(t, described["VpcEndpoints"].([]map[string]any))
}

func TestVpcEndpointServiceCatalogEnvOverrides(t *testing.T) {
	t.Setenv("JAISCLOUD_VPC_ENDPOINT_SERVICES", "datasync, kinesis-streams:Gateway, custom-svc:gateway, ignored:Bogus")
	p := compute.New(store.NewMemoryResourceStore(), "000000000000", "us-east-1")
	routes := p.Routes()

	datasync := callCompute(t, routes, "DescribeVpcEndpointServices", map[string]any{
		"ServiceName.1": "com.amazonaws.us-east-1.datasync",
	})
	details := datasync["ServiceDetails"].([]map[string]any)
	require.Len(t, details, 1)
	assert.Equal(t, "datasync.us-east-1.amazonaws.com", details[0]["PrivateDnsName"])

	override := callCompute(t, routes, "DescribeVpcEndpointServices", map[string]any{
		"ServiceName.1": "com.amazonaws.us-east-1.kinesis-streams",
	})
	details = override["ServiceDetails"].([]map[string]any)
	require.Len(t, details, 1)
	assert.Equal(t, "Gateway", details[0]["ServiceType"].([]map[string]any)[0]["ServiceType"])

	custom := callCompute(t, routes, "DescribeVpcEndpointServices", map[string]any{
		"ServiceName.1": "com.amazonaws.us-east-1.custom-svc",
	})
	details = custom["ServiceDetails"].([]map[string]any)
	require.Len(t, details, 1)
	assert.Equal(t, "Gateway", details[0]["ServiceType"].([]map[string]any)[0]["ServiceType"])

	assert.NotContains(t, details[0]["ServiceName"], "ignored")
	pe := callComputeErr(t, routes, "DescribeVpcEndpointServices", map[string]any{
		"ServiceName.1": "com.amazonaws.us-east-1.ignored",
	})
	assert.Equal(t, "InvalidServiceName", pe.Code)
}

func TestVpcEndpointServiceCatalogCoversBatch4Services(t *testing.T) {
	p := compute.New(store.NewMemoryResourceStore(), "000000000000", "us-east-1")
	routes := p.Routes()
	for _, suffix := range []string{
		"datasync", "ecs", "ecs-agent", "ecs-telemetry", "elasticmapreduce",
		"autoscaling", "backup", "redshift", "redshift-data", "sagemaker.api",
		"sagemaker.runtime", "bedrock-runtime", "kinesis-firehose",
		"cloudformation", "codebuild", "config", "eks", "elasticfilesystem",
		"states", "sync-states", "execute-api",
	} {
		out := callCompute(t, routes, "DescribeVpcEndpointServices", map[string]any{
			"ServiceName.1": "com.amazonaws.us-east-1." + suffix,
		})
		assert.Len(t, out["ServiceDetails"].([]map[string]any), 1, suffix)
	}
}
